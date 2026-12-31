"""The bronze load registers its tables in the bronze Glue mirror database once the load and its metadata generation are committed.

Owner decision of Nov 18 2026 ("add the hook for bronze"). The hook reuses ``glue_mirror`` (the switch, the time budget and the registration), so these
cases pin only what the bronze load adds: when it runs, what it registers, what it reports and that it never undoes the committed load. No AWS service and
no Spark are used: a stand-in Glue client and a stand-in Polaris source, and the real ``bronze.main`` with its service boundaries replaced.
"""

from __future__ import annotations

import contextlib
import functools
import io
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest

from scripts.lakehouse import bronze, bronze_mirror, glue_mirror, person_fields
from scripts.lakehouse.run_glue_mirror_e2e import COLUMNS, FakeGlue
from tests.support import check

RUN = "bronze_0a1b2c3d"
TABLES = ["alpha_data", "beta_data"]
SNAPSHOTS = {"alpha_data": 41, "beta_data": 42}


def metadata_file(table: str, snapshot: int) -> str:
    return f"s3://example-bucket/lakehouse/bronze/{table}/metadata/00001-aaaaaaaa-0000-0000-0000-{snapshot:012d}.metadata.json"


class Source:
    """The Polaris side: the metadata file of each committed snapshot."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.asked: list[tuple[str, int]] = []

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        self.asked.append((table, snapshot_id))
        if self.error is not None:
            raise self.error
        return metadata_file(table, snapshot_id)

    def columns(self, table: str) -> list[tuple[str, str]]:
        return list(COLUMNS)


SIDE = ["column_map", "file_metadata", "file_periods", "file_preambles", "stored_copies"]
NO_SIDE_TABLE = dict.fromkeys(SIDE, "not mirrored: no such table in the catalog yet")


def enabled(**changes: Any) -> glue_mirror.MirrorConfig:
    return replace(glue_mirror.load_config(), enabled=True, **changes)


def hook(
    namespace: str = "bronze", config: glue_mirror.MirrorConfig | None = None, glue: Any = None, source: Any = None, run_id: str = RUN, **keywords: Any
) -> dict[str, Any]:
    keywords.setdefault("read_loader", lambda *_: ({}, []))
    return bronze_mirror.mirror_after_load(
        None,
        namespace,
        TABLES,
        keywords.pop("snapshots", SNAPSHOTS),
        run_id,
        source=source or Source(),
        glue=glue or FakeGlue(),
        config=config or enabled(),
        **keywords,
    )


def test_the_tracked_config_mirrors_bronze_and_the_qualification_twin_stays_out() -> None:
    config = glue_mirror.load_config()
    check(config.enabled and config.layers["bronze"].database == "bronze", "the tracked config does not mirror bronze")
    check("bronze_e2e" not in config.layers and "bronze_dictionary_e2e" not in config.layers, "a qualification namespace is mirrored")
    check(config.layers["bronze_dictionary"].database == "bronze_dictionary", "the dictionary layer is not mirrored in its own database")


def test_a_committed_load_registers_each_loaded_table_in_the_bronze_database_with_the_run() -> None:
    glue = FakeGlue()
    report = hook(glue=glue)
    check(report["status"] == "ok" and report["tables"] == {"alpha_data": "created", "beta_data": "created", **NO_SIDE_TABLE}, f"{report}")
    for table, snapshot in SNAPSHOTS.items():
        held = glue.tables[("bronze", table)]
        check(held["Parameters"]["metadata_location"] == metadata_file(table, snapshot), f"{table}: {held['Parameters']}")
        check(held["Parameters"]["hai_snapshot_id"] == str(snapshot) and held["Parameters"]["hai_run_id"] == RUN, f"{table}: {held['Parameters']}")
        check(held["Parameters"]["hai_mirror"] == "true", f"{table}: the registration is not marked as a mirror")
    check({database for database, _ in glue.tables} == {"bronze"}, "a table was registered outside the bronze database")


def test_only_the_tables_of_the_committed_generation_are_registered() -> None:
    glue = FakeGlue()
    report = hook(glue=glue, snapshots={"alpha_data": 41})
    check(report["tables"] == {"alpha_data": "created", **NO_SIDE_TABLE}, f"a table without a snapshot was registered: {report}")
    check(set(glue.tables) == {("bronze", "alpha_data")}, f"a table without a snapshot was registered: {sorted(glue.tables)}")


def test_a_repeat_writes_nothing_and_a_new_snapshot_moves_the_registration() -> None:
    glue = FakeGlue()
    hook(glue=glue)
    glue.calls.clear()
    again = hook(glue=glue)
    check(again["status"] == "unchanged" and glue.writes() == [], f"a repeat wrote to Glue: {again} {glue.writes()}")
    moved = hook(glue=glue, snapshots={"alpha_data": 43, "beta_data": 42}, run_id="bronze_0a1b2c3e")
    check(moved["tables"] == {"alpha_data": "updated", "beta_data": "updated", **NO_SIDE_TABLE}, f"{moved}")
    check(
        glue.tables[("bronze", "alpha_data")]["Parameters"]["metadata_location"] == metadata_file("alpha_data", 43),
        "the registration did not follow the new snapshot",
    )


@pytest.mark.parametrize(
    ("label", "namespace", "config"),
    [
        ("the mirror is off in the config", "bronze", replace(glue_mirror.load_config(), enabled=False)),
        ("the qualification namespace", "bronze_e2e", None),
        ("the qualification dictionary namespace", "bronze_dictionary_e2e", None),
        ("another test namespace", "smoke_check_e2e", None),
    ],
)
def test_nothing_runs_when_the_mirror_is_off_or_the_namespace_is_not_the_real_bronze_one(
    label: str, namespace: str, config: glue_mirror.MirrorConfig | None
) -> None:
    glue, source = FakeGlue(), Source()
    with mock.patch.object(glue_mirror, "glue_client", side_effect=AssertionError("a Glue client was built")):
        report = bronze_mirror.mirror_after_load(None, namespace, TABLES, SNAPSHOTS, RUN, source=source, glue=None, config=config or enabled())
    check(report["status"] == "skipped" and report["tables"] == {} and report["reason"], f"{label}: {report}")
    check(glue.calls == [] and source.asked == [], f"{label}: the hook touched Glue or Polaris")


@pytest.mark.parametrize(
    ("label", "glue", "source"),
    [
        ("glue is down", FakeGlue(fail={"get_table": "InternalServiceException"}), None),
        ("the database is missing", FakeGlue(databases=()), None),
        ("polaris is down", None, Source(error=RuntimeError("catalog unreachable"))),
    ],
)
def test_a_failure_never_raises_and_is_reported_with_its_cause(label: str, glue: Any, source: Any, capsys: pytest.CaptureFixture[str]) -> None:
    report = hook(glue=glue, source=source)
    check(report["status"] == "failed" and report["reason"], f"{label}: {report}")
    check("FAILED" in capsys.readouterr().err, f"{label}: a failed mirror is not named on standard error")


def test_a_missing_glue_client_setting_is_a_reported_failure_not_a_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_REGION", raising=False)
    report = bronze_mirror.mirror_after_load(
        None, "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=None, config=enabled(), read_loader=lambda *_: ({}, [])
    )
    check(report["status"] == "failed" and "AWS_REGION" in report["reason"], f"{report}")


def test_the_deadline_starts_when_the_hook_is_entered() -> None:
    import threading

    release = threading.Event()

    class Stuck(Source):
        def pointer(self, table: str, snapshot_id: int) -> str | None:
            release.wait(5)
            return super().pointer(table, snapshot_id)

    glue = FakeGlue()
    try:
        report = hook(glue=glue, source=Stuck(), config=enabled(mirror_seconds=0.3))
    finally:
        release.set()
    check(report["status"] == "failed" and "deadline" in report["reason"] and glue.writes() == [], f"{report}")


# The real ``bronze.main`` with its service boundaries replaced, to pin where the hook sits in the load.


HOOK_KEYWORDS: list[dict[str, Any]] = []


def run_main(
    tmp_path: Path,
    *,
    passed: bool = True,
    namespace: str | None = None,
    hook_result: Any = None,
    extra: list[str] | None = None,
    left_out: tuple[str, ...] = (),
) -> tuple[int, dict[str, Any], list[str]]:
    steps: list[str] = []
    HOOK_KEYWORDS.clear()
    table_map = {"namespace": "bronze", "tables": [{"table": name, "group": "g"} for name in (*TABLES, *left_out)]}
    checks = {name: {"passed": passed} for name in TABLES}

    def step(name: str, value: Any = None) -> Any:
        def call(*_arguments: Any, **_keywords: Any) -> Any:
            steps.append(name)
            return value

        return call

    def mirror(spark: Any, space: str, names: list[str], snapshots: dict[str, int], run_id: str | None = None, **_keywords: Any) -> dict[str, Any]:
        steps.append(f"mirror {space} {sorted(snapshots)} {run_id}")
        HOOK_KEYWORDS.append(_keywords)
        return hook_result or {"status": "ok", "tables": dict.fromkeys(snapshots, "created")}

    metadata = [{"generation": "g1", "table_name": TABLES[0]}]
    spark = SimpleNamespace(stop=lambda: steps.append("stop"))
    arguments = ["--tables", ",".join(TABLES), "--bucket", "example-bucket", "--task-role"] + (["--namespace", namespace] if namespace else []) + (extra or [])
    arguments += ["--unsourced-tables", ",".join(left_out)] if left_out else []
    with (
        mock.patch.dict("sys.modules", {"scripts.lakehouse.session": SimpleNamespace(spark_session=lambda *_a, **_k: spark, job_memory=lambda: "1g")}),
        mock.patch.multiple(bronze, load_table_map=mock.Mock(return_value=table_map), S3Storage=mock.Mock(return_value=object())),
        mock.patch.object(person_fields, "check_tables", lambda _tables: None),
        mock.patch.object(bronze, "load_retired", return_value=None),
        mock.patch.object(bronze, "discover", return_value=([], [])),
        mock.patch.object(bronze, "load_objects", step("load", {})),
        mock.patch.object(bronze, "prune", step("prune", {})),
        mock.patch.object(bronze, "object_counts", return_value={}),
        mock.patch.multiple(bronze, write_copies=step("copies", 0), backfill_counts=mock.Mock(return_value=0), verify=mock.Mock(return_value=checks)),
        mock.patch.object(bronze, "table_snapshots", return_value=dict(SNAPSHOTS)),
        mock.patch.object(bronze, "REPORT_ROOT", tmp_path),
        mock.patch("scripts.lakehouse.bronze_metadata.read", return_value=[]),
        mock.patch("scripts.lakehouse.bronze_metadata.build", return_value=metadata),
        mock.patch("scripts.lakehouse.bronze_metadata.validate_successor"),
        mock.patch("scripts.lakehouse.bronze_metadata.unnamed_tables", return_value=[]),
        mock.patch("scripts.lakehouse.bronze_metadata.publish", step("publish", "g1")),
        mock.patch("scripts.lakehouse.bronze_metadata.write_bootstrap", return_value="a" * 64),
        mock.patch("scripts.lakehouse.dictionary.build", step("dictionary", {})),
        mock.patch.object(bronze_mirror, "mirror_after_load", mirror),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
    ):
        status = bronze.main(arguments)
    reports = sorted(tmp_path.glob("report_*.json"))
    check(len(reports) == 1, f"the loader wrote {len(reports)} reports")
    return status, json.loads(reports[0].read_text()), steps


def test_the_loader_runs_the_hook_after_the_metadata_generation_is_published_and_reports_it(tmp_path: Path) -> None:
    status, report, steps = run_main(tmp_path, extra=["--run-id", RUN])
    check(status == 0 and report["passed"] is True, f"{status} {report}")
    check(
        steps.index("publish") < next(i for i, item in enumerate(steps) if item.startswith("mirror")),
        f"the hook ran before the metadata generation was published: {steps}",
    )
    check(steps[-2:] == [f"mirror bronze {sorted(TABLES)} {RUN}", "stop"], f"the hook ran after the session stopped or not last: {steps}")
    check(report["mirror"] == {"status": "ok", "tables": {"alpha_data": "created", "beta_data": "created"}}, f"{report.get('mirror')}")


def test_the_loader_tells_the_hook_the_tables_it_left_out_and_the_reader_that_lists_the_source_history(tmp_path: Path) -> None:
    """The live branch's exclusion stays upstream of the hook (``check_unsourced`` runs first); the hook is told the same list, the loader's own S3 reader
    (taken before the pinned replay wrapper, which has no history), the bucket and the table map."""
    status, report, _ = run_main(tmp_path, extra=["--run-id", RUN], left_out=("gamma_data",))
    check(status == 0 and report["passed"] is True and report["unsourced_tables"] == ["gamma_data"], f"{status} {report}")
    given = HOOK_KEYWORDS[0]
    check(given["unsourced"] == ["gamma_data"] and given["bucket"] == "example-bucket", f"{given}")
    check({entry["table"] for entry in given["table_map"]["tables"]} == {*TABLES, "gamma_data"}, f"{given['table_map']}")
    check(given["history"] is not None, "the hook was given no source reader")


def test_a_failed_mirror_leaves_the_load_committed_and_passing_and_is_in_the_report(tmp_path: Path) -> None:
    failed = {"status": "failed", "reason": "alpha_data failed: AccessDeniedException from Glue", "tables": {"alpha_data": "failed: x", "beta_data": "created"}}
    status, report, steps = run_main(tmp_path, hook_result=failed)
    check(status == 0 and report["passed"] is True and report["metadata_index"]["generation"] == "g1" and "publish" in steps, f"{status} {report}")
    check(report["mirror"] == failed, f"{report.get('mirror')}")


def test_a_load_that_did_not_pass_its_checks_publishes_nothing_and_mirrors_nothing(tmp_path: Path) -> None:
    status, report, steps = run_main(tmp_path, passed=False)
    check(status == 1 and report["passed"] is False, f"{status} {report}")
    check(not any(item.startswith("mirror") or item == "publish" for item in steps), f"a load that failed its checks published or mirrored: {steps}")
    check(report["mirror"]["status"] == "skipped" and report["mirror"]["tables"] == {}, f"{report.get('mirror')}")


def test_the_qualification_namespace_reaches_the_hook_as_its_own_namespace(tmp_path: Path) -> None:
    _, _, steps = run_main(tmp_path, namespace="bronze_e2e", extra=["--selected-metadata"])
    check(any(item.startswith("mirror bronze_e2e") for item in steps), f"the hook was not told the qualification namespace: {steps}")


def test_the_run_id_must_be_a_bronze_run_id(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        run_main(tmp_path, extra=["--run-id", "silver_0a1b2c3d"])


# Review round 2: the side tables that a load commits beside the mapped tables.

SIDE_SNAPSHOTS = {"column_map": 71, "file_metadata": 72, "file_periods": 75, "file_preambles": 73, "stored_copies": 74}


class Reader:
    """The read of the loader tables' committed snapshots: those with a snapshot and those that exist without one. An absent table is in neither."""

    def __init__(self, present: dict[str, int], empty: tuple[str, ...] = ()) -> None:
        self.present, self.empty = present, empty
        self.asked: list[Any] = []

    def __call__(self, _spark: Any, _namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
        self.asked.append(list(tables))
        return {name: self.present[name] for name in tables if name in self.present}, [name for name in tables if name in self.empty]


def reader(present: dict[str, int], empty: tuple[str, ...] = ()) -> Reader:
    return Reader(present, empty)


def test_the_hook_and_the_by_hand_register_name_the_same_bronze_tables() -> None:
    listed = {str(item["table"]) for item in json.loads(glue_mirror.BRONZE_TABLES.read_text())["tables"]}
    by_hand = set(glue_mirror.layer_tables("bronze"))
    from_the_hook = set(glue_mirror.bronze_table_set(sorted(listed)))
    check(from_the_hook == by_hand, f"hook only: {sorted(from_the_hook - by_hand)}, by hand only: {sorted(by_hand - from_the_hook)}")
    check(set(SIDE) <= from_the_hook and set(SIDE) == set(glue_mirror.bronze_loader_tables()), f"{glue_mirror.bronze_loader_tables()}")


def test_the_side_tables_are_the_ones_the_table_map_and_silver_declare() -> None:
    declared = set(json.loads(glue_mirror.BRONZE_TABLES.read_text())["classification"]["loader_tables"])
    check(set(glue_mirror.bronze_loader_tables()) == declared, "the shared side table list is not the table map's loader tables")
    check(declared <= glue_mirror.silver_bronze_sources(), "a loader table is not a source of silver, so silver would not resolve it")


def test_a_load_into_an_empty_mirror_registers_the_side_tables_with_the_mapped_ones() -> None:
    glue, read = FakeGlue(), reader(SIDE_SNAPSHOTS)
    report = hook(glue=glue, read_loader=read)
    check(report["status"] == "ok" and set(report["tables"]) == {*TABLES, *SIDE}, f"{report}")
    check(set(glue.tables) == {("bronze", name) for name in [*TABLES, *SIDE]}, f"registered: {sorted(glue.tables)}")
    for name, snapshot in SIDE_SNAPSHOTS.items():
        held = glue.tables[("bronze", name)]["Parameters"]
        check(held["metadata_location"] == metadata_file(name, snapshot) and held["hai_snapshot_id"] == str(snapshot), f"{name}: {held}")
    check(read.asked == [SIDE], f"the loader tables were read as {read.asked}")


def test_a_second_load_advances_the_side_table_pointers() -> None:
    glue = FakeGlue()
    hook(glue=glue, read_loader=reader(SIDE_SNAPSHOTS))
    later = {**SIDE_SNAPSHOTS, "file_metadata": 82, "stored_copies": 84}
    report = hook(glue=glue, read_loader=reader(later), snapshots={"alpha_data": 43, "beta_data": 42})
    check(report["tables"]["file_metadata"] == "updated" and report["tables"]["stored_copies"] == "updated", f"{report}")
    check(report["tables"]["column_map"] == "unchanged" and report["tables"]["file_preambles"] == "unchanged", f"{report}")
    check(glue.tables[("bronze", "file_metadata")]["Parameters"]["metadata_location"] == metadata_file("file_metadata", 82), "file_metadata did not advance")


@pytest.mark.parametrize("absent", [["file_preambles"], ["file_metadata"], ["column_map", "stored_copies"], SIDE])
def test_a_side_table_the_catalog_does_not_hold_yet_is_named_and_is_no_failure(absent: list[str]) -> None:
    """The catalog holds no ``file_preambles`` until an object with a preamble is loaded. The report names each side table that is not there, so a reader of
    the report sees that Athena has no such table. The load does not fail for it, and a repeat reports the same."""
    spark = Catalog({name: [snapshot] for name, snapshot in SIDE_SNAPSHOTS.items() if name not in absent})
    glue = FakeGlue()
    with pyspark_functions():
        report = hook(glue=glue, read_loader=functools.partial(side_read, spark))
        again = hook(glue=glue, read_loader=functools.partial(side_read, spark))
    there = {**dict.fromkeys([*TABLES, *SIDE], "created"), **{name: NO_SIDE_TABLE[name] for name in absent}}
    check(report["tables"] == there and report["status"] == "ok" and "reason" not in report, f"{report}")
    check({name for _, name in glue.tables} == {*TABLES, *SIDE} - set(absent), f"registered: {sorted(glue.tables)}")
    check(again["status"] == "unchanged" and {name: again["tables"].get(name) for name in absent} == {name: NO_SIDE_TABLE[name] for name in absent}, f"{again}")


def test_a_partial_load_mirrors_its_tables_and_the_side_tables_and_no_other_mapped_table() -> None:
    glue = FakeGlue()
    report = hook(glue=glue, snapshots={"alpha_data": 41}, read_loader=reader(SIDE_SNAPSHOTS))
    check(set(report["tables"]) == {"alpha_data", *SIDE}, f"{report}")


def test_the_side_table_reads_run_inside_the_deadline_and_a_failed_read_is_a_reported_failure() -> None:
    def broken(_spark: Any, _namespace: str, _tables: Any) -> dict[str, int]:
        raise RuntimeError("catalog unreachable")

    glue = FakeGlue()
    report = hook(glue=glue, read_loader=broken)
    check(report["status"] == "failed" and "catalog unreachable" in report["reason"] and glue.writes() == [], f"{report}")


def test_the_side_tables_are_not_read_while_the_mirror_is_off_or_in_a_test_namespace() -> None:
    for namespace, config in (("bronze", replace(glue_mirror.load_config(), enabled=False)), ("bronze_e2e", None)):
        read = reader(SIDE_SNAPSHOTS)
        report = hook(namespace=namespace, config=config, read_loader=read)
        check(report["status"] == "skipped" and read.asked == [], f"{namespace}: {report} {read.asked}")


class Catalog:
    """A catalog for the default side read: which tables exist and the snapshot rows of each (newest first). The real ``bronze.latest_snapshot`` runs on it."""

    def __init__(self, snapshots: dict[str, list[int]]) -> None:
        self.snapshots = snapshots
        self.catalog = SimpleNamespace(tableExists=lambda name: name.rsplit(".", 1)[-1] in snapshots)

    def table(self, name: str) -> Any:
        table = name.removesuffix(".snapshots").rsplit(".", 1)[-1]
        rows = [{"snapshot_id": snapshot} for snapshot in self.snapshots[table]]
        frame = SimpleNamespace()

        def order_by(_column: str) -> SimpleNamespace:
            return frame

        def limit(count: int) -> SimpleNamespace:
            return SimpleNamespace(collect=lambda: rows[:count])

        frame.orderBy, frame.limit = order_by, limit
        return frame


def side_read(catalog: Catalog, _spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
    """The hook's own read of the side tables, on a catalog stand-in."""
    return bronze_mirror.loader_snapshots(catalog, namespace, tables)


@contextlib.contextmanager
def pyspark_functions() -> Any:
    """The one Spark function the snapshot read names, so the real read runs where Spark is not installed."""
    import sys
    import types

    module, sql = types.ModuleType("pyspark"), types.ModuleType("pyspark.sql")
    sql.__dict__["functions"] = SimpleNamespace(desc=lambda column: column)
    with mock.patch.dict(sys.modules, {"pyspark": module, "pyspark.sql": sql}):
        yield


def test_the_default_read_takes_the_exact_snapshots_of_the_side_tables_that_exist() -> None:
    spark = Catalog({"column_map": [71], "file_metadata": [72, 60], "stored_copies": [74]})
    with pyspark_functions():
        found, waiting = bronze_mirror.loader_snapshots(spark, "bronze", SIDE)
    check(found == {"column_map": 71, "file_metadata": 72, "stored_copies": 74} and waiting == [], f"{found} {waiting}")


@pytest.mark.parametrize("empty_table", SIDE)
def test_a_side_table_that_exists_without_a_snapshot_is_waiting_and_blocks_nothing(empty_table: str) -> None:
    """A first load of headerless formats creates ``column_map`` but writes no row to it, so the table exists with no snapshot. Any side table can be in that
    state, so the rule is the same for all five: it is reported as not mirrored yet, and the committed tables are registered."""
    snapshots = {name: [SIDE_SNAPSHOTS[name]] for name in SIDE}
    snapshots[empty_table] = []
    glue = FakeGlue()
    with pyspark_functions():
        report = bronze_mirror.mirror_after_load(Catalog(snapshots), "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled())
    check(report["status"] == "ok", f"an empty {empty_table} failed the mirror: {report}")
    check(set(report["tables"]) == {*TABLES, *SIDE}, f"{report}")
    check(report["tables"][empty_table].startswith("not mirrored: no committed snapshot"), f"{report['tables'][empty_table]}")
    check(set(glue.tables) == {("bronze", name) for name in [*TABLES, *SIDE] if name != empty_table}, f"registered: {sorted(glue.tables)}")


def test_when_every_side_table_is_empty_the_loaded_tables_are_still_registered() -> None:
    glue = FakeGlue()
    with pyspark_functions():
        report = bronze_mirror.mirror_after_load(
            Catalog(dict.fromkeys(SIDE, [])), "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled()
        )
    check(report["status"] == "ok" and {name for _, name in glue.tables} == set(TABLES), f"{report}")


def test_an_empty_side_table_is_registered_once_its_first_snapshot_commits() -> None:
    glue = FakeGlue()
    with pyspark_functions():
        first = bronze_mirror.mirror_after_load(
            Catalog({"column_map": [], "file_metadata": [72]}), "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled()
        )
        later = bronze_mirror.mirror_after_load(
            Catalog({"column_map": [75], "file_metadata": [72]}), "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled()
        )
    check(first["tables"]["column_map"].startswith("not mirrored") and later["tables"]["column_map"] == "created", f"{first} {later}")


def test_an_unexpected_failure_of_the_snapshot_read_is_still_a_failed_mirror() -> None:
    class Broken(Catalog):
        def table(self, name: str) -> Any:
            raise RuntimeError("catalog unreachable")

    glue = FakeGlue()
    with pyspark_functions():
        report = bronze_mirror.mirror_after_load(Broken({"column_map": [71]}), "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled())
    reason = "MirrorError: reading the committed snapshot of bronze.column_map failed (RuntimeError)"
    check(report["status"] == "failed" and report["reason"] == reason and glue.writes() == [], f"{report}")


# The generated data dictionaries (owner decision of Nov 20 2026): the same hook registers them in the ``bronze_dictionary`` Glue database, at the snapshot the
# load wrote, inside the hook's one deadline. A rerun of the load registers every dictionary again, so it repairs a registration that failed.

DICTIONARY = "bronze_dictionary"
DICTIONARY_SNAPSHOTS = {"alpha_data": 61, "beta_data": 62}


def dictionary_file(table: str, snapshot: int) -> str:
    return f"s3://example-bucket/lakehouse/{DICTIONARY}/{table}/metadata/00001-aaaaaaaa-0000-0000-0000-{snapshot:012d}.metadata.json"


class DictionarySource(Source):
    """The Polaris side of the dictionary namespace: the metadata file of each committed snapshot."""

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        self.asked.append((table, snapshot_id))
        if self.error is not None:
            raise self.error
        return dictionary_file(table, snapshot_id)


def dictionary_reader(snapshots: dict[str, int] | None = None, empty: tuple[str, ...] = (), broken: tuple[str, ...] = ()) -> Reader:
    """The snapshot read of the stand-in catalog: the dictionaries of ``snapshots`` (all of ``DICTIONARY_SNAPSHOTS`` by default) and no loader side table."""
    held = DICTIONARY_SNAPSHOTS if snapshots is None else snapshots

    class Dictionaries(Reader):
        def __call__(self, _spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
            self.asked.append((namespace, list(tables)))
            if namespace != DICTIONARY:
                return {}, []
            if any(name in broken for name in tables):
                raise RuntimeError("catalog unreachable for a dictionary")
            return {name: held[name] for name in tables if name in held and name not in empty}, [name for name in tables if name in empty]

    return Dictionaries({})


def load_hook(glue: Any, **keywords: Any) -> dict[str, Any]:
    keywords.setdefault("read_loader", dictionary_reader())
    keywords.setdefault("dictionary_namespace", DICTIONARY)
    keywords.setdefault("dictionary_source", DictionarySource())
    return hook(glue=glue, **keywords)


def test_the_tracked_config_mirrors_the_dictionary_layer_written_by_the_bronze_writer() -> None:
    config = glue_mirror.load_config()
    check(config.layers[DICTIONARY].namespace == DICTIONARY and config.layers[DICTIONARY].database == DICTIONARY, f"{config.layers}")
    check(glue_mirror.violations(config) == [], f"{glue_mirror.violations(config)}")
    check(
        json.loads(glue_mirror.CONFIG.read_text())["layers"][DICTIONARY].get("writer") == "bronze", "the bronze writer role does not own the dictionary layer"
    )
    twin = replace(config, layers={"bronze_dictionary_e2e": replace(config.layers["gold"], namespace="bronze_dictionary_e2e")})
    check(any("bronze_dictionary_e2e" in line for line in glue_mirror.violations(twin)), "the qualification dictionary namespace was not refused")


def test_a_load_registers_its_tables_and_then_its_dictionaries_at_the_snapshots_it_wrote() -> None:
    glue = FakeGlue()
    report = load_hook(glue)
    check(report["status"] == "ok", f"{report}")
    check(report["tables"]["alpha_data"] == "created" and report["tables"][f"{DICTIONARY}.alpha_data"] == "created", f"{report}")
    check(report["tables"][f"{DICTIONARY}.beta_data"] == "created", f"{report}")
    for table, snapshot in DICTIONARY_SNAPSHOTS.items():
        held = glue.tables[(DICTIONARY, table)]["Parameters"]
        check(held["metadata_location"] == dictionary_file(table, snapshot) and held["hai_snapshot_id"] == str(snapshot), f"{table}: {held}")
        check(held["hai_run_id"] == RUN and held["hai_mirror"] == "true", f"{table}: {held}")
    writes = [database for name, database, _ in glue.calls if name == "create_table"]
    check(writes == ["bronze", "bronze", DICTIONARY, DICTIONARY], f"the dictionaries were not registered after the bronze tables: {writes}")
    check({database for database, _ in glue.tables} == {"bronze", DICTIONARY}, "a table was registered outside the two databases")


def test_a_repeat_changes_nothing_and_a_new_run_moves_every_dictionary() -> None:
    glue = FakeGlue()
    load_hook(glue)
    glue.calls.clear()
    again = load_hook(glue)
    check(again["status"] == "unchanged" and glue.writes() == [], f"a repeat wrote to Glue: {again} {glue.writes()}")
    moved = load_hook(glue, run_id="bronze_0a1b2c3e", read_loader=dictionary_reader({"alpha_data": 71, "beta_data": 62}))
    check(moved["tables"][f"{DICTIONARY}.alpha_data"] == "updated" and moved["tables"][f"{DICTIONARY}.beta_data"] == "updated", f"{moved}")
    check(glue.tables[(DICTIONARY, "alpha_data")]["Parameters"]["metadata_location"] == dictionary_file("alpha_data", 71), "the dictionary did not follow")


def test_a_dictionary_that_is_missing_or_has_no_snapshot_is_reported_and_the_others_register() -> None:
    glue = FakeGlue()
    missing = load_hook(glue, read_loader=dictionary_reader({"beta_data": 62}))
    check(missing["tables"][f"{DICTIONARY}.alpha_data"].startswith("failed: no dictionary"), f"{missing}")
    check(missing["status"] == "failed" and f"{DICTIONARY}.alpha_data" in missing["reason"], f"{missing}")
    check(missing["tables"][f"{DICTIONARY}.beta_data"] == "created" and missing["tables"]["alpha_data"] == "created", f"{missing}")
    check((DICTIONARY, "alpha_data") not in glue.tables and (DICTIONARY, "beta_data") in glue.tables, f"{sorted(glue.tables)}")
    waiting = load_hook(FakeGlue(), read_loader=dictionary_reader(empty=("beta_data",)))
    check(waiting["tables"][f"{DICTIONARY}.alpha_data"] == "created" and waiting["tables"][f"{DICTIONARY}.beta_data"] == bronze_mirror.WAITING, f"{waiting}")


def test_one_dictionary_whose_snapshot_cannot_be_read_does_not_stop_the_others() -> None:
    glue = FakeGlue()
    report = load_hook(glue, read_loader=dictionary_reader(broken=("alpha_data",)))
    check(
        report["tables"][f"{DICTIONARY}.alpha_data"].startswith("failed") and "catalog unreachable" in report["tables"][f"{DICTIONARY}.alpha_data"], f"{report}"
    )
    check(report["tables"][f"{DICTIONARY}.beta_data"] == "created" and report["tables"]["alpha_data"] == "created", f"{report}")


def test_one_failing_registration_is_reported_and_the_other_dictionaries_and_the_tables_register() -> None:
    class Refusing(FakeGlue):
        def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
            if DatabaseName == DICTIONARY and TableInput["Name"] == "alpha_data":
                self._enter("create_table", DatabaseName, TableInput["Name"])
                raise self._error("create_table", "InternalServiceException")
            return super().create_table(DatabaseName, TableInput)

    glue = Refusing()
    report = load_hook(glue)
    check(report["status"] == "failed" and f"{DICTIONARY}.alpha_data" in report["reason"], f"{report}")
    check(report["tables"][f"{DICTIONARY}.alpha_data"].startswith("failed") and report["tables"][f"{DICTIONARY}.beta_data"] == "created", f"{report}")
    check(report["tables"]["alpha_data"] == "created" and report["tables"]["beta_data"] == "created", f"{report}")


def test_a_rerun_of_a_load_that_rebuilt_nothing_repairs_a_failed_registration() -> None:
    class Refusing(FakeGlue):
        refuse = True

        def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
            if self.refuse and DatabaseName == DICTIONARY:
                self._enter("create_table", DatabaseName, TableInput["Name"])
                raise self._error("create_table", "InternalServiceException")
            return super().create_table(DatabaseName, TableInput)

    glue = Refusing()
    first = load_hook(glue)
    check(first["status"] == "failed" and not {key for key in glue.tables if key[0] == DICTIONARY}, f"{first}")
    glue.refuse = False
    second = load_hook(glue)
    check(
        second["status"] == "ok" and {key for key in glue.tables if key[0] == DICTIONARY} == {(DICTIONARY, name) for name in DICTIONARY_SNAPSHOTS}, f"{second}"
    )


@pytest.mark.parametrize(
    ("label", "namespace", "dictionary_namespace"),
    [
        ("the qualification pair", "bronze_e2e", "bronze_dictionary_e2e"),
        ("a qualification dictionary under the real bronze namespace", "bronze", "bronze_dictionary_e2e"),
        ("the real dictionary under a qualification namespace", "bronze_e2e", DICTIONARY),
        ("no dictionary namespace given", "bronze", None),
    ],
)
def test_no_dictionary_is_registered_or_read_unless_the_real_pair_is_loaded(label: str, namespace: str, dictionary_namespace: str | None) -> None:
    glue, source, read = FakeGlue(), DictionarySource(), dictionary_reader()
    report = load_hook(glue, namespace=namespace, dictionary_namespace=dictionary_namespace, dictionary_source=source, read_loader=read)
    check(not [call for call in glue.calls if call[1] == DICTIONARY] and source.asked == [], f"{label}: {glue.calls}")
    check(
        not any(name.startswith(DICTIONARY) for name in report["tables"]) and not any(name == DICTIONARY for name, _ in read.asked),
        f"{label}: {report} {read.asked}",
    )


def test_a_mirror_that_is_off_or_a_config_without_the_layer_reads_and_registers_no_dictionary() -> None:
    config = glue_mirror.load_config()
    for label, changed in (
        ("off", replace(config, enabled=False)),
        ("no layer", replace(config, layers={k: v for k, v in config.layers.items() if k != DICTIONARY})),
    ):
        glue, read = FakeGlue(), dictionary_reader()
        report = load_hook(glue, config=changed, read_loader=read)
        check(not [call for call in glue.calls if call[1] == DICTIONARY] and not any(name == DICTIONARY for name, _ in read.asked), f"{label}: {report}")
        check(report["status"] in ("skipped", "ok") and not any(name.startswith(DICTIONARY) for name in report["tables"]), f"{label}: {report}")


def test_a_missing_dictionary_database_is_a_reported_failure_that_names_the_apply() -> None:
    report = load_hook(FakeGlue(databases=("bronze",)))
    check(report["status"] == "failed" and "apply the Athena mirror stack" in report["tables"][f"{DICTIONARY}.alpha_data"], f"{report}")
    check(report["tables"]["alpha_data"] == "created", f"the bronze tables were not registered: {report}")


def test_glue_refusing_only_the_dictionary_calls_before_the_grant_is_unavailable_and_the_tables_stay_registered(capsys: pytest.CaptureFixture[str]) -> None:
    class Denying(FakeGlue):
        def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
            if DatabaseName == DICTIONARY:
                self._enter("get_table", DatabaseName, Name)
                raise self._error("get_table", "AccessDeniedException")
            return super().get_table(DatabaseName, Name)

    glue = Denying()
    report = load_hook(glue)
    check(report["status"] == "unavailable" and "AccessDeniedException" in report["reason"], f"{report}")
    check(
        report["tables"]["alpha_data"] == "created" and ("bronze", "alpha_data") in glue.tables and (DICTIONARY, "alpha_data") not in glue.tables, f"{report}"
    )
    check("UNAVAILABLE" in capsys.readouterr().err, "the refusal is not named on standard error")


def test_the_dictionaries_share_the_hooks_one_deadline_and_a_stuck_read_leaves_them_unregistered_without_a_write_after_it() -> None:
    import threading
    import time

    release = threading.Event()

    class Stuck(DictionarySource):
        def pointer(self, table: str, snapshot_id: int) -> str | None:
            release.wait(5)
            return super().pointer(table, snapshot_id)

    built: list[float] = []
    real_budget = glue_mirror.Budget

    def count(seconds: float, *arguments: Any, **keywords: Any) -> Any:
        built.append(seconds)
        return real_budget(seconds, *arguments, **keywords)

    glue = FakeGlue()
    started = time.monotonic()
    try:
        with mock.patch.object(glue_mirror, "Budget", side_effect=count):
            report = load_hook(glue, dictionary_source=Stuck(), config=enabled(mirror_seconds=0.4))
    finally:
        release.set()
    elapsed = time.monotonic() - started
    check(built == [0.4], f"the hook started {built} deadlines instead of one")
    check(elapsed < 2.5, f"the hook held the load for {elapsed:.1f} s past a 0.4 s deadline")
    check(report["status"] == "failed" and report["tables"]["alpha_data"] == "created" and report["tables"]["beta_data"] == "created", f"{report}")
    for name in DICTIONARY_SNAPSHOTS:
        text = report["tables"][f"{DICTIONARY}.{name}"]
        check(text.startswith("failed") and "deadline" in text, f"{name}: {text}")
    check([call for call in glue.calls if call[1] == DICTIONARY and call[0] in glue_mirror_writes()] == [], "a dictionary was written after the deadline")


def glue_mirror_writes() -> tuple[str, ...]:
    return ("create_table", "update_table")


class Rows:
    """The snapshot rows of one table, newest first, as the ordered and limited query returns them."""

    def __init__(self, rows: list[dict[str, int]]) -> None:
        self.rows = rows

    def orderBy(self, _column: Any) -> Rows:
        return self

    def limit(self, count: int) -> Any:
        return SimpleNamespace(collect=lambda: self.rows[:count])


class Lake:
    """A Spark stand-in over the dictionary namespace: the snapshots of each table, the committed-metadata-file query by snapshot and the columns. A later
    commit lands while the first registration reads, as a load that follows would."""

    def __init__(self, snapshots: dict[str, list[int]], later: dict[str, int] | None = None) -> None:
        self.snapshots, self.later = snapshots, later or {}
        self.queries: list[tuple[str, int]] = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name.rsplit(".", 1)[-1] in snapshots)

    def table(self, name: str) -> Any:
        if not name.endswith(".snapshots"):
            return SimpleNamespace(dtypes=list(COLUMNS))
        return Rows([{"snapshot_id": snapshot} for snapshot in self.snapshots[name.removesuffix(".snapshots").rsplit(".", 1)[-1]]])

    def sql(self, text: str) -> Any:
        import re

        found = re.search(r"FROM (\S+)\.metadata_log_entries WHERE latest_snapshot_id = (\d+)", text)
        if found is None:
            raise AssertionError(f"unexpected query: {text}")
        table, snapshot = found[1].rsplit(".", 1)[-1], int(found[2])
        self.queries.append((table, snapshot))
        if table in self.later:
            self.snapshots[table].insert(0, self.later.pop(table))
        return SimpleNamespace(collect=lambda: [(dictionary_file(table, snapshot),)])


def test_a_commit_that_lands_after_the_snapshot_was_read_is_not_registered() -> None:
    lake = Lake({"alpha_data": [61], "beta_data": [62]}, later={"alpha_data": 99})
    glue = FakeGlue()
    with pyspark_functions():
        report = bronze_mirror.mirror_after_load(
            lake, "bronze", TABLES, SNAPSHOTS, RUN, source=Source(), glue=glue, config=enabled(), dictionary_namespace=DICTIONARY
        )
    held = glue.tables[(DICTIONARY, "alpha_data")]["Parameters"]
    check(report["status"] == "ok" and held["hai_snapshot_id"] == "61" and held["metadata_location"] == dictionary_file("alpha_data", 61), f"{report} {held}")
    check(("alpha_data", 61) in lake.queries and ("alpha_data", 99) not in lake.queries and lake.snapshots["alpha_data"][0] == 99, f"{lake.queries}")


def test_the_attempt_record_holds_the_dictionary_outcomes_without_a_schema_change() -> None:
    report = load_hook(FakeGlue())
    check(bronze_mirror.outcome_shaped(report), f"{report}")
    loader_report = {"metadata_index": {"generation": "g1"}, "run_at_utc": "20261120T120000Z", "mirror": report}
    record = bronze_mirror.attempt_record(RUN, loader_report, "a" * 64, 1)
    check(record["schema"] == 2 and bronze_mirror.attempt_shaped(record, RUN, 1) is None, f"{record}")


def test_the_loader_hands_the_hook_the_dictionary_namespace_of_the_load(tmp_path: Path) -> None:
    run_main(tmp_path, extra=["--run-id", RUN])
    check(HOOK_KEYWORDS[0]["dictionary_namespace"] == DICTIONARY, f"{HOOK_KEYWORDS[0]}")
    run_main(tmp_path / "twin", namespace="bronze_e2e", extra=["--selected-metadata", "--dictionary-namespace", "bronze_dictionary_e2e"])
    check(HOOK_KEYWORDS[0]["dictionary_namespace"] == "bronze_dictionary_e2e", f"{HOOK_KEYWORDS[0]}")


def test_the_dictionary_registration_needs_no_yaml_no_jsonschema_and_no_dbt_package() -> None:
    """The Spark image has no yaml or jsonschema and the load runs without dbt: the hook with dictionaries must run with those imports refused."""
    import sys

    glue = FakeGlue()
    with mock.patch.dict(sys.modules, {"yaml": None, "jsonschema": None, "dbt": None}):
        report = load_hook(glue)
    check(report["status"] == "ok" and (DICTIONARY, "alpha_data") in glue.tables and (DICTIONARY, "beta_data") in glue.tables, f"{report}")


# The registration against the real policy documents of the bronze writer role, evaluated by the project's IAM evaluator.

GLUE_ACCOUNT = "arn:aws:glue:us-west-2:111111111111"
GLUE_POLICY = Path(__file__).resolve().parents[1] / "infra/iam/owner_policies/job_writer_glue_mirror.json"


def glue_grant(database: str) -> dict[str, Any]:
    """The Glue mirror grant of one layer, rendered from the template that ``athena_mirror.tf`` renders for every layer."""
    from string import Template

    arns = [f"{GLUE_ACCOUNT}:catalog", f"{GLUE_ACCOUNT}:database/{database}", f"{GLUE_ACCOUNT}:table/{database}/*"]
    values = {"CATALOG_ARN": arns[0], "DATABASE_ARN": arns[1], "REGISTRATION_ARNS": json.dumps(arns)}
    return dict(json.loads(Template(GLUE_POLICY.read_text()).substitute(values)))


class PolicyGlue(FakeGlue):
    """A Glue stand-in that refuses with AccessDeniedException each call that the policy documents do not allow on the catalog, database and table."""

    ACTIONS = {"get_table": "glue:GetTable", "create_table": "glue:CreateTable", "update_table": "glue:UpdateTable"}

    def __init__(self, documents: list[dict[str, Any]]) -> None:
        super().__init__()
        self.documents = documents

    def _enter(self, operation: str, database: str, name: str) -> None:
        from scripts.infrastructure.policy_evaluator import Request, decide

        resources = [f"{GLUE_ACCOUNT}:catalog", f"{GLUE_ACCOUNT}:database/{database}", f"{GLUE_ACCOUNT}:table/{database}/{name}"]
        if not all(decide(self.documents, Request(self.ACTIONS[operation], resource)).allowed for resource in resources):
            self.calls.append((operation, database, name))
            raise self._error(operation, "AccessDeniedException")
        super()._enter(operation, database, name)


def test_the_hook_registers_the_tables_and_the_dictionaries_with_exactly_the_two_grants_of_the_bronze_writer() -> None:
    glue = PolicyGlue([glue_grant("bronze"), glue_grant(DICTIONARY)])
    report = load_hook(glue)
    created = {name for name, outcome in report["tables"].items() if outcome == "created"}
    check(report["status"] == "ok" and set(report["tables"]) - created == set(SIDE), f"{report}")
    check({database for database, _ in glue.tables} == {"bronze", DICTIONARY} and len(glue.tables) == 4, f"{sorted(glue.tables)}")
    again = load_hook(glue)
    check(again["status"] == "unchanged", f"{again}")


def test_before_the_dictionary_grant_is_applied_the_tables_register_and_the_dictionaries_are_unavailable() -> None:
    glue = PolicyGlue([glue_grant("bronze")])
    report = load_hook(glue)
    check(report["status"] == "unavailable" and "AccessDeniedException" in report["reason"], f"{report}")
    check(report["tables"]["alpha_data"] == "created" and {database for database, _ in glue.tables} == {"bronze"}, f"{report}")


def test_the_dictionary_grant_allows_the_registration_actions_on_its_database_and_nothing_wider() -> None:
    from scripts.infrastructure.policy_evaluator import Request, decide

    grant = [glue_grant(DICTIONARY)]
    table = f"{GLUE_ACCOUNT}:table/{DICTIONARY}/alpha_data"
    allowed = [
        ("glue:GetDatabase", f"{GLUE_ACCOUNT}:catalog"),
        ("glue:GetDatabase", f"{GLUE_ACCOUNT}:database/{DICTIONARY}"),
        *((action, table) for action in ("glue:GetTable", "glue:CreateTable", "glue:UpdateTable")),
    ]
    refused = [
        *((action, table) for action in ("glue:DeleteTable", "glue:BatchDeleteTable", "glue:GetTables", "glue:TagResource")),
        *((action, f"{GLUE_ACCOUNT}:database/{DICTIONARY}") for action in ("glue:CreateDatabase", "glue:UpdateDatabase", "glue:DeleteDatabase")),
        *(
            (action, f"{GLUE_ACCOUNT}:table/{database}/alpha_data")
            for database in ("bronze", "silver", "bronze_dictionary_e2e", "bronze_dictionaryx")
            for action in ("glue:GetTable", "glue:CreateTable", "glue:UpdateTable")
        ),
        ("glue:GetDatabase", f"{GLUE_ACCOUNT}:database/bronze"),
        ("glue:GetDatabase", f"{GLUE_ACCOUNT}:database/bronze_dictionary_e2e"),
        ("s3:GetObject", "arn:aws:s3:::example-bucket/lakehouse/bronze_dictionary/alpha_data/x"),
    ]
    wrong = [f"{action} {resource}" for action, resource in allowed if not decide(grant, Request(action, resource)).allowed]
    wrong += [f"{action} {resource} must be refused" for action, resource in refused if decide(grant, Request(action, resource)).allowed]
    check(wrong == [], f"{wrong}")


# Fix round: every dictionary of the load has exactly one outcome, no read and no registration starts after the deadline, and an error of any shape fails
# only the dictionary it came from.

DICTIONARY_KEYS = {f"{DICTIONARY}.{name}" for name in TABLES}


class Clock:
    """A hand-set clock for the hook's one deadline: a stand-in advances it past the deadline at the call under test."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@contextlib.contextmanager
def deadline_on(clock: Any = None) -> Any:
    """The hook's one ``Budget`` objects, on ``clock`` when given. The list names the deadline (``.end``) that every recorded call is compared with."""
    real = glue_mirror.Budget
    made: list[Any] = []

    def make(seconds: float, *arguments: Any, **keywords: Any) -> Any:
        keywords.pop("started", None)
        budget = real(seconds, *arguments, **keywords)
        made.append(budget)
        return budget

    mirror_time = glue_mirror.time if clock is None else SimpleNamespace(monotonic=clock, sleep=glue_mirror.time.sleep)
    with mock.patch.object(glue_mirror, "Budget", side_effect=make), mock.patch.object(glue_mirror, "time", mirror_time):
        yield made


class Calls:
    """Where the stand-ins write the time each call starts and what to do at a call (advance the clock, stall)."""

    def __init__(self, now: Any, actions: dict[str, Any] | None = None) -> None:
        self.now, self.actions = now, actions or {}
        self.starts: list[tuple[str, Any]] = []

    def note(self, label: str) -> None:
        self.starts.append((label, self.now()))
        if label in self.actions:
            self.actions[label]()

    def after(self, end: float) -> list[str]:
        return [label for label, started in self.starts if started >= end]

    def named(self, prefix: str) -> list[str]:
        return [label for label, _ in self.starts if label.startswith(prefix)]


def recording_stand_ins(calls: Calls) -> tuple[Any, Any, Any]:
    """A Glue, a dictionary Polaris source and a snapshot reader that note every call before it runs."""

    class RecordingGlue(FakeGlue):
        def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
            calls.note(f"get_table {DatabaseName}.{Name}")
            return super().get_table(DatabaseName, Name)

        def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
            calls.note(f"create_table {DatabaseName}.{TableInput['Name']}")
            return super().create_table(DatabaseName, TableInput)

    class RecordingSource(DictionarySource):
        def pointer(self, table: str, snapshot_id: int) -> str | None:
            calls.note(f"pointer {DICTIONARY}.{table}")
            return super().pointer(table, snapshot_id)

        def columns(self, table: str) -> list[tuple[str, str]]:
            calls.note(f"columns {DICTIONARY}.{table}")
            return super().columns(table)

    inner = dictionary_reader()

    def read(spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
        calls.note(f"read {namespace}.{','.join(tables)}")
        return inner(spark, namespace, tables)

    return RecordingGlue(), RecordingSource(), read


def every_dictionary_has_one_outcome(report: dict[str, Any]) -> None:
    check(set(report["tables"]) >= DICTIONARY_KEYS, f"a dictionary has no outcome: {report}")
    check(all(isinstance(report["tables"][key], str) and report["tables"][key] for key in DICTIONARY_KEYS), f"{report}")


def test_a_deadline_that_passes_before_the_dictionaries_still_names_every_dictionary_and_starts_none() -> None:
    import threading
    import time

    release = threading.Event()
    calls = Calls(time.monotonic)
    glue, source, inner = recording_stand_ins(calls)

    def read(spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
        if namespace == "bronze":
            release.wait(5)
        return inner(spark, namespace, tables)

    try:
        with deadline_on() as made:
            report = load_hook(glue, config=enabled(mirror_seconds=0.2), read_loader=read, dictionary_source=source)
        release.wait(0.4)
    finally:
        release.set()
    every_dictionary_has_one_outcome(report)
    check(report["status"] == "failed" and all(report["tables"][key].startswith("failed") for key in DICTIONARY_KEYS), f"{report}")
    check(all("deadline" in report["tables"][key] for key in DICTIONARY_KEYS), f"the cause is not named: {report}")
    check(calls.named("read bronze_dictionary") == [] and calls.after(made[0].end) == [], f"a call started: {calls.starts}")


def test_a_deadline_that_passes_in_the_middle_of_the_dictionary_reads_names_every_dictionary_and_starts_no_later_read() -> None:
    import threading
    import time

    release = threading.Event()
    calls = Calls(time.monotonic)
    glue, source, inner = recording_stand_ins(calls)

    def read(spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
        if namespace == DICTIONARY and tables == ["alpha_data"]:
            calls.note("read bronze_dictionary.alpha_data")
            release.wait(5)
            return {}, []
        return inner(spark, namespace, tables)

    try:
        with deadline_on() as made:
            report = load_hook(glue, config=enabled(mirror_seconds=0.2), read_loader=read, dictionary_source=source)
        release.set()
        release.wait(0.4)
        time.sleep(0.3)
    finally:
        release.set()
    every_dictionary_has_one_outcome(report)
    check(all(report["tables"][key].startswith("failed") and "deadline" in report["tables"][key] for key in DICTIONARY_KEYS), f"{report}")
    check(calls.named("read bronze_dictionary.beta_data") == [], f"a read of the second dictionary started after the deadline: {calls.starts}")
    check(calls.named("get_table bronze_dictionary") == [] and calls.after(made[0].end) == [], f"a call started after the deadline: {calls.starts}")


def test_a_deadline_that_passes_between_the_reads_and_the_registrations_names_every_dictionary_and_starts_no_registration() -> None:
    clock = Clock()
    calls = Calls(clock)
    calls.actions["read bronze_dictionary.beta_data"] = lambda: setattr(clock, "now", clock.now + 1000)
    glue, source, read = recording_stand_ins(calls)
    with deadline_on(clock) as made:
        report = load_hook(glue, config=enabled(mirror_seconds=100), read_loader=read, dictionary_source=source)
    every_dictionary_has_one_outcome(report)
    check(report["tables"]["alpha_data"] == "created" and report["tables"]["beta_data"] == "created", f"the tables lost their window: {report}")
    check(all(report["tables"][key].startswith("failed") and "deadline" in report["tables"][key] for key in DICTIONARY_KEYS), f"{report}")
    check(calls.named("pointer") == [] and calls.named("get_table bronze_dictionary") == [] and calls.after(made[0].end) == [], f"{calls.starts}")
    check(not [key for key in glue.tables if key[0] == DICTIONARY], "a dictionary was registered after the deadline")


def test_a_deadline_that_passes_in_the_middle_of_the_registrations_names_every_dictionary_and_starts_no_later_registration() -> None:
    clock = Clock()
    calls = Calls(clock)
    calls.actions[f"create_table {DICTIONARY}.alpha_data"] = lambda: setattr(clock, "now", clock.now + 1000)
    glue, source, read = recording_stand_ins(calls)
    with deadline_on(clock) as made:
        report = load_hook(glue, config=enabled(mirror_seconds=100), read_loader=read, dictionary_source=source)
    every_dictionary_has_one_outcome(report)
    check(report["tables"][f"{DICTIONARY}.alpha_data"] == "created", f"the write that began before the deadline is reported: {report}")
    check(report["tables"][f"{DICTIONARY}.beta_data"].startswith("failed") and "deadline" in report["tables"][f"{DICTIONARY}.beta_data"], f"{report}")
    check(calls.named("pointer bronze_dictionary.beta_data") == [] and calls.named("get_table bronze_dictionary.beta_data") == [], f"{calls.starts}")
    check(calls.after(made[0].end) == [] and (DICTIONARY, "beta_data") not in glue.tables, f"{calls.starts}")


@pytest.mark.parametrize(
    ("namespace", "dictionary_namespace"),
    [("bronze_e2e", DICTIONARY), ("bronze_e2e", "bronze_dictionary_e2e"), ("bronze", "bronze_dictionary_e2e"), ("bronze", None)],
)
def test_an_early_failure_names_no_dictionary_unless_the_real_pair_is_loaded(namespace: str, dictionary_namespace: str | None) -> None:
    with mock.patch.object(glue_mirror, "tables_to_mirror", side_effect=RuntimeError("stand-in failure before the tables")):
        report = load_hook(FakeGlue(), namespace=namespace, dictionary_namespace=dictionary_namespace)
    check(report["status"] == "failed" and "RuntimeError" in report["reason"] and report["tables"] == {}, f"{report}")


def test_an_early_failure_of_the_real_pair_names_every_dictionary_with_the_cause() -> None:
    with mock.patch.object(glue_mirror, "tables_to_mirror", side_effect=RuntimeError("stand-in failure before the tables")):
        report = load_hook(FakeGlue())
    every_dictionary_has_one_outcome(report)
    check(all(report["tables"][key].startswith("failed: not attempted") and "RuntimeError" in report["tables"][key] for key in DICTIONARY_KEYS), f"{report}")


@pytest.mark.parametrize("caller_waits", [False, True])
@pytest.mark.parametrize("write", [False, True])
def test_a_worker_that_is_dispatched_after_the_deadline_starts_neither_a_read_nor_a_write(write: bool, caller_waits: bool) -> None:
    import threading
    import time
    from types import SimpleNamespace

    real_thread = threading.Thread
    ready, release, done = threading.Event(), threading.Event(), threading.Event()
    started: list[float] = []
    workers: list[Any] = []
    budget = glue_mirror.Budget(0.12)

    def make_thread(*, target: Any, daemon: bool) -> Any:
        def held() -> None:
            ready.set()
            if caller_waits:
                time.sleep(max(0.0, budget.end - time.monotonic()) + 0.01)
            else:
                release.wait(3)
            try:
                target()
            finally:
                done.set()

        worker = real_thread(target=held, daemon=daemon)
        workers.append(worker)
        if caller_waits:
            return SimpleNamespace(start=worker.start, join=lambda _: worker.join(3), is_alive=worker.is_alive)
        return worker

    with mock.patch.object(glue_mirror.threading, "Thread", side_effect=make_thread):
        try:
            budget.run("a probe", lambda: started.append(time.monotonic()), write=write)
        except glue_mirror.MirrorDeadline as error:
            outcome = str(error)
        else:
            outcome = "the call returned"
        finally:
            release.set()
            done.wait(3)
            workers[0].join(3)
    check(ready.is_set() and started == [], f"a worker that began after the deadline ran its {'write' if write else 'read'}: {started}")
    check(("passed before a probe" if caller_waits else "passed during a probe") in outcome, outcome)


@pytest.mark.parametrize("phase", ["snapshot", "registration"])
@pytest.mark.parametrize("kind", ["response_none", "empty_mapping", "error_none", "error_without_code", "text", "list"])
def test_an_error_of_any_shape_fails_one_dictionary_alone_with_the_original_type_and_message(phase: str, kind: str) -> None:
    class Odd(Exception):
        def __init__(self, response: Any) -> None:
            super().__init__("stand-in failure")
            self.response = response

    errors = {
        "response_none": Odd(None),
        "empty_mapping": Odd({}),
        "error_none": Odd({"Error": None}),
        "error_without_code": Odd({"Error": {"Message": "stand-in"}}),
        "text": Odd("a response body"),
        "list": Odd(["not", "a", "mapping"]),
    }
    error = errors[kind]
    inner = dictionary_reader()

    def read(spark: Any, namespace: str, tables: Any) -> tuple[dict[str, int], list[str]]:
        if phase == "snapshot" and namespace == DICTIONARY and tables == ["alpha_data"]:
            raise error
        return inner(spark, namespace, tables)

    class Broken(FakeGlue):
        def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
            if phase == "registration" and DatabaseName == DICTIONARY and Name == "alpha_data":
                raise error
            return super().get_table(DatabaseName, Name)

    glue = Broken()
    report = load_hook(glue, read_loader=read)
    text = report["tables"][f"{DICTIONARY}.alpha_data"]
    check(text == f"failed: {type(error).__name__}: {error}", f"the failed outcome is not the original type and message: {text}")
    check("AttributeError" not in json.dumps(report), f"the formatter failed instead of the error: {report}")
    check(report["tables"][f"{DICTIONARY}.beta_data"] == "created" and (DICTIONARY, "beta_data") in glue.tables, f"{report}")
    check(report["tables"]["alpha_data"] == "created" and report["tables"]["beta_data"] == "created" and report["status"] == "failed", f"{report}")
