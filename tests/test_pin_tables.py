from __future__ import annotations

import functools
import hashlib
import importlib
import io
import json
import re
import shutil
import sys
import types
from importlib import metadata
from pathlib import Path
from typing import Any

import pytest

from orchestration import run_manifest
from scripts.lakehouse import dbt_package_archive, manifest_source, pins
from scripts.process import run_command
from tests.support import check

yaml: Any = importlib.import_module("yaml")  # the PyYAML type stubs are not in the lock, so the module is typed Any
ROOT = Path(__file__).resolve().parents[1]
SOURCES_FILE = "dbt/models/silver/staging/_bronze__sources.yml"
LOADERS = [
    "column_map",
    "file_metadata",
    "file_periods",
    "file_preambles",
    "stored_copies",
]  # the loader tables every silver pin holds: silver reads them and its source tests read them
LOADER_SNAPSHOTS = {"column_map": "6", "file_metadata": "3", "file_periods": "8", "file_preambles": "7", "stored_copies": "4"}
TABLE_MAP_FILE = "config/lakehouse/bronze_tables.json"
SOURCES_TEXT = """version: 2

sources:
  - name: bronze
    description: Bronze tables.
    database: lakehouse
    schema: bronze
    tables:
      - name: file_metadata
        columns:
          - name: generation
            data_tests: [not_null]
      - name: alpha
        description: Declared and mapped.
        columns:
          - name: _object_key
      - name: beta
"""


class AnalysisException(Exception):
    """Stands in for pyspark.errors.AnalysisException, which exists only in the Spark image."""


class FakeSpark:
    """A catalog of bronze tables with their main snapshot IDs; a table that is not in it raises like Iceberg does for a table that does not exist."""

    def __init__(self, snapshots: dict[str, str]) -> None:
        self.snapshots = snapshots
        self.read: list[str] = []

    def sql(self, statement: str) -> Any:
        found = re.search(r"bronze\.([a-z0-9_]+)\.refs", statement)
        if found is None:
            raise AssertionError(f"not a snapshot read: {statement}")
        table = found.group(1)
        self.read.append(table)
        if table not in self.snapshots:
            raise AnalysisException(table)
        return types.SimpleNamespace(collect=lambda: [{"snapshot_id": self.snapshots[table]}])


@pytest.fixture(autouse=True)
def fake_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    package = types.ModuleType("pyspark")
    errors = types.ModuleType("pyspark.errors")
    vars(errors)["AnalysisException"] = AnalysisException
    monkeypatch.setitem(sys.modules, "pyspark", package)
    monkeypatch.setitem(sys.modules, "pyspark.errors", errors)


def pin_session(spark: FakeSpark, monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the pin command ``spark`` as its session."""
    session = types.ModuleType("scripts.lakehouse.session")
    vars(session).update(
        CATALOG="hai_lakehouse", spark_session=lambda *_a, **_k: types.SimpleNamespace(sql=spark.sql, stop=lambda: None), job_memory=lambda: "1g"
    )
    monkeypatch.setitem(sys.modules, "scripts.lakehouse.session", session)


def checkout(root: Path, tables: list[str], sources: str = SOURCES_TEXT) -> Path:
    """A small checkout with a table map and a sources file; returns the table map path."""
    (root / "config/lakehouse").mkdir(parents=True)
    (root / "dbt/models/silver/staging").mkdir(parents=True)
    table_map = root / TABLE_MAP_FILE
    table_map.write_text(json.dumps({"tables": [{"table": name} for name in tables]}))
    (root / SOURCES_FILE).write_text(sources)
    return table_map


def test_a_bronze_table_no_silver_source_declares_is_not_pinned(tmp_path: Path) -> None:
    table_map = checkout(tmp_path, ["alpha", "beta", "gamma_unused"])
    tables = manifest_source.mapped_tables(table_map)
    check(
        tables == ["alpha", "beta", *LOADERS],
        "the pin lists the declared tables and the five loader tables silver reads, not the undeclared one",
    )
    spark = FakeSpark({"alpha": "1", "beta": "2", **LOADER_SNAPSHOTS})
    check(
        pins.current_snapshots(spark, "hai_lakehouse", "bronze", tables) == {"alpha": "1", "beta": "2", **LOADER_SNAPSHOTS},
        "every listed table has its snapshot although the undeclared table is absent",
    )
    check("gamma_unused" not in spark.read, "the undeclared table is never read")


def test_a_declared_source_that_is_missing_still_stops_the_pin(tmp_path: Path) -> None:
    tables = manifest_source.mapped_tables(checkout(tmp_path, ["alpha", "beta", "gamma_unused"]))
    spark = FakeSpark({"alpha": "1", **LOADER_SNAPSHOTS, "gamma_unused": "9"})
    with pytest.raises(pins.PinError, match="bronze table beta cannot be read"):
        pins.current_snapshots(spark, "hai_lakehouse", "bronze", tables)


@pytest.mark.parametrize("command", ["pin", "verify"])
@pytest.mark.parametrize("exists", [False, True], ids=["no table", "no snapshot"])
def test_a_missing_period_table_names_the_run_that_makes_it(
    exists: bool, command: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = manifest_source.from_checkout(declared_checkout(tmp_path / "root", ["alpha", "beta"]), REVISION)
    folder = tmp_path / pins.RUNS / PIN_RUN
    folder.mkdir(parents=True)
    (folder / run_manifest.MANIFEST_NAME).write_bytes(manifest.to_bytes())
    monkeypatch.chdir(tmp_path)
    held: dict[str, Any] = {"alpha": "1", "beta": "2", **LOADER_SNAPSHOTS, "file_periods": None}
    if not exists:
        del held["file_periods"]
    pin_session(FakeSpark(held), monkeypatch)
    monkeypatch.setattr(sys, "argv", ["pins", command, "--run", PIN_RUN])
    check(pins.main() == 1, "a pin without the table passes")
    text = capsys.readouterr().err
    check(all(word in text for word in ("bronze table file_periods", "scripts.lakehouse.bronze --bootstrap-all")) and "Traceback" not in text, text)


@pytest.mark.parametrize("missing", ["beta", "column_map"])
def test_another_missing_table_does_not_name_that_run(missing: str, tmp_path: Path) -> None:
    tables = manifest_source.mapped_tables(checkout(tmp_path, ["alpha", "beta"]))
    held = {name: snapshot for name, snapshot in {"alpha": "1", "beta": "2", **LOADER_SNAPSHOTS}.items() if name != missing}
    with pytest.raises(pins.PinError) as caught:
        pins.current_snapshots(FakeSpark(held), "hai_lakehouse", "bronze", tables)
    check(missing in str(caught.value) and "--bootstrap-all" not in str(caught.value), str(caught.value))


def test_the_pin_has_no_table_the_sources_file_leaves_out_even_when_the_map_lists_it(tmp_path: Path) -> None:
    only_alpha = SOURCES_TEXT.replace("      - name: beta\n", "")
    check(
        manifest_source.mapped_tables(checkout(tmp_path, ["alpha", "beta"], only_alpha)) == ["alpha", *LOADERS],
        "a table the sources file leaves out is not pinned",
    )


def test_a_missing_or_empty_sources_file_refuses_the_pin(tmp_path: Path) -> None:
    table_map = checkout(tmp_path / "empty", ["alpha"], "version: 2\nsources: []\n")
    with pytest.raises(pins.PinError, match="declares no bronze tables"):
        manifest_source.mapped_tables(table_map)
    absent = checkout(tmp_path / "absent", ["alpha"])
    (tmp_path / "absent" / SOURCES_FILE).unlink()
    with pytest.raises(pins.PinError, match="cannot be read"):
        manifest_source.mapped_tables(absent)


def test_the_committed_sources_file_reads_the_same_with_and_without_a_yaml_parser() -> None:
    text = (ROOT / SOURCES_FILE).read_text()
    document = yaml.safe_load(text)
    expected = {table["name"] for source in document["sources"] for table in source["tables"]}
    check(pins.declared_sources(text) == expected, "the standard-library reader finds the same tables as a YAML parser")
    check(len(expected) > 50, "the committed sources file declares its tables")


def test_the_committed_pin_set_is_the_declared_sources_the_table_map_lists() -> None:
    declared = pins.declared_sources((ROOT / SOURCES_FILE).read_text())
    mapped = {entry["table"] for entry in json.loads((ROOT / TABLE_MAP_FILE).read_text())["tables"]}
    tables = manifest_source.mapped_tables(ROOT / TABLE_MAP_FILE)
    check(
        set(tables) == (declared & mapped) | set(LOADERS),
        "the pin is the declared sources the map lists, plus the five loader tables",
    )
    check(tables == sorted(tables), "the pin list is sorted")
    check("hcai_util_workbook_sheet_rows" in mapped, "the table map lists the HCAI utilization sheet table")
    check("hcai_util_workbook_sheet_rows" not in tables, "no silver source declares it, so it is not pinned")
    check(len(tables) < len(mapped | set(LOADERS)), "the pin is smaller than the table map")


def test_a_snapshot_move_of_only_the_stored_copies_table_is_a_difference(tmp_path: Path) -> None:
    tables = manifest_source.mapped_tables(checkout(tmp_path, ["alpha", "beta"]))
    pinned = pins.current_snapshots(FakeSpark({"alpha": "1", "beta": "2", **LOADER_SNAPSHOTS}), "hai_lakehouse", "bronze", tables)
    moved = pins.current_snapshots(FakeSpark({"alpha": "1", "beta": "2", **{**LOADER_SNAPSHOTS, "stored_copies": "5"}}), "hai_lakehouse", "bronze", tables)
    check(pins.differences(pinned, moved) == ["stored_copies: 4 to 5"], f"the move of the stored copies alone is reported: {pins.differences(pinned, moved)}")


class Refused(Exception):
    """The compiler error a dbt macro raises."""


MACROS = ("file_metadata", "copy_counts", "bronze_shape", "canonical_rows")
PROVENANCE_RULE = re.compile(r"macro hai_provenance_required\(\) %\}\s*\{\{ return\((.*?)\) \}\}", re.DOTALL)
COPIES_MODEL = "dbt/models/silver/staging/stg_bronze__file_copies.sql"
REAL_SCENARIOS = {"task": {"task": True, "bounded": True}, "bounded": {"task": False, "bounded": True}, "session": {"task": False, "bounded": False}}
NOT_REAL = (("silver", "publish_fixture", "fixture"), ("silver", "publish_fixture", "fixture_bounded"), ("gold", "real", "pinned_silver_bounded"))


class Config:
    """The ``config`` object of a dbt context: callable in a model, with ``get`` for the options of a test (none is set)."""

    def __call__(self, **_kwargs: Any) -> str:
        return ""

    @staticmethod
    def get(_name: str, default: Any = None) -> Any:
        return default


class Relation(types.SimpleNamespace):
    """A relation as dbt's ``source`` gives it: its database, schema and identifier, rendered as their dotted name."""

    def __str__(self) -> str:
        return f"{self.database}.{self.schema}.{self.identifier}"


COUNT_COLUMNS = ["row_count", "checksum_count", "counted_snapshot", "generation", "load_generation"]  # what a describe of a pinned stand-in lists


def render(
    text: str,
    snapshots: dict[str, str],
    target: str,
    variables: dict[str, Any] | None = None,
    provenance: str = "",
    queries: list[str] | None = None,
    described: list[str] | None = None,
    returns: list[Any] | None = None,
    located: dict[str, tuple[str, str, str]] | None = None,
    answer: Any = None,
    others: list[dict[str, str]] | None = None,
) -> str:
    """A model or a call of macros rendered as one template with a stand-in dbt context, as dbt renders them for ``target`` and its ``--vars``.
    ``described`` is what a ``describe`` of the pinned snapshot lists (the copies table's count columns by default); ``returns`` collects macro values.
    ``located`` gives a bronze source another database, schema and identifier than ``lakehouse.bronze.<name>``; ``answer`` gives the rows of a query it
    answers (None for the others); ``others`` adds sources of other groups to the project graph (``source_name``, ``name`` and the relation's parts)."""
    queries = [] if queries is None else queries
    returns = [] if returns is None else returns
    located = located or {}
    environment = {"HAI_BUILD_PINS_JSON": json.dumps(snapshots), "HAI_PROVENANCE_REQUIRED": provenance}

    def run_query(sql: str) -> types.SimpleNamespace:
        queries.append(sql)
        names = COUNT_COLUMNS if described is None else described
        answered = None if answer is None else answer(sql)
        if answered is not None:
            return types.SimpleNamespace(rows=answered)
        return types.SimpleNamespace(
            rows=[(name,) for name in names] if "describe" in sql.lower() else [(0,)] if sql.startswith("select count(*) from") else []
        )

    def relation(table: str) -> Relation:
        database, schema, identifier = located.get(table, ("lakehouse", "bronze", table))
        return Relation(database=database, schema=schema, identifier=identifier)

    names = {"t_a", "t_b", *snapshots, *located}
    sources = {f"source.hai.bronze.{name}": {"source_name": "bronze", "name": name, **vars(relation(name))} for name in names}
    sources.update({f"source.hai.{node['source_name']}.{node['name']}": node for node in others or []})
    graph = types.SimpleNamespace(sources=sources)

    def refuse(message: str) -> None:
        raise Refused(message)

    def give(value: Any) -> str:
        returns.append(value)
        return ""

    given = {"copy_tables": {"t_a": "fam"}, **(variables or {})}
    context: dict[str, Any] = {
        "target": types.SimpleNamespace(name=target),
        "env_var": lambda name, default="": environment.get(name, default),
        "fromjson": json.loads,
        "source": lambda _schema, table: relation(table),
        "graph": graph,
        "ref": lambda name: name,
        "var": lambda name, *default: given[name] if name in given else default[0],
        "modules": types.SimpleNamespace(re=re),
        "config": Config(),
        "execute": True,
        "return": give,
        "run_query": run_query,
        "exceptions": types.SimpleNamespace(raise_compiler_error=refuse),
    }
    macros = "".join((ROOT / f"dbt/macros/{name}.sql").read_text() for name in MACROS)
    jinja: Any = importlib.import_module("jinja2")
    environment_ = jinja.Environment(undefined=jinja.StrictUndefined, extensions=["jinja2.ext.do"])
    # The rule of the real macro (``hai_provenance_required`` in build_provenance.sql), evaluated here because a stand-in ``return`` cannot leave a macro.
    found = PROVENANCE_RULE.search((ROOT / "dbt/macros/build_provenance.sql").read_text())
    if found is None:
        raise AssertionError("build_provenance.sql has no hai_provenance_required rule")
    rule = environment_.compile_expression(found.group(1))
    context["hai_provenance_required"] = lambda: bool(rule(**context))
    return environment_.from_string(macros + text).render(**context)


def pinned_guard_read(query: str) -> bool:
    """True when a guard query reads the pinned copies snapshot, or only the pinned metadata snapshot (the describe of its load generation column)."""
    return (
        "stored_copies at (version => 77)" in query
        or query == "select column_name from (describe select * from lakehouse.bronze.file_metadata at (version => 3))"
    )


def render_file_copies(
    snapshots: dict[str, str],
    target: str = "lakehouse",
    variables: dict[str, Any] | None = None,
    provenance: str = "1",
    described: list[str] | None = None,
    answer: Any = None,
) -> tuple[str, list[str]]:
    """The copies model rendered with its macros: the SQL it selects and the queries its count guard runs."""
    queries: list[str] = []
    return render((ROOT / COPIES_MODEL).read_text(), snapshots, target, variables, provenance, queries, described, answer=answer), queries


def real_silver_builds(tmp_path: Path) -> dict[str, tuple[str, dict[str, Any]]]:
    """Each real silver build the selector makes (a task, a bounded session, an unbounded session) run through ``pipeline_build.main``: the dbt target it
    selects and the ``--vars`` it passes."""
    engine: Any = importlib.import_module("scripts.orchestration.ecs_engine_cases")
    found = {}
    for name, flags in REAL_SCENARIOS.items():
        folder = tmp_path / name
        folder.mkdir()
        captured = engine.build(folder, engine.environment(folder, **flags))
        arguments = captured["arguments"]
        found[name] = (captured["target"], json.loads(arguments[arguments.index("--vars") + 1]) if "--vars" in arguments else {})
    return found


def test_every_real_silver_build_the_selector_makes_reads_the_pinned_snapshots(tmp_path: Path) -> None:
    builds = real_silver_builds(tmp_path)
    check(
        {target for target, _ in builds.values()} == {"lakehouse_task", "lakehouse_session_bounded", "lakehouse_session"},
        f"the selector's real profiles: {builds}",
    )
    for name, (target, variables) in builds.items():
        sql, queries = render_file_copies({"file_metadata": "3", "stored_copies": "77", "t_a": "9"}, target, variables)
        check("lakehouse.bronze.stored_copies at (version => 77)" in sql, f"{name} ({target}): the copies model reads the pinned snapshot: {sql}")
        check(queries != [] and all(pinned_guard_read(query) for query in queries), f"{name} ({target}): the guard reads it too: {queries}")
        metadata = render("{{ file_metadata_source() }}", {"file_metadata": "3"}, target, variables)
        check("lakehouse.bronze.file_metadata at (version => 3)" in metadata, f"{name} ({target}): the generation is read at its pin: {metadata}")
        rows = render("{{ canonical_rows('t_a') }}", {"t_a": "9"}, target, variables)
        check("select * from lakehouse.bronze.t_a at (version => 9)" in rows, f"{name} ({target}): the canonical rows read the pinned snapshot: {rows}")
        projected = render("{{ bronze_source_rows('t_a', ['_object_key'], 'present') }}", {"t_a": "9"}, target, variables)
        check(
            "lakehouse.bronze.t_a at (version => 9)" in projected, f"{name} ({target}): the rows a projection reads come from the pinned snapshot: {projected}"
        )


def test_the_shape_check_reads_the_columns_and_the_count_of_the_pinned_snapshot() -> None:
    queries: list[str] = []
    shape = "{{ bronze_shape('t_a', ['_object_key', 'extra']) }}"
    with pytest.raises(
        Refused, match="does not have the columns"
    ):  # the stand-in ``return`` does not leave the macro, so the count of 0 rows goes on to refuse
        render(shape, {"t_a": "9"}, "lakehouse_task", {"pinned_bronze_reads": True}, queries=queries, described=["_object_key"])
    check(
        queries
        == [
            "select column_name from (describe select * from lakehouse.bronze.t_a at (version => 9))",
            "select count(*) from lakehouse.bronze.t_a at (version => 9)",
        ],
        f"the shape check reads the columns and the count of the pinned snapshot: {queries}",
    )


def test_a_pinned_snapshot_without_a_column_and_without_rows_is_empty_whatever_the_current_table_has() -> None:
    returned: list[Any] = []
    with pytest.raises(Refused, match="does not have the columns"):  # the stand-in ``return`` does not leave the macro
        render(
            "{{ bronze_shape('t_a', ['_object_key', 'extra']) }}",
            {"t_a": "9"},
            "lakehouse_task",
            {"pinned_bronze_reads": True},
            described=["_object_key"],
            returns=returned,
        )
    check(returned[:1] == ["empty"], f"the current table has the column, the pinned snapshot has not and holds no row: {returned}")
    returned.clear()
    with pytest.raises(Refused):  # the stand-in ``return`` does not leave the macro, so the code after the first value runs on
        render(
            "{{ bronze_shape('t_a', ['_object_key']) }}",
            {"t_a": "9"},
            "lakehouse_task",
            {"pinned_bronze_reads": True},
            described=["_object_key"],
            returns=returned,
        )
    check(returned[:1] == ["present"], f"a pinned snapshot with every column is present: {returned}")


def test_a_real_silver_build_without_a_table_pin_refuses_for_every_profile(tmp_path: Path) -> None:
    for name, (target, variables) in real_silver_builds(tmp_path).items():
        with pytest.raises(Refused, match="must pin bronze.t_a"):
            render("{{ canonical_rows('t_a') }}", {"file_metadata": "3"}, target, variables)
        check(name, "refused")


def test_the_launcher_profile_and_a_provenance_launch_read_pinned_snapshots_on_any_profile() -> None:
    sql, _queries = render_file_copies({"file_metadata": "3", "stored_copies": "77", "t_a": "9"}, "lakehouse")
    check("stored_copies at (version => 77)" in sql, "the default lakehouse profile reads the pin")
    flagged = render("{{ canonical_rows('t_a') }}", {"t_a": "9"}, "some_new_profile", provenance="1")
    check("at (version => 9)" in flagged, "a launch that carries the provenance values reads the pin whatever its profile is called")


def test_a_hand_run_of_the_default_lakehouse_profile_without_the_pin_switches_refuses_unpinned_reads() -> None:
    with pytest.raises(Refused, match="must pin bronze.t_a"):
        render("{{ canonical_rows('t_a') }}", {"file_metadata": "3"}, "lakehouse")
    sql = render("{{ canonical_rows('t_a') }}", {"t_a": "9"}, "lakehouse")
    check("lakehouse.bronze.t_a at (version => 9)" in sql, f"the default profile reads the pin: {sql}")


def source_test_subquery(relation: types.SimpleNamespace, snapshots: dict[str, str], target: str, variables: dict[str, Any] | None = None) -> str:
    """The relation that the project's generic tests of a bronze source read for ``relation`` (``bronze_source_read``)."""
    returned: list[Any] = []
    render("{{ bronze_source_read(var('relation')) }}", snapshots, target, {**(variables or {}), "relation": relation}, returns=returned)
    return str(returned[0]).strip()


def test_a_generated_test_of_a_bronze_source_reads_the_pinned_snapshot(tmp_path: Path) -> None:
    bronze = types.SimpleNamespace(database="lakehouse", schema="bronze", identifier="t_a")
    sql = source_test_subquery(bronze, {"t_a": "9"}, "lakehouse_task", {"pinned_bronze_reads": True})
    check(sql == "lakehouse.bronze.t_a at (version => 9)", f"the test reads the pinned snapshot: {sql}")
    for name, (target, variables) in real_silver_builds(tmp_path).items():
        found = source_test_subquery(bronze, {"t_a": "9"}, target, variables)
        check("at (version => 9)" in found, f"{name} ({target}): the generated source test reads the pinned snapshot: {found}")
    with pytest.raises(Refused, match="must pin bronze.t_a"):
        source_test_subquery(bronze, {"file_metadata": "3"}, "lakehouse_task", {"pinned_bronze_reads": True})
    silver = types.SimpleNamespace(database="lakehouse", schema="silver", identifier="stg_t_a")
    for variables in ({"pinned_bronze_reads": True}, {}):
        with pytest.raises(Refused, match="is no bronze source"):
            source_test_subquery(silver, {}, "lakehouse_task", variables)
    with pytest.raises(Refused, match="takes no where option"):
        render("{{ bronze_source_read('(select * from lakehouse.bronze.t_a where true) dbt_subquery') }}", {"t_a": "9"}, "lakehouse_task")
    check(source_test_subquery(bronze, {}, "fixture") == "lakehouse.bronze.t_a", "a build that is not real reads the source as it is")


def test_a_build_that_is_not_real_reads_the_tables_as_they_are(tmp_path: Path) -> None:
    engine: Any = importlib.import_module("scripts.orchestration.ecs_engine_cases")
    for index, (layer, mode, expected) in enumerate(NOT_REAL):
        folder = tmp_path / f"not_real_{index}"
        folder.mkdir()
        values = engine.environment(folder, task=False, bounded=expected.endswith("bounded"))
        values["STAGING_E2E_CASE"] = str(folder)
        captured = engine.build(folder, values, mode=mode, layer=layer)
        arguments = captured["arguments"]
        variables = json.loads(arguments[arguments.index("--vars") + 1]) if "--vars" in arguments else {}
        check(captured["target"] == expected, f"the selector picks {expected} for {layer} {mode}: {captured['target']}")
        sql = render("{{ canonical_rows('t_a') }}", {"t_a": "9"}, captured["target"], variables)
        check("at (version" not in sql and "from lakehouse.bronze.t_a" in sql, f"{expected} reads the table as it is: {sql}")


def test_the_copies_model_and_its_count_guard_read_the_pinned_copies_snapshot() -> None:
    sql, queries = render_file_copies({"file_metadata": "3", "stored_copies": "77", "t_a": "9"})
    check("lakehouse.bronze.stored_copies at (version => 77)" in sql, "the model reads the pinned snapshot of the stored copies")
    check(queries != [] and all(pinned_guard_read(query) for query in queries), f"the count guard reads the same pinned snapshot: {queries}")
    check(re.search(r"stored_copies(?! at \(version => 77\))", sql.replace("-- ", "")) is None, "no read of the stored copies is left unpinned")


def test_a_lakehouse_build_without_a_stored_copies_pin_refuses() -> None:
    with pytest.raises(Refused, match="must pin bronze.stored_copies"):
        render_file_copies({"file_metadata": "3"})
    sql, _queries = render_file_copies({}, target="fixture", provenance="")
    check("at (version" not in sql, "a synthetic fixture without a catalog pin reads the table as it is")


BRONZE_READ = re.compile(r'"lakehouse"\."bronze"\."([a-z0-9_]+)"( at \(version => [0-9]+\))?')


def test_every_bronze_read_of_the_compiled_project_is_pinned_in_a_real_build(tmp_path: Path) -> None:
    pins_text = json.dumps({table: "5" for table in manifest_source.mapped_tables(ROOT / TABLE_MAP_FILE)})
    environment = {
        "DUCKDB_MEMORY_LIMIT": "1GB",
        "JOB_THREADS": "1",
        "HAI_BUILD_PINS_JSON": pins_text,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        **dbt_package_archive.dbt_setting(ROOT / "dbt"),
    }
    arguments = [
        "compile",
        "--target",
        "lint",
        "--vars",
        json.dumps({"pinned_bronze_reads": True}),
        "--project-dir",
        str(ROOT / "dbt"),
        "--profiles-dir",
        str(ROOT / "dbt"),
    ]
    arguments += ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs"), "--no-partial-parse"]
    done = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), arguments, env=environment, timeout=600)
    check(done.returncode == 0, f"the project compiles for a real build: {(done.stdout + done.stderr)[-400:]}")
    reads: dict[str, set[bool]] = {}
    sources = 0
    for path in (tmp_path / "target/compiled").rglob("*.sql"):
        sources += "_bronze__sources.yml" in path.parts
        code = "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("--"))
        for table, version in BRONZE_READ.findall(code):
            reads.setdefault(table, set()).add(bool(version))
    check(len(reads) > 50, f"the compiled project reads its bronze tables: {len(reads)}")
    check(sources > 200, f"the tests that dbt generates from the source file are compiled and audited too: {sources}")
    unpinned = {table for table, versions in reads.items() if False in versions}
    check(
        unpinned == set(), f"no compiled read of a bronze table, a generated source test or a handwritten test included, reads it as it is: {sorted(unpinned)}"
    )
    check(
        {"column_map", "file_preambles"} <= set(reads) and {"column_map", "file_preambles"} <= set(manifest_source.mapped_tables(ROOT / TABLE_MAP_FILE)),
        "the pin holds the two tables the tests read",
    )


PIN_RUN = "silver_0a1b2c3d"
POLICY = repr(tuple(LOADERS))
REVISION = "a" * 40
CONTRACT_BODY = {"publish": {"tables": ["silver_one", "silver_two"]}}
SILVER_SETTINGS = {
    "publish": {
        "backup_prefix": "lakehouse/silver/catalog_backups/",
        "branch_prefix": "silver_publish_",
        "maintenance": {"expire_after_days": 7, "orphan_after_days": 7, "retain_sets": 3},
        "namespaces": {"publish_fixture": "silver_e2e", "real": "silver"},
        "runs_table": "publish_runs",
        "tables": {"silver_one": {"merge_key": ["one_key"]}, "silver_two": {"merge_key": ["two_key"]}},
    }
}  # the silver contract holds the publish settings that the run manifest freezes


def declared_checkout(root: Path, tables: list[str], policy: str | None = POLICY) -> Path:
    """A checkout holding every declaration file of a run manifest: the table map, the sources, the three publish contracts and the pin code, under a commit."""
    checkout(root, tables)
    for layer, relative in manifest_source.CONTRACTS.items():
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_text(json.dumps(SILVER_SETTINGS if layer == "silver" else CONTRACT_BODY))
    (root / "scripts/lakehouse").mkdir(parents=True, exist_ok=True)
    (root / manifest_source.PINS_CODE).write_text("" if policy is None else f"PINNED_ALWAYS = {policy}\n")
    (root / ".git").mkdir()
    (root / ".git/HEAD").write_text(REVISION + "\n")
    return root


def wipe_declarations(root: Path) -> None:
    """Move or delete every declaration file of the checkout, as a later checkout of another revision would."""
    for relative in ("config", "data_contracts", "dbt", "scripts"):
        shutil.rmtree(root / relative)


class Submitter:
    """The part of a launcher that a pin submit and its completion use: the real methods over a runs root."""

    new_attempt: Any
    record_pins: Any
    run_manifest_of: Any
    safe_read: Any

    def __init__(self, runs_root: Path) -> None:
        self.cfg = types.SimpleNamespace(runs_root=runs_root)
        self.launcher: Any = importlib.import_module("orchestration.launcher")
        self.owner_generation = self.launcher.Launcher.owner_generation
        for name in ("freeze_manifest", "run_manifest_of", "record_pins", "safe_read", "new_attempt"):
            setattr(self, name, functools.partial(getattr(self.launcher.Launcher, name), self))
        (runs_root / PIN_RUN).mkdir(parents=True)
        self.state: dict[str, Any] = {"runs": {PIN_RUN: {}}, "attempts": {}}

    def submit(
        self, root: Path, launch: str = "pin", template: str = "pin_read", args: list[str] | None = None, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        return self.new_attempt(
            self.state, f"run:{PIN_RUN}", template, launch, ["pin"] if args is None else args, params or {}, request="key", checkout=str(root), seconds=60
        )

    @property
    def run(self) -> dict[str, Any]:
        return dict(self.state["runs"][PIN_RUN])

    def complete(self, tmp_path: Path, attempt: dict[str, Any], document: dict[str, str], printed: dict[str, Any] | None = None) -> dict[str, Any]:
        """The run record after ``record_pins`` read the pins file of ``document`` that the writer printed ``printed`` for (by default the true digests)."""
        data = (json.dumps(document, sort_keys=True, indent=2) + "\n").encode()
        (self.cfg.runs_root / PIN_RUN / "pins.json").write_bytes(data)
        manifest = self.cfg.runs_root / PIN_RUN / run_manifest.MANIFEST_NAME
        receipt = {
            "sha256": hashlib.sha256(data).hexdigest(),
            "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest() if manifest.exists() else "0" * 64,
        }
        logs = tmp_path / f"logs_{len(list(tmp_path.iterdir()))}"
        logs.mkdir()
        (logs / "stdout.txt").write_text(json.dumps(printed or receipt) + "\n")
        attempt |= {"log_tail": str(logs / "tail"), "id": "attempt1"}
        self.record_pins(self.state, attempt)
        return self.run


def accepted(run: dict[str, Any]) -> bool:
    return "pins_sha256" in run and "pins_error" not in run


def test_the_launcher_judges_a_pin_file_by_the_manifest_whatever_the_checkout_becomes_after_submit(tmp_path: Path) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta", "gamma_unused"])
    submitter = Submitter(tmp_path / "runs")
    attempt = submitter.submit(root)
    wipe_declarations(root)  # every declaration moved or deleted after the submit
    run = submitter.complete(tmp_path, attempt, dict.fromkeys(["alpha", "beta", *LOADERS], "1"))
    check(accepted(run), f"a valid pin file is accepted though every declaration of the checkout is gone: {run}")
    check(run["manifest_sha256"] == run_manifest.digest((tmp_path / "runs" / PIN_RUN / run_manifest.MANIFEST_NAME).read_bytes()), "the digest is the file's")


def test_a_pin_file_that_is_not_the_manifests_set_is_refused(tmp_path: Path) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta", "gamma_unused"])
    submitter = Submitter(tmp_path / "runs")
    attempt = submitter.submit(root)
    run = submitter.complete(tmp_path, attempt, dict.fromkeys(["alpha", "beta", "file_metadata"], "1"))
    check("pins_sha256" not in run and "does not hold the mapped table set" in run["pins_error"], f"an earlier set is refused: {run}")
    run = submitter.complete(tmp_path, attempt, dict.fromkeys(["alpha", "beta", "gamma_unused", *LOADERS], "1"))
    check("pins_sha256" not in run and "does not hold the mapped table set" in run["pins_error"], f"a longer set is refused: {run}")


def test_the_writers_set_follows_the_pin_policy_of_the_revision_that_made_the_manifest(tmp_path: Path) -> None:
    earlier = declared_checkout(tmp_path / "earlier", ["alpha", "beta"], '("file_metadata",)')
    submitter = Submitter(tmp_path / "runs_a")
    run = submitter.complete(tmp_path, submitter.submit(earlier), dict.fromkeys(["alpha", "beta", "file_metadata"], "1"))
    check(accepted(run), f"a pin file of the earlier policy's own set is recorded: {run}")
    none = declared_checkout(tmp_path / "none", ["alpha", "beta"], None)
    submitter = Submitter(tmp_path / "runs_b")
    run = submitter.complete(tmp_path, submitter.submit(none), dict.fromkeys(["alpha", "beta", "file_metadata"], "1"))
    check(accepted(run), f"a revision whose pin code names no policy pinned the file metadata table only: {run}")


def test_a_second_attempt_of_the_run_keeps_the_manifest_of_the_first(tmp_path: Path) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta"])
    submitter = Submitter(tmp_path / "runs")
    first = submitter.submit(root)
    sha = submitter.run["manifest_sha256"]
    wipe_declarations(root)  # the checkout lost every declaration file after the first submit: the run has its manifest and needs none
    second = submitter.submit(root, "pin2")
    check(submitter.run["manifest_sha256"] == sha, "a later attempt of the run reuses the run's one manifest and reads no declaration file of the checkout")
    run = submitter.complete(tmp_path, second, dict.fromkeys(["alpha", "beta", *LOADERS], "1"))
    check(accepted(run) and first["id"] != second["id"], f"the set of the first manifest decides: {run}")


def test_a_submit_whose_checkout_lacks_a_declaration_is_a_refusal_not_a_file_error(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    for missing in (manifest_source.BRONZE_MAP, manifest_source.SOURCES, manifest_source.PINS_CODE, manifest_source.CONTRACTS["gold"]):
        root = declared_checkout(tmp_path / missing.replace("/", "_"), ["alpha"])
        (root / missing).unlink()
        submitter = Submitter(tmp_path / f"runs_{missing.replace('/', '_')}")
        with pytest.raises(launcher.LauncherError, match="run manifest cannot be made"):
            submitter.submit(root)
        check(not submitter.state["attempts"] and "manifest_sha256" not in submitter.run, "a refused submit records nothing")
    absent = Submitter(tmp_path / "runs_absent")
    with pytest.raises(launcher.LauncherError, match="run manifest cannot be made"):
        absent.submit(tmp_path / "no_such_checkout")


def test_a_run_or_a_retained_attempt_without_a_manifest_is_refused_with_a_drain_instruction(tmp_path: Path) -> None:
    submitter = Submitter(tmp_path / "runs")
    retained: dict[str, Any] = {
        "id": "old",
        "owner": f"run:{PIN_RUN}",
        "template": "pin_read",
        "pin_tables": ["alpha", "file_metadata"],
    }  # frozen by an earlier round
    run = submitter.complete(tmp_path, retained, {"alpha": "1", "file_metadata": "2"})
    check("pins_sha256" not in run and "no run manifest" in run["pins_error"] and "drain it" in run["pins_error"], f"{run}")
    (tmp_path / "runs" / PIN_RUN / run_manifest.MANIFEST_NAME).write_bytes(
        manifest_source.from_checkout(declared_checkout(tmp_path / "other", ["alpha"]), REVISION).to_bytes()
    )
    run = submitter.complete(tmp_path, retained, {"alpha": "1", "file_metadata": "2"})
    check("pins_sha256" not in run and "drain it" in run["pins_error"], f"a run with no recorded manifest is refused even when its folder holds one: {run}")
    root = declared_checkout(tmp_path / "root", ["alpha"])
    sub = Submitter(tmp_path / "runs2")
    attempt = sub.submit(root)
    (tmp_path / "runs2" / PIN_RUN / run_manifest.MANIFEST_NAME).unlink()
    run = sub.complete(tmp_path, attempt, dict.fromkeys(["alpha", *LOADERS], "1"))
    check("pins_sha256" not in run and "no run manifest" in run["pins_error"], f"a run whose manifest file is gone is refused: {run}")


def test_a_manifest_changed_after_submit_or_not_read_by_the_writer_is_refused(tmp_path: Path) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta"])
    submitter = Submitter(tmp_path / "runs")
    attempt = submitter.submit(root)
    pinned = dict.fromkeys(["alpha", "beta", *LOADERS], "1")
    run = submitter.complete(tmp_path, attempt, pinned, printed={"sha256": "0" * 64, "manifest_sha256": "1" * 64})
    check("pins_sha256" not in run and "did not read the run's manifest" in run["pins_error"], f"a writer that read another manifest: {run}")
    path = tmp_path / "runs" / PIN_RUN / run_manifest.MANIFEST_NAME
    changed = json.loads(path.read_text())
    changed["pin_tables"] = changed["pin_tables"][:-1]
    path.write_text(json.dumps(changed))
    run = submitter.complete(tmp_path, attempt, pinned)
    check("pins_sha256" not in run and "bytes changed" in run["pins_error"], f"a manifest rewritten after the submit: {run}")


def test_pin_acceptance_takes_the_publication_tables_from_the_manifest_not_the_checkout(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    protocol: Any = importlib.import_module("orchestration.pipeline_protocol")
    root = declared_checkout(tmp_path / "root", ["alpha"])
    submitter = Submitter(tmp_path / "runs")
    pin_attempt = submitter.submit(root, "pin_silver", "pipeline_spark", ["pin"], {"job": "pin_silver"})
    wipe_declarations(root)  # the contract files of the checkout are gone, as after a later checkout
    folder = tmp_path / "runs" / PIN_RUN
    record = {
        "schema": 1,
        "run_id": PIN_RUN,
        "mode": "real",
        "namespace": protocol.source_namespace("silver", "real"),
        "source_run_id": "silver_0a1b2c3d",
        "snapshot_set": {"silver_one": 11, "silver_two": 12},
    }
    data = (json.dumps(record, sort_keys=True) + "\n").encode()
    (folder / "silver_pins.json").write_bytes(data)
    (tmp_path / "out").mkdir()
    (tmp_path / "out/stdout.txt").write_text(json.dumps({"sha256": hashlib.sha256(data).hexdigest()}) + "\n")
    pin_attempt |= {
        "id": "a1",
        "phase": "ended",
        "reason": "exited",
        "exit_code": 0,
        "cancel_intent": None,
        "generation": 1,
        "log_tail": str(tmp_path / "out/tail"),
    }
    submitter.state |= {"readers": {f"silver:{PIN_RUN}": {"owner_run": PIN_RUN}}, "guards": {}}
    submitter.state["attempts"]["a1"] = pin_attempt
    submitter.state["runs"][PIN_RUN] |= {"run_id": PIN_RUN, "mode": "real", "generation": 1}
    ctx = types.SimpleNamespace(state=submitter.state, params={"attempt_id": "a1"}, principal={"run_id": PIN_RUN})
    stand_in = types.SimpleNamespace(cfg=submitter.cfg, run_manifest_of=submitter.run_manifest_of, safe_read=submitter.safe_read)
    for name in ("pipeline_params", "require_no_maintenance_fence"):
        setattr(stand_in, name, getattr(launcher.Launcher, name))
    for name in ("run_entry", "pipeline_attempt"):
        setattr(stand_in, name, functools.partial(getattr(launcher.Launcher, name), stand_in))
    result = launcher.Launcher.accept_source_pin(stand_in, ctx, "silver")
    check(result["sha256"] == hashlib.sha256(data).hexdigest(), f"{result}")
    record["snapshot_set"].pop("silver_two")
    short = (json.dumps(record, sort_keys=True) + "\n").encode()
    (folder / "silver_pins.json").write_bytes(short)
    (tmp_path / "out/stdout.txt").write_text(json.dumps({"sha256": hashlib.sha256(short).hexdigest()}) + "\n")
    with pytest.raises(launcher.LauncherError, match="does not name exactly the publication tables"):
        launcher.Launcher.accept_source_pin(stand_in, ctx, "silver")
    submitter.state["runs"][PIN_RUN].pop("manifest_sha256")
    with pytest.raises(launcher.LauncherError, match="drain it"):
        launcher.Launcher.accept_source_pin(stand_in, ctx, "silver")


def test_the_pin_writer_reads_the_manifest_and_no_declaration_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta", "gamma_unused"])
    manifest = manifest_source.from_checkout(root, REVISION)
    runs = tmp_path / "work" / pins.RUNS / PIN_RUN
    runs.mkdir(parents=True)
    (runs / run_manifest.MANIFEST_NAME).write_bytes(manifest.to_bytes())
    wipe_declarations(root)
    work = tmp_path / "work"  # a working folder that holds no declaration file at all
    monkeypatch.chdir(work)
    spark = FakeSpark({name: str(index + 1) for index, name in enumerate(manifest.pin_tables)})
    pin_session(spark, monkeypatch)
    monkeypatch.setattr(sys, "argv", ["pins", "pin", "--run", PIN_RUN])
    printed = io.StringIO()
    monkeypatch.setattr(sys, "stdout", printed)
    check(pins.main() == 0, "the pin is written")
    receipt = json.loads(printed.getvalue())
    check(receipt["manifest_sha256"] == run_manifest.digest(manifest.to_bytes()), "the writer says which manifest it read")
    check(set(json.loads((runs / "pins.json").read_text())) == set(manifest.pin_tables), "the pins are the manifest's tables")
    check(not any(name in spark.read for name in ("gamma_unused",)), "a table that the manifest leaves out is never read")


def test_the_pin_writer_refuses_a_run_without_a_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    work = tmp_path / "work"
    (work / pins.RUNS / PIN_RUN).mkdir(parents=True)
    monkeypatch.chdir(work)
    session = types.ModuleType("scripts.lakehouse.session")
    monkeypatch.setitem(sys.modules, "scripts.lakehouse.session", session)
    monkeypatch.setattr(sys, "argv", ["pins", "pin", "--run", PIN_RUN])
    check(pins.main() == 1, "no manifest, no pin")
    check("no run manifest" in capsys.readouterr().err, "the refusal says there is no manifest")


def test_the_manifest_is_written_into_a_run_folder_that_does_not_exist_yet_and_only_once(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    manifest = manifest_source.from_checkout(declared_checkout(tmp_path / "root", ["alpha"]), REVISION)
    folder = tmp_path / "runs" / PIN_RUN
    first = launcher.run_manifest_bytes(folder, manifest)
    check(first == manifest.to_bytes() and (folder / run_manifest.MANIFEST_NAME).read_bytes() == first, "the first call writes the manifest and the folder")
    other = manifest_source.from_checkout(declared_checkout(tmp_path / "other", ["alpha", "beta"]), REVISION)
    check(launcher.run_manifest_bytes(folder, other) == first, "a second call adopts the manifest that is there and writes no other")
    (folder / run_manifest.MANIFEST_NAME).write_text("{")
    with pytest.raises(run_manifest.ManifestError):
        launcher.run_manifest_bytes(folder, manifest)


# --- dbt admission is bound to the run manifest ---


def admitted_run(tmp_path: Path, tables: list[str], *, manifest: bool = True, pinned: list[str] | None = None, sources: str | None = None) -> dict[str, Any]:
    """A real transform run as the launcher records it at dbt admission: a test registry, a complete snapshot copy, the accepted pins and, unless
    ``manifest`` is false, the run manifest of revision ``a…`` made at submit. The checkout's HEAD is another revision (``b…``)."""
    provenance: Any = importlib.import_module("scripts.lakehouse.provenance")
    declared = declared_checkout(tmp_path / "declared", tables)
    registry, runs = tmp_path / "registry", tmp_path / "runs"
    registry.mkdir()
    (registry / "registry_id").write_text(json.dumps({"kind": "test", "registry_id": "fixture"}))
    (registry / "launcher_test.json").write_text(json.dumps({"runs_root": str(runs)}))
    snapshot = runs / PIN_RUN / "snapshots" / "copy"
    (snapshot / "project/models/silver/staging").mkdir(parents=True)
    (snapshot / "packages").mkdir()
    (snapshot / "project/models/silver/staging/_bronze__sources.yml").write_text(SOURCES_TEXT if sources is None else sources)
    (registry / "registry.json").write_text(
        json.dumps({"copies": {"copy": {"run": PIN_RUN, "phase": "complete", "dbt_tree_sha256": provenance.tree_digest(snapshot)}}})
    )
    made = manifest_source.from_checkout(declared, REVISION)
    data = json.dumps(dict.fromkeys(made.pin_tables if pinned is None else pinned, "5"), sort_keys=True).encode()
    (runs / PIN_RUN / "pins.json").write_bytes(data)
    head = tmp_path / "checkout"
    (head / ".git").mkdir(parents=True)
    (head / ".git/HEAD").write_text("b" * 40 + "\n")
    run = {
        "run_id": PIN_RUN,
        "mode": "real",
        "domain": "transform",
        "checkout": str(head),
        "registry_path": str(registry),
        "snapshot": "copy",
        "pins_sha256": hashlib.sha256(data).hexdigest(),
    }
    if manifest:
        (runs / PIN_RUN / run_manifest.MANIFEST_NAME).write_bytes(made.to_bytes())
        run["manifest_sha256"] = run["pins_manifest_sha256"] = run_manifest.digest(made.to_bytes())
    return run


def test_dbt_admission_refuses_a_retained_run_without_a_manifest_with_the_drain_instruction(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    run = admitted_run(tmp_path, ["alpha", "beta"], manifest=False)
    with pytest.raises(launcher.LauncherError, match="no run manifest.*drain it"):
        launcher.provenance_vars(run)


def test_dbt_admission_takes_the_revision_and_the_pin_set_from_the_manifest(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    provenance: Any = importlib.import_module("scripts.lakehouse.provenance")
    run = admitted_run(tmp_path, ["alpha", "beta"])
    values = launcher.provenance_vars(run)
    manifest = run_manifest.read_file(tmp_path / "runs" / PIN_RUN / run_manifest.MANIFEST_NAME)
    check(values[provenance.VARIABLE_REVISION] == REVISION, f"the build revision is the checkout's, not the manifest's: {values[provenance.VARIABLE_REVISION]}")
    check(sorted(json.loads(values[provenance.VARIABLE_PINS_JSON])) == list(manifest.pin_tables), "the pins dbt reads are the manifest's exact set")


def test_dbt_admission_refuses_pins_or_a_snapshot_that_the_manifest_does_not_name(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    run = admitted_run(tmp_path / "short", ["alpha", "beta"], pinned=["alpha", *LOADERS])
    with pytest.raises(launcher.LauncherError, match="pin tables of its run manifest"):
        launcher.provenance_vars(run)
    other_sources = SOURCES_TEXT.replace("      - name: beta\n", "") if "      - name: beta\n" in SOURCES_TEXT else SOURCES_TEXT + "      - name: delta\n"
    run = admitted_run(tmp_path / "sources", ["alpha", "beta"], sources=other_sources)
    with pytest.raises(launcher.LauncherError, match="silver sources of its run manifest"):
        launcher.provenance_vars(run)
    run = admitted_run(tmp_path / "changed", ["alpha", "beta"])
    path = tmp_path / "changed" / "runs" / PIN_RUN / run_manifest.MANIFEST_NAME
    path.write_bytes(path.read_bytes().replace(b"\n", b"\n ", 1))
    with pytest.raises(launcher.LauncherError, match="bytes changed"):
        launcher.provenance_vars(run)


# --- local silver publication reads the publish settings frozen in the run manifest ---

SILVER_CONTRACT_FILE = "data_contracts/lakehouse/silver_publish.json"


def frozen_manifest(tmp_path: Path) -> tuple[Path, str, Any]:
    """The run manifest of this checkout's declaration files, written to a run folder: its path, its digest and the manifest."""
    made = manifest_source.from_checkout(ROOT, REVISION)
    folder = tmp_path / "runs" / PIN_RUN
    folder.mkdir(parents=True)
    (folder / run_manifest.MANIFEST_NAME).write_bytes(made.to_bytes())
    return folder / run_manifest.MANIFEST_NAME, run_manifest.digest(made.to_bytes()), made


def test_the_manifest_freezes_the_silver_publish_settings_and_refuses_settings_that_disagree() -> None:
    made = manifest_source.from_checkout(ROOT, REVISION)
    contract = json.loads((ROOT / SILVER_CONTRACT_FILE).read_text())["publish"]
    check(made.silver_publish == contract, "the manifest holds the silver publish settings of its revision")
    document = json.loads(made.to_bytes())
    document["silver_publish"]["tables"].pop(sorted(document["silver_publish"]["tables"])[0])
    with pytest.raises(run_manifest.ManifestError, match="silver publish settings"):
        run_manifest.parse(json.dumps(document).encode())
    document = json.loads(made.to_bytes())
    document["silver_publish"]["extra"] = 1
    with pytest.raises(run_manifest.ManifestError, match="silver publish settings"):
        run_manifest.parse(json.dumps(document).encode())


def test_the_local_silver_producer_reads_the_frozen_settings_and_no_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import silver_publish

    path, digest, _ = frozen_manifest(tmp_path)
    expected = silver_publish.publish_plan("real")
    monkeypatch.setattr(silver_publish, "CONTRACT", tmp_path / "moved" / "silver_publish.json")  # the contract of the checkout moved after the submit
    check(silver_publish.frozen_plan("real", path, digest) == expected, "the producer's plan is the frozen one")
    with pytest.raises(silver_publish.PublishError, match="run manifest"):
        silver_publish.frozen_plan("real", path, "0" * 64)


def test_the_local_renderer_judges_the_silver_namespace_by_the_frozen_settings(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    _, _, made = frozen_manifest(tmp_path)
    empty = tmp_path / "moved_checkout"
    empty.mkdir()
    check(launcher.publish_contract_problem("silver", "real", empty, made) is None, "the frozen namespace is judged, not the checkout's contract")
    moved = run_manifest.RunManifest(
        **{**made.__dict__, "silver_publish": {**made.silver_publish, "namespaces": {"publish_fixture": "silver_e2e", "real": "gold"}}}
    )
    check("lakehouse/gold/" in str(launcher.publish_contract_problem("silver", "real", empty, moved)), "a frozen namespace outside the prefix is refused")


def test_the_local_silver_publish_render_passes_the_frozen_manifest_to_the_producer(tmp_path: Path) -> None:
    from orchestration import pipeline_render

    path, digest, _ = frozen_manifest(tmp_path)
    folder = path.parent
    (folder / "publish").mkdir()
    (folder / "publish/consumer_result.json").write_text("{}")
    sealed = "a" * 64
    state = {
        "layer_completions": {"silver": {"run_id": PIN_RUN, "generation": 1, "sha256": sealed}},
        "layer_exports": {"silver": {"sealed_sha256": sealed, "generation": 1, "sha256": hashlib.sha256(b"{}").hexdigest()}},
        "manifest_sha256": digest,
    }
    for template, params, handler in (
        ("pipeline_publish", {"layer": "silver", "step": "candidates"}, pipeline_render.publish_spec),
        ("pipeline_spark", {"job": "record_silver_snapshot"}, pipeline_render.spark_spec),
        ("pipeline_spark", {"job": "pin_silver"}, pipeline_render.spark_spec),
    ):
        inp = types.SimpleNamespace(template=template, run_folder=folder, run_mode="real", args=(), params=params, pipeline=state, generation=1)
        context = pipeline_render.BuildContext(inp, tmp_path / "checkout", folder, dict(params), state, "offline", {}, [], ["--run", PIN_RUN, "--mode", "real"])
        spec = handler(context)
        found = spec.arguments[spec.arguments.index("--manifest") + 1 :][:3] if "--manifest" in spec.arguments else []
        check(found[:3] == ["/workspace/out/run_manifest.json", "--manifest-sha256", digest], f"{template} {params} passes {spec.arguments}")


# --- a retried submit adopts the manifest file first, and a new manifest is published atomically ---


def test_a_retried_submit_adopts_the_valid_manifest_file_before_it_reads_the_checkout(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    root = declared_checkout(tmp_path / "root", ["alpha", "beta"])
    made = manifest_source.from_checkout(root, REVISION)
    submitter = Submitter(tmp_path / "runs")
    launcher.run_manifest_bytes(tmp_path / "runs" / PIN_RUN, made)  # the first submit wrote the file, and its transaction did not commit
    wipe_declarations(root)  # the checkout changed before the retry
    submitter.submit(root)
    check(submitter.run.get("manifest_sha256") == run_manifest.digest(made.to_bytes()), f"the retry adopted the file of the first submit: {submitter.run}")


def test_a_manifest_whose_write_fails_leaves_no_file_for_a_retry_to_adopt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    root = declared_checkout(tmp_path / "root", ["alpha"])
    submitter = Submitter(tmp_path / "runs")
    original = launcher.os.fsync

    def failing(descriptor: int) -> None:
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(launcher.os, "fsync", failing)
    with pytest.raises(launcher.LauncherError, match="run manifest cannot be made"):
        submitter.submit(root)
    folder = tmp_path / "runs" / PIN_RUN
    check(not (folder / run_manifest.MANIFEST_NAME).exists(), "a manifest whose write failed was published")
    check(sorted(path.name for path in folder.iterdir()) == [], f"the failed write left files: {sorted(path.name for path in folder.iterdir())}")
    monkeypatch.setattr(launcher.os, "fsync", original)
    submitter.submit(root)
    check(run_manifest.read_file(folder / run_manifest.MANIFEST_NAME, submitter.run["manifest_sha256"]).pin_tables, "the retry made and recorded the manifest")


# --- the counts silver reads are those of the copy table snapshot the run pinned ---

COPY_PINS = {"file_metadata": "3", "stored_copies": "77", "t_a": "9"}


def snapshot_query(queries: list[str]) -> list[str]:
    """The guard's queries that compare the snapshot each count was taken at with the run's pins."""
    return [query for query in queries if "counted_snapshot is distinct from" in query]


def test_counts_taken_at_another_snapshot_than_the_copy_tables_pin_are_refused() -> None:
    queries: list[str] = []

    def stale(sql: str) -> list[tuple[str, int]] | None:
        queries.append(sql)
        return [("t_a", 2)] if "counted_snapshot is distinct from" in sql else None

    with pytest.raises(Refused, match=r"another snapshot than the one the run pinned.*t_a \(2 loaded copies\)"):
        render_file_copies(COPY_PINS, answer=stale)
    compared = snapshot_query(queries)
    check(len(compared) == 1, f"the guard compares the snapshot of the counts with the pins: {queries}")
    check("table_name = 't_a' and counted_snapshot is distinct from '9'" in compared[0], f"each copy table is compared with its own pin: {compared}")
    check("'77'" not in compared[0].split(" where ", 1)[1], f"never with the pin of the copies table itself: {compared}")
    check("stored_copies at (version => 77)" in compared[0], f"the comparison reads the pinned copies snapshot: {compared}")


def test_counts_of_the_pinned_snapshots_build_and_a_build_that_is_not_real_compares_nothing() -> None:
    sql, queries = render_file_copies(COPY_PINS)
    check(len(snapshot_query(queries)) == 1 and "stored_copies at (version => 77)" in sql, f"a consistent pin set builds: {queries}")
    _sql, queries = render_file_copies({}, target="fixture", provenance="")
    check(snapshot_query(queries) == [], f"a synthetic fixture has no pins to compare: {queries}")


def test_a_copy_table_the_run_did_not_pin_or_counts_without_their_snapshot_are_refused() -> None:
    with pytest.raises(Refused, match="must pin bronze.t_a"):
        render_file_copies({"file_metadata": "3", "stored_copies": "77"})
    with pytest.raises(Refused, match="has no counted_snapshot column"):
        render_file_copies(COPY_PINS, described=["row_count", "checksum_count", "generation"])
    copies = (ROOT / "dbt/macros/copy_counts.sql").read_text()
    check("counted_snapshot is null" in copies, "a loaded copy without the snapshot of its counts is uncounted")


# --- a run is bound to one physical relation and to the manifest its pins were taken under ---

MOVED = SOURCES_TEXT.replace("  - name: bronze\n", "  - name: bronze\n    schema: silver\n").replace("    schema: bronze\n", "")


def test_dbt_admission_refuses_a_snapshot_whose_bronze_relation_moved_under_the_same_names(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    check(MOVED != SOURCES_TEXT and run_manifest.declared_sources(MOVED) == run_manifest.declared_sources(SOURCES_TEXT), "the names are the same")
    run = admitted_run(tmp_path, ["alpha", "beta"], sources=MOVED)
    with pytest.raises(launcher.LauncherError, match="silver sources of its run manifest"):
        launcher.provenance_vars(run)


@pytest.mark.parametrize(
    "location",
    [("lakehouse", "alternate_bronze", "t_a"), ("other_catalog", "bronze", "t_a"), ("lakehouse", "bronze", "t_a_renamed")],
    ids=["schema", "database", "identifier"],
)
def test_a_pinned_read_of_a_bronze_source_that_resolves_to_another_relation_is_refused(location: tuple[str, str, str]) -> None:
    with pytest.raises(Refused, match="not the relation lakehouse.bronze.t_a that the run pinned"):
        render("{{ canonical_rows('t_a') }}", {"t_a": "9"}, "lakehouse_task", {"pinned_bronze_reads": True}, located={"t_a": location})
    moved = Relation(database=location[0], schema=location[1], identifier=location[2])
    with pytest.raises(Refused, match="not the relation lakehouse.bronze.t_a that the run pinned"):
        render(
            "{{ bronze_source_read(var('relation')) }}",
            {"t_a": "9"},
            "lakehouse_task",
            {"pinned_bronze_reads": True, "relation": moved},
            located={"t_a": location},
        )
    sql = render("{{ canonical_rows('t_a') }}", {}, "fixture", located={"t_a": location})
    check("at (version" not in sql, f"a build that is not real reads the source where it is declared: {sql}")


def test_a_real_compile_of_a_moved_bronze_source_refuses_the_model_and_its_generated_test(tmp_path: Path) -> None:
    project = tmp_path / "project"
    (project / "macros").mkdir(parents=True)
    (project / "models").mkdir()
    (project / "dbt_project.yml").write_text("name: source_probe\nversion: '1.0'\nconfig-version: 2\nprofile: source_probe\n")
    (project / "profiles.yml").write_text(
        "source_probe:\n  target: lint\n  outputs:\n    lint:\n      type: duckdb\n      path: ':memory:'\n      threads: 1\n"
    )
    (project / "models/bronze_sources.yml").write_text(
        "version: 2\nsources:\n  - name: bronze\n    database: lakehouse\n    schema: alternate_bronze\n    tables:\n      - name: alpha\n"
        "        columns:\n          - name: row_id\n            data_tests: [bronze_not_null]\n"
    )
    for name in ("file_metadata.sql", "bronze_source_tests.sql"):
        shutil.copyfile(ROOT / "dbt/macros" / name, project / "macros" / name)
    (project / "macros/provenance.sql").write_text("{% macro hai_provenance_required() %}{{ return(false) }}{% endmacro %}\n")
    environment = {"HAI_BUILD_PINS_JSON": '{"alpha": "5"}', "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    common = ["--project-dir", str(project), "--profiles-dir", str(project), "--vars", '{"pinned_bronze_reads": true}', "--no-partial-parse"]
    common += ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")]
    for name, model in (("model", "select * from {{ pinned_bronze_source('alpha') }}\n"), ("test", "select 1 as one\n")):
        (project / "models/probe_model.sql").write_text(model)
        selection = ["--select", "probe_model"] if name == "model" else ["--select", "source:bronze.alpha"]
        done = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), ["compile", *common, *selection], env=environment, timeout=600)
        output = done.stdout + done.stderr
        check(done.returncode != 0 and "not the relation lakehouse.bronze.alpha that the run pinned" in output, f"{name}: {output[-600:]}")


def source_tests(document: Any) -> list[tuple[str, str]]:
    """Each data test of every source, its tables and their columns in one dbt property file: ``(source or table or column, test name)``."""
    found: list[tuple[str, str]] = []
    for source in (document or {}).get("sources") or []:
        for table in [source, *(source.get("tables") or [])]:
            for item in [table, *(table.get("columns") or [])]:
                for test in [*(item.get("data_tests") or []), *(item.get("tests") or [])]:
                    name = test if isinstance(test, str) else str(test.get("test_name") or next(iter(test)))
                    found.append((f"{source['name']}.{table['name']}.{item['name']}", name))
    return found


def test_every_test_of_a_source_is_one_that_reads_the_pin() -> None:
    planted = yaml.safe_load(
        "sources: [{name: bronze, tables: [{name: t_a, tests: [unique], columns: [{name: a, data_tests: [not_null, {accepted_values: {arguments: {}}}]}]}]}]"
    )
    names = [name for _, name in source_tests(planted)]
    check(names == ["unique", "not_null", "accepted_values"], f"a test at each level and in each form is found: {names}")
    paths = sorted(path for path in (ROOT / "dbt").rglob("*.y*ml") if "dbt_packages" not in path.parts and "target" not in path.parts)
    found = [item for path in paths for item in source_tests(yaml.safe_load(path.read_text(encoding="utf-8")))]
    check(len(found) > 0, "the project has tests of its sources")
    others = [item for item in found if item[1] not in {"bronze_not_null", "bronze_accepted_values"}]
    check(not others, f"a test of dbt's own reads a source outside the pin of its run: {others[:5]}")


def test_a_real_compile_of_both_bronze_tests_reads_the_pinned_snapshot(tmp_path: Path) -> None:
    project = tmp_path / "project"
    (project / "macros").mkdir(parents=True)
    (project / "models").mkdir()
    (project / "dbt_project.yml").write_text("name: source_probe\nversion: '1.0'\nconfig-version: 2\nprofile: source_probe\n")
    (project / "profiles.yml").write_text(
        "source_probe:\n  target: lint\n  outputs:\n    lint:\n      type: duckdb\n      path: ':memory:'\n      threads: 1\n"
    )
    (project / "models/bronze_sources.yml").write_text(
        "version: 2\nsources:\n  - name: bronze\n    database: lakehouse\n    schema: bronze\n    tables:\n      - name: alpha\n"
        "        columns:\n          - name: kind\n            data_tests:\n              - bronze_not_null\n"
        "              - bronze_accepted_values:\n                  arguments:\n                    values: [object, observation]\n"
    )
    for name in ("file_metadata.sql", "bronze_source_tests.sql"):
        shutil.copyfile(ROOT / "dbt/macros" / name, project / "macros" / name)
    (project / "macros/provenance.sql").write_text("{% macro hai_provenance_required() %}{{ return(false) }}{% endmacro %}\n")
    environment = {"HAI_BUILD_PINS_JSON": '{"alpha": "5"}', "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    command = ["compile", "--project-dir", str(project), "--profiles-dir", str(project), "--vars", '{"pinned_bronze_reads": true}', "--no-partial-parse"]
    command += ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs"), "--select", "source:bronze.alpha"]
    done = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), command, env=environment, timeout=600)
    check(done.returncode == 0, f"both tests compile: {(done.stdout + done.stderr)[-600:]}")
    compiled = sorted(" ".join(path.read_text().split()) for path in (tmp_path / "target/compiled").rglob("*.sql"))
    check(len(compiled) == 2 and all('from "lakehouse"."bronze"."alpha" at (version => 5)' in sql for sql in compiled), f"each reads the pin: {compiled}")
    check("'object','observation'" in compiled[1].replace(" ", "") and "kind is null" in compiled[0], f"each checks its own rule: {compiled}")


def test_pins_accepted_before_the_run_had_a_manifest_are_never_bound_to_a_later_one(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    run = admitted_run(tmp_path, ["alpha", "beta"], manifest=False)
    with pytest.raises(launcher.LauncherError, match="drain it"):
        launcher.provenance_vars(run)
    declared = tmp_path / "declared"
    (declared / ".git/HEAD").write_text("d" * 40 + "\n")
    owner = f"run:{PIN_RUN}"
    state = {
        "runs": {PIN_RUN: run},
        "attempts": {"retained": {"owner": owner, "template": "pipeline_spark", "params": {"job": "pin_bronze"}, "phase": "ended"}},
    }
    context = types.SimpleNamespace(cfg=types.SimpleNamespace(runs_root=tmp_path / "runs"))
    with pytest.raises(launcher.LauncherError, match="pins were accepted before the run had a manifest"):
        launcher.Launcher.freeze_manifest(context, state, owner, declared)
    check("manifest_sha256" not in run, "no manifest is recorded for the run")
    with pytest.raises(launcher.LauncherError, match="drain it"):
        launcher.provenance_vars(run)


def test_dbt_admission_refuses_pins_that_were_not_accepted_under_the_runs_manifest(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    run = admitted_run(tmp_path / "unbound", ["alpha", "beta"])
    launcher.provenance_vars(run)
    for value in (None, "0" * 64):
        changed = {key: item for key, item in run.items() if key != "pins_manifest_sha256"}
        if value is not None:
            changed["pins_manifest_sha256"] = value
        with pytest.raises(launcher.LauncherError, match="were not accepted under the run manifest"):
            launcher.provenance_vars(changed)
        with pytest.raises(launcher.LauncherError, match="were not accepted under the run manifest"):
            launcher.seal(changed)


def test_the_launcher_records_the_manifest_its_pins_were_accepted_under(tmp_path: Path) -> None:
    root = declared_checkout(tmp_path / "root", ["alpha", "beta"])
    submitter = Submitter(tmp_path / "runs")
    attempt = submitter.submit(root)
    tables = manifest_source.from_checkout(root, REVISION).pin_tables
    run = submitter.complete(tmp_path, attempt, dict.fromkeys(tables, "5"))
    check(accepted(run) and run["pins_manifest_sha256"] == run["manifest_sha256"], f"the accepted pins name their manifest: {run}")


# --- silver reads one bronze generation; data, stored copies and file metadata name the same one ---

GENERATION_PINS = {"file_metadata": "3", "stored_copies": "77", "t_a": "9"}
OLD, NEW = "a" * 32, "b" * 32  # the load generations of two bronze load attempts
DIGEST = "d" * 64  # the content digest of the metadata, the same for both attempts (a repair of the same observations)


def bronze_lake(copies_generation: str | None, metadata_generation: str | None, counted: str, *, mixed: bool = False) -> Any:
    """A DuckDB catalog ``lakehouse`` whose bronze tables hold what each pinned snapshot holds after a bronze load stopped at one point of its publish
    (bronze.py: the data tables, then the stored copies with their counts and load generation, then the file metadata): the copies counted at ``counted``
    and stamped ``copies_generation`` (with ``mixed``, one copy keeps the old one), the metadata of the load generation ``metadata_generation``. The
    metadata's content digest is ``DIGEST`` whatever the attempt, as a repair of the same observations leaves it."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect()
    connection.execute("attach ':memory:' as lakehouse")
    connection.execute("create schema lakehouse.bronze")
    connection.execute(
        "create table lakehouse.bronze.stored_copies(table_name varchar, _object_key varchar, loaded boolean, row_count bigint, checksum_count bigint, "
        "counted_snapshot varchar, generation varchar)"
    )
    second = OLD if mixed else copies_generation
    connection.execute(
        "insert into lakehouse.bronze.stored_copies values ('t_a', 'k1', true, 1, 1, ?, ?), ('t_a', 'k2', false, null, null, null, ?)",
        [counted, copies_generation, second],
    )
    connection.execute(
        "create table lakehouse.bronze.file_metadata(generation varchar, load_generation varchar, kind varchar, retired boolean, failed_attempt boolean, "
        "generation_row_count int, generation_object_count int, table_name varchar)"
    )
    connection.execute(
        "insert into lakehouse.bronze.file_metadata values (?, ?, 'object', false, false, 2, 1, 't_a'), (?, ?, 'observation', false, false, 2, 1, 't_a')",
        [DIGEST, metadata_generation, DIGEST, metadata_generation],
    )
    return connection


def lake_answer(connection: Any) -> Any:
    """Run a guard's query on ``connection`` as the pinned snapshots (each stand-in table holds exactly its pin)."""

    def answer(sql: str) -> list[tuple[Any, ...]]:
        return list(connection.execute(re.sub(r" at \(version => \d+\)", "", sql)).fetchall())

    return answer


def metadata_guard(connection: Any, copy_tables: dict[str, str] | None = None) -> list[tuple[Any, ...]]:
    """The metadata guard run on ``connection`` for the tables silver reads (``copy_tables``, ``t_a`` by default)."""
    variables: dict[str, Any] = {"pinned_bronze_reads": True, **({"copy_tables": copy_tables} if copy_tables is not None else {})}
    sql = render("{{ assert_file_metadata_generation() }}", GENERATION_PINS, "lakehouse_session", variables)
    return lake_answer(connection)(sql)


INTERRUPTIONS = {
    "after the data tables": (OLD, OLD, "8", False, "another snapshot than the one the run pinned"),
    "after the stored copies, the content digest unchanged": (NEW, OLD, "9", False, "another bronze load generation"),
    "within the stored copies": (NEW, NEW, "9", True, "another bronze load generation"),
    "with copies that name no load generation": (None, OLD, "9", False, "another bronze load generation"),
    "with metadata published before load generations": (NEW, None, "9", False, "another bronze load generation"),
}


@pytest.mark.parametrize("point", sorted(INTERRUPTIONS))
def test_a_bronze_publish_stopped_at_any_point_is_refused_by_silver(point: str) -> None:
    copies, metadata, counted, mixed, refusal = INTERRUPTIONS[point]
    lake = bronze_lake(copies, metadata, counted, mixed=mixed)
    with pytest.raises(Refused, match=refusal):
        render_file_copies(GENERATION_PINS, answer=lake_answer(lake))
    if refusal == "another bronze load generation":
        duckdb: Any = importlib.import_module("duckdb")
        with pytest.raises(duckdb.Error, match="another bronze load generation"):
            metadata_guard(lake)


def test_metadata_with_a_load_generation_on_only_some_rows_is_refused_by_both_guards() -> None:
    lake = bronze_lake(NEW, NEW, "9")
    lake.execute("update lakehouse.bronze.file_metadata set load_generation = null where kind = 'object'")
    with pytest.raises(Refused, match="another bronze load generation"):
        render_file_copies(GENERATION_PINS, answer=lake_answer(lake))
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        metadata_guard(lake)


def test_a_bronze_publish_that_reached_its_metadata_builds() -> None:
    lake = bronze_lake(NEW, NEW, "9")
    sql, queries = render_file_copies(GENERATION_PINS, answer=lake_answer(lake))
    check("stored_copies at (version => 77)" in sql, "the copies model reads the pinned copies")
    generation_reads = [query for query in queries if "load_generation" in query and "file_metadata at (version => 3)" in query]
    check(generation_reads != [], f"the copies guard compares the load generation with the pinned file metadata: {queries}")
    check(metadata_guard(lake) == [(True,)], "the metadata guard passes one complete generation that the copies name")
    guard = render("{{ assert_file_metadata_generation() }}", GENERATION_PINS, "lakehouse_session", {"pinned_bronze_reads": True})
    check("stored_copies at (version => 77)" in guard, f"the metadata guard reads the pinned copies: {guard}")


def test_copies_without_the_generation_column_are_refused_by_name() -> None:
    with pytest.raises(Refused, match="has no generation column"):
        render_file_copies(GENERATION_PINS, described=["row_count", "checksum_count", "counted_snapshot"])


# --- each table's copies are compared with the load generation that its own metadata names ---


def two_tables(first: tuple[str | None, str | None], second: tuple[str | None, str | None]) -> Any:
    """``bronze_lake`` with a second table ``t_b``: each table's copies and metadata stamped with its own (copies, metadata) load generations."""
    lake = bronze_lake(first[0], first[1], "9")
    lake.execute(
        "insert into lakehouse.bronze.stored_copies values ('t_b', 'k3', true, 1, 1, '9', ?), ('t_b', 'k4', false, null, null, null, ?)", [second[0]] * 2
    )
    lake.execute(
        "insert into lakehouse.bronze.file_metadata values (?, ?, 'object', false, false, 4, 2, 't_b'), (?, ?, 'observation', false, false, 4, 2, 't_b')",
        [DIGEST, second[1], DIGEST, second[1]],
    )
    lake.execute("update lakehouse.bronze.file_metadata set generation_row_count = 4, generation_object_count = 2")
    return lake


TABLE_STAMPS = {
    "each table names the load that wrote and verified it": ((OLD, OLD), (NEW, NEW), None),
    "a failed repair of t_a after a passing load of t_b": ((NEW, OLD), (NEW, NEW), "2 copies"),
    "a failed repair of t_a, t_b never loaded again": ((NEW, OLD), (OLD, OLD), "2 copies"),
    "copies of t_b that no load generation names": ((OLD, OLD), (None, OLD), "2 copies"),
    "metadata of t_b that names no load generation": ((OLD, OLD), (OLD, None), "2 copies"),
}


@pytest.mark.parametrize("stamps", sorted(TABLE_STAMPS))
def test_each_table_is_compared_with_the_load_generation_of_its_own_metadata(stamps: str) -> None:
    first, second, refusal = TABLE_STAMPS[stamps]
    lake = two_tables(first, second)
    read = {"copy_tables": BOTH_READ}
    if refusal is None:
        render_file_copies(BOTH_PINS, variables=read, answer=lake_answer(lake))
        check(metadata_guard(lake, BOTH_READ) == [(True,)], f"{stamps}: the metadata guard accepts")
        return
    with pytest.raises(Refused, match="another bronze load generation") as refused:
        render_file_copies(BOTH_PINS, variables=read, answer=lake_answer(lake))
    check(refusal in str(refused.value), f"{stamps}: the refusal counts the copies of the one table: {refused.value}")
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        metadata_guard(lake, BOTH_READ)


BOTH_READ = {"t_a": "fam", "t_b": "fam"}  # copy_tables when silver reads both tables of two_tables
BOTH_PINS = {**GENERATION_PINS, "t_b": "9"}


@pytest.mark.parametrize("stamp", [OLD, None])
def test_copies_of_a_table_silver_reads_that_the_metadata_does_not_name_are_refused(stamp: str | None) -> None:
    lake = bronze_lake(OLD, OLD, "9")
    lake.execute("insert into lakehouse.bronze.stored_copies values ('t_gone', 'k9', false, null, null, null, ?)", [stamp])
    read = {"t_a": "fam", "t_gone": "fam"}
    with pytest.raises(Refused, match="1 copies"):
        render_file_copies({**GENERATION_PINS, "t_gone": "9"}, variables={"copy_tables": read}, answer=lake_answer(lake))
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        metadata_guard(lake, read)


# --- the guards compare load generations only for the tables silver reads (copy_tables) ---

OUTSIDE = {
    "stored copies of a departed table that name no load generation": ((None, None), False),
    "stored copies of a departed table whose metadata left": ((OLD, None), False),
    "metadata of a mapped table silver does not read that names no load generation": ((OLD, None), True),
    "copies and metadata of a table silver does not read that name other load generations": ((NEW, OLD), True),
}


@pytest.mark.parametrize("case", sorted(OUTSIDE))
def test_a_table_silver_does_not_read_is_not_compared_by_either_guard(case: str) -> None:
    (copies, metadata), published = OUTSIDE[case]
    lake = two_tables((NEW, NEW), (copies, metadata))
    if not published:
        lake.execute("delete from lakehouse.bronze.file_metadata where table_name = 't_b'")
        lake.execute("update lakehouse.bronze.file_metadata set generation_row_count = 2, generation_object_count = 1")
    render_file_copies(GENERATION_PINS, answer=lake_answer(lake))
    check(metadata_guard(lake) == [(True,)], f"{case}: the metadata guard compares only t_a, the table silver reads")
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(Refused, match="another bronze load generation"):
        render_file_copies(BOTH_PINS, variables={"copy_tables": BOTH_READ}, answer=lake_answer(lake))
    with pytest.raises(duckdb.Error, match="another bronze load generation"):
        metadata_guard(lake, BOTH_READ)


# --- every producer of the fixture bronze database gives it every column that the load writes ---


class FixtureInit:
    """The fixture container's ``fixture_init`` template run in this process: DuckDB executes the case's bronze SQL into the case's database file. The
    stand-in for the launcher (substitution: no container, no allocation)."""

    def __init__(self) -> None:
        self.databases: list[str] = []

    def run(self, template: str, name: str, args: list[str], params: dict[str, str], case: str = "") -> Any:
        check(template == "fixture_init", f"only the bronze database is made here: {template}")
        duckdb: Any = importlib.import_module("duckdb")
        with duckdb.connect(params["database"]) as connection:
            connection.execute(Path(params["sql_file"]).read_text())
        self.databases.append(params["database"])
        return types.SimpleNamespace(ok=True, stderr="")


def package_fixture_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    kit: Any = importlib.import_module("scripts.lakehouse.package_fixture")
    staging: Any = importlib.import_module("scripts.lakehouse.run_staging_e2e")
    monkeypatch.setattr(staging, "DBT_SNAPSHOT", staging.DBT_SNAPSHOT)
    monkeypatch.setattr(kit, "OUT", tmp_path)
    monkeypatch.setattr(kit, "CONTAINER_OUT", str(tmp_path))
    (tmp_path / "dbt_packages" / "dbt_utils").mkdir(parents=True)
    init = FixtureInit()
    kit.make_case("base", init)
    return init.databases[0]


def staging_fixture_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    staging: Any = importlib.import_module("scripts.lakehouse.run_staging_e2e")
    init = FixtureInit()
    monkeypatch.setattr(staging, "CASES", tmp_path / "e2e")
    monkeypatch.setattr(staging, "CONTAINER_OUT", str(tmp_path))
    monkeypatch.setattr(staging, "launch", init.run)
    monkeypatch.setattr(staging, "dbt_build", lambda *args, **kwargs: (0, {}))
    staging.run_fixture("base", staging.BASE)
    return init.databases[0]


def test_the_staging_report_names_the_versions_of_dbt_and_of_its_adapter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    staging: Any = importlib.import_module("scripts.lakehouse.run_staging_e2e")

    def build_base(workers: int) -> dict[str, bool]:
        project = tmp_path / "e2e/base/project"
        (project / "models").mkdir(parents=True)
        (project / "dbt_project.yml").write_text("name: version_probe\nversion: '1.0'\nconfig-version: 2\nprofile: version_probe\n")
        (project / "profiles.yml").write_text("version_probe:\n  target: lint\n  outputs:\n    lint: {type: duckdb, path: ':memory:', threads: 1}\n")
        (project / "models/one.sql").write_text("select 1 as n\n")
        command = ["build", "--project-dir", str(project), "--profiles-dir", str(project)]
        command += ["--target-path", str(project.parent / "target"), "--log-path", str(project.parent / "logs")]
        done = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), command, env={"DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}, timeout=300)
        return {"base_builds": done.returncode == 0}

    for name, value in {"REPO_ROOT": tmp_path, "CASES": tmp_path / "e2e", "REPORTS": tmp_path / "reports", "fixture_scenarios": build_base}.items():
        monkeypatch.setattr(staging, name, value)
    for name in ("preflight_launcher", "snapshot_dbt", "install_packages"):
        monkeypatch.setattr(staging, name, lambda: None)
    monkeypatch.setattr(staging.catalog, "up", lambda: None)
    monkeypatch.setattr(staging, "TEST_REGISTRY", None)
    monkeypatch.setattr(staging.catalog, "TEST_REGISTRY", None)
    monkeypatch.setattr(sys, "argv", ["run_staging_e2e"])

    def run_report() -> Any:
        shutil.rmtree(tmp_path / "reports", ignore_errors=True)
        check(staging.main() == 0, f"the run passes: {sys.argv}")
        return json.loads(next((tmp_path / "reports").glob("report_*.json")).read_text())

    report = run_report()
    packages = [str(path) for path in (ROOT / ".tools/sqlfluff/lib").glob("python3*/site-packages")]
    core, adapter = (next(iter(metadata.distributions(name=name, path=packages))).version for name in ("dbt-core", "dbt-duckdb"))
    check(report["dbt_version"] == core, f"the report names the dbt version {core}: {report.get('dbt_version')}")
    check(report.get("dbt_adapter") == {"name": "duckdb", "version": adapter}, f"the report names the adapter duckdb {adapter}: {report.get('dbt_adapter')}")
    monkeypatch.setattr(staging, "real_stage", lambda once: {"checks": {}})
    monkeypatch.setattr(staging.catalog, "release", lambda: {})
    monkeypatch.setattr(sys, "argv", ["run_staging_e2e", "--real-only"])
    versions = {key: value for key, value in run_report().items() if key in ("dbt_version", "dbt_adapter")}
    check((tmp_path / "e2e/base/target/run_results.json").is_file(), "the base case of the earlier run is still there")
    check(versions == {}, f"a run that built no base case names no version of an earlier run: {versions}")


FIXTURE_PRODUCERS = {"the package fixture kit (gold and kit cases)": package_fixture_database, "the staging runner": staging_fixture_database}


@pytest.mark.parametrize("producer", sorted(FIXTURE_PRODUCERS))
def test_every_fixture_producer_gives_the_copies_and_the_metadata_every_column_the_load_writes(
    producer: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bronze: Any = importlib.import_module("scripts.lakehouse.bronze")
    bronze_metadata: Any = importlib.import_module("scripts.lakehouse.bronze_metadata")
    duckdb: Any = importlib.import_module("duckdb")
    database = FIXTURE_PRODUCERS[producer](tmp_path, monkeypatch)
    with duckdb.connect(database, read_only=True) as connection:
        copies = {row[0] for row in connection.execute("describe bronze.stored_copies").fetchall()}
        metadata = {row[0] for row in connection.execute("describe bronze.file_metadata").fetchall()}
        check(set(bronze.copies_columns()) <= copies, f"{producer}: the copies lack {sorted(set(bronze.copies_columns()) - copies)}")
        check(set(bronze_metadata.FIELDS) <= metadata, f"{producer}: the metadata lacks {sorted(set(bronze_metadata.FIELDS) - metadata)}")
        uncounted = connection.execute(
            "select count(*) from bronze.stored_copies where loaded and (row_count is null or checksum_count is null or counted_snapshot is null)"
        ).fetchone()[0]
        foreign = connection.execute(
            "select count(*) from bronze.stored_copies as copies where copies.generation is null or copies.generation is distinct from "
            "(select min(metadata.load_generation) from bronze.file_metadata as metadata where metadata.table_name = copies.table_name)"
        ).fetchone()[0]
    check(uncounted == 0 and foreign == 0, f"{producer}: {uncounted} uncounted copies, {foreign} copies of another load generation than their table's")


# --- no guard error carries a stored value ---

STORED_VALUE = "REVIEW_SYNTHETIC_STORED_VALUE"


@pytest.mark.parametrize("stamp", [STORED_VALUE, None])
def test_the_load_generation_refusal_names_the_mismatch_and_the_count_and_no_stored_value(stamp: str | None) -> None:
    lake = bronze_lake(stamp, STORED_VALUE + "_metadata", "9")
    with pytest.raises(Refused) as refused:
        render_file_copies(GENERATION_PINS, answer=lake_answer(lake))
    message = str(refused.value)
    check(STORED_VALUE not in message and "(none)" not in message, f"the refusal carries no stored value: {message}")
    check("2 copies" in message and "another bronze load generation" in message, f"the refusal names the mismatch and its row count: {message}")
    duckdb: Any = importlib.import_module("duckdb")
    with pytest.raises(duckdb.Error) as failed:
        metadata_guard(lake)
    check(STORED_VALUE not in str(failed.value), f"the metadata guard carries no stored value: {failed.value}")


# --- a pin is looked up by its source name; two bronze sources on one relation are refused ---


def test_a_generated_test_of_a_source_that_shares_its_relation_is_refused_and_never_takes_the_others_pin() -> None:
    shared = Relation(database="lakehouse", schema="bronze", identifier="t_a")
    with pytest.raises(Refused, match="Two sources"):
        render(
            "{{ bronze_source_read(var('relation')) }}",
            {"t_a": "5", "t_b": "6"},
            "lakehouse_task",
            {"pinned_bronze_reads": True, "relation": shared},
            located={"t_b": ("lakehouse", "bronze", "t_a")},
        )
    with pytest.raises(Refused, match="Two sources"):
        render(
            "{{ canonical_rows('t_a') }}",
            {"t_a": "5", "t_b": "6"},
            "lakehouse_task",
            {"pinned_bronze_reads": True},
            located={"t_b": ("lakehouse", "bronze", "t_a")},
        )


# --- the two-source refusal covers every source group of the project ---

ALTERNATE_T_A = {"source_name": "alternate", "name": "beta", "database": "lakehouse", "schema": "bronze", "identifier": "t_a"}


@pytest.mark.parametrize("case", ["generated test of either source", "model read"])
def test_a_source_of_another_group_on_a_bronze_relation_is_refused_and_never_takes_the_bronze_pin(case: str) -> None:
    shared = Relation(database="lakehouse", schema="bronze", identifier="t_a")
    text = "{{ canonical_rows('t_a') }}" if case == "model read" else "{{ bronze_source_read(var('relation')) }}"
    with pytest.raises(Refused, match=r"Two sources \(alternate\.beta, bronze\.t_a\)"):
        render(text, {"t_a": "5"}, "lakehouse_task", {"pinned_bronze_reads": True, "relation": shared}, others=[ALTERNATE_T_A])
    upper = {**ALTERNATE_T_A, "database": "LAKEHOUSE", "schema": "Bronze", "identifier": "T_A"}
    with pytest.raises(Refused, match="Two sources"):
        render(text, {"t_a": "5"}, "lakehouse_task", {"pinned_bronze_reads": True, "relation": shared}, others=[upper])
    elsewhere = {**ALTERNATE_T_A, "identifier": "t_other"}
    given: list[Any] = []
    read = render(text, {"t_a": "5"}, "lakehouse_task", {"pinned_bronze_reads": True, "relation": shared}, returns=given, others=[elsewhere])
    read += "".join(str(value) for value in given)
    check("at (version => 5)" in read, f"a source of another group on another relation leaves the bronze read pinned: {read}")


def test_a_generated_test_of_a_lone_source_of_another_group_on_a_bronze_relation_is_refused() -> None:
    lone = Relation(database="lakehouse", schema="bronze", identifier="t_other")
    other = {**ALTERNATE_T_A, "identifier": "t_other"}
    for target, variables in (("lakehouse_task", {"pinned_bronze_reads": True}), ("lint", {})):
        with pytest.raises(Refused, match=r"lakehouse\.bronze\.t_other is no bronze source"):
            render("{{ bronze_source_read(var('relation')) }}", {"t_a": "5"}, target, {**variables, "relation": lone}, others=[other])


SOURCE_GROUPS = {
    "one group": "      - name: beta\n        identifier: alpha\n        columns:\n          - name: row_id\n            data_tests: [bronze_not_null]\n",
    "two groups": (
        "  - name: alternate\n    database: lakehouse\n    schema: bronze\n    tables:\n"
        "      - name: beta\n        identifier: alpha\n        columns:\n          - name: row_id\n            data_tests: [bronze_not_null]\n"
    ),
}


@pytest.mark.parametrize("layout", sorted(SOURCE_GROUPS))
def test_a_real_compile_of_two_sources_on_one_relation_refuses_the_generated_test(tmp_path: Path, layout: str) -> None:
    project = tmp_path / "project"
    (project / "macros").mkdir(parents=True)
    (project / "models").mkdir()
    (project / "dbt_project.yml").write_text("name: source_probe\nversion: '1.0'\nconfig-version: 2\nprofile: source_probe\n")
    (project / "profiles.yml").write_text(
        "source_probe:\n  target: lint\n  outputs:\n    lint:\n      type: duckdb\n      path: ':memory:'\n      threads: 1\n"
    )
    (project / "models/bronze_sources.yml").write_text(
        "version: 2\nsources:\n  - name: bronze\n    database: lakehouse\n    schema: bronze\n    tables:\n"
        "      - name: alpha\n        columns:\n          - name: row_id\n            data_tests: [bronze_not_null]\n" + SOURCE_GROUPS[layout]
    )
    for name in ("file_metadata.sql", "bronze_source_tests.sql"):
        shutil.copyfile(ROOT / "dbt/macros" / name, project / "macros" / name)
    (project / "macros/provenance.sql").write_text("{% macro hai_provenance_required() %}{{ return(false) }}{% endmacro %}\n")
    environment = {"HAI_BUILD_PINS_JSON": '{"alpha": "5", "beta": "6"}', "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    common = ["--project-dir", str(project), "--profiles-dir", str(project), "--vars", '{"pinned_bronze_reads": true}', "--no-partial-parse"]
    common += ["--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")]
    selected = "source:bronze.beta" if layout == "one group" else "source:alternate.beta"
    done = run_command(str(ROOT / ".tools/sqlfluff/bin/dbt"), ["compile", *common, "--select", selected], env=environment, timeout=600)
    output = done.stdout + done.stderr
    check(done.returncode != 0 and "Two sources" in output, f"the test of beta is refused: {output[-600:]}")
    check(not list((tmp_path / "target").rglob("*beta*.sql")), "no compiled test of beta reads another source's pin")


# --- one byte rule for the silver sources hash on both sides ---


def test_a_sources_file_with_crlf_line_ends_is_admitted_when_the_checkout_and_the_copy_hold_the_same_bytes(tmp_path: Path) -> None:
    launcher: Any = importlib.import_module("orchestration.launcher")
    crlf = SOURCES_TEXT.replace("\n", "\r\n")
    run = admitted_run(tmp_path, ["alpha", "beta"], sources=crlf)
    declared = tmp_path / "declared"
    (declared / manifest_source.SOURCES).write_bytes(crlf.encode())
    made = manifest_source.from_checkout(declared, REVISION)
    check(made.silver_sources_sha256 == run_manifest.digest(crlf.encode()), "the manifest hashes the bytes of the sources file as they are")
    folder = tmp_path / "runs" / PIN_RUN
    (folder / run_manifest.MANIFEST_NAME).write_bytes(made.to_bytes())
    run["manifest_sha256"] = run["pins_manifest_sha256"] = run_manifest.digest(made.to_bytes())
    check(launcher.provenance_vars(run) != {}, "the run whose checkout and copy hold the same CRLF bytes is admitted")
    (folder / "snapshots/copy/project/models/silver/staging/_bronze__sources.yml").write_bytes(SOURCES_TEXT.encode())
    with pytest.raises(launcher.LauncherError, match="byte for byte"):
        launcher.provenance_vars(run)
