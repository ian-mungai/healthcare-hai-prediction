"""Measure the features build on the synthetic fixture and compare two measurements (before and after a change to how feature models are stored).

Run under the SQLFluff tool environment (dbt and DuckDB), from the repository root:

    .tools/sqlfluff/bin/python -m scripts.features.materialize_compare measure <label>
    .tools/sqlfluff/bin/python -m scripts.features.materialize_compare compare <label before> <label after>

``measure`` builds the fixture base and the six model sets with the real ``features_build`` (the same calls as ``run_feature_store_e2e``), each build in its
own process so that its memory peak is its own, and writes ``data/e2e/features_materialize/<label>/measure.json`` and a copy of each ``staging.duckdb``. For
every build it records the wall time, the peak memory, the sizes of the build file and of ``staging.duckdb``, the 25 slowest nodes of ``run_results.json`` and
how many times each model's query ran (from the dbt manifest: a view runs once for every table build, test and publication step that reads it through views).
``compare`` requires, for every table of every build, the same ordered columns and types and no row in one copy that the other lacks (``EXCEPT ALL`` both
ways, counts only; the row-hash sum stays as extra evidence), and writes ``compare.json`` beside the later measurement. The label is one new folder name
under the output folder. Never a row value.
"""

from __future__ import annotations

import argparse
import importlib
import json
import multiprocessing
import re
import resource
import shutil
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.features import feature_sets, features_build, materialize_cases
from scripts.features.model_set_cases import base_input, build_set
from scripts.features.run_feature_store_e2e import ROOT, LocalBuild, Report

OUT = ROOT / "data" / "e2e" / "features_materialize"
BASE_RUN = "features_0000b001"
SET_RUNS = {name: f"features_0000a00{number}" for number, name in enumerate(feature_sets.MODEL_SETS, 1)}
TOP = 25
COLUMNS_SQL = (
    "select table_name, column_name, data_type from duckdb_columns() "
    "where database_name = '{catalog}' and schema_name = 'main' order by table_name, column_index"
)
EXTRA_ROWS_SQL = 'select count(*) from (select * from {one}.main."{table}" except all select * from {two}.main."{table}") as extra'
TABLE_HASH_SQL = 'select count(*), coalesce(sum(hash(t)::hugeint), 0)::varchar from main."{table}" as t'


LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


def label_folder(label: str, new: bool) -> Path:
    """The folder of a measurement: ``label`` is one plain name, the folder lies directly in the output folder, and a new measurement never reuses one."""
    if LABEL.fullmatch(label) is None or ".." in label:
        raise ValueError(f"label {label!r} is not one plain folder name (letters, digits, underscore, dot and hyphen, at most 64)")
    folder = (OUT / label).resolve()
    if folder.parent != OUT.resolve():
        raise ValueError(f"label {label!r} leaves the output folder")
    if new and (folder.exists() or folder.is_symlink()):
        raise ValueError(f"the measurement folder {label!r} exists: use a new label")
    return folder


def isolated(call: Callable[[], Any]) -> tuple[Any, int]:
    """Run ``call`` in a forked process and return its result with the peak memory of that process's own children, so each build has its own peak."""
    context = multiprocessing.get_context("fork")
    receiver, sender = context.Pipe(duplex=False)

    def child() -> None:
        try:
            sender.send((call(), peak_bytes(), ""))
        except Exception as error:
            sender.send((None, 0, f"{type(error).__name__}: {error}"[:600]))

    process = context.Process(target=child)
    process.start()
    sender.close()
    if not receiver.poll(1800):
        process.terminate()
        process.join(30)
        raise RuntimeError("a build did not finish within 1800 seconds")
    result, peak, error = receiver.recv()
    process.join(60)
    if error:
        raise RuntimeError(error)
    return result, peak


def peak_bytes() -> int:
    """The largest resident set of any finished child process so far (macOS counts bytes, Linux kilobytes)."""
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def table_hashes(database: Path) -> dict[str, dict[str, Any]]:
    """Every table of ``database``: the row count and the sum of the 128-bit row hashes, which does not depend on row order."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect(str(database), read_only=True)
    try:
        names = [row[0] for row in connection.execute("select table_name from information_schema.tables where table_schema = 'main' order by 1").fetchall()]
        found: dict[str, dict[str, Any]] = {}
        for name in names:
            rows, digest = connection.execute(TABLE_HASH_SQL.format(table=name)).fetchone()
            kinds = connection.execute(
                "select string_agg(column_name || ':' || data_type, ',' order by ordinal_position) from information_schema.columns "
                "where table_schema = 'main' and table_name = ?",
                [name],
            ).fetchone()[0]
            found[name] = {"rows": rows, "hash": digest, "columns": kinds}
        return found
    finally:
        connection.close()


def view_closure(manifest: dict[str, Any], node: str) -> set[str]:
    """The view models that ``node`` reads, directly or through other views (each one is computed again whenever ``node`` runs)."""
    nodes, seen, stack = manifest["nodes"], set(), list(manifest["parent_map"].get(node, []))
    while stack:
        parent = stack.pop()
        found = nodes.get(parent)
        if found is None or found["resource_type"] != "model" or found["config"]["materialized"] != "view" or parent in seen:
            continue
        seen.add(parent)
        stack.extend(manifest["parent_map"].get(parent, []))
    return seen


def executions(manifest: dict[str, Any], run_nodes: set[str], published: set[str]) -> dict[str, int]:
    """How many times each model's query runs in the build: once to build it, once for each executed node that reads it through views, and once more for
    each published view (``materialize`` copies a view into a table, which runs its chain)."""
    nodes = manifest["nodes"]
    count: dict[str, int] = {}
    for node in sorted(run_nodes):
        found = nodes[node]
        if found["resource_type"] == "model":
            count[node] = count.get(node, 0) + 1
        for view in view_closure(manifest, node) if found["resource_type"] == "test" or found["config"]["materialized"] != "view" else set():
            count[view] = count.get(view, 0) + 1
    for node in sorted(run_nodes):
        found = nodes[node]
        if found["resource_type"] == "model" and found["name"] in published and found["config"]["materialized"] == "view":
            for view in {node, *view_closure(manifest, node)}:
                count[view] = count.get(view, 0) + 1
    return {name.split(".")[-1]: times for name, times in sorted(count.items(), key=lambda item: -item[1])}


def build_record(folder: Path, seconds: float, peak: int, published: set[str], database: str) -> dict[str, Any]:
    """The measurement of one build: wall time, peak memory, slowest nodes, execution counts and the table hashes of its ``staging.duckdb``."""
    target = folder / "features_work" / "build" / "target"
    results = json.loads((target / "run_results.json").read_text())["results"]
    manifest = json.loads((target / "manifest.json").read_text())
    times = sorted(((item["unique_id"].split(".")[2], round(item["execution_time"], 3)) for item in results), key=lambda item: -item[1])
    return {
        "wall_seconds": round(seconds, 1),
        "children_peak_bytes": peak,
        "build_file_bytes": (folder / "features_work" / database).stat().st_size,
        "staging_bytes": (folder / "staging.duckdb").stat().st_size,
        "nodes": len(results),
        "node_seconds_total": round(sum(time for _, time in times), 1),
        "slowest": times[:TOP],
        "executions": executions(manifest, {item["unique_id"] for item in results}, published),
        "tables": table_hashes(folder / "staging.duckdb"),
    }


def measure(label: str) -> Path:
    """Build the fixture base and every model set and write the measurement and a copy of each ``staging.duckdb``."""
    published = set(features_build.published_tables(ROOT))
    folder = label_folder(label, new=True)
    folder.mkdir(parents=True)
    record: dict[str, Any] = {"label": label, "builds": {}, "cases": []}
    with tempfile.TemporaryDirectory(prefix="features_materialize_") as scratch:
        base = Path(scratch)
        local = LocalBuild(base)
        local.environment = {feature_sets.VARIABLE: feature_sets.BASE}
        local.make_shell()
        started = time.monotonic()
        _, peak = isolated(lambda: local.run_folder("base", BASE_RUN, 1) and None)
        first = base / "base"
        report = Report()
        materialize_cases.run(report, first)
        record["builds"]["base"] = build_record(first, time.monotonic() - started, peak, published, "features.duckdb")
        shutil.copy2(first / "staging.duckdb", folder / "base.duckdb")
        for name, run in SET_RUNS.items():
            directory = base / f"set_{name}"
            directory.mkdir()
            pin_sha, extract_sha = base_input(first, directory, run)
            started = time.monotonic()

            def one(name: str = name, run: str = run, directory: Path = directory, pin_sha: str = pin_sha, extract_sha: str = extract_sha) -> tuple[int, str]:
                done = build_set(directory, run, name, pin_sha, extract_sha)
                (directory / "build_stdout.txt").write_text(done.stdout)
                return done.returncode, (done.stdout + done.stderr)[-600:]

            (code, tail), peak = isolated(one)
            if code != 0:
                raise RuntimeError(f"set {name} exited {code}: {tail}")
            materialize_cases.run(report, directory, "model_set.duckdb", f"set {name}")
            record["builds"][name] = build_record(directory, time.monotonic() - started, peak, published, "model_set.duckdb")
            shutil.copy2(directory / "staging.duckdb", folder / f"{name}.duckdb")
        record["cases"] = report.steps
        shutil.copy2(first / "features_work" / "build" / "target" / "run_results.json", folder / "base_run_results.json")
    path = folder / "measure.json"
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    return path


def columns_of(connection: Any, catalog: str) -> dict[str, list[tuple[str, str]]]:
    """The ordered (column, type) list of every table of an attached copy."""
    rows = connection.execute(COLUMNS_SQL.format(catalog=catalog)).fetchall()
    found: dict[str, list[tuple[str, str]]] = {}
    for table, column, kind in rows:
        found.setdefault(table, []).append((column, kind))
    return found


def exact_difference(build: str, left: Path, right: Path) -> tuple[int, list[str]]:
    """Compare two copies of one build's ``staging.duckdb``: the same tables, the same ordered columns and types, and no row in either that the other lacks.
    Returns the tables checked and the differences (names and counts only)."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect()
    differences: list[str] = []
    try:
        connection.execute(f"attach '{left}' as one (read_only)")
        connection.execute(f"attach '{right}' as two (read_only)")
        first, second = columns_of(connection, "one"), columns_of(connection, "two")
        for table in sorted(set(first) ^ set(second)):
            differences.append(f"{build}.{table}: only in {'before' if table in first else 'after'}")
        common = sorted(set(first) & set(second))
        for table in common:
            if first[table] != second[table]:
                differences.append(f"{build}.{table}: the ordered columns or types differ")
                continue
            for side, (one, two) in (("before only", ("one", "two")), ("after only", ("two", "one"))):
                count = connection.execute(EXTRA_ROWS_SQL.format(one=one, two=two, table=table)).fetchone()[0]
                if count:
                    differences.append(f"{build}.{table}: {count} rows in {side}")
        return len(common), differences
    finally:
        connection.close()


def planted_check() -> bool:
    """Whether the comparison sees planted differences: a NULL against a number, a changed column type, a repeated row and a missing table."""
    duckdb: Any = importlib.import_module("duckdb")
    with tempfile.TemporaryDirectory(prefix="features_compare_check_") as scratch:
        folder = Path(scratch)
        variants = {
            "same": "create table t as select * from (values (1.5), (null)) v(x)",
            "null_to_number": "create table t as select * from (values (1.5), (-4.6e112)) v(x)",
            "type": "create table t as select * from (values (1), (null)) v(x)",
            "repeat": "create table t as select * from (values (1.5), (null), (null)) v(x)",
            "missing": "create table u as select 1 as x",
        }
        for name, sql in variants.items():
            connection = duckdb.connect(str(folder / f"{name}.duckdb"))
            connection.execute(sql)
            connection.close()
        verdicts = {name: bool(exact_difference(name, folder / "same.duckdb", folder / f"{name}.duckdb")[1]) for name in variants}
    return verdicts == {"same": False, "null_to_number": True, "type": True, "repeat": True, "missing": True}


def compare(before: str, after: str) -> bool:
    """Require identical tables in every build of two measurements; write ``compare.json`` beside the later one."""
    one_folder, two_folder = label_folder(before, new=False), label_folder(after, new=False)
    one, two = (json.loads((folder / "measure.json").read_text()) for folder in (one_folder, two_folder))
    differences: list[str] = [] if planted_check() else ["the comparison missed a planted difference"]
    checked = 0
    for build in sorted(set(one["builds"]) | set(two["builds"])):
        if build not in one["builds"] or build not in two["builds"]:
            differences.append(f"{build}: only in one measurement")
            continue
        count, found = exact_difference(build, one_folder / f"{build}.duckdb", two_folder / f"{build}.duckdb")
        checked += count
        differences += found
        for table, entry in one["builds"][build]["tables"].items():
            if two["builds"][build]["tables"].get(table) != entry:
                differences.append(f"{build}.{table}: row count or row-hash sum differs")
    keys = ("wall_seconds", "children_peak_bytes", "node_seconds_total", "build_file_bytes", "staging_bytes")
    summary = {
        "before": before,
        "after": after,
        "tables_checked": checked,
        "identical": not differences,
        "differences": differences,
        **{key: {build: [one["builds"][build][key], two["builds"][build][key]] for build in sorted(set(one["builds"]) & set(two["builds"]))} for key in keys},
    }
    (two_folder / "compare.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(json.dumps({key: summary[key] for key in ("tables_checked", "identical", "differences")}) + "\n")
    return not differences


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("measure").add_argument("label")
    again = sub.add_parser("compare")
    again.add_argument("before")
    again.add_argument("after")
    args = parser.parse_args(argv)
    if args.action == "measure":
        sys.stdout.write(f"{measure(args.label)}\n")
        return 0
    return 0 if compare(args.before, args.after) else 1


if __name__ == "__main__":
    sys.exit(main())
