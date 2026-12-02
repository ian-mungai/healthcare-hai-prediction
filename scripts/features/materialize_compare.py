"""Measure the features build on the synthetic fixture and compare two measurements (before and after a change to how feature models are stored).

Run under the SQLFluff tool environment (dbt and DuckDB), from the repository root:

    .tools/sqlfluff/bin/python -m scripts.features.materialize_compare measure <label>
    .tools/sqlfluff/bin/python -m scripts.features.materialize_compare compare <label before> <label after>

``measure`` builds the fixture base and the six model sets with the real ``features_build`` (the same calls as ``run_feature_store_e2e``) and writes
``data/e2e/features_materialize/<label>/measure.json``: for every table of each ``staging.duckdb`` its row count and an order-independent content hash, for
every build the wall time, the peak memory of its children, the 25 slowest nodes of ``run_results.json`` and how many times each model's query ran
(from the dbt manifest: a view runs once for every table build, test and publication step that reads it through views). ``compare`` requires the two
measurements to hold the same tables with the same row counts and hashes, and writes ``compare.json`` beside the later one. Never a row value.
"""

from __future__ import annotations

import argparse
import importlib
import json
import resource
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from scripts.features import feature_sets, features_build, materialize_cases
from scripts.features.model_set_cases import base_input, build_set
from scripts.features.run_feature_store_e2e import ROOT, LocalBuild, Report

OUT = ROOT / "data" / "e2e" / "features_materialize"
BASE_RUN = "features_0000b001"
SET_RUNS = {name: f"features_0000a00{number}" for number, name in enumerate(feature_sets.MODEL_SETS, 1)}
TOP = 25
TABLE_HASH_SQL = 'select count(*), coalesce(sum(hash(t)::hugeint), 0)::varchar from main."{table}" as t'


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


def build_record(folder: Path, seconds: float, peak: int, published: set[str]) -> dict[str, Any]:
    """The measurement of one build: wall time, peak memory, slowest nodes, execution counts and the table hashes of its ``staging.duckdb``."""
    target = folder / "features_work" / "build" / "target"
    results = json.loads((target / "run_results.json").read_text())["results"]
    manifest = json.loads((target / "manifest.json").read_text())
    times = sorted(((item["unique_id"].split(".")[2], round(item["execution_time"], 3)) for item in results), key=lambda item: -item[1])
    return {
        "wall_seconds": round(seconds, 1),
        "children_peak_bytes": peak,
        "nodes": len(results),
        "node_seconds_total": round(sum(time for _, time in times), 1),
        "slowest": times[:TOP],
        "executions": executions(manifest, {item["unique_id"] for item in results}, published),
        "tables": table_hashes(folder / "staging.duckdb"),
    }


def measure(label: str) -> Path:
    """Build the fixture base and every model set and write the measurement."""
    published = set(features_build.published_tables(ROOT))
    folder = OUT / label
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    record: dict[str, Any] = {"label": label, "builds": {}}
    with tempfile.TemporaryDirectory(prefix="features_materialize_") as scratch:
        base = Path(scratch)
        local = LocalBuild(base)
        local.environment = {feature_sets.VARIABLE: feature_sets.BASE}
        started = time.monotonic()
        first = local.run_folder("base", BASE_RUN, 1)
        report = Report()
        materialize_cases.run(report, first)
        record["cases"] = report.steps
        record["builds"]["base"] = build_record(first, time.monotonic() - started, peak_bytes(), published)
        for name, run in SET_RUNS.items():
            directory = base / f"set_{name}"
            directory.mkdir()
            pin_sha, extract_sha = base_input(first, directory, run)
            started = time.monotonic()
            done = build_set(directory, run, name, pin_sha, extract_sha)
            if done.returncode != 0:
                raise RuntimeError(f"set {name} exited {done.returncode}: {(done.stdout + done.stderr)[-600:]}")
            record["builds"][name] = build_record(directory, time.monotonic() - started, peak_bytes(), published)
        work = first / "features_work" / "features.duckdb"
        record["staging_bytes"] = {
            "work_database": work.stat().st_size if work.is_file() else None,
            "staging_database": (first / "staging.duckdb").stat().st_size,
        }
        shutil.copy2(first / "features_work" / "build" / "target" / "run_results.json", folder / "base_run_results.json")
    path = folder / "measure.json"
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    return path


def compare(before: str, after: str) -> bool:
    """Require the same tables, row counts, column lists and content hashes in every build; write ``compare.json`` beside the later measurement."""
    one, two = (json.loads((OUT / label / "measure.json").read_text()) for label in (before, after))
    differences: list[str] = []
    checked = 0
    for build in sorted(set(one["builds"]) | set(two["builds"])):
        left, right = one["builds"].get(build, {}).get("tables", {}), two["builds"].get(build, {}).get("tables", {})
        for table in sorted(set(left) | set(right)):
            checked += 1
            if left.get(table) != right.get(table):
                differences.append(f"{build}.{table}: {left.get(table)} != {right.get(table)}")
    summary = {
        "before": before,
        "after": after,
        "tables_checked": checked,
        "identical": not differences,
        "differences": differences,
        "wall_seconds": {build: [one["builds"][build]["wall_seconds"], two["builds"][build]["wall_seconds"]] for build in one["builds"]},
        "children_peak_bytes": {build: [one["builds"][build]["children_peak_bytes"], two["builds"][build]["children_peak_bytes"]] for build in one["builds"]},
        "node_seconds_total": {build: [one["builds"][build]["node_seconds_total"], two["builds"][build]["node_seconds_total"]] for build in one["builds"]},
        "staging_bytes": [one["staging_bytes"], two["staging_bytes"]],
    }
    (OUT / after / "compare.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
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
