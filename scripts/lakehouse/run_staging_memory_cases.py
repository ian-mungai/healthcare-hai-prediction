"""Memory cases of the HCAI utilization staging query, run with DuckDB and the real macros and no Docker.

    .venv/bin/python -m scripts.lakehouse.run_staging_memory_cases

``stg_hcai_util_pages_csv`` and ``stg_hcai_util_nonresponse_csv`` read the bronze table through one safety flag per typed number column
(``hcai_util_safe_flags``) and a projection that reads each flag twice (``hcai_util_staging_projection``). The gold fixture build runs them at 8 threads
inside a 4 GB limit. A 15-row table must not need more than a fraction of that: the query's memory scales with its expressions and threads, not its rows.
A reviewed-token list of 11 strings written as ``x IN (...)`` gave each of the 214 flags a heavy plan, and the build ran out of memory.

Each case renders the macros of ``dbt/macros/state_columns.sql`` with Jinja (a macro that only returns a list is evaluated as that list), writes a
15-row bronze table of edge values, runs the staging query in a child process at 8 threads with a 4 GB limit and reads the child's peak resident memory.
The values are compared with an independent Python mirror of the typing rule, so the safe flags, the carried text and ``unsafe_value_fields`` cannot change.
"""

from __future__ import annotations

import argparse
import ast
import multiprocessing
import re
import resource
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
MACROS = ROOT / "dbt/macros/state_columns.sql"
THREADS = 8
LIMIT = "4GB"
DEADLINE_SECONDS = 120
PEAK_BYTES = 1024 * 2**20
RETURN_MACRO = re.compile(r"\{% macro (\w+)\(\) %\}\s*(?:\{#-(?:(?!-#\}).)*-#\}\s*)?\{\{ return\((.*?)\) \}\}\s*\{% endmacro %\}", re.DOTALL)
# Edge values of a typed number column; each column starts at a different one.
VALUES: tuple[str | None, ...] = (
    "12",
    "1,234.5",
    " 7 ",
    "",
    None,
    "N/A",
    "--",
    "abc",
    "1e5",
    "-.5",
    "SENTINEL_X",
    "#DIV/0!",
    "3.",
    ".",
    "1,2,3",
)
QUERY = (
    "with bronze_rows as (select * from fixture), bronze as (select *, @FLAGS@ from bronze_rows)\nselect @PROJECTION@ from bronze order by bronze._row_number"
)
NUMBER = re.compile(r"-?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][-+]?[0-9]+)?")


def render(path: Path) -> tuple[str, list[str], list[str]]:
    """Return the staging query of the macro file, the typed number columns and the reviewed tokens."""
    import jinja2

    text = path.read_text()
    lists: dict[str, Any] = {name: ast.literal_eval(value) for name, value in RETURN_MACRO.findall(text)}
    environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=jinja2.select_autoescape(default=False, default_for_string=False))
    environment.globals.update({name: (lambda value=value: value) for name, value in lists.items()})
    template = environment.from_string(RETURN_MACRO.sub("", text) + "{{ hcai_util_safe_flags() }}\n@@\n{{ hcai_util_staging_projection() }}")
    flags, projection = template.render().split("@@")
    columns = [*lists["hcai_util_coordinate_columns"], *lists["hcai_util_numeric_columns"]]
    query = QUERY.replace("@FLAGS@", flags).replace("@PROJECTION@", projection)
    return query, columns, lists["state_missing_tokens"]


def fixture(query: str, columns: list[str]) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Return the bronze table: its columns (every ``bronze.<name>`` the projection reads, apart from the flags) and 15 rows."""
    names = ["_object_key", "_member_sha256", "_row_number"]
    for name in re.findall(r"\bbronze\.([a-z_][a-z0-9_]*)", query):
        if not name.endswith("_is_safe") and name not in names and name not in columns:
            names.append(name)
    names.extend(columns)
    rows = []
    for index in range(len(VALUES)):
        row: list[Any] = [f"object-{index}", f"sha-{index}", index + 1]
        row.extend(f"text {index}" for _ in names[3 : len(names) - len(columns)])
        row.extend(VALUES[(index + position) % len(VALUES)] for position in range(len(columns)))
        rows.append(tuple(row))
    return names, rows


def safe(value: str | None, tokens: list[str]) -> bool:
    """The typing rule, written apart from the SQL: blank, a reviewed token or a plain number once thousands separators go."""
    if value is None or value.strip(" ") == "":
        return True
    return value.strip(" ") in tokens or NUMBER.fullmatch(value.replace(",", "").strip(" ")) is not None


def child(path: Path, pipe: Any) -> None:
    """Run the staging query in this process and send its rows and this process's peak resident memory (or the error text) through the pipe."""
    import duckdb

    try:
        query, columns, _ = render(path)
        names, rows = fixture(query, columns)
        connection = duckdb.connect()
        connection.execute(f"set memory_limit='{LIMIT}'")
        connection.execute(f"set threads={THREADS}")
        types = ", ".join('"_row_number" bigint' if name == "_row_number" else f'"{name}" varchar' for name in names)
        connection.execute("create table fixture (@TYPES@)".replace("@TYPES@", types))
        marks = ", ".join("?" for _ in names)
        connection.executemany("insert into fixture values (@MARKS@)".replace("@MARKS@", marks), rows)
        connection.execute("create or replace table staged as @QUERY@".replace("@QUERY@", query))
        cursor = connection.execute("select * from staged order by _row_number")
        produced: dict[str, Any] = {"columns": [item[0] for item in cursor.description], "rows": cursor.fetchall()}
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # bytes on macOS, KiB on Linux
        produced["peak_bytes"] = peak if sys.platform == "darwin" else peak * 1024
    except Exception as error:
        produced = {"error": str(error).splitlines()[0]}
    pipe.send(produced)


def run(path: Path) -> dict[str, Any]:
    """Run ``child`` for a macro file in its own process, so its peak memory is its own, and return what it sent within a deadline."""
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    process = context.Process(target=child, args=(path, sender))
    process.start()
    try:
        if not receiver.poll(DEADLINE_SECONDS):
            return {"error": f"no result within {DEADLINE_SECONDS} s"}
        return receiver.recv()
    finally:
        process.terminate()
        process.join()


def expected(query: str, columns: list[str], tokens: list[str]) -> list[tuple[Any, ...]]:
    """The value columns and ``unsafe_value_fields`` of each fixture row, from the mirror."""
    names, rows = fixture(query, columns)
    position = {name: names.index(name) for name in columns}
    out = []
    for row in rows:
        values = [row[position[name]] if safe(row[position[name]], tokens) else None for name in columns]
        unsafe = "|".join(name for name in columns if not safe(row[position[name]], tokens))
        out.append((*values, unsafe or None))
    return out


def cases(path: Path = MACROS) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    query, columns, tokens = render(path)
    result = run(path)
    if "error" in result:
        sys.stdout.write(f"staging query: {result['error']}\n")
    checks[f"the staging query builds at {THREADS} threads within {LIMIT}"] = "error" not in result
    checks["its peak resident memory stays under 1 GiB"] = result.get("peak_bytes", PEAK_BYTES) < PEAK_BYTES
    if "error" not in result:
        sys.stdout.write(f"peak resident memory {result['peak_bytes'] // 2**20} MiB\n")
        header = result["columns"]
        got = [tuple(row[header.index(name)] for name in [*columns, "unsafe_value_fields"]) for row in result["rows"]]
        checks["the carried text and unsafe_value_fields match the mirror"] = got == expected(query, columns, tokens)
    return checks


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--macros", type=Path, default=MACROS, help="the macro file to check (default: the repository's)")
    arguments = parser.parse_args()
    results = cases(arguments.macros)
    for name, ok in results.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}\n")
    failed = [name for name, ok in results.items() if not ok]
    sys.stdout.write(f"staging memory cases: {len(results) - len(failed)} of {len(results)} checks passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
