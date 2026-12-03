"""Compare the data tables of two builds of one pin, called by the feature store build runner.

A rebuild with the same pin and data must give the same rows in every data table. ``differing_tables`` uses the comparison of
``materialize_compare.exact_difference``: it reports a table whose ordered column names and types differ, and otherwise a table with a row that one build
holds more often than the other (DuckDB ``EXCEPT ALL`` both ways, so NULL equals NULL, NaN equals NaN and -0.0 equals 0.0, as DuckDB compares them). Two
different rows can have the same DuckDB row hash, so the row count and the sum of the row hashes are evidence only. The first few reported tables show a few
rows that only one build holds, each with its own build's columns, so a failing case points at the table and the column that changed.
"""

from __future__ import annotations

import importlib
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

TABLE_HASH = "select count(*), sum(hash(t)::hugeint) from {table} as t"
TABLE_COLUMNS = (
    "select column_name, data_type from information_schema.columns where table_schema = current_schema() and table_name = ? order by ordinal_position"
)
BUILD_LOCATION = "select path, current_schema() from duckdb_databases() where database_name = current_database()"
ALL_ROWS = "select * from {one}.{table}"
EXTRA_ROWS = "select * from {one}.{table} except all select * from {two}.{table}"
ORDERED_ROWS = "select * from ({rows}) order by all"
ROW_COUNT = "select count(*) from ({rows})"
SAMPLED_TABLES = 3
SAMPLE_ROWS = 3
SAMPLE_CHARACTERS = 400
ABSENT = "<no such column>"


def ident(name: str) -> str:
    """A DuckDB identifier in double quotes, with each double quote inside it doubled."""
    return '"' + name.replace('"', '""') + '"'


def fingerprint(connection: Any, table: str) -> tuple[Any, ...]:
    """The row count and the sum of the row hashes of one table."""
    return tuple(connection.execute(TABLE_HASH.format(table=ident(table))).fetchone())


def columns(connection: Any, table: str) -> list[tuple[str, str]]:
    """The ordered column names and types of one table."""
    return [(name, kind) for name, kind in connection.execute(TABLE_COLUMNS, [table]).fetchall()]


def attached(first: Any, second: Any) -> tuple[Any, list[str]]:
    """A new in-memory connection with the database files of both builds attached read-only, and for each build the qualified name of its current schema
    in that connection. The connections of the builds are only read."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect()
    names: list[str] = []
    try:
        for catalog, build in zip(("one", "two"), (first, second), strict=True):
            path, schema = build.execute(BUILD_LOCATION).fetchone()
            if not path:
                raise ValueError("a build to compare must be a database file, not an in-memory database")
            quoted = str(path).replace("'", "''")
            connection.execute(f"attach '{quoted}' as {catalog} (read_only)")
            names.append(f"{catalog}.{ident(schema)}")
        return connection, names
    except BaseException:
        connection.close()
        raise


def same_value(a: Any, b: Any) -> bool:
    """Whether two column values are equal as DuckDB compares them: NULL equals NULL, NaN equals NaN and -0.0 equals 0.0. Values of different Python types
    differ, so a DECIMAL and a DOUBLE of one number are shown as changed."""
    return type(a) is type(b) and (a == b or (a != a and b != b))


def row_sample(connection: Any, names: list[str], table: str, same_columns: bool) -> dict[str, Any]:
    """Rows that only the first or only the second build holds (every row of each build when the columns differ), as column-to-value text, each with its own
    build's columns, and for rows with the same first column value in both sets the columns whose values differ."""
    sides: list[list[dict[str, Any]]] = []
    for one, two in ((names[0], names[1]), (names[1], names[0])):
        rows = EXTRA_ROWS.format(one=one, two=two, table=ident(table)) if same_columns else ALL_ROWS.format(one=one, table=ident(table))
        result = connection.execute(ORDERED_ROWS.format(rows=rows))
        keys = [column[0] for column in result.description]
        sides.append([dict(zip(keys, row, strict=True)) for row in result.fetchall()])

    def shown(rows: list[dict[str, Any]]) -> list[str]:
        return sorted(str(row)[:SAMPLE_CHARACTERS] for row in rows)[:SAMPLE_ROWS]

    def first_value(row: dict[str, Any]) -> str:
        return str(next(iter(row.values()), None))

    second_by_key = {first_value(row): row for row in sides[1]}
    changed: dict[str, dict[str, list[str]]] = {}
    for row in sides[0]:
        other = second_by_key.get(first_value(row))
        if other is not None and len(changed) < SAMPLE_ROWS:
            keys = [*row, *(key for key in other if key not in row)]
            changed[first_value(row)] = {
                key: [str(row.get(key, ABSENT))[:SAMPLE_CHARACTERS], str(other.get(key, ABSENT))[:SAMPLE_CHARACTERS]]
                for key in keys
                if key not in row or key not in other or not same_value(row[key], other[key])
            }
    return {"only_in_first_build": shown(sides[0]), "only_in_second_build": shown(sides[1]), "changed_columns_by_first_column": changed}


def differing_tables(first: Any, second: Any, tables: Iterable[str]) -> dict[str, dict[str, Any]]:
    """The tables whose ordered columns and types differ between two builds (reported with both column lists, rows not compared), or whose rows differ (with
    the count of rows that only each build holds), each with both fingerprints as evidence; the first few also carry a sample of the differing rows. Both
    builds must be connections to database files."""
    connection, names = attached(first, second)
    found: dict[str, dict[str, Any]] = {}
    try:
        for table in sorted(tables):
            one, two = columns(first, table), columns(second, table)
            entry: dict[str, Any] = {}
            if one != two:
                entry = {"columns_first": [f"{name} {kind}" for name, kind in one], "columns_second": [f"{name} {kind}" for name, kind in two]}
            else:
                extra = [
                    connection.execute(ROW_COUNT.format(rows=EXTRA_ROWS.format(one=a, two=b, table=ident(table)))).fetchone()[0]
                    for a, b in ((names[0], names[1]), (names[1], names[0]))
                ]
                if not any(extra):
                    continue
                entry = {"rows_only_in_first_build": extra[0], "rows_only_in_second_build": extra[1]}
            entry["rows_and_hash_first"] = [str(value) for value in fingerprint(first, table)]
            entry["rows_and_hash_second"] = [str(value) for value in fingerprint(second, table)]
            if len(found) < SAMPLED_TABLES:
                entry["sample"] = row_sample(connection, names, table, one == two)
            found[table] = entry
    finally:
        connection.close()
    return found


SYNTHETIC_TABLES = {
    "collides": ("select 1 as id, null::double as v", "select 1 as id, -4.645812804824922e112::double as v", True),
    "same": (
        "select * from (values (1, null::double, 'nan'::double, -0.0::double), (2, 1.5::double, null::double, 0.0::double)) as t(id, a, b, z)",
        "select * from (values (1, null::double, 'nan'::double, 0.0::double), (2, 1.5::double, null::double, -0.0::double)) as t(id, a, b, z)",
        False,
    ),
    "added_column": ("select 1 as id", "select 1 as id, 2 as extra", True),
    "changed_list": ("select 1 as id, [1, 2] as l", "select 1 as id, [1, 3] as l", True),
    "decimal_double": ("select 1 as id, 1.5::decimal(4, 1) as v", "select 1 as id, 1.5::double as v", True),
    "repeated_row": ("select * from (values (1), (2)) as t(id)", "select * from (values (1), (2), (2)) as t(id)", True),
    "dropped_row": ("select * from (values (1), (2)) as t(id)", "select * from (values (1)) as t(id)", True),
    'quoted"name': ("select 1 as id", "select 2 as id", True),
}
SYNTHETIC_DESCRIPTIONS = {
    "collides": "a NULL against -4.645812804824922e112, with the same row count and DuckDB row hash",
    "same": "equal rows with NULL and NaN in both and -0.0 in one build where the other holds 0.0",
    "added_column": "one row in each build and a column only the second build adds",
    "changed_list": "a LIST value that differs in one element",
    "decimal_double": "the same value as DECIMAL in one build and DOUBLE in the other",
    "repeated_row": "a row that the second build holds twice and the first once",
    "dropped_row": "a row that only the first build holds",
    'quoted"name': "a changed row in a table whose name holds a double quote",
}
SYNTHETIC_SCHEMA = 'quoted"schema'


def synthetic_cases() -> dict[str, dict[str, Any]]:
    """Two builds as database files, in a schema whose name holds a double quote, with one table for each case of ``SYNTHETIC_TABLES``. For each case:
    whether ``differing_tables`` reports the table exactly when the case expects it (``collides`` also requires the same row count and row hash in both
    builds), what it reported and any error it raised."""
    duckdb: Any = importlib.import_module("duckdb")
    found: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory(prefix="rebuild_cases_") as scratch:
        paths = [Path(scratch) / f"build_{side}.duckdb" for side in ("one", "two")]
        for side, path in enumerate(paths):
            build = duckdb.connect(str(path))
            build.execute(f"create schema {ident(SYNTHETIC_SCHEMA)}")
            for table, sql in SYNTHETIC_TABLES.items():
                build.execute(f"create table {ident(SYNTHETIC_SCHEMA)}.{ident(table)} as {sql[side]}")
            build.close()
        builds: list[Any] = []
        try:
            for path in paths:
                builds.append(duckdb.connect(str(path), read_only=True))
                builds[-1].execute(f"set schema = '{ident(SYNTHETIC_SCHEMA)}'")
            for table, (_, _, expected) in SYNTHETIC_TABLES.items():
                try:
                    reported = differing_tables(builds[0], builds[1], [table])
                except Exception as error:
                    found[table] = {"passed": False, "error": f"{type(error).__name__}: {error}"}
                    continue
                collides = table != "collides" or fingerprint(builds[0], table) == fingerprint(builds[1], table)
                found[table] = {"passed": collides and (table in reported) == expected, "reported": reported}
        finally:
            for build in builds:
                build.close()
    return found
