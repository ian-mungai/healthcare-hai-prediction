"""Cases for the silver cleaning rules, run on the real text of the dbt tests and the features build code in small DuckDB databases (no Docker).

    .venv/bin/python -m scripts.lakehouse.silver_cleaning_cases [--output <report.json>]

Cases (Phase 6, silver slice 3; owner decision "PLACES same-edition disagreements", Nov 9 2026):

* ``assert_county_health_grain``: two PLACES rows of one release, county, measure, value type and data year that give different values are allowed (the
  spine holds them as ``held_in_staging``); two that give the same published value still fail the test.
* ``assert_suppressed_values_stay_missing``: a value a publisher suppressed or withheld (HHS ``-999999``, a Geographic Variation ``*`` or ``NA``, an HSA ``*``)
  is never filled: the test passes on the models as built and fails on a model that gives a suppressed value a number.
* ``features_build.held_in_staging_counts``: the build receipt counts the rows of each ``int_spine_*`` table that end ``held_in_staging``, per source.
"""

from __future__ import annotations

import argparse
import importlib
import json
import re
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
TESTS = ROOT / "dbt/tests"
REF = re.compile(r"\{\{\s*ref\('([a-z0-9_]+)'\)\s*\}\}")
HHS_COLUMNS = ("total_beds_7_day_avg", "icu_beds_used_7_day_avg")


def render(name: str) -> str:
    """The text of a dbt test with each ``ref`` replaced by the relation name and the HHS column macro by two columns."""
    jinja2: Any = importlib.import_module("jinja2")
    text = REF.sub(lambda match: match.group(1), (TESTS / name).read_text())
    return str(jinja2.Template(text).render(hhs_numeric_columns=lambda: list(HHS_COLUMNS)))


def run(connection: Any, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in connection.execute(sql).fetchall()]


PLACES_COLUMNS = (
    "member_sha256 varchar, county_fips varchar, measureid varchar, datavaluetypeid varchar, data_year integer, data_value_published varchar, "
    "low_confidence_limit double"
)


def grain_tables(connection: Any, places: list[tuple[Any, ...]]) -> None:
    connection.execute(f"create table int_places_county_values ({PLACES_COLUMNS})")
    connection.executemany("insert into int_places_county_values values (?, ?, ?, ?, ?, ?, ?)", places)
    connection.execute("create table int_gv_county_values (member_sha256 varchar, county_fips varchar, data_year integer, bene_age_lvl varchar, field varchar)")
    connection.execute("create table int_wonder_county_deaths (member_sha256 varchar, county_fips varchar, data_year integer)")


def grain_cases(duckdb: Any, record: Callable[..., bool]) -> None:
    pair = [("f1", "13001", "DIABETES", "AgeAdjPrv", 2022, "10.0", 8.0), ("f1", "13001", "DIABETES", "AgeAdjPrv", 2022, "12.0", 9.0)]
    same = [("f1", "13001", "DIABETES", "AgeAdjPrv", 2022, "10.0", 8.0), ("f1", "13001", "DIABETES", "AgeAdjPrv", 2022, "10.0", 8.0)]
    for name, rows, wanted in (
        ("two rows of one edition with different values are not a repeated grain", pair, 0),
        ("two rows of one edition with the same published value still fail", same, 1),
    ):
        connection = duckdb.connect()
        try:
            grain_tables(connection, rows)
            found = run(connection, render("assert_county_health_grain.sql"))
        finally:
            connection.close()
        record("S1", name, len(found) == wanted, wanted=wanted, found=len(found))


def never_fill_tables(connection: Any, fill: str | None) -> None:
    """Silver tables and their staged sources with one suppressed value in each of HHS, Geographic Variation and HSA; ``fill`` plants a fill in one of them."""
    hhs_columns = ", ".join(f"{column} varchar" for column in HHS_COLUMNS)
    connection.execute(f"create table stg_hhs_capacity_csv (_member_sha256 varchar, _row_number integer, hospital_pk varchar, {hhs_columns})")
    connection.execute("insert into stg_hhs_capacity_csv values ('f1', 1, 'h1', '-999999', '5')")
    number = ", ".join(f"{column} double" for column in HHS_COLUMNS)
    connection.execute(f"create table int_hhs_capacity_weeks (member_sha256 varchar, source_row_number integer, suppressed_fields varchar[], {number})")
    planted = fill == "hhs"
    connection.execute(
        "insert into int_hhs_capacity_weeks values ('f1', 1, ?, ?, 5)",
        [[] if planted else [HHS_COLUMNS[0]], 2.0 if planted else None],
    )
    connection.execute("create table int_gv_county_values (value_published varchar, value_number double, missing_token varchar, gv_value_key varchar)")
    connection.execute(
        "insert into int_gv_county_values values ('*', ?, '*', 'k1'), ('NA', null, 'NA', 'k2'), ('7', 7, null, 'k3')", [3.0 if fill == "gv" else None]
    )
    connection.execute(
        "create table int_hsa_zip_cases (hsa_row_key varchar, total_cases double, total_days_of_care double, total_charges double, "
        "is_cases_suppressed boolean, is_days_suppressed boolean, is_charges_suppressed boolean)"
    )
    connection.execute(
        "insert into int_hsa_zip_cases values ('r1', ?, null, 5, true, true, false)",
        [1.0 if fill == "hsa" else None],
    )


def never_fill_cases(duckdb: Any, record: Callable[..., bool]) -> None:
    for fill in (None, "hhs", "gv", "hsa"):
        connection = duckdb.connect()
        try:
            never_fill_tables(connection, fill)
            found = run(connection, render("assert_suppressed_values_stay_missing.sql"))
        finally:
            connection.close()
        name = "the models as built keep every suppressed value missing" if fill is None else f"a fill of a suppressed {fill} value is reported"
        record("S2", name, len(found) == (0 if fill is None else 1), planted=fill, rows=len(found), source=[row[0] for row in found])


def held_count_cases(duckdb: Any, record: Callable[..., bool]) -> None:
    features_build = importlib.import_module("scripts.features.features_build")
    connection = duckdb.connect()
    try:
        connection.execute("create table int_spine_county_measures (measure_source varchar, alignment_status varchar)")
        connection.executemany(
            "insert into int_spine_county_measures values (?, ?)",
            [("places", "held_in_staging"), ("places", "held_in_staging"), ("places", "aligned"), ("wonder", "held_in_staging"), ("rucc", "aligned")],
        )
        connection.execute("create table int_spine_hai_outcomes (alignment_status varchar)")
        connection.executemany("insert into int_spine_hai_outcomes values (?)", [("held_in_staging",), ("aligned",)])
        connection.execute("create table int_spine_zip (value_note varchar)")
        found = features_build.held_in_staging_counts(connection)
    finally:
        connection.close()
    wanted = [
        {"table": "int_spine_county_measures", "source": "places", "held_in_staging": 2},
        {"table": "int_spine_county_measures", "source": "rucc", "held_in_staging": 0},
        {"table": "int_spine_county_measures", "source": "wonder", "held_in_staging": 1},
        {"table": "int_spine_hai_outcomes", "source": "int_spine_hai_outcomes", "held_in_staging": 1},
    ]
    record("S3", "the build receipt counts held_in_staging rows per table and source", found == wanted, found=found)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    duckdb = importlib.import_module("duckdb")
    steps: list[dict[str, Any]] = []

    def record(case: str, name: str, ok: bool, **evidence: Any) -> bool:
        steps.append({"case": case, "name": name, "verdict": "pass" if ok else "fail", **evidence})
        return ok

    for group in (grain_cases, never_fill_cases, held_count_cases):
        try:
            group(duckdb, record)
        except Exception as error:  # a case that cannot run is a failure with its cause
            record(group.__name__, "the case ran", False, error=f"{type(error).__name__}: {str(error)[:300]}")
    text = json.dumps(steps, indent=2, sort_keys=True, default=str) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    sys.stdout.write(text)
    return 1 if any(step["verdict"] == "fail" for step in steps) else 0


if __name__ == "__main__":
    raise SystemExit(main())
