"""Cases for the silver cleaning rules, run on the real text of the dbt tests and the features build code in small DuckDB databases (no Docker).

    .venv/bin/python -m scripts.lakehouse.silver_cleaning_cases [--output <report.json>]

Cases (Phase 6, silver slice 3; owner decision "PLACES same-edition disagreements", Nov 9 2026):

* ``int_places_county_values`` and ``assert_county_health_grain`` (owner decision "PLACES same-edition disagreements", Nov 9 2026; project standard rule 13):
  rows of one release, county, measure, value type and data year are compared as typed values with explicit missing and suppression states (10.0 and 10.00
  are equal, NULL and a blank are both missing, ``*`` is a suppression mark). A pair that differs keeps its published observations, takes typed value and limits
  missing and ``value_hold_reason = held_in_staging``. A pair that differs only in confidence limits is not a conflict. An exact duplicate still fails the test.
* ``assert_suppressed_values_stay_missing``: a value a publisher suppressed or withheld is never filled. The real silver models (compiled with the offline
  ``lint`` target) are built from staged rows that carry each publisher's suppression: PLACES footnoted blanks, WONDER tokens, Medicare inpatient provider
  blanks, HSA ``*`` cells and whole rows, Geographic Variation ``*`` and ``NA`` and HHS ``-999999``. The test passes on them and reports each regression
  (a fill with its marker cleared, a null suppression list, a missing silver row).
* SODA3 export.csv display format (owner decision of Dec 4 2026; project standard rule 25): the HHS and PLACES exports write numbers with thousands
  separators (``1,463``, ``-999,999``). Silver types a well-formed grouped number as its plain number, treats ``-999,999`` as the HHS suppression, types
  old-format rows exactly as before and never types a malformed group (``12,34``, ``1,2,3``). The real cast, kept-value and never-fill tests agree.
"""

from __future__ import annotations

import argparse
import importlib
import json
import re
import sys
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from scripts.lakehouse import feature_columns
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]


def run(connection: Any, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in connection.execute(sql).fetchall()]


DBT_CODE = "import sys; from dbt.cli.main import dbtRunner; sys.exit(0 if dbtRunner().invoke(sys.argv[1:]).success else 1)"
TOOL_PYTHON = ROOT / ".tools/sqlfluff/bin/python"
SILVER_MODELS = (
    "int_places_county_values",
    "int_wonder_county_deaths",
    "int_mup_providers",
    "int_hsa_zip_cases",
    "int_gv_county_values",
    "int_hhs_capacity_weeks",
)
NEVER_FILL_TEST = "assert_suppressed_values_stay_missing"
NULLED_TEST = "assert_hhs_nulled_values_kept"
HHS_CAST_TEST = "assert_hhs_onc_values_cast"
GRAIN_TEST = "assert_county_health_grain"
CAST_TEST = "assert_county_health_values_cast"
CREATE_SQL = "create table {table} ({columns})"
INSERT_SQL = "insert into {table} values ({marks})"
START, END = "2022-01-01", "2022-12-31"


def macro_list(file: str, name: str) -> list[str]:
    """The quoted names a macro returns, read from its file."""
    text = (ROOT / "dbt/macros" / file).read_text()
    body = text[text.index(f"macro {name}()") :]
    return re.findall(r"'([a-z0-9_]+)'", body[body.index("return([") : body.index("]) }}")])


def compile_real(folder: Path) -> Path:
    """Compile the real silver models and the never-fill test with the offline ``lint`` target; returns the compiled folder."""
    environment = {**feature_columns.dbt_environment(ROOT / "dbt"), "JOB_THREADS": "1", "DUCKDB_MEMORY_LIMIT": "1GB"}
    arguments = ["-c", DBT_CODE, "compile", "--project-dir", "dbt", "--profiles-dir", "dbt", "--target", "lint", "--target-path", str(folder / "target")]
    done = run_command(
        str(TOOL_PYTHON),
        [*arguments, "--select", *SILVER_MODELS, NEVER_FILL_TEST, GRAIN_TEST, CAST_TEST, NULLED_TEST, HHS_CAST_TEST],
        cwd=ROOT,
        env=environment,
        timeout=600,
    )
    if done.returncode != 0:
        raise RuntimeError(f"dbt compile exited {done.returncode}: {(done.stdout + done.stderr)[-400:]}")
    return folder / "target/compiled/hai"


def create(connection: Any, table: str, columns: Sequence[str], rows: list[tuple[Any, ...]]) -> None:
    connection.execute(CREATE_SQL.format(table=table, columns=", ".join(f"{column} varchar" for column in columns)))
    if rows:
        connection.executemany(INSERT_SQL.format(table=table, marks=", ".join("?" for _ in columns)), rows)


def staged_tables(connection: Any, places_rows: list[tuple[Any, ...]] | None = None, hhs_rows: list[tuple[Any, ...]] | None = None) -> None:
    """The staged publisher rows, each source with the suppression state its publisher uses (blank with a footnote, a token, a mark, -999999)."""
    connection.execute(
        "create table stg_bronze__geography_file_periods (member_sha256 varchar, bronze_table varchar, vintage varchar, period_start date, period_end date)"
    )
    connection.executemany(
        "insert into stg_bronze__geography_file_periods values (?, ?, ?, ?, ?)",
        [("f_places", "places", "2022", START, END), ("f_wonder", "wonder_county_mortality", "2020", START, END), ("f_hsa", "cms_hsa_csv", "2019", START, END)],
    )
    create(connection, "hhs_reviewed_ccn_matches", ("hospital_pk", "ccn", "evidence"), [])
    places: tuple[str, ...] = (
        "_member_sha256",
        "_row_number",
        "locationid",
        "stateabbr",
        "locationname",
        "measureid",
        "datavaluetypeid",
        "data_value",
        "data_value_footnote_symbol",
    )
    places += ("year", "low_confidence_limit", "high_confidence_limit", "totalpopulation")
    create(
        connection,
        "stg_places",
        places,
        places_rows
        if places_rows is not None
        else [
            ("f_places", "1", "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", "10.5", None, "2022", "9", "12", "1000"),
            ("f_places", "2", "13003", "GA", "Atkinson", "DIABETES", "AgeAdjPrv", "", "x", "2022", "", "", "500"),
            # a footnoted blank of the 2020 release form: no locationid, the county comes from its state and name
            ("f_places", "3", "", "GA", "Baker", "OBESITY", "AgeAdjPrv", "", "x", "2022", "", "", "500"),
        ],
    )
    wonder: tuple[str, ...] = ("_member_sha256", "_row_number", "county_code", "year_code", "deaths", "population", "crude_rate")
    wonder += ("crude_rate_lower_95_confidence_interval", "crude_rate_upper_95_confidence_interval", "crude_rate_standard_error")
    create(
        connection,
        "stg_wonder_county_mortality",
        wonder,
        [
            ("f_wonder", "1", "13001", "2020", "25", "1000", "2.5", "1", "3", "0.1"),
            ("f_wonder", "2", "13003", "2020", "Suppressed", "500", "Unreliable", "", "", ""),
        ],
    )
    mup_numeric = macro_list("mup_columns.sql", "mup_provider_numeric_columns")
    mup = (
        "_member_sha256",
        "_member_path",
        "rndrng_prvdr_ccn",
        "rndrng_prvdr_org_name",
        "rndrng_prvdr_state_abrvtn",
        "rndrng_prvdr_state_fips",
        "rndrng_prvdr_zip5",
        "rndrng_prvdr_ruca",
    )
    create(
        connection,
        "stg_cms_medicare_inpatient_by_provider",
        (*mup, *mup_numeric),
        [
            ("f_mup", "mup_dy22_ry24.csv", "010001", "A", "AL", "01", "35000", "1", *("5" for _ in mup_numeric)),
            ("f_mup", "mup_dy22_ry24.csv", "010002", "B", "AL", "01", "35001", "1", *("" for _ in mup_numeric)),
        ],
    )
    create(
        connection,
        "stg_cms_hsa_csv",
        ("_member_sha256", "_row_number", "medicare_prov_num", "zip_cd_of_residence", "total_cases", "total_days_of_care", "total_charges"),
        [("f_hsa", "1", "010001", "35000", "20", "100", "5000"), ("f_hsa", "2", "010001", "35001", "*", "*", "*"), ("f_hsa", "3", "010001", "*", "", "", "")],
    )
    create(
        connection,
        "stg_cms_geographic_variation_csv",
        ("_member_sha256", "_row_number", "bene_geo_lvl", "bene_geo_desc", "bene_geo_cd", "bene_age_lvl", "year", "benes_total", "benes_ffs"),
        [("f_gv", "1", "County", "A", "13001", "All", "2020", "100", "90"), ("f_gv", "2", "County", "B", "13003", "All", "2020", "*", "NA")],
    )
    hhs_numeric = macro_list("hhs_columns.sql", "hhs_numeric_columns")
    hhs: tuple[str, ...] = (
        "_member_sha256",
        "_row_number",
        "hospital_pk",
        "collection_week",
        "state",
        "ccn",
        "hospital_name",
        "address",
        "city",
        "zip",
        "hospital_subtype",
    )
    hhs += ("fips_code", "is_metro_micro", "is_corrected", "hhs_ids")
    create(
        connection,
        "stg_hhs_capacity_csv",
        (*hhs, *hhs_numeric),
        hhs_rows
        if hhs_rows is not None
        else [
            ("f_hhs", "1", "h1", "2022/01/07", "GA", "110001", "H", "a", "c", "30000", "S", "13001", "true", "false", "x", *("5" for _ in hhs_numeric)),
            (
                "f_hhs",
                "2",
                "h2",
                "2022/01/07",
                "GA",
                "110002",
                "H",
                "a",
                "c",
                "30000",
                "S",
                "13001",
                "true",
                "false",
                "x",
                "-999999",
                *("5" for _ in hhs_numeric[1:]),
            ),
        ],
    )


# The change a regression makes after the real models built: each fills or drops a suppressed value, most also clearing the marker that the old test read.
NEVER_FILL_REGRESSIONS = {
    "gv_fill_with_marker_cleared": (
        "geographic_variation",
        "update int_gv_county_values set value_number = 5, missing_token = null where value_published = '*'",
    ),
    "hsa_cell_fill_with_marker_cleared": (
        "hsa_zip_cases",
        "update int_hsa_zip_cases set total_cases = 1, is_cases_suppressed = false where hsa_row_key = 'f_hsa:2'",
    ),
    "hsa_whole_row_fill": ("hsa_zip_cases", "update int_hsa_zip_cases set zip_code = '35002', is_zip_suppressed = false where hsa_row_key = 'f_hsa:3'"),
    "hsa_cell_flag_null": ("hsa_zip_cases", "update int_hsa_zip_cases set is_cases_suppressed = null where hsa_row_key = 'f_hsa:2'"),
    "hsa_whole_row_flag_null": ("hsa_zip_cases", "update int_hsa_zip_cases set is_zip_suppressed = null where hsa_row_key = 'f_hsa:3'"),
    "hhs_suppression_list_null": ("hhs_capacity", "update int_hhs_capacity_weeks set suppressed_fields = null where hospital_pk = 'h2'"),
    "hhs_silver_row_missing": ("hhs_capacity", "delete from int_hhs_capacity_weeks where hospital_pk = 'h2'"),
    "hhs_value_filled": (
        "hhs_capacity",
        "update int_hhs_capacity_weeks set total_beds_7_day_avg = 2, suppressed_fields = [] where hospital_pk = 'h2'",
    ),
    "places_footnoted_blank_filled": ("places", "update int_places_county_values set data_value = 0 where county_fips = '13003'"),
    "places_crosswalk_blank_filled": ("places", "update int_places_county_values set data_value = 99 where places_row_key = 'f_places:3'"),
    "places_silver_row_missing": ("places", "delete from int_places_county_values where county_fips = '13003'"),
    "wonder_suppressed_filled": ("wonder", "update int_wonder_county_deaths set deaths = 10, deaths_token = null where county_fips = '13003'"),
    "mup_blank_filled": ("medicare_inpatient_provider", "update int_mup_providers set tot_benes = 7 where ccn = '010002'"),
}


def built(duckdb: Any, compiled: Path, places_rows: list[tuple[Any, ...]] | None = None, hhs_rows: list[tuple[Any, ...]] | None = None) -> Any:
    """A database with the staged rows and the real silver models built from them."""
    connection = duckdb.connect()
    staged_tables(connection, places_rows, hhs_rows)
    for model in SILVER_MODELS:
        sql = (compiled / f"models/silver/intermediate/{model}.sql").read_text()
        connection.execute(f"create table {model} as {sql}")
    return connection


def never_fill_cases(duckdb: Any, compiled: Path, record: Callable[..., bool]) -> None:
    test = (compiled / f"tests/{NEVER_FILL_TEST}.sql").read_text()
    connection = built(duckdb, compiled)
    try:
        found = run(connection, test)
    finally:
        connection.close()
    record("S2", "the real silver models built from staged suppression keep every suppressed value missing", not found, rows=len(found), found=found[:3])
    for name, (source, change) in NEVER_FILL_REGRESSIONS.items():
        connection = built(duckdb, compiled)
        try:
            connection.execute(change)
            found = run(connection, test)
        finally:
            connection.close()
        record(
            "S2", f"{name}: the test reports a {source} row", any(row[0] == source for row in found), rows=len(found), sources=sorted({row[0] for row in found})
        )


HELD = "held_in_staging"
# Two staged PLACES rows of one release, county, measure, value type and data year: (data_value, low limit, high limit) each, and the case's wanted result:
# whether both rows are held, and how many exact duplicates the grain test reports.
PLACES_PAIRS = {
    "different values": ((("10.0", "9", "11"), ("12.0", "11", "13")), True, 0),
    "10.0 and 10.00 are one value": ((("10.0", "9", "11"), ("10.00", "9", "11")), False, 1),
    "10.0 and 10.00 with different limits are one value": ((("10.0", "9", "11"), ("10.00", "8", "12")), False, 0),
    "-0.0 and 0.0 are one value": ((("-0.0", "9", "11"), ("0.0", "8", "12")), False, 0),
    "a value and a NULL": ((("12.0", "11", "13"), (None, None, None)), True, 0),
    "a NULL and a blank are both missing": (((None, None, None), ("", "", "")), False, 1),
    "a value and a suppression mark": ((("12.0", "11", "13"), ("*", "", "")), True, 0),
    "a suppression mark and a blank differ": ((("*", "", ""), ("", "", "")), True, 0),
    "limit-only difference": ((("10.0", "9", "11"), ("10.0", "8", "12")), False, 0),
    "exact duplicate": ((("10.0", "9", "11"), ("10.0", "9", "11")), False, 1),
    "one value at two limits and a different value": ((("10.0", "9", "11"), ("10.0", "8", "12"), ("11.0", "9", "11")), True, 0),
    "two exact duplicates and a different value": ((("10.0", "9", "11"), ("10.0", "9", "11"), ("11.0", "9", "11")), True, 1),
}


def places_row(number: int, value: tuple[str | None, str | None, str | None]) -> tuple[Any, ...]:
    return ("f_places", str(number), "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", value[0], None, "2022", value[1], value[2], "1000")


def places_cases(duckdb: Any, compiled: Path, record: Callable[..., bool]) -> None:
    grain = (compiled / f"tests/{GRAIN_TEST}.sql").read_text()
    for name, (values, held, duplicates) in PLACES_PAIRS.items():
        title = f"{name}: held is {held}, the published observations are kept and the grain test reports {duplicates}"
        try:
            connection = built(duckdb, compiled, [places_row(number, value) for number, value in enumerate(values, 1)])
            try:
                rows = run(
                    connection,
                    "select data_value_published, data_value, low_confidence_limit, high_confidence_limit, value_hold_reason "
                    "from int_places_county_values order by source_row_number",
                )
                found = [row for row in run(connection, grain) if row[0] == "places"]
            finally:
                connection.close()
        except Exception as error:  # a case that cannot run is a failure with its cause
            record("S1", title, False, error=f"{type(error).__name__}: {str(error)[:200]}")
            continue
        published = [row[0] for row in rows] == [value[0] for value in values]
        flagged = all(row[4] == HELD and row[1:4] == (None, None, None) for row in rows) if held else all(row[4] is None for row in rows)
        record("S1", title, published and flagged and len(found) == duplicates, rows=rows, grain=len(found))


# Staged PLACES cells in each suppression form (value, footnote symbol): the cast test must report none of them.
CAST_FORMS = {
    "a literal * value": ("*", None),
    "a footnoted blank": ("", "x"),
    "a plain blank": ("", None),
    "a NULL value": (None, "x"),
}


def cast_cases(duckdb: Any, compiled: Path, record: Callable[..., bool]) -> None:
    cast = (compiled / f"tests/{CAST_TEST}.sql").read_text()
    for name, (value, footnote) in CAST_FORMS.items():
        row = ("f_places", "1", "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", value, footnote, "2022", "", "", "1000")
        connection = built(duckdb, compiled, [row])
        try:
            found = [found for found in run(connection, cast) if found[0] == "places"]
        finally:
            connection.close()
        record("S3", f"{name}: the cast test reports no places row", not found, found=found[:3])
    row = ("f_places", "1", "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", "12abc", None, "2022", "", "", "1000")
    connection = built(duckdb, compiled, [row])
    try:
        found = [found for found in run(connection, cast) if found[0] == "places"]
    finally:
        connection.close()
    record("S3", "a value that is neither a number nor a mark: the cast test reports a places row", bool(found), found=found[:3])
    # A 2020-release form row with no county ID that the name crosswalk makes a county row: its literal NaN must reach the cast test too.
    rows = [
        ("f_places", "1", "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", "10.5", None, "2022", "9", "12", "1000"),
        ("f_places", "2", "", "GA", "Baker", "OBESITY", "AgeAdjPrv", "NaN", None, "2022", "", "", "1000"),
    ]
    connection = built(duckdb, compiled, rows)
    try:
        eligible = run(connection, "select places_row_key from int_places_county_values where county_source = 'places_name_crosswalk'")
        found = [found for found in run(connection, cast) if found[0] == "places"]
    finally:
        connection.close()
    record(
        "S3",
        "a crosswalk county row without a county ID and a NaN value: the cast test reports that places row",
        eligible == [("f_places:2",)] and found == [("places", "f_places:2")],
        eligible=eligible,
        found=found[:3],
    )


# Published HHS texts in the first numeric column, one row each, and what silver must make of each: (typed value, suppressed, negative, kept as rejected).
HHS_DISPLAY = {
    "1,463": (1463.0, False, False, False),
    "1463": (1463.0, False, False, False),
    "1,234,567.5": (1234567.5, False, False, False),
    "88.6": (88.6, False, False, False),
    "0": (0.0, False, False, False),
    "-999,999": (None, True, False, False),
    "-999999": (None, True, False, False),
    "-1,234": (None, False, True, True),
    "12,34": (None, False, False, True),
    "1,2,3": (None, False, False, True),
    "1,4630": (None, False, False, True),
    ",463": (None, False, False, True),
}
HHS_MALFORMED = 4
HHS_SELECT = (
    "select {first}, list_contains(suppressed_fields, '{first}'), list_contains(negative_fields, '{first}'), "
    "json_extract_string(nulled_values_published, '$.{first}'), {second}, len(suppressed_fields), len(negative_fields) "
    "from int_hhs_capacity_weeks order by source_row_number::integer"
)


def hhs_row(number: int, value: str, numeric: Sequence[str]) -> tuple[Any, ...]:
    fixed = ("f_hhs", str(number), f"h{number}", "2022/01/07", "GA", f"{110000 + number}", "H", "a", "c", "30000", "S", "13001", "true", "false", "x")
    return (*fixed, value, *("1,000" if number % 2 else "1000" for _ in numeric[1:]))


def onc_tables(connection: Any) -> None:
    """The empty ONC staging tables that the HHS and ONC cast test also reads."""
    chpl = ("meets_criteria_for_promoting_interoperability_of_ehrs", "start_date", "end_date", "year")
    create(connection, "stg_onc_pi_chpl_linkage_csv", chpl, [])
    create(connection, "stg_onc_pi_attestations_csv", ("program_year", "attestation_year", "attestation_month"), [])


def hhs_display_cases(duckdb: Any, compiled: Path, record: Callable[..., bool]) -> None:
    numeric = macro_list("hhs_columns.sql", "hhs_numeric_columns")
    first, texts = numeric[0], list(HHS_DISPLAY)
    connection = built(duckdb, compiled, hhs_rows=[hhs_row(number, text, numeric) for number, text in enumerate(texts, 1)])
    try:
        onc_tables(connection)
        rows = run(connection, HHS_SELECT.format(first=first, second=numeric[1]))
        nulled = run(connection, (compiled / f"tests/{NULLED_TEST}.sql").read_text())
        uncast = [row for row in run(connection, (compiled / f"tests/{HHS_CAST_TEST}.sql").read_text()) if row[0] == "hhs"]
        filled = [row for row in run(connection, (compiled / f"tests/{NEVER_FILL_TEST}.sql").read_text()) if row[0] == "hhs_capacity"]
    finally:
        connection.close()
    for text, row in zip(texts, rows, strict=True):
        typed, suppressed, negative, kept = HHS_DISPLAY[text]
        wanted = (typed, suppressed, negative, text if kept else None, 1000.0, int(suppressed), int(negative))
        record(
            "S4", f"HHS {text!r}: typed {typed}, suppressed {suppressed}, negative {negative}, kept as rejected {kept}", row == wanted, row=row, wanted=wanted
        )
    record("S4", "HHS display-format rows: the kept-value test reports nothing", not nulled, found=nulled[:3])
    record(
        "S4",
        f"HHS display-format rows: the cast test reports only the {HHS_MALFORMED} malformed groups",
        uncast == [("hhs", first, HHS_MALFORMED)],
        found=uncast,
    )
    record("S4", "HHS display-format rows: the never-fill test reports nothing", not filled, found=filled[:3])


# PLACES county rows as the old rows.csv wrote them and as the SODA3 export.csv writes them (data value, low limit, high limit, population).
PLACES_FORMATS = (
    (("10.5", "9", "12", "1000"), ("10.5", "9", "12", "1,000")),
    (("1234.5", "1000.1", "1500.0", "16945"), ("1,234.5", "1,000.1", "1,500.0", "16,945")),
    (("", "", "", "500"), ("", "", "", "500")),
)
# Population texts whose comma is not a thousands separator: replacing every comma would type them as 1234, 123 and 463.
PLACES_MALFORMED_POPULATIONS = ("12,34", "1,2,3", ",463")


def places_display_row(number: int, county: str, value: tuple[str, ...]) -> tuple[Any, ...]:
    footnote = "x" if value[0] == "" else None
    return ("f_places", str(number), county, "GA", f"C{county}", "DIABETES", "AgeAdjPrv", value[0], footnote, "2022", value[1], value[2], value[3])


def places_display_cases(duckdb: Any, compiled: Path, record: Callable[..., bool]) -> None:
    select = "select county_fips, data_value, low_confidence_limit, high_confidence_limit, total_population from int_places_county_values order by county_fips"
    typed, reported = [], []
    for index in (0, 1):
        rows = [places_display_row(number, f"1300{number}", pair[index]) for number, pair in enumerate(PLACES_FORMATS, 1)]
        connection = built(duckdb, compiled, rows)
        try:
            typed.append(run(connection, select))
            reported.append(
                [row for test in (CAST_TEST, NEVER_FILL_TEST) for row in run(connection, (compiled / f"tests/{test}.sql").read_text()) if row[0] == "places"]
            )
        finally:
            connection.close()
    record(
        "S4",
        "PLACES export.csv rows type to the same values as the old rows.csv rows",
        typed[0] == typed[1] and typed[1][1][1] == 1234.5,
        old=typed[0],
        new=typed[1],
    )
    record("S4", "PLACES old and export.csv rows: the cast and never-fill tests report nothing", reported == [[], []], found=reported)
    row = places_display_row(1, "13001", ("12,34", "1,2,3", "1,0000", "1000"))
    connection = built(duckdb, compiled, [row])
    try:
        values = run(connection, select)
        found = [row for row in run(connection, (compiled / f"tests/{CAST_TEST}.sql").read_text()) if row[0] == "places"]
    finally:
        connection.close()
    record(
        "S4",
        "PLACES malformed groups stay untyped and the cast test reports the row",
        values == [("13001", None, None, None, 1000.0)] and {item[1] for item in found} == {"f_places:1"},
        values=values,
        found=found,
    )
    populations = [*PLACES_MALFORMED_POPULATIONS, "1,463"]
    connection = built(duckdb, compiled, [places_display_row(number, f"1300{number}", ("10.5", "9", "12", text)) for number, text in enumerate(populations, 1)])
    try:
        typed_populations = [row[-1] for row in run(connection, select)]
    finally:
        connection.close()
    record(
        "S4",
        f"PLACES malformed population groups {PLACES_MALFORMED_POPULATIONS} stay untyped and a well-formed '1,463' types",
        typed_populations == [None] * len(PLACES_MALFORMED_POPULATIONS) + [1463.0],
        populations=populations,
        typed=typed_populations,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    duckdb = importlib.import_module("duckdb")
    steps: list[dict[str, Any]] = []

    def record(case: str, name: str, ok: bool, **evidence: Any) -> bool:
        steps.append({"case": case, "name": name, "verdict": "pass" if ok else "fail", **evidence})
        return ok

    with tempfile.TemporaryDirectory(prefix="silver_cleaning_compile_") as folder:
        compiled = compile_real(Path(folder))
        for group in (places_cases, cast_cases, never_fill_cases, hhs_display_cases, places_display_cases):
            try:
                group(duckdb, compiled, record)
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
