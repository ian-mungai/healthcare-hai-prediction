"""Cases for the silver cleaning rules, run on the real text of the dbt tests and the features build code in small DuckDB databases (no Docker).

    .venv/bin/python -m scripts.lakehouse.silver_cleaning_cases [--output <report.json>]

Cases (Phase 6, silver slice 3; owner decision "PLACES same-edition disagreements", Nov 9 2026):

* ``assert_county_health_grain``: two PLACES rows of one release, county, measure, value type and data year that give different values are allowed (the
  spine holds them as ``held_in_staging``); two that give the same published value still fail the test.
* ``assert_suppressed_values_stay_missing``: a value a publisher suppressed or withheld is never filled. The real silver models (compiled with the offline
  ``lint`` target) are built from staged rows that carry each publisher's suppression: PLACES footnoted blanks, WONDER tokens, Medicare inpatient provider
  blanks, HSA ``*`` cells and whole rows, Geographic Variation ``*`` and ``NA`` and HHS ``-999999``. The test passes on them and reports each regression
  (a fill with its marker cleared, a null suppression list, a missing silver row).
* ``features_build.held_in_staging_counts``: the build receipt counts the rows of each ``int_spine_*`` table that end ``held_in_staging``, per source.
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
TESTS = ROOT / "dbt/tests"
REF = re.compile(r"\{\{\s*ref\('([a-z0-9_]+)'\)\s*\}\}")


def render(name: str) -> str:
    """The text of a dbt test with each ``ref`` replaced by the relation name."""
    jinja2: Any = importlib.import_module("jinja2")
    text = REF.sub(lambda match: match.group(1), (TESTS / name).read_text())
    return str(jinja2.Template(text).render())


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
    environment = {**feature_columns.tool_environment(ROOT), "JOB_THREADS": "1", "DUCKDB_MEMORY_LIMIT": "1GB"}
    arguments = ["-c", DBT_CODE, "compile", "--project-dir", "dbt", "--profiles-dir", "dbt", "--target", "lint", "--target-path", str(folder / "target")]
    done = run_command(str(TOOL_PYTHON), [*arguments, "--select", *SILVER_MODELS, NEVER_FILL_TEST], cwd=ROOT, env=environment, timeout=600)
    if done.returncode != 0:
        raise RuntimeError(f"dbt compile exited {done.returncode}: {(done.stdout + done.stderr)[-400:]}")
    return folder / "target/compiled/hai"


def create(connection: Any, table: str, columns: Sequence[str], rows: list[tuple[Any, ...]]) -> None:
    connection.execute(CREATE_SQL.format(table=table, columns=", ".join(f"{column} varchar" for column in columns)))
    if rows:
        connection.executemany(INSERT_SQL.format(table=table, marks=", ".join("?" for _ in columns)), rows)


def staged_tables(connection: Any) -> None:
    """The staged publisher rows, each source with the suppression state its publisher uses (blank with a footnote, a token, a mark, -999999)."""
    connection.execute("create table geography_file_periods (member_sha256 varchar, bronze_table varchar, vintage varchar, period_start date, period_end date)")
    connection.executemany(
        "insert into geography_file_periods values (?, ?, ?, ?, ?)",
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
        [
            ("f_places", "1", "13001", "GA", "Baker", "DIABETES", "AgeAdjPrv", "10.5", None, "2022", "9", "12", "1000"),
            ("f_places", "2", "13003", "GA", "Atkinson", "DIABETES", "AgeAdjPrv", "", "x", "2022", "", "", "500"),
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
        [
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
    "hhs_suppression_list_null": ("hhs_capacity", "update int_hhs_capacity_weeks set suppressed_fields = null where hospital_pk = 'h2'"),
    "hhs_silver_row_missing": ("hhs_capacity", "delete from int_hhs_capacity_weeks where hospital_pk = 'h2'"),
    "hhs_value_filled": (
        "hhs_capacity",
        "update int_hhs_capacity_weeks set total_beds_7_day_avg = 2, suppressed_fields = [] where hospital_pk = 'h2'",
    ),
    "places_footnoted_blank_filled": ("places", "update int_places_county_values set data_value = 0 where county_fips = '13003'"),
    "places_silver_row_missing": ("places", "delete from int_places_county_values where county_fips = '13003'"),
    "wonder_suppressed_filled": ("wonder", "update int_wonder_county_deaths set deaths = 10, deaths_token = null where county_fips = '13003'"),
    "mup_blank_filled": ("medicare_inpatient_provider", "update int_mup_providers set tot_benes = 7 where ccn = '010002'"),
}


def built(duckdb: Any, compiled: Path) -> Any:
    """A database with the staged rows and the real silver models built from them."""
    connection = duckdb.connect()
    staged_tables(connection)
    for model in SILVER_MODELS:
        sql = (compiled / f"models/silver/intermediate/{model}.sql").read_text()
        connection.execute(f"create table {model} as {sql}")
    return connection


def never_fill_cases(duckdb: Any, record: Callable[..., bool]) -> None:
    with tempfile.TemporaryDirectory(prefix="silver_cleaning_compile_") as folder:
        compiled = compile_real(Path(folder))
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
                "S2",
                f"{name}: the test reports a {source} row",
                any(row[0] == source for row in found),
                rows=len(found),
                sources=sorted({row[0] for row in found}),
            )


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
