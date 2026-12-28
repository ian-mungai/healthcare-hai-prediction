"""Checks of the county a hospital window carries when the county code ended, on a real features build of the synthetic fixture.

    .venv/bin/python -m scripts.features.county_successor_cases <run folder> [--output <report.json>]

The run folder is one that ``features_build`` filled from the fixture rows of ``feature_fixture`` (hospitals 990030 to 990037 and ``ENDED_COUNTIES``). The
county of each window is worked out below from the rule. A code that ended before the window start and has exactly one successor gives the successor, and the
source then ends in ``_successor``. Every other code stays. The build itself runs the dbt tests ``assert_spine_county_as_of_start`` and
``assert_spine_county_not_ended`` on the good rows. The last cases run the SQL of both tests again on damaged rows, and each damage must be found by the test
that is there for it.
"""

from __future__ import annotations

import argparse
import importlib
import json
import re
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from scripts.features import feature_fixture

ROOT = Path(__file__).resolve().parents[2]
AS_OF, NOT_ENDED = "assert_spine_county_as_of_start", "assert_spine_county_not_ended"
REF = re.compile(r"\{\{\s*ref\('([a-z][a-z0-9_]*)'\)\s*\}\}")
GOLD = ("fct_pos_snapshot", "bridge_zip_county", "dim_county")
OWN, OWN_NEXT = "pos_own", "pos_own_successor"
OLD, NEW = feature_fixture.ENDED_PLACES_VALUE, feature_fixture.SUCCESSOR_PLACES_VALUE
# Spine key: county, source, end of the source period, whether the wide tables keep the county, and the PLACES value of the wide county table.
WINDOWS: dict[str, tuple[str, str, str, bool, float | None]] = {
    "990030:2022": ("51902", OWN_NEXT, "2021-12-31", True, NEW),
    "990030:2023": ("51902", OWN_NEXT, "2022-12-31", True, NEW),
    # The code ended on the first day of the window 2022, which is not before it.
    "990031:2022": ("51903", OWN, "2021-12-31", True, OLD),
    "990031:2023": ("51904", OWN_NEXT, "2022-12-31", True, NEW),
    # The code ended inside the window 2022, so a value of its successor would come from after the start.
    "990032:2022": ("51905", OWN, "2021-12-31", True, OLD),
    "990032:2023": ("51906", OWN_NEXT, "2022-12-31", True, NEW),
    "990033:2022": ("51907", OWN, "2021-12-31", True, OLD),
    "990034:2022": ("51910", OWN, "2021-12-31", True, OLD),
    "990035:2022": ("51912", OWN, "2021-12-31", True, OLD),
    "990036:2022": ("51902", "pos_earlier_successor", "2020-12-31", False, None),
    "990037:2022": ("51902", "hud_quarter_successor", "2021-03-31", False, None),
    # Counties that never ended, one of them in Connecticut (its wide county values stay masked by the planning region).
    "990001:2022": ("01001", OWN, "2021-12-31", True, 9.5),
    "990004:2022": ("09001", OWN, "2021-12-31", True, None),
}
SPINE_SQL = "select spine_key, county_fips, county_source, county_source_period_end::varchar from int_hospital_spine"
WIDE_SQL = "select spine_key, county_fips from feature_matrix_hospital_window"
PLACES_SQL = "select spine_key, c203__diabetes_ageadjprv__number from feature_matrix_county_measures"
OWN_SQL = "select spine_key, county_fips from validation_own_snapshot"
ATTACH = "attach '{path}' as built (read_only)"
COPY_BUILT = "create table {table} as select * from built.main.{table}"
COPY_GOLD = "create table {table} as select * from read_parquet('{path}')"
BUILT = ("int_hospital_spine", "feature_matrix_hospital_window", "feature_matrix_county_measures", "validation_own_snapshot")
SPINE_UPDATE = "update int_hospital_spine set county_fips = '{county}', county_source = '{source}' where spine_key = '{key}'"
# Damage: the changed rows, and the tests that must find them. A test that is not named must stay silent on the damage.
DAMAGE: dict[str, tuple[str, set[str]]] = {
    "an ended code kept under its own label": (SPINE_UPDATE.format(county="51901", source=OWN, key="990030:2022"), {AS_OF, NOT_ENDED}),
    "an ended code kept under the successor label": (SPINE_UPDATE.format(county="51901", source=OWN_NEXT, key="990030:2022"), {AS_OF, NOT_ENDED}),
    "a successor under the label of a plain snapshot county": (SPINE_UPDATE.format(county="51902", source=OWN, key="990030:2022"), {AS_OF}),
    "a county that is not the successor": (SPINE_UPDATE.format(county="51904", source=OWN_NEXT, key="990030:2022"), {AS_OF}),
    "a code that ended on the start replaced": (SPINE_UPDATE.format(county="51904", source=OWN_NEXT, key="990031:2022"), {AS_OF}),
    "a code that ended after the start replaced": (SPINE_UPDATE.format(county="51906", source=OWN_NEXT, key="990032:2022"), {AS_OF}),
    "one of several successors chosen": (SPINE_UPDATE.format(county="51908", source=OWN_NEXT, key="990033:2022"), {AS_OF}),
    "a code without an end date replaced": (SPINE_UPDATE.format(county="51911", source=OWN_NEXT, key="990034:2022"), {AS_OF}),
    "an ended code of an earlier snapshot kept": (SPINE_UPDATE.format(county="51901", source="pos_earlier", key="990036:2022"), {AS_OF, NOT_ENDED}),
    "an ended code of a HUD quarter kept": (SPINE_UPDATE.format(county="51901", source="hud_quarter", key="990037:2022"), {AS_OF, NOT_ENDED}),
    "an unknown source with the successor suffix": (SPINE_UPDATE.format(county="51902", source="pos_successor", key="990030:2022"), {AS_OF}),
    "a successor label on a county that never ended": (SPINE_UPDATE.format(county="01001", source=OWN_NEXT, key="990001:2022"), {AS_OF}),
    "a successor code that ended before the start itself": (
        "update dim_county set is_retired = true, retired_effective_date = '2021-07-01', successor_county_fips = '51904' where county_fips = '51902'",
        {NOT_ENDED},
    ),
}


def open_rows(folder: Path) -> Any:
    """Return a database in memory with the tables of the build and the gold rows that the two tests read."""
    connection = importlib.import_module("duckdb").connect()
    connection.execute(ATTACH.format(path=folder / "staging.duckdb"))
    for table in BUILT:
        connection.execute(COPY_BUILT.format(table=table))
    for table in GOLD:
        connection.execute(COPY_GOLD.format(table=table, path=folder / "gold_input" / table / "*.parquet"))
    return connection


def found_by(connection: Any) -> set[str]:
    """Return the names of the dbt tests that give a row on the tables as they are."""
    found = set()
    for name in (AS_OF, NOT_ENDED):
        path = ROOT / f"dbt/tests/features/{name}.sql"
        if not path.is_file() or connection.execute(REF.sub(r"\1", path.read_text())).fetchall():
            found.add(name)
    return found


def built_successors(report: Any, folder: Path) -> None:
    """Check every window of the ended-county hospitals and the two tests on damaged rows."""
    connection = open_rows(folder)
    try:
        spine = {row[0]: tuple(row[1:]) for row in connection.execute(SPINE_SQL).fetchall()}
        wide, places, own = (dict(connection.execute(sql).fetchall()) for sql in (WIDE_SQL, PLACES_SQL, OWN_SQL))
        for key, (county, source, period_end, kept, value) in WINDOWS.items():
            wanted = ((county, source, period_end), county if kept else None, value, county if kept else None)
            actual = (spine.get(key), wide.get(key), places.get(key), own.get(key))
            report.case("E14", "CS1", f"{key} carries county {county} from {source}", actual == wanted, wanted=wanted, actual=actual)
        report.case("E14", "CS2", "the two county tests accept the build", not found_by(connection))
        for label, (sql, wanted_tests) in DAMAGE.items():
            connection.execute("begin")
            connection.execute(sql)
            found = found_by(connection)
            connection.execute("rollback")
            report.case("E14", "CS3", f"planted: {label}", found == wanted_tests, wanted=sorted(wanted_tests), found=sorted(found))
    finally:
        connection.close()


class Printed:
    """Collects the cases for the command line."""

    def __init__(self) -> None:
        self.cases: list[dict[str, Any]] = []

    def case(self, item: str, modes: str, name: str, passed: bool, **observed: Any) -> None:
        self.cases.append({"id": item, "modes": modes, "name": name, "passed": passed, "observed": observed})


def main(argv: Sequence[str] | None = None) -> int:
    """Run the cases on a built run folder and return 1 when one fails."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("folder", type=Path, help="A run folder of the features build with staging.duckdb and gold_input.")
    parser.add_argument("--output", type=Path, help="Write the cases to this JSON file.")
    args = parser.parse_args(argv)
    report = Printed()
    built_successors(report, args.folder)
    failed = [case for case in report.cases if not case["passed"]]
    if args.output:
        args.output.write_text(json.dumps(report.cases, indent=2, default=str) + "\n")
    for case in failed:
        sys.stdout.write(f"FAILED {case['name']}: {json.dumps(case['observed'], default=str)}\n")
    sys.stdout.write(f"{len(report.cases) - len(failed)} of {len(report.cases)} cases passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
