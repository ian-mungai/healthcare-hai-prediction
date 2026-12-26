"""Cost-report domain checks on a real features build of the synthetic fixture, called by the feature store build runner.

    .venv/bin/python -m scripts.features.cost_report_domain_cases <run folder> [--output <report.json>]

The run folder is one that ``features_build`` filled from the fixture rows of ``feature_fixture.DOMAIN_CASES`` and ``feature_fixture.BOUND_CASES``. The
expected status and value of every control in every case come from the arithmetic, the literal firm domains of design 3.1 and the literal plausibility bounds of
the owner decision of Nov 9 2026 below, not from the recipe and not from the model. A recipe that widens or drops a bound, a model that lets a value through
and a count model that disagrees with the nulls each fail here. The build itself runs the two dbt tests
``assert_cost_report_in_domain`` and ``assert_cost_report_domain_counts``; these cases add the exact status and value of each fixture row.

``rate_sweep`` runs the compiled measure model, count model and singular test of the build on the literal ``EDGE_CASES`` and on generated reports: random
amounts, lengths and bounds, amounts whose value is exactly a bound or one cent beside it, also near the largest usable amount, and pairs of reports with equal
rates and different lengths. The expected values are exact fractions, and no difference is too small to count: a number is right only when it is the double that
the exact fraction gives.

The expected counts cover every fixture cost report that holds the domain amounts (the domain cases and the package 3 reports), because the count model
reads them all.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import itertools
import json
import math
import sys
from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

from scripts.features import feature_fixture, rank_tie_cases

# The rule of every numeric control, worked out from the cost-report amounts and the literal bounds below, not from the recipe: (numerator amount, denominator
# amount, divisor) where the divisor is the denominator amount per reporting day for the three per-day controls; the floor is above 0 where one is listed.
RULES: dict[str, tuple[str, str | None, bool]] = {
    "C001": ("number_of_beds", None, False),
    "C023": ("total_days_title_xviii", "total_days_v_xviii_xix_unknown", False),
    "C024": ("total_days_title_xix", "total_days_v_xviii_xix_unknown", False),
    "C027": ("fte_employees_on_payroll", None, False),
    "C028": ("fte_employees_on_payroll", "total_bed_days_available", True),
    "C029": ("number_of_interns_and_residents_fte", None, False),
    "C035": ("contract_labor_direct_patient_care", None, False),
    "C036": ("total_salaries_adjusted", "fte_employees_on_payroll", False),
    "C037": ("total_days_v_xviii_xix_unknown", None, False),
    "C038": ("total_discharges_v_xviii_xix_unknown", None, False),
    "C039": ("total_days_v_xviii_xix_unknown", None, False),
    "C040": ("total_days_v_xviii_xix_unknown", "total_bed_days_available", False),
    "C041": ("total_discharges_v_xviii_xix_unknown", "total_bed_days_available", True),
    "C042": ("total_days_v_xviii_xix_unknown", "total_discharges_v_xviii_xix_unknown", False),
    "C045": ("net_income_from_service_to_patients", "net_patient_revenue", False),
    "C046": ("total_current_assets", "total_current_liabilities", False),
    "C047": ("total_liabilities", "total_assets", False),
    "C048": ("cash_on_hand_and_in_banks", "less_total_operating_expense", True),
    "C049": ("cost_of_charity_care", "total_costs", False),
    "C050": ("cost_of_uncompensated_care", "total_costs", False),
    "C051": ("total_bad_debt_expense", None, False),
    "C052": ("net_revenue_from_medicaid", "net_patient_revenue", False),
    "C053": ("total_salaries_from_worksheet_a", "less_total_operating_expense", False),
    "C054": ("contract_labor_direct_patient_care", "less_total_operating_expense", False),
    "C055": ("cost_to_charge_ratio", None, False),
    "C056": ("health_information_technology_designated_assets", None, False),
    "C057": ("less_total_operating_expense", "total_discharges_v_xviii_xix_unknown", False),
    "C058": ("depreciation_cost", None, False),
}
# The controls whose numerator is scaled to 365 days with the days of the report before any division.
PER_YEAR = ("C035", "C036", "C037", "C038", "C041", "C051", "C058")
# The controls whose value needs the number of days of the report: for a year, for a day or by day of a denominator.
BY_DAYS = (*PER_YEAR, "C028", "C039", "C048")
FLOORED = ("C028", "C040", "C041", "C042", "C045", "C046", "C048", "C049", "C050", "C052", "C053", "C054", "C057")
SHARES = ("C023", "C024", "C049", "C050", "C052", "C053", "C054")
# The literal bounds: the firm domains of design 3.1 and the owner's plausibility bounds of Nov 9 2026 (unit in brackets). The margin stays at most 1; the
# balance-sheet ratios C046 and C047 and the days of cash C048 may be negative.
BOUNDS = {
    **dict.fromkeys(SHARES, (0.0, 1.0)),
    "C036": (10000.0, 1000000.0),  # dollars per FTE
    "C040": (0.0, 1.2),  # fraction of bed days
    "C042": (1.0, 60.0),  # days per discharge
    "C045": (-2.0, 1.0),  # fraction of net patient revenue
    "C046": (-50.0, 50.0),  # ratio
    "C047": (-5.0, 5.0),  # ratio
    "C048": (-1000.0, 1000.0),  # days of operating expense
}
CHECKED = tuple(sorted(RULES))
# The largest usable amount (owner decision of Dec 25 2026) and the digits and decimals that an amount may have. Any other amount is impossible.
LARGEST = 10**12
MOST_DIGITS, MOST_DECIMALS = 15, 8
# The largest number of days between two dates with a year of four digits, 0000 included, both days counted.
MOST_DAYS = 3652425
# Every whole number up to this one is a double, so the quotient of two of them is the double nearest to the exact value.
WHOLE_DOUBLES = 2**53
# One report each with the status, value and fraction worked out by hand: (control, amounts, days, status, value, fraction).
EDGE_CASES: tuple[tuple[str, dict[str, float], int | None, str, float | None, str | None], ...] = (
    ("C049", {"cost_of_charity_care": 100000000000000.02, "total_costs": 100000000000000.01}, 365, "out_of_domain", None, None),
    ("C051", {"total_bad_debt_expense": 100000000000000.01}, 365, "out_of_domain", None, None),
    ("C051", {"total_bad_debt_expense": 100000000000000.02}, 365, "out_of_domain", None, None),
    ("C051", {"total_bad_debt_expense": 1000000000000000001.0}, 365, "out_of_domain", None, None),
    ("C041", {"total_discharges_v_xviii_xix_unknown": 3.0, "total_bed_days_available": 100.0}, 0, "no_reporting_days", None, None),
    ("C041", {"total_discharges_v_xviii_xix_unknown": 3.0, "total_bed_days_available": 100.0}, None, "no_reporting_days", None, None),
    ("C041", {"total_discharges_v_xviii_xix_unknown": 3.0, "total_bed_days_available": 100.0}, -5, "no_reporting_days", None, None),
    ("C041", {"total_discharges_v_xviii_xix_unknown": 3.0, "total_bed_days_available": 100.0}, 73, "in_domain", 10.95, "219/20"),
    ("C036", {"total_salaries_adjusted": 50000.0, "fte_employees_on_payroll": 1e18}, 17015, "out_of_domain", None, None),
    ("C036", {"total_salaries_adjusted": 1e12, "fte_employees_on_payroll": 1e12}, MOST_DAYS, "out_of_domain", None, "73/730485"),
    ("C051", {"total_bad_debt_expense": 1e12}, 365, "in_domain", 1e12, "1000000000000/1"),
    ("C051", {"total_bad_debt_expense": -1e12}, 365, "in_domain", -1e12, "-1000000000000/1"),
    ("C051", {"total_bad_debt_expense": 999999999999.99}, 365, "in_domain", 999999999999.99, "99999999999999/100"),
    ("C051", {"total_bad_debt_expense": 1000000000000.01}, 365, "out_of_domain", None, None),
    ("C051", {"total_bad_debt_expense": -1000000000000.01}, 365, "out_of_domain", None, None),
    ("C049", {"cost_of_charity_care": 1e12, "total_costs": 1e12}, 365, "in_domain", 1.0, "1/1"),
    ("C049", {"cost_of_charity_care": 1e12, "total_costs": 999999999999.99}, 365, "out_of_domain", None, "100000000000000/99999999999999"),
    ("C049", {"cost_of_charity_care": -2e12, "total_costs": 0.0}, 365, "out_of_domain", None, None),
    ("C041", {"total_discharges_v_xviii_xix_unknown": 2e12, "total_bed_days_available": 100.0}, 0, "out_of_domain", None, None),
    (
        "C048",
        {"cash_on_hand_and_in_banks": 9287408.35407463, "less_total_operating_expense": 2888383.99811721},
        311,
        "in_domain",
        1000.0,
        "288838399811720993/288838399811721",
    ),
    ("C055", {"cost_to_charge_ratio": 0.204391}, None, "in_domain", 0.204391, "204391/1000000"),
    ("C055", {"cost_to_charge_ratio": 0.00000001}, None, "in_domain", 1e-8, "1/100000000"),
    ("C055", {"cost_to_charge_ratio": 0.123456789}, None, "out_of_domain", None, None),
    ("C056", {"health_information_technology_designated_assets": 1234567.12345678}, None, "in_domain", 1234567.12345678, "61728356172839/50000000"),
    ("C056", {"health_information_technology_designated_assets": 12345678.12345678}, None, "out_of_domain", None, None),
    # A blank numerator beside a good denominator, an impossible, a zero and a missing one, beside no days, and beside all of them.
    ("C049", {"total_costs": 100.0}, 365, "not_published", None, None),
    ("C049", {"total_costs": 2e12}, 365, "not_published", None, None),
    ("C049", {"total_costs": 0.0}, 365, "not_published", None, None),
    ("C049", {}, 365, "not_published", None, None),
    ("C051", {}, 0, "not_published", None, None),
    ("C051", {}, None, "not_published", None, None),
    ("C036", {"fte_employees_on_payroll": 300.0}, None, "not_published", None, None),
    ("C041", {"total_bed_days_available": 2e12}, 0, "not_published", None, None),
    ("C055", {}, 365, "not_published", None, None),
)
# Numbers written over the number of a yearly amount of 365 days, beside its right status and fraction: (amount, number). The first one is the control.
CHANGED_NUMBERS: tuple[tuple[float, float | None], ...] = (
    (999999999999.99, 999999999999.99),
    (999999999999.99, 1000000000000.0),
    (999999999999.99, math.nextafter(999999999999.99, math.inf)),
    (460.0, math.nextafter(460.0, 0.0)),
    (460.0, None),
)
# The generated reports: the reports of each bound, those of each bound near the largest amount, the reports with random amounts, the amounts that add up over
# time and the levels of a hospital.
SWEEP_SAMPLES = 60
NEAR_SAMPLES = 12
RANDOM_REPORTS = 800
DAILY_AMOUNTS = (
    "total_discharges_v_xviii_xix_unknown",
    "total_bed_days_available",
    "total_days_v_xviii_xix_unknown",
    "total_days_title_xviii",
    "contract_labor_direct_patient_care",
    "total_salaries_from_worksheet_a",
    "total_bad_debt_expense",
    "depreciation_cost",
    "less_total_operating_expense",
    "total_costs",
    "cost_of_charity_care",
)
LEVELS = ("fte_employees_on_payroll", "cash_on_hand_and_in_banks", "total_liabilities", "total_assets")
STATUSES = ("in_domain", "not_published", "out_of_domain", "denominator_not_positive", "no_reporting_days")
MEASURES_SQL = (
    "select rpt_rec_num, measure_control, domain_status, value_number, value_fraction from int_cost_report_measures "
    "where ccn = ? and list_contains(?, measure_control)"
)
SWEEP_SQL = "select rpt_rec_num, measure_control, domain_status, value_number, value_fraction from int_cost_report_measures where rule <> 'code'"
CHANGE_SQL = "update int_cost_report_measures set value_number = ? where rpt_rec_num = ? and measure_control = 'C051'"
SPINE_SQL = (
    "select spine_key, ccn, measure_control, period_end, value_number from int_spine_hospital_measures "
    "where measure_source = 'cost_report' and field = 'value' and list_contains(?, measure_control)"
)
WIDE_SQL = "select spine_key, {columns} from feature_matrix_hospital"
BOUNDS_SQL = "update cost_report_measures_recipe set domain_min = ?, domain_max = ? where measure_control = ? and role in ('value', 'numerator')"
CHECKS_SQL = (
    "select measure_control, fiscal_year, rows_evaluated, rows_out_of_domain, rows_bad_denominator from int_cost_report_domain_checks "
    "order by measure_control, fiscal_year"
)
COPY_SQL = "create table {table} as select * from built.main.{table}"
LOAD_SQL = "insert into fct_cost_report by name select {columns}"
CONFLICTS_SQL = "\nselect ccn, measure_control, is_conflict, value_number from cost where ccn <> 'BOUND'"
Bounds = Mapping[str, tuple[float, float]]
Row = tuple[str, float | None, str | None]


def exact(value: float | None) -> Fraction | None:
    """The decimal number that an amount or a bound shows, without the rounding of its binary form."""
    return None if value is None else Fraction(str(value))


def is_impossible(value: float | None) -> bool:
    """Whether an amount is reported and is above the largest one, or has more digits or decimals than an amount may have."""
    if value is None:
        return False
    digits = Decimal(str(value)).normalize().as_tuple()
    return abs(Decimal(str(value))) > LARGEST or len(digits.digits) > MOST_DIGITS or int(digits.exponent) < -MOST_DECIMALS


def raw_value(control: str, row: dict[str, Any]) -> Fraction | None:
    """The exact value of one control for one report by its rule before any bound; an impossible amount, a missing or zero denominator or an unusable number
    of days gives None."""
    numerator_name, denominator_name, per_day = RULES[control]
    reported = row.get(numerator_name), row.get(denominator_name) if denominator_name else 1
    numerator, denominator = exact(reported[0]), exact(reported[1])
    days = row["reporting_days"]
    if numerator is None or not denominator or any(is_impossible(amount) for amount in reported) or (control in BY_DAYS and (days or 0) <= 0):
        return None
    if control in PER_YEAR:
        numerator = numerator * 365 / days
    if control == "C039":
        numerator = numerator / days
    return numerator / (denominator / days if per_day else denominator)


def expected_number(value: Fraction, low: Fraction | None, high: Fraction | None) -> float:
    """The double nearest to an exact value. When a part of the fraction is above 2^53, it is the quotient of the two parts, each rounded to a double, which is
    less than 3 units in the last place from the value; a quotient outside the bounds is the bound."""
    if max(abs(value.numerator), value.denominator) <= WHOLE_DOUBLES:
        return float(value)
    number = float(value.numerator) / float(value.denominator)
    number = number if low is None else max(number, float(low))
    return number if high is None else min(number, float(high))


def expected_row(control: str, row: dict[str, Any], bounds: Bounds = BOUNDS) -> Row:
    """The status, the published value and the fraction that a blank, the largest amount, the floor, the days and the bounds give for one control and one
    report."""
    if not has_amount(control, row):
        return "not_published", None, None
    numerator_name, denominator_name, _ = RULES[control]
    denominator = row.get(denominator_name) if denominator_name else None
    raw = raw_value(control, row)
    fraction = None if raw is None else f"{raw.numerator}/{raw.denominator}"
    if is_impossible(row[numerator_name]) or is_impossible(denominator):
        return "out_of_domain", None, None
    if control in FLOORED and (denominator is None or denominator <= 0):
        return "denominator_not_positive", None, fraction
    if control in BY_DAYS and (row["reporting_days"] or 0) <= 0:
        return "no_reporting_days", None, None
    if raw is None:
        return "in_domain", None, None
    low, high = (exact(bound) for bound in bounds.get(control, (None, None)))
    if (low is not None and raw < low) or (high is not None and raw > high):
        return "out_of_domain", None, fraction
    return "in_domain", expected_number(raw, low, high), fraction


def domain_reports() -> list[dict[str, Any]]:
    """The cost reports of the domain hospital: the domain cases and the bound cases."""
    return [row for row in feature_fixture.gold_rows()["fct_cost_report"] if row["ccn"] == feature_fixture.DOMAIN_CCN]


def has_amount(control: str, row: dict[str, Any]) -> bool:
    """Whether the report holds the numerator amount of the control; its row has no value otherwise and the counts leave it out."""
    return row.get(RULES[control][0]) is not None


def expected_rows() -> dict[tuple[str, str], Row]:
    """The expected status, value and fraction by report and control, over the domain hospital's reports."""
    return {(row["rpt_rec_num"], control): expected_row(control, row) for row in domain_reports() for control in CHECKED}


def expected_counts() -> dict[tuple[str, int], tuple[int, int, int]]:
    """The expected rows evaluated, out of domain and with a bad denominator by control and fiscal year, over every fixture cost report. A control without a
    bound and a floor counts only in a year with an impossible amount."""
    counts: dict[tuple[str, int], list[int]] = {}
    for row in feature_fixture.gold_rows()["fct_cost_report"]:
        for control in CHECKED:
            if not has_amount(control, row):
                continue
            status = expected_row(control, row)[0]
            entry = counts.setdefault((control, row["fiscal_year"]), [0, 0, 0])
            entry[0] += 1
            entry[1] += status == "out_of_domain"
            entry[2] += status == "denominator_not_positive"
    return {key: (value[0], value[1], value[2]) for key, value in counts.items() if key[0] in (*BOUNDS, *FLOORED) or value[1]}


def count_differences(found: Mapping[tuple[str, int], tuple[int, ...]], wanted: Mapping[tuple[str, int], tuple[int, ...]], limit: int = 12) -> list[str]:
    """The control and fiscal year keys where the count model and the expected counts differ, each with both count triples; at most ``limit`` keys."""
    return [
        f"{key[0]} {key[1]}: found {found.get(key)} wanted {wanted.get(key)}" for key in sorted(set(found) | set(wanted)) if found.get(key) != wanted.get(key)
    ][:limit]


def built_domains(report: Any, run_folder: Path) -> None:
    """Check every fixture row's status and value, the count model and the build receipt against the expected domain results."""
    duckdb = importlib.import_module("duckdb")
    database = run_folder / "features_work/features.duckdb"
    connection = duckdb.connect(str(database), read_only=True)
    try:
        measures = connection.execute(MEASURES_SQL, [feature_fixture.DOMAIN_CCN, list(CHECKED)]).fetchall()
        checks = connection.execute(CHECKS_SQL).fetchall()
        every_status = {row[0] for row in connection.execute("select distinct domain_status from int_cost_report_measures").fetchall()}
        spine = connection.execute(SPINE_SQL, [list(CHECKED)]).fetchall()
        wide = connection.execute(WIDE_SQL.format(columns=", ".join(f"{control.lower()}__value__number" for control in CHECKED))).fetchall()
    finally:
        connection.close()
    wanted = expected_rows()
    found = {(row[0], row[1]): tuple(row[2:]) for row in measures}
    report.case("E01", "CR1", "every fixture report gives a row for every checked control", set(found) == set(wanted), rows=len(found), wanted=len(wanted))
    wrong_status = sorted(f"{key[0]} {key[1]}" for key in wanted if key in found and found[key][0] != wanted[key][0])
    report.case(
        "E01", "CR2", "each row has the status the firm domains give (negative, zero, tiny, past and on each bound)", not wrong_status, wrong=wrong_status[:5]
    )
    wrong_value = sorted(f"{key[0]} {key[1]}" for key in wanted if key in found and found[key][1:] != wanted[key][1:])
    report.case(
        "E01",
        "CR3",
        "each row publishes the expected value and fraction, no value outside the domain, below the floor and for a blank",
        not wrong_value,
        wrong=wrong_value[:5],
    )
    report.case("E01", "CR4", "the status column holds only the five statuses", every_status <= set(STATUSES), found=sorted(every_status))
    seen = {(row[0], row[1]): tuple(row[2:]) for row in checks}
    differing = count_differences(seen, expected_counts())
    report.case(
        "E01", "CR5", "the count model equals the expected counts for every control and fiscal year", not differing, rows=len(checks), differing=differing
    )
    receipt = json.loads((run_folder / "build_receipt.json").read_text())
    published = {
        (row["measure_control"], row["fiscal_year"]): (row["rows_evaluated"], row["rows_out_of_domain"], row["rows_bad_denominator"])
        for row in receipt.get("cost_report_domain_counts", [])
    }
    report.case("E01", "CR6", "the build receipt carries the count model rows", published == seen, rows=len(published))
    handed_on(report, spine, wide)
    rate_sweep(report, run_folder)


def handed_on(report: Any, spine: Sequence[Sequence[Any]], wide: Sequence[Sequence[Any]]) -> None:
    """Check that the alignment model and the wide table hold the same double as the exact fraction of the report they read, for every fixture hospital; the
    reports of one period give no number when their fractions differ."""
    kept: dict[tuple[str, str, date], dict[str | None, float]] = {}
    for row in feature_fixture.gold_rows()["fct_cost_report"]:
        for control in (name for name in CHECKED if has_amount(name, row)):
            _, value, fraction = expected_row(control, row)
            if value is not None:
                kept.setdefault((row["ccn"], control, row["period_end"]), {})[fraction] = value
    wanted = {}
    for key, ccn, control, period_end, _ in spine:
        numbers = kept.get((ccn, control, period_end), {})
        wanted[key, control] = next(iter(numbers.values())) if len(numbers) == 1 else None
    aligned = {(key, control): value for key, _, control, _, value in spine}
    table = {(row[0], control): value for row in wide for control, value in zip(CHECKED, row[1:], strict=True)}
    wrong = sorted(f"{key[0]} {key[1]}" for key, value in wanted.items() if aligned[key] != value or (key in table and table[key] != value))
    given = sum(value is not None and key in table for key, value in wanted.items())
    report.case(
        "E01",
        "CR13",
        "the alignment model and the wide table hand on the double of the exact fraction, without a difference in its last place",
        not wrong and given > 100,
        numbers=given,
        wrong=wrong[:8],
    )


def drawn(name: str, low: int, high: int) -> int:
    """A whole number from low to high that depends on the name only, so every run draws the same numbers."""
    return low + int(hashlib.sha256(name.encode()).hexdigest(), 16) % (high - low + 1)


def edge_reports() -> list[dict[str, Any]]:
    """One report for each literal case."""
    return [
        {RULES[control][0]: None, **amounts, "reporting_days": days, "rpt_rec_num": f"EDGE{number}", "ccn": "BOUND"}
        for number, (control, amounts, days, *_) in enumerate(EDGE_CASES)
    ]


def bound_reports(bounds: Bounds, kind: str, samples: int) -> list[dict[str, Any]]:
    """Generated reports for one control each: the numerator is the cent nearest to a bound times the denominator, or one cent beside it. Two of three
    denominators have a number of cents or of thousandths that 365 and the days divide, so the value is exactly the bound for any length of the report. The
    last denominators make the larger one of the two amounts almost the largest usable one."""
    made: list[dict[str, Any]] = []
    for control, pair in sorted(bounds.items()):
        numerator, denominator, _ = RULES[control]
        for bound, sample in itertools.product(pair, range(samples + NEAR_SAMPLES)):
            name = f"{kind} {control} {bound} {sample}"
            days = drawn(f"days {name}", 1, 400)
            divided = 365 * days * drawn(f"multiple {name}", 1, 25)
            amount = (drawn(f"denominator {name}", 1, 3000000) / 100, divided / 100, divided / 1000)[sample % 3]
            row: dict[str, Any] = {numerator: 1.0, "reporting_days": days}
            if denominator:
                row[denominator] = amount
            wanted = Fraction(str(bound)) / (raw_value(control, row) or 1)
            if denominator and sample >= samples:
                size = Fraction(drawn(f"size {name}", 99 * 10**10, LARGEST - 1)) / max(abs(wanted), Fraction(str(amount)))
                row[denominator] = float(round(Fraction(str(amount)) * size, 2))
                wanted = Fraction(str(bound)) / (raw_value(control, row) or 1)
            for step in (-1, 0, 1):
                made.append({**row, numerator: (round(wanted * 100) + step) / 100, "rpt_rec_num": f"{kind}{len(made)}", "ccn": "BOUND"})
    return made


def random_amount(name: str) -> float:
    """A generated amount: mostly one in the usable range with cents, of any size and sign, and sometimes one with too many digits, decimals or dollars."""
    size = 10 ** drawn(f"size {name}", 1, 14)
    number = drawn(f"number {name}", -size // 4, size)
    form = drawn(f"form {name}", 1, 12)
    if form == 1:
        return number * 10.0 ** drawn(f"power {name}", 0, 6)
    if form == 2:
        return (number * 1000 + drawn(f"last digits {name}", 1, 999)) / 10 ** drawn(f"decimals {name}", 3, 12)
    return number / 100


def random_reports() -> list[dict[str, Any]]:
    """Generated reports with a random amount in every column that a control reads, some of them missing, and any number of days."""
    columns = sorted({name for numerator, denominator, _ in RULES.values() for name in (numerator, denominator) if name})
    made = []
    for sample in range(RANDOM_REPORTS):
        days = (None, 0, -drawn(f"negative {sample}", 1, 400), drawn(f"long {sample}", 1, MOST_DAYS))[sample % 4] if sample % 5 == 0 else None
        row: dict[str, Any] = {name: random_amount(f"{name} {sample}") if drawn(f"given {name} {sample}", 1, 20) > 1 else None for name in columns}
        row["reporting_days"] = days if sample % 5 == 0 else drawn(f"days {sample}", 15, 473)
        made.append({**row, "rpt_rec_num": f"RANDOM{sample}", "ccn": "BOUND"})
    return made


def random_bounds() -> dict[str, tuple[float, float]]:
    """A generated pair of bounds with two decimals for every control, up to the size of the largest bound of the recipe."""
    pairs = {}
    for control in CHECKED:
        size = 10 ** drawn(f"bound size {control}", 1, 8)
        low, high = sorted(drawn(f"{side} bound {control}", -size, size) for side in ("first", "second"))
        pairs[control] = (low / 100, (high + 1) / 100)
    return pairs


def equal_rate_reports() -> list[dict[str, Any]]:
    """Generated pairs of reports with one end, different lengths and equal rates: each amount that adds up over time is a daily amount times the days, each
    level is the same. Every pair is there twice; in the second one the salaries of the longer report are higher by one cent. One more pair has equal rates and
    amounts above 10 billion with cents. The pairs with a size in their name and the pair with two staff counts have rates that are nearly equal."""
    large = ((300000000000.35, 365), (60000000000.07, 73))
    made: list[dict[str, Any]] = [
        {"total_bad_debt_expense": amount, "reporting_days": days, "ccn": "SAMELARGE", "rpt_rec_num": f"SAMELARGE-{days}"} for amount, days in large
    ]
    unequal = {
        "10": ((3e10, 365), (30000000000.01, 365)),
        "11": ((999999999990.0, 365), (999999999990.01, 365)),
        "9": ((3650000000.01, 365), (3640000000.01, 364)),
        "12": ((999999999999.99, 365), (1e12, 365)),
    }
    for size, reports in unequal.items():
        for number, (amount, days) in enumerate(reports):
            ccn = f"CHANGEDLARGE{size}"
            made.append({"total_bad_debt_expense": amount, "reporting_days": days, "ccn": ccn, "rpt_rec_num": f"{ccn}-{number}"})
    for number, (salaries, staff) in enumerate(((100001000.01, 1000.01), (100002000.01, 1000.02))):
        amounts = {"total_salaries_adjusted": salaries, "fte_employees_on_payroll": staff}
        made.append({**amounts, "reporting_days": 365, "ccn": "CHANGEDSTAFF", "rpt_rec_num": f"CHANGEDSTAFF-{number}"})
    for sample, changed in itertools.product(range(SWEEP_SAMPLES * 4), (False, True)):
        first = drawn(f"first {sample}", 1, 399)
        for days in (first, drawn(f"second {sample}", first + 1, 400)):
            row: dict[str, Any] = {name: drawn(f"{name} {sample}", 1, 5000000) * days / 100 for name in DAILY_AMOUNTS}
            row |= {name: drawn(f"{name} {sample}", 100, 3000000) / 100 for name in LEVELS}
            # A daily salary of 28 to 2700 dollars per FTE keeps the yearly one inside its bounds.
            salary = Fraction(str(row["fte_employees_on_payroll"])) * drawn(f"salary {sample}", 28, 2700)
            row["total_salaries_adjusted"] = float(salary * days)
            if changed and days != first:
                row["total_salaries_adjusted"] = round(row["total_salaries_adjusted"] + 0.01, 2)
            ccn = f"{'CHANGED' if changed else 'SAME'}{sample}"
            made.append({**row, "reporting_days": days, "ccn": ccn, "rpt_rec_num": f"{ccn}-{days}"})
    return made


def blank_pair_reports() -> list[dict[str, Any]]:
    """Two pairs of reports with one end and different lengths: the yearly amount is blank in both, or in the first one only."""
    pairs = {"BLANKBOTH": (None, None), "BLANKONE": (None, 92.0)}
    return [
        {"total_bad_debt_expense": amount, "reporting_days": days, "ccn": ccn, "rpt_rec_num": f"{ccn}-{days}"}
        for ccn, amounts in pairs.items()
        for amount, days in zip(amounts, (365, 73), strict=True)
    ]


def load_reports(connection: Any, reports: list[dict[str, Any]]) -> None:
    """Insert the generated reports in one statement, by column name; a column that a report does not give stays null."""
    names = sorted({name for row in reports for name in row})
    columns = ", ".join(f"unnest(?) as {name}" for name in names)
    connection.execute(LOAD_SQL.format(columns=columns), [[row.get(name) for row in reports] for name in names])


def run_models(
    run_folder: Path, reports: list[dict[str, Any]], bounds: Bounds | None = None, changed: Mapping[str, float | None] | None = None
) -> tuple[dict[tuple[str, str], Row], list[Any], list[Any]]:
    """The measure rows by report and control, the failures of the singular test and the conflicts of the cost step of the alignment model that the compiled
    SQL of the build gives for the reports; given bounds replace those of the recipe, and changed numbers replace those of C051 in the measure model by
    report."""
    duckdb = importlib.import_module("duckdb")
    compiled = run_folder / "features_work/build/target/compiled/hai"
    connection = duckdb.connect()
    try:
        connection.execute(f"attach '{run_folder / 'features_work/features.duckdb'}' as built (read_only)")
        connection.execute("attach ':memory:' as features")
        connection.execute("use features")
        for table in ("cost_report_measures_recipe", "dim_registry_control"):
            connection.execute(COPY_SQL.format(table=table))
        for control, (low, high) in (bounds or {}).items():
            connection.execute(BOUNDS_SQL, [low, high, control])
        connection.execute("create table fct_cost_report as select * from built.main.fct_cost_report limit 0")
        load_reports(connection, [{**row, "fiscal_year": 2022, "period_end": date(2022, 12, 31)} for row in reports])
        for model in ("int_cost_report_measures", "int_cost_report_domain_checks"):
            connection.execute(f"create table {model} as {(compiled / f'models/features/{model}.sql').read_text()}")
        for number, value in (changed or {}).items():
            connection.execute(CHANGE_SQL, [value, number])
        measures = connection.execute(SWEEP_SQL).fetchall()
        failures = connection.execute((compiled / "tests/features/assert_cost_report_domain_counts.sql").read_text()).fetchall()
        cost = rank_tie_cases.with_clause(rank_tie_cases.cte_texts("int_spine_hospital_measures.sql"), ("cost",))
        conflicts = connection.execute(cost + CONFLICTS_SQL).fetchall()
    finally:
        connection.close()
    return {(row[0], row[1]): tuple(row[2:]) for row in measures}, failures, conflicts


def wrong_rows(found: Mapping[tuple[str, str], Row], reports: list[dict[str, Any]], bounds: Bounds = BOUNDS) -> list[str]:
    """Every report and control whose row is missing, not expected or not the expected status, value and fraction."""
    wanted = {(row["rpt_rec_num"], control): expected_row(control, row, bounds) for row in reports for control in CHECKED}
    wrong = [f"{key[0]} {key[1]}: found {found.get(key)} wanted {row}" for key, row in wanted.items() if found.get(key) != row]
    return wrong + [f"{key[0]} {key[1]}: not expected" for key in found if key not in wanted]


def changed_number_cases(report: Any, run_folder: Path) -> None:
    """A number that is not the one of the fraction beside it is found by the domain count test and by the comparison here, and so is a missing one."""
    reports: list[dict[str, Any]] = [
        {"total_bad_debt_expense": amount, "reporting_days": 365, "ccn": "BOUND", "rpt_rec_num": f"NUMBER{number}"}
        for number, (amount, _) in enumerate(CHANGED_NUMBERS)
    ]
    changed = {row["rpt_rec_num"]: value for row, (_, value) in zip(reports, CHANGED_NUMBERS, strict=True)}
    found, failures, _ = run_models(run_folder, reports, changed=changed)
    wanted = {f"{number}:C051" for number in list(changed)[1:]}
    tested = sorted(f"{failure}: {detail}" for failure, detail in failures)
    named = {detail.split(" ")[0] for failure, detail in failures if failure == "number differs from the stored amounts"}
    compared = {text.split(":")[0].replace(" ", ":") for text in wrong_rows(found, reports)}
    report.case(
        "E01",
        "CR14",
        "a number one cent or one unit in the last place beside the right fraction, and a missing one, fail the domain count test and the comparison",
        named == wanted and compared == wanted,
        failures=tested[:8],
        compared=sorted(compared),
    )


def rate_sweep(report: Any, run_folder: Path) -> None:
    """Hold the compiled models of the build against the exact fractions: the literal cases, the generated reports by the bounds of the recipe and the
    generated reports by random bounds for every control."""
    pairs = equal_rate_reports() + blank_pair_reports()
    at_bound = edge_reports() + bound_reports(BOUNDS, "BOUND", SWEEP_SAMPLES) + random_reports()
    found, failures, conflicts = run_models(run_folder, at_bound + pairs)
    edges = [(control, f"EDGE{number}", (status, value, fraction)) for number, (control, _, _, status, value, fraction) in enumerate(EDGE_CASES)]
    missed = [f"{control} {number}: found {found.get((number, control))}" for control, number, wanted in edges if found.get((number, control)) != wanted]
    report.case(
        "E01",
        "CR11",
        "an amount beyond the largest one or with too many digits, a report without a positive number of days and a blank give no value and no fraction; a "
        "blank is not published, whatever else is wrong",
        not missed,
        rows=len(edges),
        wrong=missed[:8],
    )
    wrong = wrong_rows(found, at_bound + pairs)
    bounds = random_bounds()
    drawn_reports = bound_reports(bounds, "DRAWN", NEAR_SAMPLES) + random_reports()
    drawn_found, drawn_failures, _ = run_models(run_folder, drawn_reports, bounds)
    drawn_wrong = wrong_rows(drawn_found, drawn_reports, bounds)
    kept = sum(row[1] is not None for row in drawn_found.values())
    every_row = [*found.values(), *drawn_found.values()]
    far = [row for row in every_row if row[1] is not None and abs(Fraction(row[1]) - Fraction(row[2] or 0)) >= 3 * Fraction(math.ulp(row[1]))]
    large = sum(row[1] is not None and max(abs(int(part)) for part in (row[2] or "0/1").split("/")) > WHOLE_DOUBLES for row in every_row)
    report.case(
        "E01",
        "CR15",
        "every number is less than 3 units in the last place from its fraction, also when a part of the fraction is above 2^53",
        not far and large > 100,
        large=large,
        wrong=far[:5],
    )
    changed_number_cases(report, run_folder)
    report.case(
        "E01",
        "CR12",
        "the status, value and fraction of random amounts, days and bounds are those of the exact arithmetic for every control",
        not drawn_wrong and kept > 1000 and {row[0] for row in drawn_found.values()} == set(STATUSES),
        rows=len(drawn_found),
        kept=kept,
        wrong=drawn_wrong[:5],
    )
    report.case(
        "E01",
        "CR7",
        "a value on a bound is kept as the bound and one a cent outside it is removed, for any length and up to the largest amount",
        not wrong,
        rows=len(found),
        wrong=wrong[:5],
    )
    report.case("E01", "CR8", "the domain count test passes on the generated reports", not failures + drawn_failures, failures=(failures + drawn_failures)[:5])
    differing = sorted(f"{ccn} {control}" for ccn, control, is_conflict, _ in conflicts if ccn.startswith("SAME") and is_conflict)
    rates = len({control for ccn, control, _, value in conflicts if ccn.startswith("SAME") and value is not None})
    report.case(
        "E01",
        "CR9",
        "two reports of different lengths with equal rates agree for every control",
        not differing and rates > 10,
        controls=rates,
        wrong=differing[:5],
    )
    apart = {ccn: is_conflict for ccn, control, is_conflict, _ in conflicts if control == ("C051" if ccn.startswith("CHANGEDLARGE") else "C036")}
    agreeing = sorted(ccn for ccn in {row["ccn"] for row in pairs if row["ccn"].startswith("CHANGED")} if apart.get(ccn) is not True)
    report.case(
        "E01",
        "CR10",
        "the same pairs disagree when one report has one cent more salary, and so do amounts of up to the largest one that are nearly equal",
        not agreeing,
        wrong=agreeing[:5],
    )
    blanks = {ccn: (is_conflict, value) for ccn, control, is_conflict, value in conflicts if control == "C051" and ccn.startswith("BLANK")}
    report.case(
        "E01",
        "CR16",
        "two blanks of one period are no conflict and give no value, and a blank beside a value leaves the value",
        blanks == {"BLANKBOTH": (False, None), "BLANKONE": (False, 460.0)},
        found=str(blanks),
    )


class Report:
    """The steps of one run, printed as a JSON list."""

    def __init__(self) -> None:
        self.steps: list[dict[str, Any]] = []

    def case(self, case: str, modes: str, name: str, ok: bool, **evidence: Any) -> bool:
        """Record one check with its verdict and the evidence (names and counts only)."""
        self.steps.append({"case": case, "failure_modes": modes, "name": name, "verdict": "pass" if ok else "fail", **evidence})
        return ok


def main(argv: Sequence[str] | None = None) -> int:
    """Check one run folder and write the steps; the exit code is 1 when a check fails."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("run_folder", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    report = Report()
    built_domains(report, args.run_folder)
    text = json.dumps(report.steps, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    sys.stdout.write(text)
    return 1 if any(step["verdict"] == "fail" for step in report.steps) else 0


if __name__ == "__main__":
    raise SystemExit(main())
