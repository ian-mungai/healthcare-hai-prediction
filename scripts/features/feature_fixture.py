"""Synthetic gold rows for the features build, and the gold extract folder a run starts from. Synthetic only: fake six-character CCNs, no study data.

    <tool python> -m scripts.features.feature_fixture make-input <shell.duckdb> <folder> <run ID> <mode> <version>

The shell database is the one ``scripts.lakehouse.feature_columns.build_shell`` makes (empty gold tables, the control bridge and the seeds). ``make-input``
fills the gold facts the feature models read with the rows below, writes every gold table as Parquet under ``<folder>/gold_input/<table>/`` with a manifest of
file digests (the shape ``features_input read`` leaves), and writes ``<folder>/gold_pins.json`` with a fake committed gold run. DuckDB runs in the SQLFluff tool
environment, so the module imports it at call time.

The fixture plants the cases of design 6.2: per family a source period that ends on ``window_start`` and one that ends after it; a control with no data; a
split ZIP; the oldest and newest window; a 17-significant-digit double; and the future-attribute rows that the projection masks must null (a window with no
own snapshot whose later snapshot has another state, county and classification; an enrollment row that starts before the window and ends inside it; a
Connecticut window with a complete own snapshot and a HUD planning region; a ZIP that only a later snapshot gives). Version 2 changes, adds and removes rows.
"""

from __future__ import annotations

import calendar
import hashlib
import importlib
import json
import sys
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

FIRST_YEAR = 2022
GOLD_RUN = "gold_0000ab01"
SNAPSHOT_BASE = 7_000_000_000_000_000_000
HAI_PARTS = ("SIR", "CIL", "CIU", "OBSERVED", "PREDICTED")
# The planted spine keys by scenario (version 1 and 2 share them unless a scenario is removed in version 2).
PLANTED = {
    "plain": "990001:2023",
    "later_snapshot": "990002:2023",
    "enrollment_only": "990003:2023",
    "connecticut_complete": "990004:2022",
    "zip_from_later_snapshot": "990005:2022",
    "period_on_window_start": "990001:2022",
    "oldest": "990001:2022",
    "newest": "990001:2024",
    "before_first_window_year": "990007:2017",
    "on_first_window_year": "990007:2018",
    "after_first_window_year": "990007:2019",
}
# Cost-report domain cases (design 3.1): one report each at a hospital outside the spine, so no window reads them. The denominator is the value of every
# denominator that has a floor (net patient revenue, operating expense, total costs, bed days, discharges, current liabilities). The
# numerator is the value of every share numerator and of the margin numerator. The day-share denominator stays at DOMAIN_DAYS.
DOMAIN_CCN = "990008"
DOMAIN_DAYS = 10000.0
DOMAIN_CASES = (
    # (report, case, fiscal year, denominator, numerator); a missing denominator is None
    ("DOM1", "negative_denominator", 2020, -1000.0, 500.0),
    ("DOM2", "zero_denominator", 2020, 0.0, 500.0),
    ("DOM3", "tiny_denominator", 2020, 0.5, 100.0),
    ("DOM4", "above_upper_bound", 2021, 10000.0, 10001.0),
    ("DOM5", "on_upper_bound", 2021, 10000.0, 10000.0),
    ("DOM6", "on_lower_bound", 2021, 10000.0, 0.0),
    ("DOM7", "below_lower_bound", 2021, 10000.0, -1.0),
    ("DOM8", "inside_bounds", 2021, 10000.0, 5000.0),
    ("DOM9", "missing_denominator", 2021, None, 5000.0),
)
# Plausibility-bound cases (owner decision of Nov 9 2026): one report each at the domain hospital in fiscal year 2022, on a base of 10000 for every
# denominator and 5000 for every numerator, with the named amounts replaced so that one control sits exactly on a bound or just outside it (case, amounts).
BOUND_CASES = (
    ("BND01", "c045_on_lower", {"net_income_from_service_to_patients": -20000.0}),
    ("BND02", "c045_below_lower", {"net_income_from_service_to_patients": -20001.0}),
    ("BND03", "c046_on_upper", {"total_current_assets": 500000.0}),
    ("BND04", "c046_above_upper", {"total_current_assets": 500001.0}),
    ("BND05", "c046_on_lower", {"total_current_assets": -500000.0}),
    ("BND06", "c046_below_lower", {"total_current_assets": -500001.0}),
    ("BND07", "c047_on_upper", {"total_liabilities": 50000.0}),
    ("BND08", "c047_above_upper", {"total_liabilities": 50001.0}),
    ("BND09", "c047_on_lower", {"total_liabilities": -50000.0}),
    ("BND10", "c047_below_lower", {"total_liabilities": -50001.0}),
    ("BND11", "c047_zero_assets", {"total_assets": 0.0}),
    ("BND12", "c048_on_upper", {"less_total_operating_expense": 36500.0, "cash_on_hand_and_in_banks": 100000.0}),
    ("BND13", "c048_above_upper", {"less_total_operating_expense": 36500.0, "cash_on_hand_and_in_banks": 100001.0}),
    ("BND14", "c048_on_lower", {"less_total_operating_expense": 36500.0, "cash_on_hand_and_in_banks": -100000.0}),
    ("BND15", "c048_below_lower", {"less_total_operating_expense": 36500.0, "cash_on_hand_and_in_banks": -100001.0}),
    ("BND16", "c040_on_upper", {"total_days_v_xviii_xix_unknown": 12000.0}),
    ("BND17", "c040_above_upper", {"total_days_v_xviii_xix_unknown": 12001.0}),
    ("BND18", "c040_on_lower", {"total_days_v_xviii_xix_unknown": 0.0}),
    ("BND19", "c040_below_lower", {"total_days_v_xviii_xix_unknown": -1.0}),
    ("BND20", "c042_on_upper", {"total_days_v_xviii_xix_unknown": 60000.0, "total_discharges_v_xviii_xix_unknown": 1000.0}),
    ("BND21", "c042_above_upper", {"total_days_v_xviii_xix_unknown": 60001.0, "total_discharges_v_xviii_xix_unknown": 1000.0}),
    ("BND22", "c042_below_lower", {"total_days_v_xviii_xix_unknown": 9999.0}),
    ("BND23", "c036_on_lower", {"total_salaries_adjusted": 100000.0}),
    ("BND24", "c036_below_lower", {"total_salaries_adjusted": 99999.0}),
    ("BND25", "c036_on_upper", {"total_salaries_adjusted": 10000000.0}),
    ("BND26", "c036_above_upper", {"total_salaries_adjusted": 10000010.0}),
    ("BND27", "c036_zero_fte", {"fte_employees_on_payroll": 0.0}),
    ("BND28", "c036_negative_fte", {"fte_employees_on_payroll": -10.0}),
    # The bounds of C036 apply to the salaries of 365 days: 9200 per FTE in 92 days are 36500 a year, and 260000 are more than 1000000.
    ("BND29", "c036_short_report_inside", {"total_salaries_adjusted": 92000.0, "reporting_days": 92}),
    ("BND30", "c036_short_report_above_upper", {"total_salaries_adjusted": 2600000.0, "reporting_days": 92}),
    # Yearly salaries per FTE that are exactly a bound, and one cent outside it, for reports of other lengths and for a staff count with decimals.
    ("BND31", "c036_366_days_on_lower", {"total_salaries_adjusted": 732000.0, "fte_employees_on_payroll": 73.0, "reporting_days": 366}),
    ("BND32", "c036_366_days_below_lower", {"total_salaries_adjusted": 731999.99, "fte_employees_on_payroll": 73.0, "reporting_days": 366}),
    ("BND33", "c036_3_days_on_upper", {"total_salaries_adjusted": 6000000.0, "fte_employees_on_payroll": 730.0, "reporting_days": 3}),
    ("BND34", "c036_3_days_above_upper", {"total_salaries_adjusted": 6000000.01, "fte_employees_on_payroll": 730.0, "reporting_days": 3}),
    ("BND35", "c036_decimal_fte_on_lower", {"total_salaries_adjusted": 146300.0, "fte_employees_on_payroll": 73.15, "reporting_days": 73}),
    ("BND36", "c036_decimal_fte_below_lower", {"total_salaries_adjusted": 146299.99, "fte_employees_on_payroll": 73.15, "reporting_days": 73}),
    ("BND37", "without_reporting_days", {"reporting_days": 0.0}),
    ("BND38", "missing_reporting_days", {"reporting_days": None}),
    ("BND39", "negative_reporting_days", {"reporting_days": -5}),
    # The largest usable amount is 1 trillion: a yearly amount on it, one cent beyond it either way, a ratio of two larger amounts, a staff count far above it
    # in a long report, and an amount with more decimals than an amount may have.
    ("BND40", "c051_on_largest", {"total_bad_debt_expense": 1000000000000.0}),
    ("BND41", "c051_above_largest", {"total_bad_debt_expense": 1000000000000.01}),
    ("BND42", "c051_below_negative_largest", {"total_bad_debt_expense": -1000000000000.01}),
    ("BND43", "c049_both_above_largest", {"cost_of_charity_care": 100000000000000.02, "total_costs": 100000000000000.01}),
    ("BND44", "c036_staff_above_largest", {"fte_employees_on_payroll": 1e18, "reporting_days": 17015}),
    ("BND45", "c055_too_many_decimals", {"cost_to_charge_ratio": 0.123456789}),
    # A blank numerator beside each other cause: a denominator above the largest amount, one of zero, a report without days, and all of them at once.
    ("BND46", "c049_blank_impossible_denominator", {"cost_of_charity_care": None, "total_costs": 2000000000000.0}),
    ("BND47", "c049_blank_zero_denominator", {"cost_of_charity_care": None, "total_costs": 0.0}),
    ("BND48", "c036_blank_without_days", {"total_salaries_adjusted": None, "reporting_days": None}),
    ("BND49", "c041_blank_every_cause", {"total_discharges_v_xviii_xix_unknown": None, "total_bed_days_available": 2000000000000.0, "reporting_days": 0}),
)
# Package 3 cases (design 2.5, 2.6, 2.10 and 2.11). Hospital 990009 has windows 2022 to 2024, hospital 990010 windows 2022 and 2023 and hospital 990011
# the window 2023, hospital 990012 the window 2023 after two reports of one period that disagree and hospital 990017 the window 2023 after two reports of one
# period whose shares differ and round to one number. Every value is synthetic; the expected results are worked out by hand in
# scripts/features/derived_column_cases.py.
DERIVED_CCN = "990009"
GAP_CCN = "990010"
NEGATIVE_CCN = "990011"
CONFLICT_CCN = "990012"
NEAR_CCN = "990017"
DERIVED_WINDOWS = {DERIVED_CCN: (2022, 2023, 2024), GAP_CCN: (2022, 2023), NEGATIVE_CCN: (2023,), CONFLICT_CCN: (2023,), NEAR_CCN: (2023,)}
# (report, ccn, fiscal year, denominator, numerator). 990009: window 2022 has two reports a year apart, window 2023 a report with a zero denominator.
# 990010: window 2022 has one report, window 2023 two reports three years apart. 990011: a negative denominator. 990012: two reports of the period 2021 with
# different shares (a conflict), then one of 2022.
DERIVED_REPORTS = (
    ("DR1", DERIVED_CCN, 2020, 20000.0, 500.0),
    ("DR2", DERIVED_CCN, 2021, 10000.0, 2000.0),
    ("DR3", DERIVED_CCN, 2022, 0.0, 100.0),
    ("DR4", GAP_CCN, 2019, 10000.0, 1000.0),
    ("DR5", GAP_CCN, 2022, 10000.0, 3000.0),
    ("DR6", NEGATIVE_CCN, 2022, -5.0, 100.0),
    ("DR7", CONFLICT_CCN, 2021, 10000.0, 1000.0),
    ("DR8", CONFLICT_CCN, 2021, 10000.0, 2000.0),
    ("DR9", CONFLICT_CCN, 2022, 10000.0, 3000.0),
    ("DR10", NEAR_CCN, 2021, 10000.0, 5000.0),
    ("DR11", NEAR_CCN, 2022, 100000000.03, 100000000.02),
    ("DR12", NEAR_CCN, 2022, 100000000.04, 100000000.03),
)
# (snapshot period end, beds, operating rooms, control type, registered nurses) of 990009: the own snapshot of window 2022 ends 2021-12-31; the row ending
# on the start of window 2023 is never read for that window. The nurses are 400 on 200 beds, 50 on 0 beds and 0 on 150 beds (an RN count of 0 is missing).
DERIVED_SNAPSHOTS = (
    (date(2021, 12, 31), 200, 10, "04", 400.0),
    (date(2022, 12, 31), 0, 10, "02", 50.0),
    (date(2023, 1, 1), 999, 99, "08", 999.0),
    (date(2023, 12, 31), 150, 0, "07", 0.0),
)
# Case-mix index by data fiscal year, with its cases: window 2023 gets 1.8 minus 1.5; window 2022 has no earlier year; window 2024 has no 2023 year.
DERIVED_CMI = ((2021, 1.5, 1000.0), (2022, 1.8, 0.0))
# Change of ownership events: (key, effective date, buyer, seller, type). The first is the earliest event of the data (2021-06-01); it proves nothing about
# the register, whose coverage starts on the reviewed date of dbt/seeds/features/register_coverage.csv (2016-01-01).
DERIVED_EVENTS = (
    ("EV0", date(2021, 6, 1), "990012", None, "ACQ"),
    ("EV1", date(2022, 6, 15), DERIVED_CCN, "990013", "ACQ"),
    ("EV2", date(2022, 12, 31), "990014", DERIVED_CCN, "MRG"),
    ("EV3", date(2024, 1, 1), DERIVED_CCN, "990015", "ACQ"),
    ("EV4", date(2023, 1, 1), DERIVED_CCN, "990016", "ACQ"),
)
# SVI editions (county, edition, population, area in square miles; None leaves the area row out). County 01001: the area of 2023 is zero, and 2021 has a
# population but no area, so the window 2022 has no density: neither the area nor the whole edition of 2020 stands in. County 12001 (hospital 990005) has no
# density either: 2021 has a population and no area, and the area row of 2020 has no value (see DERIVED_SVI_NO_VALUE). County 13001 (hospital 990020) is
# in the edition of 2020 only, so it has no value of any later window. The edition 2021 has a population of the county 09001 and an area of the planning region
# 09110 of the Connecticut hospital 990004: two geographies give no density.
DERIVED_SVI = (
    ("01001", "2020", 50000.0, 100.0),
    ("01001", "2021", 55000.0, None),
    ("01001", "2022", 60000.0, 100.0),
    ("01001", "2023", 70000.0, 0.0),
    ("12001", "2020", 80000.0, None),
    ("12001", "2021", 90000.0, None),
    ("13001", "2020", 30000.0, 300.0),
    ("09001", "2021", 55000.0, None),
    ("09110", "2021", None, 100.0),
)
# SVI area rows that are published with no number (county, edition): the row exists and the value is missing.
DERIVED_SVI_NO_VALUE = (("12001", "2020"),)
# Rural-urban continuum codes: county, vintage, code.
DERIVED_RUCC = (("01001", "2013", "3"), ("48001", "2013", "9"), ("12001", "2013", "0"))
# Row-choice ties (scripts/features/rank_tie_cases.py): hospital 990020 has the window 2023 and a county of its own, so no other case reads these rows. Each
# tie is two or more eligible source periods with the same end and different values; the winner each model must pick is worked out there from the rule.
TIE_CCN = "990020"
TIE_COUNTY = "13001"
TIE_YEAR = 2023
# County context and owner cases (scripts/features/derived_column_cases.py): hospitals with the windows 2022 to 2024, each in a county of its own.
CONTEXT_YEARS = (2022, 2023, 2024)
CONTEXT_HOSPITALS = {
    "990021": ("MS", "28001", "38001"),
    "990022": ("MS", "28003", "38003"),
    "990023": ("MS", "28005", "38005"),
    # A Connecticut hospital whose ZIP spans two planning regions, so only its old county is known.
    "990024": ("CT", "09003", "06002"),
    # The two codes of Valdez, Alaska: the retired census area and its successor.
    "990025": ("AK", "02261", "99686"),
    "990026": ("AK", "02063", "99687"),
}
# HPSA components: (ID, county, designated, withdrawn, last updated, score). One of 28001 was rescored in 2024. In 28003 one was updated on the start of the
# window 2023 and one left force in 2016 and was updated later. One of 28005 has no designation date. The one of 09003 has no update date
# and one of the two of 02261 has no score.
CONTEXT_HPSA = (
    ("H1", "28001", date(2010, 1, 1), None, date(2024, 5, 1), 19.0),
    ("H2", "28001", date(2012, 1, 1), None, date(2015, 1, 1), 12.0),
    ("H3", "28003", date(2011, 1, 1), None, date(2023, 1, 1), 15.0),
    ("H4", "28003", date(2009, 1, 1), date(2016, 1, 1), date(2024, 6, 1), 25.0),
    ("H5", "28005", None, None, date(2015, 1, 1), 14.0),
    ("H6", "28005", date(2012, 1, 1), None, date(2015, 1, 1), 12.0),
    ("H7", "09003", date(2012, 1, 1), None, None, 13.0),
    ("H8", "02261", date(2012, 1, 1), None, date(2015, 1, 1), 12.0),
    ("H9", "02261", date(2012, 1, 1), None, date(2015, 1, 1), None),
)
# MUA components, the same columns. The one of 09003 has no update date and one of the two of 02261 has no score.
CONTEXT_MUA = (
    ("M1", "28001", date(1994, 1, 1), None, date(2022, 6, 1), 40.0),
    ("M2", "28005", None, None, date(2000, 1, 1), 55.0),
    ("M3", "28005", date(1994, 1, 1), None, date(2000, 1, 1), 50.0),
    ("M4", "09003", date(1994, 1, 1), None, None, 45.0),
    ("M5", "02261", date(1994, 1, 1), None, date(2000, 1, 1), 50.0),
    ("M6", "02261", date(1994, 1, 1), None, date(2000, 1, 1), None),
)
# County rows of SAIPE, SAHIE and geographic variation: (year, county, value). No county has a row of 2021. The rows of 2022 hold the Connecticut planning
# regions and the new Alaska code in place of the old codes, and the row of 28003 is published with a missing mark. The old Alaska code comes back in 2023.
CONTEXT_COUNTY_VALUES = (
    *((2020, county, 40.0 + number) for number, county in enumerate(("28001", "28003", "28005", "09001", "09003", "02261"))),
    *((2022, county, 60.0 + number) for number, county in enumerate(("28001", "28005", "09110", "09140", "02063"))),
    (2022, "28003", None),
    (2023, "02261", 70.0),
)
# Owner releases of the seed ownership_release_periods and the enrollment release of the same month: (release, month, enrollment, hospital that the enrollment
# has in that month, owner ID, private equity). The release of November 2022 has no private equity and REIT columns. The enrollment I990022 moves from the
# hospital 990022 to 990023 between June and December 2023, and one of the two private equity owners of 990024 has no ID.
CONTEXT_OWNERS: tuple[tuple[str, date, str, str, str | None, bool | None], ...] = (
    ("da87dcbeaf6da24660da5095e99f2fd726af2c88989e1f148ff37ee792146af9", date(2022, 11, 1), "I990021", "990021", "O1", None),
    ("32bef778f85ebbd0d980afddc08efffb77d594c8e6840cde04f14ef9c00be72e", date(2023, 10, 1), "I990021", "990021", "O1", True),
    ("4925a2143aece09c7aff573b8677db2a8ed9cd6eb500234f647310471afe7169", date(2023, 6, 1), "I990022", "990022", "O1", True),
    ("6c9b207f1a3824f51e9c963df0c6b59574180bac09615c73369d6235de9f93ce", date(2023, 12, 1), "I990022", "990023", "O2", False),
    ("6c9b207f1a3824f51e9c963df0c6b59574180bac09615c73369d6235de9f93ce", date(2023, 12, 1), "I990024", "990024", "O1", True),
    ("6c9b207f1a3824f51e9c963df0c6b59574180bac09615c73369d6235de9f93ce", date(2023, 12, 1), "I990024", "990024", None, True),
)
# Owner rows of the system size (C060.03), with the columns above and then the owner type and role: (release, month, enrollment, hospital, owner ID, private
# equity, type, role). In December 2023 the organization O5 has role 34 in two enrollments of 990025 and role 35 in 990026, so it reaches two hospitals; O6 has
# only the partnership role 38 in four, O7 is no organization and O8 reaches one. O5 reaches four in the older release of June 2023 and three in the one of
# January 2024, after the start of the window 2024. In November 2022 the hospital 990026 has only an owner of role 43, which it shares with another.
JUNE_2023 = ("4925a2143aece09c7aff573b8677db2a8ed9cd6eb500234f647310471afe7169", date(2023, 6, 1))
DECEMBER_2023 = ("6c9b207f1a3824f51e9c963df0c6b59574180bac09615c73369d6235de9f93ce", date(2023, 12, 1))
JANUARY_2024 = ("40c2725f4fcafa3039511b8c9fa2ac2ed02b36ba93aec67282c1a68030941a7f", date(2024, 1, 1))
NOVEMBER_2022 = ("da87dcbeaf6da24660da5095e99f2fd726af2c88989e1f148ff37ee792146af9", date(2022, 11, 1))
SYSTEM_OWNERS: tuple[tuple[str, date, str, str, str | None, bool | None, str, str], ...] = (
    *((*NOVEMBER_2022, f"I{ccn}", ccn, "O6", None, "O", "43") for ccn in ("990026", "990091")),
    *((*JUNE_2023, f"I{ccn}", ccn, "O5", False, "O", "34") for ccn in ("990025", "990026", "990091", "990092")),
    (*DECEMBER_2023, "I990025", "990025", "O5", False, "O", "34"),
    (*DECEMBER_2023, "I990025B", "990025", "O5", False, "O", "34"),
    (*DECEMBER_2023, "I990026", "990026", "O5", False, "O", "35"),
    *((*DECEMBER_2023, f"I{ccn}", ccn, "O6", False, "O", "38") for ccn in ("990025", "990026", "990091", "990092")),
    *((*DECEMBER_2023, f"I{ccn}", ccn, "O7", False, "I", "34") for ccn in ("990025", "990026", "990091")),
    (*DECEMBER_2023, "I990025", "990025", "O8", False, "O", "34"),
    *((*JANUARY_2024, f"I{ccn}", ccn, "O5", False, "O", "34") for ccn in ("990025", "990026", "990091")),
)
# Medicare inpatient rows: (hospital, data year, average age, discharges, beneficiaries, dual beneficiaries, discharges by DRG). A DRG that is not named has
# no row, as a cell under 11 discharges, and None is a row without a count. 990021 lacks the DRGs 870 and 872 in 2021 and the count of 870 in 2022; its average
# age and its dual count are blank in 2021. 2023 has a provider file and no DRG file. Of the colon codes 329 to 331, 990021 has all three in 2022 and lacks 330
# in 2021; of the hysterectomy codes 742 and 743 it has none in 2021 and one without a count in 2022. 990022 has no row at all in the files of 2022.
CONTEXT_INPATIENT: tuple[tuple[str, int, float | None, float, float, float | None, dict[str, float | None]], ...] = (
    ("990021", 2020, 70.0, 400.0, 300.0, 30.0, {"870": 20.0, "871": 40.0, "872": 20.0, "329": 20.0, "330": 30.0, "331": 12.0, "742": 15.0, "743": 25.0}),
    ("990021", 2021, None, 400.0, 300.0, None, {"871": 40.0, "329": 12.0, "331": 14.0}),
    ("990021", 2022, 72.0, 400.0, 0.0, 30.0, {"870": None, "871": 40.0, "872": 20.0, "329": 13.0, "330": 40.0, "331": 17.0, "742": None, "743": 21.0}),
    ("990022", 2021, 71.0, 200.0, 100.0, 50.0, {"870": 11.0, "871": 28.0, "872": 11.0, "742": 11.0, "743": 19.0}),
    ("990022", 2023, 73.0, 200.0, 100.0, 50.0, {}),
    ("990007", 2016, 70.0, 300.0, 200.0, 20.0, {"329": 30.0, "742": 12.0}),
)
# DRG rows without a provider summary (hospital, data year, discharges by DRG): 990025 has no summary in any year, and no hospital has one in 2017.
CONTEXT_DRG_ONLY: tuple[tuple[str, int, dict[str, float | None]], ...] = (
    ("990025", 2022, {"329": 14.0, "331": 11.0, "742": 16.0}),
    ("990007", 2017, {"330": 18.0}),
)
# IPPS impact files: (rule fiscal year, field, published text). The file of 2021 marks the beds as missing with a dot and leaves the wage area blank.
CONTEXT_IMPACT = (
    (2020, "beds", "120"),
    (2020, "average_daily_census", "60"),
    (2020, "urgeo", "LURBAN"),
    (2021, "beds", "."),
    (2021, "average_daily_census", "66"),
    (2021, "urgeo", None),
    (2022, "beds", "130"),
    (2022, "average_daily_census", "."),
    (2022, "urgeo", "RURAL"),
)
# Cost reports of 990021 (year, stored number of days, beds, type of control, depreciation cost) and its occupational-mix surveys (end, RN hours, a second
# copy's RN hours): the latest report before the window 2022 leaves the three values and the days blank, the one before the window 2024 has a depreciation cost
# and no days, and the latest survey before the window 2023 has no hours.
CONTEXT_REPORTS = ((2020, 365, 100.0, "2", 900.0), (2021, None, None, None, None), (2022, 73, 110.0, "4", 200.0), (2023, None, 120.0, "4", 300.0))
CONTEXT_SURVEYS = ((date(2021, 6, 30), None, 9.0), (date(2022, 6, 30), None, None))
# WONDER deaths of the single-race database: (county, year, deaths). None is a suppressed count, whose token columns read Suppressed.
CONTEXT_WONDER = (("28001", 2020, 15.0), ("28001", 2021, None), ("28003", 2020, None), ("28003", 2021, 17.0))
# HAI files by checksum, with their publication dates: one published once, one published again unchanged after the last 2015-baseline review and one first
# published after it. Hospital 990005 reports HAI_2 in the second file and HAI_3 in the third for the window 2022.
HAI_FILES = {
    "hai-once": [date(2026, 1, 15)],
    "hai-republished": [date(2025, 11, 26), date(2026, 11, 25)],
    "hai-new": [date(2026, 11, 25)],
}
# The 52 HHS weeks of 2021 of hospital 990005 by their first day, the last one ending on December 31, and a week that ends on January 1, the first day of the
# window 2022.
HHS_YEAR = [date(2021, 1, 2) + timedelta(days=7 * week) for week in range(52)]
HHS_NEXT_YEAR = date(2021, 12, 26)
HIDDEN = "hidden"
# The published weeks of each field: the 52 of the year (a number, HIDDEN for a suppressed count, None for no report), then the one that ends in the next
# year. In order: a full year beside a hidden week of the next year, two hidden weeks, 50 reported weeks, 49 reported weeks and a year without a report. The
# two bed fields of a ratio are reported in four weeks.
HHS_VALUES: dict[str, Sequence[float | str | None]] = {
    "previous_day_admission_adult_covid_confirmed_7_day_sum": [1.0] * 52 + [HIDDEN],
    "previous_day_admission_adult_covid_suspected_7_day_sum": [0.0] * 50 + [HIDDEN] * 2 + [100.0],
    "previous_day_admission_pediatric_covid_confirmed_7_day_sum": [3.0] * 49 + [None] * 2 + [4.0, 100.0],
    "previous_day_admission_pediatric_covid_suspected_7_day_sum": [2.0] * 49 + [None] * 3 + [100.0],
    "previous_day_admission_influenza_confirmed_7_day_sum": [None] * 52 + [100.0],
    "all_adult_hospital_inpatient_bed_occupied_7_day_avg": [50.0] * 4 + [None] * 49,
    "all_adult_hospital_inpatient_beds_7_day_avg": [100.0] * 4 + [None] * 49,
}
# The cost reports of hospital 990005: record number, first day, last day and stored number of days, and the amounts that each of them holds.
LENGTH_REPORTS = (
    ("LEN-NONE", date(2018, 1, 1), date(2018, 12, 31), None),
    ("LEN-ZERO", date(2019, 1, 1), date(2019, 12, 31), 0),
    ("LEN-365", date(2020, 10, 1), date(2021, 9, 30), 365),
    ("LEN-92", date(2021, 10, 1), date(2021, 12, 31), 92),
)
# Two reports of hospital 990020 that end on one day and give 36.5 discharges per bed and year: record number, first day and number of days.
SAME_RATE_REPORTS = (("LEN-91", date(2022, 10, 2), 91), ("LEN-92B", date(2022, 10, 1), 92))
LENGTH_AMOUNTS = {
    "total_days_v_xviii_xix_unknown": 5000.0,
    "total_discharges_v_xviii_xix_unknown": 1000.0,
    "contract_labor_direct_patient_care": 9200.0,
    "total_bad_debt_expense": 460.0,
    "depreciation_cost": 920.0,
    "total_salaries_adjusted": 4600000.0,
    "total_bed_days_available": 11960.0,
    "number_of_beds": 130.0,
    "fte_employees_on_payroll": 300.0,
    "number_of_interns_and_residents_fte": 12.0,
    "health_information_technology_designated_assets": 700.0,
    "cost_to_charge_ratio": 0.25,
}
# County codes that ended (scripts/features/county_successor_cases.py works out the county each window must carry): code, effective date, successor codes.
ENDED_COUNTIES = (
    ("51901", date(2021, 6, 30), "51902"),
    ("51903", date(2022, 1, 1), "51904"),
    ("51905", date(2022, 6, 15), "51906"),
    ("51907", date(2020, 1, 1), "51908;51909"),
    ("51910", None, "51911"),
    ("51912", date(2020, 1, 1), None),
)
# Hospital: windows, snapshot years, county and ZIP of its snapshots. 990036 has only a snapshot that is too early to be its own, and 990037 has no county in
# its snapshot, so its ZIP gives one.
ENDED_HOSPITALS: dict[str, tuple[tuple[int, ...], tuple[int, ...], str | None, str]] = {
    "990030": ((2022, 2023), (2021, 2022), "51901", "24900"),
    "990031": ((2022, 2023), (2021, 2022), "51903", "24900"),
    "990032": ((2022, 2023), (2021, 2022), "51905", "24900"),
    "990033": ((2022,), (2021,), "51907", "24900"),
    "990034": ((2022,), (2021,), "51910", "24900"),
    "990035": ((2022,), (2021,), "51912", "24900"),
    "990036": ((2022,), (2020,), "51901", "24900"),
    "990037": ((2022,), (2021,), None, "24901"),
}
ENDED_PLACES_VALUE, SUCCESSOR_PLACES_VALUE = 5.0, 7.0
Rows = dict[str, list[dict[str, Any]]]
INSERT_SQL = 'insert into main."{table}" ({names}) values ({marks})'
COPY_SQL = "copy (select * from main.\"{table}\") to '{path}' (format parquet)"
PLACEHOLDER_SQL = 'create table main."{table}" (placeholder varchar)'


def window(ccn: str, year: int, version: int) -> list[dict[str, Any]]:
    """The HAI outcome rows of one calendar-year window; SIR varies with the data version."""
    scale = 1.0 if version == 1 else 1.1
    rows = []
    for part in HAI_PARTS:
        rows.append(
            {
                "entity_id": ccn,
                "measure_id": f"HAI_1_{part}",
                "window_start": date(year, 1, 1),
                "window_end": date(year, 12, 31),
                "measure_name": "Central line infections",
                "score": f"{(0.5 + (year - FIRST_YEAR) * 0.1) * scale:.3f}" if part == "SIR" else "1",
                "member_sha256": "hai-once",
                "release_date": date(2026, 1, 15),
                "release_file_count": 1,
                "window_key": f"{ccn}:{year}:{part}",
            }
        )
    return rows


def care_window(ccn: str, measure_id: str, period: tuple[date, date], score: str, released: date) -> dict[str, Any]:
    """One Care Compare measure window (the timely and effective care and the maternal health facts share these columns)."""
    return {
        "entity_id": ccn,
        "measure_id": measure_id,
        "window_start": period[0],
        "window_end": period[1],
        "score": score,
        "score_number": float(score) if score.replace(".", "", 1).isdigit() else None,
        "member_sha256": f"care-{measure_id}-{released.isoformat()}",
        "release_date": released,
        "release_file_count": 1,
        "window_key": f"{ccn}:{measure_id}:{period[0].isoformat()}:{released.isoformat()}",
    }


def snapshot(ccn: str, period_end: date, **values: Any) -> dict[str, Any]:
    """One POS snapshot row."""
    base = {
        "ccn": ccn,
        "provider_number": ccn,
        "period_start": date(period_end.year, 1, 1),
        "period_end": period_end,
        "member_sha256": f"{ccn}{period_end.isoformat()}",
        "snapshot_key": f"{ccn}:{period_end.isoformat()}",
        "state_code": "AL",
        "zip_code": "35005",
        "county_fips": "01001",
        "provider_subtype_code": "01",
        "control_type_code": "03",
        "bed_count": 100,
        "certified_bed_count": 90,
        "is_active": True,
        "county_source": "pos",
        "ssa_state_code": None,
    }
    base.update(values)
    return base


def domain_report(
    number: str, year: int, denominator: float | None, numerator: float, ccn: str = DOMAIN_CCN, overrides: Mapping[str, float | None] | None = None
) -> dict[str, Any]:
    """One cost report of the domain cases: every floored denominator and every share numerator at the given values. The liabilities, assets and salaries
    of the ratio controls sit inside their bounds (0.5 and 50000 per FTE); ``overrides`` replaces named amounts, as the bound cases do."""
    row = {
        "rpt_rec_num": number,
        "ccn": ccn,
        "provider_ccn_raw": ccn,
        "period_begin": date(year, 1, 1),
        "period_end": date(year, 12, 31),
        "file_fiscal_year": year,
        "fiscal_year": year,
        "reporting_days": 365,
        "fte_employees_on_payroll": 10.0,
        "net_income_from_service_to_patients": numerator,
        "net_patient_revenue": denominator,
        "net_revenue_from_medicaid": numerator,
        "less_total_operating_expense": denominator,
        "total_salaries_from_worksheet_a": numerator,
        "contract_labor_direct_patient_care": numerator,
        "cash_on_hand_and_in_banks": numerator,
        "total_costs": denominator,
        "cost_of_charity_care": numerator,
        "cost_of_uncompensated_care": numerator,
        "total_bed_days_available": denominator,
        "total_discharges_v_xviii_xix_unknown": denominator,
        "total_current_liabilities": denominator,
        "total_current_assets": numerator,
        "total_days_v_xviii_xix_unknown": DOMAIN_DAYS,
        "total_days_title_xviii": numerator,
        "total_days_title_xix": numerator,
        "total_liabilities": 5000.0,
        "total_assets": 10000.0,
        "total_salaries_adjusted": 500000.0,
        "type_of_control": "2",
        "provider_type": "1",
        "member_sha256": f"cost-{number}",
    }
    return {**row, **(overrides or {})}


def derived_rows(rows: Rows) -> None:
    """The gold rows of the package 3 cases: POS snapshots with operating rooms, case-mix indexes, cost reports a year, three years and no year apart,
    occupational-mix surveys, Care Compare minutes and volumes, change of ownership events, SVI editions and rural-urban continuum codes."""
    for ending, beds, rooms, control, nurses in DERIVED_SNAPSHOTS:
        rows["fct_pos_snapshot"].append(snapshot(DERIVED_CCN, ending, bed_count=beds, operating_room_count=rooms, control_type_code=control, rn_count=nurses))
    for year, cmi, cases in DERIVED_CMI:
        rows["fct_cmi_observation"].append(
            {
                "bronze_table": "cmi_fixture",
                "member_sha256": f"cmi-{DERIVED_CCN}-{year}",
                "sheet_name": "sheet",
                "line_number": 1,
                "rule_fiscal_year": year + 1,
                "data_fiscal_year": year,
                "rule_stage": "final",
                "ccn": DERIVED_CCN,
                "cmi": cmi,
                "cases": cases,
                "cmi_row_key": f"{DERIVED_CCN}-{year}",
            }
        )
    rows["fct_cost_report"] += [domain_report(number, year, denominator, numerator, ccn) for number, ccn, year, denominator, numerator in DERIVED_REPORTS]
    for number, (start, end, hours) in enumerate(((date(2020, 7, 1), date(2021, 6, 30), 10.0), (date(2021, 7, 1), date(2022, 6, 30), 11.5)), start=1):
        rows["fct_occupational_mix_survey"].append(
            {
                "bronze_table": "occmix_fixture",
                "member_sha256": f"occmix-{number}",
                "sheet_name": "sheet",
                "source_row_number": number,
                "survey_row_key": f"occmix-{DERIVED_CCN}-{number}",
                "rule_fiscal_years": [2022],
                "rule_stages": ["final"],
                "is_deleted": False,
                "ccn": DERIVED_CCN,
                "survey_start_date": start,
                "survey_end_date": end,
                "rnhr": hours,
                "nursehr": 40.0,
                "rows_for_provider_period": 1,
            }
        )
    # Minutes (C143) of 120, zero and negative; emergency department volume (C141) Low, Medium and Not Available.
    for year, minutes, volume in ((2021, "120", "Low"), (2022, "0", "Medium"), (2023, "-3", "Not Available")):
        released = date(year + 1, 7, 6)
        rows["fct_timely_effective_care_window"].append(care_window(DERIVED_CCN, "OP_18b", (date(year, 1, 1), date(year, 12, 31)), minutes, released))
        rows["fct_timely_effective_care_window"].append(care_window(DERIVED_CCN, "EDV", (date(year, 1, 1), date(year, 12, 31)), volume, released))
    for key, effective, buyer, seller, kind in DERIVED_EVENTS:
        rows["fct_ownership_change"].append(
            {
                "member_sha256": f"chow-{key}",
                "source_row_number": 1,
                "chow_type_code": kind,
                "effective_date": effective,
                "ccn_buyer": buyer,
                "ccn_seller": seller,
                "event_key": key,
                "chow_row_key": key,
                "releases_listed": 1,
            }
        )
    for county, edition, population, area in DERIVED_SVI:
        for field, value in (("e_totpop", population), ("area_sqmi", area)):
            no_value = field == "area_sqmi" and (county, edition) in DERIVED_SVI_NO_VALUE
            if value is None and not no_value:
                continue
            rows["fct_svi_county_value"].append(
                {
                    "member_sha256": f"svi-{edition}",
                    "source_row_number": 1,
                    "edition": edition,
                    "county_fips": county,
                    "field": field,
                    "value_published": "-999" if no_value else str(value),
                    "value_number": None if no_value else value,
                    "county_scope": "county",
                    "svi_value_key": f"svi-{county}-{edition}-{field}",
                    "is_connecticut": False,
                }
            )
    for county, vintage, code in DERIVED_RUCC:
        rows["fct_rucc_county"].append(
            {
                "member_sha256": f"rucc-{vintage}",
                "vintage": vintage,
                "county_fips": county,
                "county_published": county,
                "rucc_published": code,
                "population": 1000.0,
                "county_scope": "county",
                "rucc_key": f"rucc-{vintage}-{county}",
                "rucc_code": code,
                "is_connecticut": False,
            }
        )


def report_length_rows(rows: Rows) -> None:
    """Four cost reports of hospital 990005 with the same amounts and another number of days: a full year, no usable number twice and the last quarter of
    2021, the latest report before the window 2022. Then the two reports of hospital 990020 with one yearly rate and different lengths."""
    for number, start, end, days in LENGTH_REPORTS:
        rows["fct_cost_report"].append(
            {
                "rpt_rec_num": number,
                "ccn": "990005",
                "provider_ccn_raw": "990005",
                "period_begin": start,
                "period_end": end,
                "file_fiscal_year": end.year,
                "fiscal_year": end.year,
                "reporting_days": days,
                "type_of_control": "2",
                "provider_type": "1",
                "member_sha256": f"cost-{number}",
                **LENGTH_AMOUNTS,
            }
        )
    for number, start, days in SAME_RATE_REPORTS:
        rows["fct_cost_report"].append(
            {
                "rpt_rec_num": number,
                "ccn": TIE_CCN,
                "provider_ccn_raw": TIE_CCN,
                "period_begin": start,
                "period_end": date(2022, 12, 31),
                "file_fiscal_year": 2022,
                "fiscal_year": 2022,
                "reporting_days": days,
                "total_discharges_v_xviii_xix_unknown": 100.0,
                "total_bed_days_available": 1000.0,
                "member_sha256": f"cost-{number}",
            }
        )


def source_date_rows(rows: Rows) -> None:
    """The gold rows of the source date cases of hospital 990005: every HAI file with its publication dates, one SIR of a republished file, one of a file
    first published after the last review and the HHS weeks of 2021."""
    for name, published in HAI_FILES.items():
        rows["dim_release"].append({"release_sk": name, "member_sha256": name, "release_date": published[0], "publication_dates": published})
    for name, measure in (("hai-republished", "HAI_2_SIR"), ("hai-new", "HAI_3_SIR")):
        rows["fct_hai_hospital_window"].append(
            {
                "entity_id": "990005",
                "measure_id": measure,
                "window_start": date(2022, 1, 1),
                "window_end": date(2022, 12, 31),
                "score": "0.750",
                "member_sha256": name,
                "release_date": HAI_FILES[name][-1],
                "release_file_count": 1,
                "window_key": f"990005:2022:{measure}",
            }
        )
    for number, week in enumerate([*HHS_YEAR, HHS_NEXT_YEAR]):
        week_values = {field: values[number] for field, values in HHS_VALUES.items()}
        rows["fct_hhs_capacity_week"].append(
            {
                "ccn": "990005",
                "hospital_pk": "990005",
                "collection_week": week,
                "suppressed_fields": [field for field, value in week_values.items() if value == HIDDEN],
                "member_sha256": "hhs",
                "source_row_number": number + 1,
                **{field: None if value == HIDDEN else value for field, value in week_values.items()},
            }
        )


def onc_product(ccn: str, start: date, end: date, developer: str, number: str) -> dict[str, Any]:
    """One certified EHR product of one performance period (ONC)."""
    return {
        "ccn": ccn,
        "facility_id": "F" + number,
        "meets_criteria_for_promoting_interoperability_of_ehrs": True,
        "start_date": start,
        "end_date": end,
        "program_year": end.year,
        "cehrt_id": "CEHRT" + number,
        "chpl_id": "CHP" + number,
        "product_database_id": "P" + number,
        "developer_name": developer,
        "linkage_key": "onc-" + number,
        "member_sha256": "onc-" + number,
    }


def context_rows(rows: Rows) -> None:
    """The gold rows of the county context and owner cases: shortage designations, county sources whose latest year holds other codes and owner releases."""
    for ccn, (state, county, zip_code) in CONTEXT_HOSPITALS.items():
        for year in CONTEXT_YEARS:
            rows["fct_pos_snapshot"].append(snapshot(ccn, date(year - 1, 12, 31), state_code=state, zip_code=zip_code, county_fips=county))
    for region in ("09110", "09140"):
        rows["bridge_zip_county"].append(
            {
                "quarter_label": "2021Q1",
                "quarter_start_date": date(2021, 1, 1),
                "quarter_end_date": date(2021, 3, 31),
                "zip_code": "06002",
                "county_fips": region,
                "county_scope": "connecticut",
                "usps_state": "CT",
                "res_ratio": 0.5,
                "tot_ratio": 0.5,
                "hud_row_key": f"ct-06002-{region}-2021q1",
                "is_connecticut": True,
            }
        )
    for key, county, designated, withdrawn, updated, score in CONTEXT_HPSA:
        rows["fct_hpsa_component"].append(
            {
                "hpsa_row_key": key,
                "hpsa_id": key,
                "county_fips": county,
                "hpsa_status": "Withdrawn" if withdrawn else "Designated",
                "designation_date": designated,
                "withdrawn_date": withdrawn,
                "last_update_date": updated,
                "hpsa_score": score,
            }
        )
    for key, county, designated, withdrawn, updated, score in CONTEXT_MUA:
        rows["fct_mua_component"].append(
            {
                "mua_row_key": key,
                "mua_id": key,
                "county_fips": county,
                "mua_status": "Withdrawn" if withdrawn else "Designated",
                "designation_date": designated,
                "withdrawal_date": withdrawn,
                "update_date": updated,
                "imu_score": score,
            }
        )
    for year, county, value in CONTEXT_COUNTY_VALUES:
        key = f"{county}-{year}"
        base = {"county_fips": county, "estimate_year": year}
        missing = value is None
        rows["fct_saipe_county_estimate"].append(
            {**base, "saipe_row_key": key, "median_household_income": value, "missing_fields": ["median_household_income"] if missing else []}
        )
        rows["fct_sahie_county_value"].append(
            {**base, "sahie_row_key": key, "file_year": year, "is_all_groups": True, "pctui": value, "missing_fields": ["pctui"] if missing else []}
        )
        rows["fct_gv_county_value"].append(
            {
                "gv_value_key": key,
                "data_year": year,
                "county_fips": county,
                "field": "bene_dual_pct",
                "bene_age_lvl": "All",
                "value_published": "*" if missing else str(value),
                "value_number": value,
            }
        )
    rows["fct_enrollment_release"].append(
        {"enrollment_id": "I990021", "state": "MS", "zip_code": "38001", "ccn": "990021", "enrollment_key": "990021-e1", "period_end": date(2021, 12, 31)}
    )
    # The latest year of 02261 holds the county and not this field, so its value of 2020 does not stand in for it.
    rows["fct_gv_county_value"].append(
        {
            "gv_value_key": "02261-2022-other",
            "data_year": 2022,
            "county_fips": "02261",
            "field": "benes_total_cnt",
            "bene_age_lvl": "All",
            "value_published": "500",
            "value_number": 500.0,
        }
    )
    owner_rows = [*((*row, "O", "34") for row in CONTEXT_OWNERS), *SYSTEM_OWNERS]
    for enrollment, ccn, month in sorted({(enrollment, ccn, month) for _, month, enrollment, ccn, *_ in owner_rows}):
        rows["fct_enrollment_release"].append(
            {
                "enrollment_id": enrollment,
                "ccn": ccn,
                "enrollment_key": f"{enrollment}-{month}",
                "period_start": month,
                "period_end": date(month.year, month.month, calendar.monthrange(month.year, month.month)[1]),
            }
        )
    for number, (member, _, enrollment, _, owner, private_equity, owner_type, role) in enumerate(owner_rows):
        rows["fct_hospital_owner_release"].append(
            {
                "owner_row_key": f"owner-{number}",
                "member_sha256": member,
                "enrollment_id": enrollment,
                "associate_id_owner": owner,
                "type_owner": owner_type,
                "role_code": role,
                "private_equity_company_owner": private_equity,
                "reit_owner": None if private_equity is None else False,
                "flags_published": private_equity is not None,
            }
        )
    # The products of one hospital and period (ONC): the second row names no developer, product or certification ID.
    unnamed = {"developer_name": None, "chpl_id": None, "cehrt_id": None}
    period = (date(2021, 1, 1), date(2021, 12, 30))
    rows["fct_onc_ehr_product"] += [onc_product("990022", *period, "Vendor X", "30"), {**onc_product("990022", *period, "", "31"), **unnamed}]


def unpublished_rows(rows: Rows) -> None:
    """The gold rows whose latest period before a window hides or lacks its value: inpatient summaries, impact files, cost reports, surveys and WONDER."""
    for ccn, year, age, discharges, people, dual, _ in CONTEXT_INPATIENT:
        rows["fct_medicare_inpatient_provider"].append(
            {
                "ccn": ccn,
                "data_year": year,
                "release_year": year + 2,
                "member_sha256": f"mup-{year}",
                "provider_key": f"mup-{year}:{ccn}",
                "bene_avg_age": age,
                "tot_dschrgs": discharges,
                "tot_benes": people,
                "bene_dual_cnt": dual,
            }
        )
    for ccn, year, groups in (*((row[0], row[1], row[6]) for row in CONTEXT_INPATIENT), *CONTEXT_DRG_ONLY):
        files = {"ccn": ccn, "data_year": year, "release_year": year + 2, "member_sha256": f"drg-{year}"}
        for code, count in groups.items():
            rows["fct_medicare_inpatient_drg"].append({**files, "drg_key": f"drg-{year}:{ccn}:{code}", "drg_cd": code, "tot_dschrgs": count})
    for year, field, text in CONTEXT_IMPACT:
        rows["fct_ipps_impact_value"].append(
            {
                "member_sha256": f"impact-{year}",
                "sheet_name": "",
                "family": "impact",
                "rule_fiscal_year": year,
                "rule_stage": "final",
                "ccn": "990021",
                "field": field,
                "is_numeric_field": field != "urgeo",
                "value_text": text,
                "value_number": float(text) if text and text.isdigit() else None,
                "value_key": f"impact-{year}:{field}",
            }
        )
    for year, days, beds, control, depreciation in CONTEXT_REPORTS:
        rows["fct_cost_report"].append(
            {
                "rpt_rec_num": f"U{year}",
                "ccn": "990021",
                "provider_ccn_raw": "990021",
                "period_begin": date(year, 1, 1),
                "period_end": date(year, 12, 30),
                "file_fiscal_year": year,
                "fiscal_year": year,
                "reporting_days": days,
                "number_of_beds": beds,
                "type_of_control": control,
                "depreciation_cost": depreciation,
                "member_sha256": f"cost-U{year}",
            }
        )
    for end, *copies in CONTEXT_SURVEYS:
        for number, hours in enumerate(copies):
            key = f"occmix-990021-{end.year}-{number}"
            rows["fct_occupational_mix_survey"].append(
                {
                    "bronze_table": "occmix_fixture",
                    "member_sha256": key,
                    "sheet_name": "sheet",
                    "source_row_number": number,
                    "survey_row_key": key,
                    "rule_fiscal_years": [end.year],
                    "rule_stages": ["final"],
                    "is_deleted": False,
                    "ccn": "990021",
                    "survey_start_date": date(end.year - 1, 7, 1),
                    "survey_end_date": end,
                    "rnhr": hours,
                    "rows_for_provider_period": 2,
                }
            )
    for county, year, deaths in CONTEXT_WONDER:
        token = "Suppressed" if deaths is None else None
        rows["fct_wonder_county_deaths"].append(
            {
                "wonder_row_key": f"wonder-{county}-{year}",
                "wonder_database": "Underlying Cause of Death by Single Race",
                "county_fips": county,
                "data_year": year,
                "deaths": deaths,
                "deaths_token": token,
                "population": 1000.0,
                "crude_rate": deaths,
                "crude_rate_token": token,
            }
        )


def tie_rows(rows: Rows) -> None:
    """The gold rows of the row-choice ties of hospital 990020: two ONC performance periods with the same end, two influenza-vaccination windows (C154) with
    the same end and two different PLACES values of one edition (held in silver: no value, value_hold_reason). The row that the as-of rule names is inserted
    after the other, so a model that keeps the first row of a tie finds a different one from the rule."""
    rows["fct_pos_snapshot"].append(snapshot(TIE_CCN, date(TIE_YEAR - 1, 12, 31), state_code="GA", zip_code="30001", county_fips=TIE_COUNTY))
    rows["fct_onc_ehr_product"] += [
        onc_product(TIE_CCN, date(TIE_YEAR - 1, 1, 1), date(TIE_YEAR - 1, 6, 30), "Vendor X", "20"),
        onc_product(TIE_CCN, date(TIE_YEAR - 1, 4, 1), date(TIE_YEAR - 1, 6, 30), "Vendor Y", "21"),
    ]
    rows["fct_timely_effective_care_window"] += [
        care_window(TIE_CCN, "IMM_3", (date(TIE_YEAR - 2, 10, 1), date(TIE_YEAR - 1, 3, 31)), "70", date(TIE_YEAR - 1, 7, 31)),
        care_window(TIE_CCN, "IMM_3", (date(TIE_YEAR - 1, 1, 1), date(TIE_YEAR - 1, 3, 31)), "75", date(TIE_YEAR - 1, 7, 31)),
    ]
    for key, value in (("b", 10.0), ("a", 12.0)):
        rows["fct_places_county_value"].append(
            {
                "edition": "2022",
                "measureid": "DIABETES",
                "datavaluetypeid": "AgeAdjPrv",
                "data_value_published": str(value),
                "data_year": TIE_YEAR - 1,
                "county_fips": TIE_COUNTY,
                "data_value": None,
                "value_hold_reason": "held_in_staging",
                "is_all_states": True,
                "places_row_key": f"{TIE_COUNTY}-{TIE_YEAR - 1}-{key}",
                "member_sha256": "places",
            }
        )


def places_row(county: str, data_year: int, value: float) -> dict[str, Any]:
    """One PLACES C203 county value."""
    return {
        "edition": "2022",
        "measureid": "DIABETES",
        "datavaluetypeid": "AgeAdjPrv",
        "data_value_published": str(value),
        "data_year": data_year,
        "county_fips": county,
        "data_value": value,
        "is_all_states": True,
        "places_row_key": f"{county}-{data_year}",
        "member_sha256": "places",
    }


def ended_county_rows(rows: Rows) -> None:
    """Add the hospitals whose county code ended, the county dimension and different PLACES values for an ended county and for its successor."""
    for code, ended, successors in ENDED_COUNTIES:
        rows["dim_county"].append(
            {"county_sk": code, "county_fips": code, "is_retired": True, "retired_effective_date": ended, "successor_county_fips": successors}
        )
        rows["fct_places_county_value"].append(places_row(code, 2020, ENDED_PLACES_VALUE))
        for successor in (successors or "").split(";"):
            if successor:
                rows["dim_county"].append({"county_sk": successor, "county_fips": successor})
                rows["fct_places_county_value"].append(places_row(successor, 2020, SUCCESSOR_PLACES_VALUE))
    rows["dim_county"] += [{"county_sk": code, "county_fips": code} for code in ("01001", "09001", "12001", "48001", TIE_COUNTY)]
    for ccn, (_, snapshots, county, zip_code) in ENDED_HOSPITALS.items():
        for year in snapshots:
            rows["fct_pos_snapshot"].append(snapshot(ccn, date(year, 12, 31), state_code="VA", zip_code=zip_code, county_fips=county))
    rows["bridge_zip_county"].append(
        {
            "quarter_label": "2021Q1",
            "quarter_start_date": date(2021, 1, 1),
            "quarter_end_date": date(2021, 3, 31),
            "zip_code": "24901",
            "county_fips": "51901",
            "county_scope": "county",
            "usps_state": "VA",
            "res_ratio": 1.0,
            "tot_ratio": 1.0,
            "hud_row_key": "va-24901-51901-2021q1",
            "is_connecticut": False,
        }
    )


def gold_rows(version: int = 1) -> Rows:
    """The gold rows of one fixture version (1 or 2)."""
    rows: Rows = {name: [] for name in TABLES}
    hospitals: dict[str, list[int]] = {
        "990001": [2022, 2023, 2024],
        "990002": [2023],
        "990003": [2023],
        "990004": [2022, 2023],
        "990005": [2022],
        # A hospital with a window before the reviewed first_window_year (2017: history only), one on it (2018) and one after it (2019).
        "990007": [2017, 2018, 2019],
        **{ccn: list(years) for ccn, years in DERIVED_WINDOWS.items()},
        TIE_CCN: [TIE_YEAR],
        **{ccn: list(CONTEXT_YEARS) for ccn in CONTEXT_HOSPITALS},
        **{ccn: list(entry[0]) for ccn, entry in ENDED_HOSPITALS.items()},
    }
    if version == 2:
        hospitals["990006"] = [2023, 2024]
        del hospitals["990003"]
    for ccn, years in hospitals.items():
        for year in years:
            rows["fct_hai_hospital_window"] += window(ccn, year, version)
    # Own snapshots: one per year end for 990001, so every window has its own.
    for year in (2021, 2022, 2023):
        rows["fct_pos_snapshot"].append(snapshot("990001", date(year, 12, 31), bed_count=100 + year - 2021 + (10 if version == 2 else 0)))
    # 990002: only a later snapshot (ends inside its 2023 window) with another state, county, ZIP and classification.
    rows["fct_pos_snapshot"].append(
        snapshot("990002", date(2023, 12, 31), state_code="TX", zip_code="75001", county_fips="48001", provider_subtype_code="02", control_type_code="05")
    )
    # 990004: Connecticut, complete own snapshots, and a HUD planning region for its ZIP.
    for year in (2021, 2022):
        rows["fct_pos_snapshot"].append(snapshot("990004", date(year, 12, 31), state_code="CT", zip_code="06001", county_fips="09001"))
    rows["bridge_zip_county"].append(
        {
            "quarter_label": "2021Q1",
            "quarter_start_date": date(2021, 1, 1),
            "quarter_end_date": date(2021, 3, 31),
            "zip_code": "06001",
            "county_fips": "09110",
            "county_scope": "connecticut",
            "usps_state": "CT",
            "res_ratio": 1.0,
            "tot_ratio": 1.0,
            "hud_row_key": "ct-06001-09110-2021q1",
            "is_connecticut": True,
        }
    )
    # 990005: the own snapshot has no ZIP and no bed count (400 registered nurses on no beds is missing, not infinite); only a later snapshot gives a ZIP.
    rows["fct_pos_snapshot"].append(
        snapshot("990005", date(2021, 12, 31), state_code="FL", zip_code=None, county_fips="12001", bed_count=None, operating_room_count=3, rn_count=400.0)
    )
    rows["fct_pos_snapshot"].append(snapshot("990005", date(2023, 6, 30), state_code="FL", zip_code="33101", county_fips="12001"))
    # 990003: enrollment only; the row starts before the window and ends inside it.
    if version == 1:
        rows["fct_enrollment_release"].append(
            {
                "enrollment_id": "I20000000000001",
                "state": "GA",
                "zip_code": "30301",
                "ccn": "990003",
                "period_start": date(2022, 6, 1),
                "period_end": date(2023, 6, 1),
                "enrollment_key": "990003-e1",
                "release_id": "r1",
            }
        )
    # C154 (influenza vaccination of healthcare personnel): the old ID for the 2016-17 and 2017-18 seasons, IMM_3 from the 2018-19 season. The 2018 window
    # takes the 2016-17 season, the 2019 window the 2017-18 season. The 2018-19 season ends after the 2019 window starts, and a period that ends on the start
    # (the 99 row) is not before it: neither is used for that window.
    rows["fct_timely_effective_care_window"] += [
        care_window("990007", "IMM_3_OP_27_FAC_ADHPCT", (date(2016, 10, 1), date(2017, 3, 31)), "80", date(2018, 7, 31)),
        care_window("990007", "IMM_3_OP_27_FAC_ADHPCT", (date(2017, 10, 1), date(2018, 3, 31)), "84", date(2019, 3, 4)),
        care_window("990007", "IMM_3_OP_27_FAC_ADHPCT", (date(2018, 7, 1), date(2019, 1, 1)), "99", date(2019, 3, 4)),
        care_window("990007", "IMM_3", (date(2018, 10, 1), date(2019, 3, 31)), "90", date(2019, 10, 31)),
    ]
    # C141 (emergency department volume) and C167 (SM_7, the maternal morbidity structural measure) are read as categories. 990001 reports Yes for the last
    # quarter of 2021, Not Applicable for 2022 and Not Available for 2023; 990002 reports No for 2022.
    rows["fct_timely_effective_care_window"].append(care_window("990001", "EDV", (date(2021, 1, 1), date(2021, 12, 31)), "Very High", date(2022, 7, 6)))
    not_applicable = "Not Applicable (our hospital does not provide inpatient labor/delivery care)"
    rows["fct_maternal_health_window"] += [
        care_window("990001", "SM_7", (date(2021, 10, 1), date(2021, 12, 31)), "Yes", date(2022, 7, 6)),
        care_window("990001", "SM_7", (date(2022, 1, 1), date(2022, 12, 31)), not_applicable, date(2023, 7, 6)),
        care_window("990001", "SM_7", (date(2023, 1, 1), date(2023, 12, 31)), "Not Available", date(2024, 7, 6)),
        care_window("990002", "SM_7", (date(2022, 1, 1), date(2022, 12, 31)), "No", date(2023, 7, 6)),
    ]
    # Care Compare overall rating (C284): one release before the 2022 window, one dated on its start.
    for released, rating in ((date(2021, 6, 1), 4), (date(2022, 1, 1), 5)):
        rows["fct_hgi_release"].append(
            {
                "ccn": "990001",
                "release_date": released,
                "overall_rating": rating,
                "overall_rating_text": str(rating),
                "release_file_count": 1,
                "release_key": f"990001-{released.isoformat()}",
                "member_sha256": f"hgi-{released.isoformat()}",
                "is_label_held": False,
            }
        )
    # Cost report (C001 beds with 8 decimals, C002 type of control as a code): one report ends the day before 2022, one on the window start of 2022.
    for number, ending, beds in (("R1", date(2021, 12, 31), 120.12345678), ("R2", date(2022, 1, 1), 999.0)):
        rows["fct_cost_report"].append(
            {
                "rpt_rec_num": number,
                "ccn": "990001",
                "provider_ccn_raw": "990001",
                "period_begin": date(ending.year - 1, ending.month, min(ending.day, 28)),
                "period_end": ending,
                "file_fiscal_year": ending.year,
                "fiscal_year": ending.year,
                "reporting_days": 365,
                "number_of_beds": beds,
                "type_of_control": "2",
                "provider_type": "1",
                "member_sha256": f"cost-{number}",
            }
        )
    rows["fct_cost_report"] += [domain_report(number, year, denominator, numerator) for number, _, year, denominator, numerator in DOMAIN_CASES]
    rows["fct_cost_report"] += [domain_report(number, 2022, 10000.0, 5000.0, overrides=amounts) for number, _, amounts in BOUND_CASES]
    # ONC (C071 to C074).
    rows["fct_onc_ehr_product"].append(
        {
            "ccn": "990001",
            "facility_id": "F1",
            "meets_criteria_for_promoting_interoperability_of_ehrs": True,
            "start_date": date(2021, 1, 1),
            "end_date": date(2021, 12, 30),
            "program_year": 2021,
            "cehrt_id": "CEHRT1",
            "chpl_id": "CHP1",
            "product_database_id": "P1",
            "developer_name": "Vendor A",
            "linkage_key": "onc-1",
            "member_sha256": "onc-1",
        }
    )
    # County measures (PLACES C203) and county context (ACS C175, RUCA by ZIP): the counties of every scenario, two data years.
    for county in ("01001", "48001", "09001", "09110", "12001"):
        for data_year, value in ((2020, 9.5), (2022, 11.25)):
            rows["fct_places_county_value"].append(places_row(county, data_year, value))
        rows["fct_acs_county_value"].append(
            {
                "bronze_table": "acs_s1701",
                "vintage": "2020",
                "concept_id": "S1701_C01_001E",
                "column_name": "S1701_C01_001E",
                "county_fips": county,
                "value_published": "12.5",
                "value_number": 12.5,
                "acs_value_key": f"acs-{county}",
                "member_sha256": "acs",
            }
        )
    for zip_code in ("35005", "33101", "75001", "06001"):
        rows["fct_ruca_code"].append(
            {
                "vintage": "2020",
                "geography_type": "zip",
                "geography_id": zip_code,
                "primary_ruca": "1",
                "secondary_ruca": "1.1",
                "ruca_row_key": f"ruca-{zip_code}",
                "member_sha256": "ruca",
            }
        )
    for vintage in ("2010", "2020"):
        for county, neighbor, isolated in (("01001", "01003", False), ("01003", "01001", False), ("01005", "01005", True)):
            rows["bridge_county_neighbor"].append(
                {
                    "member_sha256": "adjacency-" + vintage,
                    "source_row_number": len(rows["bridge_county_neighbor"]) + 1,
                    "vintage": vintage,
                    "county_fips": county,
                    "neighbor_fips": neighbor,
                    "shared_border_length_m": None if isolated else 12.5 * version,
                    "edge_key": f"{vintage}:{county}:{neighbor}",
                    "is_self_link": county == neighbor,
                    "is_isolated": isolated,
                    "is_connecticut": False,
                }
            )
    derived_rows(rows)
    tie_rows(rows)
    context_rows(rows)
    unpublished_rows(rows)
    report_length_rows(rows)
    source_date_rows(rows)
    ended_county_rows(rows)
    for measure in ("PSI_90", "PSI_13"):
        for year in range(2020, 2025):
            rows["fct_complications_deaths_window"].append(
                {
                    "entity_id": "990001",
                    "measure_id": measure,
                    "published_measure_id": measure,
                    "window_start": date(year, 1, 1),
                    "window_end": date(year, 12, 31),
                    "score": str(year - 2019.5),
                    "release_date": date(2026, 1, 15),
                    "window_key": f"psi:{measure}:{year}",
                }
            )
        for year in (2022, 2023, 2024):
            rows["fct_complications_deaths_window"].append(
                {
                    "entity_id": "990001",
                    "measure_id": measure,
                    "published_measure_id": measure,
                    "window_start": date(year - 1, 1, 1),
                    "window_end": date(year, 1, 1),
                    "score": "999",
                    "release_date": date(2026, 1, 15),
                    "window_key": f"psi-boundary:{measure}:{year}",
                }
            )
        rows["fct_complications_deaths_window"].append(
            {
                "entity_id": "990004",
                "measure_id": measure,
                "published_measure_id": measure,
                "window_start": date(2020, 1, 1),
                "window_end": date(2020, 12, 31),
                "score": "2.75",
                "release_date": date(2026, 1, 15),
                "window_key": f"psi-gap:{measure}",
            }
        )
        rows["fct_complications_deaths_window"].append(
            {
                "entity_id": "990002",
                "measure_id": measure,
                "published_measure_id": measure,
                "window_start": date(2023, 1, 1),
                "window_end": date(2023, 12, 31),
                "score": "999",
                "release_date": date(2026, 1, 15),
                "window_key": f"psi-future:{measure}",
            }
        )
        rows["fct_validation_window_hold"].append(
            {
                "entity_id": "990005",
                "measure_id": measure,
                "window_start": date(2021, 1, 1),
                "window_end": date(2021, 12, 31),
                "hold_reason": "synthetic hold",
                "row_count": 1,
            }
        )
    # 990003 has no PSI window, only two rows of each renamed ID for one window ending before its window 2023: silver holds them under the published ID.
    for published in ("PSI_90_SAFETY", "PSI_13_POST_SEPSIS"):
        rows["fct_validation_window_hold"].append(
            {
                "bronze_table": "cms_cc_complications_and_deaths_hospital",
                "entity_id": "990003",
                "measure_id": published,
                "window_start": date(2021, 1, 1),
                "window_end": date(2021, 12, 31),
                "hold_reason": "repeated_in_file",
                "row_count": 2,
            }
        )
    # The renamed unplanned-visits ID OP-32 is held the same way, for a window inside the spine window: OP_32 has no row of its own there.
    rows["fct_validation_window_hold"].append(
        {
            "bronze_table": "cms_cc_unplanned_hospital_visits_hospital",
            "entity_id": "990003",
            "measure_id": "OP-32",
            "window_start": date(2023, 1, 1),
            "window_end": date(2023, 12, 31),
            "hold_reason": "repeated_in_file",
            "row_count": 2,
        }
    )
    rows["fct_hac_program_year"].append(
        {
            "ccn": "990001",
            "fiscal_year": 2025,
            "payment_reduction_published": "Yes",
            "is_payment_reduced": True,
            "total_hac_score": "7.0",
            "total_hac_score_number": 7.0,
            "hai_measures_start_date": date(2022, 1, 1),
            "hai_measures_end_date": date(2023, 12, 31),
            "release_date": date(2026, 1, 15),
        }
    )
    return rows


TABLES = (
    "bridge_county_neighbor",
    "dim_release",
    "fct_hhs_capacity_week",
    "fct_complications_deaths_window",
    "fct_hac_program_year",
    "fct_validation_window_hold",
    "fct_hai_hospital_window",
    "fct_pos_snapshot",
    "bridge_zip_county",
    "dim_county",
    "fct_enrollment_release",
    "fct_hgi_release",
    "fct_timely_effective_care_window",
    "fct_maternal_health_window",
    "fct_cost_report",
    "fct_onc_ehr_product",
    "fct_places_county_value",
    "fct_acs_county_value",
    "fct_ruca_code",
    "fct_cmi_observation",
    "fct_ownership_change",
    "fct_svi_county_value",
    "fct_rucc_county",
    "fct_occupational_mix_survey",
    "fct_hpsa_component",
    "fct_mua_component",
    "fct_saipe_county_estimate",
    "fct_sahie_county_value",
    "fct_gv_county_value",
    "fct_hospital_owner_release",
    "fct_medicare_inpatient_provider",
    "fct_medicare_inpatient_drg",
    "fct_ipps_impact_value",
    "fct_wonder_county_deaths",
)


def insert(connection: Any, table: str, rows: list[dict[str, Any]]) -> None:
    """Insert rows by column name; columns a row does not give stay null. A name the table lacks is an error."""
    if not rows:
        return
    names = [
        row[0]
        for row in connection.execute("select column_name from information_schema.columns where table_schema = 'main' and table_name = ?", [table]).fetchall()
    ]
    for row in rows:
        unknown = sorted(set(row) - set(names))
        if unknown:
            raise ValueError(f"{table} has no column {unknown[0]}")
    listed = sorted({name for row in rows for name in row})
    quoted = ", ".join(f'"{name}"' for name in listed)
    marks = ", ".join("?" for _ in listed)
    connection.executemany(INSERT_SQL.format(table=table, names=quoted, marks=marks), [[row.get(name) for name in listed] for row in rows])


def sha256_file(path: Path) -> str:
    """SHA-256 of a file."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_input(shell: Path, folder: Path, run: str, mode: str, version: int, contract_tables: Sequence[str]) -> dict[str, Any]:
    """Fill the gold facts, write every named table as Parquet with the manifest, and the pin. Returns the pin record."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect(str(shell))
    try:
        for table, rows in gold_rows(version).items():
            insert(connection, table, rows)
        input_folder = folder / "gold_input"
        input_folder.mkdir(parents=True)
        existing = {row[0] for row in connection.execute("select table_name from information_schema.tables where table_schema = 'main'").fetchall()}
        files = {}
        snapshot_set = {}
        for index, name in enumerate(sorted(contract_tables)):
            target = input_folder / name
            target.mkdir()
            if name not in existing:
                connection.execute(PLACEHOLDER_SQL.format(table=name))
            connection.execute(COPY_SQL.format(table=name, path=target / "part-00000.parquet"))
            files[f"{name}/part-00000.parquet"] = sha256_file(target / "part-00000.parquet")
            snapshot_set[name] = SNAPSHOT_BASE + index + 1
    finally:
        connection.close()
    pin = {
        "schema": 1,
        "run_id": run,
        "mode": mode,
        "namespace": "gold_e2e" if mode == "publish_fixture" else "gold",
        "source_run_id": GOLD_RUN,
        "snapshot_set": snapshot_set,
    }
    pin_text = json.dumps(pin, indent=2, sort_keys=True) + "\n"
    (folder / "gold_pins.json").write_text(pin_text)
    manifest = {
        "schema": 1,
        "run_id": run,
        "mode": mode,
        "namespace": pin["namespace"],
        "pins_sha256": hashlib.sha256(pin_text.encode()).hexdigest(),
        "snapshot_set": snapshot_set,
        "files": files,
    }
    (input_folder / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return pin


def main(argv: Sequence[str] | None = None) -> int:
    """The worker entry: ``make-input`` with the shell database, the run folder, the run ID, the mode, the version and the gold table names."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    if len(arguments) < 6 or arguments[0] != "make-input":
        sys.stderr.write("usage: make-input <shell.duckdb> <folder> <run ID> <mode> <version> <table>...\n")
        return 2
    pin = make_input(Path(arguments[1]), Path(arguments[2]), arguments[3], arguments[4], int(arguments[5]), arguments[6:])
    sys.stdout.write(json.dumps({"tables": len(pin["snapshot_set"])}) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
