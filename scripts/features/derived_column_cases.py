"""Hospital-window, derived column, county context and owner checks on a real features build of the synthetic fixture, called by the feature store build runner.

    .venv/bin/python -m scripts.features.derived_column_cases <run folder> [--output <report.json>]

The run folder is one that ``features_build`` filled from the fixture rows of ``feature_fixture`` (hospitals 990009 to 990012 and 990017 and the rows
``derived_rows`` writes, and the hospitals and rows of ``context_rows`` and ``unpublished_rows``). The expected value of every column in every case is worked
out below from the fixture numbers and the arithmetic of design 2.5, 2.6, 2.10 and 2.11, not from the models: a model that ignores the window start, fills a
gap year, drops the true zero of C069 or logs a value that is not above 0 fails here. The build itself runs the dbt tests ``assert_spine_pos_derived_fields``,
``assert_spine_cmi_derived_fields``, ``assert_hospital_derived_fields``, ``assert_care_compare_derived_fields``, ``assert_county_derived_fields`` and
``assert_chow_zero_only_inside_register``; these cases add the exact numbers.
"""

from __future__ import annotations

import argparse
import importlib
import json
import math
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from scripts.features import feature_fixture

CCN = feature_fixture.DERIVED_CCN
GAP = feature_fixture.GAP_CCN
NEGATIVE = feature_fixture.NEGATIVE_CCN
CONFLICT = feature_fixture.CONFLICT_CCN
NEAR = feature_fixture.NEAR_CCN
# The wide hospital-window columns by spine key: (ORs per 100 beds, log beds, ownership class, log CMI cases, CMI change, RNs per bed); None is a null.
# 990009 has 400 nurses on 200 beds (2.0), 50 nurses on 0 beds (null: no beds) and 0 nurses on 150 beds (null: an RN count of 0 is missing, while the
# 0 operating rooms of the same row stay 0). 990005 has 400 nurses and no bed count (null). 990001 has no nurse count at all (null).
WINDOW = {
    f"{CCN}:2022": (5.0, math.log(200), "for_profit", math.log(1000.0), None, 2.0),
    f"{CCN}:2023": (None, None, "nonprofit", None, 1.8 - 1.5, None),
    f"{CCN}:2024": (0.0, math.log(150), "government", None, None, None),
}
# RNs per bed of the windows that only prove a null: 990005 (nurses and no bed count) and 990001 (a bed count and no nurse count).
RN_NULLS = ("990005:2022", "990001:2022")
# The derived hospital columns by spine key and column name. Report values: 990009 has FY2020 (denominator 20000, share 500), FY2021 (10000, 2000) and FY2022
# (denominator 0); 990010 has FY2019 (10000, 1000) and FY2022 (10000, 3000); 990011 has FY2022 (-5, 100). C038 is the denominator, C057 is 1, C054 and C045 are
# the share, C040 is 10000 over the denominator and C028 is 10 over the denominator per 365 days.
CHANGE_2022 = {
    "c054": 2000 / 10000 - 500 / 20000,
    "c045": 2000 / 10000 - 500 / 20000,
    "c040": 10000 / 10000 - 10000 / 20000,
    "c028": 10 * 365 / 10000 - 10 * 365 / 20000,
}
HOSPITAL: dict[str, dict[str, float | None]] = {
    f"{CCN}:2022": {"c038__value_log": math.log(10000), "c057__value_log": 0.0, **{f"{key}__value_change": value for key, value in CHANGE_2022.items()}},
    f"{CCN}:2023": {"c038__value_log": None, "c057__value_log": None, **{f"{key}__value_change": None for key in CHANGE_2022}},
    f"{CCN}:2024": {"c038__value_log": None, "c057__value_log": None, **{f"{key}__value_change": None for key in CHANGE_2022}},
    f"{GAP}:2022": {"c038__value_log": math.log(10000), "c057__value_log": 0.0, **{f"{key}__value_change": None for key in CHANGE_2022}},
    f"{GAP}:2023": {"c038__value_log": math.log(10000), "c057__value_log": 0.0, **{f"{key}__value_change": None for key in CHANGE_2022}},
    f"{NEGATIVE}:2023": {"c038__value_log": None, "c057__value_log": None, **{f"{key}__value_change": None for key in CHANGE_2022}},
    # The reports of 2021 disagree on the shares (C045, C054) and agree on occupancy and FTE (C040, C028), which do not read the numerator.
    f"{CONFLICT}:2023": {
        "c038__value_log": math.log(10000),
        "c057__value_log": 0.0,
        "c054__value_change": None,
        "c045__value_change": None,
        "c040__value_change": 0.0,
        "c028__value_change": 0.0,
    },
    # The two reports of 2022 have different fractions for every one of the four values; the shares (C045, C054) of both round to 0.9999999999.
    f"{NEAR}:2023": {"c038__value_log": None, "c057__value_log": 0.0, **{f"{key}__value_change": None for key in CHANGE_2022}},
}
# The occupational-mix survey change of RN hours: no earlier survey for 2022, then 11.5 minus 10.0 for the next two windows.
RNHR_CHANGE = {f"{CCN}:2022": None, f"{CCN}:2023": 1.5, f"{CCN}:2024": 1.5}
# Care Compare: minutes 120, 0 and -3 give a log, null and null; the volume Low, Medium and Not Available gives 1, 2 and null; 990001 reports Very High (4).
CARE = {
    f"{CCN}:2022": (math.log(120), 1.0),
    f"{CCN}:2023": (None, 2.0),
    f"{CCN}:2024": (None, None),
    "990001:2022": (None, 4.0),
}
# County context density of the latest SVI edition before the window start: the window 2022 has none (2021 has a population and no area, and 2020 does not stand
# in), the window 2023 pairs 2022 and the window 2024 pairs 2023, whose area is zero; hospital 990005 (county 12001) has no area in its latest edition. Hospital
# 990004 has a population of its county and an area of its planning region, which are no pair. County
# measures ordinal of the code 3 (990009) and of the code 0 (990005).
DENSITY = {f"{CCN}:2022": None, f"{CCN}:2023": math.log(600), f"{CCN}:2024": None, "990005:2022": None, "990020:2023": None, "990004:2022": None}
# The parts of the density by spine key and field: (value, period end, status). A field that the latest edition does not hold has no value.
SVI_PARTS = {
    (f"{CCN}:2022", "area_sqmi"): (None, None, "not_in_source"),
    (f"{CCN}:2022", "e_totpop"): (55000.0, date(2021, 12, 31), "aligned"),
    (f"{CCN}:2023", "area_sqmi"): (100.0, date(2022, 12, 31), "aligned"),
    ("990004:2022", "area_sqmi"): (100.0, date(2021, 12, 31), "aligned"),
    ("990004:2022", "e_totpop"): (55000.0, date(2021, 12, 31), "aligned"),
    ("990020:2023", "area_sqmi"): (None, None, "not_in_source"),
    ("990020:2023", "e_totpop"): (None, None, "not_in_source"),
}
SVI_PARTS_SQL = (
    "select spine_key, field, value_number, period_end, alignment_status from int_spine_county_context "
    "where measure_source = 'svi' and measure_control = 'C191' and field in ('area_sqmi', 'e_totpop')"
)
RUCC = {f"{CCN}:2022": 3.0, f"{CCN}:2023": 3.0, f"{CCN}:2024": 3.0, "990005:2022": None}
# C069 and its flag: the register covers events from 2016-01-01 (the reviewed date of register_coverage), whatever the earliest event of the data is, so every
# window of the spine has a count; 990009 has two events in 2022 (one 366 days before the start of 2024), one on the start of 2024 and one exactly 12 months
# before it, which counts.
CHOW = {
    f"{CCN}:2022": (0.0, 0.0),
    f"{CCN}:2023": (2.0, 1.0),
    f"{CCN}:2024": (1.0, 1.0),
    "990001:2022": (0.0, 0.0),
    "990001:2023": (0.0, 0.0),
    "990001:2024": (0.0, 0.0),
    "990007:2018": (0.0, 0.0),
    "990002:2023": (0.0, 0.0),
}
# Shortage designations by source and spine key: (count in force, highest score, note, status). A designation in force that was updated on or after the start
# takes the score away and leaves the count, and so does one without an update date or without a score; one that is no longer in force does not. A
# designation without a designation date holds both.
UPDATED = "updated_on_or_after_start"
UNDATED = "update_date_not_published"
NO_SCORE = "score_not_published"
PUBLISHED = "score_as_published_at_capture"
SHORTAGE = {
    ("hpsa", "990021:2022"): (2.0, None, UPDATED, "aligned"),
    ("hpsa", "990021:2024"): (2.0, None, UPDATED, "aligned"),
    ("hpsa", "990022:2023"): (1.0, None, UPDATED, "aligned"),
    ("hpsa", "990022:2024"): (1.0, 15.0, PUBLISHED, "aligned"),
    ("hpsa", "990023:2023"): (None, None, None, "held_in_staging"),
    ("hpsa", "990024:2023"): (1.0, None, UNDATED, "aligned"),
    ("hpsa", "990025:2023"): (2.0, None, NO_SCORE, "aligned"),
    ("mua", "990025:2023"): (2.0, None, NO_SCORE, "aligned"),
    ("mua", "990021:2022"): (1.0, None, UPDATED, "aligned"),
    ("mua", "990024:2023"): (1.0, None, UNDATED, "aligned"),
    ("mua", "990021:2023"): (1.0, 40.0, PUBLISHED, "aligned"),
    ("mua", "990022:2023"): (0.0, None, "none_in_force", "aligned"),
    ("mua", "990023:2023"): (None, None, None, "held_in_staging"),
}
SHORTAGE_CONTROLS = {"hpsa": ("C249", "C250"), "mua": ("C251", "C251")}
# County values of SAIPE, SAHIE and geographic variation by spine key: (value, period end, status). Every county lacks 2021, so the window 2022 reads 2020.
# The rows of 2022 hold planning regions and the new Alaska code: the old codes have no value from the window 2023 on, and a hospital with a planning region
# (990004) reads the region. The row of 2022 of 990022 has a missing mark: it gives no number, and 2020 does not stand in for it.
# Geographic variation holds the old Alaska code (990025) in 2022 with another field only: this field has no value there either. The code has a value again in
# 2023. That later year does not change the reason of the window 2023: the county has a period before the start (2020), so the reason is not_in_source.
COUNTY_VALUES = {
    "990021:2022": (40.0, date(2020, 12, 31), "aligned"),
    "990021:2023": (60.0, date(2022, 12, 31), "aligned"),
    "990022:2022": (41.0, date(2020, 12, 31), "aligned"),
    "990022:2023": (None, date(2022, 12, 31), "aligned"),
    "990004:2022": (43.0, date(2020, 12, 31), "aligned"),
    "990004:2023": (62.0, date(2022, 12, 31), "aligned"),
    "990024:2022": (44.0, date(2020, 12, 31), "aligned"),
    "990024:2023": (None, None, "not_in_source"),
    "990024:2024": (None, None, "not_in_source"),
    "990025:2022": (45.0, date(2020, 12, 31), "aligned"),
    "990025:2023": (None, None, "not_in_source"),
    "990025:2024": (70.0, date(2023, 12, 31), "aligned"),
    "990026:2022": (None, None, "no_period_before_start"),
    "990026:2023": (64.0, date(2022, 12, 31), "aligned"),
}
COUNTY_SOURCES = (
    ("int_spine_county_context", "saipe", "C201", "median_household_income", "."),
    ("int_spine_county_context", "sahie", "C202", "pctui", "."),
    ("int_spine_county_measures", "geographic_variation", "C253", "bene_dual_pct", "*"),
)
# WONDER by spine key: (deaths, deaths token, period end). 28001 has 15 deaths in 2020 and a suppressed 2021, 28003 the reverse; no token stays behind.
WONDER = {
    "990021:2022": (None, "Suppressed", date(2021, 12, 31)),
    "990022:2022": (17.0, None, date(2021, 12, 31)),
}
# Hospital measures by spine key, source, control and field: (code, number, note, period end). The sepsis share (C117) needs the count of each of the DRGs 870,
# 871 and 872: 50 of 200 discharges for 990022, whose year 2023 has no DRG file at all. The latest period wins with or without a value: no older one stands in.
HIDDEN = "not_published"
GROUPS = "case_group_not_published"
UNPUBLISHED: dict[tuple[str, str, str, str], tuple[str | None, float | None, str | None, date]] = {
    ("990021:2022", "medicare_inpatient", "C117", "tot_dschrgs"): (None, None, GROUPS, date(2021, 12, 31)),
    ("990021:2023", "medicare_inpatient", "C117", "tot_dschrgs"): (None, None, GROUPS, date(2022, 12, 31)),
    ("990022:2022", "medicare_inpatient", "C117", "tot_dschrgs"): (None, 0.25, None, date(2021, 12, 31)),
    ("990022:2024", "medicare_inpatient", "C117", "tot_dschrgs"): (None, 0.25, None, date(2021, 12, 31)),
    # The colon (C087.01) and hysterectomy (C087.02) volumes: the sum of the published rows of the latest data year with a DRG file. No row, or a hospital that
    # the year does not list, gives no value: neither 0 nor the volume of an older year.
    ("990021:2022", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 26.0, None, date(2021, 12, 31)),
    ("990021:2023", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 70.0, None, date(2022, 12, 31)),
    ("990021:2024", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 70.0, None, date(2022, 12, 31)),
    ("990022:2022", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, None, GROUPS, date(2021, 12, 31)),
    ("990021:2022", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, None, GROUPS, date(2021, 12, 31)),
    ("990021:2023", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, 21.0, None, date(2022, 12, 31)),
    ("990022:2022", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, 30.0, None, date(2021, 12, 31)),
    ("990022:2023", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, None, GROUPS, date(2022, 12, 31)),
    ("990022:2024", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, None, GROUPS, date(2022, 12, 31)),
    # 990025 has published rows of 2022 and no provider summary; 990007 has rows of 2016 and 2017, and no hospital has a summary of 2017.
    ("990025:2022", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, None, GROUPS, date(2021, 12, 31)),
    ("990025:2023", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 25.0, None, date(2022, 12, 31)),
    ("990025:2023", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, 16.0, None, date(2022, 12, 31)),
    ("990025:2024", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 25.0, None, date(2022, 12, 31)),
    ("990007:2018", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 18.0, None, date(2017, 12, 31)),
    ("990007:2018", "medicare_inpatient", "C087.02", "tot_dschrgs"): (None, None, GROUPS, date(2017, 12, 31)),
    ("990007:2019", "medicare_inpatient", "C087.01", "tot_dschrgs"): (None, 18.0, None, date(2017, 12, 31)),
    ("990021:2022", "medicare_inpatient", "C077", "bene_avg_age"): (None, None, HIDDEN, date(2021, 12, 31)),
    ("990021:2023", "medicare_inpatient", "C077", "bene_avg_age"): (None, 72.0, None, date(2022, 12, 31)),
    ("990021:2022", "medicare_inpatient", "C083", "bene_dual_cnt"): (None, None, HIDDEN, date(2021, 12, 31)),
    ("990021:2023", "medicare_inpatient", "C083", "bene_dual_cnt"): (None, None, "denominator_not_positive", date(2022, 12, 31)),
    ("990021:2022", "ipps_impact", "C001", "beds"): (None, None, HIDDEN, date(2021, 9, 30)),
    ("990021:2023", "ipps_impact", "C001", "beds"): (None, 130.0, None, date(2022, 9, 30)),
    ("990021:2022", "ipps_impact", "C040", "average_daily_census"): (None, None, "denominator_not_positive", date(2021, 9, 30)),
    ("990021:2023", "ipps_impact", "C040", "average_daily_census"): (None, None, HIDDEN, date(2022, 9, 30)),
    ("990021:2022", "ipps_impact", "C021", "urgeo"): (None, None, HIDDEN, date(2021, 9, 30)),
    ("990021:2023", "ipps_impact", "C021", "urgeo"): ("RURAL", None, None, date(2022, 9, 30)),
    ("990021:2022", "cost_report", "C001", "value"): (None, None, HIDDEN, date(2021, 12, 30)),
    ("990021:2023", "cost_report", "C001", "value"): (None, 110.0, None, date(2022, 12, 30)),
    ("990021:2022", "cost_report", "C002", "value"): (None, None, HIDDEN, date(2021, 12, 30)),
    ("990021:2023", "cost_report", "C002", "value"): ("4", None, None, date(2022, 12, 30)),
    # A yearly amount: blank in a report without days, 200 in 73 days, and an amount in a report without days.
    ("990021:2022", "cost_report", "C058", "value"): (None, None, HIDDEN, date(2021, 12, 30)),
    ("990021:2023", "cost_report", "C058", "value"): (None, 1000.0, None, date(2022, 12, 30)),
    ("990021:2024", "cost_report", "C058", "value"): (None, None, "no_reporting_days", date(2023, 12, 30)),
    ("990021:2022", "occupational_mix", "C030", "rnhr"): (None, 9.0, None, date(2021, 6, 30)),
    ("990021:2023", "occupational_mix", "C030", "rnhr"): (None, None, HIDDEN, date(2022, 6, 30)),
}
UNPUBLISHED_SQL = (
    "select spine_key, measure_source, measure_control, field, value_code, value_number, value_note, period_end, alignment_status "
    "from int_spine_hospital_measures where ccn in ('990007', '990021', '990022', '990025')"
)
WONDER_SQL = (
    "select spine_key, max(value_number) filter (where field = 'deaths'), max(value_text) filter (where field = 'deaths_token'), min(period_end), "
    "max(period_end) from int_spine_county_measures where measure_source = 'wonder' and field in ('deaths', 'deaths_token') group by spine_key"
)
# Owner flags by control and spine key: (text, count). The release before the window 2023 has no flag columns; the one before 2024 has a private equity owner.
# The enrollment of 990022 belongs to 990023 from December 2023 on, so each keeps the owners of its own months.
OWNERS = {
    ("C067", "990021:2023"): ("not_reported", None),
    ("C068", "990021:2023"): ("not_reported", None),
    ("C067", "990021:2024"): ("Y", 1.0),
    ("C068", "990021:2024"): ("not_reported", 0.0),
    ("C067", "990022:2024"): ("Y", 1.0),
    ("C067", "990023:2024"): ("not_reported", 0.0),
    ("C067", "990023:2023"): (None, None),
    ("C067", "990024:2024"): ("Y", None),
    ("C068", "990024:2024"): ("not_reported", 0.0),
}
# The system size (C060.03) by spine key: (hospitals that the largest parent reaches, its natural log, member flag). 990026 has no owner of role 34 or 35 in
# November 2022, 990024 has one without an ID and 990021, 990023 and 990025 have no release before the start of the window named here.
SYSTEM_SIZES: dict[str, tuple[float | None, float | None, float | None]] = {
    "990021:2023": (1.0, 0.0, 0.0),
    "990026:2023": (1.0, 0.0, 0.0),
    "990023:2024": (1.0, 0.0, 0.0),
    "990025:2024": (2.0, math.log(2), 1.0),
    "990026:2024": (2.0, math.log(2), 1.0),
    "990024:2024": (None, None, None),
    "990021:2022": (None, None, None),
    "990023:2023": (None, None, None),
    "990025:2023": (None, None, None),
}
SYSTEM_COLUMNS = ("c060_03__value__number", "c060_03__owner_system_size_log__number", "c060_03__is_system_member__number")
# Certified products (ONC) by control and spine key: (text, count). One of the two products of 990022 names no developer, product or certification ID.
PRODUCTS = {
    ("C071", "990022:2022"): ("Y", None),
    ("C072", "990022:2022"): (None, None),
    ("C073", "990022:2022"): (None, None),
    ("C074", "990022:2022"): (None, None),
    ("C072", "990001:2022"): ("Vendor A", 1.0),
    ("C073", "990001:2022"): (None, 1.0),
}
SHORTAGE_SQL = (
    "select measure_source, spine_key, measure_control, field, value_number, value_note, alignment_status from int_spine_county_context "
    "where measure_source in ('hpsa', 'mua')"
)
COUNTY_VALUE_SQL = (
    "select spine_key, value_number, period_end, alignment_status, value_text from {table} where measure_source = ? and measure_control = ? and field = ?"
)
OWNER_SQL = "select measure_control, spine_key, value_text, value_number from int_spine_operations_measures where measure_source in ('onc', 'ownership')"
OPERATIONS_COLUMNS_SQL = "select column_name from information_schema.columns where table_name = 'feature_matrix_operations'"
WINDOW_SQL = (
    "select spine_key, or_per_100_beds, log_bed_count, ownership_class, cmi_cases_log, cmi_change, rn_per_bed "
    "from feature_matrix_hospital_window where spine_key like '9900%'"
)
WIDE_SQL = "select spine_key, {columns} from {table}"


def same(found: float | None, wanted: float | None, name: str = "") -> bool:
    """Whether two values agree: both null or the same double. A log may differ by one unit in its last place, because two math libraries may round it apart."""
    if found is None or wanted is None or "log" not in name:
        return found == wanted
    return abs(found - wanted) <= math.ulp(wanted)


def window_cases(report: Any, connection: Any) -> None:
    """The hospital-window columns: ORs per 100 beds, RNs per bed, log beds, ownership class, log CMI cases and CMI change."""
    found = {row[0]: row[1:] for row in connection.execute(WINDOW_SQL).fetchall()}
    wrong = sorted(
        f"{key} {name}"
        for key, wanted in WINDOW.items()
        for name, got, want in zip(
            ("or_per_100_beds", "log_bed_count", "ownership_class", "cmi_cases_log", "cmi_change", "rn_per_bed"),
            found.get(key, (None,) * 6),
            wanted,
            strict=True,
        )
        if not (got == want if isinstance(want, str) else same(got, want, name))
    )
    report.case(
        "E01",
        "P3-1",
        "the window table gives the hand-worked POS and CMI columns of every planted window",
        not wrong and set(WINDOW) <= set(found),
        wrong=wrong[:6],
    )
    report.case(
        "E01",
        "P3-2",
        "a snapshot that ends on the window start is not read (2023: the snapshot of 2022-12-31 gives 0 beds and a missing ratio, not the row of 999 beds)",
        found.get(f"{CCN}:2023", (1,))[0] is None and found.get(f"{CCN}:2023", (None, 1))[1] is None,
    )
    columns = {
        row[0]
        for row in connection.execute("select column_name from information_schema.columns where table_name = 'feature_matrix_hospital_window'").fetchall()
    }
    report.case("E01", "P3-3", "RNs per bed is a column of the window table", "rn_per_bed" in columns)
    report.case(
        "E01",
        "P3-3a",
        "RNs per bed is missing for an RN count of 0, for nurses on 0 beds or no bed count, and for no nurse count; 400 nurses on 200 beds give 2",
        same(found.get(f"{CCN}:2022", (None,) * 6)[5], 2.0)
        and found.get(f"{CCN}:2024", (1,) * 6)[5] is None
        and found.get(f"{CCN}:2023", (1,) * 6)[5] is None
        and all(key in found and found[key][5] is None for key in RN_NULLS),
    )


def derived_cases(report: Any, connection: Any) -> None:
    """The log, change, ordinal and computed columns of the wide tables."""
    for table, wanted, label, tag in (
        (
            "feature_matrix_hospital",
            HOSPITAL,
            "log and change fields of the cost report (a gap year, a single report and a zero or negative value give null)",
            "P3-4",
        ),
        ("feature_matrix_hospital", {key: {"c030__rnhr_change": value} for key, value in RNHR_CHANGE.items()}, "the occupational-mix survey change", "P3-5"),
        (
            "feature_matrix_care_compare",
            {key: {"c143__value_log": a, "c141__value_ordinal": b} for key, (a, b) in CARE.items()},
            "the log of minutes and the ordinal volume",
            "P3-6",
        ),
        (
            "feature_matrix_county_context",
            {key: {"c191__density_log": value} for key, value in DENSITY.items()},
            "the density log, null for a zero area and for a latest edition without an area",
            "P3-7",
        ),
        (
            "feature_matrix_county_measures",
            {key: {"c198__rucc_code_ordinal": value} for key, value in RUCC.items()},
            "the continuum code ordinal, null for the code 0",
            "P3-8",
        ),
        (
            "feature_matrix_operations",
            {key: {"c069__value": count, "c069__any_event": flag} for key, (count, flag) in CHOW.items()},
            "C069 with a true zero from the register start and its any-event flag",
            "P3-9",
        ),
    ):
        names = sorted({f"{name}__number" for entry in wanted.values() for name in entry})
        rows = {row[0]: dict(zip(names, row[1:], strict=True)) for row in connection.execute(WIDE_SQL.format(columns=", ".join(names), table=table)).fetchall()}
        wrong = sorted(
            f"{key} {name}" for key, entry in wanted.items() for name, want in entry.items() if not same(rows.get(key, {}).get(f"{name}__number"), want, name)
        )
        report.case("E01", tag, f"{table}: {label}", not wrong and set(wanted) <= set(rows), wrong=wrong[:6])


def context_cases(report: Any, connection: Any) -> None:
    """The shortage designations, the county sources that stop holding a code and the owner counts, in the long tables."""
    shortage = {tuple(row[:4]): row[4:] for row in connection.execute(SHORTAGE_SQL).fetchall()}
    wrong = {}
    for (source, key), (count, score, note, status) in SHORTAGE.items():
        count_control, score_control = SHORTAGE_CONTROLS[source]
        found = (
            shortage.get((source, key, count_control, "designations_in_force")),
            shortage.get((source, key, score_control, "highest_score")),
        )
        if found != ((count, None, status), (score, note, status)):
            wrong[f"{source} {key}"] = str(found)
    report.case(
        "E01",
        "CX1",
        "HPSA and MUA: a designation in force that was updated on or after the start, or has no update date or score, gives a count and no score; one "
        "without a designation date holds both",
        not wrong,
        wrong=wrong,
    )
    parts = {tuple(row[:2]): row[2:] for row in connection.execute(SVI_PARTS_SQL).fetchall()}
    wrong = {" ".join(key): str(parts.get(key)) for key, wanted in SVI_PARTS.items() if parts.get(key) != wanted}
    report.case(
        "E01", "CX5", "a field or a county that the latest SVI edition does not hold has no value, never the one of an older edition", not wrong, wrong=wrong
    )
    for table, source, control, field, mark in COUNTY_SOURCES:
        values = {row[0]: row[1:] for row in connection.execute(COUNTY_VALUE_SQL.format(table=table), [source, control, field]).fetchall()}
        wrong = {key: str(values.get(key)) for key, wanted in COUNTY_VALUES.items() if values.get(key, ())[:3] != wanted}
        report.case(
            "E01",
            "CX2",
            f"{source}: a county code that is not in the latest year before the start has no value; a year that no county has empties nothing",
            not wrong,
            wrong=wrong,
        )
        report.case(
            "E01",
            "CX3",
            f"{source}: a latest year without a value gives no number and keeps the published missing mark of that year",
            values.get("990022:2023", ())[3:] == (mark,),
            found=str(values.get("990022:2023")),
        )
    owners = {tuple(row[:2]): row[2:] for row in connection.execute(OWNER_SQL).fetchall()}
    wrong = {" ".join(key): str(owners.get(key)) for key, wanted in OWNERS.items() if owners.get(key) != wanted}
    report.case(
        "E01",
        "CX4",
        "an owner release reaches the hospital that its enrollment has in the same month, and a count of owners is missing, not 0, when the release has no "
        "flag columns or an owner has no ID",
        not wrong,
        wrong=wrong,
    )
    present = {row[0] for row in connection.execute(OPERATIONS_COLUMNS_SQL).fetchall()}
    sizes = {}
    if set(SYSTEM_COLUMNS) <= present:
        sizes = {
            row[0]: row[1:] for row in connection.execute(WIDE_SQL.format(columns=", ".join(SYSTEM_COLUMNS), table="feature_matrix_operations")).fetchall()
        }
    wrong = {
        key: str(sizes.get(key))
        for key, wanted in SYSTEM_SIZES.items()
        if not all(same(got, want, name) for got, want, name in zip(sizes.get(key, (-1.0,) * 3), wanted, SYSTEM_COLUMNS, strict=True))
    }
    report.case(
        "E01",
        "CX7",
        "the system size counts the hospitals of the largest organization with role 34 or 35 in the latest owner release before the start: 1 without such an "
        "owner, no value without a release or when such an owner has no ID",
        not wrong,
        wrong=wrong,
    )
    wrong = {" ".join(key): str(owners.get(key)) for key, wanted in PRODUCTS.items() if owners.get(key) != wanted}
    report.case("E01", "CX6", "a period with a product that names no developer or ID has no list and no count of them", not wrong, wrong=wrong)


def unpublished_cases(report: Any, connection: Any) -> None:
    """The latest period before the start wins with or without a value, in the hospital measures and in WONDER; the reason stands beside the missing value."""
    found = {tuple(row[:4]): tuple(row[4:]) for row in connection.execute(UNPUBLISHED_SQL).fetchall()}
    for source, tag, name in (
        (
            "medicare_inpatient",
            "HV1",
            "a hidden Medicare inpatient value, a sepsis share without all its case groups and a volume without a published row or without a provider summary",
        ),
        ("ipps_impact", "HV2", "a dot or a blank in the latest impact file"),
        ("cost_report", "HV3", "a blank in the latest cost report, also of a yearly amount, and a yearly amount without days"),
        ("occupational_mix", "HV4", "the latest survey without hours; a copy with hours comes before a copy without"),
    ):
        wrong = {
            f"{key[0]} {key[2]} {key[3]}": str(found.get(key))
            for key, wanted in UNPUBLISHED.items()
            if key[1] == source and found.get(key) != (*wanted, "aligned")
        }
        report.case("E01", tag, f"{source}: {name}: no value, the reason and the period, never an older value", not wrong, wrong=wrong)
    unavailable = {key[0]: found[key] for key in found if key[2] == "C043" and found[key][-1] == "aligned"}
    report.case("E01", "HV4", "a control that the survey does not hold is not aligned", not unavailable, found=str(unavailable))
    wonder = {row[0]: (*row[1:3], row[3] if row[3] == row[4] else None) for row in connection.execute(WONDER_SQL).fetchall()}
    stale = {key: str(wonder.get(key)) for key, wanted in WONDER.items() if wonder.get(key) != wanted}
    report.case("E01", "HV5", "WONDER: a suppressed latest year gives no number, and the token belongs to the year of the number", not stale, wrong=stale)


def built_derived(report: Any, run_folder: Path) -> None:
    """Check every planted case against the built tables of a run folder."""
    duckdb = importlib.import_module("duckdb")
    connection = duckdb.connect(str(run_folder / "features_work/features.duckdb"), read_only=True)
    try:
        window_cases(report, connection)
        derived_cases(report, connection)
        context_cases(report, connection)
        unpublished_cases(report, connection)
    finally:
        connection.close()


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
    built_derived(report, args.run_folder)
    text = json.dumps(report.steps, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    sys.stdout.write(text)
    return 1 if any(step["verdict"] == "fail" for step in report.steps) else 0


if __name__ == "__main__":
    raise SystemExit(main())
