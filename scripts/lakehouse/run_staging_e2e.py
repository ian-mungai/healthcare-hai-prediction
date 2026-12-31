"""E2E check of the staging copy, label, twin, sheet, POS, CMI, spine, Care Compare, geography and state-source models.

Run from the repository root with Docker running:

    .venv/bin/python -m scripts.lakehouse.run_staging_e2e            # fixture cases only
    .venv/bin/python -m scripts.lakehouse.run_staging_e2e --real     # then the real bronze tables, built twice
    .venv/bin/python -m scripts.lakehouse.run_staging_e2e --real-only  # the real builds only, when no fixture changed

Each fixture case writes a small bronze database, runs ``dbt build`` against it in the analytics image and compares the
models with expectations computed here, independently of the SQL. Each case runs on its own copy of the dbt project,
whose label and twin seeds are written by the real generator (``ipps_file_labels``) from the fixture's names. Its
``bronze.file_periods`` holds the periods of the fixture's files. The state sources (California HCAI utilization and Illinois report card) are checked
for the latest release, the held rows, the county and reviewed CCN matches and the absence of every person, phone and address cell.
The failing cases must fail one named dbt test each: a name clash under
one release, copies with different row counts, a stale label hold, an object with two checksums, an unheld label
conflict, an unlabelled copy, a POS file without a period, a POS value that does not cast, a CCN twice in one POS file,
an unreviewed CMI family, an unknown CMI layout, a CMI that disagrees with its relative weights, a CMI out of range, a
workbook of two rule stages with a sheet that has no stage of its own, a sheet stage for a sheet that is not read, for a stage that one of the workbook's
combined labels lacks or for a workbook whose labels name one stage each, a
Hospital General Information value that does not cast, a cost report in the wrong file year, a cost-report amount that
does not cast, a geography file without its period, a HUD ratio that is not a number, a ZIP code whose residential ratios
do not sum to 0 or 1, a one-way adjacency edge, a changed RUCC header, an unknown RUCA code, a service-area count that
is not a number and a retired county code that the latest adjacency list still names. A county code deleted on one county-change page and created on a
later one must build in the latest list. The retirements are compared with an independent Python mirror of the rule over the committed event seed.
The real stage checks that the generators reproduce the committed seeds, builds the models from the catalog twice and
reconciles them with bronze.

The report in ``data/e2e/staging/`` holds
outcomes and counts, never data values or credentials.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import hashlib
import importlib
import io
import json
import re
import secrets
import shutil
import sys
import threading
import time
from collections.abc import Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from unittest import mock

from orchestration import launcher
from scripts.lakehouse import (
    bronze,
    bronze_metadata,
    catalog,
    dbt_disabled_nodes,
    dbt_package_archive,
    deferred_models,
    file_periods,
    geography_file_periods,
    gold_checks,
    ipps_file_labels,
    mmd_conditions,
    ownership_release_periods,
    period_receipts,
    pos_file_periods,
    provenance,
)

REPO_ROOT = catalog.REPO_ROOT
OUT = REPO_ROOT / "data/analytics/dbt"
CASES = OUT / "e2e"
REPORTS = REPO_ROOT / "data/e2e/staging"
# The allocation record each launch ran under, recorded in the report.
BUDGETS: list[dict[str, Any]] = []
# The test registry a test of this runner passes; the real run never sets it.
TEST_REGISTRY: str | None = None
CONTAINER_OUT = "/workspace/out"
TIMEOUT = 7200
TABLES = (
    "cms_hai_hospital",
    "cms_hai_state",
    "cms_hai_national",
    "cms_hospital_cost_reports",
    "cms_ipps_text_lines",
    "cms_ipps_sheet_rows",
    "cms_ipps_sas",
    "cms_occupational_mix_text_lines",
    "cms_occupational_mix_text_lines_utf16",
    "cms_occupational_mix_sheet_rows",
    "cms_provider_of_services",
    "cms_cc_hospital_general_information",
    "cms_hospital_enrollments",
    "cms_hospital_owners",
    "cms_change_of_ownership",
    "cms_cc_timely_and_effective_care_hospital",
    "cms_cc_maternal_health_hospital",
    "cms_cc_hcahps_hospital",
    "cms_medicare_inpatient_by_provider",
    "cms_medicare_inpatient_by_drg",
    "hhs_capacity_csv",
    "onc_pi_attestations_csv",
    "onc_pi_chpl_linkage_csv",
    "hcai_finance_csv",
    "hcai_util_pages_csv",
    "hcai_util_nonresponse_csv",
    "illinois_report_card_csv",
    "hud_zip_county",
    "hud_zip_county_sheet_rows",
    "county_adjacency",
    "county_adjacency_2010_text_lines",
    "rucc",
    "rucc_sheet_rows",
    "ruca_tracts_2020",
    "ruca_zip_2020",
    "ruca_zip_2010",
    "ruca_sheet_rows",
    "cms_hsa_csv",
    "svi",
    "acs_dp02",
    "acs_dp03",
    "acs_dp04",
    "acs_dp05",
    "acs_s0101",
    "acs_s0601",
    "acs_s1701",
    "acs_s2503",
    "acs_s2701",
    "acs_b16005",
    "acs_b19013",
    "acs_b25070",
    "acs_b25091",
    "acs_b26001",
    "acs_c16001",
    "acs_summary_b16005",
    "acs_summary_b19013",
    "acs_summary_b25070",
    "acs_summary_b25091",
    "acs_summary_b26001",
    "acs_summary_c16001",
    "saipe_text_lines",
    "sahie",
    "bls_laus",
    "places",
    "cms_geographic_variation_csv",
    "wonder_county_mortality",
    "cms_mmd_csv",
    "hrsa_hpsa_detail",
    "hrsa_mua_detail",
    "cms_cc_unplanned_hospital_visits_hospital",
    "cms_cc_complications_and_deaths_hospital",
    "cms_cc_hospital_readmissions_reduction_program_hospital",
    "cms_cc_hac_reduction_program_hospital",
    "cms_cc_hvbp_tps",
)


def staged_tables() -> tuple[str, ...]:
    """The fixture tables that have a staging view: every table whose staging model the deferral record (vars.deferred_models) does not list."""
    yaml = importlib.import_module("yaml")
    wanted = set(deferred_models.staged_tables(yaml.safe_load((REPO_ROOT / "dbt/dbt_project.yml").read_text())))
    return tuple(table for table in TABLES if table in wanted)


STAGED_TABLES = staged_tables()
HELD = {
    "61a3cfb84973b2997ca60b2ebdce129005a9267d452db0ee984d9ca1eefacc88": "BRZ-016",
    "83b9668d22a23b40def50b64725f9674dcaa821d0b2db5e43215e672cad69a71": "BRZ-016",
}
HELD_FIRST, HELD_SECOND = HELD
HAI_FILE = "Healthcare_Associated_Infections-Hospital.csv"


@dataclass(frozen=True)
class Stored:
    """One loaded object in a fixture bronze table."""

    table: str
    key: str
    release: str
    member: str
    sha: str
    rows: int
    snapshot: str = "fixture-snapshot"
    second_sha: str | None = None
    # Text lines, or "sheet:cell|cell" rows for a workbook; empty gives generated values.
    content: tuple[str, ...] = ()
    # Bronze also holds this copy's rows although it is not the loaded copy, as before one copy per file.
    force_loaded: bool = False
    # Rows of a wide table (POS, Care Compare, ownership) as (column, value) pairs; absent columns are null.
    records: tuple[tuple[tuple[str, str], ...], ...] = ()
    # The labels the publisher printed under each header, as bronze.column_map keeps them (ACS exports).
    labels: tuple[tuple[str, str], ...] = ()
    # The note lines before the header, as bronze.file_preambles keeps them (SAHIE).
    preamble: tuple[str, ...] = ()


def sha(label: str) -> str:
    """Hash a synthetic payload label into a valid SHA-256 for the production metadata builder."""
    candidate = (label * 64)[:64]
    return candidate if len(candidate) == 64 and all(char in "0123456789abcdef" for char in candidate) else hashlib.sha256(label.encode()).hexdigest()


# Displayed values in the text file (4 decimals, "$1,234.50") against full precision in the workbook; data rows align
# by position after the title and header rows.
TWIN_TEXT = (
    "FY 2021 IPPS Impact File - Final Rule\t\t",
    "Provider Number\tName\tCMI\tPayment\tShare",
    '010001\t"Alpha, Hospital "\t1.2346\t"$1,234.50"\t1.58%',
    '010002\tBeta\t0.5\t"$60,591,269.77"\t0.22%',
)
TWIN_SHEET = (
    "Variable Descriptions:Variable|Meaning",
    "Data:Provider Number|Name|CMI|Payment|Share",
    "Data:10001|Alpha, Hospital|1.23456789|1234.4978|0.0158371255",
    "Data:10002|Beta|0.5|60591269.765|0.0021846031",
)
OCCMIX_TEXT = ("Provider,Wage", "010001,3.5", "010002,4.0")
# The conflicting-label text held under two names; its workbook twin agrees with it.
HELD_TEXT = ("Provider Number\tCMI", "010001\t1.5")
# A final-rule workbook whose correction-notice sheet has the text's row count but other values.
FR_CN_SHEET = (
    "FR 2024:Provider Number|Name|CMI|Payment|Share",
    "FR 2024:10001|Alpha, Hospital|1.23456789|1234.4978|0.0158371255",
    "FR 2024:10002|Beta|0.5|60591269.765|0.0021846031",
    "CN 2024:Provider Number|Name|CMI|Payment|Share",
    "CN 2024:10001|Alpha, Hospital|1.3|1300|0.016",
    "CN 2024:10002|Beta|0.6|60000000|0.0022",
)
HAI_2021 = (
    "010001|HAI_1_SIR|01/01/2019|12/31/2019|0.5",
    "010001|HAI_2_SIR|01/01/2019|12/31/2019|0.7",
    "010002|HAI_1_SIR|01/01/2019|12/31/2019|0.9",
)
HAI_2026_MAY = ("010001|HAI_1_SIR|01/01/2019|12/31/2019|0.6", "010001|HAI_1_SIR|01/01/2025|12/31/2025|1.1")
# A letter-suffixed facility ID is kept as text; a date that does not parse is held, never guessed.
HAI_2026_AUG = (
    "010001|HAI_1_SIR|01/01/2025|12/31/2025|1.2",
    "010003|HAI_1_SIR|01/01/2025|12/31/2025|0.4",
    "01000F|HAI_1_SIR|01/01/2025|12/31/2025|0.3",
    "010004|HAI_1_SIR|13/45/2025|12/31/2025|0.2",
)
HAI_STATE = ("AL|HAI_1_SIR|01/01/2019|12/31/2019|0.8", "AL|HAI_2_SIR|01/01/2019|12/31/2019|0.9")
HAI_NATIONAL = ("|HAI_1_SIR|01/01/2019|12/31/2019|1.0",)
HAI_TABLES = {"cms_hai_hospital": "facility_id", "cms_hai_state": "state", "cms_hai_national": None}
PROVENANCE_COLUMNS = (
    "_object_key",
    "_source_id",
    "_snapshot_id",
    "_dataset_id",
    "_release_id",
    "_s3_key",
    "_s3_version_id",
    "_member_path",
    "_member_sha256",
    "_row_number",
)
# Every column of the HCRIS public use file, as bronze names them.
COST_REPORT_COLUMNS = (
    "rpt_rec_num",
    "provider_ccn",
    "hospital_name",
    "street_address",
    "city",
    "state_code",
    "zip_code",
    "county",
    "medicare_cbsa_number",
    "rural_versus_urban",
    "ccn_facility_type",
    "provider_type",
    "type_of_control",
    "fiscal_year_begin_date",
    "fiscal_year_end_date",
    "fte_employees_on_payroll",
    "number_of_interns_and_residents_fte",
    "total_days_title_v",
    "total_days_title_xviii",
    "total_days_title_xix",
    "total_days_v_xviii_xix_unknown",
    "number_of_beds",
    "total_bed_days_available",
    "total_discharges_title_v",
    "total_discharges_title_xviii",
    "total_discharges_title_xix",
    "total_discharges_v_xviii_xix_unknown",
    "number_of_beds_total_for_all_subproviders",
    "hospital_total_days_title_v_for_adults_peds",
    "hospital_total_days_title_xviii_for_adults_peds",
    "hospital_total_days_title_xix_for_adults_peds",
    "hospital_total_days_v_xviii_xix_unknown_for_adults_peds",
    "hospital_number_of_beds_for_adults_peds",
    "hospital_total_bed_days_available_for_adults_peds",
    "hospital_total_discharges_title_v_for_adults_peds",
    "hospital_total_discharges_title_xviii_for_adults_peds",
    "hospital_total_discharges_title_xix_for_adults_peds",
    "hospital_total_discharges_v_xviii_xix_unknown_for_adults_peds",
    "cost_of_charity_care",
    "total_bad_debt_expense",
    "cost_of_uncompensated_care",
    "total_unreimbursed_and_uncompensated_care",
    "total_salaries_from_worksheet_a",
    "overhead_non_salary_costs",
    "depreciation_cost",
    "total_costs",
    "inpatient_total_charges",
    "outpatient_total_charges",
    "combined_outpatient_inpatient_total_charges",
    "wage_related_costs_core",
    "wage_related_costs_rhc_fqhc",
    "total_salaries_adjusted",
    "contract_labor_direct_patient_care",
    "wage_related_costs_for_part_a_teaching_physicians",
    "wage_related_costs_for_interns_and_residents",
    "cash_on_hand_and_in_banks",
    "temporary_investments",
    "notes_receivable",
    "accounts_receivable",
    "less_allowances_for_uncollectible_notes_and_accounts_receivable",
    "inventory",
    "prepaid_expenses",
    "other_current_assets",
    "total_current_assets",
    "land",
    "land_improvements",
    "buildings",
    "leasehold_improvements",
    "fixed_equipment",
    "major_movable_equipment",
    "minor_equipment_depreciable",
    "health_information_technology_designated_assets",
    "total_fixed_assets",
    "investments",
    "other_assets",
    "total_other_assets",
    "total_assets",
    "accounts_payable",
    "salaries_wages_and_fees_payable",
    "payroll_taxes_payable",
    "notes_and_loans_payable_short_term",
    "deferred_income",
    "other_current_liabilities",
    "total_current_liabilities",
    "mortgage_payable",
    "notes_payable",
    "unsecured_loans",
    "other_long_term_liabilities",
    "total_long_term_liabilities",
    "total_liabilities",
    "general_fund_balance",
    "total_fund_balances",
    "total_liabilities_and_fund_balances",
    "drg_amounts_other_than_outlier_payments",
    "drg_amounts_before_october_1",
    "drg_amounts_after_october_1",
    "outlier_payments_for_discharges",
    "disproportionate_share_adjustment",
    "allowable_dsh_percentage",
    "managed_care_simulated_payments",
    "total_ime_payment",
    "inpatient_revenue",
    "outpatient_revenue",
    "total_patient_revenue",
    "less_contractual_allowance_and_discounts_on_patients_accounts",
    "net_patient_revenue",
    "less_total_operating_expense",
    "net_income_from_service_to_patients",
    "total_other_income",
    "total_income",
    "total_other_expenses",
    "net_income",
    "cost_to_charge_ratio",
    "net_revenue_from_medicaid",
    "medicaid_charges",
    "net_revenue_from_stand_alone_chip",
    "stand_alone_chip_charges",
)
# The bronze columns each wide fixture table carries; the POS list is every column the POS models read.
MUP_PROVIDER_COLUMNS = (
    "rndrng_prvdr_ccn",
    "rndrng_prvdr_org_name",
    "rndrng_prvdr_st",
    "rndrng_prvdr_city",
    "rndrng_prvdr_zip5",
    "rndrng_prvdr_state_abrvtn",
    "rndrng_prvdr_state_fips",
    "rndrng_prvdr_ruca",
    "rndrng_prvdr_ruca_desc",
    "tot_benes",
    "tot_submtd_cvrd_chrg",
    "tot_pymt_amt",
    "tot_mdcr_pymt_amt",
    "tot_dschrgs",
    "tot_cvrd_days",
    "tot_days",
    "bene_avg_age",
    "bene_age_lt_65_cnt",
    "bene_age_65_74_cnt",
    "bene_age_75_84_cnt",
    "bene_age_gt_84_cnt",
    "bene_feml_cnt",
    "bene_male_cnt",
    "bene_race_wht_cnt",
    "bene_race_black_cnt",
    "bene_race_api_cnt",
    "bene_race_hspnc_cnt",
    "bene_race_natind_cnt",
    "bene_race_othr_cnt",
    "bene_dual_cnt",
    "bene_ndual_cnt",
    "bene_cc_bh_adhd_othcd_v1_pct",
    "bene_cc_bh_alcohol_drug_v1_pct",
    "bene_cc_bh_tobacco_v1_pct",
    "bene_cc_bh_alz_nonalzdem_v2_pct",
    "bene_cc_bh_anxiety_v1_pct",
    "bene_cc_bh_bipolar_v1_pct",
    "bene_cc_bh_mood_v2_pct",
    "bene_cc_bh_depress_v1_pct",
    "bene_cc_bh_pd_v1_pct",
    "bene_cc_bh_ptsd_v1_pct",
    "bene_cc_bh_schizo_othpsy_v1_pct",
    "bene_cc_ph_asthma_v2_pct",
    "bene_cc_ph_afib_v2_pct",
    "bene_cc_ph_cancer6_v2_pct",
    "bene_cc_ph_ckd_v2_pct",
    "bene_cc_ph_copd_v2_pct",
    "bene_cc_ph_diabetes_v2_pct",
    "bene_cc_ph_hf_nonihd_v2_pct",
    "bene_cc_ph_hyperlipidemia_v2_pct",
    "bene_cc_ph_hypertension_v2_pct",
    "bene_cc_ph_ischemicheart_v2_pct",
    "bene_cc_ph_osteoporosis_v2_pct",
    "bene_cc_ph_parkinson_v2_pct",
    "bene_cc_ph_arthritis_v2_pct",
    "bene_cc_ph_stroke_tia_v2_pct",
    "bene_avg_risk_scre",
)
MUP_DRG_COLUMNS = (
    "rndrng_prvdr_ccn",
    "rndrng_prvdr_org_name",
    "rndrng_prvdr_city",
    "rndrng_prvdr_st",
    "rndrng_prvdr_state_fips",
    "rndrng_prvdr_zip5",
    "rndrng_prvdr_state_abrvtn",
    "rndrng_prvdr_ruca",
    "rndrng_prvdr_ruca_desc",
    "drg_cd",
    "drg_desc",
    "tot_dschrgs",
    "avg_submtd_cvrd_chrg",
    "avg_tot_pymt_amt",
    "avg_mdcr_pymt_amt",
)
# The bronze columns of the owner, enrollment and change-of-ownership tables, without the provenance columns.
OWNER_COLUMNS = (
    "enrollment_id",
    "associate_id",
    "organization_name",
    "associate_id_owner",
    "type_owner",
    "role_code_owner",
    "role_text_owner",
    "association_date_owner",
    "organization_name_owner",
    "doing_business_as_name_owner",
    "state_owner",
    "percentage_ownership",
    "created_for_acquisition_owner",
    "corporation_owner",
    "llc_owner",
    "medical_provider_supplier_owner",
    "management_services_company_owner",
    "medical_staffing_company_owner",
    "holding_company_owner",
    "investment_firm_owner",
    "financial_institution_owner",
    "consulting_firm_owner",
    "for_profit_owner",
    "non_profit_owner",
    "other_type_owner",
    "other_type_text_owner",
    "private_equity_company_owner",
    "reit_owner",
    "chain_home_office_owner",
    "owned_by_another_org_or_ind_owner",
)
ENROLLMENT_COLUMNS = (
    "enrollment_id",
    "enrollment_state",
    "provider_type_code",
    "provider_type_text",
    "npi",
    "multiple_npi_flag",
    "ccn",
    "associate_id",
    "organization_name",
    "doing_business_as_name",
    "incorporation_date",
    "incorporation_state",
    "organization_type_structure",
    "organization_other_type_text",
    "proprietary_nonprofit",
    "address_line_1",
    "address_line_2",
    "city",
    "state",
    "zip_code",
    "practice_location_type",
    "location_other_type_text",
    "subgroup_general",
    "subgroup_acute_care",
    "subgroup_alcohol_drug",
    "subgroup_childrens",
    "subgroup_long_term",
    "subgroup_psychiatric",
    "subgroup_rehabilitation",
    "subgroup_short_term",
    "subgroup_swing_bed_approved",
    "subgroup_psychiatric_unit",
    "subgroup_rehabilitation_unit",
    "subgroup_specialty_hospital",
    "subgroup_other",
    "subgroup_other_text",
    "reh_conversion_flag",
    "reh_conversion_date",
    "cah_or_hospital_ccn",
)
CHOW_COLUMNS = (
    "enrollment_id_buyer",
    "enrollment_state_buyer",
    "provider_type_code_buyer",
    "provider_type_text_buyer",
    "npi_buyer",
    "multiple_npi_flag_buyer",
    "ccn_buyer",
    "associate_id_buyer",
    "organization_name_buyer",
    "doing_business_as_name_buyer",
    "chow_type_code",
    "chow_type_text",
    "effective_date",
    "enrollment_id_seller",
    "enrollment_state_seller",
    "provider_type_code_seller",
    "provider_type_text_seller",
    "npi_seller",
    "multiple_npi_flag_seller",
    "ccn_seller",
    "associate_id_seller",
    "organization_name_seller",
    "doing_business_as_name_seller",
)
# The bronze columns of the HHS capacity and ONC tables, without the provenance columns.
HHS_COLUMNS = (
    "hospital_pk",
    "collection_week",
    "state",
    "ccn",
    "hospital_name",
    "address",
    "city",
    "zip",
    "hospital_subtype",
    "fips_code",
    "is_metro_micro",
    "total_beds_7_day_avg",
    "all_adult_hospital_beds_7_day_avg",
    "all_adult_hospital_inpatient_beds_7_day_avg",
    "inpatient_beds_used_7_day_avg",
    "all_adult_hospital_inpatient_bed_occupied_7_day_avg",
    "inpatient_beds_used_covid_7_day_avg",
    "total_adult_patients_hospitalized_confirmed_and_suspected_covid_7_day_avg",
    "total_adult_patients_hospitalized_confirmed_covid_7_day_avg",
    "total_pediatric_patients_hospitalized_confirmed_and_suspected_covid_7_day_avg",
    "total_pediatric_patients_hospitalized_confirmed_covid_7_day_avg",
    "inpatient_beds_7_day_avg",
    "total_icu_beds_7_day_avg",
    "total_staffed_adult_icu_beds_7_day_avg",
    "icu_beds_used_7_day_avg",
    "staffed_adult_icu_bed_occupancy_7_day_avg",
    "staffed_icu_adult_patients_confirmed_and_suspected_covid_7_day_avg",
    "staffed_icu_adult_patients_confirmed_covid_7_day_avg",
    "total_patients_hospitalized_confirmed_influenza_7_day_avg",
    "icu_patients_confirmed_influenza_7_day_avg",
    "total_patients_hospitalized_confirmed_influenza_and_covid_7_day_avg",
    "total_beds_7_day_sum",
    "all_adult_hospital_beds_7_day_sum",
    "all_adult_hospital_inpatient_beds_7_day_sum",
    "inpatient_beds_used_7_day_sum",
    "all_adult_hospital_inpatient_bed_occupied_7_day_sum",
    "inpatient_beds_used_covid_7_day_sum",
    "total_adult_patients_hospitalized_confirmed_and_suspected_covid_7_day_sum",
    "total_adult_patients_hospitalized_confirmed_covid_7_day_sum",
    "total_pediatric_patients_hospitalized_confirmed_and_suspected_covid_7_day_sum",
    "total_pediatric_patients_hospitalized_confirmed_covid_7_day_sum",
    "inpatient_beds_7_day_sum",
    "total_icu_beds_7_day_sum",
    "total_staffed_adult_icu_beds_7_day_sum",
    "icu_beds_used_7_day_sum",
    "staffed_adult_icu_bed_occupancy_7_day_sum",
    "staffed_icu_adult_patients_confirmed_and_suspected_covid_7_day_sum",
    "staffed_icu_adult_patients_confirmed_covid_7_day_sum",
    "total_patients_hospitalized_confirmed_influenza_7_day_sum",
    "icu_patients_confirmed_influenza_7_day_sum",
    "total_patients_hospitalized_confirmed_influenza_and_covid_7_day_sum",
    "total_beds_7_day_coverage",
    "all_adult_hospital_beds_7_day_coverage",
    "all_adult_hospital_inpatient_beds_7_day_coverage",
    "inpatient_beds_used_7_day_coverage",
    "all_adult_hospital_inpatient_bed_occupied_7_day_coverage",
    "inpatient_beds_used_covid_7_day_coverage",
    "total_adult_patients_hospitalized_confirmed_and_suspected_covid_7_day_coverage",
    "total_adult_patients_hospitalized_confirmed_covid_7_day_coverage",
    "total_pediatric_patients_hospitalized_confirmed_and_suspected_covid_7_day_coverage",
    "total_pediatric_patients_hospitalized_confirmed_covid_7_day_coverage",
    "inpatient_beds_7_day_coverage",
    "total_icu_beds_7_day_coverage",
    "total_staffed_adult_icu_beds_7_day_coverage",
    "icu_beds_used_7_day_coverage",
    "staffed_adult_icu_bed_occupancy_7_day_coverage",
    "staffed_icu_adult_patients_confirmed_and_suspected_covid_7_day_coverage",
    "staffed_icu_adult_patients_confirmed_covid_7_day_coverage",
    "total_patients_hospitalized_confirmed_influenza_7_day_coverage",
    "icu_patients_confirmed_influenza_7_day_coverage",
    "total_patients_hospitalized_confirmed_influenza_and_covid_7_day_coverage",
    "previous_day_admission_adult_covid_confirmed_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_18_19_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_20_29_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_30_39_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_40_49_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_50_59_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_60_69_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_70_79_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_80_7_day_sum",
    "previous_day_admission_adult_covid_confirmed_unknown_7_day_sum",
    "previous_day_admission_pediatric_covid_confirmed_7_day_sum",
    "previous_day_covid_ed_visits_7_day_sum",
    "previous_day_admission_adult_covid_suspected_7_day_sum",
    "previous_day_admission_adult_covid_suspected_18_19_7_day_sum",
    "previous_day_admission_adult_covid_suspected_20_29_7_day_sum",
    "previous_day_admission_adult_covid_suspected_30_39_7_day_sum",
    "previous_day_admission_adult_covid_suspected_40_49_7_day_sum",
    "previous_day_admission_adult_covid_suspected_50_59_7_day_sum",
    "previous_day_admission_adult_covid_suspected_60_69_7_day_sum",
    "previous_day_admission_adult_covid_suspected_70_79_7_day_sum",
    "previous_day_admission_adult_covid_suspected_80_7_day_sum",
    "previous_day_admission_adult_covid_suspected_unknown_7_day_sum",
    "previous_day_admission_pediatric_covid_suspected_7_day_sum",
    "previous_day_total_ed_visits_7_day_sum",
    "previous_day_admission_influenza_confirmed_7_day_sum",
    "geocoded_hospital_address",
    "hhs_ids",
    "previous_day_admission_adult_covid_confirmed_7_day_coverage",
    "previous_day_admission_pediatric_covid_confirmed_7_day_coverage",
    "previous_day_admission_adult_covid_suspected_7_day_coverage",
    "previous_day_admission_pediatric_covid_suspected_7_day_coverage",
    "previous_week_personnel_covid_vaccinated_doses_administered_7_day",
    "total_personnel_covid_vaccinated_doses_none_7_day",
    "total_personnel_covid_vaccinated_doses_one_7_day",
    "total_personnel_covid_vaccinated_doses_all_7_day",
    "previous_week_patients_covid_vaccinated_doses_one_7_day",
    "previous_week_patients_covid_vaccinated_doses_all_7_day",
    "is_corrected",
    "all_pediatric_inpatient_bed_occupied_7_day_avg",
    "all_pediatric_inpatient_bed_occupied_7_day_coverage",
    "all_pediatric_inpatient_bed_occupied_7_day_sum",
    "all_pediatric_inpatient_beds_7_day_avg",
    "all_pediatric_inpatient_beds_7_day_coverage",
    "all_pediatric_inpatient_beds_7_day_sum",
    "previous_day_admission_pediatric_covid_confirmed_0_4_7_day_sum",
    "previous_day_admission_pediatric_covid_confirmed_12_17_7_day_sum",
    "previous_day_admission_pediatric_covid_confirmed_5_11_7_day_sum",
    "previous_day_admission_pediatric_covid_confirmed_unknown_7_day_sum",
    "staffed_icu_pediatric_patients_confirmed_covid_7_day_avg",
    "staffed_icu_pediatric_patients_confirmed_covid_7_day_coverage",
    "staffed_icu_pediatric_patients_confirmed_covid_7_day_sum",
    "staffed_pediatric_icu_bed_occupancy_7_day_avg",
    "staffed_pediatric_icu_bed_occupancy_7_day_coverage",
    "staffed_pediatric_icu_bed_occupancy_7_day_sum",
    "total_staffed_pediatric_icu_beds_7_day_avg",
    "total_staffed_pediatric_icu_beds_7_day_coverage",
    "total_staffed_pediatric_icu_beds_7_day_sum",
)
ONC_CHPL_COLUMNS = (
    "facility_id",
    "facility_name",
    "address",
    "city_town",
    "state",
    "zip_code",
    "county_parish",
    "telephone_number",
    "meets_criteria_for_promoting_interoperability_of_ehrs",
    "start_date",
    "end_date",
    "cehrt_id",
    "chpl_id",
    "product_database_id",
    "developer_name",
    "product_name",
    "year",
)
ONC_ATTESTATION_COLUMNS = (
    "npi",
    "ccn",
    "provider_type",
    "business_state_territory",
    "zip",
    "hospital_type",
    "program_type",
    "program_year",
    "provider_stage_number",
    "payment_year",
    "attestation_month",
    "attestation_year",
    "mu_definition_year",
    "stage_2_scheduled_2014",
    "ehr_certification_number",
    "ehr_product_chp_id",
    "vendor_name",
    "ehr_product_name",
    "ehr_product_version",
    "product_classification",
    "product_setting",
    "product_certification_edition_yr",
)


def macro_list(macro: str) -> tuple[str, ...]:
    """Return the quoted names a dbt macro of macros/state_columns.sql returns, so the fixture and the models share one list."""
    text = (REPO_ROOT / "dbt/macros/state_columns.sql").read_text()
    body = text.split("{% macro " + macro + "() %}", 1)[1].split("{% endmacro %}", 1)[0]
    return tuple(re.findall(r"^\s+'([a-z0-9_]+)',$", body, flags=re.MULTILINE))


# The bronze columns of the state sources (group E): the HCAI selected file (wide; no silver model reads it),
# HCAI utilization (one 354-column layout whose person columns bronze pseudonymizes) and the Illinois Hospital Report Card.
# The wide-form Hospital Annual Selected File that bronze holds as hcai_finance_csv (a sample of its columns). No silver model reads it.
HCAI_FINANCE_COLUMNS = ("u_id", "data_item", "definition", "fac_no", "fac_name", "end_date", "day_per", "county_name", "bed_lic", "gr_pt_rev", "net_income")
HCAI_UTIL_COLUMNS = (
    "description",
    # The descriptor columns the utilization model keeps as text.
    "fac_no",
    "fac_name",
    "fac_city",
    "fac_zip",
    "fac_operated_this_yr",
    "fac_op_per_begin_dt",
    "fac_op_per_end_dt",
    "license_no",
    "license_status",
    "facility_level",
    "trauma_ctr",
    "teach_hosp",
    "teach_rural",
    "longitude",
    "latitude",
    "census_key",
    "cens_tract",
    "county",
    "lic_cat",
    "licee_toc",
    "prin_service_type",
    "emsa_trauma_designation",
    "emsa_trauma_designation_pediatric",
    "lic_ed_lev_begin",
    "lic_ed_lev_end",
    *macro_list("hcai_util_withheld_columns"),
    *macro_list("hcai_util_numeric_columns"),
)
IL_COLUMNS = (
    "entity_id",
    "name",
    "city",
    "county_name",
    "aha_service_id",
    "measure_id",
    "name_friendly",
    "description_friendly",
    "rationale_friendly",
    "evidence",
    "measure_type",
    "default_unit",
    "date_start",
    "date_end",
    "value",
    "numerator",
    "denominator",
)
# The County geography tables' bronze columns.
HUD_COLUMNS = ("zip", "geoid", "res_ratio", "bus_ratio", "oth_ratio", "tot_ratio", "state", "city")
ADJACENCY_COLUMNS = ("county_name", "county_geoid", "neighbor_name", "neighbor_geoid", "length")
RUCC_COLUMNS = ("fips", "state", "county_name", "attribute", "value")
RUCA_TRACT_COLUMNS = (
    "tractfips23",
    "countyfips23",
    "countycode23",
    "countyname23",
    "tractfips20",
    "tractcode20",
    "tractname20",
    "countyfips20",
    "countycode20",
    "countyname20",
    "statefips20",
    "statename20",
    "urbanareacode20",
    "urbanareaname20",
    "urbancore",
    "urbancoretype",
    "primaryruca",
    "primaryrucadescription",
    "primarydestinationcode",
    "primarydestinationname",
    "secondaryruca",
    "secondaryrucadescription",
    "secondarydestinationcode",
    "secondarydestinationname",
    "population",
    "landarea",
    "popdensity",
)
RUCA_ZIP_2020_COLUMNS = ("zipcode", "state", "zipcodetype", "poname", "primaryruca", "secondaryruca")
RUCA_ZIP_2010_COLUMNS = ("zip_code", "state", "zip_type", "ruca1", "ruca2")
HSA_COLUMNS = ("medicare_prov_num", "zip_cd_of_residence", "total_days_of_care", "total_charges", "total_cases")
# The ACS and SVI tables' bronze columns used by the fixture: SVI identifiers and a few fields of two editions, and the ACS columns
# of the fixture's variable map; every other ACS table has only its geography columns.
SVI_COLUMNS = (
    "st",
    "state",
    "st_abbr",
    "stcnty",
    "county",
    "fips",
    "location",
    "state_fips",
    "cnty_fips",
    "stcofips",
    "state_name",
    "state_abbr",
    "shape",
    "shape_starea",
    "shape_stlength",
    "affgeoid",
    "e_totpop",
    "ep_pov150",
    "ep_unemp",
    "rpl_themes",
    "g1v1r",
)
SAHIE_COLUMNS = (
    "year",
    "version",
    "statefips",
    "countyfips",
    "geocat",
    "agecat",
    "racecat",
    "sexcat",
    "iprcat",
    "nipr",
    "nipr_moe",
    "nui",
    "nui_moe",
    "nic",
    "nic_moe",
    "pctui",
    "pctui_moe",
    "pctic",
    "pctic_moe",
    "pctelig",
    "pctelig_moe",
    "pctliic",
    "pctliic_moe",
    "state_name",
    "county_name",
)
PLACES_COLUMNS = (
    "year",
    "stateabbr",
    "locationname",
    "locationid",
    "measureid",
    "datavaluetypeid",
    "data_value",
    "data_value_footnote_symbol",
    "low_confidence_limit",
    "high_confidence_limit",
    "totalpopulation",
)
GV_COLUMNS = (
    "year",
    "bene_geo_lvl",
    "bene_geo_desc",
    "bene_geo_cd",
    "bene_age_lvl",
    "benes_total_cnt",
    "ma_prtcptn_rate",
    "bene_dual_pct",
    "pqi03_dbts_age_65_74",
)
WONDER_COLUMNS = (
    "notes",
    "county",
    "county_code",
    "year",
    "year_code",
    "deaths",
    "population",
    "crude_rate",
    "crude_rate_lower_95_confidence_interval",
    "crude_rate_upper_95_confidence_interval",
    "crude_rate_standard_error",
)
MMD_COLUMNS = ("year", "geography", "domain", "condition", "fips", "county", "state", "urban", "primary_denominator", "analysis_value")
HPSA_COLUMNS = (
    "hpsa_name",
    "hpsa_id",
    "designation_type",
    "hpsa_discipline_class",
    "hpsa_score",
    "hpsa_status",
    "hpsa_designation_date",
    "hpsa_designation_last_update_date",
    "withdrawn_date",
    "hpsa_geography_identification_number",
    "hpsa_component_type_description",
    "state_and_county_federal_information_processing_standard_code",
    "common_state_county_fips_code",
    "state_fips_code",
    "rural_status",
    "hpsa_postal_code",
    "primary_state_abbreviation",
)
MUA_COLUMNS = (
    "mua_p_id",
    "designation_type_code",
    "designation_type",
    "mua_p_status_description",
    "designation_date",
    "mua_p_update_date",
    "medically_underserved_area_population_mua_p_withdrawal_date",
    "imu_score",
    "population_type",
    "medically_underserved_area_population_mua_p_component_geographic_name",
    "medically_underserved_area_population_mua_p_component_geographic_type_description",
    "state_and_county_federal_information_processing_standard_code",
    "county_subdivision_fips_code",
    "state_fips_code",
    "rural_status_description",
)
BLS_COLUMNS = ("seriesid", "county_fips", "measure_code", "year", "period", "periodname", "value", "footnotes")
D1_WINDOW_COLUMNS = (
    "facility_id",
    "provider_id",
    "measure_id",
    "measure_name",
    "compared_to_national",
    "denominator",
    "score",
    "lower_estimate",
    "higher_estimate",
    "footnote",
    "start_date",
    "end_date",
    "measure_start_date",
    "measure_end_date",
)
ACS_COLUMNS = {
    "acs_dp04": ("geo_id", "name", "dp04_0077pe", "dp04_0078pe"),
    "acs_s1701": ("geo_id", "name", "s1701_c03_001e"),
    "acs_b19013": ("geo_id", "name", "b19013_001e", "b19013_001m"),
    "acs_summary_b19013": ("geo_id", "b19013_001e", "b19013_001m", "b19013_e001", "b19013_m001"),
}
WIDE_COLUMNS = {
    "cms_medicare_inpatient_by_provider": MUP_PROVIDER_COLUMNS,
    "cms_medicare_inpatient_by_drg": MUP_DRG_COLUMNS,
    "cms_hospital_cost_reports": COST_REPORT_COLUMNS,
    "cms_provider_of_services": (
        "prvdr_num",
        "prvdr_ctgry_cd",
        "prvdr_ctgry_sbtyp_cd",
        "fac_name",
        "state_cd",
        "fips_state_cd",
        "fips_cnty_cd",
        "ssa_state_cd",
        "ssa_cnty_cd",
        "zip_cd",
        "cbsa_cd",
        "cbsa_urbn_rrl_ind",
        "gnrl_cntl_type_cd",
        "pgm_trmntn_cd",
        "trmntn_exprtn_dt",
        "crtfctn_dt",
        "orgnl_prtcptn_dt",
        "mdcl_schl_afltn_cd",
        "dctd_er_srvc_cd",
        "icu_srvc_cd",
        "srgcl_icu_srvc_cd",
        "neontl_icu_srvc_cd",
        "ped_icu_srvc_cd",
        "burn_care_unit_srvc_cd",
        "acute_rnl_dlys_srvc_cd",
        "ip_srgcl_srvc_cd",
        "open_hrt_srgry_srvc_cd",
        "rsdnt_pgm_alpthc_sw",
        "rsdnt_pgm_dntl_sw",
        "rsdnt_pgm_ostpthc_sw",
        "rsdnt_pgm_othr_sw",
        "rsdnt_pgm_pdtrc_sw",
        "bed_cnt",
        "crtfd_bed_cnt",
        "psych_unit_bed_cnt",
        "rehab_unit_bed_cnt",
        "oprtg_room_cnt",
        "endscpy_prcdr_rooms_cnt",
        "crdc_cthrtztn_prcdr_rooms_cnt",
        "tot_ofsite_emer_dept_cnt",
        "rn_cnt",
        "lpn_lvn_cnt",
        "nrs_prctnr_cnt",
        "crna_cnt",
    ),
    "cms_cc_hospital_general_information": (
        "facility_id",
        "provider_id",
        "state",
        "county_name",
        "county_parish",
        "zip_code",
        "hospital_type",
        "hospital_ownership",
        "emergency_services",
        "hospital_overall_rating",
        "hospital_overall_rating_footnote",
    ),
    "cms_cc_timely_and_effective_care_hospital": (
        "facility_id",
        "provider_id",
        "condition",
        "measure_id",
        "measure_name",
        "score",
        "sample",
        "footnote",
        "start_date",
        "end_date",
        "measure_start_date",
        "measure_end_date",
    ),
    # Care Compare windows: visits and deaths in the HAI-like layout with the older provider_id columns; HRRP keyed by measure_name.
    "cms_cc_unplanned_hospital_visits_hospital": D1_WINDOW_COLUMNS + ("number_of_patients", "number_of_patients_returned"),
    "cms_cc_complications_and_deaths_hospital": D1_WINDOW_COLUMNS,
    "cms_cc_hospital_readmissions_reduction_program_hospital": (
        "facility_id",
        "measure_name",
        "number_of_discharges",
        "footnote",
        "excess_readmission_ratio",
        "predicted_readmission_rate",
        "expected_readmission_rate",
        "number_of_readmissions",
        "start_date",
        "end_date",
    ),
    # HAC and value-based purchasing: HAC with both PSI-90 column names and a republished SIR; TPS with and without fiscal_year.
    "cms_cc_hac_reduction_program_hospital": (
        "facility_id",
        "fiscal_year",
        "psi_90_composite_value",
        "psi_90_composite",
        "psi_90_w_z_score",
        "psi_90_start_date",
        "psi_90_end_date",
        "clabsi_sir",
        "clabsi_w_z_score",
        "cauti_w_z_score",
        "ssi_w_z_score",
        "cdi_w_z_score",
        "mrsa_w_z_score",
        "hai_measures_start_date",
        "hai_measures_end_date",
        "total_hac_score",
        "total_hac_score_footnote",
        "total_hac_footnote",
        "payment_reduction",
        "payment_reduction_footnote",
    ),
    "cms_cc_hvbp_tps": (
        "fiscal_year",
        "facility_id",
        "provider_number",
        "unweighted_normalized_clinical_care_domain_score",
        "weighted_normalized_clinical_care_domain_score",
        "unweighted_normalized_clinical_outcomes_domain_score",
        "weighted_normalized_clinical_outcomes_domain_score",
        "unweighted_person_and_community_engagement_domain_score",
        "weighted_person_and_community_engagement_domain_score",
        "unweighted_normalized_safety_domain_score",
        "weighted_safety_domain_score",
        "unweighted_normalized_efficiency_and_cost_reduction_domain_score",
        "weighted_efficiency_and_cost_reduction_domain_score",
        "total_performance_score",
    ),
    # The maternal table has no provider_id and no measure_start_date.
    "cms_cc_maternal_health_hospital": ("facility_id", "measure_id", "measure_name", "score", "sample", "footnote", "start_date", "end_date"),
    "cms_cc_hcahps_hospital": (
        "facility_id",
        "provider_id",
        "hcahps_measure_id",
        "hcahps_question",
        "hcahps_answer_description",
        "patient_survey_star_rating",
        "patient_survey_star_rating_footnote",
        "hcahps_answer_percent",
        "hcahps_answer_percent_footnote",
        "hcahps_linear_mean_value",
        "number_of_completed_surveys",
        "number_of_completed_surveys_footnote",
        "survey_response_rate_percent",
        "survey_response_rate_percent_footnote",
        "start_date",
        "end_date",
        "measure_start_date",
        "measure_end_date",
    ),
    "cms_hospital_enrollments": ENROLLMENT_COLUMNS,
    "cms_hospital_owners": OWNER_COLUMNS,
    "cms_change_of_ownership": CHOW_COLUMNS,
    "hhs_capacity_csv": HHS_COLUMNS,
    "onc_pi_chpl_linkage_csv": ONC_CHPL_COLUMNS,
    "onc_pi_attestations_csv": ONC_ATTESTATION_COLUMNS,
    "hcai_finance_csv": HCAI_FINANCE_COLUMNS,
    "hcai_util_pages_csv": HCAI_UTIL_COLUMNS,
    "hcai_util_nonresponse_csv": HCAI_UTIL_COLUMNS,
    "illinois_report_card_csv": IL_COLUMNS,
    "hud_zip_county": HUD_COLUMNS,
    "county_adjacency": ADJACENCY_COLUMNS,
    "rucc": RUCC_COLUMNS,
    "ruca_tracts_2020": RUCA_TRACT_COLUMNS,
    "ruca_zip_2020": RUCA_ZIP_2020_COLUMNS,
    "ruca_zip_2010": RUCA_ZIP_2010_COLUMNS,
    "cms_hsa_csv": HSA_COLUMNS,
    "svi": SVI_COLUMNS,
    "sahie": SAHIE_COLUMNS,
    "bls_laus": BLS_COLUMNS,
    "places": PLACES_COLUMNS,
    "cms_geographic_variation_csv": GV_COLUMNS,
    "wonder_county_mortality": WONDER_COLUMNS,
    "cms_mmd_csv": MMD_COLUMNS,
    "hrsa_hpsa_detail": HPSA_COLUMNS,
    "hrsa_mua_detail": MUA_COLUMNS,
    "acs_dp02": ACS_COLUMNS.get("acs_dp02", ("geo_id", "name")),
    "acs_dp03": ACS_COLUMNS.get("acs_dp03", ("geo_id", "name")),
    "acs_dp04": ACS_COLUMNS.get("acs_dp04", ("geo_id", "name")),
    "acs_dp05": ACS_COLUMNS.get("acs_dp05", ("geo_id", "name")),
    "acs_s0101": ACS_COLUMNS.get("acs_s0101", ("geo_id", "name")),
    "acs_s0601": ACS_COLUMNS.get("acs_s0601", ("geo_id", "name")),
    "acs_s1701": ACS_COLUMNS.get("acs_s1701", ("geo_id", "name")),
    "acs_s2503": ACS_COLUMNS.get("acs_s2503", ("geo_id", "name")),
    "acs_s2701": ACS_COLUMNS.get("acs_s2701", ("geo_id", "name")),
    "acs_b16005": ACS_COLUMNS.get("acs_b16005", ("geo_id", "name")),
    "acs_b19013": ACS_COLUMNS.get("acs_b19013", ("geo_id", "name")),
    "acs_b25070": ACS_COLUMNS.get("acs_b25070", ("geo_id", "name")),
    "acs_b25091": ACS_COLUMNS.get("acs_b25091", ("geo_id", "name")),
    "acs_b26001": ACS_COLUMNS.get("acs_b26001", ("geo_id", "name")),
    "acs_c16001": ACS_COLUMNS.get("acs_c16001", ("geo_id", "name")),
    "acs_summary_b16005": ACS_COLUMNS.get("acs_summary_b16005", ("geo_id",)),
    "acs_summary_b19013": ACS_COLUMNS.get("acs_summary_b19013", ("geo_id",)),
    "acs_summary_b25070": ACS_COLUMNS.get("acs_summary_b25070", ("geo_id",)),
    "acs_summary_b25091": ACS_COLUMNS.get("acs_summary_b25091", ("geo_id",)),
    "acs_summary_b26001": ACS_COLUMNS.get("acs_summary_b26001", ("geo_id",)),
    "acs_summary_c16001": ACS_COLUMNS.get("acs_summary_c16001", ("geo_id",)),
}


def pos(ccn: str, category: str = "01", **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one POS row: the CCN, the provider category and any other bronze columns."""
    return (("prvdr_num", ccn), ("prvdr_ctgry_cd", category), *fields.items())


# Two POS snapshots. Codes with and without leading zeros, a county from short parts, a non-hospital category, a Veterans
# Health Administration CCN, a critical access CCN, a Canadian row with no county, Connecticut, a blank count, switches as
# Y/N and true/false, and a terminated hospital.
POS_DEC18 = (
    pos(
        "010001",
        prvdr_ctgry_sbtyp_cd="1",
        state_cd="AL",
        fips_state_cd="1",
        fips_cnty_cd="73",
        ssa_state_cd="01",
        ssa_cnty_cd="360",
        zip_cd="35233",
        gnrl_cntl_type_cd="4",
        pgm_trmntn_cd="00",
        bed_cnt="250",
        crtfd_bed_cnt="240",
        rn_cnt="100.5",
        rsdnt_pgm_alpthc_sw="Y",
        rsdnt_pgm_dntl_sw="N",
        icu_srvc_cd="1",
        orgnl_prtcptn_dt="19660701",
    ),
    pos("01001F", state_cd="AL", fips_state_cd="01", fips_cnty_cd="001", gnrl_cntl_type_cd="10", pgm_trmntn_cd="00", bed_cnt="100"),
    pos("011301", prvdr_ctgry_sbtyp_cd="11", state_cd="AL", fips_state_cd="01", fips_cnty_cd="003", pgm_trmntn_cd="00", bed_cnt="25"),
    pos("010100", category="02", state_cd="AL", pgm_trmntn_cd="00"),
    pos("990001", state_cd="CN", fips_state_cd="", fips_cnty_cd="", pgm_trmntn_cd="00"),
    pos("070001", state_cd="CT", fips_state_cd="09", fips_cnty_cd="001", pgm_trmntn_cd="00"),
    # No county but a ZIP that HUD splits between two counties.
    pos("010002", state_cd="DC", zip_cd="20001", pgm_trmntn_cd="00", bed_cnt=" "),
    # County fill in the 2018Q4 HUD quarter: a published county of another state (GA 13121) is invalid and filled from
    # ZIP 36003 (01001); a missing county filled from the same ZIP; a Connecticut ZIP that maps only to a planning region.
    pos("010021", state_cd="AL", fips_state_cd="13", fips_cnty_cd="121", zip_cd="36003", pgm_trmntn_cd="00"),
    pos("010024", state_cd="AL", zip_cd="36003", pgm_trmntn_cd="00"),
    pos("070021", state_cd="CT", zip_cd="06002", pgm_trmntn_cd="00"),
    # A ZIP the 2018Q4 quarter lists only with residential ratio 0: no residential county.
    pos("010025", state_cd="AL", zip_cd="36005", pgm_trmntn_cd="00"),
)
POS_MAR19 = (
    pos(
        "010001",
        prvdr_ctgry_sbtyp_cd="01",
        state_cd="AL",
        fips_state_cd="01",
        fips_cnty_cd="073",
        pgm_trmntn_cd="00",
        bed_cnt="255",
        rn_cnt="101",
        rsdnt_pgm_alpthc_sw="true",
        rsdnt_pgm_dntl_sw="false",
    ),
    pos("010002", state_cd="AL", pgm_trmntn_cd="01", trmntn_exprtn_dt="20190115", bed_cnt="50"),
    # No HUD quarter is in force on 2019-03-31: the county stays null.
    pos("010023", state_cd="AL", zip_cd="36003", pgm_trmntn_cd="00"),
)
# The snapshot before the 2021 window: a critical access, a Veterans Health Administration, a Connecticut, a Canadian and a
# Maryland row; 010009 has HAI rows and a CMI but no POS row.
POS_DEC20 = (
    pos("010001", prvdr_ctgry_sbtyp_cd="01", state_cd="AL", fips_state_cd="01", fips_cnty_cd="073", pgm_trmntn_cd="00", bed_cnt="260"),
    pos("010005", prvdr_ctgry_sbtyp_cd="01", state_cd="AL", fips_state_cd="01", fips_cnty_cd="089", pgm_trmntn_cd="00", bed_cnt="120"),
    pos("011301", prvdr_ctgry_sbtyp_cd="11", state_cd="AL", fips_state_cd="01", fips_cnty_cd="003", pgm_trmntn_cd="00", bed_cnt="25"),
    pos("01001F", state_cd="AL", fips_state_cd="01", fips_cnty_cd="001", pgm_trmntn_cd="00", bed_cnt="100"),
    # A Connecticut ZIP that HUD places in a planning region.
    pos("070001", prvdr_ctgry_sbtyp_cd="01", state_cd="CT", fips_state_cd="09", fips_cnty_cd="001", zip_cd="06001", pgm_trmntn_cd="00", bed_cnt="300"),
    # A ZIP whose HUD rows are in another state stays without a county.
    pos("990001", state_cd="CN", zip_cd="35004", pgm_trmntn_cd="00"),
    pos("210001", prvdr_ctgry_sbtyp_cd="01", state_cd="MD", fips_state_cd="24", fips_cnty_cd="005", pgm_trmntn_cd="00", bed_cnt="200"),
    # 010006's only snapshot ends 36 months after its 2018 window starts: too far to carry.
    pos("010006", prvdr_ctgry_sbtyp_cd="01", state_cd="AL", fips_state_cd="01", fips_cnty_cd="089", pgm_trmntn_cd="00", bed_cnt="80"),
    # Quarter boundary: the 2020Q4 quarter in force does not list ZIP 35005, so the 2021Q1 county (01009) that starts
    # the next day is not used and the county stays null (no residential county).
    pos("010022", state_cd="AL", zip_cd="35005", pgm_trmntn_cd="00"),
)
# HAI rows for the 2021 calendar-year window, and one rolling window that is not a spine year.
HAI_SPINE = (
    "010001|HAI_1_SIR|01/01/2021|12/31/2021|0.4",
    "010005|HAI_1_SIR|01/01/2021|12/31/2021|0.6",
    "010005|HAI_1_SIR|04/01/2020|03/31/2021|0.7",
    "011301|HAI_1_SIR|01/01/2021|12/31/2021|0.5",
    "01001F|HAI_1_SIR|01/01/2021|12/31/2021|0.3",
    "070001|HAI_1_SIR|01/01/2021|12/31/2021|0.9",
    "990001|HAI_1_SIR|01/01/2021|12/31/2021|1.0",
    "010009|HAI_1_SIR|01/01/2021|12/31/2021|1.1",
    "210001|HAI_1_SIR|01/01/2021|12/31/2021|0.8",
    # 010005's 2019 window comes before its first snapshot; 011301's 2020 window falls between two snapshots.
    "010005|HAI_1_SIR|01/01/2019|12/31/2019|0.6",
    "011301|HAI_1_SIR|01/01/2020|12/31/2020|0.5",
    "010006|HAI_1_SIR|01/01/2018|12/31/2018|0.6",
)
# 070001's 2021 window with every HAI_1 part, HAI_2 published as counts without a SIR (a footnote with
# its text), HAI_3 and HAI_6 as other tokens; 210001's HAI_5 SIR from a release after the last 2015-baseline review is held.
HAI_OUTCOME = (
    "070001|HAI_1_CILOWER|01/01/2021|12/31/2021|0.5",
    "070001|HAI_1_CIUPPER|01/01/2021|12/31/2021|1.5",
    "070001|HAI_1_NUMERATOR|01/01/2021|12/31/2021|9|3",
    "070001|HAI_1_ELIGCASES|01/01/2021|12/31/2021|10.000",
    "070001|HAI_1_DOPC|01/01/2021|12/31/2021|1000",
    "070001|HAI_2_SIR|01/01/2021|12/31/2021|Not Available|13 - Results cannot be calculated for this reporting period.|Not Available",
    "070001|HAI_2_CILOWER|01/01/2021|12/31/2021|Not Available|13",
    "070001|HAI_2_CIUPPER|01/01/2021|12/31/2021|Not Available|13",
    "070001|HAI_2_NUMERATOR|01/01/2021|12/31/2021|0",
    "070001|HAI_2_ELIGCASES|01/01/2021|12/31/2021|0.412",
    "070001|HAI_2_DOPC|01/01/2021|12/31/2021|800",
    "070001|HAI_3_SIR|01/01/2021|12/31/2021|--|3, 13|No Different than National Benchmark",
    "070001|HAI_6_SIR|01/01/2021|12/31/2021|N/A|12",
)
# Two files of one release date. They agree on 990001's HAI_3 row, which gives one window row, and disagree on its HAI_4 score and its HAI_6 footnote, which
# are held. A 5-digit hospital ID is padded and an ID that is no hospital ID is held.
HAI_RELEASE_A = (
    "990001|HAI_4_SIR|01/01/2021|12/31/2021|0.4",
    "990001|HAI_3_SIR|01/01/2021|12/31/2021|0.5|5",
    "990001|HAI_6_SIR|01/01/2021|12/31/2021|0.3|5",
    "10007|HAI_1_SIR|01/01/2021|12/31/2021|0.2",
    "01-007|HAI_1_SIR|01/01/2021|12/31/2021|0.2",
)
HAI_RELEASE_B = (
    "990001|HAI_4_SIR|01/01/2021|12/31/2021|0.6",
    "990001|HAI_3_SIR|01/01/2021|12/31/2021|0.5|5",
    "990001|HAI_6_SIR|01/01/2021|12/31/2021|0.3|13",
)
# Three files of one latest publication date. Two were first published before the last 2015-baseline review, the third is new and its digest lies between
# theirs. Each earlier file agrees with the new one on one SIR of 210001, so the kept row is the earlier file's in both digest orders.
HAI_REPUBLISHED_HIGH = ("210001|HAI_2_SIR|01/01/2021|12/31/2021|0.75",)
HAI_REPUBLISHED_LOW = ("210001|HAI_3_SIR|01/01/2021|12/31/2021|0.85",)
HAI_NEW = HAI_REPUBLISHED_HIGH + HAI_REPUBLISHED_LOW
GROUP_AL1 = (
    Stored("cms_hai_hospital", "h13", "2025-11-26", "HAI_Republished_High.csv", sha("c7"), 1, content=HAI_REPUBLISHED_HIGH),
    Stored("cms_hai_hospital", "h14", "2026-11-25", "HAI_Republished_High.csv", sha("c7"), 1, content=HAI_REPUBLISHED_HIGH),
    Stored("cms_hai_hospital", "h15", "2025-11-26", "HAI_Republished_Low.csv", sha("c3"), 1, content=HAI_REPUBLISHED_LOW),
    Stored("cms_hai_hospital", "h16", "2026-11-25", "HAI_Republished_Low.csv", sha("c3"), 1, content=HAI_REPUBLISHED_LOW),
    Stored("cms_hai_hospital", "h17", "2026-11-25", "HAI_New.csv", sha("c5"), len(HAI_NEW), content=HAI_NEW),
    Stored("cms_hai_hospital", "h09", "2022-06-01", "HAI_Outcome_Fixture.csv", sha("a7"), len(HAI_OUTCOME), content=HAI_OUTCOME),
    Stored("cms_hai_hospital", "h10", "2026-09-01", "HAI_Late_Fixture.csv", sha("a8"), 1, content=("210001|HAI_5_SIR|01/01/2021|12/31/2021|0.7",)),
    Stored("cms_hai_hospital", "h11", "2022-06-01", "HAI_Conflict_A.csv", sha("a9"), len(HAI_RELEASE_A), content=HAI_RELEASE_A),
    Stored("cms_hai_hospital", "h12", "2022-06-01", "HAI_Conflict_B.csv", sha("b9"), len(HAI_RELEASE_B), content=HAI_RELEASE_B),
)
# Each POS file's catalog coverage, as the receipts give it.
POS_PERIODS = {"pa": ("2018-10-01", "2018-12-31"), "pb": ("2019-01-01", "2019-03-31"), "pc": ("2020-10-01", "2020-12-31")}
# Each owner, enrollment and change-of-ownership file's release label and catalog period, as the receipts give them.
OWNERSHIP_PERIODS = {
    "e1": ("Hospital Enrollments : 2024-01-01", "2024-01-01", "2024-01-31"),
    "o1": ("Hospital All Owners : 2025-05-01", "2025-05-01", "2025-05-31"),
    "x1": ("Hospital Change of Ownership : 2023-12-01", "2023-10-01", "2023-12-31"),
    "ow1": ("Hospital All Owners : 2022-11-14", "2022-11-01", "2022-11-30"),
    "ow0": ("Hospital All Owners : 2020-07-01", "2020-07-01", "2020-07-31"),
    "ow2": ("Hospital All Owners : 2025-04-01", "2025-04-01", "2025-04-30"),
    "ow9": ("Hospital All Owners : 2025-06-01", "2025-06-01", "2025-06-30"),
    "en1": ("Hospital Enrollments : 2022-11-01", "2022-11-01", "2022-11-30"),
    "xw1": ("Hospital Change of Ownership : 2022-03-31", "2022-01-01", "2022-03-31"),
    "xw2": ("Hospital Change of Ownership : 2022-09-30", "2022-07-01", "2022-09-30"),
    "xw3": ("Hospital Change of Ownership : 2022-12-31", "2022-10-01", "2022-12-31"),
}
CMI_HEADER = "Provider No.\tCase Mix Index (CMI)\tTotal Cases\tTotal Relative Weights"
CMI_SHEET_HEADER = "Provider No.|Case Mix Index (CMI)|Total Cases|Total Relative Weights"
CN_SHEET, FR_SHEET = "MPR CMIs (CN)", "MPR CMIs (FR)"
COMBINED_WORKBOOK, OTHER_COMBINED_WORKBOOK, ONE_STAGE_WORKBOOK = sha("t2_workbook"), sha("t3_workbook"), sha("t6_workbook")
COMBINED_ROWS = (
    f"{CN_SHEET}:{CMI_SHEET_HEADER}",
    f"{CN_SHEET}:010001|1.8688|4524.0|8454.4376",
    f"{CN_SHEET}:010005|1.5|1000.0|1500.0",
    f"{CN_SHEET}:010006|1.7|2000.0|3400.0",
    f"{FR_SHEET}:{CMI_SHEET_HEADER}",
    f"{FR_SHEET}:010001|1.8688|4524.0|8454.4376",
    f"{FR_SHEET}:010005|1.4|1000.0|1400.0",
)
ONE_SHEET_ROWS = (f"{FR_SHEET}:{CMI_SHEET_HEADER}", f"{FR_SHEET}:010001|1.6|1000.0|1600.0")
CMI_HEADER_2007 = "Provider Number\tSum of Relative Weights\tTransfer Adjusted Cases\tTransfer Adjusted CMI\tUnadjusted Cases\tUnadjusted CMI"
CMI_HEADER_2011 = "Provider ID\tCases\tTotal Case Mix\tCMI\tTransfer Adjusted Cases\tTransfer Adjusted Case Mix\tTransfer Adjusted CMI"
GROUP_A = (
    Stored("cms_provider_of_services", "pa", "CMS_POS__fixture_a", "POS_OTHER_DEC18.csv", sha("t1"), len(POS_DEC18), "CMS_POS__fixture_a", records=POS_DEC18),
    Stored("cms_provider_of_services", "pb", "CMS_POS__fixture_b", "POS_OTHER_MAR19.csv", sha("t2"), len(POS_MAR19), "CMS_POS__fixture_b", records=POS_MAR19),
    Stored(
        "cms_cc_hospital_general_information",
        "g1",
        "2024-01-31",
        "hospitals_2024-01-31.zip!Hospital_General_Information.csv",
        sha("u1"),
        2,
        records=(
            (
                ("facility_id", "010001"),
                ("state", "AL"),
                ("hospital_type", "Acute Care Hospitals"),
                ("hospital_ownership", "Proprietary"),
                ("emergency_services", "Yes"),
                ("hospital_overall_rating", "4"),
            ),
            (
                ("facility_id", "010005"),
                ("state", "AL"),
                ("hospital_type", "Critical Access Hospitals"),
                ("emergency_services", "No"),
                ("hospital_overall_rating", "Not Available"),
                ("hospital_overall_rating_footnote", "16"),
            ),
        ),
    ),
    Stored(
        "cms_hospital_enrollments",
        "e1",
        "ENROLL__fixture",
        "Hospital_Enrollments_2024.01.05.csv",
        sha("u2"),
        1,
        records=((("ccn", "010001"), ("enrollment_id", "O20000000001")),),
    ),
    Stored(
        "cms_hospital_owners",
        "o1",
        "CMS_OWNERS__fixture",
        "organisation_owners.csv",
        sha("u3"),
        1,
        records=((("enrollment_id", "O20000000001"), ("type_owner", "O"), ("private_equity_company_owner", "N")),),
    ),
    Stored(
        "cms_change_of_ownership",
        "x1",
        "CMS_CHOW__fixture",
        "Hospital_CHOW_2024.01.05.csv",
        sha("u4"),
        1,
        records=((("ccn_buyer", "010001"), ("ccn_seller", "010001"), ("effective_date", "01/01/2023")),),
    ),
    # CMI: quoted thousands and a blank footer line in the current layout; a headerless fixed-width proposed
    # file whose extra CCN gets no CMI because the year has a final file.
    Stored(
        "cms_ipps_text_lines",
        "q1",
        "main-cmi-ipps__q1",
        "FY18 CMIs - V35 Billed DRGs (FR 2020).txt",
        sha("q1"),
        4,
        "main-cmi-ipps__q1",
        content=(CMI_HEADER, '010001\t1.9186\t"7,072"\t"13,568.39"', '010005\t1.3810\t"3,140"\t"4,336.49"', ""),
    ),
    Stored(
        "cms_ipps_text_lines",
        "q2",
        "main-cmi-ipps__q2",
        "FY18 CMIs - V35 Billed DRGs (NPRM 2020).txt",
        sha("q2"),
        2,
        "main-cmi-ipps__q2",
        content=("010001 07042 01.9188 13511.8844", "010007 01000 01.2000 01200.0000"),
    ),
    # A correction notice supersedes the final file of its rule year, CCN by file, not by row.
    Stored(
        "cms_ipps_text_lines",
        "q3",
        "main-cmi-ipps__q3",
        "FY23 CMIs - V40 Billed DRGs (CN 2025).txt",
        sha("q3"),
        2,
        "main-cmi-ipps__q3",
        content=(CMI_HEADER, "010001\t2.0542\t4209\t8646.1878"),
    ),
    Stored(
        "cms_ipps_text_lines",
        "q4",
        "main-cmi-ipps__q4",
        "FY23 CMIs - V40 Billed DRGs (FR 2025).txt",
        sha("q4"),
        3,
        "main-cmi-ipps__q4",
        content=(CMI_HEADER, '010001\t2.0540\t"4,209"\t"8,645.29"', '010005\t1.5456\t"1,479"\t"2,285.89"'),
    ),
    # Transfer-adjusted columns beside the unadjusted ones: the unadjusted CMI is read.
    Stored(
        "cms_ipps_text_lines",
        "q5",
        "main-cmi-ipps__q5",
        "CMIs FN07 Sept.txt",
        sha("q5"),
        2,
        "main-cmi-ipps__q5",
        content=(CMI_HEADER_2007, "010001\t15192.4568\t10032.7312\t1.4815\t10147\t1.4972"),
    ),
    # Two final files of one rule year: a CCN whose CMIs differ, or whose data years differ, is held.
    Stored(
        "cms_ipps_text_lines",
        "q6",
        "main-cmi-ipps__q6",
        "Provider_CMI_V28_Final.txt",
        sha("q6"),
        4,
        "main-cmi-ipps__q6",
        content=(
            CMI_HEADER_2011,
            "010001\t8178\t13823.4333\t1.690319553\t8086.135317\t13532.49007\t1.673542371",
            "010005\t2232\t2830.1339\t1.267981138\t2199.355254\t2772.443294\t1.260570928",
            "010006\t5000\t8000\t1.6\t4950\t7900\t1.59596",
        ),
    ),
    Stored(
        "cms_ipps_text_lines",
        "q7",
        "main-cmi-ipps__q7",
        "FY19 CMIs - V36 Billed DRGs (FR 2021).txt",
        sha("q7"),
        3,
        "main-cmi-ipps__q7",
        content=(CMI_HEADER, '010001\t1.9837\t"6,752"\t"13,394.11"', "010006\t1.6000\t5000\t8000.00"),
    ),
    # A workbook-only file with a CCN that lost its leading zero; a non-CMI file in a CMI snapshot; a year whose
    # only file has no rule stage.
    Stored(
        "cms_ipps_sheet_rows",
        "q8",
        "main-cmi-ipps__q8",
        "FY25 CMIs - V42 Billed DRGs (FR 2027).xls",
        sha("q8"),
        2,
        "main-cmi-ipps__q8",
        content=("MPR CMIs:Provider No.|Case Mix Index (CMI)|Total Cases|Total Relative Weights", "MPR CMIs:10001|1.8688|4524.0|8454.4376"),
    ),
    Stored(
        "cms_ipps_text_lines",
        "q9",
        "main-cmi-ipps__q9",
        "FY26_January_PUF.20250131.OccMix Data PUF.txt",
        sha("q9"),
        2,
        "main-cmi-ipps__q9",
        content=("PROV\tMAC", "010001\t10001"),
    ),
    Stored("cms_ipps_text_lines", "r1", "main-cmi-ipps__r1", "CMIF11.txt", sha("r1"), 1, "main-cmi-ipps__r1", content=("010001 07913 01.751124 13856.646",)),
    # The spine: a POS snapshot before the 2021 window, its HAI rows, the FY 2020 data year published only in a proposed rule
    # (where 010005 is listed twice with different CMIs, so it is held) and the FY 2021 data year of the same rule's final file;
    # a data year in two rules takes the later rule.
    Stored("cms_provider_of_services", "pc", "CMS_POS__fixture_c", "POS_OTHER_DEC20.csv", sha("t3"), len(POS_DEC20), "CMS_POS__fixture_c", records=POS_DEC20),
    Stored("cms_hai_hospital", "h08", "2022-06-01", "HAI_Spine_Fixture.csv", sha("a6"), len(HAI_SPINE), content=HAI_SPINE),
    Stored(
        "cms_ipps_text_lines",
        "s1",
        "main-cmi-ipps__s1",
        "FY20 CMIs - V37 Billed DRGs (PR 2023).txt",
        sha("s1"),
        7,
        "main-cmi-ipps__s1",
        content=(
            CMI_HEADER,
            "010001\t2.0352\t4818\t9805.71",
            "010005\t1.6864\t1950\t3288.40",
            "070001\t1.5000\t1000\t1500.00",
            "010009\t1.2000\t500\t600.00",
            "010005\t1.7000\t2000\t3400.00",
            "210001\t1.8000\t1000\t1800.00",
        ),
    ),
    Stored(
        "cms_ipps_text_lines",
        "s2",
        "main-cmi-ipps__s2",
        "FY21 CMIs - V38 Billed DRGs (FR 2023).txt",
        sha("s2"),
        2,
        "main-cmi-ipps__s2",
        content=(CMI_HEADER, '010001\t2.0375\t"4,837"\t"9,855.42"'),
    ),
    Stored(
        "cms_ipps_text_lines",
        "s3",
        "main-cmi-ipps__s3",
        "FY19 CMIs - V36 Billed DRGs (FR 2022).txt",
        sha("s3"),
        3,
        "main-cmi-ipps__s3",
        content=(CMI_HEADER, '010001\t1.9837\t"6,752"\t"13,394.11"', "010006\t1.7000\t5000\t8500.00"),
    ),
    # A correction text beside one workbook that holds the correction and the final data, one per sheet: the correction
    # sheet has one more hospital and one changed CMI.
    Stored(
        "cms_ipps_text_lines",
        "t1",
        "main-cmi-ipps__t1",
        "FY25 CMIs - V42 Billed DRGs (CN 2027).txt",
        sha("t1_cn_text"),
        4,
        "main-cmi-ipps__t1",
        content=(CMI_HEADER, '010001\t1.8688\t"4,524"\t"8,454.4376"', "010005\t1.5000\t1000\t1500.0000", "010006\t1.7000\t2000\t3400.0000"),
    ),
    Stored(
        "cms_ipps_sheet_rows",
        "t2",
        "main-cmi-ipps__t1",
        "FY25 CMIs V42 Billed DRGs FR and CN 2027.xls",
        COMBINED_WORKBOOK,
        7,
        "main-cmi-ipps__t1",
        content=COMBINED_ROWS,
    ),
    # Another workbook of two stages has a sheet of the same name with another stage.
    Stored(
        "cms_ipps_sheet_rows",
        "t3",
        "main-cmi-ipps__t3",
        "FY24 CMIs V41 Billed DRGs FR and PR 2026.xls",
        OTHER_COMBINED_WORKBOOK,
        2,
        "main-cmi-ipps__t3",
        content=ONE_SHEET_ROWS,
    ),
    # The workbook of two stages published again for another year under a name of one stage, which its rows keep.
    Stored(
        "cms_ipps_sheet_rows",
        "t4",
        "main-cmi-ipps__t4",
        "FY25 CMIs - V42 Billed DRGs (PR 2026).xls",
        COMBINED_WORKBOOK,
        7,
        "main-cmi-ipps__t4",
        content=COMBINED_ROWS,
    ),
)


def with_record(item: Stored, record: tuple[tuple[str, str], ...]) -> Stored:
    """Return a wide-table object with one more row."""
    return replace(item, records=(*item.records, record), rows=item.rows + 1)


def cc(**fields: str) -> tuple[tuple[str, str], ...]:
    """Return one Care Compare row from its bronze columns."""
    return tuple(fields.items())


DATES_2022 = {"start_date": "01/01/2022", "end_date": "12/31/2022"}
DATES_2019 = {"start_date": "01/01/2019", "end_date": "12/31/2019"}
OLD_DATES_2022 = {"measure_start_date": "01/01/2022", "measure_end_date": "12/31/2022"}
# Care Compare measure windows and a second Hospital General Information file on the same release date.
GROUP_B = (
    # Timely and effective care: a later release revises a value; an older layout (provider_id, measure_start_date); a date
    # that does not parse; two files on one release date that disagree.
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te1",
        "2024-01-31",
        "Timely_and_Effective_Care-Hospital.csv",
        sha("w1"),
        3,
        records=(
            cc(facility_id="010001", measure_id="OP_18b", condition="Emergency Department", score="150", sample="300", **DATES_2022),
            cc(facility_id="010001", measure_id="SEP_1", score="55", sample="80", **DATES_2022),
            cc(facility_id="010002", measure_id="EDV", score="high", **DATES_2022),
        ),
    ),
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te2",
        "2024-04-30",
        "timely_effective_older_layout.csv",
        sha("w2"),
        3,
        records=(
            cc(provider_id="010001", measure_id="OP_18b", score="152", sample="310", **OLD_DATES_2022),
            cc(provider_id="010003", measure_id="SEP_1", score="40", measure_start_date="13/45/2022", measure_end_date="12/31/2022"),
            cc(provider_id="010001", measure_id="SEP_1", score="56", **OLD_DATES_2022),
        ),
    ),
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te3",
        "2024-04-30",
        "Timely_and_Effective_Care-Hospital_supplement.csv",
        sha("w3"),
        1,
        records=(cc(facility_id="010001", measure_id="SEP_1", score="57", **DATES_2022),),
    ),
    # Maternal health: start_date and end_date only.
    Stored(
        "cms_cc_maternal_health_hospital",
        "mt1",
        "2025-10-01",
        "Maternal_Health-Hospital.csv",
        sha("w4"),
        3,
        records=(
            cc(facility_id="010001", measure_id="SM_7", score="Yes", start_date="01/01/2023", end_date="12/31/2023"),
            cc(facility_id="010001", measure_id="PC_02", score="30", sample="100", start_date="01/01/2023", end_date="12/31/2023"),
            cc(facility_id="10007", measure_id="PC_02", score="31", sample="50", start_date="01/01/2023", end_date="12/31/2023"),
        ),
    ),
    # HCAHPS: each value column stays apart; the facility-level counts repeat on every row.
    Stored(
        "cms_cc_hcahps_hospital",
        "hc1",
        "2024-01-31",
        "HCAHPS-Hospital.csv",
        sha("w5"),
        3,
        records=(
            cc(facility_id="10007", hcahps_measure_id="H_COMP_1_A_P", hcahps_answer_percent="70", **DATES_2022),
            cc(
                facility_id="010001",
                hcahps_measure_id="H_STAR_RATING",
                patient_survey_star_rating="4",
                hcahps_answer_percent="Not Applicable",
                number_of_completed_surveys="507",
                survey_response_rate_percent="21",
                **DATES_2022,
            ),
            cc(
                facility_id="010001",
                hcahps_measure_id="H_COMP_1_A_P",
                hcahps_answer_percent="80",
                number_of_completed_surveys="507",
                survey_response_rate_percent="21",
                **DATES_2022,
            ),
        ),
    ),
    # A second Hospital General Information file on the same release date, in the older provider_id layout.
    Stored(
        "cms_cc_hospital_general_information",
        "g2",
        "2024-01-31",
        "Hospital General Information.csv",
        sha("u5"),
        1,
        records=(
            (
                ("provider_id", "010001"),
                ("state", "AL"),
                ("hospital_type", "Acute Care Hospitals"),
                ("emergency_services", "Yes"),
                ("hospital_overall_rating", "3"),
            ),
        ),
    ),
)


# Cost reports: a full year with every ratio's inputs, scientific notation, a negative amount and a ZIP with a
# trailing hyphen; a short report with zero denominators and a ZIP+4; a second report of one CCN in one fiscal year, with a
# 9-digit ZIP and NA; a full year that starts in November, counted in the next fiscal year.
COSTS_2023 = (
    cc(
        rpt_rec_num="100001",
        provider_ccn="010001",
        fiscal_year_begin_date="10/01/2022",
        fiscal_year_end_date="09/30/2023",
        zip_code="35233-",
        rural_versus_urban="U",
        type_of_control="2",
        provider_type="1",
        number_of_beds="250",
        total_bed_days_available="91250",
        total_days_v_xviii_xix_unknown="73000",
        total_days_title_xviii="36500",
        total_days_title_xix="7300",
        total_discharges_v_xviii_xix_unknown="14600",
        fte_employees_on_payroll="1500.5",
        contract_labor_direct_patient_care="4380000",
        net_patient_revenue="500000000",
        net_income_from_service_to_patients="62000000",
        less_total_operating_expense="438000000",
        total_salaries_from_worksheet_a="219000000",
        total_current_assets="200000000",
        total_current_liabilities="100000000",
        total_liabilities="300000000",
        total_assets="600000000",
        cash_on_hand_and_in_banks="36000000",
        cost_of_charity_care="5000000",
        cost_of_uncompensated_care="8000000",
        total_costs="400000000",
        net_revenue_from_medicaid="50000000",
        cost_to_charge_ratio="2.5E-1",
        total_bad_debt_expense="-10",
    ),
    cc(
        rpt_rec_num="100002",
        provider_ccn="010002",
        fiscal_year_begin_date="01/01/2023",
        fiscal_year_end_date="06/30/2023",
        zip_code="35233-1234",
        rural_versus_urban="R",
        number_of_beds="0",
        total_bed_days_available="0",
        fte_employees_on_payroll="100",
        total_current_assets="10",
        total_current_liabilities="0",
    ),
    cc(
        rpt_rec_num="100003",
        provider_ccn="010001",
        fiscal_year_begin_date="07/01/2023",
        fiscal_year_end_date="09/30/2023",
        zip_code="352331234",
        rural_versus_urban="NA",
    ),
)
COSTS_2022 = (
    cc(rpt_rec_num="090001", provider_ccn="010001", fiscal_year_begin_date="10/01/2021", fiscal_year_end_date="09/30/2022"),
    cc(rpt_rec_num="090002", provider_ccn="010005", fiscal_year_begin_date="11/15/2021", fiscal_year_end_date="11/14/2022"),
)


# IPPS impact files: a title row over a long-name header with every mapped field, SAS dots, blanks, leading
# spaces and a footer row; a comma-separated file with a comma inside a quoted name and the pre-FY 2011 wage index; a
# workbook with a final-rule sheet, a correction-notice sheet with revised columns and lost leading zeros, and a description
# sheet; a headerless file and a policy alternative, both excluded by family.
IMPACT_2026_HEADER = (
    "Provider Number\tName\tGeographic Labor Market Area\tURGEO\tFY 2026 Wage Index\tBeds\tAverage Daily Census\t"
    "Resident to Bed Ratio\tRDAY\tDSHPCT\tMedicare Percentage\tMedicaid Percentage\tTCHOP\tTCHCP\tBILLS"
)
IMPACT_2026 = (
    "FY 2026 IPPS Impact File -  Final Rule (August 2025)\t\t\t",
    IMPACT_2026_HEADER,
    "010001\tSoutheast Health Medical Center\t20020\tOURBAN\t0.9049\t400\t300\t0.0655\t0.05496\t0.2752\t0.187\t0.013\t0.0298\t0.05731\t3952",
    "010005\tMarshall Medical Center\t01\tRURAL\t0.8\t100\t.\t\t0.1\t.\t \t0.02\t0\t0\t  1200",
    "Total\t\t\t\t\t\t\t",
)
IMPACT_2009 = (
    "Provider Number,Name,Geographic Labor Market Area,URGEO,Post Reclass Wage Index,BEDS,Average Daily Census,"
    "Resident to Bed Ratio,DSHPCT,MCR_PCT,TCHOP,TCHCP,BILLS",
    '010001,"ALPHA, INC",20020,OURBAN,0.8401,370,242,0.28515,0.1274,27.3%,0.05944,0.028,10216',
)
IMPACT_2015_WORKBOOK = (
    "impact_puf15:Provider Number|Name|FY 2015 Wage Index|BILLS|Beds",
    "impact_puf15:10001|ALPHA|0.75|500|50",
    "impact_puf15-Sept CN:Provider Number|Name|Revised under correction notice: FY 2015 Wage Index|Revised under correction notice: BILLS|Beds",
    "impact_puf15-Sept CN:10001|ALPHA|0.76|510|50",
    "Variable Description:Variable|Description",
    "Variable Description:BEDS|Number of beds",
)
GROUP_B3 = (
    # A CCN repeated within one release is held.
    Stored(
        "cms_ipps_text_lines",
        "p06",
        "CMS_IPPS__q",
        "FY 2025 IPPS Final Rule Impact File.txt",
        sha("im6"),
        4,
        content=("Provider Number\tBeds", "010009\t10", "010009\t10", "010010\t20"),
    ),
    Stored("cms_ipps_text_lines", "p01", "CMS_IPPS__q", "FY 2026 IPPS Final Rule Impact File.txt", sha("im1"), 5, content=IMPACT_2026),
    Stored("cms_ipps_text_lines", "p02", "CMS_IPPS__q", "imppuf09_080929.csv", sha("im2"), 2, content=IMPACT_2009),
    Stored("cms_ipps_sheet_rows", "p03", "CMS_IPPS__q", "FY 2015 IPPS Final Rule Impact PUF-CN.xlsx", sha("im3"), 6, content=IMPACT_2015_WORKBOOK),
    Stored("cms_ipps_text_lines", "p04", "CMS_IPPS__q", "IMPFIL00.txt", sha("im4"), 1, content=("010001 SOUTHEAST 198 400 8041.25",)),
    Stored(
        "cms_ipps_text_lines",
        "p05",
        "CMS_IPPS__q",
        "FY 2023 IPPS Proposed Rule Impact File - Alternative Considered.txt",
        sha("im5"),
        2,
        content=("Provider Number\tName\tFY 2023 Wage Index", "010001\tAlpha\t0.8"),
    ),
)


# Medicare inpatient: a provider summary with every measure input, a suppressed race count and blank
# chronic-condition shares; a provider with suppressed totals; a data year in a lower-case file name; DRG cells for the
# sepsis share.
MUP_2023_FULL = cc(
    rndrng_prvdr_ccn="010001",
    rndrng_prvdr_state_abrvtn="AL",
    tot_benes="1000",
    tot_dschrgs="1500",
    tot_days="7500",
    tot_cvrd_days="7400",
    bene_avg_age="74.5",
    bene_avg_risk_scre="1.8",
    bene_age_lt_65_cnt="100",
    bene_age_65_74_cnt="400",
    bene_age_75_84_cnt="300",
    bene_age_gt_84_cnt="200",
    bene_feml_cnt="550",
    bene_male_cnt="450",
    bene_race_wht_cnt="700",
    bene_race_black_cnt="200",
    bene_race_api_cnt="30",
    bene_race_hspnc_cnt="50",
    bene_race_othr_cnt="20",
    bene_dual_cnt="250",
    bene_ndual_cnt="750",
    bene_cc_ph_diabetes_v2_pct="0.35",
    bene_cc_ph_ckd_v2_pct="0.4",
    bene_cc_bh_depress_v1_pct="0.3",
)
MUP_2023_SUPPRESSED = cc(rndrng_prvdr_ccn="010005", rndrng_prvdr_state_abrvtn="AL", tot_dschrgs="12")
GROUP_B4 = (
    Stored(
        "cms_medicare_inpatient_by_provider",
        "mp1",
        "CMS_MEDICARE_PROVIDER__a",
        "MUP_INP_RY25_P04_V10_DY23_Prv.CSV",
        sha("mp1"),
        2,
        records=(MUP_2023_FULL, MUP_2023_SUPPRESSED),
    ),
    Stored(
        "cms_medicare_inpatient_by_provider",
        "mp2",
        "CMS_MEDICARE_PROVIDER__a",
        "mup_inp_ry26_p04_v10_dy24_prv.csv",
        sha("mp2"),
        1,
        records=(cc(rndrng_prvdr_ccn="010001", tot_benes="900", tot_dschrgs="1350"),),
    ),
    # The DRG file of a data year can come from an earlier release than its provider file, as for data years 2013 to
    # 2021 (provider release 2024, DRG release 2023).
    Stored(
        "cms_medicare_inpatient_by_drg",
        "md1",
        "CMS_MUP_DRG__a",
        "MUP_INP_RY24_P03_V10_DY23_PrvSvc.CSV",
        sha("md1"),
        4,
        records=(
            cc(rndrng_prvdr_ccn="010001", drg_cd="871", tot_dschrgs="60"),
            cc(rndrng_prvdr_ccn="010001", drg_cd="872", tot_dschrgs="30"),
            cc(rndrng_prvdr_ccn="010001", drg_cd="470", tot_dschrgs="100"),
            cc(rndrng_prvdr_ccn="010005", drg_cd="871", tot_dschrgs="12"),
        ),
    ),
)


# windows that end before the 2019 and 2021 HAI windows start (two for OP_18b, so the later one wins),
# a C141 spelling in another case, two files on one release date that disagree on 010005's 2020 OP_18b window (held in
# staging) and on the sample of its SEP_1 window (held) and agree on its EDV window (one row), an overall rating released before the 2021 window
# and two files on one later date that disagree for 010005.
DATES_2018 = {"start_date": "01/01/2018", "end_date": "12/31/2018"}
DATES_2020 = {"start_date": "01/01/2020", "end_date": "12/31/2020"}
GROUP_AL2 = (
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te_al2a",
        "2021-03-31",
        "Timely_and_Effective_Care-Hospital_al2.csv",
        sha("z6"),
        7,
        records=(
            cc(facility_id="010001", measure_id="OP_18b", score="130", **DATES_2018),
            cc(facility_id="010001", measure_id="OP_18b", score="145", **DATES_2020),
            cc(facility_id="010001", measure_id="EDV", score="Low", **DATES_2020),
            cc(facility_id="010005", measure_id="OP_18b", score="120", **DATES_2020),
            cc(facility_id="010005", measure_id="SEP_1", score="60", sample="90", **DATES_2020),
            cc(facility_id="010005", measure_id="EDV", score="Low", **DATES_2020),
            cc(facility_id="10007", measure_id="OP_18b", score="99", **DATES_2020),
        ),
    ),
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te_al2b",
        "2021-03-31",
        "Timely_and_Effective_Care-Hospital_al2_supplement.csv",
        sha("z7"),
        3,
        records=(
            cc(facility_id="010005", measure_id="OP_18b", score="125", **DATES_2020),
            cc(facility_id="010005", measure_id="SEP_1", score="60", sample="91", **DATES_2020),
            cc(facility_id="010005", measure_id="EDV", score="Low", **DATES_2020),
        ),
    ),
    Stored(
        "cms_cc_hospital_general_information",
        "g_al2a",
        "2020-07-01",
        "Hospital_General_Information_2020-07.csv",
        sha("z8"),
        1,
        records=((("facility_id", "010001"), ("state", "AL"), ("hospital_type", "Acute Care Hospitals"), ("hospital_overall_rating", "2")),),
    ),
    Stored(
        "cms_cc_hospital_general_information",
        "g_al2b",
        "2020-10-01",
        "Hospital_General_Information_2020-10.csv",
        sha("z9"),
        1,
        records=((("facility_id", "010005"), ("state", "AL"), ("hospital_type", "Acute Care Hospitals"), ("hospital_overall_rating", "3")),),
    ),
    Stored(
        "cms_cc_hospital_general_information",
        "g_al2c",
        "2020-10-01",
        "Hospital_General_Information_2020-10_supplement.csv",
        sha("r6"),
        1,
        records=((("facility_id", "010005"), ("state", "AL"), ("hospital_type", "Acute Care Hospitals"), ("hospital_overall_rating", "5")),),
    ),
)


def owner(enrollment: str, owner_id: str, role: str, **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one organisation owner row: the hospital enrollment, the owner, the role and any other bronze columns."""
    return (("enrollment_id", enrollment), ("associate_id_owner", owner_id), ("type_owner", "O"), ("role_code_owner", role), *fields.items())


CHOW_EVENT = cc(
    enrollment_id_buyer="O20000000004",
    ccn_buyer="10002900",
    enrollment_id_seller="O20000000005",
    ccn_seller="100029",
    chow_type_code="CH",
    chow_type_text="CHANGE OF OWNERSHIP",
    effective_date="03/01/2021",
)
CHOW_MERGER = cc(
    enrollment_id_buyer="O20000000006",
    ccn_buyer="13025",
    enrollment_id_seller="O20000000007",
    ccn_seller="01T001",
    chow_type_code="AM",
    chow_type_text="ACQUISITION/MERGER",
    effective_date="7/1/2022",
)
CHOW_RENAMED = cc(
    enrollment_id_buyer="O20000000021",
    enrollment_id_seller="O20000000022",
    chow_type_code="CH",
    chow_type_text="CHANGE OF OWNERSHIP",
    effective_date="8/1/2022",
)
CHOW_REPEATED = cc(
    enrollment_id_buyer="O20000000023",
    enrollment_id_seller="O20000000024",
    chow_type_code="CH",
    chow_type_text="CHANGE OF OWNERSHIP",
    effective_date="9/1/2022",
)
# HHS weeks of 2020 for 010001 (a ratio of sums and a sum; a December 2019 week outside the year) and
# a 2020 week where two HHS hospitals share 010005's CCN (skipped); an owner release before the 2021 window where a direct
# owner reports private equity and a managing organisation reports a REIT (a role that does not count).
GROUP_AL3B = (
    Stored(
        "hhs_capacity_csv",
        "hh_al3b",
        "HHS_CAPACITY__fixture_al3b",
        "rows.csv",
        sha("r7"),
        5,
        records=(
            cc(
                hospital_pk="010001",
                collection_week="2019/12/29",
                ccn="010001",
                all_adult_hospital_inpatient_bed_occupied_7_day_avg="90",
                all_adult_hospital_inpatient_beds_7_day_avg="100",
                previous_day_admission_influenza_confirmed_7_day_sum="9",
            ),
            cc(
                hospital_pk="010001",
                collection_week="2020/01/05",
                ccn="010001",
                all_adult_hospital_inpatient_bed_occupied_7_day_avg="50",
                all_adult_hospital_inpatient_beds_7_day_avg="100",
                previous_day_admission_influenza_confirmed_7_day_sum="3",
            ),
            cc(
                hospital_pk="010001",
                collection_week="2020/01/12",
                ccn="010001",
                all_adult_hospital_inpatient_bed_occupied_7_day_avg="60",
                all_adult_hospital_inpatient_beds_7_day_avg="100",
                previous_day_admission_influenza_confirmed_7_day_sum="4",
            ),
            cc(
                hospital_pk="010005",
                collection_week="2020/01/05",
                ccn="010005",
                all_adult_hospital_inpatient_bed_occupied_7_day_avg="70",
                all_adult_hospital_inpatient_beds_7_day_avg="100",
            ),
            cc(
                hospital_pk="010005B",
                collection_week="2020/01/05",
                ccn="010005",
                all_adult_hospital_inpatient_bed_occupied_7_day_avg="20",
                all_adult_hospital_inpatient_beds_7_day_avg="40",
            ),
        ),
    ),
    Stored(
        "cms_hospital_owners",
        "ow0",
        "CMS_OWNERS_ORG__fixture_v0",
        "organisation_owners.csv",
        sha("r8"),
        2,
        records=(
            owner("O20000000001", "1111111111", "34", percentage_ownership="60", private_equity_company_owner="Y", reit_owner="N"),
            owner("O20000000001", "2222222222", "43", private_equity_company_owner="N", reit_owner="Y"),
        ),
    ),
)


# Ownership. Owners in the layout before April 2025, without the private-equity and REIT columns, and after it, with a
# blank flag, a one-digit date and decimal shares; an enrollment whose CCN lost its leading zero and a
# unit CCN; a change of ownership repeated in a later cumulative release, with a buyer value that is not a CCN
# .
GROUP_B5A = (
    Stored(
        "cms_hospital_owners",
        "ow1",
        "CMS_OWNERS_ORG__fixture_v1",
        "organisation_owners.csv",
        sha("o2"),
        2,
        records=(
            owner("O20000000002", "9876543210", "34", association_date_owner="3/7/2020", percentage_ownership="100", for_profit_owner="Y", llc_owner="Y"),
            owner("O20000000002", "5555555555", "43", association_date_owner="11/30/2019", for_profit_owner="Y"),
        ),
    ),
    Stored(
        "cms_hospital_owners",
        "ow2",
        "CMS_OWNERS_ORG__fixture_v2",
        "organisation_owners.csv",
        sha("o3"),
        3,
        records=(
            owner(
                "O20000000002",
                "9876543210",
                "34",
                association_date_owner="3/7/2020",
                percentage_ownership="62.5",
                for_profit_owner="Y",
                private_equity_company_owner="Y",
                reit_owner="N",
                chain_home_office_owner="N",
                owned_by_another_org_or_ind_owner="Y",
            ),
            owner(
                "O20000000002",
                "1111111111",
                "35",
                association_date_owner="04/15/2025",
                percentage_ownership="37.5",
                private_equity_company_owner="N",
                reit_owner="N",
            ),
            owner("O20000000002", "5555555555", "43", private_equity_company_owner=""),
        ),
    ),
    Stored(
        "cms_hospital_enrollments",
        "en1",
        "ENROLL__fixture_b",
        "Hospital_Enrollments_2022.11.01.csv",
        sha("v1"),
        7,
        records=(
            cc(
                enrollment_id="O20000000002",
                ccn="13025",
                npi="1234567893",
                provider_type_code="00-09",
                proprietary_nonprofit="P",
                incorporation_date="1/5/1990",
                subgroup_acute_care="Y",
                reh_conversion_flag="N",
            ),
            cc(enrollment_id="O20000000003", ccn="01T001", subgroup_acute_care="N"),
            # A location suffix, a lost leading zero and a unit letter map to the parent POS lists in the
            # row's state; the same suffix in another state and an unknown shape stay without a CCN.
            cc(enrollment_id="O20000000010", ccn="01000101", state="AL"),
            cc(enrollment_id="O20000000011", ccn="1000101", state="AL"),
            cc(enrollment_id="O20000000012", ccn="01S001A", state="AL"),
            cc(enrollment_id="O20000000013", ccn="01000101", state="GA"),
            cc(enrollment_id="O20000000014", ccn="78A005BP", state="IL"),
        ),
    ),
    # Change-of-ownership releases. A corrected event: the earlier release misspells the buyer's name. A merger whose
    # seller associate ID is 123 in the earlier release and 0123 in the later one: both pad to 0000000123, but the published
    # values differ, so the earlier release is held.
    Stored(
        "cms_change_of_ownership",
        "xw1",
        "CMS_CHOW__fixture_q",
        "Hospital_CHOW_2022Q1.csv",
        sha("y1"),
        2,
        records=(
            (*CHOW_EVENT, ("organization_name_buyer", "FIXTUER BUYER HOSPITAL")),
            (*CHOW_MERGER, ("associate_id_seller", "123")),
        ),
    ),
    Stored(
        "cms_change_of_ownership",
        "xw2",
        "CMS_CHOW__fixture_r",
        "Hospital_CHOW_2022.09.30.csv",
        sha("y2"),
        3,
        records=(
            (*CHOW_EVENT, ("organization_name_buyer", "FIXTURE BUYER HOSPITAL")),
            (*CHOW_MERGER, ("associate_id_seller", "0123")),
            (*CHOW_RENAMED, ("organization_name_buyer", "RENAMED BUYER OLD NAME")),
        ),
    ),
    # A later release: its row of the renamed event is kept and the earlier release's row is held. A repeated
    # event inside this latest release: the lower source row is kept and the other is held as repeated_in_release. Two
    # releases with one period are not in the fixture: assert_ownership_files_have_periods rejects them.
    Stored(
        "cms_change_of_ownership",
        "xw3",
        "CMS_CHOW__fixture_s",
        "Hospital_CHOW_2022.12.31.csv",
        sha("y3"),
        3,
        records=(
            (*CHOW_RENAMED, ("organization_name_buyer", "RENAMED BUYER NEW NAME")),
            (*CHOW_REPEATED, ("npi_buyer", "1111111111")),
            (*CHOW_REPEATED, ("npi_buyer", "2222222222")),
        ),
    ),
)


# HHS and ONC. Two weeks of one hospital, with a suppressed count, a corrected week and a coverage count, and a hospital
# without a CCN; a CHPL linkage row with a telephone number and a blank criterion; one
# older attestation.
HHS_WEEK = cc(
    hospital_pk="010001",
    collection_week="2021/01/03",
    ccn="010001",
    state="AL",
    hospital_subtype="Short Term",
    is_metro_micro="true",
    is_corrected="false",
    total_beds_7_day_avg="250.5",
    inpatient_beds_used_7_day_avg="180",
    inpatient_beds_used_covid_7_day_avg="-999999",
    total_beds_7_day_coverage="7",
    previous_day_admission_adult_covid_confirmed_50_59_7_day_sum="-999999",
    staffed_pediatric_icu_bed_occupancy_7_day_avg="-9",
)
GROUP_B5B = (
    Stored(
        "hhs_capacity_csv",
        "hh1",
        "HHS_CAPACITY__fixture",
        "rows.csv",
        sha("z1"),
        4,
        records=(
            HHS_WEEK,
            cc(hospital_pk="010001", collection_week="2021/01/10", ccn="010001", state="AL", is_corrected="true", total_beds_7_day_avg="251"),
            cc(hospital_pk="3f" * 32, collection_week="2021/01/03", state="AL", total_beds_7_day_avg="40"),
            # The facility in the reviewed matches seed gets its CCN; the one above stays without.
            cc(
                hospital_pk="ee04edd185865c38c839812cb2eb5ae5d3f8922e3b629ee98c7d9424a37826c4",
                collection_week="2021/01/03",
                state="LA",
                total_beds_7_day_avg="30",
            ),
        ),
    ),
    Stored(
        "onc_pi_chpl_linkage_csv",
        "oc1",
        "ONC_PI__fixture",
        "hospital-promoting-interoperability-chpl-linkage.csv",
        sha("z2"),
        2,
        records=(
            cc(
                facility_id="010001",
                telephone_number="telephone-placeholder",
                meets_criteria_for_promoting_interoperability_of_ehrs="Y",
                start_date="1/1/2023",
                end_date="12/31/2023",
                cehrt_id="0015EFIXTURE01",
                chpl_id="15.04.04.1234.Epic.AM.01.1.220101",
                product_database_id="11111",
                developer_name="Fixture Developer A",
                product_name="Fixture EHR",
                year="2023",
            ),
            cc(
                facility_id="010005",
                start_date="07/01/2024",
                end_date="09/30/2024",
                chpl_id="15.04.04.2345.Cern.01.01.1.220202",
                product_database_id="22222",
                developer_name="Fixture Developer B",
                year="2024",
            ),
        ),
    ),
    Stored(
        "onc_pi_attestations_csv",
        "oa1",
        "ONC_PI__fixture_att",
        "hospital_attestations.csv",
        sha("z3"),
        2,
        records=(
            cc(
                npi="1234567893",
                ccn="010001",
                provider_type="Hospital",
                program_type="Medicare/Medicaid",
                program_year="2014",
                # Leading zeros past four characters: the payment year is 3.
                payment_year="00003",
                attestation_month="7",
                attestation_year="2014",
                vendor_name="Fixture Developer A",
            ),
            # A version 2 clinician row: the silver model leaves it out (assert_onc_attestations_are_hospitals).
            cc(provider_type="EP", program_type="Medicare/Medicaid", program_year="2014", attestation_year="2014", vendor_name="Fixture Developer C"),
        ),
    ),
)


# State sources (group E). HCAI financial disclosure: two releases of one facility and period (the later one revises a value and adds a line), a
# redacted cell, a value in parentheses, a four-component code, and rows the silver models hold without echoing them (free text that could name a
# person, a facility, period or line that cannot be keyed). HCAI utilization: a facility with a full-year and a part-year report, Excel serial dates, a
# missing-value token, a spreadsheet error, a county no list names, a blank county, a reversed period, numbers that do not type, a description row that
# is no facility and a non-respondent; the person cells (pseudonym-shaped, as bronze pseudonymizes them), the phone and address cells
# and every rejected text carry sentinel text that no silver column may keep. Illinois: two releases of one entity, measure and period, a county written
# De Kalb, a blank value, a missing token and rows the model holds (entity or measure that is no number, reversed period, value that is no number,
# counties no list names).
SENTINEL_TEXT = ("SENTINEL_PSEUDONYM_ADMIN", "SENTINEL_PSEUDONYM_PREPARER", "SENTINEL_PHONE", "SENTINEL_STREET", "SENTINEL_PARENT")


def util_row(**fields: str) -> tuple[tuple[str, str], ...]:
    """Return one HCAI utilization row: the sentinel person, phone and address cells, then the given bronze columns."""
    sentinels = {
        "fac_admin_name": SENTINEL_TEXT[0],
        "rept_prep_name": SENTINEL_TEXT[1],
        "rev_rept_prep_name": SENTINEL_TEXT[1],
        "fac_phone": SENTINEL_TEXT[2],
        "fac_str_addr": SENTINEL_TEXT[3],
        "fac_par_corp_name": SENTINEL_TEXT[4],
    }
    return tuple({**sentinels, **fields}.items())


UTIL_FULL_YEAR = {"fac_op_per_begin_dt": "01/01/2023", "fac_op_per_end_dt": "12/31/2023", "fac_operated_this_yr": "Yes"}
IL_PERIOD = {"date_start": "2022-01-01", "date_end": "2022-12-31"}
GROUP_E = (
    Stored(
        "hcai_finance_csv",
        "hf1",
        "2023-06-30",
        "CA_history_fixture_a.csv",
        sha("state_finance_a"),
        3,
        records=(
            cc(u_id="1", fac_no="100000001", fac_name="FIXTURE HEALTH SYSTEM", end_date="06/30/2015", day_per="365", bed_lic="120", gr_pt_rev="1,234,567"),
            cc(u_id="2", fac_no="100000002", fac_name="FIXTURE REGIONAL", end_date="12/31/2015", day_per="365", bed_lic="80", net_income="-45.5"),
            cc(u_id="3", fac_no="100000003", fac_name="FIXTURE CLINIC", end_date="06/30/2015", day_per="181", bed_lic="10", net_income="(250)"),
        ),
    ),
    Stored(
        "hcai_finance_csv",
        "hf2",
        "2024-06-30",
        "CA_history_fixture_b.csv",
        sha("state_finance_b"),
        1,
        records=(cc(u_id="1", fac_no="100000001", fac_name="FIXTURE HEALTH SYSTEM", end_date="06/30/2015", day_per="365", gr_pt_rev="1,300,000"),),
    ),
    Stored(
        "hcai_util_pages_csv",
        "hu1",
        "2024-12-31",
        "page_1_6.csv",
        sha("state_util_pages"),
        13,
        records=(
            util_row(
                fac_no="106000001",
                fac_name="FIXTURE GENERAL HOSPITAL",
                fac_city="Fixtureville",
                fac_zip="94501-1234",
                county="ALAMEDA",
                license_no="LIC-FIXTURE-1",
                teach_hosp="Yes",
                longitude="-122.25",
                latitude="37.75",
                census_key="06001400100",
                tot_lic_beds="250",
                tot_lic_bed_days="91,250",
                tot_discharges="12,000",
                tot_alos_cy="4.5",
                emer_dept_hr_diversion_tot="#DIV/0!",
                **UTIL_FULL_YEAR,
            ),
            util_row(
                fac_no="106000001",
                fac_name="FIXTURE GENERAL HOSPITAL",
                county="ALAMEDA",
                tot_lic_beds="240",
                fac_op_per_begin_dt="20240101",
                fac_op_per_end_dt="20240630",
                fac_operated_this_yr="Yes",
            ),
            # The workbook's own date cells: Excel serial numbers for 2023-01-01 and 2023-12-31.
            util_row(
                fac_no="106000002",
                fac_name="SECOND FIXTURE MEDICAL CENTER",
                county="Los Angeles County",
                tot_lic_beds="N/A",
                fac_op_per_begin_dt="44927",
                fac_op_per_end_dt="45291",
            ),
            util_row(fac_no="106000003", fac_name="THIRD FIXTURE HOSPITAL", county="ATLANTIS", tot_lic_beds="12", **UTIL_FULL_YEAR),
            util_row(description="Description of the field", fac_no="Facility number", fac_op_per_begin_dt="Period begin", fac_op_per_end_dt="Period end"),
            util_row(
                fac_no="106000005", fac_name="NO PERIOD HOSPITAL", county="ALAMEDA", fac_op_per_begin_dt="SENTINEL_PERIOD", fac_op_per_end_dt="12/31/2023"
            ),
            util_row(fac_no="106000006", county="ALAMEDA", fac_op_per_begin_dt="01/01/2025", fac_op_per_end_dt="12/31/2023"),
            util_row(fac_no="106000007", county="ALAMEDA", longitude="SENTINEL_LONGITUDE", **UTIL_FULL_YEAR),
            util_row(fac_no="106000008", county="ALAMEDA", tot_lic_beds="SENTINEL_NUMBER", **UTIL_FULL_YEAR),
            util_row(fac_no="SENTINEL_FAC", county="ALAMEDA", **UTIL_FULL_YEAR),
            util_row(fac_no="106000009", county="", **UTIL_FULL_YEAR),
            # The last serial of the 2000s (2099-12-31, with a fraction of a day) is kept; the next day is no date.
            util_row(fac_no="106000010", county="ALAMEDA", fac_op_per_begin_dt="73050", fac_op_per_end_dt="73050.5"),
            util_row(fac_no="106000011", county="ALAMEDA", fac_op_per_begin_dt="73051", fac_op_per_end_dt="73051.2"),
        ),
    ),
    # A newer release whose value for 106000001 does not type: that value is held, so the older release must not be marked latest.
    Stored(
        "hcai_util_pages_csv",
        "hu2",
        "2025-12-31",
        "page_1_6_2025.csv",
        sha("state_util_pages_newer"),
        2,
        records=(
            util_row(fac_no="106000001", fac_name="FIXTURE GENERAL HOSPITAL", county="ALAMEDA", tot_lic_beds="SENTINEL_NUMBER", **UTIL_FULL_YEAR),
            util_row(fac_no="106000012", fac_name="FOURTH FIXTURE HOSPITAL", county="ALAMEDA", tot_lic_beds="7", **UTIL_FULL_YEAR),
        ),
    ),
    Stored(
        "hcai_util_nonresponse_csv",
        "hn1",
        "2024-12-31",
        "nonresp_1_6.csv",
        sha("state_util_nonresponse"),
        1,
        records=(util_row(fac_no="106000004", fac_name="SILENT FIXTURE HOSPITAL", county="alameda", **UTIL_FULL_YEAR),),
    ),
    Stored(
        "illinois_report_card_csv",
        "il1",
        "2023-12-31",
        "IL_history_fixture_a.csv",
        sha("state_il_a"),
        10,
        records=(
            cc(
                entity_id="1001",
                name="FIXTURE MEMORIAL",
                city="Fixtureville",
                county_name="Cook",
                aha_service_id="6990001",
                measure_id="101",
                name_friendly="Fixture measure",
                measure_type="Rate",
                default_unit="per 1,000",
                value="1.5",
                numerator="3",
                denominator="2,000",
                **IL_PERIOD,
            ),
            cc(entity_id="1001", county_name="Cook", measure_id="101", date_start="2021-01-01", date_end="2021-12-31", value="", numerator=""),
            cc(entity_id="1002", county_name="De Kalb", measure_id="102", value="N/A", **IL_PERIOD),
            cc(entity_id="1003", county_name="Atlantis", measure_id="102", value="7", **IL_PERIOD),
            cc(entity_id="", county_name="Cook", measure_id="101", value="1", **IL_PERIOD),
            cc(entity_id="1001", county_name="Cook", measure_id="abc", value="1", **IL_PERIOD),
            cc(entity_id="1004", county_name="Cook", measure_id="101", date_start="2022-12-31", date_end="2022-01-01", value="1"),
            cc(entity_id="1005", county_name="Cook", measure_id="101", value="high", **IL_PERIOD),
            cc(entity_id="SENTINEL_ENTITY", county_name="Cook", measure_id="101", value="1", **IL_PERIOD),
            cc(entity_id="1006", county_name="SENTINEL_COUNTY", measure_id="101", value="1", **IL_PERIOD),
        ),
    ),
    Stored(
        "illinois_report_card_csv",
        "il2",
        "2024-12-31",
        "IL_history_fixture_b.csv",
        sha("state_il_b"),
        1,
        records=(cc(entity_id="1001", county_name="Cook", measure_id="101", value="1.6", numerator="4", **IL_PERIOD),),
    ),
    # A newer release whose 2021 value for entity 1001 does not type: held, so the older 2021 row must not stay latest.
    Stored(
        "illinois_report_card_csv",
        "il3",
        "2025-12-31",
        "IL_history_fixture_c.csv",
        sha("state_il_c"),
        2,
        records=(
            cc(entity_id="1001", county_name="Cook", measure_id="101", date_start="2021-01-01", date_end="2021-12-31", value="high"),
            cc(entity_id="1007", county_name="Cook", measure_id="103", value="2", **IL_PERIOD),
        ),
    ),
)


# The shapes of the first live silver run (Nov 19 2026), which the synthetic group above did not have. A non-response file is five label rows (text where the
# facility number belongs) and listing rows with a facility number and every period cell empty. A page file keeps the workbook's serial dates. The Illinois
# demonstration facilities carry the county text "Demo" in every row, and one real county can fail to match in every row of a file.
UTIL_LABEL_ROWS = tuple(
    util_row(description=text, fac_no=text, fac_op_per_begin_dt="Period begin", fac_op_per_end_dt="Period end")
    for text in ("Description of the field", "Data type", "Format", "Source", "Note")
)


def util_listing(fac_no: str) -> tuple[tuple[str, str], ...]:
    """Return one non-response listing row: a facility and its county, with no period cell."""
    return util_row(fac_no=fac_no, fac_name="LISTED FIXTURE HOSPITAL", fac_city="Fixtureville", county="Alameda")


UTIL_LISTING = (
    Stored(
        "hcai_util_nonresponse_csv",
        "hn2",
        "2025-12-31",
        "nonresp_1_6_2025.csv",
        sha("state_util_nonresponse_listing"),
        8,
        records=(*UTIL_LABEL_ROWS, util_listing("106000021"), util_listing("106000022"), util_listing("106000023")),
    ),
)
# The same file with one more row whose period cell holds text that is no date: that row is held for another reason, so the file is not exempt.
UTIL_LISTING_WITH_TEXT_PERIOD = tuple(
    with_record(item, util_row(fac_no="106000024", county="Alameda", fac_op_per_begin_dt="SENTINEL_PERIOD")) for item in UTIL_LISTING
)
UTIL_PAGES_SERIALS = (
    Stored(
        "hcai_util_pages_csv",
        "hu3",
        "2025-12-31",
        "page_1_6_2026.csv",
        sha("state_util_pages_serials"),
        7,
        records=(
            *UTIL_LABEL_ROWS,
            util_row(fac_no="106000031", fac_name="SERIAL FIXTURE HOSPITAL", county="Alameda", fac_op_per_begin_dt="44927", fac_op_per_end_dt="45291"),
            util_row(fac_no="106000032", fac_name="SERIAL FIXTURE CLINIC", county="Los Angeles", fac_op_per_begin_dt="44927", fac_op_per_end_dt="45291"),
        ),
    ),
)


def il_county_file(key: str, name: str, county: str, rows: int) -> tuple[Stored, ...]:
    """Return one Illinois file whose every row is valid except that its county is the given text."""
    records = tuple(
        cc(entity_id=str(9000 + number), name="FIXTURE ENTITY", city="Fixtureville", county_name=county, measure_id="101", value="1.0", **IL_PERIOD)
        for number in range(rows)
    )
    return (Stored("illinois_report_card_csv", key, "2025-12-31", name, sha(f"state_il_{key}"), rows, records=records),)


IL_DEMONSTRATION_FILE = il_county_file("il4", "IL_history_fixture_demo.csv", "Demo", 3)
IL_REAL_COUNTY_UNMATCHED_FILE = il_county_file("il5", "IL_history_fixture_unmatched.csv", "Atlantis", 3)
# A non-response listing with one more facility-failing row that is a real row (a facility number with a stray character): six rows fail the facility number
# and the file holds no more than five label rows.
UTIL_LISTING_WITH_MALFORMED_FACILITY = tuple(
    with_record(item, util_row(fac_no="10600009X", fac_name="MALFORMED FIXTURE HOSPITAL", county="Alameda")) for item in UTIL_LISTING
)
# A non-response listing with an empty period row that carries an unsafe number, and another whose county no list names: each keeps its own reason, so the
# file holds more than listing rows and label rows.
UTIL_LISTING_WITH_UNSAFE_VALUE = tuple(
    with_record(item, util_row(fac_no="106000025", fac_name="UNSAFE FIXTURE HOSPITAL", county="Alameda", tot_lic_beds="SENTINEL_NUMBER"))
    for item in UTIL_LISTING
)
UTIL_LISTING_WITH_UNMATCHED_COUNTY = tuple(
    with_record(item, util_row(fac_no="106000026", fac_name="UNMATCHED FIXTURE HOSPITAL", county="Atlantis")) for item in UTIL_LISTING
)
# A newer demonstration row on the entity, measure and period of a real value (the base fixture's entity 1001, measure 101 and 2022). Like any held newest row
# it takes part in the ranking of releases, so no older row of that key is latest: the same result as before the demonstration reason existed, when the row
# was held as county_not_matched.
IL_DEMONSTRATION_ON_REAL_KEY = (
    Stored(
        "illinois_report_card_csv",
        "il6",
        "2026-12-31",
        "IL_history_fixture_demo_key.csv",
        sha("state_il_il6"),
        1,
        records=(cc(entity_id="1001", name="DEMO HOSPITAL", city="Demo City", county_name="Demo", measure_id="101", value="9.9", **IL_PERIOD),),
    ),
)


def hud(zip_code: str, geoid: str, res: str, tot: str, state: str = "") -> tuple[tuple[str, str], ...]:
    """Return one HUD ZIP-to-county row with its residential and total ratios; business and other ratios equal the total."""
    return (("zip", zip_code), ("geoid", geoid), ("res_ratio", res), ("bus_ratio", tot), ("oth_ratio", tot), ("tot_ratio", tot), ("state", state))


def adjacent(county: str, code: str, neighbor: str, neighbor_code: str, length: str = "") -> tuple[tuple[str, str], ...]:
    """Return one county adjacency row; an island has an empty neighbor."""
    return (("county_name", county), ("county_geoid", code), ("neighbor_name", neighbor), ("neighbor_geoid", neighbor_code), ("length", length))


def rucc(fips: str, state: str, county: str, attribute: str, value: str) -> tuple[tuple[str, str], ...]:
    """Return one row of the long 2023 RUCC file."""
    return (("fips", fips), ("state", state), ("county_name", county), ("attribute", attribute), ("value", value))


def hsa(ccn: str, zip_code: str, cases: str, days: str, charges: str) -> tuple[tuple[str, str], ...]:
    """Return one hospital service area row."""
    fields = {"medicare_prov_num": ccn, "zip_cd_of_residence": zip_code, "total_cases": cases, "total_days_of_care": days, "total_charges": charges}
    return tuple(fields.items())


# HUD quarters and service-area years as their receipts and job plans record them, keyed by release.
GEOGRAPHY_QUARTERS = {
    "HUD_API__q1": ("2021Q1", "2021-01-01", "2021-03-31"),
    "HUD_XLSX__q2": ("2020Q4", "2020-10-01", "2020-12-31"),
    "HUD_API__q3": ("2018Q4", "2018-10-01", "2018-12-31"),
}
GEOGRAPHY_COVERAGE = {"HSA__y15": ("2015-01-01", "2015-12-31"), "HSA__y16": ("2016-01-01", "2016-12-31")}
RUCC_2013_HEADER = "FIPS|State|County_Name|Population_2010|RUCC_2013|Description"
RUCA_2010_HEADER = (
    "State-County FIPS Code|Select State|Select County|State-County-Tract FIPS Code (lookup by address at http://www.ffiec.gov/Geocode/)"
    "|Primary RUCA Code 2010|Secondary RUCA Code, 2010 (see errata)|Tract Population, 2010|Land Area (square miles), 2010"
    "|Population Density (per square mile), 2010"
)
# County geography: HUD with a ZIP without residential addresses, Connecticut, a territory, a scientific-notation
# ratio and two non-county rows; adjacency with islands, self-links, a zero length and a nameless 2010 lead line; RUCC and
# RUCA vintages with blank and 99 codes; service areas with suppressed rows, cells and ZIPs.
GROUP_C1 = (
    Stored(
        "hud_zip_county",
        "hz1",
        "HUD_API__q1",
        "crosswalk.csv",
        sha("hz1"),
        10,
        records=(
            hud("00501", "36103", "0", "1", "NY"),
            hud("01001", "25013", "1", "1", "MA"),
            hud("06001", "09110", "1", "1", "CT"),
            hud("96799", "60", "0", "1", "AS"),
            hud("53001", "99999", "0", "0.0005", "WI"),
            hud("53001", "55117", "1", "0.9995", "WI"),
            hud("20001", "11001", "0.75", "0.75", "DC"),
            hud("20001", "24031", "2.5E-1", "0.25", "DC"),
            hud("00601", "72001", "1", "1", "PR"),
            # The quarter after 2020Q4 places ZIP 35005 in 01009; a 2020-12-31 snapshot must not use it.
            hud("35005", "01009", "1", "1", "AL"),
        ),
    ),
    # The 2018Q4 quarter for the POS county fill: ZIP 20001 split between two counties (ambiguous), ZIP 35233 in
    # 01009 (010001's published 01073 wins), ZIP 36003 in one county (fills), ZIP 06002 only in a Connecticut planning region,
    # ZIP 36005 only with residential ratio 0.
    Stored(
        "hud_zip_county",
        "hz3",
        "HUD_API__q3",
        "crosswalk.csv",
        sha("hz3"),
        6,
        records=(
            hud("20001", "11001", "0.75", "0.75", "DC"),
            hud("20001", "24031", "0.25", "0.25", "DC"),
            hud("35233", "01009", "1", "1", "AL"),
            hud("36003", "01001", "1", "1", "AL"),
            hud("06002", "09110", "1", "1", "CT"),
            hud("36005", "01001", "0", "1", "AL"),
        ),
    ),
    Stored("hud_zip_county", "hz2", "HUD_XLSX__q2", "crosswalk.csv", sha("hz2"), 2, records=(hud("01001", "25013", "1", "1"), hud("35004", "01073", "1", "1"))),
    Stored(
        "hud_zip_county_sheet_rows",
        "hw2",
        "HUD_XLSX__q2",
        "ZIP-COUNTY_122020.xlsx",
        sha("hw2"),
        3,
        content=("Sheet1:zip|geoid|res_ratio|bus_ratio|oth_ratio|tot_ratio", "Sheet1:01001|25013|1|1|1|1", "Sheet1:35004|01073|1|1|1|1"),
    ),
    Stored(
        "county_adjacency",
        "aj1",
        "ADJ__a25",
        "county_adjacency2025.txt",
        sha("aj1"),
        5,
        records=(
            adjacent("Autauga County, AL", "01001", "Chilton County, AL", "01021", "12345.6"),
            adjacent("Chilton County, AL", "01021", "Autauga County, AL", "01001", "12345.6"),
            adjacent("Kauai County, HI", "15007", "", ""),
            adjacent("Western Connecticut Planning Region, CT", "09190", "Capitol Planning Region, CT", "09110", "0"),
            adjacent("Capitol Planning Region, CT", "09110", "Western Connecticut Planning Region, CT", "09190", "0"),
        ),
    ),
    Stored(
        "county_adjacency",
        "aj2",
        "ADJ__a24",
        "county_adjacency2024.txt",
        sha("aj2"),
        4,
        records=(
            adjacent("Autauga County, AL", "01001", "Autauga County, AL", "01001"),
            adjacent("Autauga County, AL", "01001", "Chilton County, AL", "01021"),
            adjacent("Chilton County, AL", "01021", "Autauga County, AL", "01001"),
            adjacent("Chilton County, AL", "01021", "Chilton County, AL", "01021"),
        ),
    ),
    Stored(
        "county_adjacency_2010_text_lines",
        "at0",
        "ADJ__a10",
        "county_adjacency2010.txt",
        sha("at0"),
        7,
        content=(
            '"Autauga County, AL"\t01001\t"Autauga County, AL"\t01001',
            '\t\t"Chilton County, AL"\t01021',
            '"Chilton County, AL"\t01021\t"Autauga County, AL"\t01001',
            '\t\t"Chilton County, AL"\t01021',
            '\t27165\t"Blue Earth County, MN"\t27013',
            '\t\t"Watonwan County, MN"\t27165',
            '"Blue Earth County, MN"\t27013\t"Watonwan County, MN"\t27165',
        ),
    ),
    Stored(
        "rucc",
        "rc1",
        "RUCC__c23",
        "2023-rural-urban-continuum-codes.csv",
        sha("rc1"),
        14,
        records=(
            rucc("01001", "AL", "Autauga County", "Population_2020", "58805"),
            rucc("01001", "AL", "Autauga County", "RUCC_2023", "2"),
            rucc("01001", "AL", "Autauga County", "Description", "Metro - Counties in metro areas of 250,000 to 1 million population"),
            rucc("01003", "AL", "Baldwin County", "Population_2020", "231767"),
            rucc("01003", "AL", "Baldwin County", "RUCC_2023", "6"),
            rucc("01003", "AL", "Baldwin County", "Description", "Nonmetro - Urban population of 5,000 to 20,000, adjacent to a metro area"),
            rucc("09190", "CT", "Western Connecticut Planning Region", "Population_2020", "828000"),
            rucc("09190", "CT", "Western Connecticut Planning Region", "RUCC_2023", "1"),
            rucc("09190", "CT", "Western Connecticut Planning Region", "Description", "Metro - Counties in metro areas of 1 million population or more"),
            rucc("09120", "CT", "Greater Bridgeport Planning Region", "Population_2020", "902412"),
            rucc("09120", "CT", "Greater Bridgeport Planning Region", "RUCC_2023", "1"),
            rucc("09120", "CT", "Greater Bridgeport Planning Region", "Description", "Metro - Counties in metro areas of 1 million population or more"),
            rucc("09001", "CT", "Fairfield County", "Population_2020", "957419"),
            rucc("09001", "CT", "Fairfield County", "Description", "Not Applicable"),
        ),
    ),
    Stored(
        "rucc_sheet_rows",
        "rs1",
        "RUCC__s13",
        "2013-rural-urban-continuum-codes.xls",
        sha("rs1"),
        5,
        content=(
            f"Rural-urban Continuum Code 2013:{RUCC_2013_HEADER}",
            "Rural-urban Continuum Code 2013:01001|AL|Autauga County|54571.0|2.0|Metro - Counties in metro areas of 250,000 to 1 million population",
            "Rural-urban Continuum Code 2013:02105|AK|Hoonah-Angoon Census Area|2150.0||",
            "Rural-urban Continuum Code 2013:01003|AL|Baldwin County|182265.0|6.0|Nonmetro - Urban population of 2,500 to 19,999, adjacent to a metro area",
            "Documentation:Rural-urban continuum codes, 2013",
        ),
    ),
    Stored(
        "rucc_sheet_rows",
        "rs2",
        "RUCC__s23",
        "2023-rural-urban-continuum-codes.xlsx",
        sha("rs2"),
        2,
        content=(
            "Rural-urban Continuum Code 2023:FIPS|State|County_Name|Population_2020|RUCC_2023|Description",
            "Rural-urban Continuum Code 2023:01001|AL|Autauga County|58805|2|Metro - Counties in metro areas of 250,000 to 1 million population",
        ),
    ),
    Stored(
        "ruca_tracts_2020",
        "rt1",
        "RUCA__t20",
        "2020-rural-urban-commuting-area-codes-census-tracts.csv",
        sha("rt1"),
        5,
        records=(
            cc(tractfips20="01001020100", countyfips20="01001", countyfips23="01001", statefips20="01", primaryruca="1", secondaryruca="1"),
            cc(tractfips20="09001010101", countyfips20="09001", countyfips23="09190", statefips20="09", primaryruca="2", secondaryruca="2.1"),
            cc(tractfips20="09001010102", countyfips20="09001", countyfips23="09120", statefips20="09", primaryruca="1", secondaryruca="1"),
            cc(tractfips20="09001990000", countyfips20="09001", countyfips23="", statefips20="09", primaryruca="", secondaryruca=""),
            cc(tractfips20="01001990000", countyfips20="01001", countyfips23="01001", statefips20="01", primaryruca="99", secondaryruca="99"),
        ),
    ),
    Stored(
        "ruca_zip_2020",
        "rz1",
        "RUCA__z20",
        "2020-rural-urban-commuting-area-codes-zip-codes.csv",
        sha("rz1"),
        2,
        records=(
            cc(zipcode="00501", state="NY", zipcodetype="Post Office or large volume customer", primaryruca="1", secondaryruca="1"),
            cc(zipcode="99950", state="AK", zipcodetype="ZIP Code Area", primaryruca="10", secondaryruca="10.3"),
        ),
    ),
    Stored(
        "ruca_zip_2010",
        "ry1",
        "RUCA__z10",
        "2010-rural-urban-commuting-area-codes-zip-code-file.csv",
        sha("ry1"),
        1,
        records=(cc(zip_code="''00501''", state="NY", zip_type="Post Office or large volume customer", ruca1="1", ruca2="1.1"),),
    ),
    Stored(
        "ruca_sheet_rows",
        "rsh",
        "RUCA__s10",
        "2010-rural-urban-commuting-area-codes-revised-732019.xlsx",
        sha("rsh"),
        5,
        content=(
            "Data:Errata: On July 3, 2019, the RUCA codes were revised.",
            f"Data:{RUCA_2010_HEADER}",
            "Data:01001|AL|Autauga County|01001020100|1|1|1912|3.78764071493768|504.7997273",
            "Data:72153|PR|Yauco Municipio|72153750602|4|4.1|3141|6.76703328355189|464.1620439",
            "RUCA code description:1 Metropolitan area core",
        ),
    ),
    Stored(
        "cms_hsa_csv",
        "hs1",
        "HSA__y15",
        "HSAF_2015_SUPPRESS.csv",
        sha("hs1"),
        4,
        records=(
            hsa("010001", "32420", "23", "130", "915149"),
            hsa("010001", "*", "", "", ""),
            hsa("010001", "*", "", "", ""),
            hsa("010001", "     ", "4", "8", "90"),
        ),
    ),
    Stored(
        "cms_hsa_csv",
        "hs2",
        "HSA__y16",
        "Hospital_Service_Area_2016.csv",
        sha("hs2"),
        3,
        records=(
            hsa("010001", "32420", "*", "*         ", "*         "),
            hsa("01T001", "32421", "12", "60", "50000"),
            hsa("10001", "32422", "15", "70", "1000"),
        ),
    ),
)


def acs(geo: str, **values: str) -> tuple[tuple[str, str], ...]:
    """Return one ACS row: its geography and the published cells."""
    return (("geo_id", geo), *values.items())


def svi_row(**values: str) -> tuple[tuple[str, str], ...]:
    """Return one SVI row from its published fields."""
    return tuple(values.items())


# SVI editions as the capture receipts' release labels name them, keyed by release.
SVI_EDITIONS = {"SVI__e22": "2022", "SVI__e00": "2000", "PLACES__e25": "2025", "PLACES__e20": "2020"}
BRIDGED = "Underlying Cause of Death, 1999-2020"
SINGLE_RACE = "Underlying Cause of Death, 2018-2024, Single Race"
# WONDER databases and periods as the capture receipts state them, keyed by release.
WONDER_DATABASES = {
    "WONDER__b": (BRIDGED, "2013-01-01", "2019-12-31"),
    "WONDER__s1824": (SINGLE_RACE, "2018-01-01", "2024-12-31"),
    "WONDER__s24": (SINGLE_RACE, "2024-01-01", "2024-12-31"),
}
DP04_LABELS = {
    "1.00 or less": "Percent!!OCCUPANTS PER ROOM!!Occupied housing units!!1.00 or less",
    "1.01 to 1.50": "Percent!!OCCUPANTS PER ROOM!!Occupied housing units!!1.01 to 1.50",
    "1.51 or more": "Percent!!OCCUPANTS PER ROOM!!Occupied housing units!!1.51 or more",
}
B19013_LABEL = "Estimate!!Median household income in the past 12 months (in 2017 inflation-adjusted dollars)"
B19013_MOE_LABEL = "Margin of Error!!Median household income in the past 12 months (in 2017 inflation-adjusted dollars)"
S1701_LABEL = "Estimate!!Percent below poverty level!!Population for whom poverty status is determined"


def acs_row(concept: str, table: str, vintage: str, column: str = "", label: str = "", status: str = "mapped", reason: str = "") -> dict[str, str]:
    """Return one row of the fixture's ACS variable map."""
    return {
        "concept_id": concept,
        "bronze_table": table,
        "vintage": vintage,
        "column_name": column,
        "published_label": label,
        "status": status,
        "reason": reason,
    }


# The fixture's reviewed map: the 1.01 to 1.50 concept moves from DP04_0077PE (2014) to DP04_0078PE (2023); the 1.51 or
# more concept is held in both; B19013 is labelled in the 2017 export and matched by code in both summary styles.
FIXTURE_ACS_MAP = (
    acs_row("DP04_0078PE", "acs_dp04", "2014", "dp04_0077pe", DP04_LABELS["1.01 to 1.50"]),
    acs_row("DP04_0078PE", "acs_dp04", "2023", "dp04_0078pe", DP04_LABELS["1.01 to 1.50"]),
    acs_row("DP04_0079PE", "acs_dp04", "2014", status="held", reason="fixture hold"),
    acs_row("DP04_0079PE", "acs_dp04", "2023", status="held", reason="fixture hold"),
    acs_row("S1701_C03_001E", "acs_s1701", "2023", "s1701_c03_001e", S1701_LABEL),
    acs_row("B19013_001E", "acs_b19013", "2017", "b19013_001e", B19013_LABEL),
    acs_row("B19013_001E", "acs_summary_b19013", "2018", "b19013_001e"),
    acs_row("B19013_001E", "acs_summary_b19013", "2023", "b19013_e001"),
    acs_row("B19013_001M", "acs_b19013", "2017", "b19013_001m", B19013_MOE_LABEL),
    acs_row("B19013_001M", "acs_summary_b19013", "2018", "b19013_001m"),
    acs_row("B19013_001M", "acs_summary_b19013", "2023", "b19013_m001"),
)
# SVI 2022 with a -999 field and Connecticut, SVI 2000 with its label row; ACS exports whose codes move,
# (X), the text null, a top-coded median and suppression marks; summary files in both header styles with a state row and
# negative sentinels.
GROUP_C2 = (
    Stored(
        "svi",
        "sv22",
        "SVI__e22",
        "SVI_file_001.csv",
        sha("sv22"),
        2,
        records=(
            svi_row(
                st="01",
                state="Alabama",
                st_abbr="AL",
                stcnty="01001",
                county="Autauga County",
                fips="01001",
                e_totpop="58761",
                ep_pov150="20.2",
                ep_unemp="-999",
                rpl_themes="0.4",
            ),
            svi_row(
                st="09",
                state="Connecticut",
                st_abbr="CT",
                stcnty="09120",
                county="Greater Bridgeport",
                fips="09120",
                e_totpop="100",
                ep_pov150="10.0",
                rpl_themes="0.2",
            ),
        ),
    ),
    Stored(
        "svi",
        "sv00",
        "SVI__e00",
        "SVI_history_16dd4e5652b5572f.csv",
        sha("sv00"),
        2,
        records=(svi_row(state_fips="ST", cnty_fips="COU", g1v1r="P_POV"), svi_row(state_fips="01", cnty_fips="001", state_name="Alabama", g1v1r="15.2")),
    ),
    Stored(
        "acs_dp04",
        "a14",
        "ACS__d14",
        "ACSDP5Y2014.DP04-Data.csv",
        sha("a14"),
        1,
        records=(acs("0500000US01001", dp04_0077pe="2.9", dp04_0078pe="0.4"),),
        labels=(("GEO_ID", "Geography"), ("DP04_0077PE", DP04_LABELS["1.01 to 1.50"]), ("DP04_0078PE", DP04_LABELS["1.51 or more"])),
    ),
    Stored(
        "acs_dp04",
        "a23",
        "ACS__d23",
        "ACSDP5Y2023.DP04-Data.csv",
        sha("a23"),
        3,
        records=(acs("0500000US01001", dp04_0078pe="3.1"), acs("0500000US09110", dp04_0078pe="1.2"), acs("0500000US72001", dp04_0078pe="(X)")),
        labels=(("GEO_ID", "Geography"), ("DP04_0077PE", DP04_LABELS["1.00 or less"]), ("DP04_0078PE", DP04_LABELS["1.01 to 1.50"])),
    ),
    Stored(
        "acs_s1701",
        "s23",
        "ACS__s23",
        "ACSST5Y2023.S1701-Data.csv",
        sha("s23"),
        2,
        records=(acs("0500000US01001", s1701_c03_001e="15.2"), acs("0500000US35039", s1701_c03_001e="null")),
        labels=(("GEO_ID", "Geography"), ("S1701_C03_001E", S1701_LABEL)),
    ),
    Stored(
        "acs_b19013",
        "b17",
        "ACS__b17",
        "ACSDT5Y2017.B19013-Data.csv",
        sha("b17"),
        2,
        records=(acs("0500000US01001", b19013_001e="250,000+", b19013_001m="***"), acs("0500000US48301", b19013_001e="-", b19013_001m="**")),
        labels=(("GEO_ID", "Geography"), ("B19013_001E", B19013_LABEL), ("B19013_001M", B19013_MOE_LABEL)),
    ),
    Stored(
        "acs_summary_b19013",
        "u18",
        "ACS__u18",
        "acsdt5y2018-b19013.dat",
        sha("u18"),
        2,
        records=(acs("0500000US01001", b19013_001e="58000", b19013_001m="1200"), acs("0400000US01", b19013_001e="52000", b19013_001m="300")),
    ),
    Stored(
        "acs_summary_b19013",
        "u23",
        "ACS__u23",
        "acsdt5y2023-b19013.dat",
        sha("u23"),
        2,
        records=(acs("0500000US01001", b19013_e001="62000", b19013_m001="1500"), acs("0500000US01003", b19013_e001="-999999999", b19013_m001="-222222222")),
    ),
)


def saipe_line(state: str, county: str, values: dict[int, str], name: str) -> str:
    """Return one 264-character SAIPE line with each value right-aligned to end at its documented column."""
    line = [" "] * 264
    for end, value in ((2, state), (6, county), *values.items()):
        for offset, char in enumerate(reversed(value)):
            line[end - 1 - offset] = char
    for offset, char in enumerate(name):
        line[193 + offset] = char
    return "".join(line)


# Ends of the SAIPE fields the fixture fills: all-ages poverty count, bounds and percent, and median household income.
SAIPE_ENDS = (15, 24, 33, 38, 43, 48, 139, 146, 153)


def saipe_values(*values: str) -> dict[int, str]:
    """Return the fixture's SAIPE values by the column each ends at."""
    return dict(zip(SAIPE_ENDS, values, strict=True))


SAHIE_PREAMBLE = (
    "       agecat          1      Age category",
    "                                0 - Under 65 years",
    "       racecat         1      Race category",
    "                                0 - All races",
    "       sexcat          1      Sex category",
    "                                0 - Both sexes",
    "       iprcat          1      Income category",
    "                                0 - All income levels",
)


def sahie_row(county: str, geocat: str = "50", agecat: str = "0", **values: str) -> tuple[tuple[str, str], ...]:
    """Return one SAHIE row of 2022 for state 01 unless the county code says otherwise."""
    state, county_code = county[:2], county[2:]
    fields = {"year": "2022", "statefips": state, "countyfips": county_code, "geocat": geocat, "agecat": agecat, "racecat": "0", "sexcat": "0", "iprcat": "0"}
    return tuple((fields | values).items())


def bls_row(measure: str, year: str, period: str, value: str, footnotes: str = "[{}]") -> tuple[tuple[str, str], ...]:
    """Return one BLS LAUS row of Autauga County."""
    fields = {"seriesid": f"LAUCN0100100000000{measure}", "county_fips": "01001", "measure_code": measure, "year": year, "period": period}
    return tuple((fields | {"value": value, "footnotes": footnotes}).items())


SAIPE_2023 = (
    saipe_line("00", "0", saipe_values("40763043", "40485829", "41040257", "12.5", "12.4", "12.6", "77719", "77533", "77905"), "United States"),
    saipe_line("01", "0", saipe_values("780043", "762230", "797856", "15.7", "15.3", "16.1", "62248", "61546", "62950"), "Alabama"),
    saipe_line("01", "1", saipe_values("7004", "5599", "8409", "11.7", "9.3", "14.1", "68857", "62667", "75047"), "Autauga County"),
)
# SAIPE with US and state rows, the Alabama-only twin and a missing median; SAHIE with a subgroup, a
# state row and Kalawao's missing values; BLS with a month, an annual average and a footnoted missing value.
GROUP_C3 = (
    Stored("saipe_text_lines", "sp23", "SAIPE__y23", "est23all.txt", sha("sp23"), 3, content=SAIPE_2023),
    Stored("saipe_text_lines", "spal", "SAIPE__y23", "est23-al.txt", sha("spal"), 1, content=SAIPE_2023[2:]),
    Stored(
        "saipe_text_lines",
        "sp99",
        "SAIPE__y99",
        "est99all.dat",
        sha("sp99"),
        2,
        content=(
            saipe_line("01", "1", saipe_values("4991", "3871", "6110", "11.4", "8.9", "14.0", "39702", "37226", "42342"), "Autauga County"),
            saipe_line("01", "3", saipe_values("12000", "10000", "14000", "10.1", "8.5", "11.7", ".", ".", "."), "Baldwin County"),
        ),
    ),
    Stored(
        "sahie",
        "sh22",
        "SAHIE__y22",
        "sahie_2022.csv",
        sha("sh22"),
        4,
        records=(
            sahie_row("01001", nipr="45000", nui="4000", pctui="  8.9", pctui_moe="1.2"),
            sahie_row("01001", agecat="1", nipr="30000", nui="3500", pctui=" 11.7", pctui_moe="1.5"),
            sahie_row("01000", geocat="40", nipr="4000000", nui="400000", pctui="10.0", pctui_moe="0.3"),
            sahie_row("15005", nipr="   . ", nui="   . ", pctui="   . ", pctui_moe="   . "),
        ),
        preamble=SAHIE_PREAMBLE,
    ),
    Stored(
        "bls_laus",
        "bl1",
        "BLS_API__20260926T202341Z__fixture",
        "observations.csv",
        sha("bl1"),
        4,
        records=(
            bls_row("03", "2023", "M01", "3.1"),
            bls_row("03", "2023", "M13", "2.8"),
            bls_row("04", "2025", "M10", "-", '[{"code":"X","text":"Data unavailable due to the 2025 lapse in appropriations."}]'),
            bls_row("06", "2023", "M01", "26000"),
        ),
    ),
)


def places_row(year: str, state: str, location: str, measure: str, value: str, kind: str = "CrdPrv", **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one PLACES row."""
    base = {"year": year, "stateabbr": state, "locationid": location, "measureid": measure, "datavaluetypeid": kind, "data_value": value}
    return tuple((base | fields).items())


def gv_row(year: str, level: str, code: str, age: str = "All", **values: str) -> tuple[tuple[str, str], ...]:
    """Return one geographic variation row at an age level (All unless given)."""
    return tuple(({"year": year, "bene_geo_lvl": level, "bene_geo_cd": code, "bene_age_lvl": age} | values).items())


def wonder_row(county: str, year: str, deaths: str, rate: str, population: str = "55000") -> tuple[tuple[str, str], ...]:
    """Return one WONDER county-year row; the year keeps a trailing space as the 2024 exports print it."""
    fields = {"county_code": county, "year": year + " " if year == "2024" else year, "year_code": year, "deaths": deaths, "population": population}
    return tuple((fields | {"crude_rate": rate}).items())


STATE_FIPS = (
    "01", "02", "04", "05", "06", "08", "09", "10", "11", "12", "13", "15", "16", "17", "18", "19", "20", "21", "22", "23", "24", "25", "26",
    "27", "28", "29", "30", "31", "32", "33", "34", "35", "36", "37", "38", "39", "40", "41", "42", "44", "45", "46", "47", "48", "49", "50",
    "51", "53", "54", "55", "56",
)  # fmt: skip
# PLACES with a measure covering every state, one that does not, a national row, a blank value and a
# release without county codes; geographic variation county and state rows with a suppressed value; WONDER in both
# databases with a suppressed county and the 2024 row repeated in the single-race exports.
GROUP_C4 = (
    Stored(
        "places",
        "pl25",
        "PLACES__e25",
        "rows.csv",
        sha("pl25"),
        59,
        records=(
            places_row("2023", "AL", "01001", "DIABETES", "12.1", low_confidence_limit="11.0", high_confidence_limit="13.2", locationname="Autauga"),
            places_row("2023", "AL", "01001", "DIABETES", "10.5", "AgeAdjPrv"),
            places_row("2023", "US", "59", "DIABETES", "11.0"),
            places_row("2023", "AL", "01003", "DIABETES", "", data_value_footnote_symbol="*"),
            places_row("2022", "CT", "09120", "LONELINESS", "30.2"),
            *(places_row("2022", "XX", state + "001", "OBESITY", "33.0") for state in STATE_FIPS),
            # One name published with two codes.
            places_row("2023", "AL", "01005", "ARTHRITIS", "20.0", locationname="Twin"),
            places_row("2023", "AL", "01007", "ARTHRITIS", "21.0", locationname="Twin"),
            # Two different values of one release for one county, measure, value type and data year: both keep their published text, take no typed value and
            # are held in silver (value_hold_reason).
            places_row("2023", "AL", "01005", "ARTHRITIS", "22.0", locationname="Twin"),
        ),
    ),
    # The 2020 layout without county codes: a known name is typed from the other release; an unknown name and
    # the name with two codes stay untyped.
    Stored(
        "places",
        "pl20",
        "PLACES__e20",
        "rows.csv",
        sha("pl20"),
        3,
        records=(
            places_row("2018", "AL", "", "DIABETES", "11.0", locationname="Autauga"),
            places_row("2018", "AL", "", "DIABETES", "9.0", locationname="Nowhere"),
            places_row("2018", "AL", "", "ARTHRITIS", "19.0", locationname="Twin"),
        ),
    ),
    Stored(
        "cms_geographic_variation_csv",
        "gv1",
        "CMS_GV__x",
        "2014-2024_Original_Medicare_Geographic_Variation_Public_Use_File.csv",
        sha("gv1"),
        5,
        records=(
            gv_row("2023", "County", "01001", benes_total_cnt="9000", ma_prtcptn_rate="0.45", bene_dual_pct="*", pqi03_dbts_age_65_74="NA"),
            gv_row("2022", "County", "01001", ma_prtcptn_rate="0.44"),
            gv_row("2023", "State", "01", ma_prtcptn_rate="0.5"),
            gv_row("2023", "National", "", ma_prtcptn_rate="0.48"),
            # A second age level for one county, year and field: the age level is part of the grain.
            gv_row("2022", "County", "01001", age="65+", ma_prtcptn_rate="0.52"),
        ),
    ),
    # a 2020 county value for 010001's county (01073) before its 2021 window.
    Stored(
        "cms_geographic_variation_csv",
        "gv_al4",
        "CMS_GV__al4",
        "2014-2024_Original_Medicare_Geographic_Variation_Public_Use_File.csv",
        sha("gv_al4"),
        1,
        records=(gv_row("2020", "County", "01073", ma_prtcptn_rate="0.3"),),
    ),
    Stored(
        "wonder_county_mortality",
        "wd1",
        "WONDER__b",
        "county_year.csv",
        sha("wd1"),
        2,
        records=(wonder_row("01001", "2018", "500", "909.1"), wonder_row("01003", "2018", "Suppressed", "Suppressed")),
    ),
    Stored(
        "wonder_county_mortality",
        "wd2",
        "WONDER__s1824",
        "county_year.csv",
        sha("wd2"),
        2,
        records=(wonder_row("01001", "2018", "500", "907.4", "55100"), wonder_row("01001", "2024", "520", "Unreliable")),
    ),
    Stored("wonder_county_mortality", "wd3", "WONDER__s24", "county_year.csv", sha("wd3"), 1, records=(wonder_row("01001", "2024", "520", "Unreliable"),)),
)

HRRP_2023 = {"start_date": "07/01/2020", "end_date": "06/30/2023"}


def hrrp_row(facility: str, measure: str, ratio: str, readmissions: str, **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one Hospital Readmissions Reduction Program row for the 2020 to 2023 performance window."""
    base = {"facility_id": facility, "measure_name": measure, "excess_readmission_ratio": ratio, "number_of_readmissions": readmissions}
    return tuple((base | HRRP_2023 | fields).items())


# The published measure names of the PSI rows below. CMS published PSI_90_SAFETY and PSI_13_POST_SEPSIS under other names than PSI_90 and PSI_13; the
# silver model must give an aliased row the name of its reviewed ID, so each measure keeps one name (owner decision of Nov 25 2026).
PSI_90_NAME = "Serious complications"
PSI_90_SAFETY_NAME = "Patient safety indicator 90 composite (retired title)"
PSI_13_NAME = "Blood stream infection after surgery"
PSI_13_POST_SEPSIS_NAME = "Postoperative sepsis (retired title)"
OP_32_NAME = "Rate of unplanned hospital visits after colonoscopy (per 1,000 colonoscopies)"

# The one row of the two unplanned visits files that agree.
READM_HF_2021 = (cc(facility_id="010001", measure_id="READM_30_HF", score="19.8", start_date="01/01/2021", end_date="12/31/2021"),)
# visits with an exact and a renamed OP_32, a measure no control names, a token and an older-layout file
# whose OP_32 window a later release supersedes; deaths with a mapped mortality ID, exact and renamed PSI IDs and a window
# repeated in one file; HRRP keyed by measure_name with tokens.
GROUP_D1 = (
    # A file published twice and a new file of the later date with a lower digest agree on one window: the row of the file first published earlier is kept.
    Stored("cms_cc_unplanned_hospital_visits_hospital", "vi2", "2024-07-01", "Visits_Republished.csv", sha("e9"), 1, records=READM_HF_2021),
    Stored("cms_cc_unplanned_hospital_visits_hospital", "vi3", "2025-01-01", "Visits_Republished.csv", sha("e9"), 1, records=READM_HF_2021),
    Stored("cms_cc_unplanned_hospital_visits_hospital", "vi4", "2025-01-01", "Visits_New.csv", sha("e3"), 1, records=READM_HF_2021),
    Stored(
        "cms_cc_unplanned_hospital_visits_hospital",
        "vi1",
        "2025-07-01",
        "Unplanned_Hospital_Visits-Hospital.csv",
        sha("vi1"),
        7,
        records=(
            cc(
                facility_id="010001",
                measure_id="OP_32",
                measure_name=OP_32_NAME,
                score="12.5",
                denominator="300",
                compared_to_national="No Different Than the National Rate",
                **DATES_2022,
            ),
            cc(facility_id="010001", measure_id="OP-32", measure_name=OP_32_NAME, score="13.0", **DATES_2022),
            cc(facility_id="010001", measure_id="READM_30_HF", score="20.1", **DATES_2022),
            cc(facility_id="010003", measure_id="OP_35_ED", score="Not Available", **DATES_2022),
            cc(facility_id="10003", measure_id="OP_36", score="7.0", **DATES_2022),
            cc(facility_id="01-003", measure_id="OP_32", measure_name=OP_32_NAME, score="5.0", **DATES_2022),
            # A renamed OP-32 with no OP_32 row for its hospital and window enters as OP_32.
            cc(facility_id="010003", measure_id="OP-32", measure_name=OP_32_NAME, score="4.0", **DATES_2022),
        ),
    ),
    Stored(
        "cms_cc_unplanned_hospital_visits_hospital",
        "vi0",
        "2023-01-01",
        "Unplanned_Hospital_Visits-Hospital.csv",
        sha("vi0"),
        2,
        records=(
            cc(provider_id="010001", measure_id="OP_32", measure_name=OP_32_NAME, score="11.0", **OLD_DATES_2022),
            cc(provider_id="010001", measure_id="OP_36", score="9.9", measure_start_date="01/01/2020", measure_end_date="12/31/2020"),
        ),
    ),
    Stored(
        "cms_cc_complications_and_deaths_hospital",
        "de1",
        "2025-07-01",
        "Complications_and_Deaths-Hospital.csv",
        sha("de1"),
        15,
        records=(
            cc(facility_id="010001", measure_id="MORT_30_AMI", score="12.3", lower_estimate="10.9", higher_estimate="13.8", **DATES_2022),
            cc(facility_id="010001", measure_id="PSI_90", measure_name=PSI_90_NAME, score="1.01", denominator="Not Applicable", **DATES_2022),
            cc(facility_id="010001", measure_id="PSI_90_SAFETY", measure_name=PSI_90_SAFETY_NAME, score="0.99", **DATES_2022),
            cc(facility_id="010001", measure_id="PSI_13", measure_name=PSI_13_NAME, score="4.52", **DATES_2022),
            cc(facility_id="010001", measure_id="MORT_30_HF", score="10.0", **DATES_2022),
            cc(facility_id="010001", measure_id="MORT_30_HF", score="10.4", **DATES_2022),
            # Two rows of one window that agree in every value give one window row.
            cc(facility_id="010001", measure_id="MORT_30_PN", score="15.1", **DATES_2022),
            cc(facility_id="010001", measure_id="MORT_30_PN", score="15.1", **DATES_2022),
            # A renamed PSI_13_POST_SEPSIS beside the exact PSI_13 of its hospital and window is dropped.
            cc(facility_id="010001", measure_id="PSI_13_POST_SEPSIS", measure_name=PSI_13_POST_SEPSIS_NAME, score="4.40", **DATES_2022),
            # The renamed PSI_90_SAFETY and PSI_13_POST_SEPSIS of a hospital and window with no exact row enter as PSI_90 and PSI_13.
            cc(facility_id="010003", measure_id="PSI_90_SAFETY", measure_name=PSI_90_SAFETY_NAME, score="1.10", **DATES_2022),
            cc(facility_id="010003", measure_id="PSI_13_POST_SEPSIS", measure_name=PSI_13_POST_SEPSIS_NAME, score="4.10", **DATES_2022),
            # Two renamed PSI_13_POST_SEPSIS rows for one hospital and window are a repeated_in_file hold under the published ID.
            cc(facility_id="010003", measure_id="PSI_13_POST_SEPSIS", measure_name=PSI_13_POST_SEPSIS_NAME, score="3.00", **DATES_2020),
            cc(facility_id="010003", measure_id="PSI_13_POST_SEPSIS", measure_name=PSI_13_POST_SEPSIS_NAME, score="3.10", **DATES_2020),
            # A dated renamed row beside an exact row of an undated release: the exact row is held, so the renamed row enters as PSI_90.
            cc(facility_id="010003", measure_id="PSI_90_SAFETY", measure_name=PSI_90_SAFETY_NAME, score="0.80", **DATES_2019),
            # An exact PSI_13 of a dated release beside the same hospital and window in an undated release: the dated row is a window; the undated row is held.
            cc(facility_id="010003", measure_id="PSI_13", measure_name=PSI_13_NAME, score="3.50", **DATES_2019),
        ),
    ),
    Stored(
        "cms_cc_complications_and_deaths_hospital",
        "de0",
        "undated-release",
        "Complications_and_Deaths-Hospital.csv",
        sha("de0"),
        3,
        records=(
            cc(facility_id="010003", measure_id="PSI_90", measure_name=PSI_90_NAME, score="0.70", **DATES_2019),
            # Two undated PSI_90 windows for one hospital: the hold records both rows, and the key reconciliation compares row counts, not windows.
            cc(facility_id="010003", measure_id="PSI_90", measure_name=PSI_90_NAME, score="0.60", **DATES_2018),
            cc(facility_id="010003", measure_id="PSI_13", measure_name=PSI_13_NAME, score="3.40", **DATES_2019),
        ),
    ),
    Stored(
        "cms_cc_hospital_readmissions_reduction_program_hospital",
        "hr1",
        "2025-10-01",
        "FY_2025_Hospital_Readmissions_Reduction_Program_Hospital.csv",
        sha("hr1"),
        2,
        records=(
            hrrp_row("010001", "READM-30-HF-HRRP", "1.0123", "61", number_of_discharges="300", predicted_readmission_rate="20.1"),
            hrrp_row("010003", "READM-30-AMI-HRRP", "N/A", "Too Few to Report", number_of_discharges="N/A"),
        ),
    ),
)


def hac_row(facility: str, year: str, total: str, reduction: str, **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one HAC Reduction Program row."""
    return tuple(({"facility_id": facility, "fiscal_year": year, "total_hac_score": total, "payment_reduction": reduction} | fields).items())


def tps_row(score: str, **fields: str) -> tuple[tuple[str, str], ...]:
    """Return one Hospital VBP Total Performance Score row."""
    return tuple(({"total_performance_score": score} | fields).items())


# HAC FY 2021 in an original and a revised file, FY 2024 with PSI-90, a SIR, a repeated hospital and a
# malformed ID; TPS FY 2025 with fiscal_year and current domains, the 2018 file in the provider_number layout without it (one
# 5-digit ID, the clinical care domain) and the 2019 file with the reviewed odd value.
GROUP_D2 = (
    Stored(
        "cms_cc_hac_reduction_program_hospital",
        "ha1",
        "2021-04-28",
        "FY_2021_HAC_Reduction_Program_Hospital.csv",
        sha("ha1"),
        2,
        records=(hac_row("010001", "2021", "5.5", "No"), hac_row("010003", "2021", "N/A", "N/A")),
    ),
    Stored(
        "cms_cc_hac_reduction_program_hospital",
        "ha2",
        "2021-07-21",
        "FY_2021_HAC_Reduction_Program_Hospital.csv",
        sha("ha2"),
        1,
        records=(hac_row("010001", "2021", "5.7", "No"),),
    ),
    Stored(
        "cms_cc_hac_reduction_program_hospital",
        "ha3",
        "2024-07-31",
        "FY_2024_HAC_Reduction_Program_Hospital.csv",
        sha("ha3"),
        4,
        records=(
            hac_row(
                "010001",
                "2024",
                "6.1",
                "Yes",
                psi_90_composite_value="1.02",
                psi_90_w_z_score="0.4",
                clabsi_sir="0.8",
                psi_90_start_date="07/01/2021",
                psi_90_end_date="06/30/2023",
            ),
            hac_row("010005", "2024", "4.0", "No"),
            hac_row("010005", "2024", "4.2", "No"),
            hac_row("01-005", "2024", "3.0", "No"),
        ),
    ),
    Stored(
        "cms_cc_hvbp_tps",
        "tp1",
        "2025-02-19",
        "hvbp_tps.csv",
        sha("tp1"),
        4,
        records=(
            tps_row(
                "23.5",
                fiscal_year="2025",
                facility_id="010001",
                unweighted_normalized_clinical_outcomes_domain_score="12",
                weighted_person_and_community_engagement_domain_score="5.25",
                unweighted_normalized_safety_domain_score="10",
                weighted_safety_domain_score="2.5",
            ),
            tps_row("Not Available", fiscal_year="2025", facility_id="010003"),
            # Every score column published as a number (a negative value, exponents, a leading and a trailing dot) and a row of marks,
            # so each _number column is checked against a value.
            tps_row(
                "41.25",
                fiscal_year="2025",
                facility_id="010005",
                unweighted_normalized_clinical_care_domain_score="8.5",
                weighted_normalized_clinical_care_domain_score="6.5",
                unweighted_normalized_clinical_outcomes_domain_score="-14",
                weighted_normalized_clinical_outcomes_domain_score="7.75",
                unweighted_person_and_community_engagement_domain_score="1.5e1",
                weighted_person_and_community_engagement_domain_score=".5",
                unweighted_normalized_safety_domain_score="10.25",
                weighted_safety_domain_score="2.5E-1",
                unweighted_normalized_efficiency_and_cost_reduction_domain_score="11.",
                weighted_efficiency_and_cost_reduction_domain_score="3.25",
            ),
            tps_row(
                "Too Few to Report",
                fiscal_year="2025",
                facility_id="010007",
                unweighted_normalized_clinical_care_domain_score="Not Available",
                weighted_efficiency_and_cost_reduction_domain_score="N/A",
            ),
        ),
    ),
    Stored(
        "cms_cc_hvbp_tps",
        "tp0",
        "2019-03-04",
        "hvbp_tps_11_09_2018.csv",
        sha("tp0"),
        2,
        records=(tps_row("38.0", provider_number="010001"), tps_row("30.0", provider_number="10005", unweighted_normalized_clinical_care_domain_score="8")),
    ),
    Stored("cms_cc_hvbp_tps", "tp9", "2020-01-04", "hvbp_tps_12_09_2019.csv", sha("tp9"), 1, records=(tps_row("24.083333333333(23)", facility_id="010001"),)),
)


# an OP_32 window equal to 2021 beside a longer one that also covers 2021 (the equal one wins), and a HAC
# FY 2023 row whose HAI measure period is calendar 2021, which places it against the 2021 window.
GROUP_AL5 = (
    Stored(
        "cms_cc_unplanned_hospital_visits_hospital",
        "vi_al5",
        "2022-07-01",
        "Unplanned_Hospital_Visits-Hospital_al5.csv",
        sha("r9"),
        2,
        records=(
            cc(facility_id="010001", measure_id="OP_32", score="11.0", start_date="01/01/2021", end_date="12/31/2021"),
            cc(facility_id="010001", measure_id="OP_32", score="11.5", start_date="07/01/2020", end_date="06/30/2022"),
        ),
    ),
    Stored(
        "cms_cc_hac_reduction_program_hospital",
        "ha_al5",
        "2022-12-01",
        "FY_2023_HAC_Reduction_Program_Hospital.csv",
        sha("ha_al5"),
        1,
        records=(hac_row("010001", "2023", "4.0", "No", hai_measures_start_date="01/01/2021", hai_measures_end_date="12/31/2021"),),
    ),
)

ALZHEIMERS = "Alzheimer's Disease, Related Disorders, or Senile Dementia"
AMI = "Acute Myocardial Infarction"


def mmd_row(
    year: str, condition: str, fips: str, county: str, state: str, urban: str, band: str, value: str, geography: str = "County"
) -> tuple[tuple[str, str], ...]:
    """Return one MMD row with the one filter set the captures hold."""
    fields = {"year": year, "geography": geography, "domain": "Primary chronic conditions", "condition": condition, "fips": fips}
    return tuple((fields | {"county": county, "state": state, "urban": urban, "primary_denominator": band, "analysis_value": value}).items())


def hpsa_row(
    hpsa_id: str, score: str, status: str, designated: str, updated: str, withdrawn: str, geography: str, county: str, **fields: str
) -> tuple[tuple[str, str], ...]:
    """Return one primary-care HPSA component row; the county code is published in two columns."""
    base = {
        "hpsa_name": f"HPSA {hpsa_id}",
        "hpsa_id": hpsa_id,
        "designation_type": "Geographic HPSA",
        "hpsa_discipline_class": "Primary Care",
        "hpsa_score": score,
        "hpsa_status": status,
        "hpsa_designation_date": designated,
        "hpsa_designation_last_update_date": updated,
        "withdrawn_date": withdrawn,
        "hpsa_geography_identification_number": geography,
        "hpsa_component_type_description": "Single County",
        "state_and_county_federal_information_processing_standard_code": county,
        "common_state_county_fips_code": county,
        "state_fips_code": county[:2] if county[:2].isdigit() else "09",
    }
    return tuple((base | fields).items())


def mua_row(
    mua_id: str, code: str, status: str, designated: str, updated: str, withdrawn: str, score: str, name: str, county: str, **fields: str
) -> tuple[tuple[str, str], ...]:
    """Return one MUA or MUP component row."""
    base = {
        "mua_p_id": mua_id,
        "designation_type_code": code,
        "designation_type": "Medically Underserved Area" if code == "MUA" else "Medically Underserved Population",
        "mua_p_status_description": status,
        "designation_date": designated,
        "mua_p_update_date": updated,
        "medically_underserved_area_population_mua_p_withdrawal_date": withdrawn,
        "imu_score": score,
        "medically_underserved_area_population_mua_p_component_geographic_name": name,
        "medically_underserved_area_population_mua_p_component_geographic_type_description": "Single County",
        "state_and_county_federal_information_processing_standard_code": county,
        "state_fips_code": county[:2] if county[:2].isdigit() else "09",
    }
    return tuple((base | fields).items())


HPSA_REPEATED = hpsa_row("101", "15", "Designated", "08/13/2013", "07/02/2018", "", "01001", "01001")
MUA_REPEATED = mua_row("00001", "MUA", "Designated", "1994-01-01", "1994-01-01", "", "52.90", "Autauga", "01001")
# MMD county rows with a 4-digit code, a zero, Connecticut and an unknown county; a state-level rate per
# 100,000; C258.01 from an earlier capture whose name has no control. HPSA and MUA with an exact repeat, a reused ID with two
# designations, an MUP and an MUA under one ID and date, an XXXXX county code and a withdrawal without a date.
GROUP_C5 = (
    Stored(
        "cms_mmd_csv",
        "mm02",
        "MMD_API_C258_02_2023__x",
        "mmd_ffs_county_c258_02_prevalence_2023.csv",
        sha("mm02"),
        4,
        records=(
            mmd_row("2023", ALZHEIMERS, "1001", "Autauga County", "ALABAMA", "Urban", "1,000-4,999", "12.5"),
            mmd_row("2023", ALZHEIMERS, "1003", "Baldwin County", "ALABAMA", "Rural", "11-499", "0"),
            mmd_row("2023", ALZHEIMERS, "9001", "Fairfield County", "CONNECTICUT", "Urban", "10,000+", "10.1"),
            mmd_row("2023", ALZHEIMERS, "9990", "", "CONNECTICUT", "", "11-499", "3.0"),
        ),
    ),
    # a 2020 county value for 010001's county (01073) before its 2021 window.
    Stored(
        "cms_mmd_csv",
        "mm02_al4",
        "MMD_API_C258_02_2020__x",
        "mmd_ffs_county_c258_02_prevalence_2020.csv",
        sha("mm02_al4"),
        1,
        records=(mmd_row("2020", ALZHEIMERS, "1073", "Jefferson County", "ALABAMA", "Urban", "10,000+", "11.0"),),
    ),
    Stored(
        "cms_mmd_csv",
        "mm78",
        "MMD_API_C258_78_2023__x",
        "mmd_ffs_state_c258_78_prevalence_2023.csv",
        sha("mm78"),
        1,
        records=(mmd_row("2023", "Sickle Cell Disease", "1", "", "ALABAMA", "", "10,000+", "170", "State/Territory"),),
    ),
    Stored(
        "cms_mmd_csv",
        "mmami",
        "MMD__x",
        "mmd_ffs_county_ami_prevalence_2022.csv",
        sha("mmami"),
        1,
        records=(mmd_row("2022", AMI, "01001", "Autauga County", "ALABAMA", "Urban", "1,000-4,999", "0.8"),),
    ),
    Stored(
        "hrsa_hpsa_detail",
        "hp1",
        "HPSA__20260924T060817Z__fixture",
        "BCD_HPSA_FCT_DET_PC.csv",
        sha("hp1"),
        9,
        records=(
            HPSA_REPEATED,
            HPSA_REPEATED,
            hpsa_row("102", "7", "Withdrawn", "10/08/2008", "06/27/2013", "06/27/2013", "01003", "01003"),
            hpsa_row("102", "14", "Withdrawn", "08/13/2013", "07/02/2018", "07/02/2018", "01003", "01003"),
            hpsa_row(
                "103",
                "20",
                "Designated",
                "01/05/2022",
                "01/05/2022",
                "",
                "09110010100",
                "XXXXX",
                hpsa_component_type_description="Census Tract",
            ),
            hpsa_row("104", "3", "Withdrawn", "02/01/2000", "02/01/2010", "", "01005", "01005"),
            # A withdrawal without a date in 010001's county holds that county's HPSA values.
            hpsa_row("108", "9", "Withdrawn", "05/01/2015", "05/01/2015", "", "01073", "01073"),
            # A tract ID from another state than the published one stays without a county.
            hpsa_row("106", "12", "Designated", "01/05/2022", "01/05/2022", "", "25025000100", "XXXXX", hpsa_component_type_description="Census Tract"),
            # A facility with a point and a postal code: the county through HUD in its own state.
            hpsa_row(
                "107",
                "18",
                "Designated",
                "01/05/2022",
                "01/05/2022",
                "",
                "POINT (-86.8 33.5)",
                "XXX",
                designation_type="Rural Health Clinic",
                hpsa_component_type_description="Unknown",
                state_fips_code="25",
                hpsa_postal_code="01001",
                primary_state_abbreviation="MA",
            ),
        ),
    ),
    Stored(
        "hrsa_mua_detail",
        "mu1",
        "MUA__20260924T060855Z__fixture",
        "MUA_DET.csv",
        sha("mu1"),
        6,
        records=(
            MUA_REPEATED,
            MUA_REPEATED,
            mua_row("00001", "MUA", "Withdrawn", "1978-11-01", "2001-01-26", "2001-01-26", "44.10", "Autauga", "01001"),
            mua_row("00518", "MUP", "Withdrawn", "2001-11-22", "2009-02-26", "2009-02-26", "50.30", "Pasco", "12101"),
            mua_row("00518", "MUA", "Designated", "2001-11-22", "2009-12-15", "", "54.90", "Pasco", "12101"),
            mua_row(
                "00700",
                "MUA",
                "Designated",
                "2005-10-28",
                "2005-10-28",
                "",
                "61.30",
                "113.02",
                "XXXXX",
                medically_underserved_area_population_mua_p_component_geographic_type_description="Census Tract",
            ),
        ),
    ),
)


def owner_case(**fields: str) -> Stored:
    """Return one more owner file with one row, for the failing owner cases."""
    return Stored(
        "cms_hospital_owners",
        "ow9",
        "CMS_OWNERS_ORG__fixture_x",
        "organisation_owners.csv",
        sha("o9"),
        1,
        records=(owner("O20000000009", "2222222222", "34", **fields),),
    )


def impact_case(content: tuple[str, ...], member: str = "FY 2026 IPPS Proposed Rule Impact File.txt") -> Stored:
    """Return a FY 2026 impact file with the given lines, for the failing impact cases."""
    return Stored("cms_ipps_text_lines", "p09", "CMS_IPPS__r", member, sha("im9"), len(content), content=content)


def cmi_case(content: tuple[str, ...]) -> Stored:
    """Return a FY 2026 final CMI file with the given lines, for the failing CMI cases."""
    return Stored(
        "cms_ipps_text_lines",
        "r2",
        "main-cmi-ipps__r2",
        "FY24 CMIs - V41 Billed DRGs (FR 2026).txt",
        sha("r2"),
        len(content),
        "main-cmi-ipps__r2",
        content=content,
    )


OM_HEADER = "PROV\tFROM\tTO\t RNSAL \t RNHR \tLPNSTHR\tNAORATHR\tMAHR\tnursehr\trnahw"
OM_ROWS = (
    OM_HEADER,
    '01014F\t1/1/2022\t12/31/2022\t" 1,200 "\t100\t20\t25\t5\t150\t12',
    "010002\t12/25/2021\t12/24/2022\t0\t0\t0\t0\t0\t0\t.",
    "010003\t1/1/2022\t12/31/2022\t-\t.\t20\t25\t5\t.\t.",
    "010006\t1/1/2022\t12/31/2022\t1200\t100\t20\t25\t5\t150\t12",
    "010006\t1/1/2022\t12/31/2022\t1200\t100\t20\t25\t5\t150\t12",
    "BAD\t1/1/2022\t12/31/2022\t1200\t100\t20\t25\t5\t150\t12",
    "010008\t1/1/2023\t12/31/2022\t1200\t100\t20\t25\t5\t150\t12",
    "010009\tinvalid\t12/31/2022\t1200\t100\t20\t25\t5\t150\t12",
)

DATES_2021 = {"start_date": "01/01/2021", "end_date": "12/31/2021"}
DATES_2024 = {"start_date": "01/01/2024", "end_date": "12/31/2024"}
GROUP_G4 = (
    Stored(
        "cms_medicare_inpatient_by_drg",
        "md2",
        "CMS_MUP_DRG__b",
        "MUP_INP_RY23_P03_V10_DY22_PrvSvc.CSV",
        sha("md2"),
        1,
        records=(
            cc(
                rndrng_prvdr_ccn="010001",
                drg_cd="068",
                drg_desc="NONSPECIFIC CVA AND PRECEREBRAL OCCLUSION WITHOUT INFARCTION WITHOUT MCC",
                tot_dschrgs="14",
            ),
        ),
    ),
    Stored(
        "cms_medicare_inpatient_by_drg",
        "md3",
        "CMS_MUP_DRG__c",
        "MUP_INP_RY26_P03_V10_DY24_PrvSvc.CSV",
        sha("md3"),
        1,
        records=(cc(rndrng_prvdr_ccn="010001", drg_cd="068", drg_desc="PRECEREBRAL OCCLUSION WITHOUT INFARCTION WITHOUT MCC", tot_dschrgs="11"),),
    ),
    Stored(
        "cms_cc_complications_and_deaths_hospital",
        "de_g4a",
        "2024-07-31",
        "Complications_and_Deaths-Hospital_2024-07.csv",
        sha("g4a"),
        2,
        records=(
            cc(facility_id="010001", measure_id="PSI_08", measure_name="In-hospital fall with hip fracture rate", score="0.12", **DATES_2021),
            cc(facility_id="010001", measure_id="PSI_09", measure_name="Perioperative hemorrhage or hematoma rate", score="3.10", **DATES_2021),
        ),
    ),
    Stored(
        "cms_cc_complications_and_deaths_hospital",
        "de_g4b",
        "2026-08-13",
        "Complications_and_Deaths-Hospital_2026-08.csv",
        sha("g4b"),
        2,
        records=(
            cc(facility_id="010001", measure_id="PSI_08", measure_name="In-hospital fall-associated fracture rate", score="0.15", **DATES_2024),
            cc(facility_id="010001", measure_id="PSI_09", measure_name="Postoperative hemorrhage or hematoma rate", score="2.90", **DATES_2024),
        ),
    ),
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te_g4a",
        "2022-10-06",
        "Timely_and_Effective_Care-Hospital_2022-10.csv",
        sha("g4c"),
        2,
        records=(
            cc(
                facility_id="010001",
                measure_id="HCP_COVID_19",
                measure_name="Percentage of healthcare personnel who completed COVID-19 primary vaccination series",
                score="81",
                **DATES_2021,
            ),
            cc(facility_id="010001", measure_id="ED_1b", measure_name="ED1", score="270", **DATES_2018),
        ),
    ),
    Stored(
        "cms_cc_timely_and_effective_care_hospital",
        "te_g4b",
        "2024-10-30",
        "Timely_and_Effective_Care-Hospital_2024-10.csv",
        sha("g4d"),
        2,
        records=(
            cc(
                facility_id="010001",
                measure_id="HCP_COVID_19",
                measure_name="Percentage of healthcare personnel who are up to date with COVID-19 vaccinations",
                score="76",
                **DATES_2024,
            ),
            cc(
                facility_id="010001",
                measure_id="ED_1b",
                measure_name=(
                    "Average (median) time patients spent in the emergency department, before they were admitted to the hospital as an inpatient "
                    "A lower number of minutes is better"
                ),
                score="265",
                **DATES_2020,
            ),
        ),
    ),
)

BASE = (
    Stored(
        "cms_occupational_mix_sheet_rows",
        "om05",
        "CMS_OCCMIX__om5",
        "FY26_CBSAOccMix_NoOccMix.xlsx",
        sha("ox5"),
        4,
        content=(
            "CBSAGEO_AHW_w_wo_OccMix:CBSA|HOURS",
            "CBSAGEO_AHW_w_wo_OccMix:12345|100",
            "Final_Rule_OccMix_Factor:PROV|FROM|TO|FACTOR",
            "Final_Rule_OccMix_Factor:010001|1/1/2022|12/31/2022|1.1",
        ),
    ),
    Stored(
        "cms_occupational_mix_text_lines_utf16",
        "om03",
        "CMS_OCCMIX__om3",
        "FY22_Final_OccMix_PUF.txt",
        sha("om3"),
        3,
        content=(
            "Occupational Mix Survey",
            "RNHR\tPROV\tFROM\tTO\tRNSAL\tLPNSTHR\tNAORATHR\tMAHR\tnursehr\trnahw",
            "80\t010004\t1/1/2019\t12/31/2019\t1600\t10\t5\t5\t100\t20",
        ),
    ),
    Stored(
        "cms_occupational_mix_sheet_rows",
        "om04",
        "CMS_OCCMIX__om4",
        "FY19_Final_OccMix_PUF.xlsx",
        sha("om4"),
        2,
        content=(
            "OccMix:PROV|FROM|TO|RNSAL|RNHR|LPNSTHR|NAORATHR|MAHR|nursehr|rnahw",
            "OccMix:10005|2016-01-01T00:00:00|2016-12-31T00:00:00|3000|100|0|0|0|100|30",
        ),
    ),
    Stored("cms_occupational_mix_text_lines", "om01", "CMS_OCCMIX__om", "FY26_Final_OccMix_PUF.txt", sha("om1"), len(OM_ROWS), content=OM_ROWS),
    Stored(
        "cms_occupational_mix_text_lines",
        "om02",
        "CMS_OCCMIX__om",
        "FY26_Final_Survey_PUF.txt",
        sha("om2"),
        2,
        content=(
            OM_HEADER.replace("PROV", "PROV\tIs Prov on this Occupational Mix Delete List because its Occupational Mix Data is Aberrant? (Y/N)"),
            OM_ROWS[1].replace("01014F", "01014F\tY"),
        ),
    ),
    # HAI: a release republished byte for byte; the year-to-date archive dated by capture; the canonical
    # copy is the smallest object key, here the archive copy, never the earliest or latest capture.
    # HAI rows are "entity|measure|start|end|score". A later release revises a value; the latest dated file wins.
    Stored("cms_hai_hospital", "h01", "2021-01-27", HAI_FILE, sha("a1"), 3, content=HAI_2021),
    Stored("cms_hai_hospital", "h02", "2021-03-31", HAI_FILE, sha("a1"), 3, content=HAI_2021),
    Stored("cms_hai_hospital", "h03", "2026-05-13", HAI_FILE, sha("a2"), 2, content=HAI_2026_MAY),
    Stored("cms_hai_hospital", "h00", "2026-08-19", f"hospitals_2026-05-13.zip!{HAI_FILE}", sha("a2"), 2, content=HAI_2026_MAY),
    Stored("cms_hai_hospital", "h04", "2026-08-19", f"hospitals_2026-08-13.zip!{HAI_FILE}", sha("a3"), 4, content=HAI_2026_AUG),
    # A notes file packed with the HAI tables has no key; another file on the same date conflicts for one key.
    Stored("cms_hai_hospital", "h05", "2026-08-19", "readme_bundle.zip!Notes.csv", sha("a4"), 1, content=("||||",)),
    Stored("cms_hai_hospital", "h07", "2026-08-13", "HAI_Hospital_Supplement.csv", sha("a5"), 1, content=("010003|HAI_1_SIR|01/01/2025|12/31/2025|0.45",)),
    Stored("cms_hai_state", "s01", "2021-01-27", "Healthcare_Associated_Infections-State.csv", sha("b1"), 2, content=HAI_STATE),
    Stored("cms_hai_national", "n01", "2021-01-27", "Healthcare_Associated_Infections-National.csv", sha("b2"), 1, content=HAI_NATIONAL),
    # Cost reports: one file captured in two snapshots on the same day.
    Stored("cms_hospital_cost_reports", "c01", "CMS_HCRIS_PUF__20260924T040326Z__aa", "CostReport_2023_Final.csv", sha("c1"), 3, "snap-aa", records=COSTS_2023),
    Stored("cms_hospital_cost_reports", "c02", "CMS_HCRIS_PUF__20260924T042740Z__bb", "CostReport_2023_Final.csv", sha("c1"), 3, "snap-bb", records=COSTS_2023),
    Stored("cms_hospital_cost_reports", "c03", "CMS_HCRIS_PUF__20260924T040326Z__aa", "CostReport_2022_Final.csv", sha("c2"), 2, "snap-aa", records=COSTS_2022),
    # IPPS: the two conflicting-label files under conflicting names, held; one ordinary file.
    Stored("cms_ipps_text_lines", "i01", "CMS_IPPS__a", "FY 2019 IPPS Proposed Rule Impact File.txt", next(iter(HELD)), 2, content=HELD_TEXT),
    Stored(
        "cms_ipps_text_lines",
        "i02",
        "CMS_IPPS__a",
        "FY 2019 IPPS Proposed Rule Impact File (Variable Descriptions).txt",
        next(iter(HELD)),
        2,
        content=HELD_TEXT,
    ),
    # Its workbook twin: the text is held, so no selected text covers the data sheet and it is kept; a sheet with no
    # data rows cannot be compared and is kept.
    Stored(
        "cms_ipps_sheet_rows",
        "w05",
        "CMS_IPPS__a",
        "FY 2019 IPPS Proposed Rule Impact File.xlsx",
        sha("n2"),
        3,
        content=("FY19 NPRM:Provider Number|CMI", "FY19 NPRM:10001|1.5", "Variable Descriptions:Variable|Meaning"),
    ),
    Stored("cms_ipps_text_lines", "i03", "CMS_IPPS__b", "FY 2020 Correction Notice Impact File.txt", list(HELD)[1], 3),
    Stored("cms_ipps_text_lines", "i04", "CMS_IPPS__c", "FY 2019 IPPS FR and CN Impact File (CN data).txt", list(HELD)[1], 3),
    # Twins that agree: a title line, CSV quoting, a leading zero, $ and separators, displayed decimals,
    # percentages, a value exactly at the half-unit boundary and a space inside quotes.
    Stored("cms_ipps_text_lines", "i05", "CMS_IPPS__c", "FY 2021 Final Rule Impact File.txt", sha("d1"), 4, content=TWIN_TEXT),
    Stored("cms_ipps_sheet_rows", "w01", "CMS_IPPS__c", "FY 2021 Final Rule Impact File.xlsx", sha("d2"), 4, content=TWIN_SHEET),
    # A twin pair that agrees on the final-rule sheet; the correction-notice sheet matches no selected text and is kept.
    Stored("cms_ipps_text_lines", "i11", "CMS_IPPS__m", "FY 2024 Final Rule Impact File.txt", sha("l1"), 4, content=TWIN_TEXT),
    Stored("cms_ipps_sheet_rows", "w06", "CMS_IPPS__m", "FY 2024 Final Rule Impact File.xlsx", sha("l2"), 6, content=FR_CN_SHEET),
    # Twins whose text file is fixed-width, with thousands separators: not compared, the workbook is preferred.
    Stored(
        "cms_ipps_text_lines",
        "i06",
        "CMS_IPPS__c",
        "FY 2022 Final Rule Impact File.txt",
        sha("d4"),
        3,
        content=("PROV  NAME   CMI    WAGES", "010001ALPHA 1.2345 $60,884,976.48", "010002BETA  0.5000 $1,000.00"),
    ),
    Stored(
        "cms_ipps_sheet_rows",
        "w02",
        "CMS_IPPS__c",
        "FY 2022 Final Rule Impact File.xlsx",
        sha("d5"),
        3,
        content=("Data:PROV|NAME|CMI", "Data:10001|ALPHA|1.2345", "Data:10002|BETA|0.5"),
    ),
    Stored("cms_ipps_sas", "x01", "CMS_IPPS__d", "prds_hosp10_yr2019.sas7bdat", sha("d3"), 2),
    # Occupational mix: one capture packs the same file in two nested archives, neither dated.
    # A UTF-16 text file has its own table and still pairs with its workbook.
    Stored(
        "cms_occupational_mix_text_lines_utf16",
        "u01",
        "CMS_OCCMIX__b",
        "FY_2017_FINAL_provoccmix.zip!FY_2017_FR_provoccmix_06302016.txt",
        sha("g1"),
        2,
        "CMS_OCCMIX__u",
        content=("PROV\tWAGE", "010001\t$28.20"),
    ),
    Stored(
        "cms_occupational_mix_sheet_rows",
        "v02",
        "CMS_OCCMIX__b",
        "FY_2017_FINAL_provoccmix.zip!FY_2017_FR_provoccmix_06302016.xlsx",
        sha("g2"),
        2,
        "CMS_OCCMIX__u",
        content=("Data:PROV|WAGE", "Data:010001|28.199739"),
    ),
    # Dates as m/d/yyyy in the text and Excel serial numbers or ISO timestamps in the workbook agree.
    Stored(
        "cms_occupational_mix_text_lines",
        "m03",
        "CMS_OCCMIX__d",
        "test9mc040513.txt",
        sha("h1"),
        3,
        "CMS_OCCMIX__d",
        content=("PROV\tFROM\tTO\tAHW", "010001\t01/01/2010\t12/31/2010\t28.1252", "010005\t01/04/2010\t12/28/2010\t28.5869"),
    ),
    Stored(
        "cms_occupational_mix_sheet_rows",
        "v03",
        "CMS_OCCMIX__d",
        "test9mc040513.xls",
        sha("h2"),
        3,
        "CMS_OCCMIX__d",
        content=("Sheet1:PROV|FROM|TO|AHW", "Sheet1:010001|40179.0|40543.0|28.125204115", "Sheet1:010005|2010-01-04T00:00:00|40540.0|28.586945499"),
    ),
    # A tab-separated header over space-separated data is fixed-width: not compared, the workbook is used.
    Stored(
        "cms_ipps_text_lines",
        "i09",
        "CMS_IPPS__g",
        "FY_2012_FINAL_CMI.TXT",
        sha("j1"),
        3,
        "CMS_IPPS__g",
        content=("PROV\tCMI", "010001 01.695408", "010005 01.236252"),
    ),
    Stored(
        "cms_ipps_sheet_rows",
        "w03",
        "CMS_IPPS__g",
        "FY_2012_FINAL_CMI.xlsx",
        sha("j2"),
        3,
        "CMS_IPPS__g",
        content=("Data:PROV|CMI", "Data:010001|1.695408", "Data:010005|1.236252"),
    ),
    # A text file and workbook under different names, paired by a reviewed override, agree like a same-name pair.
    Stored("cms_ipps_text_lines", "i10", "CMS_IPPS__h", "FY 2023 Final Rule Impact File.txt", sha("k1"), 4, "CMS_IPPS__h", content=TWIN_TEXT),
    Stored("cms_ipps_sheet_rows", "w04", "CMS_IPPS__h", "IMPACT_FY23_FR_PUF.xlsx", sha("k2"), 4, "CMS_IPPS__h", content=TWIN_SHEET),
    # An occupational-mix workbook whose second sheet is published as its own text file in the same release: each sheet is
    # covered by the selected text that matches it.
    Stored("cms_occupational_mix_text_lines", "m04", "CMS_OCCMIX__p", "FY26_S3_PUF.txt", sha("p1"), 2, "CMS_OCCMIX__p", content=("PROV\tS3", "010001\t100")),
    Stored("cms_occupational_mix_text_lines", "m05", "CMS_OCCMIX__p", "FY26_AHW_PUF.txt", sha("p3"), 2, "CMS_OCCMIX__p", content=("PROV\tAHW", "010001\t0.5")),
    Stored(
        "cms_occupational_mix_sheet_rows",
        "v04",
        "CMS_OCCMIX__p",
        "FY26_S3_PUF.xlsx",
        sha("p2"),
        4,
        "CMS_OCCMIX__p",
        content=("S-3 Data:PROV|S3", "S-3 Data:010001|100", "AHW Data:PROV|AHW", "AHW Data:010001|0.5"),
    ),
    # The text twin is comma-separated and one value differs from its workbook: the pair differs and both are held.
    Stored("cms_occupational_mix_text_lines", "m01", "CMS_OCCMIX__a", "PUFs.zip!AHW_by_Provider.zip!provcbsaahw.txt", sha("e1"), 3, content=OCCMIX_TEXT),
    Stored("cms_occupational_mix_text_lines", "m02", "CMS_OCCMIX__a", "PUFs.zip!provcbsaahw.zip!provcbsaahw.txt", sha("e1"), 3, content=OCCMIX_TEXT),
    Stored(
        "cms_occupational_mix_sheet_rows",
        "v01",
        "CMS_OCCMIX__a",
        "PUFs.zip!provcbsaahw.xlsx",
        sha("e2"),
        3,
        content=("Sheet1:Provider|Wage", "Sheet1:10001|3.6", "Sheet1:10002|4"),
    ),
    *GROUP_A,
    *GROUP_B,
    *GROUP_B3,
    *GROUP_B4,
    *GROUP_B5A,
    *GROUP_B5B,
    *GROUP_E,
    *GROUP_C1,
    *GROUP_C2,
    *GROUP_C3,
    *GROUP_C4,
    *GROUP_C5,
    *GROUP_D1,
    *GROUP_D2,
    *GROUP_AL1,
    *GROUP_AL2,
    *GROUP_AL3B,
    *GROUP_AL5,
    *GROUP_G4,
)
# The base fixture plus the files of the live shapes that hold no typed row by nature (a non-response listing, the Illinois demonstration facilities) and a
# page file with serial dates: assert_state_rows_reconcile accepts the first two and the page file types.
STATE_UNREPORTED = (*BASE, *UTIL_LISTING, *IL_DEMONSTRATION_FILE, *UTIL_PAGES_SERIALS)
STATE_UNREPORTED_CASE = "state_unreported_files"
STATE_DEMONSTRATION_KEY_CASE = "state_demonstration_row_on_a_real_key"
# The hold reasons of the base fixture and the three added files.
STATE_UNREPORTED_HOLDS = [
    ("hcai_util_nonresponse_csv", "facility_not_a_facility_number", "5"),
    ("hcai_util_nonresponse_csv", "nonresponse_without_period", "3"),
    ("hcai_util_pages_csv", "county_not_matched", "2"),
    ("hcai_util_pages_csv", "facility_not_a_facility_number", "7"),
    ("hcai_util_pages_csv", "period_not_a_date", "2"),
    ("hcai_util_pages_csv", "period_reversed", "1"),
    ("hcai_util_pages_csv", "value_not_a_number", "3"),
    ("illinois_report_card_csv", "county_not_matched", "2"),
    ("illinois_report_card_csv", "demonstration_entity", "3"),
    ("illinois_report_card_csv", "entity_not_a_number", "2"),
    ("illinois_report_card_csv", "measure_not_a_number", "1"),
    ("illinois_report_card_csv", "period_reversed", "1"),
    ("illinois_report_card_csv", "value_not_a_number", "2"),
]
CMI_STAGE_TEST, SHEET_STAGE_TEST = "int_cmi_hospital_rows_one_rule_stage", "assert_sheet_stages_name_read_sheets"
# Each failing case changes the base fixture, or drops label and period rows, and names the one dbt test that must catch it.
FAILING: dict[str, tuple[str, tuple[Stored, ...], frozenset[str]]] = {
    "occmix_uncast_value": (
        "assert_occmix_values_cast",
        tuple(replace(item, content=(OM_HEADER, OM_ROWS[1].replace("1,200", "not-a-number"), *OM_ROWS[2:])) if item.key == "om01" else item for item in BASE),
        frozenset(),
    ),
    "occmix_malformed_grouping": (
        "assert_occmix_values_cast",
        tuple(replace(item, content=tuple(line.replace("1,200", "12,00") for line in item.content)) if item.key == "om01" else item for item in BASE),
        frozenset(),
    ),
    "occmix_unknown_layout": (
        "assert_occmix_layouts_known",
        tuple(
            replace(
                item,
                content=tuple(
                    line.replace("RNSAL", "unknown_salary")
                    .replace("RNHR", "unknown_hours")
                    .replace("nursehr", "unknown_total")
                    .replace("LPNSTHR", "unknown_lpnst")
                    .replace("NAORATHR", "unknown_naorat")
                    .replace("MAHR", "unknown_ma")
                    for line in item.content
                ),
            )
            if item.key == "om01"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    "name_clash": ("assert_no_release_name_clash", (*BASE, Stored("cms_hai_hospital", "h06", "2021-01-27", HAI_FILE, sha("a9"), 2)), frozenset()),
    # Bronze holds rows of a copy the copies table lists as not loaded.
    "copy_rows_in_bronze": (
        "assert_file_copies_match_bronze_objects",
        tuple(replace(item, force_loaded=True) if item.key == "c02" else item for item in BASE),
        frozenset(),
    ),
    "stale_hold": ("assert_label_holds_name_stored_files", tuple(item for item in BASE if item.sha != list(HELD)[1]), frozenset()),
    "two_checksums": (
        "assert_file_copies_one_checksum_per_object",
        tuple(replace(item, second_sha=sha("f1")) if item.key == "c03" else item for item in BASE),
        frozenset(),
    ),
    # Copies of one file named for two fiscal years, with no owner hold.
    "unheld_conflict": (
        "assert_label_conflicts_are_held",
        (
            *BASE,
            Stored("cms_ipps_text_lines", "i07", "CMS_IPPS__e", "FY 2017 Final Rule Impact File.txt", sha("d9"), 1),
            Stored("cms_ipps_text_lines", "i08", "CMS_IPPS__f", "FY 2018 Final Rule Impact File.txt", sha("d9"), 1),
        ),
        frozenset(),
    ),
    # bronze.file_periods misses one POS file.
    "pos_missing_period": ("assert_pos_files_have_periods", BASE, frozenset({"pb"})),
    # A POS bed count that is not a number.
    "pos_uncast_value": (
        "assert_pos_values_cast",
        tuple(with_record(item, pos("010003", state_cd="AL", bed_cnt="12a")) if item.key == "pb" else item for item in BASE),
        frozenset(),
    ),
    # One CCN twice in one POS file.
    "pos_duplicate_ccn": (
        "unique_int_pos_hospital_snapshots_snapshot_key",
        tuple(with_record(item, pos("010002", state_cd="AL")) if item.key == "pb" else item for item in BASE),
        frozenset(),
    ),
    # A file of a CMI snapshot whose family is neither read as CMI nor reviewed as not CMI.
    "cmi_unreviewed_family": (
        "assert_cmi_families_reviewed",
        (*BASE, replace(cmi_case((CMI_HEADER, "010001\t1.5\t10\t15")), member="FY 2020 CMI Extra Table.txt")),
        frozenset(),
    ),
    # A CMI file with no CMI column.
    "cmi_unknown_layout": ("assert_cmi_files_have_layout", (*BASE, cmi_case(("Prov\tIndex", "010001\t1.5"))), frozenset()),
    # A CMI column that holds the transfer-adjusted values.
    "cmi_transfer_adjusted": ("assert_cmi_matches_relative_weights", (*BASE, cmi_case((CMI_HEADER, "010001\t1.6735\t8178\t13823.43"))), frozenset()),
    # A CMI outside the plausible range.
    "cmi_out_of_range": ("assert_cmi_values_plausible", (*BASE, cmi_case((CMI_HEADER, "010001\t12.5\t\t"))), frozenset()),
    # A workbook of two stages with a reviewed stage for only one of its sheets.
    "cmi_sheet_without_stage": (CMI_STAGE_TEST, BASE, frozenset()),
    # A sheet stage for a sheet that the workbook does not hold; another workbook has a sheet of that name.
    "sheet_stage_names_no_sheet": (SHEET_STAGE_TEST, BASE, frozenset()),
    # A sheet stage that the workbook's name of two stages lacks, although its name of one stage for another year has it.
    "sheet_stage_not_in_label": (SHEET_STAGE_TEST, BASE, frozenset()),
    # The workbook of two stages published again under a name of two stages, of which one is no stage of its sheets.
    "sheet_stage_not_in_every_label": (
        SHEET_STAGE_TEST,
        (
            *BASE,
            Stored(
                "cms_ipps_sheet_rows",
                "t5",
                "main-cmi-ipps__t5",
                "FY25 CMIs V42 Billed DRGs FR and PR 2028.xls",
                COMBINED_WORKBOOK,
                7,
                "main-cmi-ipps__t5",
                content=COMBINED_ROWS,
            ),
        ),
        frozenset(),
    ),
    # A sheet stage that changes nothing: the case-mix models read the workbook under a name of one stage. Its name of two stages is in a capture they skip.
    "sheet_stage_changes_nothing": (
        SHEET_STAGE_TEST,
        (
            *BASE,
            Stored(
                "cms_ipps_sheet_rows",
                "t6",
                "main-cmi-ipps__t6",
                "FY23 CMIs - V40 Billed DRGs (FR 2025).xls",
                ONE_STAGE_WORKBOOK,
                2,
                "main-cmi-ipps__t6",
                content=ONE_SHEET_ROWS,
            ),
            Stored(
                "cms_ipps_sheet_rows",
                "t7",
                "CMS_IPPS__t7",
                "FY23 CMIs V40 Billed DRGs FR and PR 2025.xls",
                ONE_STAGE_WORKBOOK,
                2,
                "CMS_IPPS__t7",
                content=ONE_SHEET_ROWS,
            ),
        ),
        frozenset(),
    ),
    # A cost report whose period starts in another fiscal year than its file.
    "cost_report_wrong_year": (
        "assert_cost_report_fiscal_years",
        tuple(
            with_record(item, cc(rpt_rec_num="090003", provider_ccn="010009", fiscal_year_begin_date="01/01/2020", fiscal_year_end_date="12/31/2020"))
            if item.key == "c03"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A cost-report amount that is not a number.
    "cost_report_uncast_value": (
        "assert_cost_report_values_cast",
        tuple(
            with_record(item, cc(rpt_rec_num="090004", provider_ccn="010009", fiscal_year_begin_date="10/01/2021", number_of_beds="12a"))
            if item.key == "c03"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An impact-like family that is neither read nor excluded.
    "impact_unreviewed_family": (
        "assert_impact_families_reviewed",
        (*BASE, impact_case(("Provider Number\tBeds", "010001\t10"), member="FY 2026 IPPS Final Rule Impact Supplement.txt")),
        frozenset(),
    ),
    # A read impact file with no header row.
    "impact_no_header": ("assert_impact_files_have_layout", (*BASE, impact_case(("010001\tAlpha\t0.9",))), frozenset()),
    # Two headers of one file that map to one field.
    "impact_repeated_field": (
        "assert_impact_files_have_layout",
        (*BASE, impact_case(("Provider Number\tMedicare Percentage\tMCR_PCT", "010001\t0.1\t0.1"))),
        frozenset(),
    ),
    # A numeric value that is not a number.
    "impact_uncast_value": ("assert_impact_values_cast", (*BASE, impact_case(("Provider Number\tBeds", "010001\t12a"))), frozenset()),
    # An HHS number that is not a plain number, and a week that is not YYYY/MM/DD.
    "hhs_value_uncast": (
        "assert_hhs_onc_values_cast",
        tuple(
            with_record(item, cc(hospital_pk="010009", collection_week="2021/01/03", total_beds_7_day_avg="12a")) if item.key == "hh1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    "hhs_week_uncast": (
        "assert_hhs_onc_values_cast",
        tuple(with_record(item, cc(hospital_pk="010009", collection_week="2021-01-17")) if item.key == "hh1" else item for item in BASE),
        frozenset(),
    ),
    # Every row of one state-source file is held: nothing of the file reaches silver, which the row reconciliation refuses.
    "state_file_all_held": (
        "assert_state_rows_reconcile",
        tuple(
            replace(item, records=(cc(entity_id="x", county_name="Cook", measure_id="101", value="1.6", **IL_PERIOD),)) if item.key == "il2" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A real county that no list names in every row of an Illinois file: a file that is all held for the generic county reason is no demonstration file.
    "state_real_county_file_all_held": (
        "assert_state_rows_reconcile",
        (*BASE, *IL_REAL_COUNTY_UNMATCHED_FILE),
        frozenset(),
    ),
    # A non-response listing with one more row whose period cell holds text that is no date: one row is held for another reason, so the file is not exempt.
    "state_nonresponse_file_with_other_hold": (
        "assert_state_rows_reconcile",
        (*BASE, *UTIL_LISTING_WITH_TEXT_PERIOD),
        frozenset(),
    ),
    # A facility number with a stray character is no label row: a file with six rows that fail the facility number is not exempt.
    "state_nonresponse_file_with_malformed_facility": (
        "assert_state_rows_reconcile",
        (*BASE, *UTIL_LISTING_WITH_MALFORMED_FACILITY),
        frozenset(),
    ),
    # An empty period row with an unsafe number keeps value_not_a_number, so the listing's exemption does not hide it.
    "state_nonresponse_listing_with_unsafe_value": (
        "assert_state_rows_reconcile",
        (*BASE, *UTIL_LISTING_WITH_UNSAFE_VALUE),
        frozenset(),
    ),
    # An empty period row whose county no list names keeps county_not_matched.
    "state_nonresponse_listing_with_unmatched_county": (
        "assert_state_rows_reconcile",
        (*BASE, *UTIL_LISTING_WITH_UNMATCHED_COUNTY),
        frozenset(),
    ),
    # A Promoting Interoperability criterion that is neither Y nor N.
    "onc_flag_uncast": (
        "assert_hhs_onc_values_cast",
        tuple(
            with_record(item, cc(facility_id="010009", meets_criteria_for_promoting_interoperability_of_ehrs="Maybe", year="2023"))
            if item.key == "oc1"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An owner row that is not an organisation.
    "owner_individual": ("assert_owner_rows_are_organisations", (*BASE, owner_case(type_owner="I")), frozenset()),
    # An owner flag that is neither Y nor N, and a share above 100.
    "owner_flag_uncast": ("assert_ownership_values_cast", (*BASE, owner_case(private_equity_company_owner="X")), frozenset()),
    "owner_share_out_of_range": ("assert_ownership_values_cast", (*BASE, owner_case(percentage_ownership="150")), frozenset()),
    # A change-of-ownership date that is not M/D/YYYY.
    "chow_date_uncast": (
        "assert_ownership_values_cast",
        tuple(with_record(item, cc(enrollment_id_buyer="O20000000008", effective_date="2022-07-01")) if item.key == "xw2" else item for item in BASE),
        frozenset(),
    ),
    # An owner file without a recorded period.
    "ownership_no_period": ("assert_ownership_files_have_periods", BASE, frozenset({"ow1"})),
    # A Medicare inpatient file whose name has no data year.
    "mup_no_data_year": (
        "assert_mup_files_have_data_year",
        (
            *BASE,
            Stored(
                "cms_medicare_inpatient_by_provider",
                "mp9",
                "CMS_MEDICARE_PROVIDER__b",
                "MUP_INP_Prv.CSV",
                sha("mp9"),
                1,
                records=(cc(rndrng_prvdr_ccn="010009", tot_dschrgs="20"),),
            ),
        ),
        frozenset(),
    ),
    # A data year whose DRG cells come from two files, which the sepsis share would sum.
    "mup_drg_year_twice": (
        "assert_mup_drg_one_file_per_data_year",
        (
            *BASE,
            Stored(
                "cms_medicare_inpatient_by_drg",
                "md9",
                "CMS_MUP_DRG__b",
                "MUP_INP_RY25_P03_V10_DY23_PrvSvc.CSV",
                sha("md9"),
                1,
                records=(cc(rndrng_prvdr_ccn="010001", drg_cd="871", tot_dschrgs="60"),),
            ),
        ),
        frozenset(),
    ),
    # A Medicare inpatient count that is not a plain number.
    "mup_uncast_value": (
        "assert_mup_values_cast",
        tuple(with_record(item, cc(rndrng_prvdr_ccn="010009", tot_benes="1,000")) if item.key == "mp2" else item for item in BASE),
        frozenset(),
    ),
    # A HUD file without its recorded quarter.
    "geography_no_period": ("assert_geography_files_have_periods", BASE, frozenset({"hz2"})),
    # A HUD ratio that is not a number.
    "hud_uncast_ratio": (
        "assert_geography_values_cast",
        tuple(with_record(item, hud("02108", "25025", "abc", "1")) if item.key == "hz2" else item for item in BASE),
        frozenset(),
    ),
    # A ZIP whose residential ratios sum to neither 0 nor 1.
    "hud_ratio_sum_off": (
        "assert_hud_ratios_normalized",
        tuple(
            with_record(with_record(item, hud("02109", "25025", "0.6", "0.6")), hud("02109", "25017", "0.2", "0.4")) if item.key == "hz2" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An edge without its reciprocal.
    "adjacency_one_way": (
        "assert_adjacency_edges_reciprocal",
        tuple(with_record(item, adjacent("Autauga County, AL", "01001", "Elmore County, AL", "01051", "500")) if item.key == "aj1" else item for item in BASE),
        frozenset(),
    ),
    # A 2013 RUCC sheet whose header changed.
    "rucc_unknown_layout": (
        "assert_geography_layouts_known",
        tuple(replace(item, content=(item.content[0].replace("RUCC_2013", "RUCC_Code"), *item.content[1:])) if item.key == "rs1" else item for item in BASE),
        frozenset(),
    ),
    # A secondary RUCA code outside the published labels.
    "ruca_unknown_code": (
        "assert_geography_values_cast",
        tuple(
            with_record(item, cc(zipcode="99951", state="AK", zipcodetype="ZIP Code Area", primaryruca="4", secondaryruca="4.7")) if item.key == "rz1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A service-area count that is neither a number nor the suppression mark.
    "hsa_uncast_count": (
        "assert_geography_values_cast",
        tuple(with_record(item, hsa("010001", "32423", "12a", "60", "500")) if item.key == "hs2" else item for item in BASE),
        frozenset(),
    ),
    # A mapped column whose published label changed.
    "acs_label_changed": (
        "assert_acs_labels_match_map",
        tuple(replace(item, labels=(("GEO_ID", "Geography"), ("DP04_0078PE", DP04_LABELS["1.51 or more"]))) if item.key == "a23" else item for item in BASE),
        frozenset(),
    ),
    # A loaded vintage the map does not cover.
    "acs_vintage_unmapped": (
        "assert_acs_map_covers_files",
        (
            *BASE,
            Stored(
                "acs_dp04",
                "a24",
                "ACS__d24",
                "ACSDP5Y2024.DP04-Data.csv",
                sha("a24"),
                1,
                records=(acs("0500000US01001", dp04_0078pe="3.3"),),
                labels=(("GEO_ID", "Geography"), ("DP04_0078PE", DP04_LABELS["1.01 to 1.50"])),
            ),
        ),
        frozenset(),
    ),
    # An ACS value that is neither a number nor a published token.
    "acs_value_uncast": (
        "assert_county_context_values_cast",
        tuple(with_record(item, acs("0500000US01003", s1701_c03_001e="12a")) if item.key == "s23" else item for item in BASE),
        frozenset(),
    ),
    # An SVI field that is neither a number nor -999.
    "svi_value_uncast": (
        "assert_county_context_values_cast",
        tuple(with_record(item, svi_row(st="01", fips="01003", ep_pov150="abc")) if item.key == "sv22" else item for item in BASE),
        frozenset(),
    ),
    # A SAHIE file whose preamble no longer defines code 0 as under 65.
    "sahie_category_changed": (
        "assert_sahie_files_consistent",
        tuple(
            replace(item, preamble=tuple(line.replace("Under 65 years", "Under 19 years") for line in item.preamble)) if item.key == "sh22" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A SAHIE row whose year differs from its file's.
    "sahie_year_mismatch": (
        "assert_sahie_files_consistent",
        tuple(with_record(item, sahie_row("01003", year="2021", nipr="100")) if item.key == "sh22" else item for item in BASE),
        frozenset(),
    ),
    # A SAIPE county row whose numeric positions hold text.
    "saipe_value_uncast": (
        "assert_income_labor_values_cast",
        tuple(
            replace(item, rows=3, content=(*item.content, saipe_line("01", "5", saipe_values("12a", "1", "2", "3", "4", "5", "6", "7", "8"), "Barbour County")))
            if item.key == "sp99"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A BLS measure code outside the four LAUS measures.
    "bls_unknown_measure": (
        "assert_income_labor_values_cast",
        tuple(with_record(item, bls_row("09", "2023", "M01", "1")) if item.key == "bl1" else item for item in BASE),
        frozenset(),
    ),
    # A TPS file with neither fiscal_year nor a reviewed year.
    "tps_undated": (
        "assert_program_years_dated",
        (*BASE, Stored("cms_cc_hvbp_tps", "tpx", "2018-01-04", "hvbp_tps_12_01_2017.csv", sha("tpx"), 1, records=(tps_row("37.0", facility_id="010001"),))),
        frozenset(),
    ),
    "outcome_measure_unknown": (
        "assert_hai_outcome_measures_known",
        (*BASE, Stored("cms_hai_hospital", "hx4", "2022-06-01", "HAI_Bad_Measure.csv", sha("ax4"), 1, content=("990001|HAI_7_SIR|01/01/2021|12/31/2021|0.5",))),
        frozenset(),
    ),
    # A HAC score that is not a number, a token or the reviewed value.
    "hac_value_uncast": (
        "assert_validation_values_cast",
        tuple(with_record(item, hac_row("010007", "2024", "5..5", "No")) if item.key == "ha3" else item for item in BASE),
        frozenset(),
    ),
    # A visits score that is neither a number nor a published token.
    "validation_value_uncast": (
        "assert_validation_values_cast",
        tuple(with_record(item, cc(facility_id="010005", measure_id="OP_36", score="1O.5", **DATES_2022)) if item.key == "vi1" else item for item in BASE),
        frozenset(),
    ),
    # An HRRP count with an unknown token.
    "hrrp_token_unknown": (
        "assert_validation_values_cast",
        tuple(with_record(item, hrrp_row("010005", "READM-30-PN-HRRP", "0.98", "NA*")) if item.key == "hr1" else item for item in BASE),
        frozenset(),
    ),
    # An MMD label the reviewed map does not name.
    "mmd_label_unmapped": (
        "assert_mmd_labels_have_unit",
        tuple(
            with_record(item, mmd_row("2023", "Unreviewed Condition", "1005", "Barbour County", "ALABAMA", "Rural", "500-999", "4.2"))
            if item.key == "mm02"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A file named for one control holding another control's label.
    "mmd_file_control_disagrees": (
        "assert_mmd_controls_match_labels",
        tuple(
            with_record(item, mmd_row("2023", AMI, "1005", "Barbour County", "ALABAMA", "Rural", "500-999", "1.1")) if item.key == "mm02" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An MMD value that is not a number.
    "mmd_value_uncast": (
        "assert_shortage_values_cast",
        tuple(
            with_record(item, mmd_row("2023", ALZHEIMERS, "1005", "Barbour County", "ALABAMA", "Rural", "500-999", "x")) if item.key == "mm02" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # Two different HPSA rows for one ID, designation date and geography.
    "hpsa_repeated_grain": (
        "assert_shortage_grain",
        tuple(
            with_record(item, hpsa_row("101", "16", "Designated", "08/13/2013", "07/02/2018", "", "01001", "01001")) if item.key == "hp1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An HPSA date in another format.
    "hpsa_date_uncast": (
        "assert_shortage_values_cast",
        tuple(
            with_record(item, hpsa_row("105", "9", "Designated", "2013-08-13", "07/02/2018", "", "01007", "01007")) if item.key == "hp1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # An MUA score that is not a number.
    "mua_score_uncast": (
        "assert_shortage_values_cast",
        tuple(
            with_record(item, mua_row("00701", "MUA", "Designated", "2005-10-28", "2005-10-28", "", "n/a", "Baldwin", "01003")) if item.key == "mu1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # Two different MUA rows for one component of one designation.
    "mua_repeated_grain": (
        "assert_shortage_grain",
        tuple(
            with_record(item, mua_row("00518", "MUA", "Designated", "2001-11-22", "2009-12-15", "", "55.00", "Pasco", "12101")) if item.key == "mu1" else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A repeated WONDER county-year whose values differ between exports.
    "wonder_repeat_differs": (
        "assert_wonder_repeats_identical",
        tuple(replace(item, records=(wonder_row("01001", "2024", "521", "Unreliable"),)) if item.key == "wd3" else item for item in BASE),
        frozenset(),
    ),
    # A PLACES release with the same observation twice for one county, measure, value type and data year (two different values are held, not a failure).
    "places_repeated_grain": (
        "assert_county_health_grain",
        tuple(
            with_record(
                item, places_row("2023", "AL", "01001", "DIABETES", "12.1", low_confidence_limit="11.0", high_confidence_limit="13.2", locationname="Autauga")
            )
            if item.key == "pl25"
            else item
            for item in BASE
        ),
        frozenset(),
    ),
    # A PLACES value that is not a number.
    "places_value_uncast": (
        "assert_county_health_values_cast",
        tuple(with_record(item, places_row("2023", "AL", "01005", "DIABETES", "12a")) if item.key == "pl25" else item for item in BASE),
        frozenset(),
    ),
    # A geographic variation value that is neither a number nor *.
    "gv_value_uncast": (
        "assert_county_health_values_cast",
        tuple(with_record(item, gv_row("2021", "County", "01001", ma_prtcptn_rate="x")) if item.key == "gv1" else item for item in BASE),
        frozenset(),
    ),
    # An emergency-services value that is neither Yes nor No.
    "hgi_uncast_value": (
        "assert_hgi_values_cast",
        tuple(with_record(item, (("facility_id", "010009"), ("emergency_services", "Maybe"))) if item.key == "g2" else item for item in BASE),
        frozenset(),
    ),
    "retired_code_in_latest_adjacency_list": (
        "assert_retired_codes_not_in_latest_list",
        tuple(with_record(item, adjacent("South Boston city, VA", "51780", "Halifax County, VA", "51083")) if item.key == "aj1" else item for item in BASE),
        frozenset(),
    ),
}
# A bronze table whose columns differ from the ones its staging view reads (live finding of Nov 18 2026: silver_5763ca12 stopped on a Binder Error
# for the HCAI finance staging view, whose bronze table held another dataset). Each case rewrites the table after the fixture tables exist. A table with
# no row reads as a typed empty result whatever its columns; a table with rows and other columns, or one column fewer, stops the view with a message that
# names the table and the columns.
LINEAGE_ONLY = "CREATE OR REPLACE TABLE bronze.{table} AS SELECT _object_key, _member_sha256, _row_number FROM bronze.{table} WHERE false;"
OTHER_COLUMNS = "CREATE OR REPLACE TABLE bronze.{table} AS SELECT _object_key, _member_sha256, _row_number, 'page' AS page_text FROM bronze.{table}{rows};"
WITHOUT_NONRESPONSE = tuple(item for item in BASE if item.table != "hcai_util_nonresponse_csv")
# case -> (objects, SQL on the fixture tables, the view that reads the table)
BRONZE_SHAPES: dict[str, tuple[tuple[Stored, ...], str, str]] = {
    "nonresponse_without_data_columns": (WITHOUT_NONRESPONSE, LINEAGE_ONLY.format(table="hcai_util_nonresponse_csv"), "stg_hcai_util_nonresponse_csv"),
    "nonresponse_other_columns_no_rows": (
        WITHOUT_NONRESPONSE,
        OTHER_COLUMNS.format(table="hcai_util_nonresponse_csv", rows=" WHERE false"),
        "stg_hcai_util_nonresponse_csv",
    ),
    "util_pages_other_columns": (BASE, OTHER_COLUMNS.format(table="hcai_util_pages_csv", rows=""), "stg_hcai_util_pages_csv"),
    "util_nonresponse_other_columns": (BASE, OTHER_COLUMNS.format(table="hcai_util_nonresponse_csv", rows=""), "stg_hcai_util_nonresponse_csv"),
    "illinois_other_columns": (BASE, OTHER_COLUMNS.format(table="illinois_report_card_csv", rows=""), "stg_illinois_report_card_csv"),
    "illinois_one_column_short": (
        BASE,
        "CREATE OR REPLACE TABLE bronze.illinois_report_card_csv AS SELECT * EXCLUDE (county_name) FROM bronze.illinois_report_card_csv;",
        "stg_illinois_report_card_csv",
    ),
}
BRONZE_SHAPES_EMPTY = ("nonresponse_without_data_columns", "nonresponse_other_columns_no_rows")
# case -> the words the refusal of the view must hold: the table and the columns it names
BRONZE_SHAPES_REFUSED: dict[str, tuple[str, ...]] = {
    "util_pages_other_columns": ("hcai_util_pages_csv", "missing fac_no, fac_name", "page_text"),
    "util_nonresponse_other_columns": ("hcai_util_nonresponse_csv", "missing fac_no, fac_name", "page_text"),
    "illinois_other_columns": ("illinois_report_card_csv", "missing entity_id, name", "page_text"),
    "illinois_one_column_short": ("illinois_report_card_csv", "missing county_name;"),
}
# The two global staging tests (rows against files, one row per file row) read every staged table. A planted bronze defect must fail the test that names
# it, so a removed model can never leave them disabled without a failing case (dbt disables a test whose ref names a missing model and skips nothing).
GLOBAL_CHECKS: dict[str, tuple[str, str]] = {
    "staging_row_repeated_in_bronze": (
        "assert_staging_unique_grain",
        "INSERT INTO bronze.hcai_util_pages_csv SELECT * FROM bronze.hcai_util_pages_csv WHERE _row_number = 1;",
    ),
}
# A file whose recorded row count differs from the rows its staging view holds (a copy counted twice, or a lost row). The case patches the row count of the
# files model by one in the copy of the dbt project, so only the rows-against-files test sees the difference.
COUNT_OFF_BY_ONE = "staging_rows_differ_from_file_rows"
# The reviewed sheet stages of the fixture project; the committed seed holds the header only until a workbook of two stages is loaded.
SHEET_STAGES_SEED = "seeds/ipps_sheet_stages.csv"
CN_STAGE = f"cms_ipps_sheet_rows,{COMBINED_WORKBOOK},{CN_SHEET},correction,synthetic fixture sheet\n"
FR_STAGE = f"cms_ipps_sheet_rows,{COMBINED_WORKBOOK},{FR_SHEET},final,synthetic fixture sheet\n"
OTHER_STAGE = f"cms_ipps_sheet_rows,{OTHER_COMBINED_WORKBOOK},{FR_SHEET},proposed,synthetic fixture sheet\n"
SHEET_STAGES = "bronze_table,member_sha256,sheet_name,rule_stage,evidence\n" + CN_STAGE + FR_STAGE + OTHER_STAGE
PROJECT_PATCHES: dict[str, tuple[str, str, str]] = {
    COUNT_OFF_BY_ONE: ("models/silver/staging/stg_bronze__files.sql", "max(copies.row_count) as row_count", "max(copies.row_count) + 1 as row_count"),
    "cmi_sheet_without_stage": (SHEET_STAGES_SEED, FR_STAGE, ""),
    "sheet_stage_names_no_sheet": (SHEET_STAGES_SEED, FR_STAGE, FR_STAGE + FR_STAGE.replace(FR_SHEET, "MPR CMIs")),
    "sheet_stage_not_in_label": (SHEET_STAGES_SEED, FR_STAGE, FR_STAGE.replace(",final,", ",proposed,")),
    "sheet_stage_changes_nothing": (
        SHEET_STAGES_SEED,
        FR_STAGE,
        FR_STAGE + FR_STAGE.replace(COMBINED_WORKBOOK, ONE_STAGE_WORKBOOK),
    ),
}
# The refusals of a sheet stage: the named test must be the one failure of the build.
SHEET_STAGE_CASES = frozenset(case for case, (test, _objects, _unlabelled) in FAILING.items() if test in (CMI_STAGE_TEST, SHEET_STAGE_TEST))
COUNTY_CODE_REUSED = tuple(
    with_record(
        with_record(item, adjacent("Skagway Municipality, AK", "02230", "Hoonah-Angoon Census Area, AK", "02105")),
        adjacent("Hoonah-Angoon Census Area, AK", "02105", "Skagway Municipality, AK", "02230"),
    )
    if item.key == "aj1"
    else item
    for item in BASE
)
# Reviewed pairs under different names, as committed in the overrides file.
FIXTURE_RENAMED = ((sha("k1"), sha("k2")),)
# The container name the fixture objects stand in, so names without a year still get one.
FIXTURE_CONTAINER = "FY_2021_fixture.zip"
TEXT_TABLES = {
    "cms_ipps_text_lines",
    "cms_occupational_mix_text_lines",
    "cms_occupational_mix_text_lines_utf16",
    "county_adjacency_2010_text_lines",
    "saipe_text_lines",
}
SHEET_TABLES = {"cms_ipps_sheet_rows", "cms_occupational_mix_sheet_rows", "hud_zip_county_sheet_rows", "rucc_sheet_rows", "ruca_sheet_rows"}


FIXTURE_COLUMNS = (
    "bronze_table",
    "_object_key",
    "_source_id",
    "_snapshot_id",
    "_dataset_id",
    "_release_id",
    "_s3_key",
    "_s3_version_id",
    "_member_path",
    "_member_sha256",
    "_row_number",
    "value",
    "line_text",
    "sheet_name",
    "cells_text",
    "facility_id",
    "provider_id",
    "state",
    "measure_id",
    "start_date",
    "end_date",
    "measure_start_date",
    "measure_end_date",
    "score",
    "footnote",
    "measure_name",
    "compared_to_national",
)
# Splits the fixture CSV (path in the fixture_csv variable) into the bronze tables; fixed text, never built from values.
FIXTURE_SQL = """CREATE SCHEMA bronze;
CREATE TABLE fixture AS
    SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('fixture_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_hai_hospital AS
    SELECT * EXCLUDE (bronze_table, line_text, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_hai_hospital';
CREATE TABLE bronze.cms_hai_state AS
    SELECT * EXCLUDE (bronze_table, line_text, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_hai_state';
CREATE TABLE bronze.cms_hai_national AS
    SELECT * EXCLUDE (bronze_table, line_text, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_hai_national';
CREATE TABLE bronze.cms_hospital_cost_reports AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_hospital_cost_reports_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_ipps_sas AS
    SELECT * EXCLUDE (bronze_table, line_text, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_ipps_sas';
CREATE TABLE bronze.cms_ipps_text_lines AS
    SELECT * EXCLUDE (bronze_table, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_ipps_text_lines';
CREATE TABLE bronze.cms_occupational_mix_text_lines AS
    SELECT * EXCLUDE (bronze_table, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_occupational_mix_text_lines';
CREATE TABLE bronze.cms_occupational_mix_text_lines_utf16 AS
    SELECT * EXCLUDE (bronze_table, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'cms_occupational_mix_text_lines_utf16';
CREATE TABLE bronze.cms_ipps_sheet_rows AS
    SELECT * EXCLUDE (bronze_table, line_text, cells_text), _row_number AS sheet_row, string_split(cells_text, '|') AS cells
    FROM fixture WHERE bronze_table = 'cms_ipps_sheet_rows';
CREATE TABLE bronze.cms_occupational_mix_sheet_rows AS
    SELECT * EXCLUDE (bronze_table, line_text, cells_text), _row_number AS sheet_row, string_split(cells_text, '|') AS cells
    FROM fixture WHERE bronze_table = 'cms_occupational_mix_sheet_rows';
CREATE TABLE bronze.county_adjacency_2010_text_lines AS
    SELECT * EXCLUDE (bronze_table, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'county_adjacency_2010_text_lines';
CREATE TABLE bronze.saipe_text_lines AS
    SELECT * EXCLUDE (bronze_table, sheet_name, cells_text) FROM fixture WHERE bronze_table = 'saipe_text_lines';
CREATE TABLE bronze.hud_zip_county_sheet_rows AS
    SELECT * EXCLUDE (bronze_table, line_text, cells_text), _row_number AS sheet_row, string_split(cells_text, '|') AS cells
    FROM fixture WHERE bronze_table = 'hud_zip_county_sheet_rows';
CREATE TABLE bronze.rucc_sheet_rows AS
    SELECT * EXCLUDE (bronze_table, line_text, cells_text), _row_number AS sheet_row, string_split(cells_text, '|') AS cells
    FROM fixture WHERE bronze_table = 'rucc_sheet_rows';
CREATE TABLE bronze.ruca_sheet_rows AS
    SELECT * EXCLUDE (bronze_table, line_text, cells_text), _row_number AS sheet_row, string_split(cells_text, '|') AS cells
    FROM fixture WHERE bronze_table = 'ruca_sheet_rows';
DROP TABLE fixture;
CREATE TABLE bronze.cms_provider_of_services AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_provider_of_services_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_hospital_general_information AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_hospital_general_information_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_hospital_enrollments AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_hospital_enrollments_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_hospital_owners AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_hospital_owners_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_change_of_ownership AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_change_of_ownership_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_timely_and_effective_care_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_timely_and_effective_care_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_unplanned_hospital_visits_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_unplanned_hospital_visits_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_complications_and_deaths_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_complications_and_deaths_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_hospital_readmissions_reduction_program_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(
        getvariable('cms_cc_hospital_readmissions_reduction_program_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"'
    );
CREATE TABLE bronze.cms_cc_hac_reduction_program_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_hac_reduction_program_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_hvbp_tps AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_hvbp_tps_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_maternal_health_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_maternal_health_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_cc_hcahps_hospital AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_cc_hcahps_hospital_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_medicare_inpatient_by_provider AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_medicare_inpatient_by_provider_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_medicare_inpatient_by_drg AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_medicare_inpatient_by_drg_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hhs_capacity_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hhs_capacity_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.onc_pi_chpl_linkage_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('onc_pi_chpl_linkage_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.onc_pi_attestations_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('onc_pi_attestations_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hcai_finance_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hcai_finance_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hcai_util_pages_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hcai_util_pages_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hcai_util_nonresponse_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hcai_util_nonresponse_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.illinois_report_card_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('illinois_report_card_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hud_zip_county AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hud_zip_county_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.county_adjacency AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('county_adjacency_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.rucc AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('rucc_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.ruca_tracts_2020 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('ruca_tracts_2020_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.ruca_zip_2020 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('ruca_zip_2020_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.ruca_zip_2010 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('ruca_zip_2010_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_hsa_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_hsa_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.svi AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('svi_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_dp02 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_dp02_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_dp03 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_dp03_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_dp04 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_dp04_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_dp05 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_dp05_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_s0101 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_s0101_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_s0601 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_s0601_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_s1701 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_s1701_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_s2503 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_s2503_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_s2701 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_s2701_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_b16005 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_b16005_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_b19013 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_b19013_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_b25070 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_b25070_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_b25091 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_b25091_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_b26001 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_b26001_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_c16001 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_c16001_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_b16005 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_b16005_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_b19013 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_b19013_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_b25070 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_b25070_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_b25091 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_b25091_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_b26001 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_b26001_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.acs_summary_c16001 AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('acs_summary_c16001_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.sahie AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('sahie_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.bls_laus AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('bls_laus_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.places AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('places_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_geographic_variation_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_geographic_variation_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.wonder_county_mortality AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('wonder_county_mortality_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.cms_mmd_csv AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('cms_mmd_csv_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hrsa_hpsa_detail AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hrsa_hpsa_detail_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.hrsa_mua_detail AS SELECT * REPLACE (_row_number::BIGINT AS _row_number)
    FROM read_csv(getvariable('hrsa_mua_detail_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.file_preambles AS SELECT * REPLACE (line_number::INTEGER AS line_number)
    FROM read_csv(getvariable('file_preambles_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.file_periods AS SELECT *
    FROM read_csv(getvariable('file_periods_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.column_map AS SELECT * REPLACE (position::INTEGER AS position)
    FROM read_csv(getvariable('column_map_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.stored_copies AS
    SELECT * REPLACE (byte_count::BIGINT AS byte_count, loaded::BOOLEAN AS loaded, retired::BOOLEAN AS retired)
    FROM read_csv(getvariable('copies_csv'), header = true, all_varchar = true, delim = ',', quote = '"', escape = '"');
CREATE TABLE bronze.file_metadata AS
    SELECT * FROM read_json(getvariable('metadata_json'), columns = {METADATA_COLUMNS});


"""
METADATA_COLUMNS = ", ".join(
    f"'{field}': '{'BIGINT' if field in bronze_metadata.BIGINT_FIELDS else 'BOOLEAN' if field in {'loaded', 'retired', 'failed_attempt'} else 'VARCHAR'}'"
    for field in bronze_metadata.FIELDS
)
FIXTURE_SQL = FIXTURE_SQL.replace("{METADATA_COLUMNS}", "{" + METADATA_COLUMNS + "}")
COPY_COLUMNS = (
    "table_name",
    "_object_key",
    "sha256",
    "s3_key",
    "s3_version_id",
    "source_id",
    "snapshot_id",
    "dataset_id",
    "release_id",
    "release_partition",
    "manifest_key",
    "manifest_version_id",
    "member_path",
    "file_name",
    "byte_count",
    "loaded",
    "retired",
)


def loaded_keys(objects: Iterable[Stored]) -> set[str]:
    """Return the copies bronze loads: the smallest object key of each table's file."""
    canonical: dict[tuple[str, str], str] = {}
    for item in objects:
        file = (item.table, item.sha)
        canonical[file] = min(canonical.get(file, item.key), item.key)
    return set(canonical.values())


def copies_csv(objects: Iterable[Stored]) -> str:
    """Return the copies table as CSV: every stored copy with its lineage and whether bronze loads it."""
    items = list(objects)
    loaded = loaded_keys(items)
    keepers = {(item.table, item.sha): item.key for item in items if item.key in loaded}
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(COPY_COLUMNS)
    for item in items:
        file_name = item.member.rsplit("!", 1)[-1].rsplit("/", 1)[-1]
        writer.writerow(
            (
                item.table,
                item.key,
                item.sha,
                f"fixture/{keepers[(item.table, item.sha)]}.zip",
                f"v-{keepers[(item.table, item.sha)]}",
                "fixture",
                item.snapshot,
                "fixture_dataset",
                item.release,
            )
            + ("", "fixture/manifest.json", "v-manifest", item.member, file_name, item.rows * 10, str(item.key in loaded).lower(), "false")
        )
    return buffer.getvalue()


def fixture_metadata(objects: Iterable[Stored]) -> list[dict[str, Any]]:
    """Use the real builder, including an exact alias and a retired observation with retained history."""
    copies = list(csv.DictReader(io.StringIO(copies_csv(objects))))
    items: list[dict[str, Any]] = []
    for row in copies:
        items.append(
            {
                "table": row["table_name"],
                "observation_id": hashlib.sha256(json.dumps([row["table_name"], row["_object_key"]]).encode()).hexdigest(),
                "object_key": row["_object_key"],
                "sha256": row["sha256"],
                "bucket": "synthetic-bucket",
                "key": row["s3_key"],
                "version_id": row["s3_version_id"],
                "source_id": row["source_id"],
                "snapshot_id": row["snapshot_id"],
                "dataset_id": row["dataset_id"],
                "release_id": row["release_id"],
                "release_partition": row["release_partition"],
                "manifest_key": row["manifest_key"],
                "manifest_version_id": row["manifest_version_id"],
                "manifest_sha256": "0" * 64,
                "member_chain": row["member_path"].split("!"),
                "file_name": row["file_name"],
                "byte_count": int(row["byte_count"]),
                "loaded": row["loaded"] == "true",
                "retired": False,
            }
        )
    physical_sizes = {row["sha256"]: row["byte_count"] for row in items if row["loaded"]}
    for row in items:
        row["byte_count"] = physical_sizes[row["sha256"]]
    seed = next(row for row in items if row["table"] == "cms_hai_hospital" and row["loaded"])
    items += [
        {**seed, "observation_id": "synthetic-alias", "manifest_key": "fixture/alias/manifest.json", "loaded": False},
        {
            **seed,
            "observation_id": "synthetic-retired",
            "manifest_key": "fixture/retired/manifest.json",
            "key": "fixture/retired.csv",
            "version_id": "v-retired",
            "loaded": False,
            "retired": True,
            "retirement_record_json": '{"redaction_reference":"synthetic"}',
        },
    ]
    names = {row["table"] for row in items}
    rows = bronze_metadata.build(names, [row for row in items if row["loaded"]], [{"copy": row} for row in items if not row["loaded"]], [], names)
    return [{**row, "load_generation": FIXTURE_LOAD} for row in rows]  # the load attempt that publishes the generation names it, as bronze.main does


def fixture_csv(objects: Iterable[Stored]) -> str:
    """Return the fixture rows as CSV: the provenance columns, one data column and the text or sheet content."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(FIXTURE_COLUMNS)
    items = list(objects)
    loaded = loaded_keys(items)
    for item in items:
        if (item.key not in loaded and not item.force_loaded) or item.table in WIDE_COLUMNS:
            continue
        if item.content and len(item.content) != item.rows:
            raise ValueError(f"fixture {item.key}: {len(item.content)} content rows but rows={item.rows}")
        for row in range(1, item.rows + 1):
            # The same bytes give the same rows; the second checksum, when set, marks the object's last row.
            checksum = item.second_sha if item.second_sha and row == item.rows else item.sha
            value = f"{item.sha[:6]}-{row}"
            text = item.content[row - 1] if item.content else value
            sheet, _, cells = text.partition(":") if item.table in SHEET_TABLES and item.content else ("Sheet1", "", value)
            # HAI content fills the HAI columns under the newer layout's names; empty parts stay null. A sixth field is the
            # footnote, a seventh the national comparison.
            hai = {"facility_id": "", "state": "", "measure_id": "", "start_date": "", "end_date": "", "score": "", "footnote": "", "compared": ""}
            if item.table in HAI_TABLES and item.content:
                entity, measure, start, end, score, *rest = text.split("|")
                entity_column = HAI_TABLES[item.table]
                if entity_column:
                    hai[entity_column] = entity
                rest = [*rest, "", ""]
                hai.update(measure_id=measure, start_date=start, end_date=end, score=score, footnote=rest[0], compared=rest[1])
            writer.writerow(
                (item.table, item.key, "fixture", item.snapshot, "fixture_dataset", item.release, f"fixture/{item.key}.zip", f"v-{item.key}", item.member)
                + (checksum, row, value, text, sheet, cells)
                + (
                    hai["facility_id"],
                    "",
                    hai["state"],
                    hai["measure_id"],
                    hai["start_date"],
                    hai["end_date"],
                    "",
                    "",
                    hai["score"],
                    hai["footnote"],
                    "",
                    hai["compared"],
                )
            )
    return buffer.getvalue()


def wide_csv(objects: Iterable[Stored], table: str) -> str:
    """Return one wide table's rows as CSV: the provenance columns and the table's bronze columns, absent ones empty."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(PROVENANCE_COLUMNS + WIDE_COLUMNS[table])
    items = list(objects)
    loaded = loaded_keys(items)
    for item in items:
        if item.table != table or (item.key not in loaded and not item.force_loaded):
            continue
        if len(item.records) != item.rows:
            raise ValueError(f"fixture {item.key}: {len(item.records)} records but rows={item.rows}")
        for row, record in enumerate(item.records, start=1):
            unknown = set(dict(record)) - set(WIDE_COLUMNS[table])
            if unknown:
                raise ValueError(f"fixture {item.key}: columns {sorted(unknown)} are not in the {table} fixture")
            values = dict(record)
            provenance = (item.key, "fixture", item.snapshot, "fixture_dataset", item.release, f"fixture/{item.key}.zip", f"v-{item.key}", item.member)
            # As in fixture_csv: the second checksum, when set, marks the object's last row.
            checksum = item.second_sha if item.second_sha and row == item.rows else item.sha
            writer.writerow(provenance + (checksum, row) + tuple(values.get(column, "") for column in WIDE_COLUMNS[table]))
    return buffer.getvalue()


def file_periods_csv(objects: Iterable[Stored], unlabelled: frozenset[str]) -> str:
    """Return bronze.file_periods for the fixture's files, from the real row functions of the bronze load, without the ones a case leaves out."""
    items = [item for item in objects if item.table in file_periods.TABLES and item.key not in unlabelled]
    loaded = [{"table": item.table, "sha256": item.sha, "release_id": item.release, "file_name": item.member} for item in items]
    names = {(table, name): vintage for (table, name, _sha256), vintage in geography_file_periods.REVIEWED_VINTAGES.items()}
    reviewed = {(item.table, item.member, item.sha): names[(item.table, item.member)] for item in items if (item.table, item.member) in names}
    with mock.patch.object(geography_file_periods, "REVIEWED_VINTAGES", reviewed):
        rows = geography_file_periods.rows_for(
            [entry for entry in loaded if entry["table"] in geography_file_periods.TABLES],
            GEOGRAPHY_QUARTERS,
            GEOGRAPHY_COVERAGE,
            SVI_EDITIONS,
            WONDER_DATABASES,
        )
    rows += ownership_release_periods.rows_for(
        [entry for entry in loaded if entry["table"] in ownership_release_periods.TABLES],
        {item.release: OWNERSHIP_PERIODS[item.key] for item in items if item.table in ownership_release_periods.TABLES},
    )
    for item in items:
        if item.table == pos_file_periods.TABLE:
            start, end = POS_PERIODS[item.key]
            rows.append(
                {"bronze_table": item.table, "member_sha256": item.sha, "release_id": item.release, "file_name": item.member}
                | {"period_start": start, "period_end": end}
            )
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=file_periods.FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def column_map_csv(objects: Iterable[Stored]) -> str:
    """Return bronze.column_map for the fixture: each loaded object's published labels by header."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(("_object_key", "table_name", "position", "original_header", "column_name", "original_label"))
    items = list(objects)
    loaded = loaded_keys(items)
    for item in items:
        if item.key in loaded or item.force_loaded:
            for position, (header, label) in enumerate(item.labels, start=1):
                writer.writerow((item.key, item.table, position, header, header.lower(), label))
    return buffer.getvalue()


def file_preambles_csv(objects: Iterable[Stored]) -> str:
    """Return bronze.file_preambles for the fixture: each loaded object's note lines before its header."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(("_object_key", "table_name", "line_number", "line_text"))
    items = list(objects)
    loaded = loaded_keys(items)
    for item in items:
        if item.key in loaded or item.force_loaded:
            for number, line in enumerate(item.preamble, start=1):
                writer.writerow((item.key, item.table, number, line))
    return buffer.getvalue()


def acs_map_csv(rows: Iterable[dict[str, str]]) -> str:
    """Return the fixture's ACS variable map in the reviewed seed's columns."""
    columns = ("concept_id", "bronze_table", "vintage", "column_name", "published_label", "status", "reason")
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def publication(item: Stored) -> tuple[str, str]:
    """Return publication labels through the same parser that records metadata."""
    parsed = bronze_metadata.release_label(item.member, item.release)
    return str(parsed["publication_release"]), str(parsed["release_source"])


def expected(objects: Iterable[Stored]) -> dict[str, Any]:
    """Compute the copy and file models' expected content from the fixture, independently of the dbt SQL."""
    items = list(objects)
    canonical: dict[tuple[str, str], str] = {}
    for item in items:
        file = (item.table, item.sha)
        canonical[file] = min(canonical.get(file, item.key), item.key)
    # Only the loaded copy has rows in bronze; the other copies are listed without a row count.
    copies = sorted(
        (item.table, item.key, item.sha, *publication(item), str(canonical[(item.table, item.sha)] == item.key).lower())
        + (str(item.rows) if canonical[(item.table, item.sha)] == item.key else "",)
        for item in items
        if canonical[(item.table, item.sha)] == item.key
    )
    files: dict[tuple[str, str], dict[str, Any]] = {}
    for item in items:
        entry = files.setdefault((item.table, item.sha), {"copies": 0, "rows": item.rows, "releases": set()})
        entry["copies"] = 1
        entry["releases"].add(publication(item)[0])
    file_rows = sorted(
        (table, digest, canonical[(table, digest)], str(entry["copies"]), str(entry["rows"]), "|".join(sorted(entry["releases"])), HELD.get(digest, ""))
        for (table, digest), entry in files.items()
    )
    rows = {table: sum(entry["rows"] for (name, _), entry in files.items() if name == table) for table in STAGED_TABLES}
    return {"copies": copies, "files": file_rows, "rows": rows}


COPIES_SQL = (
    "SELECT bronze_table, object_key, member_sha256, publication_release, release_source, is_canonical::VARCHAR, coalesce(row_count::VARCHAR, '') "
    "FROM stg_bronze__file_copies ORDER BY ALL;"
)
FILES_SQL = (
    "SELECT bronze_table, member_sha256, canonical_object_key, copy_count::VARCHAR, row_count::VARCHAR, "
    "array_to_string(publication_releases, '|'), coalesce(label_hold_issue, '') FROM stg_bronze__files ORDER BY ALL;"
)


WINDOWS_SQL = (
    "SELECT level, entity_id, measure_id, window_start::VARCHAR, window_end::VARCHAR, score, member_sha256 FROM ("
    "SELECT 'hospital' AS level, * FROM int_hai_hospital_windows UNION ALL BY NAME "
    "SELECT 'state' AS level, * FROM int_hai_state_windows UNION ALL BY NAME "
    "SELECT 'national' AS level, * FROM int_hai_national_windows) ORDER BY ALL;"
)
# The first publication date of the file each window of 210001 comes from, as the HAI label model reads it from the gold tables.
HAI_FIRST_PUBLISHED_SQL = (
    "SELECT windows.measure_id, list_min(releases.publication_dates)::VARCHAR FROM fct_hai_hospital_window AS windows "
    "INNER JOIN dim_release AS releases ON windows.member_sha256 = releases.member_sha256 WHERE windows.entity_id = '210001' ORDER BY ALL;"
)
HOLDS_SQL = "SELECT bronze_table, coalesce(entity_id, ''), coalesce(measure_id, ''), hold_reason, row_count::VARCHAR FROM int_hai_window_holds ORDER BY ALL;"
TWINS_SQL = "SELECT text_sha256, workbook_sha256, text_layout, twin_status, coalesce(preferred_sha256, '') FROM stg_bronze__twin_comparison ORDER BY ALL;"
SELECTION_SQL = (
    "SELECT member_sha256, has_label_conflict::VARCHAR, is_label_held::VARCHAR, is_twin_excluded::VARCHAR, is_selected::VARCHAR "
    "FROM stg_bronze__file_selection WHERE NOT is_selected ORDER BY ALL;"
)
# Sheets of twin-excluded workbooks; every sheet of a selected workbook is file_selected.
SHEETS_SQL = (
    "SELECT member_sha256, sheet_name, sheet_status, coalesce(covering_sha256, ''), is_selected::VARCHAR "
    "FROM stg_bronze__sheet_selection WHERE sheet_status <> 'file_selected' ORDER BY ALL;"
)
POS_SQL = (
    "SELECT ccn, period_end::VARCHAR, coalesce(state_code, ''), coalesce(county_fips, ''), coalesce(ssa_county_code, ''), "
    "coalesce(provider_subtype_code, ''), coalesce(control_type_code, ''), coalesce(termination_code, ''), coalesce(is_active::VARCHAR, ''), "
    "coalesce(bed_count::VARCHAR, ''), coalesce(certified_bed_count::VARCHAR, ''), coalesce(rn_count::VARCHAR, ''), "
    "coalesce(has_residency_allopathic::VARCHAR, ''), coalesce(has_residency_dental::VARCHAR, ''), coalesce(icu_service_code, ''), "
    "coalesce(original_participation_date::VARCHAR, ''), coalesce(termination_date::VARCHAR, ''), coalesce(zip_code, ''), "
    "is_state_or_dc::VARCHAR, is_connecticut::VARCHAR, is_critical_access_by_ccn::VARCHAR, is_veterans_affairs::VARCHAR "
    "FROM int_pos_hospital_snapshots ORDER BY ALL;"
)
CMI_ROWS_SQL = (
    "SELECT member_sha256, rule_fiscal_year::VARCHAR, coalesce(data_fiscal_year::VARCHAR, ''), rule_stage, ccn, cmi::VARCHAR, "
    "coalesce(cases::VARCHAR, ''), coalesce(relative_weights::VARCHAR, ''), coalesce(transfer_adjusted_cmi::VARCHAR, ''), has_header::VARCHAR "
    "FROM int_cmi_hospital_rows ORDER BY ALL;"
)
CMI_KEYS_SQL = "SELECT count(*)::VARCHAR FROM int_cmi_hospital_rows WHERE NOT ends_with(cmi_row_key, ':' || rule_fiscal_year || ':' || rule_stage);"
# The files t1 and t2, the capture that holds the workbook of two stages, with each sheet staging gives them.
CMI_CAPTURE_SQL = (
    "SELECT files.canonical_object_key, coalesce(sheets.sheet_name, ''), selection.is_selected::VARCHAR, coalesce(sheets.sheet_status, ''), "
    "coalesce(sheets.is_selected::VARCHAR, '') FROM stg_bronze__files AS files "
    "INNER JOIN stg_bronze__file_selection AS selection USING (bronze_table, member_sha256) "
    "LEFT JOIN stg_bronze__sheet_selection AS sheets USING (bronze_table, member_sha256) WHERE files.canonical_object_key IN ('t1', 't2') ORDER BY ALL;"
)
OWNER_PADDED_SQL = "SELECT associate_id_owner, period_end::VARCHAR FROM int_hospital_owner_rows WHERE associate_ids_padded ORDER BY ALL;"
TE_SQL = (
    "SELECT entity_id, measure_id, window_start::VARCHAR, window_end::VARCHAR, coalesce(score, ''), coalesce(sample, ''), member_sha256 "
    "FROM int_cc_timely_effective_windows ORDER BY ALL;"
)
MATERNAL_SQL = (
    "SELECT entity_id, measure_id, window_start::VARCHAR, window_end::VARCHAR, coalesce(score, ''), coalesce(sample, ''), member_sha256 "
    "FROM int_cc_maternal_windows ORDER BY ALL;"
)
HCAHPS_SQL = (
    "SELECT entity_id, measure_id, window_start::VARCHAR, window_end::VARCHAR, coalesce(hcahps_answer_percent, ''), "
    "coalesce(number_of_completed_surveys, ''), coalesce(survey_response_rate_percent, ''), coalesce(patient_survey_star_rating, ''), "
    "member_sha256 FROM int_cc_hcahps_windows ORDER BY ALL;"
)
CC_HOLDS_SQL = "SELECT bronze_table, coalesce(entity_id, ''), coalesce(measure_id, ''), hold_reason, row_count::VARCHAR FROM int_cc_window_holds ORDER BY ALL;"
HGI_SQL = (
    "SELECT ccn, release_date::VARCHAR, release_file_count::VARCHAR, coalesce(hospital_type, ''), coalesce(has_emergency_services::VARCHAR, ''), "
    "coalesce(overall_rating::VARCHAR, ''), coalesce(overall_rating_text, ''), coalesce(overall_rating_footnote, ''), member_sha256 "
    "FROM int_hgi_hospital_releases ORDER BY ALL;"
)
COST_REPORTS_SQL = (
    "SELECT rpt_rec_num, ccn, fiscal_year::VARCHAR, file_fiscal_year::VARCHAR, period_begin::VARCHAR, period_end::VARCHAR, "
    "reporting_days::VARCHAR, is_full_year::VARCHAR, reports_in_fiscal_year::VARCHAR, coalesce(zip_code, ''), coalesce(rural_urban, ''), "
    "coalesce(number_of_beds::VARCHAR, ''), coalesce(cost_to_charge_ratio::VARCHAR, ''), coalesce(total_bad_debt_expense::VARCHAR, '') "
    "FROM int_cost_reports ORDER BY ALL;"
)
IMPACT_VALUES_SQL = (
    "SELECT rule_fiscal_year::VARCHAR, rule_stage, sheet_name, ccn, field, coalesce(value_text, ''), coalesce(value_number::VARCHAR, '') "
    "FROM int_impact_hospital_values ORDER BY ALL;"
)
IMPACT_HOLDS_SQL = "SELECT rule_fiscal_year::VARCHAR, sheet_name, ccn, hold_reason, hold_rows::VARCHAR FROM int_impact_holds ORDER BY ALL;"
MUP_PROVIDERS_SQL = (
    "SELECT data_year::VARCHAR, release_year::VARCHAR, ccn, coalesce(tot_benes::VARCHAR, ''), coalesce(tot_dschrgs::VARCHAR, ''), "
    "coalesce(bene_race_natind_cnt::VARCHAR, ''), coalesce(bene_cc_ph_ckd_v2_pct::VARCHAR, '') FROM int_mup_providers ORDER BY ALL;"
)
MUP_DRG_SQL = "SELECT data_year::VARCHAR, ccn, drg_cd, tot_dschrgs::VARCHAR FROM int_mup_drg_discharges ORDER BY ALL;"
HHS_SQL = (
    "SELECT left(hospital_pk, 6), collection_week::VARCHAR, coalesce(ccn, ''), coalesce(is_corrected::VARCHAR, ''), "
    "coalesce(total_beds_7_day_avg::VARCHAR, ''), coalesce(inpatient_beds_used_covid_7_day_avg::VARCHAR, ''), "
    "coalesce(inpatient_beds_used_7_day_avg::VARCHAR, ''), coalesce(total_beds_7_day_coverage::VARCHAR, ''), "
    "array_to_string(suppressed_fields, '|'), array_to_string(negative_fields, '|') FROM int_hhs_capacity_weeks ORDER BY ALL;"
)
HHS_SOURCES_SQL = (
    "SELECT left(hospital_pk, 6), coalesce(ccn, ''), coalesce(ccn_source, '') FROM int_hhs_capacity_weeks "
    "WHERE coalesce(ccn_source, '') <> 'published' ORDER BY ALL;"
)
ONC_CHPL_SQL = (
    "SELECT ccn, coalesce(meets_criteria_for_promoting_interoperability_of_ehrs::VARCHAR, ''), coalesce(start_date::VARCHAR, ''), "
    "coalesce(end_date::VARCHAR, ''), coalesce(program_year::VARCHAR, ''), coalesce(chpl_id, ''), coalesce(developer_name, '') "
    "FROM int_onc_chpl_linkage_rows ORDER BY ALL;"
)
ONC_ATTESTATIONS_SQL = (
    "SELECT ccn, coalesce(program_year::VARCHAR, ''), coalesce(attestation_month::VARCHAR, ''), coalesce(attestation_year::VARCHAR, ''), "
    "coalesce(vendor_name, '') FROM int_onc_attestation_rows ORDER BY ALL;"
)
HCAI_UTIL_SQL = (
    "SELECT fac_no, response_status, period_begin_date::VARCHAR, period_end_date::VARCHAR, period_begin_published, period_end_published, "
    "report_year::VARCHAR, coalesce(county_fips, ''), county_source, coalesce(zip_code, ''), coalesce(tot_lic_beds::VARCHAR, ''), "
    "coalesce(tot_lic_bed_days::VARCHAR, ''), coalesce(tot_discharges::VARCHAR, ''), coalesce(tot_alos_cy::VARCHAR, ''), nulled_values_published, "
    "coalesce(ccn, ''), coalesce(ccn_source, ''), is_latest_release::VARCHAR FROM int_hcai_util_facility_periods ORDER BY ALL;"
)
ILLINOIS_SQL = (
    "SELECT entity_id, measure_id, period_start::VARCHAR, period_end::VARCHAR, coalesce(county_fips, ''), county_source, "
    "coalesce(value_number::VARCHAR, ''), coalesce(value_published, ''), coalesce(numerator::VARCHAR, ''), coalesce(denominator::VARCHAR, ''), "
    "coalesce(ccn, ''), publication_date::VARCHAR, is_latest_release::VARCHAR FROM int_illinois_report_card_values ORDER BY ALL;"
)
STATE_HOLDS_SQL = "SELECT bronze_table, hold_reason, count(*)::VARCHAR FROM int_state_source_holds GROUP BY ALL ORDER BY ALL;"
STATE_HOLD_DETAIL_SQL = "SELECT bronze_table, hold_reason, hold_detail FROM int_state_source_holds WHERE hold_detail IS NOT NULL ORDER BY ALL;"
# Every published state table, staging views included: a sentinel in any of them is a leak. The second figure counts the planted ones in bronze.
STATE_SENTINELS_SQL = (
    "SELECT (SELECT count(*) FROM ("
    "SELECT t::VARCHAR AS line FROM stg_hcai_util_pages_csv AS t "
    "UNION ALL SELECT t::VARCHAR FROM stg_hcai_util_nonresponse_csv AS t UNION ALL SELECT t::VARCHAR FROM stg_illinois_report_card_csv AS t "
    "UNION ALL SELECT t::VARCHAR FROM int_hcai_util_facility_periods AS t "
    "UNION ALL SELECT t::VARCHAR FROM int_illinois_report_card_values AS t UNION ALL SELECT t::VARCHAR FROM int_state_source_holds AS t"
    ") WHERE line LIKE '%SENTINEL_%')::VARCHAR, "
    "(SELECT count(*) FROM lakehouse.bronze.hcai_util_pages_csv WHERE fac_admin_name LIKE 'SENTINEL_%')::VARCHAR;"
)
PHONE_COLUMNS_SQL = (
    "SELECT count(*)::VARCHAR FROM information_schema.columns WHERE table_name = 'int_onc_chpl_linkage_rows' AND column_name LIKE '%telephone%';"
)
OWNERS_SQL = (
    "SELECT member_sha256, period_end::VARCHAR, enrollment_id, coalesce(associate_id_owner, ''), coalesce(role_code, ''), "
    "coalesce(association_date::VARCHAR, ''), coalesce(percentage_ownership::VARCHAR, ''), flags_published::VARCHAR, "
    "coalesce(private_equity_company_owner::VARCHAR, ''), coalesce(reit_owner::VARCHAR, ''), coalesce(owned_by_another_org_or_ind_owner::VARCHAR, ''), "
    "coalesce(for_profit_owner::VARCHAR, '') FROM int_hospital_owner_rows ORDER BY ALL;"
)
ENROLLMENT_SOURCES_SQL = (
    "SELECT enrollment_id, coalesce(ccn, ''), coalesce(ccn_source, '') FROM int_hospital_enrollment_rows "
    "WHERE coalesce(ccn_source, '') <> 'published' ORDER BY ALL;"
)
ENROLLMENTS_SQL = (
    "SELECT member_sha256, period_end::VARCHAR, enrollment_id, coalesce(ccn, ''), coalesce(ccn_published, ''), "
    "coalesce(proprietary_nonprofit, ''), coalesce(incorporation_date::VARCHAR, ''), coalesce(subgroup_acute_care::VARCHAR, ''), "
    "coalesce(reh_conversion_flag::VARCHAR, '') FROM int_hospital_enrollment_rows ORDER BY ALL;"
)
CHOW_SQL = (
    "SELECT member_sha256, period_end::VARCHAR, coalesce(ccn_buyer, ''), coalesce(ccn_buyer_published, ''), coalesce(ccn_seller, ''), "
    "coalesce(chow_type_code, ''), coalesce(effective_date::VARCHAR, ''), event_key FROM int_change_of_ownership_rows ORDER BY ALL;"
)
VIEW_ROWS_SQL = "SELECT getvariable('checked_table'), count(*)::VARCHAR FROM query_table(getvariable('checked_table'));\n"
BRONZE_COUNTS_SQL = (
    "WITH o AS (SELECT _object_key, any_value(_member_sha256) AS sha, count(*) AS n FROM query_table(getvariable('checked_table')) GROUP BY 1), "
    "d AS (SELECT DISTINCT sha, n FROM o) "
    "SELECT getvariable('checked_table'), (SELECT count(*) FROM o)::VARCHAR, (SELECT count(*) FROM d)::VARCHAR, (SELECT sum(n) FROM d)::VARCHAR;\n"
)


OCCMIX_SQL = (
    "SELECT ccn_published, survey_start_date::VARCHAR, survey_end_date::VARCHAR, is_deleted::VARCHAR, "
    "coalesce(rnhr::VARCHAR, '') FROM int_occmix_survey_rows ORDER BY ALL;"
)

HUD_SQL = (
    "SELECT quarter_label, zip_code, county_fips, county_scope, is_connecticut::VARCHAR, res_ratio::VARCHAR, tot_ratio::VARCHAR, "
    "has_residential_addresses::VARCHAR FROM int_hud_zip_county_quarters ORDER BY ALL;"
)
HUD_HOLDS_SQL = "SELECT quarter_label, zip_code, geoid_published, hold_reason FROM int_hud_zip_county_holds ORDER BY ALL;"
ADJACENCY_SQL = (
    "SELECT vintage, county_fips, coalesce(county_name, ''), coalesce(neighbor_fips, ''), coalesce(shared_border_length_m::VARCHAR, ''), "
    "is_self_link::VARCHAR, is_isolated::VARCHAR, is_connecticut::VARCHAR FROM int_county_adjacency_edges ORDER BY ALL;"
)
COUNTY_RETIREMENTS_SQL = (
    "SELECT county_fips, coalesce(retired_effective_date::VARCHAR, ''), coalesce(successor_county_fips, ''), historical_county_name, retirement_basis, "
    "coalesce(change_page::VARCHAR, ''), coalesce(change_event, '') FROM int_county_retirements ORDER BY ALL;"
)
RUCC_SQL = (
    "SELECT vintage, county_fips, coalesce(rucc_code, ''), coalesce(rucc_published, ''), coalesce(population::VARCHAR, ''), "
    "is_connecticut::VARCHAR FROM int_rucc_county_codes ORDER BY ALL;"
)
RUCA_SQL = (
    "SELECT vintage, geography_type, geography_id, coalesce(county_fips, ''), coalesce(primary_ruca, ''), coalesce(secondary_ruca, ''), "
    "coalesce(primary_published, ''), coalesce(secondary_published, '') FROM int_ruca_codes ORDER BY ALL;"
)
HSA_SQL = (
    "SELECT data_year, ccn_published, is_ccn_shape_valid::VARCHAR, coalesce(zip_code, ''), is_zip_suppressed::VARCHAR, is_zip_missing::VARCHAR, "
    "coalesce(total_cases::VARCHAR, ''), is_cases_suppressed::VARCHAR, coalesce(total_charges::VARCHAR, ''), is_charges_suppressed::VARCHAR "
    "FROM int_hsa_zip_cases ORDER BY ALL;"
)

ACS_SQL = (
    "SELECT vintage, concept_id, column_name, county_fips, coalesce(value_number::VARCHAR, ''), coalesce(missing_token, ''), is_top_coded::VARCHAR "
    "FROM int_acs_county_values ORDER BY ALL;"
)
SVI_SQL = "SELECT edition, county_fips, field, coalesce(value_number::VARCHAR, ''), coalesce(missing_token, '') FROM int_svi_county_values ORDER BY ALL;"

SAIPE_SQL = (
    "SELECT estimate_year::VARCHAR, county_fips, coalesce(poverty_all_count::VARCHAR, ''), coalesce(poverty_all_pct::VARCHAR, ''), "
    "coalesce(median_household_income::VARCHAR, ''), coalesce(median_household_income_lb90::VARCHAR, ''), array_to_string(missing_fields, '|') "
    "FROM int_saipe_county_estimates ORDER BY ALL;"
)
SAHIE_SQL = (
    "SELECT estimate_year::VARCHAR, county_fips, agecat, racecat, sexcat, iprcat, is_all_groups::VARCHAR, coalesce(nipr::VARCHAR, ''), "
    "coalesce(nui::VARCHAR, ''), coalesce(pctui::VARCHAR, ''), coalesce(pctui_moe::VARCHAR, ''), array_to_string(missing_fields, '|') "
    "FROM int_sahie_county_rows ORDER BY ALL;"
)
BLS_SQL = (
    "SELECT county_fips, measure, data_year::VARCHAR, coalesce(month_number::VARCHAR, ''), is_annual_average::VARCHAR, is_seasonally_adjusted::VARCHAR, "
    "coalesce(value_number::VARCHAR, ''), coalesce(missing_token, ''), array_to_string(footnote_codes, '|'), capture_date "
    "FROM int_bls_county_series ORDER BY ALL;"
)

PLACES_SQL = (
    "SELECT edition, data_year::VARCHAR, measureid, datavaluetypeid, count(*)::VARCHAR, count(data_value)::VARCHAR, bool_and(is_all_states)::VARCHAR "
    "FROM int_places_county_values GROUP BY ALL ORDER BY ALL;"
)
PLACES_DETAIL_SQL = (
    "SELECT county_fips, measureid, datavaluetypeid, coalesce(data_value::VARCHAR, ''), coalesce(low_confidence_limit::VARCHAR, ''), "
    "coalesce(footnote_symbol, ''), is_connecticut::VARCHAR, coalesce(value_hold_reason, '') "
    "FROM int_places_county_values WHERE measureid <> 'OBESITY' ORDER BY ALL;"
)
GV_SQL = (
    "SELECT data_year::VARCHAR, county_fips, field, bene_age_lvl, coalesce(value_number::VARCHAR, ''), coalesce(missing_token, '') "
    "FROM int_gv_county_values ORDER BY ALL;"
)
WONDER_SQL = (
    "SELECT wonder_database, county_fips, data_year::VARCHAR, coalesce(deaths::VARCHAR, ''), coalesce(crude_rate::VARCHAR, ''), "
    "coalesce(crude_rate_token, ''), "
    "coalesce(hold_reason, '') FROM int_wonder_county_deaths ORDER BY ALL;"
)
D1_WINDOWS_SQL = (
    "SELECT 'visits', entity_id, measure_id, window_start::VARCHAR, coalesce(score, ''), member_sha256 FROM int_cc_unplanned_visits_windows "
    "UNION ALL SELECT 'deaths', entity_id, measure_id, window_start::VARCHAR, coalesce(score, ''), member_sha256 "
    "FROM int_cc_complications_deaths_windows "
    "UNION ALL SELECT 'hrrp', entity_id, measure_id, window_start::VARCHAR, coalesce(excess_readmission_ratio, ''), member_sha256 "
    "FROM int_cc_hrrp_windows ORDER BY ALL;"
)
# The validation window models carry the reviewed ID, the published ID and the number (moved from the archived control map).
VALIDATION_SQL = (
    "SELECT 'visits', entity_id, measure_id, published_measure_id, window_start::VARCHAR, coalesce(score_number::VARCHAR, '') "
    "FROM int_cc_unplanned_visits_windows "
    "UNION ALL SELECT 'deaths', entity_id, measure_id, published_measure_id, window_start::VARCHAR, coalesce(score_number::VARCHAR, '') "
    "FROM int_cc_complications_deaths_windows "
    "UNION ALL SELECT 'hrrp', entity_id, measure_id, published_measure_id, window_start::VARCHAR, "
    "coalesce(excess_readmission_ratio_number::VARCHAR, '') FROM int_cc_hrrp_windows ORDER BY ALL;"
)
VALIDATION_ALIASES_SQL = (
    "SELECT DISTINCT entity_id, measure_id, published_measure_id FROM int_cc_unplanned_visits_windows WHERE measure_id <> published_measure_id "
    "UNION SELECT DISTINCT entity_id, measure_id, published_measure_id FROM int_cc_complications_deaths_windows WHERE measure_id <> published_measure_id "
    "ORDER BY ALL;"
)
# The measure name of each reviewed ID beside the name as published, per hospital and window and with null names kept: an aliased row takes the name of
# its reviewed ID, so a measure keeps one name, and a window that loses its name shows.
VALIDATION_LABELS_SQL = (
    "SELECT 'visits', entity_id, measure_id, published_measure_id, window_start::VARCHAR, window_end::VARCHAR, coalesce(measure_name, ''), "
    "coalesce(published_measure_name, '') FROM int_cc_unplanned_visits_windows WHERE measure_id = 'OP_32' "
    "UNION ALL SELECT 'deaths', entity_id, measure_id, published_measure_id, window_start::VARCHAR, window_end::VARCHAR, coalesce(measure_name, ''), "
    "coalesce(published_measure_name, '') FROM int_cc_complications_deaths_windows WHERE measure_id IN ('PSI_90', 'PSI_13') ORDER BY ALL;"
)
# The columns of the two gold facts built from the alias models, as the built relations hold them.
GOLD_ALIAS_FACTS_SQL = (
    "SELECT table_name, column_name, data_type FROM information_schema.columns "
    "WHERE table_schema = 'main' AND table_name IN ('fct_complications_deaths_window', 'fct_unplanned_visits_window') ORDER BY table_name, ordinal_position;"
)
VALIDATION_HOLDS_SQL = (
    "SELECT bronze_table, coalesce(entity_id, ''), coalesce(measure_id, ''), hold_reason, row_count::VARCHAR FROM int_validation_window_holds ORDER BY ALL;"
)
PROGRAM_YEARS_SQL = (
    "SELECT 'hac', ccn, fiscal_year::VARCHAR, coalesce(total_hac_score, ''), coalesce(is_payment_reduced::VARCHAR, ''), "
    "coalesce(psi_90_value, ''), member_sha256 FROM int_hac_program_years "
    "UNION ALL SELECT 'vbp', ccn, fiscal_year::VARCHAR, coalesce(total_performance_score, ''), '', '', member_sha256 "
    "FROM int_vbp_program_years ORDER BY ALL;"
)
VBP_DOMAINS_SQL = (
    "SELECT ccn, fiscal_year::VARCHAR, coalesce(unweighted_normalized_clinical_care_domain_score, ''), "
    "coalesce(unweighted_normalized_clinical_outcomes_domain_score, ''), coalesce(weighted_person_and_community_engagement_domain_score, ''), "
    "coalesce(weighted_efficiency_and_cost_reduction_domain_score, '') FROM int_vbp_program_years ORDER BY ALL;"
)
# The program-year models carry each score's number (moved from the archived control map).
PROGRAM_VALUES_SQL = (
    "SELECT 'hac', ccn, fiscal_year::VARCHAR, 'total_hac_score', coalesce(total_hac_score, ''), coalesce(total_hac_score_number::VARCHAR, '') "
    "FROM int_hac_program_years "
    "UNION ALL SELECT 'vbp', ccn, fiscal_year::VARCHAR, 'total_performance_score', coalesce(total_performance_score, ''), "
    "coalesce(total_performance_score_number::VARCHAR, '') FROM int_vbp_program_years "
    "UNION ALL SELECT 'vbp', ccn, fiscal_year::VARCHAR, 'unweighted_normalized_safety_domain_score', "
    "coalesce(unweighted_normalized_safety_domain_score, ''), coalesce(unweighted_normalized_safety_domain_score_number::VARCHAR, '') "
    "FROM int_vbp_program_years WHERE unweighted_normalized_safety_domain_score IS NOT NULL "
    "UNION ALL SELECT 'vbp', ccn, fiscal_year::VARCHAR, 'weighted_safety_domain_score', coalesce(weighted_safety_domain_score, ''), "
    "coalesce(weighted_safety_domain_score_number::VARCHAR, '') FROM int_vbp_program_years WHERE weighted_safety_domain_score IS NOT NULL ORDER BY ALL;"
)
PROGRAM_HOLDS_SQL = (
    "SELECT bronze_table, coalesce(ccn, ''), coalesce(fiscal_year::VARCHAR, ''), hold_reason, row_count::VARCHAR "
    "FROM int_validation_program_holds ORDER BY ALL;"
)
MMD_SQL = (
    "SELECT condition_label, coalesce(file_control, ''), data_year::VARCHAR, geography_level, coalesce(county_fips, ''), coalesce(state_fips, ''), "
    "coalesce(value_number::VARCHAR, ''), value_unit, denominator_band, is_possible_suppression::VARCHAR, is_unknown_county::VARCHAR, "
    "is_connecticut::VARCHAR FROM int_mmd_prevalence ORDER BY ALL;"
)
HPSA_SOURCES_SQL = "SELECT hpsa_id, county_source FROM int_hpsa_components WHERE county_source <> 'published' ORDER BY ALL;"
PLACES_SOURCES_SQL = "SELECT county_source, count(*)::VARCHAR FROM int_places_county_values GROUP BY 1 ORDER BY 1;"
HPSA_SQL = (
    "SELECT hpsa_id, capture_date::VARCHAR, coalesce(designation_date::VARCHAR, ''), coalesce(geography_id, ''), "
    "coalesce(county_fips, ''), coalesce(county_token, ''), "
    "coalesce(hpsa_score::VARCHAR, ''), hpsa_status, coalesce(withdrawn_date::VARCHAR, ''), is_connecticut::VARCHAR, coalesce(hold_reason, '') "
    "FROM int_hpsa_components ORDER BY ALL;"
)
MUA_SQL = (
    "SELECT mua_id, capture_date::VARCHAR, designation_type_code, coalesce(designation_date::VARCHAR, ''), component_type, coalesce(component_name, ''), "
    "coalesce(county_fips, ''), coalesce(county_token, ''), coalesce(imu_score::VARCHAR, ''), mua_status, coalesce(withdrawal_date::VARCHAR, ''), "
    "is_connecticut::VARCHAR, coalesce(hold_reason, '') FROM int_mua_components ORDER BY ALL;"
)


def per_table(query: str, prefix: str, tables: Iterable[str]) -> str:
    """Return the query once per given table, each run after setting the checked_table variable to the prefixed table name."""
    return "".join(f"SET VARIABLE checked_table = '{prefix}{table}';\n{query}" for table in tables)


def bronze_counts_query() -> str:
    """The bronze count query over every bronze table of the fixture, including a table whose staging model is deferred."""
    return per_table(BRONZE_COUNTS_SQL, "lakehouse.bronze.", TABLES)


def view_rows_query() -> str:
    """The row count query over the staging views: only the tables that have one."""
    return per_table(VIEW_ROWS_SQL, "stg_", STAGED_TABLES)


def queried_tables(sql: str, prefix: str) -> list[str]:
    """The tables a per_table query names, in order."""
    return re.findall(rf"checked_table = '{re.escape(prefix)}([^']+)'", sql)


def query_coverage_checks() -> dict[str, bool]:
    """The tables each reader query covers: bronze every copy (a deferred staging model keeps its bronze table), the views only the staged tables."""
    bronze = queried_tables(bronze_counts_query(), "lakehouse.bronze.")
    views = queried_tables(view_rows_query(), "stg_")
    return {
        "bronze_count_query_covers_every_bronze_table": bronze == list(TABLES),
        "view_row_query_covers_only_the_staged_tables": views == list(STAGED_TABLES) and len(views) < len(bronze),
    }


class ReceiptStorage:
    """Versioned objects in memory, standing in for S3: list the current version of each key, get one exact version."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.current: dict[str, str] = {}

    def put(self, key: str, data: bytes) -> str:
        version = f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}"
        self.objects[(key, version)] = data
        self.current[key] = version
        return version

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return sorted((key, version) for key, version in self.current.items() if key.startswith(prefix))

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return self.list_keys(bucket, prefix)

    def get(self, bucket: str, key: str, version_id: str) -> bytes:
        return self.objects[(key, version_id)]

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
        path.write_bytes(self.get(bucket, key, version_id))


def allocation_checks() -> dict[str, bool]:
    """The pool's step-down down to one worker shares one deadline, and it retries only when the launcher refuses the worker share."""

    class Refusing:
        def __init__(self, code: str) -> None:
            self.code = code
            self.waits: list[float] = []

        def allocate(self, workers: int = 1, seconds: float = 120.0) -> str:
            self.waits.append(seconds)
            time.sleep(0.05)
            raise launcher.ClientError(f"{workers} workers need 4 GiB each", self.code)

    share, other, spent = Refusing("worker_share"), Refusing("budget"), Refusing("worker_share")
    for client in (share, other):
        with contextlib.suppress(launcher.ClientError):
            allocate_down(client, 6)
    # Each refusal takes 0.05 s and the deadline is 0.12 s: the step-down stops at the deadline with the last refusal, not at one worker.
    began = time.monotonic()
    with contextlib.suppress(launcher.ClientError):
        allocate_down(spent, 6, seconds=0.12)
    return {
        "the_step_down_shares_one_deadline": len(share.waits) == 6 and all(first > second for first, second in zip(share.waits, share.waits[1:], strict=False)),
        "an_allocation_failure_other_than_the_worker_share_is_not_retried": len(other.waits) == 1,
        "the_step_down_stops_at_its_deadline_before_one_worker": 2 <= len(spent.waits) < 6 and time.monotonic() - began < 0.5,
    }


RECEIPT_BUCKET = "synthetic-bucket"
RECEIPT_TABLES = {
    "cms_provider_of_services": ("cms/provider_of_services", "pos"),
    "cms_hsa_csv": ("cms/hospital_service_area", "hsa"),
    "cms_hospital_enrollments": ("cms/hospital_ownership", "enroll"),
}


def receipt_capture(storage: ReceiptStorage, table: str, release: str, period: tuple[str, str] = ("2020-01-01", "2020-12-31"), defect: str = "") -> str:
    """Store one capture's receipt and its manifest, which lists the receipt by key, version, SHA-256 and length; ``defect`` spoils it. Return the manifest key.

    Defects: ``no_receipt``, ``two_receipts``, ``no_version`` (the listed object has no version ID) and ``tamper`` (a SHA-256 the bytes do not have).
    """
    collection, dataset = RECEIPT_TABLES[table]
    label = json.dumps({"catalog_temporal": f"{period[0]}/{period[1]}"}) if table != "cms_hospital_enrollments" else "Release 2020"

    def receipt(snapshot: str, note: str = "") -> bytes:
        measured = {"label": label + note, "source_basis": "publisher_stated", "start_date": period[0], "end_date": period[1]}
        return json.dumps({"snapshot_id": snapshot, "release": {"publisher_release_label": "2020"}, "measurement_periods": [measured]}).encode()

    base = f"{collection}/manifests/release_date=2026-01-01/{release}/{dataset}"

    def listed(body: bytes, note: str = "") -> dict[str, Any]:
        digest = hashlib.sha256(body).hexdigest()
        key = f"{base}/{digest}/receipt{note}.json"
        stored = {
            "bucket": RECEIPT_BUCKET,
            "key": key,
            "version_id": storage.put(key, body),
            "sha256": hashlib.sha256(body + b"x").hexdigest() if defect == "tamper" else digest,
            "byte_count": len(body),
        }
        if defect == "no_version":
            del stored["version_id"]
        return {"role": "capture_receipt", "dataset_id": dataset, "object": stored}

    data = f"{collection}/datasets/{dataset}/{release}/{dataset}.csv"
    entries = [
        {"role": "data", "dataset_id": dataset, "object": {"bucket": RECEIPT_BUCKET, "key": data, "version_id": "dv", "sha256": "d" * 64, "byte_count": 1}}
    ]
    if defect != "no_receipt":
        entries.append(listed(receipt(release)))
    if defect == "two_receipts":
        entries.append(listed(receipt(release, " again"), "_again"))
    manifest = {"snapshot_id": release, "source_id": dataset.upper(), "dataset_id": dataset, "release_id": release, "objects": entries}
    manifest_key = f"{base}/manifest.json"
    storage.put(manifest_key, json.dumps(manifest).encode())
    return manifest_key


def receipt_declared_twice(storage: ReceiptStorage) -> tuple[str, str]:
    """An enrollment manifest and an owner manifest, both loaded, list one stored receipt with different SHA-256 values; return both manifest keys."""
    first = receipt_capture(storage, "cms_hospital_enrollments", "rel_a")
    manifest = json.loads(storage.get(RECEIPT_BUCKET, first, storage.current[first]))
    data, entry = manifest["objects"][0], next(item for item in manifest["objects"] if item["role"] == "capture_receipt")
    other = {**manifest, "snapshot_id": "rel_b", "release_id": "rel_b", "dataset_id": "cms_owners", "source_id": "CMS_OWNERS"}
    other["objects"] = [
        {
            **data,
            "dataset_id": "cms_owners",
            "object": {**data["object"], "key": data["object"]["key"].replace("rel_a", "rel_b").replace("enroll", "cms_owners")},
        },
        {**entry, "dataset_id": "cms_owners", "object": {**entry["object"], "sha256": "f" * 64}},
    ]
    second = first.replace("rel_a", "rel_b").replace("/enroll/", "/cms_owners/")
    storage.put(second, json.dumps(other).encode())
    return first, second


def period_receipt_checks() -> dict[str, bool]:
    """The bronze load dates each file from S3 alone, from the one receipt its manifest lists, read by key and exact version.

    A manifest that lists no receipt, two, or one without a required field, and a receipt that another manifest declares differently, stop the run with
    the manifest named.
    """
    from scripts.lakehouse import bronze

    storage = ReceiptStorage()
    for table in RECEIPT_TABLES:
        receipt_capture(storage, table, f"rel_{table}")
    # A later version of the enrollment receipt states another period; the manifest lists the earlier version, so that one must be read.
    manifest = json.loads(storage.get(RECEIPT_BUCKET, *next(identity for identity in storage.objects if identity[0].endswith("enroll/manifest.json"))))
    listed = next(item["object"] for item in manifest["objects"] if item["role"] == "capture_receipt")
    identity = (listed["key"], listed["version_id"])
    storage.put(identity[0], storage.objects[identity].replace(b"2020-12-31", b"2021-12-31"))
    checks: dict[str, bool] = {}

    def run(world: ReceiptStorage, *tables: str) -> tuple[list[dict[str, str]], BaseException | None]:
        try:
            found = bronze.discover(world, RECEIPT_BUCKET, bronze.load_table_map(), tables, bronze.RetiredObjects())
            return [row for rows in file_periods.of_inputs(world, RECEIPT_BUCKET, *found).values() for row in rows], None
        except Exception as error:
            return [], error

    for table in RECEIPT_TABLES:
        rows, _error = run(storage, table)
        checks[f"{table}_period_read_from_s3_receipts"] = [(row["period_start"], row["period_end"]) for row in rows] == [("2020-01-01", "2020-12-31")]
    stopped = {
        "tamper": ("a_receipt_that_differs_from_its_manifest_stops_the_run", "differs from the SHA-256"),
        "no_receipt": ("a_manifest_without_a_receipt_stops_the_run", "lists 0 capture receipts"),
        "two_receipts": ("a_manifest_with_two_receipts_stops_the_run", "lists 2 capture receipts"),
        "no_version": ("a_receipt_without_a_version_stops_the_run_with_the_manifest_named", "lacks version_id"),
    }
    for defect, (name, text) in stopped.items():
        world = ReceiptStorage()
        manifest_key = receipt_capture(world, "cms_hospital_enrollments", "rel_a", defect=defect)
        _rows, error = run(world, *ownership_release_periods.TABLES)
        checks[name] = isinstance(error, period_receipts.ReceiptError) and text in str(error) and manifest_key in str(error)
    world = ReceiptStorage()
    named = receipt_declared_twice(world)
    _rows, error = run(world, *ownership_release_periods.TABLES)
    checks["conflicting_declarations_of_one_receipt_stop_the_run"] = (
        isinstance(error, period_receipts.ReceiptError) and "conflicting declarations" in str(error) and all(key in str(error) for key in named)
    )
    return checks


def unprefixed(rows: list[list[str]], prefix: str) -> dict[str, list[str]]:
    """Key query rows by table name without its prefix."""
    return {row[0].removeprefix(prefix): row[1:] for row in rows}


@dataclass
class Allocation:
    """The launcher client and the allocation the current launches run under; the fixture pool holds one for its workers."""

    client: launcher.LauncherClient
    allocation: str
    workers: int

    @property
    def principal(self) -> dict[str, Any]:
        """The allocation principal."""
        return self.client.principal_alloc(self.allocation)


POOL: Allocation | None = None
# Set when the pool is interrupted: running workers make no further launch while the pool's attempts are cancelled.
INTERRUPTED = threading.Event()
# Seconds each fixture case took to build, for the report.
CASE_SECONDS: dict[str, float] = {}
FLOOR = 4 * 1024**3
# The seconds that every step of one allocation retry shares.
ALLOCATION_SECONDS = 120.0


def launcher_client() -> launcher.LauncherClient:
    """A client of the launcher (the real registry, or the test registry of a test)."""
    return launcher.load_client(TEST_REGISTRY)


def case_paths(case: str) -> dict[str, str]:
    """The host folder of a fixture case and the container path the launcher mounts it at."""
    return {"case_host": str((CASES / case).resolve()), "case_container": f"{CONTAINER_OUT}/e2e/{case}"}


def record_budget(case: str, client: launcher.LauncherClient, allocation: str) -> None:
    """Keep the allocation's plan with the case it served, for the report."""
    record = client.call("status", {"what": "allocation", "id": allocation}, client.principal_alloc(allocation))["record"]
    BUDGETS.append({"case": case, "launch": len(BUDGETS) + 1, **record})


class Allocator(Protocol):
    """What the step-down needs of a launcher client."""

    def allocate(self, workers: int = 1, seconds: float = 120.0) -> str: ...


def light_allocation(client: launcher.LauncherClient) -> str:
    """An allocation for one query or set-up launch: the plan split so that its share is the floor, not the whole machine.

    A share of the whole plan waits until nearly every byte is free, so memory another job takes between the plan and the launch holds a
    light read queued; a floor-sized share goes on whenever that much is free.
    """
    plan = client.call("plan")
    return allocate_down(client, max(1, min(int(plan["threads"]), int(plan["environment"]["JOB_MEMORY_LIMIT"]) // FLOOR)))[0]


def allocate_down(client: Allocator, workers: int, seconds: float = ALLOCATION_SECONDS) -> tuple[str, int]:
    """Allocate this many workers, or one fewer each time the launcher refuses the worker share, down to one; return the allocation and its count.

    The allocation computes its own plan and holds a reserve for registered services, so it can refuse the count that the runner's plan reading chose.
    Any other failure (such as Docker not answering) is raised at once. Every step shares one deadline of ``seconds``.
    """
    deadline = time.monotonic() + seconds
    while True:
        try:
            return client.allocate(workers=workers, seconds=max(0.1, deadline - time.monotonic())), workers
        except launcher.ClientError as error:
            if error.code != launcher.WORKER_SHARE_CODE or workers == 1 or time.monotonic() >= deadline:
                raise
            workers -= 1


def launch(template: str, launch_id: str, args: list[str], params: dict[str, Any], case: str = "query_or_setup") -> launcher.AttemptResult:
    """Run one attempt of a fixture template under the pool's allocation, or under one taken for this launch, to its end."""
    if INTERRUPTED.is_set():
        raise RuntimeError("the fixture pool was interrupted; no further launches")
    pool = POOL
    client = pool.client if pool is not None else launcher_client()
    allocation = pool.allocation if pool is not None else light_allocation(client)
    try:
        if pool is None:
            record_budget(case, client, allocation)
        return client.run_attempt(
            client.principal_alloc(allocation), template, f"{launch_id}-{secrets.token_hex(4)}", args, params, checkout=REPO_ROOT, seconds=TIMEOUT
        )
    except launcher.ClientError as error:
        raise RuntimeError(error.describe(template)) from error
    finally:
        if pool is None:
            client.release_allocation(allocation)


DBT_SNAPSHOT = CASES / "_dbt_snapshot" / "dbt"
# Folders dbt writes or installs into; they are not the code under test.
DBT_GENERATED = ("target", "dbt_packages", "logs")


def dbt_tree_sha256() -> str:
    """Return one hash of every file in dbt/ except the generated folders, by path and content."""
    digest = hashlib.sha256()
    root = REPO_ROOT / "dbt"
    for path in sorted(item for item in root.rglob("*") if item.is_file() and item.relative_to(root).parts[0] not in DBT_GENERATED):
        digest.update(str(path.relative_to(root)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def snapshot_dbt() -> None:
    """Copy dbt/ once; every fixture case copies this snapshot, so an edit during the run never reaches a case. The snapshot of an earlier run is removed with
    its folder, so any other folder in its place, also one behind a link, is refused first."""
    folder = DBT_SNAPSHOT.parent
    if folder.resolve() != CASES.resolve() / "_dbt_snapshot":
        raise RuntimeError(f"{folder} leads to {folder.resolve()}, which is not the snapshot folder of the fixture cases. Nothing was removed")
    if folder.exists():
        shutil.rmtree(folder)
    dbt_package_archive.copy_project(REPO_ROOT / "dbt", DBT_SNAPSHOT)


def build_cases(jobs: list[tuple[str, tuple[Stored, ...], frozenset[str]]], workers: int) -> dict[str, tuple[int, dict[str, str]] | BaseException]:
    """Build every fixture case, in a pool when there is room for two or more workers, and return each result or error.

    The checks run afterwards, in their own order, so the outcome does not depend on which build ends first. One
    failed case is recorded against itself and the others continue; an interrupt cancels this pool's attempts.
    """
    global POOL
    names = [case for case, _objects, _unlabelled in jobs]
    if len(set(names)) != len(names):
        raise ValueError(f"fixture case names repeat: {sorted(name for name in names if names.count(name) > 1)}")

    def one(job: tuple[str, tuple[Stored, ...], frozenset[str]]) -> tuple[int, dict[str, str]]:
        case, objects, unlabelled = job
        started = time.monotonic()
        try:
            return run_fixture(case, objects, unlabelled)
        finally:
            CASE_SECONDS[case] = round(time.monotonic() - started, 1)

    def outcome(future: Future[tuple[int, dict[str, str]]]) -> tuple[int, dict[str, str]] | BaseException:
        # A case's error is recorded against that case and the other cases continue.
        error = future.exception()
        return error if error is not None else future.result()

    client = launcher_client()
    try:
        plan = client.call("plan")
        count = min(workers, int(plan["threads"]), int(plan["environment"]["JOB_MEMORY_LIMIT"]) // FLOOR)
        if count < 1:
            raise RuntimeError("the plan holds too little memory for one worker")
        allocation, count = allocate_down(client, count)
    except launcher.ClientError as error:
        raise RuntimeError(f"no allocation for the fixture cases: {error}") from error
    POOL = Allocation(client, allocation, count)
    executor = ThreadPoolExecutor(max_workers=count)
    cancellation_persisted = True
    try:
        record_budget("pool", client, allocation)
        futures = {job[0]: executor.submit(one, job) for job in jobs}
        return {case: outcome(future) for case, future in futures.items()}
    except BaseException:
        # An interrupt: persist the cancel of every open attempt of the pool first, so the workers' waits end, then join them.
        INTERRUPTED.set()
        cancellation_persisted = False
        try:
            client.cancel_open()
            cancellation_persisted = True
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
        raise
    finally:
        executor.shutdown(wait=cancellation_persisted)
        POOL = None
        INTERRUPTED.clear()
        if client.cancel_unresolved.is_set():
            # A worker gave up on an unreachable launcher after the cancellations persisted: fail visibly and keep the allocation.
            raise launcher.ClientError("the pool's cleanup is unresolved; admission retained; see pool_cancel_unresolved.json", "cleanup_unresolved")
        # Attempts left open by an interrupt are cancelled by the launcher when this process, the holder, ends; a refused release is not an error.
        if cancellation_persisted:
            with contextlib.suppress(launcher.ClientError):
                client.release_allocation(allocation)


def built(results: dict[str, tuple[int, dict[str, str]] | BaseException], case: str) -> tuple[int, dict[str, str]]:
    """Return a case's build result; a case that raised stops the run here, with its error."""
    result = results[case]
    if isinstance(result, BaseException):
        raise RuntimeError(f"fixture {case} failed: {result}") from result
    return result


def duckdb_csv(database: str, sql: str, init: str | None = None) -> list[list[str]]:
    """Query a database with the DuckDB CLI and return the rows without the header: a fixture case's file or the open real run's build file,
    each read-only with no network."""
    if database.startswith(f"{CONTAINER_OUT}/e2e/"):
        case = database.split("/")[4]
        params: dict[str, Any] = {
            "mounts": [{"host": str((CASES / case).resolve()), "container": f"{CONTAINER_OUT}/e2e/{case}"}],
            "database": database,
            "sql": sql,
        }
        if init:
            params["init"] = init
        result = launch("duckdb_helper", "query", [], params, case)
    else:
        result = real_query(database, sql)
    if not result.ok:
        raise RuntimeError(f"duckdb query failed: {result.stderr.strip().splitlines()[-1:] or ['no output']}")
    return [row for row in csv.reader(io.StringIO(result.stdout)) if row]


# The real run whose build file the real stage reads; set while a run is open (pinned_run).
CURRENT_RUN: dict[str, str] = {}


def real_query(database: str, sql: str) -> launcher.AttemptResult:
    """Read the open real run's build file read-only with no network: an attempt of ``duckdb_helper`` with the run's folder as its only mount."""
    run_id = CURRENT_RUN.get("id")
    if not run_id or not database.startswith(f"{CONTAINER_OUT}/"):
        raise RuntimeError(f"{database} is not the build file of an open real run")
    client = launcher_client()
    allocation = light_allocation(client)
    principal = client.principal_alloc(allocation)
    try:
        params = {"mounts": [{"host": str((RUNS / run_id).resolve()), "container": CONTAINER_OUT}], "database": database, "sql": sql}
        return client.run_attempt(principal, "duckdb_helper", f"real-{secrets.token_hex(4)}", [], params, checkout=REPO_ROOT)
    finally:
        client.release_allocation(allocation)


def install_packages() -> None:
    """Install the dbt packages from dbt/package-lock.yml into the checkout's store of package sets; the project mount stays read-only."""
    packages = REPO_ROOT / dbt_package_archive.SETS
    packages.mkdir(parents=True, exist_ok=True)
    result = launch("dbt_deps", "deps", ["deps"], {"packages_host": str(packages.resolve())})
    if not result.ok:
        raise SystemExit(f"dbt deps failed ({result.exit_code}): {(result.stdout + result.stderr)[-2000:]}")


RELEASE_COPY_TEST = "release_copy_consistency_dim_release_"


def node_passes(name: str, status: str) -> bool:
    """Return whether a node completed successfully."""
    return status in ("pass", "success")


def dbt_build(case: str, target: str, project: bool = False) -> tuple[int, dict[str, str]]:
    """Run dbt build for a case and return the exit code and each node's status: a fixture case on its own project copy (``fixture_dbt``), or a
    real build of the open run (``real_dbt``)."""
    if target == "fixture":
        if not project:
            raise RuntimeError("a fixture build runs on the case's own project copy")
        results_path = CASES / case / "target/run_results.json"
        # A build that dies leaves no results of its own; never read the previous run's.
        results_path.unlink(missing_ok=True)
        packages = dbt_package_archive.project_packages(CASES / case / "project")
        result = launch("fixture_dbt", f"build-{case}", ["build"], {**case_paths(case), "packages_host": str(packages)}, case)
    else:
        run_id = CURRENT_RUN.get("id")
        if not run_id:
            raise RuntimeError("a real build needs an open real run")
        client = launcher_client()
        results_path = RUNS / run_id / "target/run_results.json"
        results_path.unlink(missing_ok=True)
        try:
            # A real build runs on the run's snapshot of the dbt project and packages, with the recorded pins.
            principal = client.principal_run(run_id)
            provenance.request_snapshot(client, principal, run_id, REPO_ROOT, dbt_package_archive.project_packages(REPO_ROOT / "dbt"))
            result = client.run_attempt(principal, "real_dbt", f"build-{case}", ["build"], {}, checkout=REPO_ROOT)
        except (launcher.ClientError, provenance.ProvenanceError) as error:
            raise RuntimeError(f"the launcher refused the real build: {error}") from error
    code = result.exit_code if result.exit_code is not None else 1
    if not results_path.exists():
        return code, {}
    results = json.loads(results_path.read_text())
    return code, {item["unique_id"].split(".")[2]: item["status"] for item in results["results"]}


def dbt_adapter(case: str) -> dict[str, str] | None:
    """The name and version of the adapter that the case's dbt log says it loaded; run_results.json holds only the version of dbt itself."""
    log = CASES / case / "logs/dbt.log"
    found = re.findall(r"Registered adapter: (\w+)=(\S+)", log.read_text()) if log.is_file() else []
    return {"name": found[-1][0], "version": found[-1][1]} if found else None


def generator_objects(objects: Iterable[Stored]) -> list[ipps_file_labels.Stored]:
    """Return the fixture's IPPS and occupational-mix objects as the label generator sees them."""
    return [
        ipps_file_labels.Stored(item.table, item.key, item.sha, item.snapshot, FIXTURE_CONTAINER, tuple(item.member.split("!")))
        for item in objects
        if item.table in ipps_file_labels.TABLES
    ]


# The reviewed state-facility CCN matches of the fixture project; the committed seed holds the header only until the owner reviews a match.
STATE_CCN_MATCHES = "source_id,facility_key,ccn,evidence\nHCAI_UTIL,106000001,050001,synthetic fixture match\nIL,1001,140001,synthetic fixture match\n"


# The case whose label map misses one loaded copy, its test, the copy, and the texts that the refusal holds: the file and the command that makes its row.
UNLABELLED = (
    "unlabelled_copy",
    "assert_file_labels_cover_copies",
    frozenset({"i05"}),
    ("files without a label: 1,", "cms_ipps_text_lines FY 2021 Final Rule Impact File.txt", "-m scripts.lakehouse.ipps_file_labels"),
)
# The label row of a file that the publisher added after the captures of the fixture, which no copy holds.
ADDED_FILE = ipps_file_labels.Stored("cms_ipps_text_lines", "", "f" * 64, "", FIXTURE_CONTAINER, ("FY 2027 CMIs (CN 2027).txt",))


def fixture_project(source: Path, case_dir: Path, objects: tuple[Stored, ...], unlabelled: frozenset[str]) -> None:
    """Copy the dbt project ``source`` into the case and write its label and twin seeds with the real generator functions."""
    project = case_dir / "project"
    dbt_package_archive.copy_project(source, project)
    stored = generator_objects(objects)
    rows = [row for row in ipps_file_labels.labels(stored, {}) if row["object_key"] not in unlabelled]
    rows = ipps_file_labels.with_added(rows, [ipps_file_labels.label(ADDED_FILE, {})])
    (project / "seeds/ipps_occmix_copy_labels.csv").write_text(ipps_file_labels.as_csv(rows, ipps_file_labels.LABEL_COLUMNS))
    twin_rows = ipps_file_labels.twins(stored, FIXTURE_RENAMED)
    (project / "seeds/ipps_occmix_twins.csv").write_text(ipps_file_labels.as_csv(twin_rows, ipps_file_labels.TWIN_COLUMNS))
    (project / "seeds/acs_variable_map.csv").write_text(acs_map_csv(FIXTURE_ACS_MAP))
    (project / "seeds/state_facility_ccn_matches.csv").write_text(STATE_CCN_MATCHES)
    (project / SHEET_STAGES_SEED).write_text(SHEET_STAGES)


FIXTURE_LOAD = "fixture_load_generation"
COUNT_TABLE_SQL = "SELECT '{table}' AS table_name, _object_key, count(*) AS n, count(DISTINCT _member_sha256) AS s FROM bronze.{table} GROUP BY _object_key"
COUNT_COLUMNS_SQL = """
ALTER TABLE bronze.stored_copies ADD COLUMN row_count BIGINT;
ALTER TABLE bronze.stored_copies ADD COLUMN checksum_count BIGINT;
ALTER TABLE bronze.stored_copies ADD COLUMN counted_snapshot VARCHAR;
ALTER TABLE bronze.stored_copies ADD COLUMN generation VARCHAR;
UPDATE bronze.stored_copies SET row_count = 0, checksum_count = 0, counted_snapshot = 'fixture' WHERE loaded;
UPDATE bronze.stored_copies SET generation = m.load_generation
    FROM (SELECT table_name, min(load_generation) AS load_generation FROM bronze.file_metadata GROUP BY table_name) AS m
    WHERE stored_copies.table_name = m.table_name;
UPDATE bronze.stored_copies SET row_count = g.n, checksum_count = g.s
    FROM ({counted}) AS g WHERE stored_copies.table_name = g.table_name AND stored_copies._object_key = g._object_key;
"""


# The copies table after an upgrade that left it wrong. Each case builds on the fixture counted as the bronze load counts it, then breaks the counts; the
# named model must refuse to build and name the cause, not read the missing counts as no rows (a partial upgrade counted only the selected table, and a
# copies table that no load has upgraded has no count columns). case -> (SQL after the counts, the model that refuses, the words the refusal must hold)
COPY_COUNT_NODE = "stg_bronze__file_copies"
COPY_COUNT_REFUSALS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "copy_counts_missing_for_one_table": (
        "UPDATE bronze.stored_copies SET row_count = NULL, checksum_count = NULL WHERE table_name = 'cms_cc_hospital_general_information';",
        COPY_COUNT_NODE,
        ("cms_cc_hospital_general_information (5 loaded copies)", "without their row and checksum counts", "run the bronze load"),
    ),
    "copy_counts_checksum_missing": (
        "UPDATE bronze.stored_copies SET checksum_count = NULL WHERE table_name = 'cms_cc_hospital_general_information';",
        COPY_COUNT_NODE,
        ("cms_cc_hospital_general_information (5 loaded copies)", "without their row and checksum counts", "run the bronze load"),
    ),
    "copy_counts_columns_missing": (
        "ALTER TABLE bronze.stored_copies DROP COLUMN row_count;\nALTER TABLE bronze.stored_copies DROP COLUMN checksum_count;",
        COPY_COUNT_NODE,
        ("bronze.stored_copies has no row_count and checksum_count column", "run the bronze load"),
    ),
    # A bronze load attempt that stopped or failed after its copies and before its metadata: the copies name its load generation, the metadata the one
    # before, with the same content digest. The metadata model, which the copies model reads, refuses first. It names the mismatch, never the stored value.
    "copy_generation_ahead_of_metadata": (
        "UPDATE bronze.stored_copies SET generation = 'next_load_generation';",
        "stg_bronze__metadata",
        ("copies written by another bronze load generation than the one bronze.file_metadata names", "before it published its metadata"),
    ),
}


def fixture_bronze_sql(variables: str, rewrite: str = "", broken: str = "") -> str:
    """The SQL that makes a fixture bronze database as the bronze load leaves it, the one every producer of a fixture case writes: ``variables`` (the
    case's file paths), the tables, ``rewrite`` (a case's change to the loaded tables), the copies counted and stamped as the load counts and stamps them,
    then ``broken`` (a case's damage after the load)."""
    return variables + FIXTURE_SQL + rewrite + object_counts_sql() + broken


def object_counts_sql() -> str:
    """The statements that give the fixture's copies table the counts the bronze load records: per copy table and object key, the rows and the distinct file
    checksums that the table holds after the case's rewrite, as ``bronze.object_counts`` counts them; a loaded copy the table holds no row of has 0 and 0."""
    tables = importlib.import_module("yaml").safe_load((REPO_ROOT / "dbt/dbt_project.yml").read_text())["vars"]["copy_tables"]
    counted = " UNION ALL ".join(COUNT_TABLE_SQL.replace("{table}", table) for table in tables)
    return COUNT_COLUMNS_SQL.replace("{counted}", counted)


# The twin comparison and the sheet selection clean a field once where they read it: the text rows and the sheet rows to find the data rows, and the text
# field and the workbook field of each compared position. DuckDB does not share a repeated expression inside a lambda, so a model that cleans a field again
# for each test of it (the form before this check) repeats the cleaning's regular expression many times in its compiled query.
TWIN_FIELD_CLEANINGS = 4
TWIN_MODELS = ("stg_bronze__twin_comparison", "stg_bronze__sheet_selection")


def compiled_query(case: str, model: str) -> str:
    """A fixture case's compiled query of a model."""
    return next((CASES / case / "target/compiled").rglob(f"{model}.sql")).read_text()


def compiled_cleanings(case: str, model: str) -> int:
    """The number of field cleanings (regular-expression replaces) in a fixture case's compiled query of a model."""
    return compiled_query(case, model).count("regexp_replace(")


def file_copies_reads(case: str) -> list[str]:
    """The bronze relations that the copies model of a fixture case's compiled query reads, comments left out: the copies table alone once the load counts the
    objects. Its declared parents stay every copy table, so the manifest cannot answer this."""
    return sorted(set(re.findall(r'\bbronze"?\."?(\w+)', re.sub(r"--[^\n]*", "", compiled_query(case, "stg_bronze__file_copies")))))


def run_fixture(case: str, objects: tuple[Stored, ...], unlabelled: frozenset[str] = frozenset()) -> tuple[int, dict[str, str]]:
    """Write a case's fixture bronze database and project copy and build the models against them."""
    case_dir = CASES / case
    if case_dir.exists():
        shutil.rmtree(case_dir)
    case_dir.mkdir(parents=True)
    fixture_project(DBT_SNAPSHOT if DBT_SNAPSHOT.exists() else REPO_ROOT / "dbt", case_dir, objects, unlabelled)
    if case in PROJECT_PATCHES:
        relative, old, new = PROJECT_PATCHES[case]
        patched = case_dir / "project" / relative
        text = patched.read_text()
        if old not in text:
            raise RuntimeError(f"fixture {case}: the line to patch is not in {relative}")
        patched.write_text(text.replace(old, new))
    (case_dir / "bronze.csv").write_text(fixture_csv(objects))
    (case_dir / "copies.csv").write_text(copies_csv(objects))
    (case_dir / "metadata.json").write_text(json.dumps(fixture_metadata(objects)))
    variables = f"SET VARIABLE fixture_csv = '{CONTAINER_OUT}/e2e/{case}/bronze.csv';\nSET VARIABLE copies_csv = '{CONTAINER_OUT}/e2e/{case}/copies.csv';\n"
    variables += f"SET VARIABLE metadata_json = '{CONTAINER_OUT}/e2e/{case}/metadata.json';\n"
    for table in WIDE_COLUMNS:
        (case_dir / f"{table}.csv").write_text(wide_csv(objects, table))
        variables += f"SET VARIABLE {table}_csv = '{CONTAINER_OUT}/e2e/{case}/{table}.csv';\n"
    (case_dir / "column_map.csv").write_text(column_map_csv(objects))
    (case_dir / "file_periods.csv").write_text(file_periods_csv(objects, unlabelled))
    variables += f"SET VARIABLE file_periods_csv = '{CONTAINER_OUT}/e2e/{case}/file_periods.csv';\n"
    (case_dir / "file_preambles.csv").write_text(file_preambles_csv(objects))
    variables += f"SET VARIABLE file_preambles_csv = '{CONTAINER_OUT}/e2e/{case}/file_preambles.csv';\n"
    variables += f"SET VARIABLE column_map_csv = '{CONTAINER_OUT}/e2e/{case}/column_map.csv';\n"
    rewrite = BRONZE_SHAPES[case][1] + "\n" if case in BRONZE_SHAPES else GLOBAL_CHECKS[case][1] + "\n" if case in GLOBAL_CHECKS else ""
    broken = COPY_COUNT_REFUSALS[case][0] + "\n" if case in COPY_COUNT_REFUSALS else ""
    (case_dir / "bronze.sql").write_text(fixture_bronze_sql(variables, rewrite, broken))
    database = f"{CONTAINER_OUT}/e2e/{case}/fixture_lakehouse.duckdb"
    params = {**case_paths(case), "database": database, "sql_file": f"{CONTAINER_OUT}/e2e/{case}/bronze.sql"}
    result = launch("fixture_init", f"init-{case}", [], params, case)
    if not result.ok:
        raise RuntimeError(f"fixture {case} failed: {result.stderr.strip().splitlines()[-1:] or ['no output']}")
    return dbt_build(case, "fixture", project=True)


def model_outputs(case: str) -> dict[str, Any]:
    """Read a fixture case's copy and file models and each staging view's row count; a missing model is an error entry."""
    try:
        return read_models(case)
    except RuntimeError as error:
        return {"error": str(error)}


def read_models(case: str) -> dict[str, Any]:
    """Read a fixture case's copy and file models and each staging view's row count."""
    database = f"{CONTAINER_OUT}/e2e/{case}/staging.duckdb"
    attach = CASES / case / "attach.sql"
    attach.write_text(f"ATTACH '{CONTAINER_OUT}/e2e/{case}/fixture_lakehouse.duckdb' AS lakehouse (READ_ONLY);\n")
    init = f"{CONTAINER_OUT}/e2e/{case}/attach.sql"
    rows = {table: int(values[0]) for table, values in unprefixed(duckdb_csv(database, view_rows_query(), init), "stg_").items()}
    return {
        "copies": [tuple(row) for row in duckdb_csv(database, COPIES_SQL)],
        "files": [tuple(row) for row in duckdb_csv(database, FILES_SQL)],
        "rows": rows,
        "twins": [tuple(row) for row in duckdb_csv(database, TWINS_SQL)],
        "selection": [tuple(row) for row in duckdb_csv(database, SELECTION_SQL)],
        "sheets": [tuple(row) for row in duckdb_csv(database, SHEETS_SQL)],
        "windows": [tuple(row) for row in duckdb_csv(database, WINDOWS_SQL)],
        "hai_first_published": [tuple(row) for row in duckdb_csv(database, HAI_FIRST_PUBLISHED_SQL)],
        "holds": [tuple(row) for row in duckdb_csv(database, HOLDS_SQL)],
        "pos": [tuple(row) for row in duckdb_csv(database, POS_SQL)],
        "cmi_rows": [tuple(row) for row in duckdb_csv(database, CMI_ROWS_SQL)],
        "cmi_keys_off": [tuple(row) for row in duckdb_csv(database, CMI_KEYS_SQL)],
        "cmi_capture": [tuple(row) for row in duckdb_csv(database, CMI_CAPTURE_SQL)],
        "owner_padded": [tuple(row) for row in duckdb_csv(database, OWNER_PADDED_SQL)],
        "timely": [tuple(row) for row in duckdb_csv(database, TE_SQL)],
        "maternal": [tuple(row) for row in duckdb_csv(database, MATERNAL_SQL)],
        "hcahps": [tuple(row) for row in duckdb_csv(database, HCAHPS_SQL)],
        "cc_holds": [tuple(row) for row in duckdb_csv(database, CC_HOLDS_SQL)],
        "hgi": [tuple(row) for row in duckdb_csv(database, HGI_SQL)],
        "cost_reports": [tuple(row) for row in duckdb_csv(database, COST_REPORTS_SQL)],
        "impact_values": [tuple(row) for row in duckdb_csv(database, IMPACT_VALUES_SQL)],
        "impact_holds": [tuple(row) for row in duckdb_csv(database, IMPACT_HOLDS_SQL)],
        "mup_providers": [tuple(row) for row in duckdb_csv(database, MUP_PROVIDERS_SQL)],
        "mup_drg": [tuple(row) for row in duckdb_csv(database, MUP_DRG_SQL)],
        "owners": [tuple(row) for row in duckdb_csv(database, OWNERS_SQL)],
        "enrollments": [tuple(row) for row in duckdb_csv(database, ENROLLMENTS_SQL)],
        "enrollment_ccn_sources": [tuple(row) for row in duckdb_csv(database, ENROLLMENT_SOURCES_SQL)],
        "chow": [tuple(row) for row in duckdb_csv(database, CHOW_SQL)],
        "hhs": [tuple(row) for row in duckdb_csv(database, HHS_SQL)],
        "hhs_sources": [tuple(row) for row in duckdb_csv(database, HHS_SOURCES_SQL)],
        "onc_chpl": [tuple(row) for row in duckdb_csv(database, ONC_CHPL_SQL)],
        "onc_attestations": [tuple(row) for row in duckdb_csv(database, ONC_ATTESTATIONS_SQL)],
        "hcai_util": [tuple(row) for row in duckdb_csv(database, HCAI_UTIL_SQL)],
        "illinois": [tuple(row) for row in duckdb_csv(database, ILLINOIS_SQL)],
        "state_holds": [tuple(row) for row in duckdb_csv(database, STATE_HOLDS_SQL)],
        "state_hold_detail": [tuple(row) for row in duckdb_csv(database, STATE_HOLD_DETAIL_SQL)],
        "state_sentinels": [tuple(row) for row in duckdb_csv(database, STATE_SENTINELS_SQL, init)],
        "phone_columns": [tuple(row) for row in duckdb_csv(database, PHONE_COLUMNS_SQL)],
        "occmix": [tuple(row) for row in duckdb_csv(database, OCCMIX_SQL)],
        "hud": [tuple(row) for row in duckdb_csv(database, HUD_SQL)],
        "hud_holds": [tuple(row) for row in duckdb_csv(database, HUD_HOLDS_SQL)],
        "adjacency": [tuple(row) for row in duckdb_csv(database, ADJACENCY_SQL)],
        "county_retirements": [tuple(row) for row in duckdb_csv(database, COUNTY_RETIREMENTS_SQL)],
        "rucc": [tuple(row) for row in duckdb_csv(database, RUCC_SQL)],
        "ruca": [tuple(row) for row in duckdb_csv(database, RUCA_SQL)],
        "hsa": [tuple(row) for row in duckdb_csv(database, HSA_SQL)],
        "acs": [tuple(row) for row in duckdb_csv(database, ACS_SQL)],
        "svi": [tuple(row) for row in duckdb_csv(database, SVI_SQL)],
        "saipe": [tuple(row) for row in duckdb_csv(database, SAIPE_SQL)],
        "sahie": [tuple(row) for row in duckdb_csv(database, SAHIE_SQL)],
        "bls": [tuple(row) for row in duckdb_csv(database, BLS_SQL)],
        "places": [tuple(row) for row in duckdb_csv(database, PLACES_SQL)],
        "places_detail": [tuple(row) for row in duckdb_csv(database, PLACES_DETAIL_SQL)],
        "gv": [tuple(row) for row in duckdb_csv(database, GV_SQL)],
        "wonder": [tuple(row) for row in duckdb_csv(database, WONDER_SQL)],
        "mmd": [tuple(row) for row in duckdb_csv(database, MMD_SQL)],
        "d1_windows": [tuple(row) for row in duckdb_csv(database, D1_WINDOWS_SQL)],
        "validation": [tuple(row) for row in duckdb_csv(database, VALIDATION_SQL)],
        "validation_aliases": [tuple(row) for row in duckdb_csv(database, VALIDATION_ALIASES_SQL)],
        "validation_labels": [tuple(row) for row in duckdb_csv(database, VALIDATION_LABELS_SQL)],
        "gold_alias_facts": [tuple(row) for row in duckdb_csv(database, GOLD_ALIAS_FACTS_SQL)],
        "validation_holds": [tuple(row) for row in duckdb_csv(database, VALIDATION_HOLDS_SQL)],
        "validation_keys": [tuple(row) for row in duckdb_csv(database, D1_KEYS_SQL)],
        "validation_keys_partial_hold": [tuple(row) for row in duckdb_csv(database, PARTIAL_HOLD_KEYS_SQL)],
        "program_years": [tuple(row) for row in duckdb_csv(database, PROGRAM_YEARS_SQL)],
        "program_values": [tuple(row) for row in duckdb_csv(database, PROGRAM_VALUES_SQL)],
        "vbp_domains": [tuple(row) for row in duckdb_csv(database, VBP_DOMAINS_SQL)],
        "program_holds": [tuple(row) for row in duckdb_csv(database, PROGRAM_HOLDS_SQL)],
        "hpsa": [tuple(row) for row in duckdb_csv(database, HPSA_SQL)],
        "hpsa_sources": [tuple(row) for row in duckdb_csv(database, HPSA_SOURCES_SQL)],
        "places_sources": [tuple(row) for row in duckdb_csv(database, PLACES_SOURCES_SQL)],
        "mua": [tuple(row) for row in duckdb_csv(database, MUA_SQL)],
        "occmix_holds": [
            tuple(row)
            for row in duckdb_csv(
                database, "SELECT hold_reason, count(*)::VARCHAR FROM int_occmix_survey_rows WHERE hold_reason IS NOT NULL GROUP BY ALL ORDER BY ALL;"
            )
        ],
    }


VIEW_SHAPE_SQL = (
    "SELECT column_name || ' ' || data_type FROM information_schema.columns WHERE table_name = getvariable('checked_view') ORDER BY ordinal_position;"
    "SELECT count(*)::VARCHAR FROM query_table(getvariable('checked_view'));"
)


def view_shape(case: str, view: str) -> tuple[list[str], str]:
    """The columns (name and type, in order) and the row count of a staging view in a fixture case's build."""
    database = f"{CONTAINER_OUT}/e2e/{case}/staging.duckdb"
    rows = duckdb_csv(database, f"SET VARIABLE checked_view = '{view}';\n{VIEW_SHAPE_SQL}")
    return [row[0] for row in rows[:-1]], rows[-1][0]


GLOBAL_STAGING_TESTS = ("assert_staging_rows_match_files", "assert_staging_unique_grain")


def case_manifest(case: str) -> dict[str, Any]:
    """The dbt manifest of a fixture case's last build."""
    return dict(json.loads((CASES / case / "target/manifest.json").read_text()))


def model_message(case: str, node: str) -> str:
    """The dbt message of a model in a fixture case's last build, or an empty text when the build wrote none."""
    path = CASES / case / "target/run_results.json"
    if not path.exists():
        return ""
    for item in json.loads(path.read_text())["results"]:
        if item["unique_id"].split(".")[2] == node:
            return str(item.get("message") or "")
    return ""


def refuses(action: Any, fragment: str) -> bool:
    """Return whether the action raises the generator's error with the fragment in its message."""
    try:
        action()
    except ipps_file_labels.LabelError as error:
        return fragment in str(error)
    return False


def refuses_period(action: Any, fragment: str) -> bool:
    """Return whether the action raises the period error of the bronze load with the fragment in its message."""
    try:
        action()
    except period_receipts.PeriodError as error:
        return fragment in str(error)
    return False


def county_change_expected() -> list[tuple[str, ...]]:
    """Return the expected retirement rows from the committed event seed and the Alaska label seed, by a Python mirror of the rule that does not use the SQL."""
    with (REPO_ROOT / "dbt/seeds/census_county_change_events.csv").open(newline="") as handle:
        events = list(csv.DictReader(handle))
    retiring: dict[str, list[dict[str, str]]] = {}
    assigning: dict[str, list[dict[str, str]]] = {}
    for event in events:
        if event["event_type"] in ("deleted", "renamed_to"):
            retiring.setdefault(event["county_fips"], []).append(event)
        elif event["event_type"] in ("created", "renamed_from"):
            assigning.setdefault(event["county_fips"], []).append(event)

    def rank(event: dict[str, str]) -> tuple[int, int, int, str, str, str]:
        """Order a code's retirements as int_county_retirements does: the later date first, a missing date last, then the later page, then the text."""
        date = event["effective_date"]
        return (
            0 if date else 1,
            -int(date.replace("-", "")) if date else 0,
            -int(event["page"]),
            event["event_type"],
            event["county_name"],
            event["successor_fips"],
        )

    def follows(assigned: dict[str, str], retirement: dict[str, str]) -> bool:
        """Whether a later page, or a later printed date on the same page, assigns the code again."""
        if assigned["page"] != retirement["page"]:
            return int(assigned["page"]) > int(retirement["page"])
        return bool(assigned["effective_date"]) and bool(retirement["effective_date"]) and assigned["effective_date"] > retirement["effective_date"]

    def assigned_name(assigned: dict[str, str]) -> tuple[int, int, int, str]:
        date = assigned["effective_date"]
        return (-int(assigned["page"]), 0 if date else 1, -int(date.replace("-", "")) if date else 0, assigned["county_name"])

    latest: dict[str, dict[str, str]] = {}
    names: dict[str, str] = {}
    for fips, candidates in retiring.items():
        retirement = min(candidates, key=rank)
        if any(follows(assigned, retirement) for assigned in assigning.get(fips, [])):
            continue
        earlier = [assigned for assigned in assigning.get(fips, []) if not follows(assigned, retirement)]
        latest[fips] = retirement
        names[fips] = min(earlier, key=assigned_name)["county_name"] if earlier else retirement["county_name"]
    labels = {label["county_fips"]: label for label in csv.DictReader((REPO_ROOT / "dbt/seeds/alaska_county_code_labels.csv").read_text().splitlines())}
    rows: list[tuple[str, ...]] = []
    for fips in sorted(set(latest) | set(labels)):
        change, label = latest.get(fips), labels.get(fips)
        name = label["historical_name"] if label else names.get(fips, "")
        basis = "census_change_page" if change else label["retirement_basis"] if label else ""
        rows.append(
            (
                fips,
                change["effective_date"] if change else "",
                change["successor_fips"] if change else "",
                name,
                basis,
                change["page"] if change else "",
                change["event_type"] if change else "",
            )
        )
    return rows


def county_change_checks(rows: list[tuple[str, ...]]) -> dict[str, bool]:
    """Compare the model's retirement rows with the mirror of the rule over the committed seed and with facts of the real pages."""
    codes = {row[0] for row in rows}
    return {
        "county_retirements_equal_the_mirror_of_the_seed": rows == county_change_expected(),
        "county_retirements_count_is_26": len(rows) == 26,
        "county_retirements_alaska_codes_labelled": {"02040", "02080", "02120", "02140", "02210", "02260"} <= codes
        and [row[3] for row in rows if row[0] in {"02040", "02140", "02210"}] == ["Barrow-North Slope", "Kobuk", "Seward"]
        and [row[4] for row in rows if row[0] == "02210"] == ["absent_from_later_lists"],
        "county_retirements_kobuk_successor_excludes_the_donor": [row[2] for row in rows if row[0] == "02140"] == ["02188"],
        "county_retirements_code_deleted_then_created_is_not_retired": "02230" not in codes and "02232" in codes,
        "county_retirements_retired_code_takes_the_name_of_its_latest_assignment": [row[3] for row in rows if row[0] == "02232"]
        == ["Skagway-Hoonah-Angoon Census Area, Alaska"],
        "county_retirements_of_the_2010_page": [row[:3] for row in rows if row[5] == "2010"]
        == [
            ("02261", "2019-01-02", "02063;02066"),
            ("02270", "2015-07-01", "02158"),
            ("46113", "2015-05-01", "46102"),
            ("51515", "2013-07-01", "51019"),
        ],
        "county_retirements_of_earlier_pages_stay_when_the_2010_page_names_their_area": {"02201", "02232", "02280"} <= codes and "02195" not in codes,
    }


def geography_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's County geography models with their expected rows and check the period generator's refusals."""
    checks: dict[str, bool] = {}
    # County geography: non-county HUD rows held, Connecticut and territories flagged, ratios typed; adjacency
    # self-links, islands and 2010 continuation lines; RUCC and RUCA codes as text with blank and 99 codes null; service-area
    # suppression kept as flags.
    checks["hud_matches_expected"] = base.get("hud") == sorted(
        [
            ("2018Q4", "06002", "09110", "state", "true", "1.0", "1.0", "true"),
            ("2018Q4", "20001", "11001", "state", "false", "0.75", "0.75", "true"),
            ("2018Q4", "20001", "24031", "state", "false", "0.25", "0.25", "true"),
            ("2018Q4", "35233", "01009", "state", "false", "1.0", "1.0", "true"),
            ("2018Q4", "36003", "01001", "state", "false", "1.0", "1.0", "true"),
            ("2018Q4", "36005", "01001", "state", "false", "0.0", "1.0", "false"),
            ("2020Q4", "01001", "25013", "state", "false", "1.0", "1.0", "true"),
            ("2020Q4", "35004", "01073", "state", "false", "1.0", "1.0", "true"),
            ("2021Q1", "00501", "36103", "state", "false", "0.0", "1.0", "false"),
            ("2021Q1", "00601", "72001", "territory", "false", "1.0", "1.0", "true"),
            ("2021Q1", "01001", "25013", "state", "false", "1.0", "1.0", "true"),
            ("2021Q1", "06001", "09110", "state", "true", "1.0", "1.0", "true"),
            ("2021Q1", "20001", "11001", "state", "false", "0.75", "0.75", "true"),
            ("2021Q1", "20001", "24031", "state", "false", "0.25", "0.25", "true"),
            ("2021Q1", "35005", "01009", "state", "false", "1.0", "1.0", "true"),
            ("2021Q1", "53001", "55117", "state", "false", "1.0", "0.9995", "true"),
        ]
    )
    checks["hud_holds_match_expected"] = base.get("hud_holds") == sorted(
        [("2021Q1", "96799", "60", "not_county_code"), ("2021Q1", "53001", "99999", "not_county_code")]
    )
    checks["adjacency_matches_expected"] = base.get("adjacency") == sorted(
        [
            ("2025", "01001", "Autauga County, AL", "01021", "12345.6", "false", "false", "false"),
            ("2025", "01021", "Chilton County, AL", "01001", "12345.6", "false", "false", "false"),
            ("2025", "15007", "Kauai County, HI", "", "", "false", "true", "false"),
            ("2025", "09190", "Western Connecticut Planning Region, CT", "09110", "0.0", "false", "false", "true"),
            ("2025", "09110", "Capitol Planning Region, CT", "09190", "0.0", "false", "false", "true"),
            ("2024", "01001", "Autauga County, AL", "01001", "", "true", "false", "false"),
            ("2024", "01001", "Autauga County, AL", "01021", "", "false", "false", "false"),
            ("2024", "01021", "Chilton County, AL", "01001", "", "false", "false", "false"),
            ("2024", "01021", "Chilton County, AL", "01021", "", "true", "false", "false"),
            ("2010", "01001", "Autauga County, AL", "01001", "", "true", "false", "false"),
            ("2010", "01001", "Autauga County, AL", "01021", "", "false", "false", "false"),
            ("2010", "01021", "Chilton County, AL", "01001", "", "false", "false", "false"),
            ("2010", "01021", "Chilton County, AL", "01021", "", "true", "false", "false"),
            ("2010", "27165", "", "27013", "", "false", "false", "false"),
            ("2010", "27165", "", "27165", "", "true", "false", "false"),
            ("2010", "27013", "Blue Earth County, MN", "27165", "", "false", "false", "false"),
        ]
    )
    checks["rucc_matches_expected"] = base.get("rucc") == sorted(
        [
            ("2023", "01001", "2", "2", "58805.0", "false"),
            ("2023", "09120", "1", "1", "902412.0", "true"),
            ("2023", "09001", "", "", "957419.0", "true"),
            ("2013", "01001", "2", "2.0", "54571.0", "false"),
            ("2013", "02105", "", "", "2150.0", "false"),
            ("2013", "01003", "6", "6.0", "182265.0", "false"),
            ("2023", "01003", "6", "6", "231767.0", "false"),
            ("2023", "09190", "1", "1", "828000.0", "true"),
        ]
    )
    checks["ruca_matches_expected"] = base.get("ruca") == sorted(
        [
            ("2020", "tract", "01001020100", "01001", "1", "1", "1", "1"),
            ("2020", "tract", "09001010101", "09001", "2", "2.1", "2", "2.1"),
            ("2020", "tract", "01001990000", "01001", "", "", "99", "99"),
            ("2020", "tract", "09001010102", "09001", "1", "1", "1", "1"),
            ("2020", "tract", "09001990000", "09001", "", "", "", ""),
            ("2020", "zip", "00501", "", "1", "1", "1", "1"),
            ("2020", "zip", "99950", "", "10", "10.3", "10", "10.3"),
            ("2010", "zip", "00501", "", "1", "1.1", "1", "1.1"),
            ("2010", "tract", "01001020100", "01001", "1", "1", "1", "1"),
            ("2010", "tract", "72153750602", "72153", "4", "4.1", "4", "4.1"),
        ]
    )
    checks["hsa_matches_expected"] = base.get("hsa") == sorted(
        [
            ("2015", "010001", "true", "32420", "false", "false", "23.0", "false", "915149.0", "false"),
            ("2015", "010001", "true", "", "true", "false", "", "false", "", "false"),
            ("2015", "010001", "true", "", "true", "false", "", "false", "", "false"),
            ("2015", "010001", "true", "", "false", "true", "4.0", "false", "90.0", "false"),
            ("2016", "010001", "true", "32420", "false", "false", "", "true", "", "true"),
            ("2016", "01T001", "true", "32421", "false", "false", "12.0", "false", "50000.0", "false"),
            ("2016", "10001", "false", "32422", "false", "false", "15.0", "false", "1000.0", "false"),
        ]
    )
    checks["geography_generator_refuses_file_without_period"] = refuses_period(
        lambda: geography_file_periods.rows_for(
            [{"table": "hud_zip_county", "sha256": sha("q9"), "release_id": "missing", "file_name": "crosswalk.csv"}], {}, {}
        ),
        "no recorded quarter",
    )
    checks["geography_generator_refuses_two_periods"] = refuses_period(
        lambda: geography_file_periods.receipt_quarter(
            {
                "snapshot_id": "two",
                "release": {"publisher_release_label": "2021Q1"},
                "measurement_periods": [
                    {"source_basis": "publisher_stated", "start_date": "2021-01-01", "end_date": "2021-03-31"},
                    {"source_basis": "publisher_stated", "start_date": "2021-04-01", "end_date": "2021-06-30"},
                ],
            }
        ),
        "more than one",
    )
    checks["geography_generator_refuses_unreviewed_vintage"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "rucc", "sha256": sha("q8"), "release_id": "r", "file_name": "2033-rucc.csv"}], {}, {}),
        "no reviewed vintage",
    )
    return checks


def county_context_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's ACS and SVI models with their expected rows and check the vintage generator's refusals."""
    checks: dict[str, bool] = {}
    # The mapped column per vintage, county rows only, tokens kept, the top-coded median capped and flagged;
    # held concepts give nothing; SVI -999 null with its token, the 2000 label row left out.
    checks["acs_matches_expected"] = base.get("acs") == sorted(
        [
            ("2014", "DP04_0078PE", "dp04_0077pe", "01001", "2.9", "", "false"),
            ("2023", "DP04_0078PE", "dp04_0078pe", "01001", "3.1", "", "false"),
            ("2023", "DP04_0078PE", "dp04_0078pe", "09110", "1.2", "", "false"),
            ("2023", "DP04_0078PE", "dp04_0078pe", "72001", "", "(X)", "false"),
            ("2023", "S1701_C03_001E", "s1701_c03_001e", "01001", "15.2", "", "false"),
            ("2023", "S1701_C03_001E", "s1701_c03_001e", "35039", "", "null", "false"),
            ("2017", "B19013_001E", "b19013_001e", "01001", "250000.0", "", "true"),
            ("2017", "B19013_001E", "b19013_001e", "48301", "", "-", "false"),
            ("2017", "B19013_001M", "b19013_001m", "01001", "", "***", "false"),
            ("2017", "B19013_001M", "b19013_001m", "48301", "", "**", "false"),
            ("2018", "B19013_001E", "b19013_001e", "01001", "58000.0", "", "false"),
            ("2018", "B19013_001M", "b19013_001m", "01001", "1200.0", "", "false"),
            ("2023", "B19013_001E", "b19013_e001", "01001", "62000.0", "", "false"),
            ("2023", "B19013_001E", "b19013_e001", "01003", "", "-999999999", "false"),
            ("2023", "B19013_001M", "b19013_m001", "01001", "1500.0", "", "false"),
            ("2023", "B19013_001M", "b19013_m001", "01003", "", "-222222222", "false"),
        ]
    )
    checks["svi_matches_expected"] = base.get("svi") == sorted(
        [
            ("2022", "01001", "e_totpop", "58761.0", ""),
            ("2022", "01001", "ep_pov150", "20.2", ""),
            ("2022", "01001", "ep_unemp", "", "-999"),
            ("2022", "01001", "rpl_themes", "0.4", ""),
            ("2022", "09120", "e_totpop", "100.0", ""),
            ("2022", "09120", "ep_pov150", "10.0", ""),
            ("2022", "09120", "rpl_themes", "0.2", ""),
            ("2000", "01001", "g1v1r", "15.2", ""),
        ]
    )
    checks["vintage_generator_refuses_acs_name_without_year"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "acs_dp04", "sha256": sha("q7"), "release_id": "r", "file_name": "DP04-Data.csv"}], {}, {}),
        "no publisher vintage",
    )
    checks["vintage_generator_refuses_svi_without_edition"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "svi", "sha256": sha("q6"), "release_id": "r", "file_name": "SVI.csv"}], {}, {}, {}),
        "no recorded edition",
    )
    return checks


def income_labor_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's SAIPE, SAHIE and BLS models with their expected rows and check the vintage generator's refusals."""
    checks: dict[str, bool] = {}
    # County rows only; the Alabama-only twin not typed; `.` and `-` null with the field or token kept; the
    # annual average flagged; footnote codes kept; the capture date as the BLS vintage.
    checks["saipe_matches_expected"] = base.get("saipe") == sorted(
        [
            ("2023", "01001", "7004.0", "11.7", "68857.0", "62667.0", ""),
            ("1999", "01001", "4991.0", "11.4", "39702.0", "37226.0", ""),
            ("1999", "01003", "12000.0", "10.1", "", "", "median_household_income|median_household_income_lb90|median_household_income_ub90"),
        ]
    )
    checks["sahie_matches_expected"] = base.get("sahie") == sorted(
        [
            ("2022", "01001", "0", "0", "0", "0", "true", "45000.0", "4000.0", "8.9", "1.2", ""),
            ("2022", "01001", "1", "0", "0", "0", "false", "30000.0", "3500.0", "11.7", "1.5", ""),
            ("2022", "15005", "0", "0", "0", "0", "true", "", "", "", "", "nipr|nui|pctui|pctui_moe"),
        ]
    )
    checks["bls_matches_expected"] = base.get("bls") == sorted(
        [
            ("01001", "unemployment_rate", "2023", "1", "false", "false", "3.1", "", "", "2026-09-26"),
            ("01001", "unemployment_rate", "2023", "", "true", "false", "2.8", "", "", "2026-09-26"),
            ("01001", "unemployed", "2025", "10", "false", "false", "", "-", "X", "2026-09-26"),
            ("01001", "labor_force", "2023", "1", "false", "false", "26000.0", "", "", "2026-09-26"),
        ]
    )
    checks["vintage_generator_refuses_saipe_name_without_year"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "saipe_text_lines", "sha256": sha("q5"), "release_id": "r", "file_name": "estall.txt"}], {}, {}),
        "no publisher year",
    )
    checks["vintage_generator_refuses_bls_without_capture_date"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "bls_laus", "sha256": sha("q4"), "release_id": "BLS", "file_name": "observations.csv"}], {}, {}),
        "no capture date",
    )
    return checks


def county_health_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's PLACES, geographic variation and WONDER models with their expected rows and check the generator's refusal."""
    checks: dict[str, bool] = {}
    # County rows only; the all-state flag only where all 51 are covered; geographic variation long with *
    # kept; WONDER databases apart, the shorter export's identical 2024 row held, marks kept as tokens.
    checks["places_matches_expected"] = base.get("places") == [
        ("2020", "2018", "DIABETES", "CrdPrv", "1", "1", "false"),
        ("2025", "2022", "LONELINESS", "CrdPrv", "1", "1", "false"),
        ("2025", "2022", "OBESITY", "CrdPrv", "51", "51", "true"),
        ("2025", "2023", "ARTHRITIS", "CrdPrv", "3", "1", "false"),
        ("2025", "2023", "DIABETES", "AgeAdjPrv", "1", "1", "false"),
        ("2025", "2023", "DIABETES", "CrdPrv", "2", "1", "false"),
    ]
    # One 2020-layout row typed through the name crosswalk; the unknown and two-code names stay untyped.
    checks["places_sources_match_expected"] = base.get("places_sources") == [("places_name_crosswalk", "1"), ("published", "58")]
    checks["places_detail_matches_expected"] = base.get("places_detail") == [
        ("01001", "DIABETES", "AgeAdjPrv", "10.5", "", "", "false", ""),
        ("01001", "DIABETES", "CrdPrv", "11.0", "", "", "false", ""),
        ("01001", "DIABETES", "CrdPrv", "12.1", "11.0", "", "false", ""),
        ("01003", "DIABETES", "CrdPrv", "", "", "*", "false", ""),
        # The two different values of one release for 01005: published text kept (not shown here), typed value and limits missing, held in silver.
        ("01005", "ARTHRITIS", "CrdPrv", "", "", "", "false", "held_in_staging"),
        ("01005", "ARTHRITIS", "CrdPrv", "", "", "", "false", "held_in_staging"),
        ("01007", "ARTHRITIS", "CrdPrv", "21.0", "", "", "false", ""),
        ("09120", "LONELINESS", "CrdPrv", "30.2", "", "", "true", ""),
    ]
    # Every age level is kept without an All filter. The fixture adds one 65+ row.
    checks["gv_matches_expected"] = base.get("gv") == sorted(
        [
            ("2020", "01073", "ma_prtcptn_rate", "All", "0.3", ""),
            ("2023", "01001", "bene_dual_pct", "All", "", "*"),
            ("2023", "01001", "benes_total_cnt", "All", "9000.0", ""),
            ("2023", "01001", "ma_prtcptn_rate", "All", "0.45", ""),
            ("2023", "01001", "pqi03_dbts_age_65_74", "All", "", "NA"),
            ("2022", "01001", "ma_prtcptn_rate", "All", "0.44", ""),
            ("2022", "01001", "ma_prtcptn_rate", "65+", "0.52", ""),
        ]
    )
    checks["wonder_matches_expected"] = base.get("wonder") == sorted(
        [
            (BRIDGED, "01001", "2018", "500.0", "909.1", "", ""),
            (BRIDGED, "01003", "2018", "", "", "Suppressed", ""),
            (SINGLE_RACE, "01001", "2018", "500.0", "907.4", "", ""),
            (SINGLE_RACE, "01001", "2024", "520.0", "", "Unreliable", ""),
            (SINGLE_RACE, "01001", "2024", "520.0", "", "Unreliable", "repeated_in_wider_export"),
        ]
    )
    checks["vintage_generator_refuses_wonder_without_database"] = refuses_period(
        lambda: geography_file_periods.rows_for(
            [{"table": "wonder_county_mortality", "sha256": sha("q3"), "release_id": "r", "file_name": "county_year.csv"}], {}, {}
        ),
        "no recorded database",
    )
    return checks


def shortage_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's MMD, HPSA and MUA models with their expected rows and check the condition map's refusals."""
    checks: dict[str, bool] = {}
    # Controls from the label map, C258.01 from its earlier capture; codes padded; state rows apart; zeros
    # flagged; the unknown county and Connecticut flagged; the per-100,000 unit only for C258.78.
    # The published condition label is kept. The gold bridge maps labels to controls.
    checks["mmd_matches_expected"] = base.get("mmd") == sorted(
        [
            (
                "Alzheimer's Disease, Related Disorders, or Senile Dementia",
                "C258.02",
                "2020",
                "county",
                "01073",
                "01",
                "11.0",
                "percent",
                "10,000+",
                "false",
                "false",
                "false",
            ),
            ("Acute Myocardial Infarction", "", "2022", "county", "01001", "01", "0.8", "percent", "1,000-4,999", "false", "false", "false"),
            (
                "Alzheimer's Disease, Related Disorders, or Senile Dementia",
                "C258.02",
                "2023",
                "county",
                "01001",
                "01",
                "12.5",
                "percent",
                "1,000-4,999",
                "false",
                "false",
                "false",
            ),
            (
                "Alzheimer's Disease, Related Disorders, or Senile Dementia",
                "C258.02",
                "2023",
                "county",
                "01003",
                "01",
                "0.0",
                "percent",
                "11-499",
                "true",
                "false",
                "false",
            ),
            (
                "Alzheimer's Disease, Related Disorders, or Senile Dementia",
                "C258.02",
                "2023",
                "county",
                "09001",
                "09",
                "10.1",
                "percent",
                "10,000+",
                "false",
                "false",
                "true",
            ),
            (
                "Alzheimer's Disease, Related Disorders, or Senile Dementia",
                "C258.02",
                "2023",
                "county",
                "09990",
                "09",
                "3.0",
                "percent",
                "11-499",
                "false",
                "true",
                "true",
            ),
            ("Sickle Cell Disease", "C258.78", "2023", "state", "", "01", "170.0", "per_100000", "10,000+", "false", "false", "false"),
        ]
    )
    # The exact repeat held; both designations of a reused ID kept; XXXXX kept as a token; dates and scores typed.
    # The routes that filled a county.
    checks["hpsa_sources_match_expected"] = base.get("hpsa_sources") == [("103", "geography_id"), ("107", "hud_zip_single_county")]
    checks["hpsa_matches_expected"] = base.get("hpsa") == sorted(
        [
            ("101", "2026-09-24", "2013-08-13", "01001", "01001", "", "15", "Designated", "", "false", ""),
            ("101", "2026-09-24", "2013-08-13", "01001", "01001", "", "15", "Designated", "", "false", "exact_repeat"),
            ("102", "2026-09-24", "2008-10-08", "01003", "01003", "", "7", "Withdrawn", "2013-06-27", "false", ""),
            ("102", "2026-09-24", "2013-08-13", "01003", "01003", "", "14", "Withdrawn", "2018-07-02", "false", ""),
            # A Connecticut tract ID gives its county; a tract ID from another state and a facility postal code.
            ("103", "2026-09-24", "2022-01-05", "09110010100", "09110", "XXXXX", "20", "Designated", "", "true", ""),
            ("106", "2026-09-24", "2022-01-05", "25025000100", "", "XXXXX", "12", "Designated", "", "true", ""),
            ("107", "2026-09-24", "2022-01-05", "POINT (-86.8 33.5)", "25013", "XXX", "18", "Designated", "", "false", ""),
            ("104", "2026-09-24", "2000-02-01", "01005", "01005", "", "3", "Withdrawn", "", "false", ""),
            ("108", "2026-09-24", "2015-05-01", "01073", "01073", "", "9", "Withdrawn", "", "false", ""),
        ]
    )
    checks["mua_matches_expected"] = base.get("mua") == sorted(
        [
            ("00001", "2026-09-24", "MUA", "1978-11-01", "Single County", "Autauga", "01001", "", "44.1", "Withdrawn", "2001-01-26", "false", ""),
            ("00001", "2026-09-24", "MUA", "1994-01-01", "Single County", "Autauga", "01001", "", "52.9", "Designated", "", "false", ""),
            ("00001", "2026-09-24", "MUA", "1994-01-01", "Single County", "Autauga", "01001", "", "52.9", "Designated", "", "false", "exact_repeat"),
            ("00518", "2026-09-24", "MUA", "2001-11-22", "Single County", "Pasco", "12101", "", "54.9", "Designated", "", "false", ""),
            ("00518", "2026-09-24", "MUP", "2001-11-22", "Single County", "Pasco", "12101", "", "50.3", "Withdrawn", "2009-02-26", "false", ""),
            ("00700", "2026-09-24", "MUA", "2005-10-28", "Census Tract", "113.02", "", "XXXXX", "61.3", "Designated", "", "true", ""),
        ]
    )
    checks["condition_map_refuses_shared_label"] = refuses_condition(
        lambda: mmd_conditions.rows_for(
            [
                {"measure_id": "C258.01", "condition_code": "2", "condition_label": AMI, "geography": "c"},
                {"measure_id": "C258.02", "condition_code": "1", "condition_label": AMI, "geography": "c"},
            ],
            {"C258.01": "", "C258.02": ""},
        ),
        "names both",
    )
    checks["vintage_generator_refuses_mmd_name_without_year"] = refuses_period(
        lambda: geography_file_periods.rows_for([{"table": "cms_mmd_csv", "sha256": sha("q6"), "release_id": "r", "file_name": "mmd_extract.csv"}], {}, {}),
        "no publisher year",
    )
    checks["vintage_generator_refuses_hpsa_without_capture_date"] = refuses_period(
        lambda: geography_file_periods.rows_for(
            [{"table": "hrsa_hpsa_detail", "sha256": sha("q7"), "release_id": "HPSA", "file_name": "BCD_HPSA_FCT_DET_PC.csv"}], {}, {}
        ),
        "no capture date",
    )
    checks["condition_map_refuses_unregistered_control"] = refuses_condition(
        lambda: mmd_conditions.rows_for([{"measure_id": "C258.99", "condition_code": "9", "condition_label": "x", "geography": "c"}], {}),
        "not in the registry",
    )
    return checks


def validation_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's Care Compare window and validation models with their expected rows."""
    checks: dict[str, bool] = {}
    # Older-layout windows read; the later release supersedes the older OP_32; HRRP keyed by
    # measure_name; the repeated MORT_30_HF window is held, not kept; the 5-digit ID is padded and the malformed one held.
    checks["d1_windows_match_expected"] = base.get("d1_windows") == sorted(
        [
            ("visits", "010001", "OP_32", "2020-07-01", "11.5", sha("r9")),
            ("visits", "010001", "OP_32", "2021-01-01", "11.0", sha("r9")),
            ("visits", "010001", "OP_32", "2022-01-01", "12.5", sha("vi1")),
            # The OP-32 row beside the exact OP_32 for 010001 is dropped; 010003's alias-only row takes OP_32.
            ("visits", "010003", "OP_32", "2022-01-01", "4.0", sha("vi1")),
            ("visits", "010001", "READM_30_HF", "2022-01-01", "20.1", sha("vi1")),
            ("visits", "010001", "READM_30_HF", "2021-01-01", "19.8", sha("e9")),
            ("visits", "010003", "OP_35_ED", "2022-01-01", "Not Available", sha("vi1")),
            ("visits", "010003", "OP_36", "2022-01-01", "7.0", sha("vi1")),
            ("visits", "010001", "OP_36", "2020-01-01", "9.9", sha("vi0")),
            ("deaths", "010001", "MORT_30_AMI", "2022-01-01", "12.3", sha("de1")),
            ("deaths", "010001", "MORT_30_PN", "2022-01-01", "15.1", sha("de1")),
            ("deaths", "010001", "PSI_90", "2022-01-01", "1.01", sha("de1")),
            # The renamed PSI rows beside the exact IDs of 010001 are dropped; 010003's alias-only rows take PSI_90 and PSI_13.
            ("deaths", "010003", "PSI_90", "2022-01-01", "1.10", sha("de1")),
            # A dated PSI_90_SAFETY beside an exact PSI_90 of an undated release enters as PSI_90: that exact row is held.
            ("deaths", "010003", "PSI_90", "2019-01-01", "0.80", sha("de1")),
            # An exact PSI_13 of a dated release is a window although an undated release holds the same hospital and window.
            ("deaths", "010003", "PSI_13", "2019-01-01", "3.50", sha("de1")),
            ("deaths", "010001", "PSI_13", "2022-01-01", "4.52", sha("de1")),
            ("deaths", "010003", "PSI_13", "2022-01-01", "4.10", sha("de1")),
            ("deaths", "010001", "PSI_08", "2021-01-01", "0.12", sha("g4a")),
            ("deaths", "010001", "PSI_08", "2024-01-01", "0.15", sha("g4b")),
            ("deaths", "010001", "PSI_09", "2021-01-01", "3.10", sha("g4a")),
            ("deaths", "010001", "PSI_09", "2024-01-01", "2.90", sha("g4b")),
            ("hrrp", "010001", "READM-30-HF-HRRP", "2020-07-01", "1.0123", sha("hr1")),
            ("hrrp", "010003", "READM-30-AMI-HRRP", "2020-07-01", "N/A", sha("hr1")),
        ]
    )
    # Each window keeps its published ID beside the reviewed one; numbers only for plain numbers.
    # The control mapping (C289 to C291, E038, E039) moved to the gold bridge (the gold bridge tests).
    checks["validation_matches_expected"] = base.get("validation") == sorted(
        [
            ("visits", "010001", "OP_32", "OP_32", "2020-07-01", "11.5"),
            ("visits", "010001", "OP_32", "OP_32", "2021-01-01", "11.0"),
            ("visits", "010001", "OP_32", "OP_32", "2022-01-01", "12.5"),
            ("visits", "010003", "OP_32", "OP-32", "2022-01-01", "4.0"),
            ("visits", "010001", "READM_30_HF", "READM_30_HF", "2022-01-01", "20.1"),
            ("visits", "010001", "READM_30_HF", "READM_30_HF", "2021-01-01", "19.8"),
            ("visits", "010003", "OP_35_ED", "OP_35_ED", "2022-01-01", ""),
            ("visits", "010003", "OP_36", "OP_36", "2022-01-01", "7.0"),
            ("visits", "010001", "OP_36", "OP_36", "2020-01-01", "9.9"),
            ("deaths", "010001", "MORT_30_AMI", "MORT_30_AMI", "2022-01-01", "12.3"),
            ("deaths", "010001", "MORT_30_PN", "MORT_30_PN", "2022-01-01", "15.1"),
            ("deaths", "010001", "PSI_90", "PSI_90", "2022-01-01", "1.01"),
            ("deaths", "010003", "PSI_90", "PSI_90_SAFETY", "2022-01-01", "1.1"),
            ("deaths", "010003", "PSI_90", "PSI_90_SAFETY", "2019-01-01", "0.8"),
            ("deaths", "010003", "PSI_13", "PSI_13", "2019-01-01", "3.5"),
            ("deaths", "010001", "PSI_13", "PSI_13", "2022-01-01", "4.52"),
            ("deaths", "010003", "PSI_13", "PSI_13_POST_SEPSIS", "2022-01-01", "4.1"),
            ("deaths", "010001", "PSI_08", "PSI_08", "2021-01-01", "0.12"),
            ("deaths", "010001", "PSI_08", "PSI_08", "2024-01-01", "0.15"),
            ("deaths", "010001", "PSI_09", "PSI_09", "2021-01-01", "3.1"),
            ("deaths", "010001", "PSI_09", "PSI_09", "2024-01-01", "2.9"),
            ("hrrp", "010001", "READM-30-HF-HRRP", "READM-30-HF-HRRP", "2020-07-01", "1.0123"),
            ("hrrp", "010003", "READM-30-AMI-HRRP", "READM-30-AMI-HRRP", "2020-07-01", ""),
        ]
    )
    checks["validation_aliases_match_expected"] = base.get("validation_aliases") == [
        ("010003", "OP_32", "OP-32"),
        ("010003", "PSI_13", "PSI_13_POST_SEPSIS"),
        ("010003", "PSI_90", "PSI_90_SAFETY"),
    ]
    # An aliased row takes the name of its reviewed ID and keeps the published name beside it, so PSI_90, PSI_13 and OP_32 each carry one name and
    # assert_multi_label_keys_have_rule needs no identity_splits row for them.
    checks["validation_alias_labels_match_expected"] = base.get("validation_labels") == sorted(
        [
            ("visits", "010001", "OP_32", "OP_32", "2020-07-01", "2022-06-30", "", ""),
            ("visits", "010001", "OP_32", "OP_32", "2021-01-01", "2021-12-31", "", ""),
            ("visits", "010001", "OP_32", "OP_32", "2022-01-01", "2022-12-31", OP_32_NAME, OP_32_NAME),
            ("visits", "010003", "OP_32", "OP-32", "2022-01-01", "2022-12-31", OP_32_NAME, OP_32_NAME),
            ("deaths", "010001", "PSI_13", "PSI_13", "2022-01-01", "2022-12-31", PSI_13_NAME, PSI_13_NAME),
            ("deaths", "010001", "PSI_90", "PSI_90", "2022-01-01", "2022-12-31", PSI_90_NAME, PSI_90_NAME),
            ("deaths", "010003", "PSI_13", "PSI_13", "2019-01-01", "2019-12-31", PSI_13_NAME, PSI_13_NAME),
            ("deaths", "010003", "PSI_13", "PSI_13_POST_SEPSIS", "2022-01-01", "2022-12-31", PSI_13_NAME, PSI_13_POST_SEPSIS_NAME),
            ("deaths", "010003", "PSI_90", "PSI_90_SAFETY", "2019-01-01", "2019-12-31", PSI_90_NAME, PSI_90_SAFETY_NAME),
            ("deaths", "010003", "PSI_90", "PSI_90_SAFETY", "2022-01-01", "2022-12-31", PSI_90_NAME, PSI_90_SAFETY_NAME),
        ]
    )
    # The two gold facts built from the alias models keep their gold contract: the published name stays in silver, so the built columns equal the
    # contract's and the contract still reads as the silver model less its silver-only columns.
    gold_contract = gold_checks.load_contract()
    gold_columns: dict[str, list[tuple[str, str]]] = {}
    for table, column, kind in base.get("gold_alias_facts") or []:
        gold_columns.setdefault(table, []).append((column, kind))
    alias_facts = [fact for fact in gold_contract.facts if fact.name in ("fct_complications_deaths_window", "fct_unplanned_visits_window")]
    checks["gold_alias_facts_match_contract"] = (
        len(alias_facts) == 2
        and gold_checks.contract_problems(gold_contract) == []
        and all(gold_checks.columns_match(fact, gold_columns.get(fact.name, [])) for fact in alias_facts)
    )
    checks["validation_holds_match_expected"] = base.get("validation_holds") == [
        ("cms_cc_complications_and_deaths_hospital", "010001", "MORT_30_HF", "repeated_in_file", "2"),
        # Two renamed rows for one hospital and window are held under the published ID. The rows of an undated release are row holds with no window
        # dates: one PSI_13 row, and the two PSI_90 rows of two windows counted together.
        ("cms_cc_complications_and_deaths_hospital", "010003", "PSI_13", "undated_release", "1"),
        ("cms_cc_complications_and_deaths_hospital", "010003", "PSI_13_POST_SEPSIS", "repeated_in_file", "2"),
        ("cms_cc_complications_and_deaths_hospital", "010003", "PSI_90", "undated_release", "2"),
        ("cms_cc_unplanned_hospital_visits_hospital", "", "", "no_key", "1"),
    ]
    # The key reconciliation: 14 dated keys, 12 windows and the two held windows (MORT_30_HF and the repeated PSI_13_POST_SEPSIS); the three undated rows (two
    # PSI_90 windows and a PSI_13 window that a dated row shares) equal their holds' row counts, so no hospital and ID disagrees.
    checks["validation_keys_reconcile_expected"] = base.get("validation_keys") == [
        ("cms_cc_complications_and_deaths_hospital", "14", "12", "2", "0", "3", "0"),
        ("cms_cc_hospital_readmissions_reduction_program_hospital", "2", "2", "0", "0", "0", "0"),
        ("cms_cc_unplanned_hospital_visits_hospital", "9", "9", "0", "0", "0", "0"),
    ]
    # A partial hold (one of the two staged undated PSI_90 rows of 010003) is reported as one mismatched hospital and ID, and the real check's predicate
    # fails for that table while the other tables still reconcile.
    partial = base.get("validation_keys_partial_hold") or []
    checks["validation_keys_partial_hold_fails"] = (
        PARTIAL_HOLD_KEYS_SQL != D1_KEYS_SQL
        and [row[6] for row in partial] == ["1", "0", "0"]
        and [keys_reconcile(row[1], row[2], row[3], row[4], row[6]) for row in partial] == [False, True, True]
    )
    return checks


def program_checks(base: dict[str, Any]) -> dict[str, bool]:
    """Compare the base fixture's HAC and value-based purchasing program-year models with their expected rows."""
    checks: dict[str, bool] = {}
    # The revised FY 2021 file wins for 010001, the original keeps 010003; the older TPS files get
    # their reviewed years; Yes/No typed; PSI-90 from either column name; the repeated FY 2024 hospital and the malformed ID are
    # held; the 5-digit TPS ID is padded.
    checks["program_years_match_expected"] = base.get("program_years") == sorted(
        [
            ("hac", "010001", "2023", "4.0", "false", "", sha("ha_al5")),
            ("hac", "010001", "2021", "5.7", "false", "", sha("ha2")),
            ("hac", "010003", "2021", "N/A", "", "", sha("ha1")),
            ("hac", "010001", "2024", "6.1", "true", "1.02", sha("ha3")),
            ("vbp", "010001", "2019", "38.0", "", "", sha("tp0")),
            ("vbp", "010001", "2020", "24.083333333333(23)", "", "", sha("tp9")),
            ("vbp", "010001", "2025", "23.5", "", "", sha("tp1")),
            ("vbp", "010003", "2025", "Not Available", "", "", sha("tp1")),
            ("vbp", "010005", "2019", "30.0", "", "", sha("tp0")),
            ("vbp", "010005", "2025", "41.25", "", "", sha("tp1")),
            ("vbp", "010007", "2025", "Too Few to Report", "", "", sha("tp1")),
        ]
    )
    # Every domain score is kept as published; clinical care and clinical outcomes stay apart.
    checks["vbp_domains_match_expected"] = base.get("vbp_domains") == [
        ("010001", "2019", "", "", "", ""),
        ("010001", "2020", "", "", "", ""),
        ("010001", "2025", "", "12", "5.25", ""),
        ("010003", "2025", "", "", "", ""),
        ("010005", "2019", "8", "", "", ""),
        ("010005", "2025", "8.5", "-14", ".5", "3.25"),
        ("010007", "2025", "Not Available", "", "", "N/A"),
    ]
    # Every score keeps its text; the reviewed odd value and tokens give no number. The control mapping
    # (C285 to C288) moved to the gold bridge.
    checks["program_values_match_expected"] = base.get("program_values") == sorted(
        [
            ("hac", "010001", "2021", "total_hac_score", "5.7", "5.7"),
            ("hac", "010001", "2023", "total_hac_score", "4.0", "4.0"),
            ("hac", "010001", "2024", "total_hac_score", "6.1", "6.1"),
            ("hac", "010003", "2021", "total_hac_score", "N/A", ""),
            ("vbp", "010001", "2019", "total_performance_score", "38.0", "38.0"),
            ("vbp", "010001", "2020", "total_performance_score", "24.083333333333(23)", ""),
            ("vbp", "010001", "2025", "total_performance_score", "23.5", "23.5"),
            ("vbp", "010001", "2025", "unweighted_normalized_safety_domain_score", "10", "10.0"),
            ("vbp", "010001", "2025", "weighted_safety_domain_score", "2.5", "2.5"),
            ("vbp", "010003", "2025", "total_performance_score", "Not Available", ""),
            ("vbp", "010005", "2019", "total_performance_score", "30.0", "30.0"),
            ("vbp", "010005", "2025", "total_performance_score", "41.25", "41.25"),
            ("vbp", "010005", "2025", "unweighted_normalized_safety_domain_score", "10.25", "10.25"),
            ("vbp", "010005", "2025", "weighted_safety_domain_score", "2.5E-1", "0.25"),
            ("vbp", "010007", "2025", "total_performance_score", "Too Few to Report", ""),
        ]
    )
    checks["program_holds_match_expected"] = base.get("program_holds") == [
        ("cms_cc_hac_reduction_program_hospital", "", "", "no_key", "1"),
        ("cms_cc_hac_reduction_program_hospital", "010005", "2024", "repeated_in_file", "2"),
    ]
    return checks


def refuses_condition(action: Any, fragment: str) -> bool:
    """Return whether the action raises the condition map's error with the fragment in its message."""
    try:
        action()
    except mmd_conditions.ConditionError as error:
        return fragment in str(error)
    return False


# Owner releases ow0, ow1, ow2 and o1 with five more owners of enrollment O20000000009: 0042633786 lost its
# leading zeros in ow1; 7777777771 is missing from ow1 with equal terms; 7777777772 is missing from ow1 and its share
# changes on return; 7777777773 is missing from ow1 and ow2; 7777777774 is held in ow1 (two different shares).
OWNER_BRIDGE_ROWS = {
    "ow0": (
        owner("O20000000009", "0042633786", "34", percentage_ownership="10"),
        owner("O20000000009", "7777777771", "34", percentage_ownership="20"),
        owner("O20000000009", "7777777772", "34", percentage_ownership="30"),
        owner("O20000000009", "7777777773", "34", percentage_ownership="40"),
        owner("O20000000009", "7777777774", "34", percentage_ownership="50"),
    ),
    "ow1": (
        owner("O20000000009", "42633786", "34", percentage_ownership="10"),
        owner("O20000000009", "7777777774", "34", percentage_ownership="50"),
        owner("O20000000009", "7777777774", "34", percentage_ownership="51"),
    ),
    "ow2": (
        owner("O20000000009", "0042633786", "34", percentage_ownership="10", private_equity_company_owner="", reit_owner=""),
        owner("O20000000009", "7777777771", "34", percentage_ownership="20", private_equity_company_owner="", reit_owner=""),
        owner("O20000000009", "7777777772", "34", percentage_ownership="35", private_equity_company_owner="", reit_owner=""),
        owner("O20000000009", "7777777774", "34", percentage_ownership="50", private_equity_company_owner="", reit_owner=""),
    ),
    "o1": (owner("O20000000009", "7777777773", "34", percentage_ownership="40"),),
}
OWNER_BRIDGE = tuple(
    replace(item, rows=item.rows + len(OWNER_BRIDGE_ROWS[item.key]), records=item.records + OWNER_BRIDGE_ROWS[item.key])
    if item.table == "cms_hospital_owners" and item.key in OWNER_BRIDGE_ROWS
    else item
    for item in BASE
)


FixtureResults = dict[str, tuple[int, dict[str, str]] | BaseException]


def _fixture_jobs() -> list[tuple[str, tuple[Stored, ...], frozenset[str]]]:
    jobs: list[tuple[str, tuple[Stored, ...], frozenset[str]]] = [
        ("base", BASE, frozenset()),
        ("base_again", BASE, frozenset()),
        ("reversed_order", tuple(reversed(BASE)), frozenset()),
        ("owner_bridge", OWNER_BRIDGE, frozenset()),
        ("county_code_reused_in_latest_list", COUNTY_CODE_REUSED, frozenset()),
        (STATE_UNREPORTED_CASE, STATE_UNREPORTED, frozenset()),
        (STATE_DEMONSTRATION_KEY_CASE, (*BASE, *IL_DEMONSTRATION_ON_REAL_KEY), frozenset()),
    ]
    jobs += [(case, objects, unlabelled) for case, (_test, objects, unlabelled) in FAILING.items()]
    jobs += [(case, objects, frozenset()) for case, (objects, _sql, _view) in BRONZE_SHAPES.items()]
    jobs += [(case, BASE, frozenset()) for case in GLOBAL_CHECKS]
    jobs += [(case, BASE, frozenset()) for case in COPY_COUNT_REFUSALS]
    jobs += [(COUNT_OFF_BY_ONE, BASE, frozenset()), (UNLABELLED[0], BASE, UNLABELLED[2])]
    return jobs


EXPECTED_POS_SNAPSHOTS = [
    (
        "010001",
        "2018-12-31",
        "AL",
        "01073",
        "01360",
        "01",
        "04",
        "00",
        "true",
        "250",
        "240",
        "100.5",
        "true",
        "false",
        "1",
        "1966-07-01",
        "",
        "35233",
        "true",
        "false",
        "false",
        "false",
    ),
    (
        "010001",
        "2019-03-31",
        "AL",
        "01073",
        "",
        "01",
        "",
        "00",
        "true",
        "255",
        "",
        "101.0",
        "true",
        "false",
        "",
        "",
        "",
        "",
        "true",
        "false",
        "false",
        "false",
    ),
    ("010001", "2020-12-31", "AL", "01073", "", "01", "", "00", "true", "260", "", "", "", "", "", "", "", "", "true", "false", "false", "false"),
    ("010002", "2018-12-31", "DC", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "20001", "true", "false", "false", "false"),
    ("010002", "2019-03-31", "AL", "", "", "", "", "01", "false", "50", "", "", "", "", "", "", "2019-01-15", "", "true", "false", "false", "false"),
    ("010005", "2020-12-31", "AL", "01089", "", "01", "", "00", "true", "120", "", "", "", "", "", "", "", "", "true", "false", "false", "false"),
    ("010006", "2020-12-31", "AL", "01089", "", "01", "", "00", "true", "80", "", "", "", "", "", "", "", "", "true", "false", "false", "false"),
    ("01001F", "2018-12-31", "AL", "01001", "", "", "10", "00", "true", "100", "", "", "", "", "", "", "", "", "true", "false", "false", "true"),
    ("01001F", "2020-12-31", "AL", "01001", "", "", "", "00", "true", "100", "", "", "", "", "", "", "", "", "true", "false", "false", "true"),
    ("010021", "2018-12-31", "AL", "01001", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "36003", "true", "false", "false", "false"),
    ("010022", "2020-12-31", "AL", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "35005", "true", "false", "false", "false"),
    ("010023", "2019-03-31", "AL", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "36003", "true", "false", "false", "false"),
    ("010024", "2018-12-31", "AL", "01001", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "36003", "true", "false", "false", "false"),
    ("010025", "2018-12-31", "AL", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "36005", "true", "false", "false", "false"),
    ("011301", "2018-12-31", "AL", "01003", "", "11", "", "00", "true", "25", "", "", "", "", "", "", "", "", "true", "false", "true", "false"),
    ("011301", "2020-12-31", "AL", "01003", "", "11", "", "00", "true", "25", "", "", "", "", "", "", "", "", "true", "false", "true", "false"),
    ("070001", "2018-12-31", "CT", "09001", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "", "true", "true", "false", "false"),
    ("070001", "2020-12-31", "CT", "09001", "", "01", "", "00", "true", "300", "", "", "", "", "", "", "", "06001", "true", "true", "false", "false"),
    ("070021", "2018-12-31", "CT", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "06002", "true", "true", "false", "false"),
    ("210001", "2020-12-31", "MD", "24005", "", "01", "", "00", "true", "200", "", "", "", "", "", "", "", "", "true", "false", "false", "false"),
    ("990001", "2018-12-31", "CN", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "", "false", "false", "false", "false"),
    ("990001", "2020-12-31", "CN", "", "", "", "", "00", "true", "", "", "", "", "", "", "", "", "35004", "false", "false", "false", "false"),
]


EXPECTED_IMPACT_VALUES = [
    ("2009", "unspecified", "", "010001", "average_daily_census", "242", "242.0"),
    ("2009", "unspecified", "", "010001", "beds", "370", "370.0"),
    ("2009", "unspecified", "", "010001", "capital_ime_factor", "0.028", "0.028"),
    ("2009", "unspecified", "", "010001", "dsh_patient_percentage", "0.1274", "0.1274"),
    ("2009", "unspecified", "", "010001", "geographic_labor_market_area", "20020", ""),
    ("2009", "unspecified", "", "010001", "medicare_bills", "10216", "10216.0"),
    ("2009", "unspecified", "", "010001", "medicare_percentage", "27.3%", "0.273"),
    ("2009", "unspecified", "", "010001", "operating_ime_factor", "0.05944", "0.05944"),
    ("2009", "unspecified", "", "010001", "resident_to_bed_ratio", "0.28515", "0.28515"),
    ("2009", "unspecified", "", "010001", "urgeo", "OURBAN", ""),
    ("2015", "correction+final", "impact_puf15", "010001", "beds", "50", "50.0"),
    ("2015", "correction+final", "impact_puf15", "010001", "medicare_bills", "500", "500.0"),
    ("2015", "correction+final", "impact_puf15", "010001", "wage_index", "0.75", "0.75"),
    ("2015", "correction+final", "impact_puf15-Sept CN", "010001", "beds", "50", "50.0"),
    ("2015", "correction+final", "impact_puf15-Sept CN", "010001", "medicare_bills", "510", "510.0"),
    ("2015", "correction+final", "impact_puf15-Sept CN", "010001", "wage_index", "0.76", "0.76"),
    ("2025", "final", "", "010010", "beds", "20", "20.0"),
    ("2026", "final", "", "010001", "average_daily_census", "300", "300.0"),
    ("2026", "final", "", "010001", "beds", "400", "400.0"),
    ("2026", "final", "", "010001", "capital_ime_factor", "0.05731", "0.05731"),
    ("2026", "final", "", "010001", "dsh_patient_percentage", "0.2752", "0.2752"),
    ("2026", "final", "", "010001", "geographic_labor_market_area", "20020", ""),
    ("2026", "final", "", "010001", "medicaid_percentage", "0.013", "0.013"),
    ("2026", "final", "", "010001", "medicare_bills", "3952", "3952.0"),
    ("2026", "final", "", "010001", "medicare_percentage", "0.187", "0.187"),
    ("2026", "final", "", "010001", "operating_ime_factor", "0.0298", "0.0298"),
    ("2026", "final", "", "010001", "resident_to_bed_ratio", "0.0655", "0.0655"),
    ("2026", "final", "", "010001", "urgeo", "OURBAN", ""),
    ("2026", "final", "", "010001", "wage_index", "0.9049", "0.9049"),
    ("2026", "final", "", "010005", "average_daily_census", ".", ""),
    ("2026", "final", "", "010005", "beds", "100", "100.0"),
    ("2026", "final", "", "010005", "capital_ime_factor", "0", "0.0"),
    ("2026", "final", "", "010005", "dsh_patient_percentage", ".", ""),
    ("2026", "final", "", "010005", "geographic_labor_market_area", "01", ""),
    ("2026", "final", "", "010005", "medicaid_percentage", "0.02", "0.02"),
    ("2026", "final", "", "010005", "medicare_bills", "1200", "1200.0"),
    ("2026", "final", "", "010005", "medicare_percentage", "", ""),
    ("2026", "final", "", "010005", "operating_ime_factor", "0", "0.0"),
    ("2026", "final", "", "010005", "resident_to_bed_ratio", "", ""),
    ("2026", "final", "", "010005", "urgeo", "RURAL", ""),
    ("2026", "final", "", "010005", "wage_index", "0.8", "0.8"),
]


EXPECTED_HCAI_UTIL = [
    (
        "106000001",
        "responded",
        "2023-01-01",
        "2023-12-31",
        "01/01/2023",
        "12/31/2023",
        "2023",
        "06001",
        "name_match",
        "94501",
        "250.0",
        "91250.0",
        "12000.0",
        "4.5",
        '{"emer_dept_hr_diversion_tot":"#DIV/0!"}',
        "050001",
        "reviewed_match",
        "false",
    ),
    (
        "106000001",
        "responded",
        "2024-01-01",
        "2024-06-30",
        "20240101",
        "20240630",
        "2024",
        "06001",
        "name_match",
        "",
        "240.0",
        "",
        "",
        "",
        "{}",
        "050001",
        "reviewed_match",
        "true",
    ),
    (
        "106000002",
        "responded",
        "2023-01-01",
        "2023-12-31",
        "44927",
        "45291",
        "2023",
        "06037",
        "name_match",
        "",
        "",
        "",
        "",
        "",
        '{"tot_lic_beds":"N/A"}',
        "",
        "",
        "true",
    ),
    (
        "106000004",
        "nonresponse",
        "2023-01-01",
        "2023-12-31",
        "01/01/2023",
        "12/31/2023",
        "2023",
        "06001",
        "name_match",
        "",
        "",
        "",
        "",
        "",
        "{}",
        "",
        "",
        "true",
    ),
    ("106000010", "responded", "2099-12-31", "2099-12-31", "73050", "73050.5", "2099", "06001", "name_match", "", "", "", "", "", "{}", "", "", "true"),
    (
        "106000012",
        "responded",
        "2023-01-01",
        "2023-12-31",
        "01/01/2023",
        "12/31/2023",
        "2023",
        "06001",
        "name_match",
        "",
        "7.0",
        "",
        "",
        "",
        "{}",
        "",
        "",
        "true",
    ),
]


def _copy_checks(base: dict[str, Any], want: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["copies_match_expected"] = [tuple(row) for row in want["copies"]] == base.get("copies")
    checks["files_match_expected"] = [tuple(row) for row in want["files"]] == base.get("files")
    checks["view_rows_match_distinct_files"] = want["rows"] == base.get("rows")
    checks["twins_match_expected"] = base.get("twins") == sorted(
        [
            (HELD_FIRST, sha("n2"), "tab", "agree", HELD_FIRST),
            (sha("d1"), sha("d2"), "tab", "agree", sha("d1")),
            (sha("d4"), sha("d5"), "fixed_width", "not_compared", sha("d5")),
            (sha("e1"), sha("e2"), "comma", "differ", ""),
            (sha("g1"), sha("g2"), "tab", "agree", sha("g1")),
            (sha("h1"), sha("h2"), "tab", "agree", sha("h1")),
            (sha("j1"), sha("j2"), "fixed_width", "not_compared", sha("j2")),
            (sha("k1"), sha("k2"), "tab", "agree", sha("k1")),
            (sha("l1"), sha("l2"), "tab", "agree", sha("l1")),
            (sha("p1"), sha("p2"), "tab", "agree", sha("p1")),
        ]
    )
    return checks


def _selection_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["selection_matches_expected"] = base.get("selection") == sorted(
        [
            (HELD_FIRST, "true", "true", "false", "false"),
            (HELD_SECOND, "true", "true", "false", "false"),
            (sha("d2"), "false", "false", "true", "false"),
            (sha("d4"), "false", "false", "true", "false"),
            (sha("e1"), "false", "false", "true", "false"),
            (sha("e2"), "false", "false", "true", "false"),
            (sha("g2"), "false", "false", "true", "false"),
            (sha("h2"), "false", "false", "true", "false"),
            (sha("j1"), "false", "false", "true", "false"),
            (sha("k2"), "false", "false", "true", "false"),
            (sha("l2"), "false", "false", "true", "false"),
            (sha("n2"), "false", "false", "true", "false"),
            (sha("p2"), "false", "false", "true", "false"),
        ]
    )
    checks["sheets_match_expected"] = base.get("sheets") == sorted(
        [
            (sha("d2"), "Data", "covered", sha("d1"), "false"),
            (sha("d2"), "Variable Descriptions", "kept", "", "true"),
            (sha("e2"), "Sheet1", "twin_differs", "", "false"),
            (sha("g2"), "Data", "covered", sha("g1"), "false"),
            (sha("h2"), "Sheet1", "covered", sha("h1"), "false"),
            (sha("k2"), "Data", "covered", sha("k1"), "false"),
            (sha("k2"), "Variable Descriptions", "kept", "", "true"),
            (sha("l2"), "CN 2024", "kept", "", "true"),
            (sha("l2"), "FR 2024", "covered", sha("l1"), "false"),
            (sha("n2"), "FY19 NPRM", "kept", "", "true"),
            (sha("n2"), "Variable Descriptions", "kept", "", "true"),
            (sha("p2"), "AHW Data", "covered", sha("p3"), "false"),
            (sha("p2"), "S-3 Data", "covered", sha("p1"), "false"),
        ]
    )
    return checks


def _pair_refusal_checks() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    stored = generator_objects(BASE)
    checks["generator_refuses_file_in_two_pairs"] = refuses(
        lambda: ipps_file_labels.twins(stored, (*FIXTURE_RENAMED, (sha("d4"), sha("d2")))), "two twin pairs"
    )
    checks["generator_refuses_pair_across_captures"] = refuses(lambda: ipps_file_labels.twins(stored, ((sha("k1"), sha("j2")),)), "one capture")
    return checks


def _hai_window_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["hai_windows_match_expected"] = base.get("windows") == sorted(
        [
            ("hospital", "010001", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.4", sha("a6")),
            ("hospital", "010005", "HAI_1_SIR", "2019-01-01", "2019-12-31", "0.6", sha("a6")),
            ("hospital", "010006", "HAI_1_SIR", "2018-01-01", "2018-12-31", "0.6", sha("a6")),
            ("hospital", "010005", "HAI_1_SIR", "2020-04-01", "2021-03-31", "0.7", sha("a6")),
            ("hospital", "010005", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.6", sha("a6")),
            ("hospital", "010009", "HAI_1_SIR", "2021-01-01", "2021-12-31", "1.1", sha("a6")),
            ("hospital", "011301", "HAI_1_SIR", "2020-01-01", "2020-12-31", "0.5", sha("a6")),
            ("hospital", "011301", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.5", sha("a6")),
            ("hospital", "01001F", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.3", sha("a6")),
            ("hospital", "070001", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.9", sha("a6")),
            ("hospital", "990001", "HAI_1_SIR", "2021-01-01", "2021-12-31", "1.0", sha("a6")),
            ("hospital", "990001", "HAI_3_SIR", "2021-01-01", "2021-12-31", "0.5", min(sha("a9"), sha("b9"))),
            ("hospital", "010007", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.2", sha("a9")),
            *(("hospital", line.split("|")[0], line.split("|")[1], "2021-01-01", "2021-12-31", line.split("|")[4], sha("a7")) for line in HAI_OUTCOME),
            ("hospital", "210001", "HAI_2_SIR", "2021-01-01", "2021-12-31", "0.75", sha("c7")),
            ("hospital", "210001", "HAI_3_SIR", "2021-01-01", "2021-12-31", "0.85", sha("c3")),
            ("hospital", "210001", "HAI_5_SIR", "2021-01-01", "2021-12-31", "0.7", sha("a8")),
            ("hospital", "210001", "HAI_1_SIR", "2021-01-01", "2021-12-31", "0.8", sha("a6")),
            ("hospital", "010001", "HAI_1_SIR", "2019-01-01", "2019-12-31", "0.6", sha("a2")),
            ("hospital", "010001", "HAI_1_SIR", "2025-01-01", "2025-12-31", "1.2", sha("a3")),
            ("hospital", "010001", "HAI_2_SIR", "2019-01-01", "2019-12-31", "0.7", sha("a1")),
            ("hospital", "010002", "HAI_1_SIR", "2019-01-01", "2019-12-31", "0.9", sha("a1")),
            ("hospital", "01000F", "HAI_1_SIR", "2025-01-01", "2025-12-31", "0.3", sha("a3")),
            ("national", "US", "HAI_1_SIR", "2019-01-01", "2019-12-31", "1.0", sha("b2")),
            ("state", "AL", "HAI_1_SIR", "2019-01-01", "2019-12-31", "0.8", sha("b1")),
            ("state", "AL", "HAI_2_SIR", "2019-01-01", "2019-12-31", "0.9", sha("b1")),
        ]
    )
    # The two SIRs that a new file repeats keep a file first published before the last 2015-baseline review, whichever file has the lower digest.
    checks["hai_first_publication_kept"] = base.get("hai_first_published") == [
        ("HAI_1_SIR", "2022-06-01"),
        ("HAI_2_SIR", "2025-11-26"),
        ("HAI_3_SIR", "2025-11-26"),
        ("HAI_5_SIR", "2026-09-01"),
    ]
    checks["hai_holds_match_expected"] = base.get("holds") == [
        # The notes file and the ID 01-007, which is no hospital ID.
        ("cms_hai_hospital", "", "", "no_key", "2"),
        ("cms_hai_hospital", "010003", "HAI_1_SIR", "same_date_conflict", "2"),
        ("cms_hai_hospital", "010004", "HAI_1_SIR", "unparsed_date", "1"),
        ("cms_hai_hospital", "990001", "HAI_4_SIR", "same_date_conflict", "2"),
        ("cms_hai_hospital", "990001", "HAI_6_SIR", "same_date_conflict", "2"),
    ]
    return checks


def _hospital_snapshot_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["pos_snapshots_match_expected"] = base.get("pos") == EXPECTED_POS_SNAPSHOTS
    checks["cmi_rows_match_expected"] = base.get("cmi_rows") == sorted(
        [
            (sha("q1"), "2020", "2018", "final", "010001", "1.9186", "7072.0", "13568.39", "", "true"),
            (sha("q1"), "2020", "2018", "final", "010005", "1.381", "3140.0", "4336.49", "", "true"),
            (sha("q2"), "2020", "2018", "proposed", "010001", "1.9188", "7042.0", "13511.8844", "", "false"),
            (sha("q2"), "2020", "2018", "proposed", "010007", "1.2", "1000.0", "1200.0", "", "false"),
            (sha("q3"), "2025", "2023", "correction", "010001", "2.0542", "4209.0", "8646.1878", "", "true"),
            (sha("q4"), "2025", "2023", "final", "010001", "2.054", "4209.0", "8645.29", "", "true"),
            (sha("q4"), "2025", "2023", "final", "010005", "1.5456", "1479.0", "2285.89", "", "true"),
            (sha("q5"), "2007", "", "final", "010001", "1.4972", "10147.0", "15192.4568", "1.4815", "true"),
            (sha("q6"), "2021", "", "final", "010001", "1.690319553", "8178.0", "13823.4333", "1.673542371", "true"),
            (sha("q6"), "2021", "", "final", "010005", "1.267981138", "2232.0", "2830.1339", "1.260570928", "true"),
            (sha("q6"), "2021", "", "final", "010006", "1.6", "5000.0", "8000.0", "1.59596", "true"),
            (sha("q7"), "2021", "2019", "final", "010001", "1.9837", "6752.0", "13394.11", "", "true"),
            (sha("q7"), "2021", "2019", "final", "010006", "1.6", "5000.0", "8000.0", "", "true"),
            (sha("q8"), "2027", "2025", "final", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (sha("r1"), "2011", "", "unspecified", "010001", "1.751124", "7913.0", "13856.646", "", "false"),
            (sha("s1"), "2023", "2020", "proposed", "010001", "2.0352", "4818.0", "9805.71", "", "true"),
            (sha("s1"), "2023", "2020", "proposed", "010005", "1.6864", "1950.0", "3288.4", "", "true"),
            (sha("s1"), "2023", "2020", "proposed", "010005", "1.7", "2000.0", "3400.0", "", "true"),
            (sha("s1"), "2023", "2020", "proposed", "010009", "1.2", "500.0", "600.0", "", "true"),
            (sha("s1"), "2023", "2020", "proposed", "070001", "1.5", "1000.0", "1500.0", "", "true"),
            (sha("s1"), "2023", "2020", "proposed", "210001", "1.8", "1000.0", "1800.0", "", "true"),
            (sha("s2"), "2023", "2021", "final", "010001", "2.0375", "4837.0", "9855.42", "", "true"),
            (sha("s3"), "2022", "2019", "final", "010001", "1.9837", "6752.0", "13394.11", "", "true"),
            (sha("s3"), "2022", "2019", "final", "010006", "1.7", "5000.0", "8500.0", "", "true"),
            (sha("t1_cn_text"), "2027", "2025", "correction", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (sha("t1_cn_text"), "2027", "2025", "correction", "010005", "1.5", "1000.0", "1500.0", "", "true"),
            (sha("t1_cn_text"), "2027", "2025", "correction", "010006", "1.7", "2000.0", "3400.0", "", "true"),
            (COMBINED_WORKBOOK, "2027", "2025", "correction", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (COMBINED_WORKBOOK, "2027", "2025", "correction", "010005", "1.5", "1000.0", "1500.0", "", "true"),
            (COMBINED_WORKBOOK, "2027", "2025", "correction", "010006", "1.7", "2000.0", "3400.0", "", "true"),
            (COMBINED_WORKBOOK, "2027", "2025", "final", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (COMBINED_WORKBOOK, "2027", "2025", "final", "010005", "1.4", "1000.0", "1400.0", "", "true"),
            (COMBINED_WORKBOOK, "2026", "2025", "proposed", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (COMBINED_WORKBOOK, "2026", "2025", "proposed", "010001", "1.8688", "4524.0", "8454.4376", "", "true"),
            (COMBINED_WORKBOOK, "2026", "2025", "proposed", "010005", "1.4", "1000.0", "1400.0", "", "true"),
            (COMBINED_WORKBOOK, "2026", "2025", "proposed", "010005", "1.5", "1000.0", "1500.0", "", "true"),
            (COMBINED_WORKBOOK, "2026", "2025", "proposed", "010006", "1.7", "2000.0", "3400.0", "", "true"),
            (OTHER_COMBINED_WORKBOOK, "2026", "2024", "proposed", "010001", "1.6", "1000.0", "1600.0", "", "true"),
        ]
    )
    checks["cmi_keys_name_the_stage_of_their_row"] = base.get("cmi_keys_off") == [("0",)]
    checks["combined_workbook_and_its_correction_text_are_selected"] = base.get("cmi_capture") == [
        ("t1", "", "true", "", ""),
        ("t2", CN_SHEET, "true", "file_selected", "true"),
        ("t2", FR_SHEET, "true", "file_selected", "true"),
    ]
    return checks


def _owner_bridge_checks(results: FixtureResults, base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    code, statuses = built(results, "owner_bridge")
    bridged = model_outputs("owner_bridge")
    checks["owner_ids_padded"] = code == 0 and bridged.get("owner_padded") == [("0042633786", "2022-11-30")]
    checks["base_owner_ids_not_padded"] = base.get("owner_padded") == []
    return checks


def _care_compare_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["timely_windows_match_expected"] = base.get("timely") == sorted(
        [
            ("010001", "EDV", "2020-01-01", "2020-12-31", "Low", "", sha("z6")),
            ("010001", "ED_1b", "2018-01-01", "2018-12-31", "270", "", sha("g4c")),
            ("010001", "ED_1b", "2020-01-01", "2020-12-31", "265", "", sha("g4d")),
            ("010001", "HCP_COVID_19", "2021-01-01", "2021-12-31", "81", "", sha("g4c")),
            ("010001", "HCP_COVID_19", "2024-01-01", "2024-12-31", "76", "", sha("g4d")),
            ("010001", "OP_18b", "2018-01-01", "2018-12-31", "130", "", sha("z6")),
            ("010001", "OP_18b", "2020-01-01", "2020-12-31", "145", "", sha("z6")),
            ("010001", "OP_18b", "2022-01-01", "2022-12-31", "152", "310", sha("w2")),
            ("010002", "EDV", "2022-01-01", "2022-12-31", "high", "", sha("w1")),
            ("010005", "EDV", "2020-01-01", "2020-12-31", "Low", "", min(sha("z6"), sha("z7"))),
            ("010007", "OP_18b", "2020-01-01", "2020-12-31", "99", "", sha("z6")),
        ]
    )
    checks["maternal_windows_match_expected"] = base.get("maternal") == sorted(
        [
            ("010001", "PC_02", "2023-01-01", "2023-12-31", "30", "100", sha("w4")),
            ("010007", "PC_02", "2023-01-01", "2023-12-31", "31", "50", sha("w4")),
            ("010001", "SM_7", "2023-01-01", "2023-12-31", "Yes", "", sha("w4")),
        ]
    )
    checks["hcahps_windows_match_expected"] = base.get("hcahps") == sorted(
        [
            ("010001", "H_COMP_1_A_P", "2022-01-01", "2022-12-31", "80", "507", "21", "", sha("w5")),
            ("010001", "H_STAR_RATING", "2022-01-01", "2022-12-31", "Not Applicable", "507", "21", "4", sha("w5")),
            ("010007", "H_COMP_1_A_P", "2022-01-01", "2022-12-31", "70", "", "", "", sha("w5")),
        ]
    )
    checks["cc_holds_match_expected"] = base.get("cc_holds") == [
        ("cms_cc_timely_and_effective_care_hospital", "010001", "SEP_1", "same_date_conflict", "2"),
        ("cms_cc_timely_and_effective_care_hospital", "010003", "SEP_1", "unparsed_date", "1"),
        ("cms_cc_timely_and_effective_care_hospital", "010005", "OP_18b", "same_date_conflict", "2"),
        ("cms_cc_timely_and_effective_care_hospital", "010005", "SEP_1", "same_date_conflict", "2"),
    ]
    return checks


def _hospital_release_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["hgi_releases_match_expected"] = base.get("hgi") == sorted(
        [
            ("010001", "2020-07-01", "1", "Acute Care Hospitals", "", "2", "2", "", sha("z8")),
            ("010001", "2024-01-31", "2", "Acute Care Hospitals", "true", "3", "3", "", sha("u5")),
            ("010001", "2024-01-31", "2", "Acute Care Hospitals", "true", "4", "4", "", sha("u1")),
            ("010005", "2020-10-01", "2", "Acute Care Hospitals", "", "3", "3", "", sha("z9")),
            ("010005", "2020-10-01", "2", "Acute Care Hospitals", "", "5", "5", "", sha("r6")),
            ("010005", "2024-01-31", "2", "Critical Access Hospitals", "false", "", "Not Available", "16", sha("u1")),
        ]
    )
    checks["cost_reports_match_expected"] = base.get("cost_reports") == [
        ("090001", "010001", "2022", "2022", "2021-10-01", "2022-09-30", "365", "true", "1", "", "", "", "", ""),
        ("090002", "010005", "2022", "2022", "2021-11-15", "2022-11-14", "365", "true", "1", "", "", "", "", ""),
        ("100001", "010001", "2023", "2023", "2022-10-01", "2023-09-30", "365", "true", "2", "35233", "urban", "250.0", "0.25", "-10.0"),
        ("100002", "010002", "2023", "2023", "2023-01-01", "2023-06-30", "181", "false", "1", "35233", "rural", "0.0", "", ""),
        ("100003", "010001", "2023", "2023", "2023-07-01", "2023-09-30", "92", "false", "2", "", "", "", "", ""),
    ]
    return checks


def _medicare_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["impact_values_match_expected"] = base.get("impact_values") == EXPECTED_IMPACT_VALUES
    checks["impact_holds_match_expected"] = base.get("impact_holds") == [("2025", "", "010009", "repeated_in_file", "2")]
    checks["mup_providers_match_expected"] = base.get("mup_providers") == [
        ("2023", "2025", "010001", "1000.0", "1500.0", "", "0.4"),
        ("2023", "2025", "010005", "", "12.0", "", ""),
        ("2024", "2026", "010001", "900.0", "1350.0", "", ""),
    ]
    checks["mup_drg_match_expected"] = base.get("mup_drg") == [
        ("2022", "010001", "068", "14.0"),
        ("2023", "010001", "470", "100.0"),
        ("2023", "010001", "871", "60.0"),
        ("2023", "010001", "872", "30.0"),
        ("2023", "010005", "871", "12.0"),
        ("2024", "010001", "068", "11.0"),
    ]
    return checks


def _enrollment_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["owners_match_expected"] = base.get("owners") == sorted(
        [
            (sha("o2"), "2022-11-30", "O20000000002", "5555555555", "43", "2019-11-30", "", "false", "", "", "", "true"),
            (sha("o2"), "2022-11-30", "O20000000002", "9876543210", "34", "2020-03-07", "100.0", "false", "", "", "", "true"),
            (sha("o3"), "2025-04-30", "O20000000002", "1111111111", "35", "2025-04-15", "37.5", "true", "false", "false", "", ""),
            (sha("o3"), "2025-04-30", "O20000000002", "5555555555", "43", "", "", "true", "", "", "", ""),
            (sha("o3"), "2025-04-30", "O20000000002", "9876543210", "34", "2020-03-07", "62.5", "true", "true", "false", "true", "true"),
            (sha("r8"), "2020-07-31", "O20000000001", "1111111111", "34", "", "60.0", "true", "true", "false", "", ""),
            (sha("r8"), "2020-07-31", "O20000000001", "2222222222", "43", "", "", "true", "false", "true", "", ""),
            (sha("u3"), "2025-05-31", "O20000000001", "", "", "", "", "true", "false", "", "", ""),
        ]
    )
    checks["enrollments_match_expected"] = base.get("enrollments") == sorted(
        [
            (sha("u2"), "2024-01-31", "O20000000001", "010001", "010001", "", "", "", ""),
            (sha("v1"), "2022-11-30", "O20000000002", "013025", "13025", "P", "1990-01-05", "true", "false"),
            (sha("v1"), "2022-11-30", "O20000000003", "01T001", "01T001", "", "", "false", ""),
            (sha("v1"), "2022-11-30", "O20000000010", "010001", "01000101", "", "", "", ""),
            (sha("v1"), "2022-11-30", "O20000000011", "010001", "1000101", "", "", "", ""),
            (sha("v1"), "2022-11-30", "O20000000012", "010001", "01S001A", "", "", "", ""),
            (sha("v1"), "2022-11-30", "O20000000013", "", "01000101", "", "", "", ""),
            (sha("v1"), "2022-11-30", "O20000000014", "", "78A005BP", "", "", "", ""),
        ]
    )
    checks["enrollment_ccn_sources_match_expected"] = base.get("enrollment_ccn_sources") == [
        ("O20000000010", "010001", "location_suffix"),
        ("O20000000011", "010001", "leading_zero"),
        ("O20000000012", "010001", "unit_parent"),
        ("O20000000013", "", ""),
        ("O20000000014", "", ""),
    ]
    return checks


def _ownership_change_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["chow_match_expected"] = base.get("chow") == sorted(
        [
            (sha("u4"), "2023-12-31", "010001", "010001", "010001", "", "2023-01-01", "||2023-01-01|"),
            (sha("y2"), "2022-09-30", "", "10002900", "100029", "CH", "2021-03-01", "O20000000004|O20000000005|2021-03-01|CH"),
            (sha("y2"), "2022-09-30", "013025", "13025", "01T001", "AM", "2022-07-01", "O20000000006|O20000000007|2022-07-01|AM"),
            (sha("y3"), "2022-12-31", "", "", "", "CH", "2022-08-01", "O20000000021|O20000000022|2022-08-01|CH"),
            (sha("y3"), "2022-12-31", "", "", "", "CH", "2022-09-01", "O20000000023|O20000000024|2022-09-01|CH"),
        ]
    )
    checks["ownership_generator_refuses_file_without_period"] = refuses_period(
        lambda: ownership_release_periods.rows_for(
            [{"table": "cms_hospital_owners", "sha256": sha("o9"), "release_id": "missing", "file_name": "organisation_owners.csv"}], {}
        ),
        "no recorded period",
    )
    checks["ownership_generator_refuses_two_periods"] = refuses_period(
        lambda: ownership_release_periods.receipt_period(
            {
                "snapshot_id": "two",
                "measurement_periods": [
                    {"source_basis": "publisher_stated", "start_date": "2022-01-01", "end_date": "2022-01-31"},
                    {"source_basis": "publisher_stated", "start_date": "2022-02-01", "end_date": "2022-02-28"},
                ],
            }
        ),
        "more than one",
    )
    return checks


def _hhs_and_onc_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["hhs_sources_match_expected"] = base.get("hhs_sources") == [("3f3f3f", "", ""), ("ee04ed", "190319", "reviewed_match")]
    checks["hhs_match_expected"] = base.get("hhs") == [
        ("010001", "2019-12-29", "010001", "", "", "", "", "", "", ""),
        ("010001", "2020-01-05", "010001", "", "", "", "", "", "", ""),
        ("010001", "2020-01-12", "010001", "", "", "", "", "", "", ""),
        (
            "010001",
            "2021-01-03",
            "010001",
            "false",
            "250.5",
            "",
            "180.0",
            "7.0",
            "inpatient_beds_used_covid_7_day_avg|previous_day_admission_adult_covid_confirmed_50_59_7_day_sum",
            "staffed_pediatric_icu_bed_occupancy_7_day_avg",
        ),
        ("010001", "2021-01-10", "010001", "true", "251.0", "", "", "", "", ""),
        ("010005", "2020-01-05", "010005", "", "", "", "", "", "", ""),
        ("010005", "2020-01-05", "010005", "", "", "", "", "", "", ""),
        ("3f3f3f", "2021-01-03", "", "", "40.0", "", "", "", "", ""),
        ("ee04ed", "2021-01-03", "190319", "", "30.0", "", "", "", "", ""),
    ]
    checks["onc_chpl_match_expected"] = base.get("onc_chpl") == [
        ("010001", "true", "2023-01-01", "2023-12-31", "2023", "15.04.04.1234.Epic.AM.01.1.220101", "Fixture Developer A"),
        ("010005", "", "2024-07-01", "2024-09-30", "2024", "15.04.04.2345.Cern.01.01.1.220202", "Fixture Developer B"),
    ]
    checks["onc_chpl_has_no_telephone"] = base.get("phone_columns") == [("0",)]
    return checks


def _state_source_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["hcai_util_match_expected"] = base.get("hcai_util") == EXPECTED_HCAI_UTIL
    checks["illinois_match_expected"] = base.get("illinois") == [
        ("1001", "101", "2021-01-01", "2021-12-31", "17031", "name_match", "", "", "", "", "140001", "2023-12-31", "false"),
        ("1001", "101", "2022-01-01", "2022-12-31", "17031", "name_match", "1.5", "1.5", "3.0", "2000.0", "140001", "2023-12-31", "false"),
        ("1001", "101", "2022-01-01", "2022-12-31", "17031", "name_match", "1.6", "1.6", "4.0", "", "140001", "2024-12-31", "true"),
        ("1002", "102", "2022-01-01", "2022-12-31", "17037", "name_match", "", "N/A", "", "", "", "2023-12-31", "true"),
        ("1007", "103", "2022-01-01", "2022-12-31", "17031", "name_match", "2.0", "2", "", "", "", "2025-12-31", "true"),
    ]
    checks["state_holds_match_expected"] = base.get("state_holds") == [
        ("hcai_util_pages_csv", "county_not_matched", "2"),
        ("hcai_util_pages_csv", "facility_not_a_facility_number", "2"),
        ("hcai_util_pages_csv", "period_not_a_date", "2"),
        ("hcai_util_pages_csv", "period_reversed", "1"),
        ("hcai_util_pages_csv", "value_not_a_number", "3"),
        ("illinois_report_card_csv", "county_not_matched", "2"),
        ("illinois_report_card_csv", "entity_not_a_number", "2"),
        ("illinois_report_card_csv", "measure_not_a_number", "1"),
        ("illinois_report_card_csv", "period_reversed", "1"),
        ("illinois_report_card_csv", "value_not_a_number", "2"),
    ]
    checks["state_hold_details_name_fields_only"] = base.get("state_hold_detail") == [
        ("hcai_util_pages_csv", "value_not_a_number", "longitude"),
        ("hcai_util_pages_csv", "value_not_a_number", "tot_lic_beds"),
        ("hcai_util_pages_csv", "value_not_a_number", "tot_lic_beds"),
        ("illinois_report_card_csv", "value_not_a_number", "value"),
        ("illinois_report_card_csv", "value_not_a_number", "value"),
    ]
    checks["state_silver_keeps_no_person_cell_or_rejected_text"] = base.get("state_sentinels") == [("0", "15")]
    checks["onc_attestations_match_expected"] = base.get("onc_attestations") == [("010001", "2014", "7", "2014", "Fixture Developer A")]
    return checks


def _occupational_mix_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks["occmix_matches_expected"] = base.get("occmix") == [
        ("010002", "2021-12-25", "2022-12-24", "false", "0.0"),
        ("010003", "2022-01-01", "2022-12-31", "false", ""),
        ("010004", "2019-01-01", "2019-12-31", "false", "80.0"),
        ("010006", "2022-01-01", "2022-12-31", "false", "100.0"),
        ("010006", "2022-01-01", "2022-12-31", "false", "100.0"),
        ("010008", "2023-01-01", "2022-12-31", "false", "100.0"),
        ("010009", "NULL", "2022-12-31", "false", "100.0"),
        ("01014F", "2022-01-01", "2022-12-31", "false", "100.0"),
        ("01014F", "2022-01-01", "2022-12-31", "true", "100.0"),
        ("10005", "2016-01-01", "2016-12-31", "false", "100.0"),
        ("BAD", "2022-01-01", "2022-12-31", "false", "100.0"),
    ]
    checks["occmix_holds_match_expected"] = base.get("occmix_holds") == [
        ("deleted_survey_record", "1"),
        ("duplicate_provider_period", "2"),
        ("invalid_provider_id", "1"),
        ("invalid_survey_period", "2"),
    ]
    return checks


def _context_checks(base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    checks.update(geography_checks(base))
    checks.update(county_change_checks(base.get("county_retirements", [])))
    checks.update(county_context_checks(base))
    checks.update(income_labor_checks(base))
    checks.update(county_health_checks(base))
    checks.update(shortage_checks(base))
    checks.update(validation_checks(base))
    checks.update(program_checks(base))
    return checks


def _rebuild_checks(results: FixtureResults, base: dict[str, Any]) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    code, statuses = built(results, "county_code_reused_in_latest_list")
    checks["county_code_reused_in_latest_list_build_passes"] = (
        code == 0 and bool(statuses) and all(node_passes(name, status) for name, status in statuses.items())
    )
    reused = model_outputs("county_code_reused_in_latest_list")
    checks["county_code_reused_in_latest_list_is_not_retired"] = "error" not in reused and "02230" not in {row[0] for row in reused["county_retirements"]}
    code, _ = built(results, "base_again")
    checks["rebuild_identical"] = code == 0 and "error" not in base and model_outputs("base_again") == base
    code, _ = built(results, "reversed_order")
    checks["load_order_independent"] = code == 0 and "error" not in base and model_outputs("reversed_order") == base
    return checks


def fails_only(result: tuple[int, dict[str, str]] | BaseException, test: str) -> bool:
    """Return whether a build failed and the named test is its one failure; dbt skips the nodes behind that test."""
    if isinstance(result, BaseException):
        return False
    code, statuses = result
    return code != 0 and {name: status for name, status in statuses.items() if status != "skipped" and not node_passes(name, status)} == {test: "fail"}


def _failure_checks(results: FixtureResults) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for case, (test, _objects, _unlabelled) in FAILING.items():
        result = results[case]
        if case in SHEET_STAGE_CASES:
            checks[f"{case}_fails_only_{test}"] = fails_only(result, test)
            continue
        checks[f"{case}_fails_{test}"] = not isinstance(result, BaseException) and result[0] != 0 and result[1].get(test) == "fail"
    # dbt disables a test whose ref names a missing model. It writes only a warning and no skipped result.
    base_manifest = case_manifest("base")
    checks["base_build_disables_no_node"] = dbt_disabled_nodes.disabled_nodes(base_manifest) == []
    # The bronze load counts each object's rows and checksums into its copies table, so the copies model scans no bronze table.
    checks["file_copies_reads_the_load_counts_and_no_bronze_table"] = file_copies_reads("base") == ["stored_copies"]
    # The bronze load and the copies model refuse the same copies: both hold one definition of an uncounted copy.
    predicate = re.search(r"macro uncounted_copy_predicate\(\) %\}(.*?)\{% endmacro", (REPO_ROOT / "dbt/macros/copy_counts.sql").read_text())
    checks["bronze_and_silver_share_the_uncounted_copy_predicate"] = predicate is not None and predicate.group(1) == bronze.UNCOUNTED_COPY
    checks["twin_models_clean_each_field_once"] = all(compiled_cleanings("base", model) <= TWIN_FIELD_CLEANINGS for model in TWIN_MODELS)
    checks["global_staging_tests_ran_in_the_base_build"] = all(node_passes(name, built(results, "base")[1].get(name, "")) for name in GLOBAL_STAGING_TESTS)
    for case, (test, _sql) in GLOBAL_CHECKS.items():
        result = results[case]
        checks[f"{case}_fails_{test}"] = not isinstance(result, BaseException) and result[0] != 0 and result[1].get(test) == "fail"
    case, test, _copies, texts = UNLABELLED
    result = results[case]
    message = model_message(case, test)
    checks[f"{case}_refused_by_name"] = (
        not isinstance(result, BaseException) and result[0] != 0 and result[1].get(test) == "error" and all(text in message for text in texts)
    )
    result = results[COUNT_OFF_BY_ONE]
    checks[f"{COUNT_OFF_BY_ONE}_fails_assert_staging_rows_match_files"] = (
        not isinstance(result, BaseException) and result[0] != 0 and result[1].get("assert_staging_rows_match_files") == "fail"
    )
    return checks


def _bronze_shape_checks(results: FixtureResults) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for case in BRONZE_SHAPES_EMPTY:
        view = BRONZE_SHAPES[case][2]
        code, statuses = built(results, case)
        checks[f"{case}_builds"] = code == 0 and bool(statuses) and all(node_passes(name, status) for name, status in statuses.items())
        checks[f"{case}_reads_typed_and_empty"] = view_shape(case, view) == (view_shape("base", view)[0], "0")
    for case, fragments in BRONZE_SHAPES_REFUSED.items():
        view = BRONZE_SHAPES[case][2]
        result = results[case]
        message = model_message(case, view)
        checks[f"{case}_refused_by_name"] = (
            not isinstance(result, BaseException) and result[0] != 0 and result[1].get(view) == "error" and all(part in message for part in fragments)
        )
    for case, (_sql, node, fragments) in COPY_COUNT_REFUSALS.items():
        result = results[case]
        message = model_message(case, node)
        checks[f"{case}_refused_by_name"] = (
            not isinstance(result, BaseException)
            and result[0] != 0
            and result[1].get(node) == "error"
            and result[1].get(COPY_COUNT_NODE) in ("error", "skipped")
            and all(part in message for part in fragments)
        )
    return checks


def fixture_scenarios(workers: int = 1) -> dict[str, bool]:
    """Build every fixture case (in parallel when asked), then run each check in order and return its outcome."""
    checks: dict[str, bool] = dict(query_coverage_checks()) | period_receipt_checks() | allocation_checks()
    want = expected(BASE)
    results = build_cases(_fixture_jobs(), workers)
    code, statuses = built(results, "base")
    checks["base_build_passes"] = code == 0 and bool(statuses) and all(node_passes(name, status) for name, status in statuses.items())
    FIXTURE_EVIDENCE["base_release_copy_status"] = statuses.get(RELEASE_COPY_TEST)
    base = model_outputs("base")
    checks.update(_copy_checks(base, want))
    checks.update(_selection_checks(base))
    checks.update(_pair_refusal_checks())
    checks.update(_hai_window_checks(base))
    checks.update(_hospital_snapshot_checks(base))
    checks.update(_owner_bridge_checks(results, base))
    checks.update(_care_compare_checks(base))
    checks.update(_hospital_release_checks(base))
    checks.update(_medicare_checks(base))
    checks.update(_enrollment_checks(base))
    checks.update(_ownership_change_checks(base))
    checks.update(_hhs_and_onc_checks(base))
    checks.update(_state_source_checks(base))
    checks.update(_occupational_mix_checks(base))
    checks.update(_context_checks(base))
    checks.update(_rebuild_checks(results, base))
    checks.update(_failure_checks(results))
    checks.update(_bronze_shape_checks(results))
    checks.update(state_unreported_checks(results, base.get("illinois")))
    FIXTURE_EVIDENCE["base_outputs_sha256"] = hashlib.sha256(json.dumps(base, sort_keys=True, default=str).encode()).hexdigest()
    FIXTURE_EVIDENCE["case_errors"] = {case: str(result) for case, result in sorted(results.items()) if isinstance(result, BaseException)}
    return checks


def state_case_rows(case: str, sql: str) -> list[tuple[str, ...]]:
    """Return the rows of a query on a fixture case's build file, read as read_models reads the base case."""
    database = f"{CONTAINER_OUT}/e2e/{case}/staging.duckdb"
    (CASES / case / "attach.sql").write_text(f"ATTACH '{CONTAINER_OUT}/e2e/{case}/fixture_lakehouse.duckdb' AS lakehouse (READ_ONLY);\n")
    return [tuple(row) for row in duckdb_csv(database, sql, f"{CONTAINER_OUT}/e2e/{case}/attach.sql")]


def state_unreported_checks(results: dict[str, tuple[int, dict[str, str]] | BaseException], base_illinois: Any) -> dict[str, bool]:
    """Check the files of the live shapes: a non-response listing and a demonstration file hold no typed row by nature and the whole project builds;
    a page file with serial dates types; and both a real county that fails in every row and a listing row held for another reason still fail."""
    code, statuses = built(results, STATE_UNREPORTED_CASE)
    demonstration_code, demonstration_statuses = built(results, STATE_DEMONSTRATION_KEY_CASE)
    typed = state_case_rows(
        STATE_UNREPORTED_CASE,
        "SELECT fac_no, period_begin_date::VARCHAR, period_end_date::VARCHAR FROM int_hcai_util_facility_periods WHERE fac_no LIKE '10600003%' ORDER BY ALL;",
    )
    return {
        "state_unreported_files_build_passes": code == 0 and bool(statuses) and all(node_passes(name, status) for name, status in statuses.items()),
        "state_unreported_files_hold_reasons": state_case_rows(STATE_UNREPORTED_CASE, STATE_HOLDS_SQL) == [tuple(row) for row in STATE_UNREPORTED_HOLDS],
        "state_unreported_page_file_with_serials_types": typed == [("106000031", "2023-01-01", "2023-12-31"), ("106000032", "2023-01-01", "2023-12-31")],
        # A demonstration file with keys of its own changes no typed Illinois row and no latest flag.
        "state_demonstration_file_leaves_typed_illinois_unchanged": state_case_rows(STATE_UNREPORTED_CASE, ILLINOIS_SQL) == base_illinois,
        # A newer demonstration row on a real key is a held newest row, as county_not_matched was before: the real key keeps its three rows and none is latest.
        "state_demonstration_row_on_a_real_key_leaves_no_older_row_latest": demonstration_code == 0
        and bool(demonstration_statuses)
        and all(node_passes(name, status) for name, status in demonstration_statuses.items())
        and state_case_rows(STATE_DEMONSTRATION_KEY_CASE, ILLINOIS_SQL)
        == [(*row[:-1], "false") if row[:2] == ("1001", "101") else row for row in base_illinois],
    }


FIXTURE_EVIDENCE: dict[str, Any] = {}


# Ordered fingerprints of every county geography model, compared between the two real builds. Each row is hashed before the ordered
# aggregate, so an 11.9 million-row model needs about 0.4 GB, not one string of every row.
GEOGRAPHY_FINGERPRINTS = {
    "int_hud_zip_county_quarters": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY hud_row_key)) FROM int_hud_zip_county_quarters AS t;",
    "int_hud_zip_county_holds": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY hud_row_key)) FROM int_hud_zip_county_holds AS t;",
    "int_county_adjacency_edges": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY edge_key)) FROM int_county_adjacency_edges AS t;",
    "int_county_retirements": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY county_fips)) FROM int_county_retirements AS t;",
    "int_rucc_county_codes": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY rucc_key)) FROM int_rucc_county_codes AS t;",
    "int_ruca_codes": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY ruca_row_key)) FROM int_ruca_codes AS t;",
    "int_hsa_zip_cases": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY hsa_row_key)) FROM int_hsa_zip_cases AS t;",
    "int_acs_county_values": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY acs_value_key)) FROM int_acs_county_values AS t;",
    "int_svi_county_values": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY svi_value_key)) FROM int_svi_county_values AS t;",
    "int_saipe_county_estimates": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY saipe_row_key)) FROM int_saipe_county_estimates AS t;",
    "int_sahie_county_rows": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY sahie_row_key)) FROM int_sahie_county_rows AS t;",
    "int_bls_county_series": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY bls_row_key)) FROM int_bls_county_series AS t;",
    "int_places_county_values": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY places_row_key)) FROM int_places_county_values AS t;",
    "int_gv_county_values": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY gv_value_key)) FROM int_gv_county_values AS t;",
    "int_wonder_county_deaths": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY wonder_row_key)) FROM int_wonder_county_deaths AS t;",
    "int_mmd_prevalence": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY mmd_row_key)) FROM int_mmd_prevalence AS t;",
    "int_cc_unplanned_visits_windows": (
        "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY window_key)) FROM int_cc_unplanned_visits_windows AS t;"
    ),
    "int_cc_complications_deaths_windows": (
        "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY window_key)) FROM int_cc_complications_deaths_windows AS t;"
    ),
    "int_cc_hrrp_windows": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY window_key)) FROM int_cc_hrrp_windows AS t;",
    "int_hac_program_years": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY program_key)) FROM int_hac_program_years AS t;",
    "int_vbp_program_years": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY program_key)) FROM int_vbp_program_years AS t;",
    "int_hpsa_components": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY hpsa_row_key)) FROM int_hpsa_components AS t;",
    "int_mua_components": "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(t)), '' ORDER BY mua_row_key)) FROM int_mua_components AS t;",
}
GEOGRAPHY_RECONCILE_SQL = """SELECT 'hud', (SELECT count(*) FROM stg_hud_zip_county)::VARCHAR,
    ((SELECT count(*) FROM int_hud_zip_county_quarters) + (SELECT count(*) FROM int_hud_zip_county_holds))::VARCHAR
UNION ALL SELECT 'adjacency', ((SELECT count(*) FROM stg_county_adjacency) + (SELECT count(*) FROM stg_county_adjacency_2010_text_lines))::VARCHAR,
    (SELECT count(*) FROM int_county_adjacency_edges)::VARCHAR
UNION ALL SELECT 'rucc_long', (SELECT count(DISTINCT _member_sha256 || ':' || trim(fips)) FROM stg_rucc)::VARCHAR,
    (SELECT count(*) FROM int_rucc_county_codes WHERE vintage = '2023')::VARCHAR
UNION ALL SELECT 'ruca_csv',
    ((SELECT count(*) FROM stg_ruca_tracts_2020) + (SELECT count(*) FROM stg_ruca_zip_2020) + (SELECT count(*) FROM stg_ruca_zip_2010))::VARCHAR,
    (SELECT count(*) FROM int_ruca_codes WHERE sheet_name IS NULL)::VARCHAR
UNION ALL SELECT 'hsa', (SELECT count(*) FROM stg_cms_hsa_csv)::VARCHAR, (SELECT count(*) FROM int_hsa_zip_cases)::VARCHAR;"""
GEOGRAPHY_TWINS_SQL = """WITH csv AS (
    SELECT _member_sha256 AS csv_sha, _release_id AS release_id, count(*) AS n,
        md5(string_agg(trim(zip) || ':' || trim(geoid), ',' ORDER BY trim(zip), trim(geoid))) AS pairs
    FROM stg_hud_zip_county WHERE _release_id LIKE 'HUD_XLSX%' GROUP BY 1, 2
), sheet_rows AS (
    SELECT DISTINCT _member_sha256, _release_id, cells FROM stg_hud_zip_county_sheet_rows WHERE sheet_row > 1
), sheet AS (
    SELECT s._member_sha256 AS sheet_sha, s._release_id AS release_id, count(*) AS n,
        (SELECT count(*) FROM stg_hud_zip_county_sheet_rows r WHERE r._member_sha256 = s._member_sha256 AND r.sheet_row > 1) AS all_rows,
        md5(string_agg(trim(cells[1]) || ':' || trim(cells[2]), ',' ORDER BY trim(cells[1]), trim(cells[2]))) AS pairs
    FROM sheet_rows AS s GROUP BY 1, 2
)
SELECT coalesce(csv.release_id, sheet.release_id), coalesce(sheet.sheet_sha, ''), coalesce(csv.n, 0)::VARCHAR, coalesce(sheet.n, 0)::VARCHAR,
    coalesce(sheet.all_rows, 0)::VARCHAR, coalesce(csv.pairs = sheet.pairs, false)::VARCHAR
FROM csv FULL JOIN sheet ON csv.release_id = sheet.release_id ORDER BY 1;"""


def county_retirements_real(database: str) -> dict[str, Any]:
    """Compare the real county retirements with the mirror of the rule over the committed event seed."""
    rows = [tuple(row) for row in duckdb_csv(database, COUNTY_RETIREMENTS_SQL)]
    return {"checks": county_change_checks(rows), "counts": {"retirements": len(rows)}}


def geography_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real county geography models with their staging rows, the HUD workbooks with their CSV twins and the stored periods with the files."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    for name, staged, typed in duckdb_csv(database, GEOGRAPHY_RECONCILE_SQL, init):
        counts[name] = {"staged": int(staged), "typed": int(typed)}
        checks[f"geography_{name}_rows_reconcile"] = int(staged) == int(typed) and int(staged) > 0
    holds = duckdb_csv(database, "SELECT hold_reason, count(*)::VARCHAR FROM int_hud_zip_county_holds GROUP BY 1 ORDER BY 1;")
    counts["hud_holds"] = dict(holds)
    checks["geography_hud_holds_are_the_approved_47"] = holds == [["not_county_code", "47"]]
    sheets = duckdb_csv(
        database,
        "SELECT (SELECT count(*) FROM stg_rucc_sheet_rows r JOIN stg_bronze__geography_file_periods p ON r._member_sha256 = p.member_sha256 "
        "WHERE p.file_name = '2013-rural-urban-continuum-codes.xls' AND r.sheet_name = 'Rural-urban Continuum Code 2013' AND r.sheet_row > 1)::VARCHAR, "
        "(SELECT count(*) FROM int_rucc_county_codes WHERE vintage = '2013')::VARCHAR, "
        "(SELECT count(*) FROM stg_ruca_sheet_rows r JOIN stg_bronze__geography_file_periods p ON r._member_sha256 = p.member_sha256 "
        "WHERE p.file_name = '2010-rural-urban-commuting-area-codes-revised-732019.xlsx' AND r.sheet_name = 'Data' AND r.sheet_row > 2)::VARCHAR, "
        "(SELECT count(*) FROM int_ruca_codes WHERE sheet_name = 'Data')::VARCHAR;",
        init,
    )[0]
    counts["sheets"] = {
        "rucc_2013": {"staged": int(sheets[0]), "typed": int(sheets[1])},
        "ruca_2010_tracts": {"staged": int(sheets[2]), "typed": int(sheets[3])},
    }
    checks["geography_sheet_rows_reconcile"] = sheets[0] == sheets[1] and sheets[2] == sheets[3] and int(sheets[1]) > 0 and int(sheets[3]) > 0
    # The CSV of a workbook holds its distinct rows; only the 2014 Q2 workbook with the recorded exact-repeat exception repeats rows, by its recorded
    # count, and every other workbook must have none (the 2014 Q2 repeats).
    approved = json.loads((REPO_ROOT / "config/acquisition/hud_xlsx_exact_repeats_2014q2.json").read_text())
    repeats = {quarter["sha256"]: int(quarter["exact_repeat_rows"]) for quarter in approved["quarters"]}
    twins = duckdb_csv(database, GEOGRAPHY_TWINS_SQL, init)
    matching = [row[0] for row in twins if row[5] == "true" and row[2] == row[3] and int(row[4]) - int(row[3]) == repeats.get(row[1], 0) and int(row[2]) > 0]
    counts["hud_workbook_twins"] = {"releases": len(twins), "matching": len(matching), "approved_repeat_rows": sum(int(row[4]) - int(row[3]) for row in twins)}
    checks["geography_hud_workbooks_match_csv_twins"] = len(matching) == len(twins) > 0
    return {"checks": checks, "counts": counts}


# County rows of each ACS file times the columns the map names for its vintage, counted from the staging views without the
# model; and SVI county rows per edition.
ACS_EXPECTED_SQL = """WITH files AS (
    SELECT p.member_sha256, p.bronze_table, p.vintage FROM stg_bronze__geography_file_periods AS p WHERE starts_with(p.bronze_table, 'acs_')
), mapped AS (
    SELECT bronze_table, vintage, count(*) AS columns FROM acs_variable_map WHERE status = 'mapped' GROUP BY 1, 2
), county_rows AS (
    SELECT _member_sha256 AS member_sha256, count(*) AS n FROM (
        SELECT _member_sha256, geo_id FROM stg_acs_dp02
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_dp03
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_dp04
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_dp05
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_s0101
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_s0601
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_s1701
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_s2503
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_s2701
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_b16005
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_b19013
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_b25070
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_b25091
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_b26001
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_c16001
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_b16005
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_b19013
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_b25070
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_b25091
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_b26001
        UNION ALL SELECT _member_sha256, geo_id FROM stg_acs_summary_c16001
    ) WHERE regexp_full_match(trim(geo_id), '0500000US[0-9]{5}') GROUP BY 1
)
SELECT f.bronze_table, f.vintage, (coalesce(c.n, 0) * coalesce(m.columns, 0))::VARCHAR,
    (SELECT count(*) FROM int_acs_county_values AS v WHERE v.member_sha256 = f.member_sha256)::VARCHAR
FROM files AS f LEFT JOIN county_rows AS c ON f.member_sha256 = c.member_sha256
LEFT JOIN mapped AS m ON f.bronze_table = m.bronze_table AND f.vintage = m.vintage ORDER BY 1, 2;"""
SVI_EXPECTED_SQL = """WITH rows AS (
    SELECT s._member_sha256 AS member_sha256, coalesce(nullif(trim(s.fips), ''), trim(s.state_fips) || trim(s.cnty_fips)) AS county
    FROM stg_svi AS s
)
SELECT p.vintage, count(*) FILTER (WHERE regexp_full_match(r.county, '[0-9]{4,5}'))::VARCHAR,
    count(*) FILTER (WHERE NOT coalesce(regexp_full_match(r.county, '[0-9]{4,5}'), false))::VARCHAR,
    (SELECT count(DISTINCT v.member_sha256 || v.source_row_number) FROM int_svi_county_values AS v WHERE v.edition = p.vintage)::VARCHAR
FROM rows AS r JOIN stg_bronze__geography_file_periods AS p ON r.member_sha256 = p.member_sha256 GROUP BY 1 ORDER BY 1;"""


# Staged rows counted from the staging views without the models: SAIPE county lines of the all-geography files, SAHIE
# county rows and every BLS row, against the typed rows; and the Alabama-only 2023 SAIPE lines against the full file.
INCOME_LABOR_SQL = """WITH saipe AS (
    SELECT l._member_sha256, l.line_text FROM stg_saipe_text_lines AS l
    JOIN stg_bronze__geography_file_periods AS p ON l._member_sha256 = p.member_sha256
    WHERE regexp_full_match(p.file_name, 'est[0-9]{2}all\\.(txt|dat)') AND regexp_full_match(substr(l.line_text, 1, 2), '[0-9]{2}')
        AND regexp_full_match(trim(substr(l.line_text, 4, 3)), '[0-9]{1,3}') AND trim(substr(l.line_text, 4, 3))::INTEGER > 0
)
SELECT 'saipe', (SELECT count(*) FROM saipe)::VARCHAR, (SELECT count(*) FROM int_saipe_county_estimates)::VARCHAR
UNION ALL SELECT 'sahie', (SELECT count(*) FROM stg_sahie WHERE trim(geocat) = '50')::VARCHAR, (SELECT count(*) FROM int_sahie_county_rows)::VARCHAR
UNION ALL SELECT 'bls', (SELECT count(*) FROM stg_bls_laus)::VARCHAR, (SELECT count(*) FROM int_bls_county_series)::VARCHAR;"""
SAIPE_TWIN_SQL = """WITH files AS (SELECT member_sha256, file_name FROM stg_bronze__geography_file_periods WHERE bronze_table = 'saipe_text_lines'),
state_lines AS (
    SELECT substr(l.line_text, 1, 241) AS line FROM stg_saipe_text_lines AS l JOIN files AS f ON l._member_sha256 = f.member_sha256
    WHERE f.file_name = 'est23-al.txt'
),
full_lines AS (
    SELECT substr(l.line_text, 1, 241) AS line FROM stg_saipe_text_lines AS l JOIN files AS f ON l._member_sha256 = f.member_sha256
    WHERE f.file_name = 'est23all.txt' AND substr(l.line_text, 1, 2) = '01'
)
SELECT (SELECT count(*) FROM state_lines)::VARCHAR, (SELECT count(*) FROM full_lines)::VARCHAR,
    (SELECT count(*) FROM (SELECT line FROM state_lines EXCEPT ALL SELECT line FROM full_lines))::VARCHAR;"""


# Staged rows counted from the staging views without the models: PLACES rows with a county code or a name the other releases
# code one way, the name-crosswalk rows on their own, rows with neither, WONDER rows and the repeated rows held; geographic
# variation county rows at the All level.
COUNTY_HEALTH_SQL = """WITH names AS (
    SELECT trim(stateabbr) AS st, trim(locationname) AS nm FROM stg_places WHERE regexp_full_match(trim(locationid), '[0-9]{5}')
    GROUP BY 1, 2 HAVING count(DISTINCT trim(locationid)) = 1
),
crosswalk AS (
    SELECT count(*) AS n FROM stg_places AS s JOIN names ON trim(s.stateabbr) = names.st AND trim(s.locationname) = names.nm
    WHERE nullif(trim(s.locationid), '') IS NULL
)
SELECT 'places', ((SELECT count(*) FROM stg_places WHERE regexp_full_match(trim(locationid), '[0-9]{5}')) + (SELECT n FROM crosswalk))::VARCHAR,
    (SELECT count(*) FROM int_places_county_values)::VARCHAR
UNION ALL SELECT 'places_name_crosswalk', (SELECT n FROM crosswalk)::VARCHAR,
    (SELECT count(*) FROM int_places_county_values WHERE county_source = 'places_name_crosswalk')::VARCHAR
UNION ALL SELECT 'places_without_county',
    ((SELECT count(*) FROM stg_places WHERE NOT coalesce(regexp_full_match(trim(locationid), '[0-9]{5}'), false)) - (SELECT n FROM crosswalk))::VARCHAR, '0'
UNION ALL SELECT 'wonder', (SELECT count(*) FROM stg_wonder_county_mortality)::VARCHAR, (SELECT count(*) FROM int_wonder_county_deaths)::VARCHAR
UNION ALL SELECT 'wonder_held', '3142', (SELECT count(*) FROM int_wonder_county_deaths WHERE hold_reason IS NOT NULL)::VARCHAR
UNION ALL SELECT 'gv_county_rows',
    (SELECT count(*) FROM stg_cms_geographic_variation_csv WHERE trim(bene_geo_lvl) = 'County' AND trim(bene_age_lvl) = 'All')::VARCHAR,
    (SELECT count(DISTINCT member_sha256 || source_row_number) FROM int_gv_county_values)::VARCHAR;"""
PLACES_COVERAGE_SQL = """SELECT edition, data_year::VARCHAR, count(DISTINCT measureid || datavaluetypeid) FILTER (WHERE is_all_states)::VARCHAR,
    count(DISTINCT measureid || datavaluetypeid)::VARCHAR FROM int_places_county_values GROUP BY 1, 2 ORDER BY 1, 2;"""


# Staged rows counted from the staging views without the models: MMD rows, MMD rows whose published label the gold MMD
# bridge maps, HPSA and MUA rows (kept plus held) and the approved repeat counts; unknown-county MMD rows are recorded
# .
SHORTAGE_SQL = """SELECT 'mmd', (SELECT count(*) FROM stg_cms_mmd_csv)::VARCHAR, (SELECT count(*) FROM int_mmd_prevalence)::VARCHAR
UNION ALL SELECT 'mmd_mapped', (SELECT count(*) FROM stg_cms_mmd_csv)::VARCHAR,
    (SELECT count(*) FROM int_mmd_prevalence AS p WHERE EXISTS (SELECT 1 FROM mmd_conditions_bridge AS b
        WHERE b.fact = 'fct_mmd_prevalence' AND b.measure_key = p.condition_label))::VARCHAR
UNION ALL SELECT 'hpsa', (SELECT count(*) FROM stg_hrsa_hpsa_detail)::VARCHAR, (SELECT count(*) FROM int_hpsa_components)::VARCHAR
UNION ALL SELECT 'hpsa_held', '4', (SELECT count(*) FROM int_hpsa_components WHERE hold_reason IS NOT NULL)::VARCHAR
UNION ALL SELECT 'mua', (SELECT count(*) FROM stg_hrsa_mua_detail)::VARCHAR, (SELECT count(*) FROM int_mua_components)::VARCHAR
UNION ALL SELECT 'mua_held', '358', (SELECT count(*) FROM int_mua_components WHERE hold_reason IS NOT NULL)::VARCHAR
UNION ALL SELECT 'mmd_unknown_county', (SELECT count(*) FROM stg_cms_mmd_csv WHERE trim(geography) = 'County' AND nullif(trim(county), '') IS NULL)::VARCHAR,
    (SELECT count(*) FROM int_mmd_prevalence WHERE is_unknown_county)::VARCHAR;"""
# One published condition label per registry control (the gold bridge checks the label-control map both ways in the bridge).
MMD_CONTROLS_SQL = "SELECT count(DISTINCT condition_label)::VARCHAR FROM int_mmd_prevalence;"


# Every distinct usable window key of a dated release of a Care Compare window table is a window or a held window, never both and never neither; the
# staged rows of an undated release equal the row count of their undated_release hold per hospital and published ID. The hospital ID follows the
# models' rule: a 5-digit ID padded, any other ID that is not 6 digits or capital letters null.
D1_KEYS_SQL = """WITH keys AS (
    SELECT 'cms_cc_unplanned_hospital_visits_hospital' AS t,
        CASE WHEN regexp_full_match(trim(coalesce(facility_id, provider_id)), '[0-9]{5}') THEN lpad(trim(coalesce(facility_id, provider_id)), 6, '0')
        WHEN regexp_full_match(trim(coalesce(facility_id, provider_id)), '[0-9A-Z]{6}') THEN trim(coalesce(facility_id, provider_id)) END AS e,
        trim(stg.measure_id) AS m,
        try_strptime(coalesce(start_date, measure_start_date), '%m/%d/%Y')::date AS s,
        try_strptime(coalesce(end_date, measure_end_date), '%m/%d/%Y')::date AS f,
        coalesce(alias.measure_id, trim(stg.measure_id)) AS c,
        files.latest_publication_date IS NOT NULL AS d
    FROM stg_cms_cc_unplanned_hospital_visits_hospital AS stg
    LEFT JOIN measure_id_aliases AS alias
        ON alias.source_model = 'int_cc_unplanned_visits_windows' AND alias.published_measure_id = trim(stg.measure_id)
    LEFT JOIN stg_bronze__files AS files
        ON files.bronze_table = 'cms_cc_unplanned_hospital_visits_hospital' AND files.member_sha256 = stg._member_sha256
    WHERE NOT stg.is_label_held
    UNION ALL
    SELECT 'cms_cc_complications_and_deaths_hospital',
        CASE WHEN regexp_full_match(trim(coalesce(facility_id, provider_id)), '[0-9]{5}') THEN lpad(trim(coalesce(facility_id, provider_id)), 6, '0')
        WHEN regexp_full_match(trim(coalesce(facility_id, provider_id)), '[0-9A-Z]{6}') THEN trim(coalesce(facility_id, provider_id)) END, trim(stg.measure_id),
        try_strptime(coalesce(start_date, measure_start_date), '%m/%d/%Y')::date, try_strptime(coalesce(end_date, measure_end_date), '%m/%d/%Y')::date,
        coalesce(alias.measure_id, trim(stg.measure_id)), files.latest_publication_date IS NOT NULL
    FROM stg_cms_cc_complications_and_deaths_hospital AS stg
    LEFT JOIN measure_id_aliases AS alias
        ON alias.source_model = 'int_cc_complications_deaths_windows' AND alias.published_measure_id = trim(stg.measure_id)
    LEFT JOIN stg_bronze__files AS files
        ON files.bronze_table = 'cms_cc_complications_and_deaths_hospital' AND files.member_sha256 = stg._member_sha256
    WHERE NOT stg.is_label_held
    UNION ALL
    SELECT 'cms_cc_hospital_readmissions_reduction_program_hospital',
        CASE WHEN regexp_full_match(trim(facility_id), '[0-9]{5}') THEN lpad(trim(facility_id), 6, '0')
        WHEN regexp_full_match(trim(facility_id), '[0-9A-Z]{6}') THEN trim(facility_id) END, trim(measure_name),
        try_strptime(start_date, '%m/%d/%Y')::date, try_strptime(end_date, '%m/%d/%Y')::date, trim(measure_name), files.latest_publication_date IS NOT NULL
    FROM stg_cms_cc_hospital_readmissions_reduction_program_hospital AS stg
    LEFT JOIN stg_bronze__files AS files
        ON files.bronze_table = 'cms_cc_hospital_readmissions_reduction_program_hospital' AND files.member_sha256 = stg._member_sha256
    WHERE NOT stg.is_label_held
),
-- One row per staged usable row, so the undated rows can be counted before their windows collapse into keys.
usable AS (
    SELECT * FROM keys WHERE nullif(e, '') IS NOT NULL AND nullif(m, '') IS NOT NULL AND s IS NOT NULL AND f IS NOT NULL
),
-- A key is a table, hospital, published ID and window of a dated release; an undated row never joins a key, so a dated row of the same window cannot hide it.
dated AS (
    SELECT DISTINCT t, e, m, s, f, c FROM usable WHERE d
),
w AS (
    SELECT 'cms_cc_unplanned_hospital_visits_hospital' AS t, entity_id AS e, published_measure_id AS m, window_start AS s, window_end AS f
    FROM int_cc_unplanned_visits_windows
    UNION ALL SELECT 'cms_cc_complications_and_deaths_hospital', entity_id, published_measure_id, window_start, window_end
    FROM int_cc_complications_deaths_windows
    UNION ALL SELECT 'cms_cc_hospital_readmissions_reduction_program_hospital', entity_id, measure_id, window_start, window_end FROM int_cc_hrrp_windows
),
h AS (
    SELECT bronze_table AS t, entity_id AS e, measure_id AS m, window_start AS s, window_end AS f
    FROM int_validation_window_holds WHERE window_start IS NOT NULL
),
-- A dated alias key is dropped by the model only when the exact key of its reviewed ID is kept as a window; a held alias key stays (A12, A32, A33).
-- Keys, windows and holds compare by published ID.
discarded AS (
    SELECT a.t, a.e, a.m, a.s, a.f FROM dated AS a
    WHERE a.c <> a.m
        AND EXISTS (SELECT 1 FROM w WHERE w.t = a.t AND w.e = a.e AND w.m = a.c AND w.s = a.s AND w.f = a.f)
        AND NOT EXISTS (SELECT 1 FROM h WHERE h.t = a.t AND h.e = a.e AND h.m = a.m AND h.s = a.s AND h.f = a.f)
),
-- An undated release is a row hold with no window dates (undated_release) at the grain of table, hospital and published ID, and its row count is the
-- staged undated rows of that grain. The staged rows and the hold's row count must be equal there, in both directions.
undated_rows AS (
    SELECT t, e, m, count(*) AS n FROM usable WHERE NOT d GROUP BY ALL
),
undated_holds AS (
    SELECT bronze_table AS t, entity_id AS e, measure_id AS m, sum(row_count) AS n FROM int_validation_window_holds
    WHERE hold_reason = 'undated_release' GROUP BY ALL
),
undated AS (
    SELECT t, e, m, coalesce(r.n, 0) AS staged, coalesce(u.n, 0) AS held FROM undated_rows AS r FULL JOIN undated_holds AS u USING (t, e, m)
),
tables AS (SELECT DISTINCT t FROM usable)
SELECT tables.t,
    ((SELECT count(*) FROM dated WHERE dated.t = tables.t) - (SELECT count(*) FROM discarded WHERE discarded.t = tables.t))::VARCHAR,
    (SELECT count(*) FROM w WHERE w.t = tables.t)::VARCHAR, (SELECT count(*) FROM h WHERE h.t = tables.t)::VARCHAR,
    (SELECT count(*) FROM w INNER JOIN h USING (t, e, m, s, f) WHERE w.t = tables.t)::VARCHAR,
    (SELECT coalesce(sum(staged), 0) FROM undated WHERE undated.t = tables.t)::VARCHAR,
    (SELECT count(*) FROM undated WHERE undated.t = tables.t AND staged <> held)::VARCHAR
FROM tables ORDER BY 1;"""

# The key reconciliation with the undated_release hold of hospital 010003's PSI_90 recording one row fewer than the two staged rows (a partial hold): the
# reconciliation must report that hospital and ID as mismatched, so the real check fails.
PARTIAL_HOLD_TARGET = "sum(row_count) AS n FROM int_validation_window_holds"
PARTIAL_HOLD_KEYS_SQL = D1_KEYS_SQL.replace(
    PARTIAL_HOLD_TARGET,
    "sum(CASE WHEN entity_id = '010003' AND measure_id = 'PSI_90' THEN row_count - 1 ELSE row_count END) AS n FROM int_validation_window_holds",
)


# Every distinct usable hospital and fiscal year of a HAC and value-based purchasing table is a program-year row or held, never both and never neither,
# with the models' hospital ID rule.
D2_KEYS_SQL = """WITH keys AS (
    SELECT DISTINCT 'cms_cc_hac_reduction_program_hospital' AS t,
        CASE WHEN regexp_full_match(trim(facility_id), '[0-9]{5}') THEN lpad(trim(facility_id), 6, '0')
        WHEN regexp_full_match(trim(facility_id), '[0-9A-Z]{6}') THEN trim(facility_id) END AS c, try_cast(trim(fiscal_year) AS INTEGER) AS y
    FROM stg_cms_cc_hac_reduction_program_hospital WHERE NOT is_label_held
    UNION ALL
    SELECT DISTINCT 'cms_cc_hvbp_tps',
        CASE WHEN regexp_full_match(trim(coalesce(facility_id, provider_number)), '[0-9]{5}') THEN lpad(trim(coalesce(facility_id, provider_number)), 6, '0')
        WHEN regexp_full_match(trim(coalesce(facility_id, provider_number)), '[0-9A-Z]{6}') THEN trim(coalesce(facility_id, provider_number)) END,
        coalesce(try_cast(trim(stg.fiscal_year) AS INTEGER), seed.fiscal_year)
    FROM stg_cms_cc_hvbp_tps AS stg LEFT JOIN vbp_file_fiscal_years AS seed ON stg._member_path = seed.file_name WHERE NOT stg.is_label_held
),
usable AS (SELECT * FROM keys WHERE nullif(c, '') IS NOT NULL AND y IS NOT NULL),
p AS (
    SELECT 'cms_cc_hac_reduction_program_hospital' AS t, ccn AS c, fiscal_year AS y FROM int_hac_program_years
    UNION ALL SELECT 'cms_cc_hvbp_tps', ccn, fiscal_year FROM int_vbp_program_years
),
h AS (SELECT bronze_table AS t, ccn AS c, fiscal_year AS y FROM int_validation_program_holds WHERE fiscal_year IS NOT NULL)
SELECT usable.t, count(*)::VARCHAR, (SELECT count(*) FROM p WHERE p.t = usable.t)::VARCHAR, (SELECT count(*) FROM h WHERE h.t = usable.t)::VARCHAR,
    (SELECT count(*) FROM p INNER JOIN h USING (t, c, y) WHERE p.t = usable.t)::VARCHAR
FROM usable GROUP BY usable.t ORDER BY 1;"""


def keys_reconcile(keys: str, windows: str, held: str, both: str, undated_mismatched: str) -> bool:
    """Whether one table's window keys reconcile: every dated key is a window or a held window, no key is both, and every undated hold row count equals its
    staged undated rows."""
    return int(keys) == int(windows) + int(held) and int(both) == 0 and int(windows) > 0 and int(undated_mismatched) == 0


def validation_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real Care Compare windows with their staging views' window keys; count rows per control."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    for table, keys, windows, held, both, undated, undated_mismatched in duckdb_csv(database, D1_KEYS_SQL, init):
        counts[table] = {
            "window_keys": int(keys),
            "windows": int(windows),
            "held_windows": int(held),
            "both": int(both),
            "undated_rows": int(undated),
            "undated_mismatched": int(undated_mismatched),
        }
        checks[f"validation_{table}_keys_reconcile"] = keys_reconcile(keys, windows, held, both, undated_mismatched)
    for table, keys, rows, held, both in duckdb_csv(database, D2_KEYS_SQL, init):
        counts[table] = {"hospital_years": int(keys), "rows": int(rows), "held": int(held), "both": int(both)}
        checks[f"validation_{table}_years_reconcile"] = int(keys) == int(rows) + int(held) and int(both) == 0 and int(rows) > 0
    counts["holds"] = dict(
        duckdb_csv(database, "SELECT bronze_table || ' ' || hold_reason, sum(row_count)::VARCHAR FROM int_validation_window_holds GROUP BY 1 ORDER BY 1;", init)
    )
    return {"checks": checks, "counts": counts}


def shortage_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real MMD, HPSA and MUA models with their staging views; check the condition map reproduces from the pinned plans."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    for name, staged, typed in duckdb_csv(database, SHORTAGE_SQL, init):
        counts[name] = {"staged": int(staged), "typed": int(typed)}
        checks[f"shortage_{name}_reconcile"] = staged == typed and int(staged) > 0
    counts["mmd_controls"] = int(duckdb_csv(database, MMD_CONTROLS_SQL, init)[0][0])
    checks["shortage_mmd_all_controls_staged"] = counts["mmd_controls"] == 81
    return {"checks": checks, "counts": counts}


def county_health_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real PLACES, geographic variation and WONDER models with their staging views; record PLACES all-state coverage per release and year."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    for name, staged, typed in duckdb_csv(database, COUNTY_HEALTH_SQL, init):
        counts[name] = {"staged": int(staged), "typed": int(typed)}
        if name != "places_without_county":
            checks[f"county_health_{name}_reconcile"] = staged == typed and int(staged) > 0
    counts["places_all_state_measures"] = {
        f"{edition}:{year}": f"{covered} of {total}" for edition, year, covered, total in duckdb_csv(database, PLACES_COVERAGE_SQL, init)
    }
    return {"checks": checks, "counts": counts}


def income_labor_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real SAIPE, SAHIE and BLS models with their staging views and the Alabama-only SAIPE file with its full-file twin."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    for name, staged, typed in duckdb_csv(database, INCOME_LABOR_SQL, init):
        counts[name] = {"staged": int(staged), "typed": int(typed)}
        checks[f"income_labor_{name}_rows_reconcile"] = staged == typed and int(staged) > 0
    state_rows, full_rows, unmatched = duckdb_csv(database, SAIPE_TWIN_SQL, init)[0]
    counts["saipe_alabama_twin"] = {"state_file_rows": int(state_rows), "full_file_rows": int(full_rows), "unmatched": int(unmatched)}
    checks["income_labor_saipe_state_file_is_twin"] = state_rows == full_rows and unmatched == "0" and int(state_rows) > 0
    return {"checks": checks, "counts": counts}


def county_context_real(database: str, init: str) -> dict[str, Any]:
    """Reconcile the real ACS and SVI models with their staging views, independently of the model SQL."""
    checks: dict[str, bool] = {}
    counts: dict[str, Any] = {}
    acs = duckdb_csv(database, ACS_EXPECTED_SQL, init)
    counts["acs_files"] = {f"{table}:{vintage}": {"expected": int(expected), "typed": int(typed)} for table, vintage, expected, typed in acs}
    counts["acs_values"] = sum(int(row[3]) for row in acs)
    checks["county_context_acs_values_reconcile"] = bool(acs) and all(row[2] == row[3] for row in acs) and counts["acs_values"] > 0
    svi = duckdb_csv(database, SVI_EXPECTED_SQL, init)
    counts["svi_editions"] = {edition: {"county_rows": int(rows), "other_rows": int(other), "typed_rows": int(typed)} for edition, rows, other, typed in svi}
    checks["county_context_svi_rows_reconcile"] = len(svi) == 7 and all(row[1] == row[3] for row in svi)
    checks["county_context_svi_label_row_only_in_2000"] = [(row[0], row[2]) for row in svi if row[2] != "0"] == [("2000", "1")]
    return {"checks": checks, "counts": counts}


def fingerprint(database: str, query: str) -> list[list[str]]:
    """Return a model's fingerprint, or a marker when the build skipped the model, so the report shows the failed build."""
    try:
        return duckdb_csv(database, query)
    except RuntimeError as error:
        return [["missing", str(error)[-200:]]]


# Each real build has its own run ID and folder with its bronze pins; the run lock and launcher wiring stay with the
# launcher package.
RUNS = catalog.STATE.parent / "analytics" / "dbt" / "runs"


@contextlib.contextmanager
def pinned_run(build: str, outcome: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Take a real transform run, pin bronze before one real build and verify it after; the run ID reaches the outcome before the pin."""
    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(4)}"
    outcome[f"{build}_run_id"] = run_id
    folder = RUNS / run_id
    folder.mkdir(parents=True, exist_ok=False)
    client = launcher_client()
    client.call(
        "acquire", {"domain": "transform", "run_id": run_id, "mode": "fixture" if TEST_REGISTRY else "real", "checkout": str(REPO_ROOT), "holder": "manual"}
    )
    principal = client.principal_run(run_id)
    CURRENT_RUN["id"] = run_id
    state: dict[str, Any] = {"run_id": run_id, "build_passed": False, "pins_verified": False}
    try:
        catalog.job("pins", ["pin", "--run", run_id])
        yield state
        catalog.job("pins", ["verify", "--run", run_id])
        state["pins_verified"] = True
        record = {"run_id": run_id, "build": build, "build_passed": state["build_passed"], "pins": str(folder / "pins.json"), "pins_verified": True}
        (folder / "run.json").write_text(json.dumps(record, indent=2) + "\n")
        client.call("finalize", {}, principal)
        client.call("release", {"record": str(folder / "run.json")}, principal, timeout=300)
    except BaseException:
        # A failed run keeps its lock until the owner releases it after the launcher fenced its containers.
        with contextlib.suppress(launcher.ClientError):
            client.call("mark", {"state": "failed_retained"}, principal)
        raise
    finally:
        CURRENT_RUN.clear()


# The real stage's outcome as it runs, so a stage that stops still reaches the report.
REAL_PARTIAL: dict[str, Any] = {}


def real_stage(once: bool = False) -> dict[str, Any]:
    """Build the models from the catalog twice (once in an iteration run) and reconcile them with bronze."""
    outcome: dict[str, Any] = {"checks": {}, "counts": {}, "rebuild_checks_skipped": [], "docker_release": []}
    REAL_PARTIAL.clear()
    REAL_PARTIAL["outcome"] = outcome

    def rebuilt(name: str, *keys: str) -> None:
        """Compare the two builds' fingerprints; an iteration run names the check as skipped instead."""
        if once:
            outcome["rebuild_checks_skipped"].append(name)
        else:
            outcome["checks"][name] = all(outcome[f"real_{key}"] == outcome[f"real_again_{key}"] for key in keys)

    stored = ipps_file_labels.collect()
    outcome["checks"]["generator_reproduces_seeds"] = ipps_file_labels.committed_seeds() == ipps_file_labels.seeds(stored)
    database = f"{CONTAINER_OUT}/staging.duckdb"
    init = f"{CONTAINER_OUT}/real_attach.sql"
    builds = []
    if once:
        # No check reads a second build in an iteration run, and none is left over from an earlier run.
        shutil.rmtree(CASES / "real_again", ignore_errors=True)
    for run in ("real",) if once else ("real", "real_again"):
        (CASES / run).mkdir(parents=True, exist_ok=True)
        with pinned_run(run, outcome) as pinned:
            code, statuses = dbt_build(run, "lakehouse")
            failed = sorted(name for name, status in statuses.items() if not node_passes(name, status))
            outcome[f"{run}_release_copy_status"] = statuses.get(RELEASE_COPY_TEST)
            outcome["checks"][f"{run}_build_passes"] = pinned["build_passed"] = code == 0 and bool(statuses) and not failed
        outcome["checks"][f"{run}_pins_verified"] = pinned["pins_verified"]
        outcome[f"{run}_not_passing"] = failed
        builds.append([row[:6] for row in duckdb_csv(database, FILES_SQL)])
        outcome[f"{run}_occmix_fingerprint"] = duckdb_csv(
            database,
            "SELECT count(*)::VARCHAR, md5(string_agg(md5(to_json(s)), '' ORDER BY survey_row_key)) FROM int_occmix_survey_rows AS s;",
        )
        outcome[f"{run}_geography_fingerprints"] = {model: fingerprint(database, query) for model, query in GEOGRAPHY_FINGERPRINTS.items()}
        if run == "real" and not once:
            # Free the memory the first build left in Docker's VM before the second build; the catalog starts again.
            outcome["docker_release"].append(catalog.release())
            catalog.up()
    if once:
        outcome["rebuild_checks_skipped"].append("real_rebuild_identical")
    else:
        outcome["checks"]["real_rebuild_identical"] = builds[0] == builds[1]
    outcome["memory_budgets"] = BUDGETS
    rebuilt("occmix_real_rebuild_identical", "occmix_fingerprint")
    rebuilt("geography_real_rebuild_identical", "geography_fingerprints")
    geography = geography_real(database, init)
    outcome["checks"].update(geography["checks"])
    outcome["geography_counts"] = geography["counts"]
    county_retirements = county_retirements_real(database)
    outcome["checks"].update(county_retirements["checks"])
    outcome["county_retirement_counts"] = county_retirements["counts"]
    county_context = county_context_real(database, init)
    outcome["checks"].update(county_context["checks"])
    outcome["county_context_counts"] = county_context["counts"]
    income_labor = income_labor_real(database, init)
    outcome["checks"].update(income_labor["checks"])
    outcome["income_labor_counts"] = income_labor["counts"]
    county_health = county_health_real(database, init)
    outcome["checks"].update(county_health["checks"])
    outcome["county_health_counts"] = county_health["counts"]
    shortage = shortage_real(database, init)
    outcome["checks"].update(shortage["checks"])
    outcome["shortage_counts"] = shortage["counts"]
    validation = validation_real(database, init)
    outcome["checks"].update(validation["checks"])
    outcome["validation_counts"] = validation["counts"]
    status_sql = "SELECT text_layout || ' ' || twin_status, count(*)::VARCHAR FROM stg_bronze__twin_comparison GROUP BY 1 ORDER BY 1;"
    outcome["twin_statuses"] = dict(duckdb_csv(database, status_sql))
    held_sql = (
        "SELECT 'held ' || is_label_held || ', twin excluded ' || is_twin_excluded, count(*)::VARCHAR "
        "FROM stg_bronze__file_selection WHERE NOT is_selected GROUP BY 1 ORDER BY 1;"
    )
    outcome["not_selected"] = dict(duckdb_csv(database, held_sql))
    sheet_sql = "SELECT sheet_status, count(*)::VARCHAR FROM stg_bronze__sheet_selection GROUP BY 1 ORDER BY 1;"
    outcome["sheet_statuses"] = dict(duckdb_csv(database, sheet_sql))
    # conflicting-label: the FY 2020 correction-notice sheet and the FY 2019 proposed-rule sheets are selected.
    brz016_sql = (
        "SELECT left(member_sha256, 10) || ' ' || sheet_name, sheet_status FROM stg_bronze__sheet_selection "
        "WHERE (left(member_sha256, 10) = 'ac5ffd206e' AND sheet_name = 'CN 2020') "
        "OR (left(member_sha256, 10) = '6907b7e751' AND sheet_name IN ('FY19 NPRM', 'Variable Descriptions')) ORDER BY 1;"
    )
    outcome["checks"]["brz016_sheets_kept"] = duckdb_csv(database, brz016_sql) == [
        ["6907b7e751 FY19 NPRM", "kept"],
        ["6907b7e751 Variable Descriptions", "kept"],
        ["ac5ffd206e CN 2020", "kept"],
    ]
    # Hospital rows per POS file equal bronze's category 01 rows; every file has a period.
    model_pos = dict(duckdb_csv(database, "SELECT member_sha256, count(*)::VARCHAR FROM int_pos_hospital_snapshots GROUP BY 1 ORDER BY 1;"))
    bronze_pos_sql = (
        "SELECT _member_sha256, count(*)::VARCHAR FROM lakehouse.bronze.cms_provider_of_services "
        "WHERE lpad(trim(prvdr_ctgry_cd), 2, '0') = '01' GROUP BY 1 ORDER BY 1;"
    )
    bronze_pos = dict(duckdb_csv(database, bronze_pos_sql, init))
    outcome["checks"]["pos_hospital_rows_reconcile"] = bool(model_pos) and model_pos == bronze_pos
    pos_counts_sql = (
        "SELECT count(DISTINCT period_end)::VARCHAR, count(*)::VARCHAR, count(*) FILTER (WHERE county_fips IS NULL)::VARCHAR, "
        "count(*) FILTER (WHERE NOT is_state_or_dc)::VARCHAR, count(*) FILTER (WHERE is_veterans_affairs)::VARCHAR, "
        "count(*) FILTER (WHERE is_critical_access_by_ccn)::VARCHAR, count(*) FILTER (WHERE ccn IS NULL)::VARCHAR FROM int_pos_hospital_snapshots;"
    )
    names = ("periods", "rows", "no_county", "outside_states_dc", "veterans_affairs", "critical_access_by_ccn", "no_ccn")
    outcome["pos_counts"] = dict(zip(names, (int(value) for value in duckdb_csv(database, pos_counts_sql)[0]), strict=True))
    # CMI: rows per rule year and stage (the chosen-year and hold models are archived).
    cmi_files_sql = (
        "SELECT rule_fiscal_year::VARCHAR || ' ' || rule_stage || ' ' || coalesce(data_fiscal_year::VARCHAR, 'no data year'), "
        "count(DISTINCT member_sha256)::VARCHAR || ' files, ' || count(*)::VARCHAR || ' rows' FROM int_cmi_hospital_rows GROUP BY 1 ORDER BY 1;"
    )
    outcome["cmi_files"] = dict(duckdb_csv(database, cmi_files_sql))
    # Care Compare windows, holds, registry coverage and Hospital General Information releases.
    cc_counts_sql = (
        "SELECT 'timely', count(*)::VARCHAR FROM int_cc_timely_effective_windows UNION ALL "
        "SELECT 'maternal', count(*)::VARCHAR FROM int_cc_maternal_windows UNION ALL "
        "SELECT 'hcahps', count(*)::VARCHAR FROM int_cc_hcahps_windows UNION ALL "
        "SELECT 'hgi rows', count(*)::VARCHAR FROM int_hgi_hospital_releases UNION ALL "
        "SELECT 'hgi release dates with two files', count(DISTINCT release_date)::VARCHAR FROM int_hgi_hospital_releases WHERE release_file_count > 1;"
    )
    outcome["care_compare_counts"] = dict(duckdb_csv(database, cc_counts_sql))
    cc_holds_sql = "SELECT bronze_table || ' ' || hold_reason, sum(row_count)::VARCHAR FROM int_cc_window_holds GROUP BY 1 ORDER BY 1;"
    outcome["care_compare_holds"] = dict(duckdb_csv(database, cc_holds_sql))
    # Cost reports: reports per fiscal year and CCN-years with several reports (the measure model is outside silver).
    cost_sql = (
        "SELECT fiscal_year::VARCHAR, count(*)::VARCHAR || ' reports, ' || count(DISTINCT ccn)::VARCHAR || ' CCNs, ' "
        "|| count(*) FILTER (WHERE reports_in_fiscal_year > 1)::VARCHAR || ' in multi-report years, ' "
        "|| count(*) FILTER (WHERE NOT is_full_year)::VARCHAR || ' not a full year' FROM int_cost_reports GROUP BY 1 ORDER BY 1;"
    )
    outcome["cost_reports"] = dict(duckdb_csv(database, cost_sql))
    # Impact files: releases, CCNs and values per rule year (the measure model is outside silver).
    impact_sql = (
        "SELECT rule_fiscal_year::VARCHAR, count(DISTINCT member_sha256 || ':' || sheet_name)::VARCHAR || ' releases, ' "
        "|| count(DISTINCT ccn)::VARCHAR || ' CCNs, ' || count(*)::VARCHAR || ' values, ' "
        "|| count(*) FILTER (WHERE value_text = '.')::VARCHAR || ' dots' FROM int_impact_hospital_values GROUP BY 1 ORDER BY 1;"
    )
    outcome["impact_values"] = dict(duckdb_csv(database, impact_sql))
    outcome["impact_holds"] = duckdb_csv(database, "SELECT rule_fiscal_year::VARCHAR, ccn, hold_reason, hold_rows::VARCHAR FROM int_impact_holds ORDER BY ALL;")
    # Medicare inpatient: providers and DRG cells per data year (the measure model is outside silver).
    mup_sql = (
        "SELECT p.data_year::VARCHAR, count(*)::VARCHAR || ' providers, ' || count(*) FILTER (WHERE p.tot_benes IS NULL)::VARCHAR "
        "|| ' without totals, ' || coalesce(max(d.cells), 0)::VARCHAR || ' DRG cells' FROM int_mup_providers AS p LEFT JOIN "
        "(SELECT data_year, count(*) AS cells FROM int_mup_drg_discharges GROUP BY 1) AS d ON p.data_year = d.data_year GROUP BY 1 ORDER BY 1;"
    )
    outcome["mup_providers"] = dict(duckdb_csv(database, mup_sql))
    # The stored periods are those of the receipts in S3; the release may differ, because the load keeps the copy it published first.
    periods_sql = (
        "SELECT bronze_table, member_sha256, vintage, period_start::VARCHAR, period_end::VARCHAR FROM stg_bronze__geography_file_periods UNION ALL "
        "SELECT bronze_table, member_sha256, NULL, period_start::VARCHAR, period_end::VARCHAR FROM stg_bronze__ownership_release_periods UNION ALL "
        "SELECT 'cms_provider_of_services', member_sha256, NULL, period_start::VARCHAR, period_end::VARCHAR FROM stg_bronze__pos_file_periods;"
    )
    derived = file_periods.of_bucket()
    fields = ("bronze_table", "member_sha256", "vintage", "period_start", "period_end")
    expected_periods = sorted([row.get(field) or "" for field in fields] for rows in derived.values() for row in rows)
    outcome["checks"]["file_periods_reproduced_from_receipts"] = sorted(list(row) for row in duckdb_csv(database, periods_sql)) == expected_periods
    # Ownership: files, rows and events per table; the measure seed matches.
    ownership_sql = (
        "SELECT 'owners', count(DISTINCT member_sha256)::VARCHAR || ' files, ' || count(*)::VARCHAR || ' rows, ' "
        "|| count(*) FILTER (WHERE flags_published)::VARCHAR || ' in the flag layout, ' "
        "|| count(*) FILTER (WHERE private_equity_company_owner)::VARCHAR || ' private equity' FROM int_hospital_owner_rows "
        "UNION ALL SELECT 'enrollments', count(DISTINCT member_sha256)::VARCHAR || ' files, ' || count(*)::VARCHAR || ' rows, ' "
        "|| count(*) FILTER (WHERE ccn IS NULL)::VARCHAR || ' without a CCN, ' || count(*) FILTER (WHERE ccn <> ccn_published)::VARCHAR "
        "|| ' padded' FROM int_hospital_enrollment_rows "
        "UNION ALL SELECT 'changes_of_ownership', count(DISTINCT member_sha256)::VARCHAR || ' files, ' || count(*)::VARCHAR || ' rows, ' "
        "|| count(DISTINCT event_key)::VARCHAR || ' events, ' || count(*) FILTER (WHERE ccn_buyer IS NULL OR ccn_seller IS NULL)::VARCHAR "
        "|| ' with a value that is not a CCN' FROM int_change_of_ownership_rows;"
    )
    outcome["ownership"] = dict(duckdb_csv(database, ownership_sql))
    # HHS and ONC: rows, hospitals, weeks and suppressed cells; the measure seed against the registry, with
    # each HHS child's columns derived from the stored columns.json.
    hhs_onc_sql = (
        "SELECT 'hhs', count(*)::VARCHAR || ' rows, ' || count(DISTINCT hospital_pk)::VARCHAR || ' hospitals, ' "
        "|| count(DISTINCT collection_week)::VARCHAR || ' weeks, ' || count(*) FILTER (WHERE ccn IS NULL)::VARCHAR || ' without a CCN, ' "
        "|| sum(len(suppressed_fields))::VARCHAR || ' suppressed cells, ' || count(*) FILTER (WHERE is_corrected)::VARCHAR || ' corrected' "
        "FROM int_hhs_capacity_weeks "
        "UNION ALL SELECT 'onc_chpl_linkage', count(*)::VARCHAR || ' rows, ' || count(DISTINCT ccn)::VARCHAR || ' hospitals, ' "
        "|| count(*) FILTER (WHERE meets_criteria_for_promoting_interoperability_of_ehrs IS NULL)::VARCHAR || ' blank criterion, ' "
        "|| min(program_year)::VARCHAR || '-' || max(program_year)::VARCHAR FROM int_onc_chpl_linkage_rows "
        "UNION ALL SELECT 'onc_attestations', count(*)::VARCHAR || ' rows, ' || count(DISTINCT ccn)::VARCHAR || ' hospitals, ' "
        "|| min(program_year)::VARCHAR || '-' || max(program_year)::VARCHAR FROM int_onc_attestation_rows;"
    )
    outcome["hhs_onc"] = dict(duckdb_csv(database, hhs_onc_sql))
    state_sql = (
        "SELECT 'hcai_util', count(*)::VARCHAR || ' rows, ' || count(DISTINCT fac_no)::VARCHAR || ' facilities, ' "
        "|| count(*) FILTER (WHERE response_status = 'nonresponse')::VARCHAR || ' non-respondents, ' "
        "|| count(DISTINCT member_sha256)::VARCHAR || ' files' FROM int_hcai_util_facility_periods "
        "UNION ALL SELECT 'illinois', count(*)::VARCHAR || ' rows, ' || count(DISTINCT entity_id)::VARCHAR || ' entities, ' "
        "|| count(DISTINCT measure_id)::VARCHAR || ' measures' "
        "FROM int_illinois_report_card_values "
        "UNION ALL SELECT 'state_holds ' || bronze_table || ' ' || hold_reason, count(*)::VARCHAR "
        "FROM int_state_source_holds GROUP BY bronze_table, hold_reason "
        "UNION ALL SELECT 'reconcile hcai_util', "
        "((SELECT count(*) FROM stg_hcai_util_pages_csv) + (SELECT count(*) FROM stg_hcai_util_nonresponse_csv))::VARCHAR "
        "|| ' = ' || ((SELECT count(*) FROM int_hcai_util_facility_periods) + (SELECT count(*) FROM int_state_source_holds "
        "WHERE bronze_table IN ('hcai_util_pages_csv', 'hcai_util_nonresponse_csv')))::VARCHAR "
        "UNION ALL SELECT 'reconcile illinois', (SELECT count(*) FROM stg_illinois_report_card_csv)::VARCHAR || ' = ' || "
        "((SELECT count(*) FROM int_illinois_report_card_values) + (SELECT count(*) FROM int_state_source_holds "
        "WHERE bronze_table = 'illinois_report_card_csv'))::VARCHAR;"
    )
    outcome["state_sources"] = dict(duckdb_csv(database, state_sql))
    outcome["occmix_periods"] = duckdb_csv(
        database,
        "SELECT year(survey_end_date)::VARCHAR, is_deleted::VARCHAR, count(*)::VARCHAR, count(DISTINCT member_sha256)::VARCHAR "
        "FROM int_occmix_survey_rows GROUP BY ALL ORDER BY ALL;",
    )
    outcome["occmix_holds"] = duckdb_csv(database, "SELECT hold_reason, count(*)::VARCHAR FROM int_occmix_survey_rows GROUP BY ALL ORDER BY ALL;")
    occmix_counts = duckdb_csv(
        database,
        "SELECT (SELECT count(*) FROM int_occmix_survey_rows)::VARCHAR, count(*)::VARCHAR "
        "FROM int_occmix_file_rows r JOIN int_occmix_file_layouts l USING (bronze_table, member_sha256, sheet_name) "
        "WHERE l.is_survey_layout AND l.repeated_fields = 0 AND r.source_row_number > l.header_row_number;",
    )[0]
    outcome["checks"]["occmix_source_rows_reconcile"] = int(occmix_counts[0]) > 0 and occmix_counts[0] == occmix_counts[1]
    bronze = unprefixed(duckdb_csv(database, bronze_counts_query(), init), "lakehouse.bronze.")
    # Bronze loads one copy per file, so its objects equal the distinct files; the copies table lists every copy.
    model_sql = (
        "SELECT f.bronze_table, count(*)::VARCHAR, count(*)::VARCHAR, sum(f.row_count)::VARCHAR, sum(f.copy_count)::VARCHAR "
        "FROM stg_bronze__files f GROUP BY 1 ORDER BY 1;"
    )
    models = {row[0]: row[1:] for row in duckdb_csv(database, model_sql)}
    copies_sql = "SELECT table_name, count(*)::VARCHAR FROM lakehouse.bronze.stored_copies GROUP BY 1 ORDER BY 1;"
    stored_copies = dict(duckdb_csv(database, copies_sql, init))
    views = {table: values[0] for table, values in unprefixed(duckdb_csv(database, view_rows_query(), init), "stg_").items()}
    for table in TABLES:
        objects, distinct, rows = bronze[table]
        copies = stored_copies.get(table, "0")
        outcome["counts"][table] = {
            "objects": int(objects),
            "distinct_files": int(distinct),
            "distinct_rows": int(rows),
            "copies": int(copies),
            "view_rows": int(views[table]) if table in views else None,
        }
        # A table whose staging view is deferred has no view to count: its copies still reconcile with bronze.
        outcome["checks"][f"{table}_reconciles"] = models.get(table) == [objects, distinct, rows, copies] and (table not in views or views[table] == rows)
    return outcome


PREFLIGHT_WAIT = 5.0


def preflight_launcher() -> str | None:
    """Decide on one ping whether the staging run may start: the refusal text, else None. It makes one exchange with a running launcher, never
    starts one and never retries, so it creates no attempt, allocation or run."""
    client = launcher.load_client(TEST_REGISTRY, start=False)
    limit = client.config.timings.slow_exchange
    begun = time.monotonic()
    try:
        client.bounded_call("ping", {}, {"kind": "any"}, client.next_id(), PREFLIGHT_WAIT)
    except (FileNotFoundError, ConnectionRefusedError):
        return (
            f"refused before any build: the launcher is not running (nothing answers at {client.config.socket_path}). "
            "Start it with `.venv/bin/python -m orchestration.launcher status`, then run again."
        )
    except (launcher.ClientError, OSError) as error:
        spent = time.monotonic() - begun
        what = f"did not answer a ping within {PREFLIGHT_WAIT:g} s ({spent:.2f} s spent)" if isinstance(error, TimeoutError) else f"failed a ping ({error})"
    else:
        spent = time.monotonic() - begun
        if spent <= limit:
            return None
        what = f"took {spent:.2f} s to answer one ping (limit {limit:g} s)"
    try:
        size = f"{client.config.registry.state_file.stat().st_size / 1e6:.1f} MB"
    except OSError:
        size = "of unknown size"
    return (
        f"refused before any build: the launcher {what}. registry.json is {size}. One fix to try is compaction: the launcher moves finished records "
        "older than 1 hour to its history folder once the file passes 1 MB (registry history)."
    )


def main() -> int:
    """Run the fixture cases (unless --real-only), then the real stage when asked, and write the report."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--real", action="store_true", help="also build from the real bronze tables, twice")
    parser.add_argument(
        "--real-only", action="store_true", help="only the real builds and their checks; use when no fixture input or expectation changed [548]"
    )
    parser.add_argument(
        "--real-once", action="store_true", help="one real build, no rebuild comparison: an iteration run, not commit evidence; implies --real [695] [697]"
    )
    parser.add_argument("--workers", type=int, default=4, help="fixture cases built at once; 1 is serial; capped by memory and cores [687] [688]")
    parser.add_argument("--test-registry", help="a test registry folder (for tests of this runner only)")
    parser.add_argument(
        "--check-queries",
        action="store_true",
        help="only the host checks (reader query table coverage, period generator receipts, allocation retry); no container, no build",
    )
    args = parser.parse_args()
    if args.check_queries:
        outcome = query_coverage_checks() | period_receipt_checks() | allocation_checks()
        for name, ok in outcome.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}\n")
        sys.stdout.write(f"staging e2e query coverage: {sum(outcome.values())} of {len(outcome)} passed\n")
        return 0 if all(outcome.values()) else 1
    global TEST_REGISTRY
    TEST_REGISTRY = catalog.TEST_REGISTRY = args.test_registry
    refusal = preflight_launcher()
    if refusal:
        sys.stderr.write(refusal + "\n")
        return 2
    real = args.real or args.real_only or args.real_once
    mode = "iteration" if args.real_once or args.real_only else ("full" if args.real else "fixture_only")
    dbt_at_start = dbt_tree_sha256()
    snapshot_dbt()
    catalog.up()
    install_packages()
    report: dict[str, Any] = {"started_at": datetime.now(UTC).isoformat(timespec="seconds"), "image": "hai-analytics:duckdb1.5.6-dbt1.11.15"}
    report["mode"] = mode
    report["fixture"] = {} if args.real_only else fixture_scenarios(max(1, args.workers))
    report["fixture_evidence"] = {**FIXTURE_EVIDENCE, "workers_requested": args.workers, "case_seconds": dict(sorted(CASE_SECONDS.items()))}
    if args.real_only:
        report["fixture_skipped"] = "--real-only: the fixture cases did not run; cite the last full pass for them"
    if real:
        try:
            report["real"] = real_stage(once=args.real_once)
            report["real"]["checks"]["real_stage_completed"] = True
        except Exception as error:
            # A stopped pin, build or verify still writes the report with what ran and the run ID.
            report["real"] = REAL_PARTIAL.get("outcome") or {"checks": {}}
            report["real"]["error"] = f"{type(error).__name__}: {error}"
            report["real"]["checks"]["real_stage_completed"] = False
        # The heavy run is over: free Docker's VM memory for the next one, unless another project's containers run.
        # A cleanup failure is recorded and never stops the report.
        try:
            report["real"].setdefault("docker_release", []).append(catalog.release())
            report["real"]["checks"]["docker_release_completed"] = True
        except Exception as error:
            report["real"]["docker_release_error"] = f"{type(error).__name__}: {error}"
            report["real"]["checks"]["docker_release_completed"] = False
    # The code under test must be the code at the start: an edit during the run fails it.
    report["dbt_tree_sha256"] = dbt_at_start
    checks = dict(report["fixture"]) | (report["real"]["checks"] if real else {}) | {"dbt_unchanged_during_run": dbt_tree_sha256() == dbt_at_start}
    # Launch records in a fixed order: case, then launch order.
    BUDGETS.sort(key=lambda item: (str(item.get("case")), int(item.get("launch", 0))))
    report["passed"] = sum(checks.values())
    report["total"] = len(checks)
    results = CASES / "base/target/run_results.json"
    # With --real-only the folder of the base case is the one an earlier run left, so it says nothing about this run.
    if not args.real_only and results.exists():
        report["dbt_version"] = json.loads(results.read_text())["metadata"]["dbt_version"]
        report["dbt_adapter"] = dbt_adapter("base")
    REPORTS.mkdir(parents=True, exist_ok=True)
    path = REPORTS / f"report_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}.json"
    path.write_text(json.dumps(report, indent=2) + "\n")
    for name, ok in checks.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}\n")
    note = "; iteration run: not commit evidence" if mode == "iteration" else ""
    sys.stdout.write(f"staging e2e ({mode}): {report['passed']} of {report['total']} passed; report {path.relative_to(REPO_ROOT)}{note}\n")
    return 0 if report["passed"] == report["total"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
