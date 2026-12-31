"""E2E for the column classification map and check (config/lakehouse/column_classification.json).

Run from the repository root: ``.venv/bin/python -m scripts.lakehouse.run_column_classification_e2e``. No Docker, catalog or AWS service is used. Cases:

1. The map is compared as text: every edit of it is refused and only the text that --write gives passes. A new treated policy column is a new entry.
2. The real command refuses a map that lacks a new reader of a mapped bronze column.
3. A published column with a mapped carrier name in an unlisted model fails, and so does a classification that differs from the publish contract.
4. A pseudonym output in any publish contract fails (both check and --write).
5. The current tree passes, and --write twice gives the same bytes.
6. DuckDB answers which models read a mapped column: each review model of ``REVIEW_MODELS`` is listed as a reader or is not. A model that DuckDB cannot bind,
   that reads a file or a table outside dbt, or that has two outputs of one name fails by name.
7. A join is a carrier only of the source whose column it reads, and a copy of a carrier is a carrier.
8. A pseudonym output beside ``select *`` fails in each layer and in every query form of ``NAME_FORMS``: the check has the output names that DuckDB gives.
9. A published carrier without a classification fails.
10. A marker in every value of the policy file fails the check or changes nothing, and no message holds it. The same holds for each value of ``WRONG_VALUES``
    in each kind of field and for a file that is not JSON. The column names follow the bronze header rule.
11. A read that a model chooses when it runs is listed, models in a circle are refused by name, and a plan entry that is not a column and a step that names no
    table fail.
12. Every file that the compiled manifest lists and every file that the check imports or opens selects the check group that runs it.
13. A published table is found by the name of its table: a dbt alias or a model version hides nothing. A node that is no table or view of its query is refused.
14. Every row of ``REFERENCES`` and the policy names, broken in each way (``BROKEN_NAMES``), stop the check before any model is built, and --write writes
    nothing. So does each form of ``COLUMN_FORMS`` for the name of a column in each input. Every name set of the inputs is a side of a row. Two equal keys of
    a JSON file and two equal columns of a seed are refused without the name.
15. Each file that the check reads and that is no text, and each seed whose rows cannot be read, is refused with its path. The refusal and the errors attached
    to it hold nothing of the content.
16. The module reads files in one function, raises only ``Refusal`` outside a handler, and nothing that the check runs after ``read_inputs`` can reach a file,
    a loader or the lower-case step for names.
17. A pseudonym output is followed under the name that the bronze load gives it, and an output with the bronze name of a kept column is refused.
18. What DuckDB refuses is a line with the seed or the model and the class of the error, without the text of the type or the query.

The report in ``data/e2e/column_classification/`` holds outcomes only.
"""

from __future__ import annotations

import ast
import contextlib
import copy
import csv
import io
import json
import re
import shutil
import sys
import tempfile
import traceback
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import pseudonym_core
from scripts.acquisition import raw_root
from scripts.lakehouse import (
    bronze,
    bronze_consumer_columns,
    bronze_consumer_declare,
    column_classification,
    dbt_package_archive,
    geography_file_periods,
    person_fields,
)
from scripts.process import CompletedProcess, LaunchPool, run_command
from scripts.quality import ci_groups

ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILES = (*column_classification.FILES, column_classification.CONTRACT, dbt_package_archive.RECORD.as_posix())
# The list that the bronze table map also reads while the raw read is on (``HAI_READ_RAW_ROOT=true``).
RAW_READ = bronze.RAW_READ.as_posix()
# The list that the period rules of the files read when they are imported. The check takes nothing from it.
READ_AT_IMPORT = geography_file_periods.REVIEWED_LIST.relative_to(ROOT).as_posix()
# Each JSON file that the check reads and the way to an object inside it.
JSON_FILES: dict[str, tuple[str | int, ...]] = {
    column_classification.POLICIES: ("tables",),
    column_classification.CONSUMERS: ("tables",),
    column_classification.BRONZE_TABLES: ("tables", 0),
    column_classification.SILVER_PUBLISH: ("publish",),
    column_classification.SILVER_COLUMNS: ("models",),
    column_classification.GOLD_CONTRACT: ("facts",),
    column_classification.FEATURES_PUBLISH: ("publish", "tables"),
    dbt_package_archive.RECORD.as_posix(): ("archive",),
}
PLANTED = "Zz planted value"
PLANTED_NAME = "zz_planted_value"
PLANTED_NUMBER = 7430192658
# Values that are wrong for the use of a field, each with the marker or its number where the form can hold one.
WRONG_VALUES: dict[str, Any] = {
    "pattern of an unknown group": f"(?P={PLANTED_NAME})",
    "pattern with a number too large": f"{PLANTED_NAME}{{99999999999}}",
    "pattern nested too deep": PLANTED_NAME + "(" * 20_000,
    "text with half a character": f"{PLANTED}\ud800",
    "empty text": "",
    "list": [PLANTED],
    "empty list": [],
    "object": {PLANTED: PLANTED},
    "empty object": {},
    "number": PLANTED_NUMBER,
    "number too large": PLANTED_NUMBER * 10**400,
    "endless number": float("inf"),
    "truth value": True,
    "nothing": None,
}
# Types of a seed column and queries of a model that DuckDB refuses, each with the marker. A query stands beside the class of its error.
WRONG_ENGINE_TYPES: dict[str, Any] = {
    "unknown": PLANTED_NAME,
    "of_two_words": PLANTED,
    "with_half_a_character": f"{PLANTED_NAME}\ud800",
    "with_a_wrong_default": f"varchar default {PLANTED_NAME}",
    "list": [PLANTED_NAME],
}
WRONG_QUERIES = {
    "an_unknown_column": (f"select {PLANTED_NAME}", "BinderException"),
    "an_unknown_table": (" ".join(["select * from", PLANTED_NAME]), "CatalogException"),
    "an_unknown_function": (f"select {PLANTED_NAME}(1)", "CatalogException"),
    "a_wrong_value": (f"select '{PLANTED}'::integer as n", "ConversionException"),
    "wrong_syntax": (f"{PLANTED_NAME} select", "ParserException"),
    "half_a_character": (f"select '{PLANTED}\ud800' as n", "TypeError"),
}
# Files that are not JSON or that JSON cannot read.
WRONG_FILES = {
    "no JSON": f'{{"{PLANTED}": {PLANTED}}}'.encode(),
    "no UTF-8": f'{{"{PLANTED}": "'.encode() + b'\xff"}',
    "nested too deep": f'{{"{PLANTED}": '.encode() + b"[" * 200_000,
    "too many digits": f'{{"{PLANTED}": {str(PLANTED_NUMBER) * 500}}}'.encode(),
    "a list": json.dumps([PLANTED]).encode(),
}
OWNER = "cms_hospital_owners.associate_id_owner"
NPI = "onc_pi_attestations_csv.npi"
PSEUDONYM = "owner_person_pseudonym"
# Outputs that a policy may name and that the bronze load stores as ``PSEUDONYM``.
PSEUDONYM_SPELLINGS = ("owner_person_pseudonym", "owner__person_pseudonym", "owner_person_pseudonym_", "owner___person__pseudonym__")
SHORT_NAMES = {
    "@owners": "{{ ref('int_hospital_owner_rows') }}",
    "@npi_join": "from {{ ref('int_onc_attestation_rows') }} as a inner join {{ ref('int_hospital_enrollment_rows') }} as b on a.ccn = b.ccn",
    "@base": "{{ ref('int_review_base') }}",
}
# Model path under dbt/models to its SQL (with the short names of SHORT_NAMES) and the mapped column that it reads ("" when it reads none). All of them are
# compiled in one scratch project.
REVIEW_MODELS = {
    "silver/intermediate/int_review_one_step": ("with x as (select * from @owners) select associate_id_owner as owner_code from x", OWNER),
    "silver/intermediate/int_review_two_steps": (
        "with x as (select * from @owners), y as (select * from x) select y.associate_id_owner as owner_code from y",
        OWNER,
    ),
    "silver/intermediate/int_review_excluded_step": ("with x as (select * exclude (associate_id_owner) from @owners) select * from x", ""),
    "silver/intermediate/int_review_excluded_only": ("select * exclude (associate_id_owner) from @owners", ""),
    "silver/intermediate/int_review_other_columns_of_a_step": ("with x as (select * from @owners) select enrollment_id from x", ""),
    "silver/intermediate/int_review_replaced": ("select * replace ('n' as associate_id_owner) from @owners", ""),
    "silver/intermediate/int_review_replaced_reader": ("select associate_id_owner as owner_code from {{ ref('int_review_replaced') }}", ""),
    "silver/intermediate/int_review_duplicate_after": ("select *, 'n' as associate_id_owner from @owners", OWNER),
    "silver/intermediate/int_review_duplicate_reader": ("select associate_id_owner as owner_code from {{ ref('int_review_duplicate_after') }}", OWNER),
    "silver/intermediate/int_review_duplicate_before": ("select 'n' as associate_id_owner, * from @owners", OWNER),
    "silver/intermediate/int_review_duplicate_in_a_step": (
        "with x as (select 'n' as associate_id_owner, * from @owners) select associate_id_owner_1 as owner_code from x",
        OWNER,
    ),
    "silver/intermediate/int_review_step_alias": (
        "select * from (select enrollment_id, associate_id_owner from @owners) as u (associate_id_owner)",
        OWNER,
    ),
    "silver/intermediate/int_review_whole_row": ("select to_json(o) as owner_code from @owners as o", OWNER),
    "silver/intermediate/int_review_unpacked": ("select to_json(row(*columns(*))) as owner_code from @owners", OWNER),
    "silver/intermediate/int_review_schema_row": ("select to_json(main.int_hospital_owner_rows) as owner_code from @owners", OWNER),
    "silver/intermediate/int_review_natural_join": (
        "select o.enrollment_id from @owners as o natural join (select 'first' as associate_id_owner) as n",
        OWNER,
    ),
    "silver/intermediate/int_review_distinct_count": ("select count(*) as row_total from (select distinct * from @owners) as d", OWNER),
    "silver/intermediate/int_review_union_step": (
        "with x as (select 'n' as owner_name union all by name select * from @owners) select associate_id_owner as owner_code from x",
        OWNER,
    ),
    "silver/intermediate/int_review_struct": ("select enrollment_id, {'code': associate_id_owner} as associate_id_owner from @owners", OWNER),
    "silver/intermediate/int_review_struct_field": ("select associate_id_owner.code as owner_code from {{ ref('int_review_struct') }}", OWNER),
    "silver/intermediate/int_review_staging_row": ("select to_json(o) as owner_code from {{ ref('stg_cms_hospital_owners') }} as o", OWNER),
    "silver/intermediate/int_review_staging_copy": ("select * from {{ ref('stg_cms_hospital_owners') }}", OWNER),
    "silver/intermediate/int_review_copy_reader": ("select enrollment_id from {{ ref('int_review_staging_copy') }}", ""),
    "silver/staging/stg_review_bronze_row": ("select to_json(row(*columns(*))) as owner_code from {{ source('bronze', 'cms_hospital_owners') }}", OWNER),
    "features/int_review_pattern": ("select columns('assoc.*') from {{ ref('fct_hospital_owner_release') }}", OWNER),
    "silver/intermediate/int_review_npi_read": ("select a.npi, b.enrollment_id @npi_join", NPI),
    "silver/intermediate/int_review_npi_other": ("select b.npi, a.attestation_year @npi_join", ""),
    "silver/intermediate/int_review_star_silver": ("select *, 'n' as provider_pseudonym from {{ ref('int_hai_hospital_windows') }}", ""),
    "gold/dimensions/dim_review_star_gold": ("select *, 'n' as provider_pseudonym from {{ ref('dim_date') }}", ""),
    "features/int_review_star_features": ("select *, 'n' as provider_pseudonym from {{ ref('int_hospital_spine') }}", ""),
    "silver/intermediate/int_review_pseudonym_read": ("select owner_person_pseudonym as owner_code from {{ ref('stg_cms_hospital_owners') }}", ""),
    "silver/staging/stg_review_missing_column": ("select review_missing from {{ source('bronze', 'cms_hospital_owners') }}", ""),
    "silver/intermediate/int_review_missing_input": ("select review_missing from {{ ref('stg_review_missing_column') }}", ""),
    "silver/intermediate/int_review_file": ("select * from read_csv('dbt/seeds/acs_variable_map.csv')", ""),
    "silver/staging/stg_review_load_column": ("select _release_id from {{ source('bronze', 'svi') }}", ""),
    "silver/intermediate/int_review_outside": ("select * from review_outside", ""),
}
LISTED, NUMBERED, SCANNED, VALUES, CLEAN = "listed", "numbered", "scanned", "values", "clean"
STEP = "with s as (select ccn, source_id as provider_pseudonym from @base)"
# Query form to its SQL (@base is the review base model, @step the step before) and what the check must say of it. A listed form has the output
# provider_pseudonym in DuckDB, a numbered one has two outputs of one name, a scanned one reads a model that dbt does not list as its input and one of values
# takes its output names from the rows.
NAME_FORMS = {
    "star_beside_a_name": ("select *, 1 as provider_pseudonym from @base", {LISTED}),
    "union_by_name": ("select ccn from @base union all by name select source_id as provider_pseudonym from @base", {LISTED}),
    "union_by_name_star": ("@step select source_id from @base union all by name select * from s", {LISTED}),
    "union_by_name_nested": (
        "@step select * from (select ccn from @base union all by name (select source_id from @base union all by name select * from s)) as u",
        {LISTED},
    ),
    "rename": ("select * rename (source_id as provider_pseudonym) from @base", {LISTED}),
    "rename_in_a_step": ("with r as (select b.* rename (b.source_id as provider_pseudonym) from @base as b) select * from r", {LISTED}),
    "replace": ("@step select * replace ('n' as provider_pseudonym) from s", {LISTED}),
    "replace_with_a_struct": ("select * replace (unnest(person) as source_id) from @base", {LISTED}),
    "qualified_exclude": ("@step select * exclude (s.ccn) from s", {LISTED}),
    "derived_alias": ("select * from (select source_id from @base) as d (provider_pseudonym)", {LISTED}),
    "derived_alias_of_a_star": ("select * from (select * from @base) as d (first_key, provider_pseudonym)", {LISTED}),
    "derived_alias_that_repeats_a_name": (
        "@step select * from (select ccn, provider_pseudonym from s) as d (provider_pseudonym)",
        {LISTED},
    ),
    "cte_alias": ("with d (provider_pseudonym) as (select source_id from @base) select * from d", {LISTED}),
    "cte_alias_of_fewer_columns": ("with d (first_key) as (select ccn, source_id as provider_pseudonym from @base) select * from d", {LISTED}),
    "cte_alias_that_repeats_a_name": ("@step, d (provider_pseudonym) as (select ccn, provider_pseudonym from s) select * from d", {LISTED}),
    "cte_alias_over_star": ("with d (first_key, provider_pseudonym) as (select * from @base) select * from d", {LISTED}),
    "table_alias": ("select * from @base as d (first_key, provider_pseudonym)", {LISTED}),
    "columns": ("@step select columns('provider.*') from s", {LISTED}),
    "columns_in_a_step": ("@step, c as (select columns(*) from s) select ccn, c.* exclude (ccn) from c", {LISTED}),
    "columns_in_a_union": ("@step select ccn from s union all by name select max(columns(*)) from s", {LISTED}),
    "columns_name_built_from_a_pattern": ("""@step select coalesce(columns('(provider)_(.*)'), 'n') as "\\1_\\2" from s""", {LISTED}),
    "star_filter": ("@step select * like 'provider%' from s", {LISTED}),
    "unnest_struct": ("select unnest(person) from @base", {LISTED}),
    "struct_star": ("select person.* from @base", {LISTED}),
    "positional_reference": ("@step select #2 from s", {LISTED}),
    "values_alias": ("select * from (values ('s')) as v (provider_pseudonym)", {LISTED}),
    "table_function": ("select * from unnest(['s']) as v (provider_pseudonym)", {LISTED}),
    "unpivot": ("select * from (select ccn, source_id from @base) unpivot (provider_pseudonym for field in (source_id))", {LISTED}),
    "pivot": (
        "select * from (pivot (select 'provider_pseudonym' as name, source_id from @base) on name in ('provider_pseudonym') using max(source_id))",
        {LISTED},
    ),
    "pivot_on_values": ("select * from (pivot (select ccn, 'provider_pseudonym' as name, source_id from @base) on name using max(source_id))", {VALUES}),
    "pivot_on_values_in_a_step": (
        "with p as (pivot (select ccn, 'provider_pseudonym' as name, source_id from @base) on name using max(source_id)) select * from p",
        {VALUES},
    ),
    "recursive": (
        "with recursive r as (select 1 as provider_pseudonym union all select provider_pseudonym + 1 from r where provider_pseudonym < 2) select * from r",
        {LISTED},
    ),
    "copy_of_a_form": ("select * from {{ ref('int_review_form_columns') }}", {LISTED}),
    "excluded_and_added": ("@step select * exclude (ccn), ccn from s", {LISTED}),
    "duplicate_name": ("@step select *, ccn as ccn from s", {LISTED, NUMBERED}),
    "duplicate_name_in_a_join": ("@step select a.*, b.* from s as a cross join s as b", {LISTED, NUMBERED}),
    "duplicate_name_from_a_rename": ("@step select 1 as first_key, * rename (ccn as first_key) from s", {LISTED, NUMBERED}),
    "table_named_in_a_text": ("select source_id as provider_pseudonym from query_table('int_review_base')", {LISTED, SCANNED}),
    "excluded": ("@step select * exclude (provider_pseudonym) from s", {CLEAN}),
    "unpacked_columns": ("select ccn, md5(to_json(row(*columns(*)))::varchar) as published_hash from @base", {CLEAN}),
    "columns_behind_named_outputs": ("@step, c as (select columns(*) from s) select c.ccn from c", {CLEAN}),
    "unnest_list": ("select ccn, unnest([source_id]) as source_id from @base", {CLEAN}),
}
REVIEW_MODELS["silver/intermediate/int_review_base"] = ("select 1 as ccn, 's' as source_id, {'provider_pseudonym': 's'} as person", "")
# Models whose table has another name than the model, or whose source has another name than its table.
REVIEW_MODELS |= {
    "silver/intermediate/int_review_alias_carrier": (
        "{{ config(alias='int_review_alias_table') }} select associate_id_owner, 'n' as provider_pseudonym from @owners",
        OWNER,
    ),
    "silver/intermediate/int_review_alias_reader": ("select associate_id_owner as owner_code from {{ ref('int_review_alias_carrier') }}", OWNER),
    "silver/intermediate/int_review_cells_reader": ("select cells from {{ source('review', 'review_cells') }}", ""),
    "silver/intermediate/int_review_seed_copy": ("select * from {{ ref('review_codes') }}", ""),
    "silver/intermediate/int_review_ephemeral": ("{{ config(materialized='ephemeral') }} select associate_id_owner from @owners", ""),
    "silver/intermediate/int_review_ephemeral_reader": ("select associate_id_owner as owner_code from {{ ref('int_review_ephemeral') }}", ""),
    "silver/intermediate/int_review_incremental": ("{{ config(materialized='incremental') }} select associate_id_owner as owner_code from @owners", ""),
    "silver/intermediate/int_review_catalog_step": ("select table_name from duckdb_tables()", ""),
    "silver/intermediate/int_review_generated_rows": ("select r.range as row_number from range(3) as r", ""),
}
# Other files of the scratch dbt project: a model with versions, a snapshot, a seed whose YAML names one of its columns and the sources of the models above.
REVIEW_FILES = {
    "models/silver/intermediate/int_review_versioned_v1.sql": "select associate_id_owner from @owners",
    "models/silver/intermediate/int_review_versioned_v2.sql": "select 'n' as provider_pseudonym",
    "models/silver/intermediate/_review__versions.yml": "models:\n  - name: int_review_versioned\n    versions: [{v: 1}, {v: 2}]\n",
    "snapshots/_review__snapshots.yml": (
        "snapshots:\n  - name: review_snapshot\n    relation: ref('int_hospital_owner_rows')\n"
        "    config: {unique_key: owner_row_key, strategy: check, check_cols: all}\n"
    ),
    "seeds/review_codes.csv": "review_code,provider_pseudonym\na,b\n",
    "seeds/_review__seeds.yml": "seeds:\n  - name: review_codes\n    columns:\n      - name: review_code\n",
    "models/silver/staging/_review__sources.yml": (
        "sources:\n  - name: review\n    database: lakehouse\n    schema: bronze\n    tables:\n"
        "      - name: review_cells\n        identifier: hcai_util_workbook_sheet_rows\n"
    ),
}
# Published tables of these models by the name of the table.
REVIEW_TABLES = ("int_review_alias_table", "int_review_versioned_v2", "int_review_versioned_v1", "int_review_seed_copy")
REVIEW_MODELS |= {f"silver/intermediate/int_review_form_{form}": (sql.replace("@step", STEP), "") for form, (sql, _) in NAME_FORMS.items()}
# Contract file to the review models it publishes, each with a merge key that names no mapped column.
REVIEW_PUBLISHED = {
    column_classification.SILVER_PUBLISH: (
        "int_review_excluded_step",
        "int_review_excluded_only",
        "int_review_step_alias",
        "int_review_npi_read",
        "int_review_npi_other",
        "int_review_staging_copy",
        "int_review_star_silver",
        *(f"int_review_form_{form}" for form in NAME_FORMS),
        *REVIEW_TABLES,
    ),
    column_classification.GOLD_CONTRACT: ("dim_review_star_gold",),
    column_classification.FEATURES_PUBLISH: ("int_review_star_features",),
}
# Runs the check of this repository and prints the repository files that it imported or opened. The compile opens the dbt files in a process of its own.
OPENED_FILES = """
import json, sys
from pathlib import Path
opened = set()
sys.addaudithook(lambda event, args: opened.add(str(args[0])) if event == "open" and not isinstance(args[0], int) else None)
from scripts.lakehouse import column_classification
code = column_classification.main([])
opened |= {str(module.__file__) for module in list(sys.modules.values()) if getattr(module, "__file__", None)}
inside = {Path(name).absolute() for name in opened}
root = Path.cwd()
files = sorted(path.relative_to(root).as_posix() for path in inside if path.is_relative_to(root))
sys.stdout.write("\\n" + json.dumps({"code": code, "files": files}))
"""


def copy_inputs(destination: Path, include_dbt: bool = False) -> None:
    """Copy the configuration and contract inputs (and optionally the dbt project) into a scratch root."""
    if include_dbt:
        dbt_package_archive.copy_project(ROOT / "dbt", destination / "dbt")
    for relative in (*CONFIG_FILES, RAW_READ):
        source = ROOT / relative
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)


def run_cli(arguments: list[str]) -> tuple[int, str]:
    """Run column_classification.main with captured stdout and stderr. An error that leaves the command is the text that Python prints and code 1."""
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        try:
            code = column_classification.main(arguments)
        except Exception:
            traceback.print_exc()
            code = 1
    return code, stdout.getvalue() + stderr.getvalue()


def edit_json(path: Path, change: Callable[[dict[str, Any]], None]) -> None:
    """Rewrite one JSON file with a change applied."""
    document = json.loads(path.read_text())
    change(document)
    path.write_text(json.dumps(document, indent=2) + "\n")


def add_review_models(scratch: Path) -> None:
    """Write the review models into the scratch dbt project and publish the listed ones."""
    for name, text in {**{f"models/{model}.sql": sql for model, (sql, _) in REVIEW_MODELS.items()}, **REVIEW_FILES}.items():
        for short, reference in SHORT_NAMES.items():
            text = text.replace(short, reference)
        (scratch / "dbt" / name).parent.mkdir(exist_ok=True)
        (scratch / "dbt" / name).write_text(text.rstrip("\n") + "\n")
    for contract, tables in REVIEW_PUBLISHED.items():
        path = scratch / contract
        document = json.loads(path.read_text())
        document["publish"]["tables"] |= {table: {"merge_key": ["review_key"]} for table in tables}
        if contract == column_classification.GOLD_CONTRACT:
            document["dimensions_and_bridges"] |= {table: {"grain": "review_key"} for table in tables}
        path.write_text(json.dumps(document, indent=2) + "\n")


def entry_of(derivation: column_classification.Derivation, name: str) -> dict[str, Any]:
    """The derived entry of one column, by its table and name."""
    table, column = name.split(".")
    entry: dict[str, Any] = derivation.tables[table]["columns"][column]
    return entry


def added_readers(derivation: column_classification.Derivation, name: str) -> set[str]:
    """The review models that the derived map lists as readers of one mapped column."""
    return {model for model in entry_of(derivation, name)["models"] if "_review_" in model}


def carriers(derivation: column_classification.Derivation, name: str) -> set[str]:
    """The published tables that the derived map lists for one mapped column."""
    return {f"{item['layer']}.{item['model']}" for item in entry_of(derivation, name)["published_columns"]}


def name_form_outcomes(lines: list[str]) -> dict[str, bool]:
    """Case 8 for each query form: what the check says of a published model."""
    out: dict[str, bool] = {}
    for form, (_, expected) in NAME_FORMS.items():
        model = f"int_review_form_{form}"
        own = [f": {line}" for line in lines if model in re.findall(r"\w+", line)]
        said = {
            LISTED: any(f"silver.{model}.provider_pseudonym: pseudonym output" in line for line in own),
            NUMBERED: any(f": {model}: DuckDB numbered an output" in line for line in own),
            SCANNED: any(f": {model}: its plan scans memory.main.int_review_base, which is not one of its dbt inputs" in line for line in own),
            VALUES: any(f": {model}: DuckDB runs it in 2 statements, so its output names depend on values" in line for line in own),
            CLEAN: bool(lines) and not own,
        }
        out[f"case8_form_{form}_is_{'_and_'.join(sorted(expected))}"] = {what for what, holds in said.items() if holds} == expected
    return out


def review_model_outcomes(derivation: column_classification.Derivation) -> dict[str, bool]:
    """Cases 6 to 8 and 13 from the map that is derived over the review models."""
    lines = derivation.violations
    owner_readers, npi_readers = added_readers(derivation, OWNER), added_readers(derivation, NPI)

    def reported(*parts: str) -> bool:
        return any(all(part in f": {line}" for part in parts) for line in lines)

    outcomes: dict[str, bool] = {}
    for path, (_, column) in REVIEW_MODELS.items():
        model = Path(path).name
        if model.startswith("int_review_form_"):
            continue
        what = "reads_a_mapped_column" if column else "reads_no_mapped_column"
        outcomes[f"case6_{model}_{what}"] = bool(owner_readers) and (model in owner_readers, model in npi_readers) == (column == OWNER, column == NPI)
    return {
        **outcomes,
        "case6_every_model_with_two_outputs_of_one_name_fails": all(
            reported(f": {model}: DuckDB numbered an output") for model in ("int_review_duplicate_after", "int_review_duplicate_before")
        ),
        "case6_model_that_names_a_missing_bronze_column_fails": reported(": stg_review_missing_column: DuckDB cannot bind it (", "review_missing"),
        "case6_model_of_an_input_that_cannot_be_built_names_the_input": reported(
            ": int_review_missing_input: its input stg_review_missing_column cannot be built"
        ),
        "case6_model_that_reads_a_file_fails": reported(": int_review_file: DuckDB cannot bind it ("),
        "case6_model_that_reads_a_table_outside_dbt_fails": reported(": int_review_outside: DuckDB cannot bind it (", "review_outside"),
        "case6_model_that_reads_the_catalog_fails": reported(": int_review_catalog_step: its plan has a DUCKDB_TABLES step that names no table"),
        "case6_no_other_model_is_refused": {line.split(": ")[0] for line in lines if re.search(": (DuckDB|its input|its plan|dbt materializes) ", line)}
        == {
            "int_review_catalog_step",
            "int_review_ephemeral",
            "int_review_ephemeral_reader",
            "int_review_incremental",
            "review_snapshot",
            "int_review_duplicate_after",
            "int_review_duplicate_before",
            "stg_review_missing_column",
            "int_review_missing_input",
            "int_review_file",
            "int_review_outside",
            *(f"int_review_form_{form}" for form, (_, expected) in NAME_FORMS.items() if expected & {NUMBERED, SCANNED, VALUES}),
        },
        "case7_join_that_publishes_the_mapped_column_is_a_carrier": "silver.int_review_npi_read" in carriers(derivation, NPI),
        "case7_join_that_publishes_the_other_column_is_not_a_carrier": npi_readers == {"int_review_npi_read"}
        and "silver.int_review_npi_other" not in carriers(derivation, NPI),
        "case7_copy_with_undocumented_columns_is_a_carrier": "silver.int_review_staging_copy" in carriers(derivation, OWNER),
        "case7_model_that_reads_a_pseudonym_fails": reported(
            "cms_hospital_owners.owner_person_pseudonym: pseudonym output must not be read by dbt models", "int_review_pseudonym_read"
        ),
        "case7_published_copy_of_a_staging_copy_with_a_declared_pseudonym_fails": reported(
            "silver.int_review_staging_copy.owner_person_pseudonym:", "must not appear in a publish contract"
        ),
        "case7_column_list_of_a_step_gives_the_name_to_a_carrier": "silver.int_review_step_alias" in carriers(derivation, OWNER),
        "case7_excluded_column_is_not_published": bool(owner_readers)
        and not {"silver.int_review_excluded_step", "silver.int_review_excluded_only"} & carriers(derivation, OWNER)
        and not reported("silver.int_review_excluded_"),
        **{
            f"case8_pseudonym_beside_star_fails_in_{layer}": reported(f"{layer}.{model}.provider_pseudonym:", "must not appear in a publish contract")
            for layer, model in (
                ("silver", "int_review_star_silver"),
                ("gold", "dim_review_star_gold"),
                ("features", "int_review_star_features"),
            )
        },
        **name_form_outcomes(lines),
        **table_name_outcomes(derivation),
    }


def table_name_outcomes(derivation: column_classification.Derivation) -> dict[str, bool]:
    """Case 13: tables are looked up by the name of the table, and what cannot be looked up is refused by name."""
    readers, published = added_readers(derivation, OWNER), carriers(derivation, OWNER)

    def reported(text: str) -> bool:
        return any(line.startswith(text) for line in derivation.violations)

    return {
        "case13_pseudonym_behind_an_alias_fails": reported("silver.int_review_alias_table.provider_pseudonym: pseudonym output"),
        "case13_carrier_behind_an_alias_is_listed": "silver.int_review_alias_table" in published,
        "case13_pseudonym_of_a_model_version_fails": reported("silver.int_review_versioned_v2.provider_pseudonym: pseudonym output"),
        "case13_carrier_of_a_model_version_is_listed": "silver.int_review_versioned_v1" in published
        and "int_review_versioned.v1" in readers
        and "int_review_versioned.v2" not in readers,
        "case13_header_of_a_seed_names_its_columns": reported("silver.int_review_seed_copy.provider_pseudonym: pseudonym output"),
        "case13_source_with_person_fields_in_cells_is_refused": reported("hcai_util_workbook_sheet_rows: its person fields are cells of a sheet"),
        **{
            f"case13_{model}_is_refused": reported(f"{model}: dbt materializes it as {kind}, ")
            for model, kind in (("int_review_ephemeral", "ephemeral"), ("int_review_incremental", "incremental"), ("review_snapshot", "snapshot"))
        },
    }


DRIFT = ["the file is not the text that --write gives; git diff shows the entries after --write"]


def case_map_is_compared_as_text(compiled: Path) -> dict[str, bool]:
    """Case 1: the committed map passes exactly when it is the derived text, whatever it holds, and a new treatment of a policy is a new entry."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c1_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)
        derivation = column_classification.derive(scratch, compiled)
        path = scratch / column_classification.CONTRACT
        original = path.read_bytes()
        out["case1_derived_text_passes"] = column_classification.compare(scratch, derivation) == []
        document = json.loads(original)
        texts: list[bytes] = []
        for _, put, undo in markers(document):
            put()
            texts.append((json.dumps(document, indent=1) + "\n").encode())
            undo()
        texts += [
            json.dumps(document).encode(),
            original + b"\n",
            original[:-1],
            original.replace(b"\n", b"\r\n"),
            b"\xef\xbb\xbf" + original,
            b"",
            b"[]",
            b"no JSON",
        ]
        texts += [
            original.replace(b'{\n "version": 1,', b'{\n "version": 1,\n "version": 1,', 1),
            original.replace(b'"cms_hospital_owners"', b'"CMS_HOSPITAL_OWNERS"', 1),
        ]
        said_of_the_edits = []
        for text in texts:
            path.write_bytes(text)
            said_of_the_edits.append(column_classification.compare(scratch, derivation))
        out["case1_every_edit_of_the_map_is_refused_with_one_line"] = (
            len(texts) > 500 and original not in texts and all(lines == DRIFT for lines in said_of_the_edits)
        )
        path.write_bytes(original)

        def drop_state(document: dict[str, Any]) -> None:
            for policy in document["tables"]["cms_hospital_owners"]["policies"]:
                policy["treatments"]["STATE - OWNER"] = {"treatment": "drop"}

        edit_json(scratch / column_classification.POLICIES, drop_state)
        derivation = column_classification.derive(scratch, compiled)
        out["case1_new_policy_treatment_is_a_new_entry"] = (
            entry_of(derivation, "cms_hospital_owners.state_owner")["treatment"] == "drop" and column_classification.compare(scratch, derivation) == DRIFT
        )
    return out


def new_reader_check() -> CompletedProcess[str]:
    """Run the real command over a project with a model that newly reads a mapped bronze column."""
    with tempfile.TemporaryDirectory(prefix="col_class_c2_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch, include_dbt=True)
        model = scratch / "dbt/models/silver/intermediate/int_review_person_reader.sql"
        model.write_text("select organization_name from {{ ref('stg_cms_hospital_owners') }}\n")
        return run_command(sys.executable, ["-m", "scripts.lakehouse.column_classification", "--check", "--root", str(scratch)], cwd=ROOT, timeout=300)


def case_review_models() -> dict[str, bool]:
    """Cases 2, 3, 6 to 8 and 13: the map that is derived from one compiled project with every review model."""
    with tempfile.TemporaryDirectory(prefix="col_class_c6_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch, include_dbt=True)
        models_dir = scratch / "dbt/models/silver/intermediate"
        (models_dir / "int_review_person_reader.sql").write_text("select address_line_1_owner, organization_name from {{ ref('stg_cms_hospital_owners') }}\n")
        (models_dir / "int_review_owner_copy.sql").write_text("select associate_id_owner from {{ ref('int_hospital_owner_rows') }}\n")
        edit_json(
            scratch / column_classification.SILVER_PUBLISH,
            lambda document: document["publish"]["tables"].update({"int_review_owner_copy": {"merge_key": ["associate_id_owner"]}}),
        )
        edit_json(
            scratch / column_classification.SILVER_COLUMNS,
            lambda document: document["models"].update({"int_review_owner_copy": {"columns": [["associate_id_owner", "VARCHAR"]]}}),
        )

        # A new read of a bronze column is declared first, as ``bronze_consumer_columns --write`` does.
        def declare(document: dict[str, Any]) -> None:
            document["tables"]["cms_hospital_owners"]["columns"] |= {
                "address_line_1_owner": ["int_review_person_reader"],
                "owner_person_pseudonym": ["int_review_pseudonym_read"],
            }
            document["tables"]["hcai_util_workbook_sheet_rows"] = {"columns": {"cells": ["int_review_cells"]}}

        edit_json(scratch / bronze_consumer_columns.CONTRACT, declare)
        add_review_models(scratch)
        compiled = bronze_consumer_declare.compile_project(scratch / "dbt", scratch / "target", select="fqn:*")
        derivation = column_classification.derive(scratch, compiled)
    return {
        **review_model_outcomes(derivation),
        **{
            f"case2_new_reader_of_{column}_is_listed": "int_review_person_reader" in added_readers(derivation, f"cms_hospital_owners.{column}")
            for column in ("address_line_1_owner", "organization_name")
        },
        "case3_new_published_carrier_is_listed": "silver.int_review_owner_copy" in carriers(derivation, OWNER),
    }


def case_unlisted_published_carrier(compiled: Path) -> dict[str, bool]:
    """Case 3: a published column with a mapped carrier name in an unlisted model fails."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c3_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)

        silver_columns_path = scratch / "data_contracts/lakehouse/silver_columns.json"
        silver_columns = json.loads(silver_columns_path.read_text())
        silver_columns["models"]["int_hai_hospital_windows"]["columns"].append(["associate_id_owner", "VARCHAR"])
        silver_columns_path.write_text(json.dumps(silver_columns, indent=2) + "\n")
        findings = column_classification.check_project(scratch, compiled)
        out["case3_unlisted_published_contract_column_with_mapped_name_fails_by_name"] = any(
            "int_hai_hospital_windows" in line and "associate_id_owner" in line for line in findings
        )
        shutil.copyfile(ROOT / "data_contracts/lakehouse/silver_columns.json", silver_columns_path)
        sp_path = scratch / "data_contracts/lakehouse/silver_publish.json"
        sp_doc = json.loads(sp_path.read_text())
        sp_doc["classification"] = "Confidential"
        sp_path.write_text(json.dumps(sp_doc, indent=2) + "\n")
        findings = column_classification.check_project(scratch, compiled)
        out["case3_mismatched_publish_contract_classification_fails"] = any("int_hospital_owner_rows" in line and "classification" in line for line in findings)
    return out


def case_pseudonym_in_publish_contract(compiled: Path) -> dict[str, bool]:
    """Case 4: a pseudonym output in any publish contract fails both check and --write."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c4_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)

        silver_path = scratch / "data_contracts/lakehouse/silver_columns.json"
        original_silver = silver_path.read_text()
        silver_doc = json.loads(original_silver)
        silver_doc["models"]["int_hospital_owner_rows"]["columns"].append(["owner_person_pseudonym", "VARCHAR"])
        silver_path.write_text(json.dumps(silver_doc, indent=2) + "\n")
        findings = column_classification.check_project(scratch, compiled)
        out["case4_pseudonym_in_silver_contract_fails"] = any("owner_person_pseudonym" in line and "int_hospital_owner_rows" in line for line in findings)
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            write_refused = column_classification.write_project(scratch, compiled)
        out["case4_write_refuses_pseudonym_in_publish_contract"] = write_refused == 1 and "owner_person_pseudonym" in buf_err.getvalue()
        silver_doc["models"]["int_hospital_owner_rows"]["columns"][-1][0] += " "
        silver_path.write_text(json.dumps(silver_doc, indent=2) + "\n")
        checked = said(lambda: column_classification.check_project(scratch, compiled))
        with contextlib.redirect_stdout(io.StringIO()):
            wrote = said(lambda: [f"code {column_classification.write_project(scratch, compiled)}"])
        out["case4_pseudonym_with_a_space_after_it_is_refused_by_check_and_write"] = all(
            re.search(rf"Refusal: {re.escape(column_classification.SILVER_COLUMNS)}: entry \d+ {NO_COLUMN}$", text.strip()) for text in (checked, wrote)
        )
        silver_path.write_text(original_silver)

        gold_path = scratch / "data_contracts/lakehouse/gold_contract.json"
        original_gold = gold_path.read_text()
        gold_doc = json.loads(original_gold)
        gold_doc["facts"]["fct_hospital_owner_release"]["columns"].append(
            {"name": "owner_name_match_pseudonym", "silver_column": "owner_name_match_pseudonym", "type": "VARCHAR"}
        )
        gold_path.write_text(json.dumps(gold_doc, indent=2) + "\n")
        findings = column_classification.check_project(scratch, compiled)
        out["case4_pseudonym_in_gold_contract_fails"] = any("owner_name_match_pseudonym" in line and "fct_hospital_owner_release" in line for line in findings)

        gold_path.write_text(original_gold)

        features_path = scratch / "data_contracts/lakehouse/features_publish.json"
        features_doc = json.loads(features_path.read_text())
        features_doc["publish"]["tables"]["int_hospital_ownership_history"]["merge_key"].append("provider_pseudonym")
        features_path.write_text(json.dumps(features_doc, indent=2) + "\n")
        findings = column_classification.check_project(scratch, compiled)
        out["case4_pseudonym_in_features_contract_fails"] = any("provider_pseudonym" in line and "int_hospital_ownership_history" in line for line in findings)
    return out


def case_pseudonym_names_of_the_load(compiled: Path) -> dict[str, bool]:
    """Case 17: a pseudonym output of the policy has the name that the bronze load gives it, so a model that reads it is refused by check and --write."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c17_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)
        path = scratch / column_classification.POLICIES
        text = path.read_text()

        def add_reader(document: dict[str, Any]) -> None:
            source = next(name for name, entry in document["sources"].items() if entry["identifier"] == "cms_hospital_owners")
            document["nodes"]["model.hai.int_review_reader"] = {
                **document["nodes"]["model.hai.int_hospital_owner_rows"],
                "unique_id": "model.hai.int_review_reader",
                "name": "int_review_reader",
                "alias": "int_review_reader",
                "compiled_code": " ".join(["select", PSEUDONYM, "as owner_code from lakehouse.bronze.cms_hospital_owners"]),
                "depends_on": {"nodes": [source], "macros": []},
            }

        edit_json(
            scratch / column_classification.CONSUMERS,
            lambda document: document["tables"]["cms_hospital_owners"]["columns"].update({PSEUDONYM: ["int_review_reader"]}),
        )
        target = edited_manifest(scratch, compiled, add_reader)
        # The staging model copies every declared column of the table, so it reads the output too.
        lines = [
            f"cms_hospital_owners.{PSEUDONYM}: pseudonym output must not be read by dbt models (int_review_reader, stg_cms_hospital_owners)",
            f"silver.stg_cms_hospital_owners.{PSEUDONYM}: pseudonym output from cms_hospital_owners must not appear in a publish contract",
        ]
        for output in PSEUDONYM_SPELLINGS:
            path.write_text(text.replace(f'"{PSEUDONYM}"', f'"{output}"'))
            person_fields.read_policies.cache_clear()
            policy = person_fields.load_policies(path)["cms_hospital_owners"]["policies"][0]
            stored = bronze.column_names(pseudonym_core.output_headers(policy))
            out[f"case17_output_{output}_is_followed_under_its_bronze_name"] = (
                PSEUDONYM in stored and column_classification.check_project(scratch, target) == lines
            )
        before, stderr = (scratch / column_classification.CONTRACT).read_bytes(), io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = column_classification.write_project(scratch, target)
        out["case17_write_refuses_a_model_that_reads_the_output"] = (
            code == 1
            and stderr.getvalue() == "".join(f"{column_classification.CONTRACT}: {line}\n" for line in lines)
            and (scratch / column_classification.CONTRACT).read_bytes() == before
        )
        # The load refuses the table, because the output has the bronze name of a column that the policy keeps.
        path.write_text(text.replace(f'"{PSEUDONYM}"', '"enrollment__id"'))
        message = said(lambda: column_classification.check_project(scratch, target))
        out["case17_output_with_the_bronze_name_of_a_kept_column_is_refused"] = message.endswith(
            f"Refusal: {column_classification.POLICIES}: its loader refuses it (BronzeError)\n"
        )
    return out


def case_carrier_without_a_classification(compiled: Path) -> dict[str, bool]:
    """Case 9: a carrier that neither its model nor its contract classifies fails with its own message."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c9_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)
        edit_json(scratch / "data_contracts/lakehouse/silver_publish.json", lambda document: document.pop("classification"))

        def unlabel(document: dict[str, Any]) -> None:
            for node in document["nodes"].values():
                if node["name"] == "int_hospital_owner_rows":
                    node.get("meta", {}).pop("classification", None)
                    node["config"].get("meta", {}).pop("classification", None)

        findings = column_classification.check_project(scratch, edited_manifest(scratch, compiled, unlabel))
        out["case9_published_carrier_without_a_classification_fails"] = (
            "silver.int_hospital_owner_rows.associate_id_owner: published carrier model has no classification" in findings
        )
    return out


def holds_marker(text: str) -> bool:
    """Whether a text holds the marker, also in the form of a column name, or its number."""
    return PLANTED_NAME in re.sub("[^a-z]+", "_", text.lower()) or str(PLANTED_NUMBER) in text


def places(node: Any, field: str = "") -> Iterator[tuple[str, Any, Any]]:
    """Every value of a JSON document: its field, the object or list that holds it and its key there."""
    for key, value in list(node.items() if isinstance(node, dict) else enumerate(node) if isinstance(node, list) else ()):
        name = f"{field}.{key}" if isinstance(node, dict) else f"{field}[]"
        yield name, node, key
        yield from places(value, name)


def wrong_inputs(path: Path, kind_of: Callable[[str], str], check: Callable[[], str]) -> dict[str, str]:
    """What the check says of a file with each wrong value in one place of each kind of field, and of each file that is not JSON."""
    before = path.read_bytes()
    document = json.loads(before)
    found: dict[str, str] = {}
    seen: set[str] = set()
    for field, holder, key in places(document):
        kind = kind_of(field)
        if kind in seen:
            continue
        seen.add(kind)
        old = holder[key]
        for what, value in WRONG_VALUES.items():
            holder[key] = value
            path.write_text(json.dumps(document))
            found[f"{kind}: {what}"] = check()
        holder[key] = old
    for what, content in WRONG_FILES.items():
        path.write_bytes(content)
        found[what] = check()
    path.write_bytes(before)
    return found


def refused_by_the_check(text: str) -> bool:
    """Whether what the check says is a line of its own or its own error, never an error of a library."""
    return "Traceback (" not in text or "column_classification.Refusal: " in text


def markers(node: Any, field: str = "") -> Iterator[tuple[str, Callable[[], None], Callable[[], None]]]:
    """Every field of a JSON document with the marker as its value, as the name of a key and as an added key or item: the field, the change and its undo."""

    def change(place: Any, new: Any) -> tuple[Callable[[], None], Callable[[], None]]:
        old = copy.copy(place)

        def put(content: Any) -> None:
            place.clear()
            place.update(content) if isinstance(place, dict) else place.extend(content)

        return lambda: put(new), lambda: put(old)

    if isinstance(node, dict):
        yield f"{field}: added key", *change(node, {**node, PLANTED: PLANTED})
        for key in node:
            yield f"{field}.{key}: key", *change(node, {(PLANTED if name == key else name): value for name, value in node.items()})
            yield f"{field}.{key}: value", *change(node, {**node, key: PLANTED})
            yield from markers(node[key], f"{field}.{key}")
    elif isinstance(node, list):
        yield f"{field}[]: added item", *change(node, [*node, PLANTED])
        for index, item in enumerate(node):
            yield f"{field}[{index}]: value", *change(node, [*node[:index], PLANTED, *node[index + 1 :]])
            yield from markers(item, f"{field}[{index}]")


def attached(error: BaseException | None) -> str:
    """The fields of an error and of the errors attached to it, also of those that a traceback leaves out."""
    if error is None:
        return ""
    fields = {name: getattr(error, name, "") for name in ("doc", "pattern", "object")}
    return f"{error!r} {vars(error)} {fields}\n{attached(error.__cause__)}{attached(error.__context__)}"


def said(check: Callable[[], list[str]]) -> str:
    """Everything that the check says of its input: its lines, or its error as the command prints it, with the fields of the attached errors when one holds a
    marker."""
    try:
        return "\n".join(check())
    except Exception as error:
        text, fields = "".join(traceback.format_exception(error)), attached(error)
        return f"{text}attached: {fields}" if holds_marker(fields) else text


def case_messages_without_values(compiled: Path) -> dict[str, bool]:
    """Case 10: changed values of the policy file are named by file and position, never printed."""
    inputs = column_classification.read_inputs(ROOT, column_classification.strict_json(compiled.parent / "manifest.json"))
    world = column_classification.engine_world(inputs)
    tables = {str(entry["table"]) for entry in bronze.load_table_map(ROOT / column_classification.BRONZE_TABLES)["tables"]}
    with tempfile.TemporaryDirectory(prefix="col_class_c10_") as folder:
        path = Path(folder) / person_fields.POLICY_PATH.name
        shutil.copyfile(ROOT / person_fields.POLICY_PATH, path)

        def lines() -> list[str]:
            # The way of ``read_inputs`` for this file: the strict reader, the loader and the entries.
            column_classification.strict_json(path)
            changed = replace(inputs, policies=column_classification.policy_entries(path, tables))
            return column_classification.compare(ROOT, column_classification.classify(changed, world))

        def check() -> str:
            return said(lines)

        clean = check()
        policy_text = path.read_text()
        document = json.loads(policy_text)
        shown: dict[str, str] = {}
        for field, put, undo in markers(document):
            # One marker for each field of a table: the items of a list and the headers of a layout have the same fields.
            kind = re.sub(r"\[\d+\]", "[]", re.sub(r"(treatments\.)[^.:]+", r"\1header", field))
            if kind in shown:
                continue
            put()
            path.write_text(json.dumps(document))
            shown[kind] = check()
            undo()
        path.write_text(policy_text)
        wrong = wrong_inputs(path, lambda field: re.sub(r"(treatments\.)[^.]+", r"\1header", field), check)
        # A policy that stays valid: one value is replaced wherever it stands.
        values = sorted({text for text in re.findall(r'"((?:[^"\\\\]|\\\\.)*)"', policy_text) if " " in text or "_" in text})
        for value in values:
            path.write_text(policy_text.replace(f'"{value}"', f'"{PLANTED if " " in value else PLANTED_NAME}"'))
            shown[f"every {value}"] = check()
        path.write_text(policy_text.replace('"TITLE - OWNER"', f'"{PLANTED}"'))
        edit_json(
            path,
            lambda document: document["tables"]["cms_hospital_owners"]["policies"][0]["treatments"].update({PLANTED: {"treatment": "scrub_names"}}),
        )
        conflict = check()
        path.write_text(policy_text.replace('"TITLE - OWNER"', '"+-+"'))
        nameless = check()
        path.write_text(policy_text)
        with mock.patch.object(bronze, "column_names", lambda headers, unnamed=False: [f"bronze_rule_{header}" for header in headers]):
            renamed = column_classification.policy_entries(path, tables)["cms_hospital_owners"]
    file = column_classification.POLICIES
    return {
        "case10_unchanged_policy_passes": clean == "",
        "case10_no_message_holds_a_marker_of_the_policy": len(shown) > 300 and not any(holds_marker(text) for text in shown.values()),
        "case10_wrong_values_of_the_policy_are_refused_without_the_value": len(wrong) > 500
        and not any(holds_marker(text) for text in wrong.values())
        and all(refused_by_the_check(text) for text in wrong.values()),
        "case10_broken_pattern_of_the_policy_names_the_file_and_the_kind_of_error": [
            wrong[f".tables.hcai_util_workbook_sheet_rows.sheet_cells.personal_pattern: {what}"].splitlines()[-1].split("Refusal: ")[-1]
            for what in ("pattern of an unknown group", "pattern with a number too large", "pattern nested too deep")
        ]
        == [f"{file}: {path.name}: policy table 3: {kind}" for kind in ("PatternError", "OverflowError", "RecursionError")],
        "case10_conflicting_layouts_are_refused_by_position": bool(
            re.search(rf"{re.escape(file)}: entry \d+ of the treated columns of a table has another treatment in another layout\n$", conflict)
        )
        and not holds_marker(conflict),
        "case10_header_without_letters_is_refused_without_its_value": nameless.endswith(f"{file}: its loader refuses it (BronzeError)\n")
        and "+-+" not in nameless,
        "case10_column_names_follow_the_bronze_header_rule": "bronze_rule_CITY - OWNER" in renamed and "city_owner" not in renamed,
    }


def case_engine_errors_without_values(compiled: Path) -> dict[str, bool]:
    """Case 18: what DuckDB refuses is a line with the table or the model and the class of the error. No text of a type or a query is in it."""
    manifest = column_classification.strict_json(compiled.parent / "manifest.json")
    seed = next(node for node in manifest["nodes"].values() if node["name"] == "mmd_condition_units")
    relation, column = column_classification.relation_of(seed), next(iter(seed["config"]["column_types"]))
    reader = column_classification.Model("int_review_reader", " ".join(["select * from", relation]), {relation: "mmd_condition_units"})
    base = column_classification.Inputs((), (), {})

    def world(layout_type: Any, *models: column_classification.Model) -> str:
        """The refusals of the real engine step over one seed table and these models."""
        inputs = replace(base, layouts={relation: {column: layout_type}}, models={f"memory.main.{model.label}": model for model in models})
        return said(lambda: column_classification.engine_world(inputs).refusals)

    out: dict[str, bool] = {}
    for what, wrong in WRONG_ENGINE_TYPES.items():
        text = world(wrong, reader)
        out[f"case18_seed_type_{what}_is_refused_without_its_text"] = bool(
            re.fullmatch(
                rf"{re.escape(relation)}: DuckDB cannot make its empty table \(\w+\)\n"
                r"int_review_reader: its input mmd_condition_units cannot be built",
                text,
            )
        )
    for what, (query, kind) in WRONG_QUERIES.items():
        text = world("varchar", replace(reader, query=query))
        out[f"case18_query_with_{what}_is_refused_without_its_text"] = text == f"int_review_reader: DuckDB cannot bind it ({kind})"
    with tempfile.TemporaryDirectory(prefix="col_class_c18_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)

        def break_both(document: dict[str, Any]) -> None:
            document["nodes"][seed["unique_id"]]["config"]["column_types"][column] = PLANTED_NAME
            document["nodes"]["model.hai.int_hospital_owner_rows"]["compiled_code"] = f"select {PLANTED_NAME}"

        target = edited_manifest(scratch, compiled, break_both)
        checked = said(lambda: column_classification.check_project(scratch, target))
        (scratch / column_classification.CONTRACT).unlink()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            wrote = said(lambda: [f"code {column_classification.write_project(scratch, target)}"])
        out["case18_check_and_write_refuse_a_seed_type_and_a_model_without_their_text"] = (
            all(
                f"{relation}: DuckDB cannot make its empty table (CatalogException)" in text
                and "int_hospital_owner_rows: DuckDB cannot bind it (BinderException)" in text
                and not holds_marker(text)
                for text in (checked, stderr.getvalue())
            )
            and wrote == "code 1"
            and not (scratch / column_classification.CONTRACT).exists()
        )
    return out


def edited_manifest(scratch: Path, compiled: Path, change: Callable[[dict[str, Any]], None]) -> Path:
    """A folder with the shared compiled models and a changed copy of their manifest."""
    target = Path(tempfile.mkdtemp(prefix="target_", dir=scratch))
    (target / "compiled").symlink_to(compiled)
    shutil.copyfile(compiled.parent / "manifest.json", target / "manifest.json")
    edit_json(target / "manifest.json", change)
    return target / "compiled"


def case_engine_inputs(compiled: Path) -> dict[str, bool]:
    """Case 11: a read that a model chooses is listed, models in a circle are refused and an unknown plan entry fails."""
    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory(prefix="col_class_c11_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)
        dynamic = bronze_consumer_declare.DYNAMIC_READERS[0]
        # The model always reads ``always`` of each table, so the declaration of the table has those columns.
        edit_json(
            scratch / column_classification.CONSUMERS,
            lambda document: document["tables"]["cms_hospital_owners"]["columns"].update(dict.fromkeys(dynamic.always, [dynamic.model])),
        )
        edit_cells(scratch / dynamic.seed, {**dynamic.filter, dynamic.table_column: "cms_hospital_owners", dynamic.name_column: "ASSOCIATE_ID_OWNER"})
        derivation = column_classification.derive(scratch, compiled)
        out["case11_read_that_a_model_chooses_when_it_runs_is_listed"] = dynamic.model in entry_of(derivation, OWNER)["models"]
        copy_inputs(scratch)

        def close_circle(document: dict[str, Any]) -> None:
            document["nodes"]["model.hai.stg_bronze__metadata"]["depends_on"]["nodes"].append("model.hai.int_hospital_owner_rows")

        message = said(lambda: column_classification.check_project(scratch, edited_manifest(scratch, compiled, close_circle)))
        out["case11_models_in_a_circle_are_refused_by_name"] = (
            "CycleError" in message and "int_hospital_owner_rows" in message and "stg_bronze__metadata" in message
        )
    tables = {"memory.main.t": ("a", "s")}

    def plan_of(extra: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"name": "PROJECTION", "extra_info": {}, "children": [{"name": "SEQ_SCAN ", "extra_info": extra, "children": []}]}]

    known = column_classification.plan_reads(plan_of({"Table": "memory.main.t", "Projections": ["a", "s.k"]}), tables)
    out["case11_plan_entry_of_a_struct_field_is_its_column"] = known == ({("memory.main.t", "a"), ("memory.main.t", "s")}, [])
    unknown: dict[str, dict[str, Any]] = {"an unknown name": {"Projections": "z"}, "no list": {}, "another form": {"Projections": 1}}
    for what, extra in unknown.items():
        reads, problems = column_classification.plan_reads(plan_of({"Table": "memory.main.t", **extra}), tables)
        out[f"case11_plan_entry_with_{what.replace(' ', '_')}_fails"] = not reads and len(problems) == 1 and "memory.main.t" in problems[0]
    unnamed = column_classification.plan_reads(plan_of({"Projections": ["a"]}), tables)
    out["case11_table_scan_without_a_table_entry_fails"] = unnamed == (set(), ["its plan has a SEQ_SCAN step that names no table"])
    return out


def double_key(path: Path, way: tuple[str | int, ...], value: Any, key: str | None = None) -> None:
    """Write one key of an object of a JSON file twice, first with another value. Python keeps the last value, which is the one of the file."""
    document = json.loads(path.read_text())
    holder = document
    for step in way:
        holder = holder[step]
    text, body = json.dumps(document), json.dumps(holder)
    path.write_text(text.replace(body, f"{{{json.dumps(key or next(iter(holder)))}: {json.dumps(value)}, {body[1:]}", 1))


def edit_cells(path: Path, cells: Mapping[str, str]) -> None:
    """Set some cells of the first row of a seed file."""
    rows = list(csv.reader(io.StringIO(path.read_text())))
    for name, value in cells.items():
        rows[1][rows[0].index(name)] = value
    with path.open("w", newline="") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)


@dataclass(frozen=True)
class Project:
    """The scratch files and the manifest that one case of ``BROKEN_NAMES`` changes."""

    root: Path
    manifest: dict[str, Any]

    def add_key(self, file: str, way: tuple[str, ...], name: str, value: Any = None) -> None:
        """Add a name to an object of a JSON file, with the value of its first name or a value of its own."""

        def change(document: dict[str, Any]) -> None:
            holder = document
            for step in way:
                holder = holder[step]
            holder[name] = value or next(iter(holder.values()))

        edit_json(self.root / file, change)

    def node(self, kind: str, name: str = "") -> dict[str, Any]:
        """A node of one kind: the one of this name or the first one."""
        nodes: Any = self.manifest["sources" if kind == "source" else "nodes"].values()
        return next(node for node in nodes if node["resource_type"] == kind and name in ("", node["name"]))

    def add_column(self, place: str, name: str) -> None:
        """Give one place of the inputs that holds column names one more name. ``COLUMN_PLACES`` lists the places."""
        files: dict[str, tuple[str, Callable[[dict[str, Any]], Any]]] = {
            "a declared bronze column": (c.CONSUMERS, lambda d: d["tables"]["cms_hospital_owners"]["columns"].update({name: ["int_review"]})),
            "a described silver column": (c.SILVER_COLUMNS, lambda d: d["models"]["int_hospital_owner_rows"]["columns"].append([name, "VARCHAR"])),
            "a gold fact column": (
                c.GOLD_CONTRACT,
                lambda d: d["facts"]["fct_hospital_owner_release"]["columns"].append({"name": name, "silver_column": "ccn", "type": "VARCHAR"}),
            ),
            "a gold attribute": (c.GOLD_CONTRACT, lambda d: d["dimensions_and_bridges"]["dim_date"].update(attributes=[name])),
            **{
                f"a merge key of {layer}": (file, lambda d: next(iter(d["publish"]["tables"].values()))["merge_key"].append(name))
                for layer, file in c.PUBLISHES.items()
            },
        }
        if place in files:
            file, change = files[place]
            edit_json(self.root / file, change)
        elif place == "a column of the wide seed":
            edit_cells(self.root / c.WIDE_COLUMNS, {"source_table": "svi", "source_column": name, "published_headers": "x"})
        elif place == "a column of a dynamic seed":
            edit_cells(self.root / SEED.seed, {**SEED.filter, SEED.name_column: name})
        elif place == "a header of a seed":
            path = self.root / SEED.seed
            header, rest = path.read_text().split("\n", 1)
            quoted = name.replace('"', '""')
            path.write_text(f'{header},"{quoted}"\n{rest}')
        elif place == "a type of a seed column":
            self.node("seed", "mmd_condition_units")["config"]["column_types"][name] = "varchar"
        else:
            self.node("source" if place == "a dbt source column" else "model", "" if place == "a dbt source column" else "int_hospital_owner_rows")["columns"][
                name
            ] = {"name": name}

    def add_node(self, kind: str, name: str = "", **fields: Any) -> None:
        """Add a copy of a node with other fields."""
        self.manifest["sources" if kind == "source" else "nodes"]["added"] = {**self.node(kind, name), **fields}

    def rename_policy(self, table: str, name: str, blocked: bool = False) -> None:
        """Give the policy of a table another name."""

        def change(document: dict[str, Any]) -> None:
            entry = document["tables"].pop(table)
            document["tables"][name] = {"blocked": PLANTED} if blocked else entry

        edit_json(self.root / column_classification.POLICIES, change)


c = column_classification
SEED = bronze_consumer_declare.DYNAMIC_READERS[0]
MERGE = {"merge_key": ["review_key"]}
ROW, NAME = "row", "name"
UNKNOWN_POLICY = "is not a table of the bronze table map"
EARLIER, NO_NAME = "has the name of an earlier entry", "is no name in lower-case letters"
TWICE = "an object of the file holds a key twice"
NO_COLUMN = "is no column name of letters, digits and underscores"
# The plan of a publish refuses these names itself.
NO_MERGE_KEY = "its loader refuses it (PublishError)"
COLUMN_PLACES = (
    "a declared bronze column",
    "a described silver column",
    "a gold fact column",
    "a gold attribute",
    *(f"a merge key of {layer}" for layer in c.PUBLISHES),
    "a column of the wide seed",
    "a column of a dynamic seed",
    "a header of a seed",
    "a type of a seed column",
    "a dbt source column",
    "a column of the dbt YAML",
)
# Names that look like another name or like no name: DuckDB and the publish steps take each of them for a name of its own.
COLUMN_FORMS = {
    "empty": "",
    "with_a_space_before": f" {PLANTED_NAME}",
    "with_a_space_after": f"{PLANTED_NAME} ",
    "with_a_space_inside": PLANTED,
    "with_a_tab_after": f"{PLANTED_NAME}\t",
    "with_a_line_end_after": f"{PLANTED_NAME}\n",
    "with_a_control_character": f"{PLANTED_NAME}\x01",
    "with_a_no_break_space_after": f"{PLANTED_NAME}\u00a0",
    "with_a_composed_letter": f"{PLANTED_NAME}\u00e9",
    "with_a_letter_and_its_accent": f"{PLANTED_NAME}e\u0301",
    "with_a_letter_that_lower_case_changes_into_another": f"{PLANTED_NAME}\u212a",
}
# For each row of ``REFERENCES`` (its two name sets) each way to break it: the change and the text of the line or the refusal. ROW stands for the text of the
# row. The first two are no rows: ``person_fields.check_tables`` compares the policies and ``names`` checks the form of a column name. A seed names one table in
# many rows, so a table given twice is no fault there. A column in other letters is the same column.
BROKEN_NAMES: dict[tuple[str, str], dict[str, tuple[Callable[[Project], Any], str]]] = {
    ("policies", "bronze tables"): {
        "treated_in_other_letters": (lambda p: p.rename_policy("cms_hospital_owners", "CMS_HOSPITAL_OWNERS"), UNKNOWN_POLICY),
        "treated_unknown": (lambda p: p.rename_policy("cms_hospital_owners", PLANTED_NAME), UNKNOWN_POLICY),
        "blocked_in_other_letters": (lambda p: p.rename_policy("cms_hospital_owners", "CMS_HOSPITAL_OWNERS", True), UNKNOWN_POLICY),
        "blocked_unknown": (lambda p: p.rename_policy("cms_hospital_owners", PLANTED_NAME, True), UNKNOWN_POLICY),
        "sheet_in_other_letters": (lambda p: p.rename_policy("hcai_util_workbook_sheet_rows", "HCAI_util_workbook_sheet_rows"), UNKNOWN_POLICY),
        "twice": (lambda p: double_key(p.root / c.POLICIES, ("tables",), {"blocked": PLANTED}), TWICE),
        "twice_in_other_letters": (lambda p: p.add_key(c.POLICIES, ("tables",), "CMS_HOSPITAL_OWNERS"), UNKNOWN_POLICY),
    },
    ("column names", "known forms"): {
        f"{place.replace(' ', '_')}_{form}": (
            partial(Project.add_column, place=place, name=name),
            NO_MERGE_KEY if place.startswith("a merge key") else NO_COLUMN,
        )
        for place in COLUMN_PLACES
        for form, name in COLUMN_FORMS.items()
    },
    ("dbt sources", "declared sources"): {
        "unknown": (lambda p: p.node("source").update(identifier=PLANTED_NAME), ROW),
        "of_another_schema": (lambda p: p.node("source").update(schema="landing"), ROW),
        "in_other_letters": (lambda p: p.node("source").update(identifier="SVI"), NO_NAME),
        "twice": (lambda p: p.add_node("source"), EARLIER),
    },
    ("declared tables", "bronze tables"): {
        "unknown": (lambda p: p.add_key(c.CONSUMERS, ("tables",), PLANTED_NAME), ROW),
        "in_other_letters": (lambda p: p.add_key(c.CONSUMERS, ("tables",), "SVI"), NO_NAME),
        "twice": (lambda p: double_key(p.root / c.CONSUMERS, ("tables",), {"columns": {}}), TWICE),
    },
    ("tables read through any column", "tables of the wide seed"): {
        "unknown": (lambda p: p.add_key(c.CONSUMERS, ("tables",), "cms_hospital_owners", {"any": "review"}), ROW),
        "in_other_letters": (lambda p: p.add_key(c.CONSUMERS, ("tables",), "SVI", {"any": "review"}), NO_NAME),
    },
    ("tables of the wide seed", "tables read through any column"): {
        "unknown": (lambda p: edit_cells(p.root / c.WIDE_COLUMNS, {"source_table": PLANTED_NAME, "published_headers": "x"}), ROW),
        "in_other_letters": (lambda p: edit_cells(p.root / c.WIDE_COLUMNS, {"source_table": "SVI", "published_headers": "x"}), NO_NAME),
    },
    ("dynamic tables", "declared tables"): {
        "unknown": (lambda p: edit_cells(p.root / SEED.seed, {**SEED.filter, SEED.table_column: PLANTED_NAME}), ROW),
        "in_other_letters": (lambda p: edit_cells(p.root / SEED.seed, {**SEED.filter, SEED.table_column: "ACS_B16005"}), NO_NAME),
    },
    ("dynamic columns", "declared columns"): {
        "unknown": (lambda p: edit_cells(p.root / SEED.seed, {**SEED.filter, SEED.name_column: PLANTED_NAME}), ROW),
        "a_declared_name_only_in_lower_case": (lambda p: edit_cells(p.root / SEED.seed, {**SEED.filter, SEED.name_column: "_object_\u212aey"}), NO_COLUMN),
    },
    ("dynamic models", "models of one version"): {
        "unknown": (lambda p: p.node("model", SEED.model).update(name="int_review_renamed"), ROW),
        "in_other_letters": (lambda p: p.node("model", SEED.model).update(name=SEED.model.upper()), ROW),
        "twice": (lambda p: p.add_node("model", SEED.model, alias="int_review_second"), ROW),
    },
    ("published tables", "built tables"): {
        **{
            f"unknown_in_{layer}": (partial(Project.add_key, file=file, way=("publish", "tables"), name="int_review_no_model", value=MERGE), ROW)
            for layer, file in c.PUBLISHES.items()
        },
        "under_the_name_of_a_model_with_another_table": (lambda p: p.node("model", "int_hospital_owner_rows").update(alias="int_review_elsewhere"), ROW),
        "in_other_letters": (lambda p: p.add_key(c.SILVER_PUBLISH, ("publish", "tables"), "INT_HOSPITAL_OWNER_ROWS"), NO_NAME),
        "twice": (lambda p: double_key(p.root / c.SILVER_PUBLISH, ("publish", "tables"), MERGE), TWICE),
        "model_table_in_other_letters": (lambda p: p.node("model").update(alias="INT_REVIEW_TWIN"), NO_NAME),
        "model_table_twice": (lambda p: p.add_node("model"), EARLIER),
    },
    ("published tables", "tables of one layer"): {
        "twice": (lambda p: p.add_key(c.FEATURES_PUBLISH, ("publish", "tables"), "int_hospital_owner_rows", MERGE), ROW),
    },
    ("unbuilt tables", "published tables without a model"): {
        "unknown": (lambda p: edit_json(p.root / c.FEATURES_PUBLISH, lambda document: document["publish"]["tables"].pop(c.UNBUILT[0])), ROW),
        "built_by_a_model": (lambda p: p.add_node("model", alias=c.UNBUILT[0]), ROW),
    },
    ("described silver tables", "published tables"): {
        "unknown": (lambda p: p.add_key(c.SILVER_COLUMNS, ("models",), "int_review_unpublished"), ROW),
        "in_other_letters": (lambda p: p.add_key(c.SILVER_COLUMNS, ("models",), "INT_HOSPITAL_OWNER_ROWS"), NO_NAME),
        "twice": (lambda p: double_key(p.root / c.SILVER_COLUMNS, ("models",), {"columns": []}), TWICE),
    },
    ("described gold tables", "published gold tables"): {
        "unknown": (lambda p: p.add_key(c.GOLD_CONTRACT, ("facts",), "fct_review_unpublished"), ROW),
        "unknown_dimension": (lambda p: p.add_key(c.GOLD_CONTRACT, ("dimensions_and_bridges",), "dim_review_unpublished", {"grain": "review_key"}), ROW),
        "in_other_letters": (lambda p: p.add_key(c.GOLD_CONTRACT, ("facts",), "FCT_HOSPITAL_OWNER_RELEASE"), NO_NAME),
        "twice": (lambda p: double_key(p.root / c.GOLD_CONTRACT, ("facts",), {}), TWICE),
        "twice_as_a_fact_and_a_dimension": (lambda p: p.add_key(c.GOLD_CONTRACT, ("facts",), "dim_date"), EARLIER),
    },
    ("published gold tables", "described gold tables"): {
        "unknown": (lambda p: edit_json(p.root / c.GOLD_CONTRACT, lambda document: document["facts"].pop("fct_hospital_owner_release")), ROW),
    },
    ("typed seed columns", "seed columns"): {
        "unknown": (lambda p: p.node("seed", "mmd_condition_units")["config"]["column_types"].update({PLANTED_NAME: "varchar"}), ROW),
        "twice_in_other_letters": (lambda p: p.node("seed", "mmd_condition_units")["config"]["column_types"].update(VALUE_UNIT="varchar"), EARLIER),
    },
}
# The rows whose message gives a position: the policy file and the seeds hold the name, or the name has no known form.
WITHOUT_THE_NAME = ("policies", "column names", "tables of the wide seed", "dynamic tables", "dynamic columns", "typed seed columns")


def written(root: Path, manifest: dict[str, Any]) -> str:
    """What --write says of its input. It ends with an error when it wrote the map or built a model."""
    (root / "target").mkdir(exist_ok=True)
    (root / "target/manifest.json").write_text(json.dumps(manifest))
    (root / column_classification.CONTRACT).unlink(missing_ok=True)
    stderr = io.StringIO()

    def write() -> list[str]:
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(stderr):
            code = column_classification.write_project(root, root / "target/compiled")
        return [stderr.getvalue(), *(["WROTE THE MAP"] if code != 1 else [])]

    with mock.patch.object(column_classification, "engine_world", side_effect=AssertionError("BUILT A MODEL")):
        text = said(write)
    return text + ("WROTE THE MAP" if (root / column_classification.CONTRACT).exists() else "")


def case_broken_names(compiled: Path) -> dict[str, bool]:
    """Case 14: each way to break each row stops the check with the line of the row or a refusal, and every name set and every row has its case."""
    manifest = column_classification.strict_json(compiled.parent / "manifest.json")
    slim = {
        "metadata": manifest["metadata"],
        "sources": manifest["sources"],
        "nodes": {name: node for name, node in manifest["nodes"].items() if node["resource_type"] in ("seed", "model")},
    }
    rows = {(row.names, row.known): row.miss for row in column_classification.REFERENCES}
    inputs = column_classification.read_inputs(ROOT, slim)
    out = {
        "case14_every_row_has_its_ways_to_break_it": [*rows] == [*BROKEN_NAMES][2:],
        "case14_every_name_set_is_a_side_of_a_row": set(inputs.names) == {side for row in rows for side in row},
        "case14_unchanged_names_give_no_line": inputs.misses == () and inputs.problems == (),
    }
    with tempfile.TemporaryDirectory(prefix="col_class_c14_") as folder:
        scratch = Path(folder)
        for row, ways in BROKEN_NAMES.items():
            for way, (change, wanted) in ways.items():
                copy_inputs(scratch)
                project = Project(scratch, copy.deepcopy(slim))
                change(project)
                text = written(scratch, project.manifest)
                expected = rows[row] if wanted == ROW else wanted
                name = f"case14_{row[0]}_not_in_{row[1]}_{way}_is_refused".replace(" ", "_")
                out[name] = (
                    expected in text
                    and "WROTE THE MAP" not in text
                    and "BUILT A MODEL" not in text
                    and refused_by_the_check(text)
                    and not (row[0] in WITHOUT_THE_NAME and holds_marker(text))
                )
    return out


def case_files_that_cannot_be_read(compiled: Path) -> dict[str, bool]:
    """Cases 14 and 15: no file that the check reads holds two equal names in silence or shows its content in a refusal."""
    out: dict[str, bool] = {}
    manifest = column_classification.strict_json(compiled.parent / "manifest.json")
    seeds = [file for file in column_classification.FILES if file.endswith(".csv")]
    with tempfile.TemporaryDirectory(prefix="col_class_c15_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)

        def refusal(name: str, change: Callable[..., Any], *values: Any) -> str:
            path = scratch / name
            change(path, *values)
            # The command reads the record of the dbt packages before it compiles.
            command = name == dbt_package_archive.RECORD.as_posix()
            text = run_cli(["--root", str(scratch)])[1] if command else said(lambda: [str(column_classification.read_inputs(scratch, manifest).misses)])
            shutil.copyfile(ROOT / name, path)
            return "" if holds_marker(text) else text.removesuffix("\n")

        def refused(name: str, what: str, change: Callable[..., Any], *values: Any) -> bool:
            return refusal(name, change, *values).endswith(f"column_classification.Refusal: {scratch / name}: {what}")

        for name, way in JSON_FILES.items():
            out[f"case14_{Path(name).stem}_with_a_double_key_is_refused"] = refused(name, TWICE, double_key, (), PLANTED)
            out[f"case14_{Path(name).stem}_with_a_double_key_inside_is_refused"] = refused(name, TWICE, double_key, way, PLANTED)
        for name in seeds:

            def repeat_the_first_columns(path: Path) -> None:
                rows = list(csv.reader(io.StringIO(path.read_text())))
                with path.open("w", newline="") as handle:
                    csv.writer(handle, lineterminator="\n").writerows([[*rows[0], *rows[0]], *([*[PLANTED] * len(row), *row] for row in rows[1:])])

            text = refusal(name, repeat_the_first_columns)
            out[f"case14_{Path(name).stem}_with_two_equal_columns_is_refused"] = bool(re.search(rf"Refusal: {re.escape(name)}: entry \d+ {EARLIER}$", text))
        # A text that cannot be decoded and, for a seed, a cell that is too long for the reader. The parser errors hold the text.
        for name in (*JSON_FILES, *seeds):
            whole = (ROOT / name).read_bytes()
            out[f"case15_{Path(name).stem}_that_is_no_text_is_refused_without_its_content"] = all(
                refused(name, "cannot read the file (UnicodeDecodeError)", Path.write_bytes, planted)
                for planted in (PLANTED.encode() + b"\xff" + whole, whole + PLANTED.encode() + b"\xff")
            )
        for name in seeds:
            long = (ROOT / name).read_bytes() + (PLANTED * (csv.field_size_limit() // len(PLANTED) + 1)).encode()
            out[f"case15_{Path(name).stem}_with_a_cell_that_is_too_long_is_refused"] = refused(name, "cannot read the rows (Error)", Path.write_bytes, long)
        with mock.patch.dict("os.environ", {raw_root.READ_RAW_VARIABLE: "true"}):
            out["case14_check_passes_while_the_raw_read_is_on"] = not column_classification.check_project(scratch, compiled)
            for what, content in (("", '[{"a": 1, "a": 2}]'), ("_inside", '[[{"b": {"a": 1, "a": 2}}]]')):
                out[f"case14_raw_read_collections_with_a_double_key{what}_is_refused"] = refused(RAW_READ, TWICE, Path.write_text, content)
    return out


def functions_of(source: str) -> dict[str, ast.FunctionDef]:
    """The functions of a module by name."""
    return {node.name: node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef)}


def file_reads(source: str) -> set[str]:
    """The functions of a module that read a file themselves: a call of ``open`` or of a method that reads the content of a path."""
    return {
        name
        for name, function in functions_of(source).items()
        for call in ast.walk(function)
        if isinstance(call, ast.Call) and ast.unparse(call.func).split(".")[-1] in ("open", "read_text", "read_bytes", "read_csv", "load_text")
    }


def wrong_raises(source: str) -> set[str]:
    """The ``raise`` statements of a module that raise something else than a ``Refusal`` or stand in a handler, where the first error stays attached."""
    tree = ast.parse(source)
    handled = {id(node) for handler in ast.walk(tree) if isinstance(handler, ast.ExceptHandler) for node in ast.walk(handler)}
    raises = [node for node in ast.walk(tree) if isinstance(node, ast.Raise)]
    return {ast.unparse(node) for node in raises if id(node) in handled or not ast.unparse(node).startswith("raise Refusal(")}


def behind_the_boundary(source: str, starts: tuple[str, ...]) -> set[str]:
    """What the functions that ``starts`` reach use of the boundary: a root, a path, a reader, a loader module or ``lower`` outside the engine answers."""
    functions, reached, queue = functions_of(source), set[str](), list(starts)
    found: set[str] = set()
    while queue:
        name = queue.pop()
        if name in reached:
            continue
        reached.add(name)
        used = {node.id for node in ast.walk(functions[name]) if isinstance(node, ast.Name)}
        used |= {node.attr for node in ast.walk(functions[name]) if isinstance(node, ast.Attribute) and node.attr == "lower" and name not in ENGINE_ANSWERS}
        found |= {f"{name}: {word}" for word in used & BOUNDARY}
        queue += sorted(used & functions.keys())
    return found


ENGINE_ANSWERS = ("engine_world", "plan_reads")
BOUNDARY = {"root", "Path", "open", "lower", "read_inputs", "names", "column_set", "loaded", "text_of", "strict_json", "seed_rows", "FILES"} | {
    "bronze",
    "bronze_consumer_columns",
    "bronze_consumer_declare",
    "gold_checks",
    "gold_publish",
    "person_fields",
}


def case_one_boundary() -> dict[str, bool]:
    """Case 16: files are read in one function, every error of the module is a ``Refusal`` and no later step can reach a file or compare names of files."""
    source = Path(column_classification.__file__).read_text()
    reads = "def a(p):\n    p.open()\ndef b(p):\n    open(p)\ndef c(p):\n    p.read_text()\ndef d(p):\n    p.write_text('')"
    raises = "try:\n    f()\nexcept OSError:\n    raise Refusal('a')\nraise ValueError('b')\nraise Refusal('c')"
    steps = "def classify(x):\n    help_it(x)\ndef help_it(x):\n    return x.lower() + names(root)\ndef names(x):\n    pass\ndef other(root):\n    pass"
    return {
        "case16_every_file_of_the_module_is_read_by_one_function": file_reads(source) == {"text_of"},
        "case16_function_that_reads_a_file_itself_is_found": file_reads(reads) == {"a", "b", "c"},
        "case16_every_error_of_the_module_is_a_refusal_without_another_error": wrong_raises(source) == set(),
        "case16_other_error_is_found": wrong_raises(raises) == {"raise Refusal('a')", "raise ValueError('b')"},
        "case16_no_step_after_the_boundary_reaches_a_file_or_a_loader": behind_the_boundary(source, ("engine_world", "classify", "render")) == set(),
        "case16_step_that_reaches_the_boundary_is_found": behind_the_boundary(steps, ("classify",)) == {"help_it: lower", "help_it: names", "help_it: root"},
    }


def opened_files() -> CompletedProcess[str]:
    """Run the check of this repository in its own process, which lists the files it opened."""
    return run_command(sys.executable, ["-c", OPENED_FILES], cwd=ROOT, timeout=300)


def compiled_files(manifest: dict[str, Any]) -> set[str]:
    """Every file of this project that the compilation reads: the nodes, sources, macros and docs of the manifest with the YAML files that describe them."""
    package = manifest["metadata"]["project_name"]
    entries = [entry for kind in ("nodes", "sources", "macros", "docs", "exposures") for entry in manifest[kind].values() if entry["package_name"] == package]
    patches = [entry["patch_path"].split("://", 1)[1] for entry in entries if entry.get("patch_path")]
    return {(Path("dbt") / name).as_posix() for name in (*(entry["original_file_path"] for entry in entries), *patches)}


def case_group_inputs(result: CompletedProcess[str], compiled: Path) -> dict[str, bool]:
    """Case 12: every repository file that the check imports or opens, and every file that the compilation reads, selects the group."""
    lines = result.stdout.strip().splitlines()
    report: dict[str, Any] = json.loads(lines[-1]) if result.returncode == 0 and lines else {"code": 1, "files": []}
    tracked = set(run_command("git", ["ls-files"], cwd=ROOT, timeout=60, check=True).stdout.splitlines())
    read = set(report["files"]) & tracked
    # dbt reads its settings, profiles, selectors and package pins beside the files of the manifest.
    settings = {name for name in tracked if Path(name).parent == Path("dbt")}
    built = compiled_files(column_classification.strict_json(compiled.parent / "manifest.json")) | settings
    config = ci_groups.load()
    missed = sorted(name for name in read | built if "lakehouse_silver" not in ci_groups.plan("paths", "all", paths=[name], config=config)["run"])
    for name in missed:
        sys.stderr.write(f"{name} does not select lakehouse_silver\n")
    expected = {"scripts/lakehouse/column_classification.py", "scripts/lakehouse/bronze.py", *CONFIG_FILES}
    # The files of dbt that a compile reads without an entry of their own would be missing here.
    unlisted = {name for name in tracked if name.startswith("dbt/") and name.endswith((".sql", ".yml", ".csv"))} - built
    documents = {name for name in read if name.endswith(".json")} - {RAW_READ, READ_AT_IMPORT}
    return {
        "case14_every_json_file_the_check_reads_has_a_double_key_case": documents == {*JSON_FILES, column_classification.CONTRACT},
        "case5_current_tree_passes_plain_check": report["code"] == 0 and any("column classification ok" in line for line in lines),
        "case12_every_file_the_check_reads_selects_the_silver_group": expected <= read and not missed,
        "case12_compiled_manifest_lists_every_dbt_file": not unlisted and any(name.startswith("dbt/tests/features/") for name in built),
    }


def case_current_tree_and_idempotent_write(compiled: Path) -> dict[str, bool]:
    """Case 5: the current tree passes the real check and --write twice gives identical bytes."""
    out: dict[str, bool] = {}
    code_flag, text_flag = run_cli(["--check", "--root", str(ROOT)])
    out["case5_current_tree_passes_check_flag"] = code_flag == 0 and "column classification ok" in text_flag

    with tempfile.TemporaryDirectory(prefix="col_class_c5_") as folder:
        scratch = Path(folder)
        copy_inputs(scratch)
        target = scratch / column_classification.CONTRACT
        target.unlink()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            first = column_classification.write_project(scratch, compiled)
            first_bytes = target.read_bytes()
            second = column_classification.write_project(scratch, compiled)
            second_bytes = target.read_bytes()
        committed = (ROOT / column_classification.CONTRACT).read_bytes()
        out["case5_write_twice_gives_same_bytes_matching_committed"] = first == 0 and second == 0 and first_bytes == second_bytes == committed
    return out


def cases() -> dict[str, bool]:
    """Run every case and return its outcome."""
    results: dict[str, bool] = {}
    with LaunchPool(max_workers=2) as pool, tempfile.TemporaryDirectory(prefix="col_class_base_") as folder:
        opened, new_reader = pool.submit(opened_files), pool.submit(new_reader_check)
        compiled = bronze_consumer_declare.compile_project(ROOT / "dbt", Path(folder) / "target", select="fqn:*")
        for case in (
            case_map_is_compared_as_text,
            case_unlisted_published_carrier,
            case_pseudonym_in_publish_contract,
            case_pseudonym_names_of_the_load,
            case_carrier_without_a_classification,
            case_messages_without_values,
            case_engine_inputs,
            case_engine_errors_without_values,
            case_broken_names,
            case_files_that_cannot_be_read,
            case_current_tree_and_idempotent_write,
        ):
            results.update(case(compiled))
        results.update(case_review_models())
        results.update(case_one_boundary())
        results.update(case_group_inputs(opened.result(), compiled))
        result = new_reader.result()
        results["case2_real_command_refuses_a_map_without_a_new_reader"] = (
            result.returncode == 1 and result.stderr.splitlines()[0] == f"{column_classification.CONTRACT}: {DRIFT[0]}"
        )
    return results


def main() -> int:
    """Run the cases, write the report and return 1 when any case fails."""
    started = datetime.now(UTC)
    outcome = cases()
    folder = ROOT / "data" / "e2e" / "column_classification"
    folder.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {"run_at_utc": started.strftime("%Y%m%dT%H%M%SZ"), "cases": outcome, "passed": all(outcome.values())}
    (folder / f"report_{report['run_at_utc']}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    for name, passed in outcome.items():
        sys.stdout.write(f"{'ok' if passed else 'FAIL':<5} {name}\n")
    sys.stdout.write(f"{sum(outcome.values())}/{len(outcome)} cases passed\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
