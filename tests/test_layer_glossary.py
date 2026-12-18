"""The layer-glossary repository check, run through its command line on a copy of the files it reads.

Contract: every bronze, silver and gold table, every declared column, every column of the silver column contract and the gold contract, and every staging
column that the bronze consumer contract names plus the two label-hold columns has a description,
every short form in a name or a description is explained (identifier-shaped forms included, and an upper-case form that is also a plain word only where the
reviewed list names it), only the approved short forms may stay open, every meaning of a publisher short form stands word for word in a quote from a listed
publisher's page, or from a complete record of a publisher dictionary row, whose source name holds the short form, only the pinned project short forms are
backed by a quote from a tracked file of the repository instead, and the generated descriptions file equals the dbt model files. A contract that names no table
or no column is a failure, not a pass with nothing checked. Each case plants one defect in a fresh copy and expects the check to fail on that defect; the
unchanged copy passes, so no case can pass through a check that always fails.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import re
import shutil
import sys
from collections.abc import Callable, Iterator
from itertools import chain
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from scripts.process import run_command
from scripts.quality import layer_glossary, repo_checks
from tests.support import check, with_user

ROOT = Path(__file__).resolve().parents[1]
FIXED = (
    "config/lakehouse/bronze_consumer_columns.json",
    "config/lakehouse/bronze_descriptions.json",
    "config/lakehouse/bronze_tables.json",
    "config/lakehouse/glossary.json",
    "config/lakehouse/glossary_plain_words.txt",
    "config/lakehouse/glossary_publisher_evidence.json",
    "config/lakehouse/glossary_publisher_hosts.txt",
    "config/lakehouse/layer_descriptions.json",
    "data_contracts/lakehouse/silver_publish.json",
    "data_contracts/lakehouse/silver_columns.json",
    "data_contracts/lakehouse/gold_contract.json",
)
SOURCES = "dbt/models/silver/staging/_bronze__sources.yml"
CONSUMER_COLUMNS = "config/lakehouse/bronze_consumer_columns.json"
STAGING = "dbt/models/silver/staging/_staging__models.yml"
GOLD = "dbt/models/gold/dimensions/_dimensions__models.yml"
SILVER = "dbt/models/silver/intermediate/_intermediate__models.yml"
COUNTY_FACTS = "dbt/models/gold/facts_county/_facts_county__models.yml"
GLOSSARY = "config/lakehouse/glossary.json"
PUBLISHER_EVIDENCE = "config/lakehouse/glossary_publisher_evidence.json"


def copy_of_inputs(target: Path) -> Path:
    paths = set(FIXED)
    for layer in ("silver", "gold"):
        paths |= {path.relative_to(ROOT).as_posix() for path in (ROOT / "dbt/models" / layer).rglob("*.yml")}
    document = json.loads((ROOT / GLOSSARY).read_text())
    entries = [*document["short_forms"].values(), *document["patterns"], *document["upper_case_forms"].values()]
    files = {entry.get("evidence", {}).get("file") for entry in entries} - {None}
    paths |= {file for file in files if (ROOT / file).is_file()}
    for relative in paths:
        (target / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / relative, target / relative)
    return target


@contextlib.contextmanager
def inside(root: Path) -> Iterator[io.StringIO]:
    """Run from ``root`` as a command would, with what it prints collected."""
    output = io.StringIO()
    with contextlib.chdir(root), contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        yield output


def findings(root: Path) -> tuple[int, str]:
    with inside(root) as output, mock.patch.object(sys, "argv", ["repo_checks", "layer-glossary"]):
        code = repo_checks.main()
    return code, output.getvalue()


def replace_once(root: Path, relative: str, old: str, new: str) -> None:
    path = root / relative
    text = path.read_text()
    check(text.count(old) >= 1, f"{relative} no longer holds {old!r}")
    path.write_text(text.replace(old, new, 1))


def regenerate(root: Path) -> None:
    with inside(root) as output:
        code = layer_glossary.main(["--write"])
    check(code == 0, output.getvalue())


def add_column(root: Path, relative: str, model: str, column: str, description: str | None) -> None:
    text = (root / relative).read_text()
    start = text.index(f"- name: {model}\n")
    anchor = text.index("columns:\n", start)
    line_start = text.rindex("\n", 0, anchor) + 1
    indent = " " * (anchor - line_start)
    first_item = text.index("- name:", anchor)
    item_indent = " " * (first_item - (text.rindex("\n", 0, first_item) + 1))
    entry = f"{item_indent}- name: {column}\n" + (f"{item_indent}  description: {json.dumps(description)}\n" if description else "")
    end = anchor + len("columns:\n")
    (root / relative).write_text(text[:end] + entry + text[end:])
    check(len(indent) <= len(item_indent), "the column list keeps its indentation")


def test_the_committed_files_pass(tmp_path: Path) -> None:
    code, output = findings(copy_of_inputs(tmp_path))
    check(code == 0, output)


def undescribed_gold_column(root: Path) -> None:
    add_column(root, GOLD, "dim_census_tract", "county_name", None)
    regenerate(root)


def undescribed_silver_column(root: Path) -> None:
    add_column(root, SILVER, "int_bls_county_series", "county_name", None)
    regenerate(root)


def silver_contract_column_no_model_declares(root: Path) -> None:
    edit_json(root, SILVER_COLUMNS, lambda document: document["models"]["int_bls_county_series"]["columns"].append(["county_name", "VARCHAR"]))


def gold_contract_column_no_model_declares(root: Path) -> None:
    column = {"footnote": None, "name": "county_name", "silver_column": "county_name", "type": "VARCHAR"}
    edit_json(root, GOLD_CONTRACT, lambda document: document["facts"]["fct_acs_county_value"]["columns"].append(column))


def staging_consumer_column_no_model_declares(root: Path) -> None:
    """A bronze column that a silver model reads through its staging model is a column of that staging table, so it needs a staging description."""
    edit_json(root, CONSUMER_COLUMNS, lambda document: document["tables"]["cms_hai_state"]["columns"].update(county_name=["int_hai_state_windows"]))


def staging_label_hold_column_undeclared(root: Path) -> None:
    """Every staging table that reads one copy of each stored file carries the file's label hold columns, so they need a staging description."""
    path = root / STAGING
    text = path.read_text()
    start = text.index("  - name: stg_acs_b16005\n")
    end = text.find("\n  - name: ", start + 1)
    block = re.sub(r"\n      - name: is_label_held\n        description: [^\n]*", "", text[start:end])
    path.write_text(text[:start] + block + text[end:])


def contract_column_declared_with_an_empty_description(root: Path) -> None:
    replace_once(
        root, SILVER, "      - name: measure\n        description: The LAUS measure named from its code.\n", '      - name: measure\n        description: ""\n'
    )
    regenerate(root)


def unexplained_name_token(root: Path) -> None:
    add_column(root, GOLD, "dim_census_tract", "zzqx_count", "A count of rows.")
    regenerate(root)


def unexplained_contract_column_token(root: Path) -> None:
    path = root / "data_contracts/lakehouse/silver_columns.json"
    document = json.loads(path.read_text())
    document["models"]["int_bls_county_series"]["columns"].append(["county_qqzv_rate", "DOUBLE"])
    path.write_text(json.dumps(document))


def unexplained_description_token(root: Path) -> None:
    add_column(root, SILVER, "int_bls_county_series", "county_name", "The county name from the WQXZ file.")
    regenerate(root)


def unexplained_bronze_table_token(root: Path) -> None:
    path = root / "config/lakehouse/bronze_tables.json"
    document = json.loads(path.read_text())
    document["classification"]["loader_tables"]["file_xkqv"] = {}
    path.write_text(json.dumps(document))


def undescribed_bronze_table(root: Path) -> None:
    path = root / "config/lakehouse/bronze_tables.json"
    document = json.loads(path.read_text())
    document["tables"].append({**document["tables"][0], "table": "county_population"})
    path.write_text(json.dumps(document))


def undescribed_silver_table(root: Path) -> None:
    path = root / "data_contracts/lakehouse/silver_publish.json"
    document = json.loads(path.read_text())
    document["publish"]["tables"]["int_county_population"] = {"merge_key": ["county_key"]}
    path.write_text(json.dumps(document))


def undescribed_gold_table(root: Path) -> None:
    path = root / "data_contracts/lakehouse/gold_contract.json"
    document = json.loads(path.read_text())
    document["publish"]["tables"]["dim_population"] = {"merge_key": ["population_sk"]}
    path.write_text(json.dumps(document))


def quote_not_in_evidence(root: Path) -> None:
    path = root / GLOSSARY
    document = json.loads(path.read_text())
    document["short_forms"]["dbt"]["evidence"]["quote"] = "a cartographer wrote this"
    path.write_text(json.dumps(document))


def meaning_without_evidence(root: Path) -> None:
    path = root / GLOSSARY
    document = json.loads(path.read_text())
    del document["short_forms"]["acs"]["evidence"]
    path.write_text(json.dumps(document))


def stale_descriptions(root: Path) -> None:
    add_column(root, GOLD, "dim_census_tract", "county_name", "The county name.")


def word_in_both_files(root: Path) -> None:
    path = root / "config/lakehouse/glossary_plain_words.txt"
    path.write_text("\n".join(sorted([*path.read_text().split(), "acs"])) + "\n")


@pytest.mark.parametrize(
    ("plant", "expected"),
    [
        (undescribed_gold_column, "gold.dim_census_tract.county_name has no description"),
        (undescribed_silver_column, "silver.int_bls_county_series.county_name has no description"),
        (silver_contract_column_no_model_declares, "silver.int_bls_county_series.county_name has no description"),
        (gold_contract_column_no_model_declares, "gold.fct_acs_county_value.county_name has no description"),
        (staging_consumer_column_no_model_declares, "silver.stg_cms_hai_state.county_name has no description"),
        (staging_label_hold_column_undeclared, "silver.stg_acs_b16005.is_label_held has no description"),
        (contract_column_declared_with_an_empty_description, "silver.int_bls_county_series.measure has no description"),
        (unexplained_name_token, "short form 'zzqx'"),
        (unexplained_contract_column_token, "short form 'qqzv'"),
        (unexplained_description_token, "short form 'wqxz'"),
        (unexplained_bronze_table_token, "short form 'xkqv'"),
        (undescribed_bronze_table, "bronze.county_population has no description"),
        (undescribed_silver_table, "silver.int_county_population has no description"),
        (undescribed_gold_table, "gold.dim_population has no description"),
        (quote_not_in_evidence, "dbt: its evidence quote is not in"),
        (meaning_without_evidence, "acs: needs a meaning and evidence with a quote"),
        (stale_descriptions, "layer_descriptions.json is not what the dbt model files say"),
        (word_in_both_files, "'acs' is in the glossary and in the plain words"),
    ],
    ids=lambda value: value.__name__ if callable(value) else "",
)
def test_a_planted_defect_fails_for_its_own_reason(tmp_path: Path, plant: Callable[[Path], None], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


def edit_glossary(root: Path, change: Callable[[dict[str, Any]], object]) -> None:
    path = root / GLOSSARY
    document = json.loads(path.read_text())
    change(document)
    path.write_text(json.dumps(document))


def described_as(description: str) -> Callable[[Path], None]:
    def plant(root: Path) -> None:
        add_column(root, SILVER, "int_bls_county_series", "county_name", description)
        regenerate(root)

    return plant


def meaning_quoted_from_a_file_only_one_machine_has(root: Path) -> None:
    evidence = {"file": "notes/project_guide.md", "quote": "Hospital Cartography Records Index System (HCRIS)", "local_only": True}
    edit_glossary(root, lambda document: document["short_forms"]["dbt"].update(evidence=evidence))


def meaning_quoted_from_a_file_no_checkout_has(root: Path) -> None:
    evidence = {"file": "notes/of_one_machine.md", "quote": "Hospital Cartography Records Index System"}
    edit_glossary(root, lambda document: document["short_forms"]["dbt"].update(evidence=evidence))


# The open short forms by name. The first list is the owner's (Dec 16 2026), less the forms a publisher page now explains.
# The second holds the forms whose meaning no publisher page states in its own words.
OPEN_SINCE_DESIGN_1 = [
    ["1231", "1500gm", "2500gm", "abrvtn", "brz", "c", "cal", "cat", "cdrs", "cehrt", "chem", "chp", "cn", "ctr", "cy", "dc", "defib", "depend"],
    ["dev", "dis", "ems", "emsa", "er", "exprtn", "fqhc", "fte", "geocat", "gnrl", "ic", "icu", "ip", "lev", "licee", "lvn", "mahr", "med", "mins", "mx"],
    ["naorathr", "pci", "perm", "prin", "ptbv", "py", "rndrng", "ssa", "stateabbr", "trad", "v1", "v2", "w", "wo"],
    ["zctas"],
]
OPEN_WITHOUT_A_PUBLISHER_LINE = [
    ["apr", "aug", "bh", "c01", "c02", "card", "cath", "ccns", "cen", "cens", "cntl", "dec", "diag", "ep", "feb", "gac", "gen", "hrt", "hsa", "ids", "inpat"],
    ["jan", "jul", "jun", "lic", "lpnsthr", "mar", "may", "mup", "na", "nov", "nursehr", "oct", "oper", "outpat", "pats", "peds", "ph", "pk", "proc", "prov"],
    ["rec", "recov", "rm", "rnahw", "rnhr", "rnsal", "rpt", "sep", "subtot", "surg", "teach", "ther", "toc", "vst", "xxx", "xxxxx"],
]
# Two notations of Connecticut county codes. The publishers' pages list the codes one by one and state no rule for their first digits.
OPEN_WITHOUT_A_PUBLISHER_RULE = ["090xx", "091xx"]
# The project's own short forms, patterns and upper-case forms by name. Nothing else may take its meaning from a file of this repository.
PROJECT_FORMS = [
    ["bridge", "csv", "csvs", "dbt", "dd", "dim", "docx", "duckdb", "e2e", "fct", "hgi", "int", "iso", "json", "m", "md5", "mm", "pdf", "s3", "sas", "sha"],
    ["sha256", "sha256s", "sk", "soda3", "stg", "utf", "utf16", "yyyy"],
]
PROJECT_PATTERNS = ["c[0-9]{3}", "s[0-9]{2}", "[0-9]{4}q[1-4]"]
PROJECT_UPPER_CASE_FORMS = ["DATE", "INTEGER"]


def test_the_approved_open_short_forms_are_pinned() -> None:
    since_design_1, without_a_line = {*chain(*OPEN_SINCE_DESIGN_1)}, {*chain(*OPEN_WITHOUT_A_PUBLISHER_LINE)}
    pinned = since_design_1 | without_a_line | {*OPEN_WITHOUT_A_PUBLISHER_RULE}
    check(len(since_design_1) == 53 and len(pinned) == 112, f"{len(pinned)} pinned open short forms")
    check(pinned == layer_glossary.APPROVED_OPEN, f"{sorted(layer_glossary.APPROVED_OPEN ^ pinned)} differ from the pinned open short forms")


def test_the_project_short_forms_are_pinned() -> None:
    pinned = {*chain(*PROJECT_FORMS), *PROJECT_PATTERNS, *PROJECT_UPPER_CASE_FORMS}
    check(pinned == layer_glossary.PROJECT_FORMS, f"{sorted(layer_glossary.PROJECT_FORMS ^ pinned)} differ from the pinned project forms")
    document = json.loads((ROOT / GLOSSARY).read_text())
    patterns = {entry["pattern"]: entry for entry in document["patterns"]}
    marked = {name for name, entry in (document["short_forms"] | patterns | document["upper_case_forms"]).items() if entry["origin"] == "project"}
    check(marked == pinned, f"{sorted(marked ^ pinned)} differ from the pinned project forms")


def short_form_added_to_open(root: Path) -> None:
    edit_glossary(root, lambda document: document["open"].update(zzqx="zzqx_count, a new column"))
    unexplained_name_token(root)


def open_form_nothing_uses(root: Path) -> None:
    edit_glossary(root, lambda document: document["open"].update(qqzw="nowhere"))


def reviewed_form_without_a_meaning(root: Path) -> None:
    edit_glossary(root, lambda document: document["upper_case_forms"]["FROM"].update(meaning=" "))


def reviewed_form_without_contexts(root: Path) -> None:
    edit_glossary(root, lambda document: document["upper_case_forms"]["FROM"].update(contexts=[]))


def reviewed_context_without_its_form(root: Path) -> None:
    edit_glossary(root, lambda document: document["upper_case_forms"]["FROM"]["contexts"].append("define the survey period"))


def reviewed_context_that_no_description_holds(root: Path) -> None:
    edit_glossary(root, lambda document: document["upper_case_forms"]["FROM"]["contexts"].append("FROM here to nowhere in particular"))


@pytest.mark.parametrize(
    ("plant", "expected"),
    [
        (meaning_quoted_from_a_file_only_one_machine_has, "dbt: its evidence needs exactly a tracked file and a quote from it"),
        (meaning_quoted_from_a_file_no_checkout_has, "dbt: its evidence quote is not in notes/of_one_machine.md"),
        (described_as("The value of ZX_QV in the file."), "short form 'zx'"),
        (described_as("The value of ACS_QQZV in the file."), "short form 'qqzv'"),
        (described_as("The value of acs_QQZV in the file."), "short form 'qqzv'"),
        (described_as("The value of ACS_OR in the file."), "upper-case 'OR'"),
        (described_as("The county OR the state."), "upper-case 'OR'"),
        (described_as("Rows FROM another file."), "upper-case 'FROM'"),
        (described_as("FROM and TO define the survey period. Rows FROM another file."), "upper-case 'FROM'"),
        (described_as("Copied (MUA_DET.csv) and then MUA_DET again."), "short form 'det'"),
        (short_form_added_to_open, "'zzqx' is under open and is not one of the approved open short forms"),
        (open_form_nothing_uses, "'qqzw' is under open and is not one of the approved open short forms"),
        (reviewed_form_without_a_meaning, "FROM: a reviewed upper-case form needs a meaning and the words around it in a description"),
        (reviewed_form_without_contexts, "FROM: a reviewed upper-case form needs a meaning and the words around it in a description"),
        (reviewed_context_without_its_form, "FROM: its context 'define the survey period' does not hold it"),
        (reviewed_context_that_no_description_holds, "FROM: no description holds its context 'FROM here to nowhere in particular'"),
    ],
    ids=[
        "local_only_quote",
        "absent_file",
        "identifier",
        "identifier_with_a_known_part",
        "mixed_case_identifier",
        "plain_word_in_an_identifier",
        "plain_word_collision",
        "reviewed_form_outside_its_context",
        "reviewed_form_inside_and_outside",
        "reviewed_identifier_outside_its_context",
        "open_addition_in_use",
        "open_addition_unused",
        "no_meaning",
        "no_contexts",
        "context_without_the_form",
        "stale_context",
    ],
)
def test_a_form_or_a_quote_the_reader_cannot_check_fails_for_its_own_reason(tmp_path: Path, plant: Callable[[Path], None], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


@pytest.mark.parametrize(
    "description", ["The value of ZX_ in the file.", "The value of _QV_ZX in the file.", "The value of __qv_ZX__ in the file.", "Ends with ACS_QV_."]
)
def test_an_identifier_with_an_underscore_at_its_edge_is_read(tmp_path: Path, description: str) -> None:
    root = copy_of_inputs(tmp_path)
    described_as(description)(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    expected = "short form 'zx'" if "ZX" in description else "short form 'qv'"
    check(expected in output, f"expected {expected!r} in\n{output}")


def test_every_part_of_an_identifier_with_underscores_at_both_edges_is_read() -> None:
    parts = list(layer_glossary.read_tokens("The value of _QV_ZX in the file, then __QA__QB__.", {}))
    check(parts == ["QV", "ZX", "QA", "QB"], f"{parts}")


REVIEWED = ["BCD_HPSA_FCT_DET_PC", "DATE", "FROM", "INTEGER", "MUA_DET", "TO"]


@pytest.mark.parametrize("form", REVIEWED)
def test_a_reviewed_upper_case_meaning_without_evidence_fails(tmp_path: Path, form: str) -> None:
    root = copy_of_inputs(tmp_path)
    edit_glossary(root, lambda document: document["upper_case_forms"][form].pop("evidence", None))
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(f"{form}: needs a meaning and evidence with a quote" in output, output)


@pytest.mark.parametrize(
    ("evidence", "expected"),
    [
        ({"file": "dbt/models/silver/intermediate/_intermediate__models.yml", "quote": "a cartographer wrote this"}, "DATE: its evidence quote is not in"),
        ({"file": "notes/of_one_machine.md", "quote": "DATE"}, "DATE: its evidence quote is not in notes/of_one_machine.md"),
        ({"file": "dbt/models/silver/intermediate/_intermediate__models.yml"}, "DATE: needs a meaning and evidence with a quote"),
        (
            {"file": "dbt/models/silver/intermediate/_intermediate__models.yml", "quote": "DATE", "local_only": True},
            "DATE: its evidence needs exactly a tracked file and a quote from it",
        ),
    ],
    ids=["quote_not_in_the_file", "file_no_checkout_has", "no_quote", "extra_key"],
)
def test_a_reviewed_upper_case_meaning_with_evidence_nobody_can_check_fails(tmp_path: Path, evidence: dict[str, object], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    edit_glossary(root, lambda document: document["upper_case_forms"]["DATE"].update(evidence=evidence))
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


def blank_quote(root: Path) -> None:
    edit_glossary(root, lambda document: document["short_forms"]["acs"]["evidence"].update(quote=" "))


def blank_publisher_quote(root: Path) -> None:
    cite_publisher_row(root, {"bus": ROW}, quote=" ")


def edit_json(root: Path, relative: str, change: Callable[[dict[str, Any]], object]) -> None:
    path = root / relative
    document = json.loads(path.read_text())
    change(document)
    path.write_text(json.dumps(document))


def no_bronze_tables(root: Path) -> None:
    edit_json(root, "config/lakehouse/bronze_tables.json", lambda document: document.update(tables=[]))


def no_silver_tables(root: Path) -> None:
    edit_json(root, "data_contracts/lakehouse/silver_publish.json", lambda document: document["publish"].update(tables={}))


def no_gold_tables(root: Path) -> None:
    edit_json(root, "data_contracts/lakehouse/gold_contract.json", lambda document: document["publish"].update(tables={}))


def no_silver_columns(root: Path) -> None:
    edit_json(root, "data_contracts/lakehouse/silver_columns.json", lambda document: document.update(models={}))


def no_gold_columns(root: Path) -> None:
    def change(document: dict[str, Any]) -> None:
        for section in ("dimensions_and_bridges", "facts"):
            document[section] = {}

    edit_json(root, "data_contracts/lakehouse/gold_contract.json", change)


@pytest.mark.parametrize(
    ("plant", "expected"),
    [
        (blank_quote, "acs: needs a meaning and evidence with a quote"),
        (blank_publisher_quote, "bus: needs a meaning and evidence with a quote"),
        (no_bronze_tables, "names no bronze table, so no bronze table was checked"),
        (no_silver_tables, "names no silver table, so no silver table was checked"),
        (no_gold_tables, "names no gold table, so no gold table was checked"),
        (no_silver_columns, "names no silver column, so no silver column name was checked"),
        (no_gold_columns, "names no gold column, so no gold column name was checked"),
    ],
    ids=lambda value: value.__name__ if callable(value) else "",
)
def test_evidence_that_is_empty_is_not_nothing_to_check(tmp_path: Path, plant: Callable[[Path], None], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


def test_a_quote_from_a_file_git_does_not_track_fails_where_the_file_exists(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)
    for arguments in (["init", "--quiet"], ["add", "."]):
        done = run_command("git", arguments, cwd=root, timeout=60)
        check(done.returncode == 0, done.stderr)
    code, output = findings(root)
    check(code == 0, output)
    (root / "notes").mkdir(exist_ok=True)
    (root / "notes/of_one_machine.md").write_text("Hospital Cartography Records Index System\n")
    meaning_quoted_from_a_file_no_checkout_has(root)
    code, output = findings(root)
    check(code == 1 and "dbt: its evidence file notes/of_one_machine.md is not tracked" in output, f"exit {code}\n{output}")


# A publisher dictionary row as the live run records it for an open short form. The wording is a stand-in, because the real one is read in the live run only.
ROW = {"table": "hud_zip_county", "column": "bus_ratio", "quote": "Stand-in publisher text: share of zqv business addresses."}


def cite_publisher_row(root: Path, records: dict[str, object], quote: str = "share of zqv business addresses") -> None:
    """Explain the short form ``bus`` as the data-only fix does: its meaning, with the publisher evidence file as its evidence."""
    path = root / GLOSSARY
    document = json.loads(path.read_text())
    document["short_forms"]["bus"] = {"meaning": "business addresses", "origin": "publisher", "evidence": {"file": PUBLISHER_EVIDENCE, "quote": quote}}
    path.write_text(json.dumps(document))
    set_records(root, records)


def set_records(root: Path, records: dict[str, object]) -> None:
    path = root / PUBLISHER_EVIDENCE
    document = json.loads(path.read_text())
    document["short_forms"] = records
    path.write_text(json.dumps(document))


def test_an_open_short_form_is_explained_by_the_publisher_dictionary_row_the_live_run_found(tmp_path: Path) -> None:
    """What the route without a page is for (owner, Dec 16 2026): a short form stays open while no publisher page states its meaning, and the live run fills it
    from a row of the publisher's own dictionary in the bronze layer. There is no page to read again, so the re-read lists the entry as ``no_page_record``."""
    root = copy_of_inputs(tmp_path)
    check("bus" in json.loads((root / GLOSSARY).read_text())["short_forms"], "the glossary has no bus entry: use another short form")
    cite_publisher_row(root, {"bus": ROW})
    code, output = findings(root)
    check(code == 0, output)


def cited_without_a_record(root: Path) -> None:
    cite_publisher_row(root, {})


def cited_with_the_quote_under_another_short_form(root: Path) -> None:
    cite_publisher_row(root, {"oth": ROW})


def record_without_its_column(root: Path) -> None:
    cite_publisher_row(root, {"bus": {key: value for key, value in ROW.items() if key != "column"}})


def record_with_an_empty_quote(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "quote": "  "}})


def record_with_a_quote_that_is_not_text(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "quote": ["share of zqv business addresses"]}})


def record_with_an_unknown_key(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "guess": "business"}})


def record_of_a_table_bronze_does_not_hold(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "table": "hud_zip_planet"}})


def record_with_a_column_that_is_no_name(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "column": "bus ratio"}})


def quote_that_the_publisher_text_does_not_hold(root: Path) -> None:
    cite_publisher_row(root, {"bus": ROW}, quote="share of residential addresses")


def quote_that_only_the_record_keys_hold(root: Path) -> None:
    cite_publisher_row(root, {"bus": ROW}, quote="hud_zip_county")


def record_of_another_column(root: Path) -> None:
    cite_publisher_row(root, {"bus": {**ROW, "column": "res_ratio"}})


def record_whose_quote_states_another_meaning(root: Path) -> None:
    cite_publisher_row(root, {"bus": ROW}, quote="share of zqv")


def glossary_entry(document: dict[str, Any], form: str) -> dict[str, Any]:
    """The entry of a short form, a pattern or an upper-case form."""
    patterns = {entry["pattern"]: entry for entry in document["patterns"]}
    return (document["short_forms"] | patterns | document["upper_case_forms"])[form]


def with_entry(form: str, **changes: object) -> Callable[[Path], None]:
    return lambda root: edit_glossary(root, lambda document: glossary_entry(document, form).update(changes))


def with_evidence(form: str, **changes: object) -> Callable[[Path], None]:
    """Change keys of the evidence of ``form``; a key given as None is taken out."""

    def change(document: dict[str, Any]) -> None:
        evidence = glossary_entry(document, form)["evidence"]
        evidence.update(changes)
        for key in [key for key, value in evidence.items() if value is None]:
            del evidence[key]

    return lambda root: edit_glossary(root, change)


def meaning_and_evidence_of_another_form(root: Path) -> None:
    def change(document: dict[str, Any]) -> None:
        forms = document["short_forms"]
        forms["sahie"].update(meaning=forms["saipe"]["meaning"], evidence=forms["saipe"]["evidence"])

    edit_glossary(root, change)


def publisher_form_marked_project(root: Path) -> None:
    evidence = {"file": COUNTY_FACTS, "quote": "American Community Survey"}
    check("American Community Survey" in (root / COUNTY_FACTS).read_text(), "the case would fail for another reason")
    with_entry("acs", origin="project", evidence=evidence)(root)


NOT_WORD_FOR_WORD = "its meaning is not word for word in its evidence quote"
ONE_FORM = "its evidence quote holds {!r}, one form of the pattern: quote the text that states the rule"
PAGE_KEYS = "a publisher's short form needs evidence with exactly a url, the date it was read, a quote and form_in_source, each as text"
PAGE_URL = "its evidence url is not an https page of a host in glossary_publisher_hosts.txt"
EM_PATTERN = "[em][0-9]{3}"
CONTROL_PATTERN, FAMILY_PATTERN, QUARTER_PATTERN = "c[0-9]{3}", "s[0-9]{2}", "[0-9]{4}q[1-4]"
PUBLISHER_RULES: dict[str, tuple[Callable[[Path], None], str]] = {
    "one_word_off": (with_entry("acs", meaning="American Community Census"), f"acs: {NOT_WORD_FOR_WORD}"),
    "one_more_word": (with_entry("acs", meaning="American Community Survey estimates"), f"acs: {NOT_WORD_FOR_WORD}"),
    "a_word_left_out": (with_entry("acs", meaning="American Survey"), f"acs: {NOT_WORD_FOR_WORD}"),
    "the_same_words_in_another_order": (with_entry("acs", meaning="Community American Survey"), f"acs: {NOT_WORD_FOR_WORD}"),
    "another_ending": (with_entry("acs", meaning="American Communities Survey"), f"acs: {NOT_WORD_FOR_WORD}"),
    "other_punctuation": (with_entry("hai", meaning="Healthcare Associated Infections"), f"hai: {NOT_WORD_FOR_WORD}"),
    "pattern_one_word_off": (with_entry(EM_PATTERN, meaning="a letter to show the variable type"), f"{EM_PATTERN}: {NOT_WORD_FOR_WORD}"),
    "pattern_quote_of_one_control": (
        with_entry(CONTROL_PATTERN, meaning="C177", evidence={"file": SILVER, "quote": "C177 and C177.02, conditional"}),
        f"{CONTROL_PATTERN}: {ONE_FORM.format('C177')}",
    ),
    "pattern_quote_of_one_family": (
        with_entry(FAMILY_PATTERN, meaning="registry family", evidence={"file": SILVER, "quote": "HCRIS public use file, registry family S01"}),
        f"{FAMILY_PATTERN}: {ONE_FORM.format('S01')}",
    ),
    "pattern_quote_of_one_quarter": (
        with_entry(QUARTER_PATTERN, meaning="for example 2021Q1", evidence={"file": SILVER, "quote": "for example 2021Q1"}),
        f"{QUARTER_PATTERN}: {ONE_FORM.format('2021Q1')}",
    ),
    "pattern_quote_of_one_publisher_variable": (
        with_evidence(
            EM_PATTERN, quote="B19013_E001: a letter to indicate the variable type (E = estimate, M = margin of error), and a three-digit line number"
        ),
        f"{EM_PATTERN}: {ONE_FORM.format('E001')}",
    ),
    "project_pattern_meaning_its_quote_does_not_state": (
        with_entry(FAMILY_PATTERN, meaning="source family of the source registry"),
        f"{FAMILY_PATTERN}: {NOT_WORD_FOR_WORD}",
    ),
    "upper_case_one_word_off": (with_entry("FROM", meaning="Survey Period (From Date)"), f"FROM: {NOT_WORD_FOR_WORD}"),
    "another_variable": (meaning_and_evidence_of_another_form, "sahie: its source name 'SAIPE' does not hold it"),
    "source_name_of_a_longer_form": (with_evidence("acs", form_in_source="ACSX_ID"), "acs: its source name 'ACSX_ID' does not hold it"),
    "source_name_with_the_parts_apart": (with_evidence("MUA_DET", form_in_source="MUA_X_DET"), "MUA_DET: its source name 'MUA_X_DET' does not hold it"),
    "source_name_outside_the_pattern": (with_evidence(EM_PATTERN, form_in_source="B01001C_E01"), f"{EM_PATTERN}: its source name 'B01001C_E01'"),
    "http": (with_evidence("acs", url="http://www.census.gov/programs-surveys/acs"), f"acs: {PAGE_URL}"),
    "host_off_the_list": (with_evidence("acs", url="https://www.example.org/acs"), f"acs: {PAGE_URL}"),
    "listed_host_as_a_user_name": (with_evidence("acs", url=with_user("www.census.gov", "www.example.org", "/acs")), f"acs: {PAGE_URL}"),
    "user_name_before_a_listed_host": (with_evidence("acs", url=with_user("reader", "www.census.gov", "/acs")), f"acs: {PAGE_URL}"),
    "listed_host_inside_another_host": (with_evidence("acs", url="https://www.census.gov.example.org/acs"), f"acs: {PAGE_URL}"),
    "another_port": (with_evidence("acs", url="https://www.census.gov:8443/acs"), f"acs: {PAGE_URL}"),
    "no_url": (with_evidence("acs", url=None), f"acs: {PAGE_KEYS}"),
    "no_read_date": (with_evidence("acs", read=None), f"acs: {PAGE_KEYS}"),
    "blank_read_date": (with_evidence("acs", read=" "), f"acs: {PAGE_KEYS}"),
    "no_source_name": (with_evidence("acs", form_in_source=None), f"acs: {PAGE_KEYS}"),
    "key_nobody_checks": (with_evidence("acs", local_only=True), f"acs: {PAGE_KEYS}"),
    "file_of_the_repository": (with_entry("acs", evidence={"file": COUNTY_FACTS, "quote": "American Community Survey"}), f"acs: {PAGE_KEYS}"),
    "read_date_that_is_no_date": (with_evidence("acs", read="2026-13-01"), "acs: its read date '2026-13-01' is not a date written as YYYY-MM-DD"),
    "read_date_in_another_form": (with_evidence("acs", read="20261217"), "acs: its read date '20261217' is not a date written as YYYY-MM-DD"),
    "marked_project": (publisher_form_marked_project, "acs: is marked as the project's own and is not one of the project's short forms"),
    "no_origin": (with_entry("acs", origin=None), "acs: its origin is neither publisher nor project"),
    "note_with_an_unlisted_word": (with_entry("acs", note="a zyzzyva survey"), "acs: its note holds 'zyzzyva', which is neither a plain word"),
    "note_that_is_not_text": (with_entry("acs", note=["survey"]), "acs: its note is not text"),
    "unknown_entry_key": (with_entry("acs", remark="the survey"), "acs: has the unknown key 'remark'"),
}


@pytest.mark.parametrize("case", PUBLISHER_RULES)
def test_a_publisher_meaning_that_breaks_a_rule_fails_for_its_own_reason(tmp_path: Path, case: str) -> None:
    plant, expected = PUBLISHER_RULES[case]
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


def test_the_rules_of_the_project_patterns_hold_for_the_registry() -> None:
    """The check shows that a pattern's meaning is in its quote. That the quoted rule is true is checked here, against the registry it speaks of."""
    registry = json.loads((ROOT / "config/acquisition/source_registry.json").read_text())
    families = [family["id"] for family in registry["source_families"]]
    check(bool(families) and all(re.fullmatch(r"S[0-9]{2}", family) for family in families), f"{families}")
    controls = {control["id"]: control.get("parent_id") for control in registry["measure_controls"]}
    top, children = [name for name, parent in controls.items() if not parent], {name: parent for name, parent in controls.items() if parent}
    check(bool(top) and all(re.fullmatch(r"[CEL][0-9]{3}", name) for name in top), f"{[name for name in top if not re.fullmatch(r'[CEL][0-9]{3}', name)]}")
    check(all(re.fullmatch(r"[CE][0-9]{3}\.([0-9]{2}|[a-z_]+)", name) for name in children), "a child control has another form")


def test_only_letter_case_and_white_space_may_differ_from_the_quote(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)
    with_entry("acs", meaning="american  COMMUNITY\n survey", note="table 12 of a survey")(root)
    code, output = findings(root)
    check(code == 0, output)


def test_a_host_taken_off_the_list_fails_its_records(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)
    replace_once(root, "config/lakehouse/glossary_publisher_hosts.txt", "www.census.gov\n", "")
    code, output = findings(root)
    check(code == 1 and f"acs: {PAGE_URL}" in output, f"exit {code}\n{output}")


def incomplete_record_that_nothing_cites(root: Path) -> None:
    set_records(root, {"oth": {"table": "hud_zip_county"}})


def evidence_file_that_is_missing(root: Path) -> None:
    (root / PUBLISHER_EVIDENCE).unlink()


@pytest.mark.parametrize(
    ("plant", "expected"),
    [
        (cited_without_a_record, "bus: glossary_publisher_evidence.json has no record for it"),
        (cited_with_the_quote_under_another_short_form, "bus: glossary_publisher_evidence.json has no record for it"),
        (record_without_its_column, "bus: its publisher dictionary record needs a table, a column and a quote"),
        (record_with_an_empty_quote, "bus: its publisher dictionary record needs a table, a column and a quote"),
        (record_with_a_quote_that_is_not_text, "bus: its publisher dictionary record needs a table, a column and a quote"),
        (record_with_an_unknown_key, "bus: its publisher dictionary record needs a table, a column and a quote"),
        (record_of_a_table_bronze_does_not_hold, "bus: its publisher dictionary record names hud_zip_planet, which is not a bronze table"),
        (record_with_a_column_that_is_no_name, "bus: its publisher dictionary record names the column 'bus ratio', which is not a column name"),
        (quote_that_the_publisher_text_does_not_hold, "bus: its evidence quote is not in the publisher text of its record"),
        (quote_that_only_the_record_keys_hold, "bus: its evidence quote is not in the publisher text of its record"),
        (record_of_another_column, "bus: its source name 'res_ratio' does not hold it"),
        (record_whose_quote_states_another_meaning, "bus: its meaning is not word for word in its evidence quote"),
        (incomplete_record_that_nothing_cites, "oth: its publisher dictionary record needs a table, a column and a quote"),
        (evidence_file_that_is_missing, "glossary_publisher_evidence.json is missing or is not"),
    ],
    ids=lambda value: value.__name__ if callable(value) else "",
)
def test_incomplete_publisher_evidence_fails_for_its_own_reason(tmp_path: Path, plant: Callable[[Path], None], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


@pytest.mark.parametrize(
    ("description", "token"),
    [
        ("The value of 1501GM in the file.", "1501gm"),
        ("The value of 1501gm in the file.", "1501gm"),
        ("The value of 1501GM_count in the file.", "1501gm"),
        ("The value of count_1501Gm in the file.", "1501gm"),
        ("The value of ZxQv in the file.", "zxqv"),
        ("The value of zxQV in the file.", "zxqv"),
        ("The value of ZXQVs in the file.", "zxqvs"),
        ("The value of ZX-77q in the file.", "77q"),
        ("The value of ACS.q9z in the file.", "q9z"),
        ("The value of zqxw_ACS in the file.", "zqxw"),
        ("The value of Zxqv_ACS in the file.", "zxqv"),
        ("The value of zxqv_count in the file.", "zxqv"),
        ("The value of count_zxqv in the file.", "zxqv"),
        ("The value of ZXQV_count in the file.", "zxqv"),
        ("The value of zxqv_2 in the file.", "zxqv"),
        ("The value of county2_zxqv in the file.", "zxqv"),
    ],
    ids=[
        "digit_leading",
        "digit_leading_lower",
        "digit_leading_first",
        "digit_leading_last",
        "mixed_case",
        "lower_first",
        "plural",
        "after_a_hyphen",
        "after_a_dot",
        "lower_part_of_an_identifier",
        "capitalized_part_of_an_identifier",
        "first_part_of_a_lower_case_identifier",
        "last_part_of_a_lower_case_identifier",
        "upper_case_part_beside_a_lower_case_part",
        "lower_case_part_beside_a_number",
        "lower_case_part_after_a_part_with_a_digit",
    ],
)
def test_every_shape_of_token_with_a_letter_is_read(tmp_path: Path, description: str, token: str) -> None:
    root = copy_of_inputs(tmp_path)
    described_as(description)(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(f"short form {token!r}" in output, f"expected {token!r} in\n{output}")


@pytest.mark.parametrize(
    "description",
    [
        "Zebras graze beside the Quagmire.",
        "The zxqv value, a zxqv-count.",
        "The value of county_count in the file.",
        "Rows of 1501 and 2024-12-31, 100 percent.",
    ],
    ids=["prose_words", "standalone_lower_case_words", "explained_lower_case_identifier", "numbers"],
)
def test_ordinary_words_and_numbers_are_not_short_forms(tmp_path: Path, description: str) -> None:
    root = copy_of_inputs(tmp_path)
    described_as(description)(root)
    code, output = findings(root)
    check(code == 0, output)


def test_a_name_is_split_at_every_character_that_is_no_letter_or_digit(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)
    add_column(root, GOLD, "dim_census_tract", "county-1501gm", "The county value.")
    regenerate(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check("short form '1501gm' in the name county-1501gm" in output, output)


PLAIN = "config/lakehouse/glossary_plain_words.txt"


def with_plain_word(word: str) -> Callable[[Path], None]:
    def plant(root: Path) -> None:
        path = root / PLAIN
        path.write_text("\n".join(sorted({*path.read_text().split(), word})) + "\n")

    return plant


def prefix_without_a_meaning(root: Path) -> None:
    edit_glossary(root, lambda document: document["short_forms"].pop("bridge", None))


def prefix_that_is_only_open(root: Path) -> None:
    def change(document: dict[str, Any]) -> None:
        document["short_forms"].pop("bridge", None)
        document["open"]["bridge"] = "the gold bridge tables"

    edit_glossary(root, change)


def gold_table_with_a_new_prefix(root: Path) -> None:
    table = {"merge_key": ["county_key"]}
    edit_json(root, "data_contracts/lakehouse/gold_contract.json", lambda document: document["publish"]["tables"].update(agg_county=table))


def silver_table_with_a_new_prefix(root: Path) -> None:
    table = {"merge_key": ["county_key"]}
    edit_json(root, "data_contracts/lakehouse/silver_publish.json", lambda document: document["publish"]["tables"].update(tmp_county=table))


def pinned_prefix_no_contract_uses(root: Path) -> None:
    def change(document: dict[str, Any]) -> None:
        tables = document["publish"]["tables"]
        document["publish"]["tables"] = {name: table for name, table in tables.items() if not name.startswith("bridge_")}

    edit_json(root, "data_contracts/lakehouse/gold_contract.json", change)


@pytest.mark.parametrize(
    ("plant", "expected"),
    [
        (with_plain_word("bridge"), "'bridge' is a required prefix, so it cannot be a plain word"),
        (with_plain_word("dim"), "'dim' is a required prefix, so it cannot be a plain word"),
        (with_plain_word("fct"), "'fct' is a required prefix, so it cannot be a plain word"),
        (with_plain_word("int"), "'int' is a required prefix, so it cannot be a plain word"),
        (with_plain_word("stg"), "'stg' is a required prefix, so it cannot be a plain word"),
        (with_plain_word("bridge_"), "'bridge_' is not a word in lower case"),
        (with_plain_word("Zebra"), "'Zebra' is not a word in lower case"),
        (with_plain_word("zx7"), "'zx7' is not a word in lower case"),
        (prefix_without_a_meaning, "the required prefix 'bridge_' has no meaning in the glossary"),
        (prefix_that_is_only_open, "the required prefix 'bridge_' has no meaning in the glossary"),
        (gold_table_with_a_new_prefix, "a published table begins with 'agg_', which is not one of the required prefixes"),
        (silver_table_with_a_new_prefix, "a published table begins with 'tmp_', which is not one of the required prefixes"),
        (pinned_prefix_no_contract_uses, "the required prefix 'bridge_' begins no published silver or gold table"),
    ],
    ids=[
        "bridge_in_plain_words",
        "dim_in_plain_words",
        "fct_in_plain_words",
        "int_in_plain_words",
        "stg_in_plain_words",
        "underscore_in_plain_words",
        "capital_in_plain_words",
        "digit_in_plain_words",
        "prefix_without_a_meaning",
        "prefix_under_open",
        "new_gold_prefix",
        "new_silver_prefix",
        "unused_pinned_prefix",
    ],
)
def test_the_required_prefixes_and_the_plain_words_keep_their_rules(tmp_path: Path, plant: Callable[[Path], None], expected: str) -> None:
    root = copy_of_inputs(tmp_path)
    plant(root)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output, f"expected {expected!r} in\n{output}")


CONSUMERS = "config/lakehouse/bronze_consumer_columns.json"


def test_a_name_only_the_bronze_consumer_contract_holds_is_read(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)

    def change(document: dict[str, Any]) -> None:
        for section in ("short_forms", "open"):
            document[section].pop("abrvtn", None)

    edit_glossary(root, change)
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check(CONSUMERS in output and "short form 'abrvtn' in the name rndrng_prvdr_state_abrvtn" in output, output)


def test_a_bronze_consumer_contract_without_a_column_is_not_nothing_to_check(tmp_path: Path) -> None:
    root = copy_of_inputs(tmp_path)
    edit_json(root, CONSUMERS, lambda document: document.update(tables={}))
    code, output = findings(root)
    check(code == 1, f"exit {code}\n{output}")
    check("names no bronze consumer column, so no bronze consumer column name was checked" in output, output)


Rename = Callable[[str], str]


def rename_keys(entries: dict[str, Any], rename: Rename) -> dict[str, Any]:
    return {rename(name): entry for name, entry in entries.items()}


def in_json(relative: str, change: Callable[[dict[str, Any], Rename], None]) -> Callable[[Path, Rename], None]:
    return lambda root, rename: edit_json(root, relative, lambda document: change(document, rename))


def in_yaml(paths: Callable[[Path], list[Path]], change: Callable[[Any, Rename], None]) -> Callable[[Path, Rename], None]:
    def apply(root: Path, rename: Rename) -> None:
        yaml = importlib.import_module("yaml")
        for path in paths(root):
            document = yaml.safe_load(path.read_text())
            change(document, rename)
            path.write_text(yaml.safe_dump(document, sort_keys=False))

    return apply


def model_files(layer: str) -> Callable[[Path], list[Path]]:
    return lambda root: [path for path in sorted((root / "dbt/models" / layer).rglob("*.yml")) if path != root / SOURCES]


def source_files(root: Path) -> list[Path]:
    return [root / SOURCES]


def table_names(entries: list[dict[str, Any]], rename: Rename) -> None:
    for entry in entries:
        entry["name"] = rename(entry["name"])


def column_names(entries: list[dict[str, Any]], rename: Rename) -> None:
    for entry in entries:
        for column in entry.get("columns") or []:
            column["name"] = rename(column["name"])


def source_tables(document: Any) -> list[dict[str, Any]]:
    return [table for source in document["sources"] for table in source["tables"]]


def models_of(document: Any) -> list[dict[str, Any]]:
    return list(document.get("models") or [])


def bronze_map_tables(document: dict[str, Any], rename: Rename) -> None:
    for table in document["tables"]:
        table["table"] = rename(table["table"])


def bronze_map_loader_tables(document: dict[str, Any], rename: Rename) -> None:
    document["classification"]["loader_tables"] = rename_keys(document["classification"]["loader_tables"], rename)


def consumer_tables(document: dict[str, Any], rename: Rename) -> None:
    document["tables"] = rename_keys(document["tables"], rename)


def consumer_columns(document: dict[str, Any], rename: Rename) -> None:
    for entry in document["tables"].values():
        if "columns" in entry:
            entry["columns"] = rename_keys(entry["columns"], rename)


def publish_tables(document: dict[str, Any], rename: Rename) -> None:
    document["publish"]["tables"] = rename_keys(document["publish"]["tables"], rename)


def silver_contract_tables(document: dict[str, Any], rename: Rename) -> None:
    document["models"] = rename_keys(document["models"], rename)


def silver_contract_columns(document: dict[str, Any], rename: Rename) -> None:
    for model in document["models"].values():
        for column in model["columns"]:
            column[0] = rename(column[0])


def gold_section_tables(section: str) -> Callable[[dict[str, Any], Rename], None]:
    def change(document: dict[str, Any], rename: Rename) -> None:
        document[section] = rename_keys(document[section], rename)

    return change


def gold_section_columns(section: str) -> Callable[[dict[str, Any], Rename], None]:
    def change(document: dict[str, Any], rename: Rename) -> None:
        for table in document[section].values():
            for column in table.get("columns") or []:
                column["name"] = rename(column["name"])

    return change


BRONZE_MAP = "config/lakehouse/bronze_tables.json"
SILVER_PUBLISH = "data_contracts/lakehouse/silver_publish.json"
SILVER_COLUMNS = "data_contracts/lakehouse/silver_columns.json"
GOLD_CONTRACT = "data_contracts/lakehouse/gold_contract.json"
# Every place a table or column name the check must read is written, each with what rewrites all of its names in a copy of the inputs.
NAME_SOURCES: dict[str, Callable[[Path, Rename], None]] = {
    "bronze_map_tables": in_json(BRONZE_MAP, bronze_map_tables),
    "bronze_map_loader_tables": in_json(BRONZE_MAP, bronze_map_loader_tables),
    "bronze_consumer_tables": in_json(CONSUMERS, consumer_tables),
    "bronze_consumer_columns": in_json(CONSUMERS, consumer_columns),
    "silver_publish_tables": in_json(SILVER_PUBLISH, publish_tables),
    "silver_column_contract_tables": in_json(SILVER_COLUMNS, silver_contract_tables),
    "silver_column_contract_columns": in_json(SILVER_COLUMNS, silver_contract_columns),
    "gold_publish_tables": in_json(GOLD_CONTRACT, publish_tables),
    "gold_dimension_and_bridge_tables": in_json(GOLD_CONTRACT, gold_section_tables("dimensions_and_bridges")),
    "gold_dimension_and_bridge_columns": in_json(GOLD_CONTRACT, gold_section_columns("dimensions_and_bridges")),
    "gold_fact_tables": in_json(GOLD_CONTRACT, gold_section_tables("facts")),
    "gold_fact_columns": in_json(GOLD_CONTRACT, gold_section_columns("facts")),
    "dbt_bronze_source_tables": in_yaml(source_files, lambda document, rename: table_names(source_tables(document), rename)),
    "dbt_bronze_source_columns": in_yaml(source_files, lambda document, rename: column_names(source_tables(document), rename)),
    "dbt_silver_models": in_yaml(model_files("silver"), lambda document, rename: table_names(models_of(document), rename)),
    "dbt_silver_model_columns": in_yaml(model_files("silver"), lambda document, rename: column_names(models_of(document), rename)),
    "dbt_gold_models": in_yaml(model_files("gold"), lambda document, rename: table_names(models_of(document), rename)),
    "dbt_gold_model_columns": in_yaml(model_files("gold"), lambda document, rename: column_names(models_of(document), rename)),
}


@pytest.mark.parametrize("source", sorted(NAME_SOURCES))
def test_the_check_reads_every_name_of_every_source(tmp_path: Path, source: str) -> None:
    """Every distinct name of the source gets its own unexplained short form, in that source only, so a source or a name the check skips goes unreported."""
    root = copy_of_inputs(tmp_path)
    planted: dict[str, str] = {}

    def rename(name: str) -> str:
        if name not in planted:
            number = len(planted)
            letters = "".join(chr(ord("a") + number // 26**place % 26) for place in range(3))
            planted[name] = f"zq{letters}xj"
        return f"{name}_{planted[name]}"

    NAME_SOURCES[source](root, rename)
    check(bool(planted), f"{source} holds no name")
    code, output = findings(root)
    missed = sorted(name for name, token in planted.items() if f"short form {token!r} in the name {name}_{token} " not in output)
    check(not missed, f"{len(missed)} of {len(planted)} names of {source} were not read, the first: {missed[:5]}")
    check(code == 1, f"exit {code}\n{output}")
