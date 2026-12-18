"""Check that a reader can read every bronze, silver and gold table and column name, and generate the descriptions the layer dictionaries show.

    .venv/bin/python -m scripts.quality.repo_checks layer-glossary    # the check
    .venv/bin/python -m scripts.quality.layer_glossary --write        # rewrite config/lakehouse/layer_descriptions.json after a dbt description change

Run both from the repository root. The check fails when

- a bronze table of config/lakehouse/bronze_tables.json, a silver table of the silver publish contract or a gold table of the gold contract has no description
  (a bronze description is in the dbt sources file or, for a table silver does not read, in config/lakehouse/bronze_descriptions.json),
- a column that a dbt bronze source declares, or a silver or gold column that a model file declares or the silver column contract, the gold contract or the
  bronze consumer contract (through the staging table of its bronze table, with the label hold columns: ``staging_columns``) names, has no description: a
  contract column needs a declared, non-empty description in the model file of its table,
- a token that holds a letter, of a table name, of a column name (the declared columns and the columns of the bronze consumer contract
  config/lakehouse/bronze_consumer_columns.json, the silver column contract and the gold contract) or of a description, is neither in
  config/lakehouse/glossary.json nor in config/lakehouse/glossary_plain_words.txt, compared in lower case. A token is a maximal run of letters and digits
  (``tokens``), so an underscore and every other character ends one. The only tokens of a description that are not read are its ordinary words
  (``ordinary_word``): the parts of an identifier such as ``zxqv_count`` are read in any case, as in a name,
- a token of a description that is written in upper case is also a plain word (``OR``) and stands outside the words that the glossary's reviewed
  ``upper_case_forms`` list for it, or an entry of that list has no meaning, no context or a context that no description holds,
- a published silver or gold table begins with a prefix that is not one of ``REQUIRED_PREFIXES``, one of those prefixes begins no published table, has no
  meaning in the glossary or is a plain word, or a plain word is not made of the letters a to z alone,
- the bronze table map or a publish contract names no table, or the bronze consumer contract, the silver column contract or the gold contract names no column,
- a short form is under ``open`` in the glossary and is not one of the approved open short forms (``APPROVED_OPEN``),
- a glossary meaning, a reviewed upper-case form's included, has no evidence, a blank quote or an ``origin`` that is neither ``publisher`` nor ``project``,
- the meaning of an entry of origin ``publisher`` does not stand word for word in its evidence quote: after case folding and white-space collapsing it must be a
  contiguous part of the quote, so one word off, another order or other punctuation fails,
- the evidence of an entry of origin ``publisher`` is not complete: the page (``url``, https, a host of config/lakehouse/glossary_publisher_hosts.txt), the UTC
  date it was read (``read``), the line or field value (``quote``) and the name on that page that carries the short form (``form_in_source``),
- ``form_in_source`` does not hold the short form as a token, or the parts of an upper-case form as neighboring tokens (``tokens``, in any case),
- an entry of origin ``project`` is not one of the project's own short forms (``PROJECT_FORMS``), its quote is not in the file it names, or that file is not one
  every checkout has (checked in every checkout; inside a Git checkout the file must also be tracked),
- the evidence quote of a pattern, of either origin, holds one of the pattern's own forms (an example shows a spelling, not the rule) or does not hold the
  pattern's meaning word for word. Whether the quoted words state the whole rule cannot be decided here: a reader judges that,
- a ``note``, the optional words beside a meaning that are not evidence, holds a word that is neither a plain word nor a word of the meaning, or an entry has a
  key this check does not know,
- a record of config/lakehouse/glossary_publisher_evidence.json (below) lacks its bronze table, column or publisher text, or a meaning that cites that file has
  no record under its short form, quotes words that are not in the record's text or does not stand word for word in the quote, or the record's
  column does not hold the short form, or
- config/lakehouse/layer_descriptions.json differs from the dbt model files. The publish jobs read that file, because their image has no YAML reader.

The check reads tracked files only, never the network. ``python -m scripts.lakehouse.glossary_reread`` reads every page again, by hand, and reports each quote
and source name that is no longer on its page, and each publisher entry that cites no page.

A short form under ``open`` in the glossary counts as listed: no publisher page that was read states its meaning. The open short forms are the approved ones
(``APPROVED_OPEN``), and the list only gets shorter. It is explained by a data-only change: cite a publisher's page that states it or, where none does, the row
of the publisher's own dictionary. That second route is what the publisher evidence file is for (owner, Dec 16 2026): the live run finds the row in the bronze
dictionary tables with ``python -m scripts.lakehouse.glossary_candidates``, the row is recorded in the file, and the short form moves from ``open`` to
``short_forms`` with the file as its evidence. The repository then holds only a copy of the row, so the re-read lists the entry as ``no_page_record``.
"""

from __future__ import annotations

import argparse
import importlib
import json
import re
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from scripts.lakehouse import bronze_consumer_columns
from scripts.process import run_command

GLOSSARY = "config/lakehouse/glossary.json"
PLAIN_WORDS = "config/lakehouse/glossary_plain_words.txt"
DESCRIPTIONS = "config/lakehouse/layer_descriptions.json"
BRONZE_DESCRIPTIONS = "config/lakehouse/bronze_descriptions.json"
PUBLISHER_EVIDENCE = "config/lakehouse/glossary_publisher_evidence.json"
PUBLISHER_HOSTS = "config/lakehouse/glossary_publisher_hosts.txt"
RECORD_KEYS = {"table", "column", "quote"}
PAGE_KEYS = {"url", "read", "quote", "form_in_source"}
FILE_KEYS = {"file", "quote"}
ENTRY_KEYS = {"meaning", "note", "origin", "evidence", "publisher", "publisher_name", "pattern", "contexts"}
READ_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
COLUMN_NAME = re.compile(r"[a-z0-9_]+")
BRONZE_TABLES = "config/lakehouse/bronze_tables.json"
SOURCES = "dbt/models/silver/staging/_bronze__sources.yml"
SILVER_CONTRACT = "data_contracts/lakehouse/silver_publish.json"
SILVER_COLUMNS = "data_contracts/lakehouse/silver_columns.json"
GOLD_CONTRACT = "data_contracts/lakehouse/gold_contract.json"
MODEL_LAYERS = ("silver", "gold")
RUN = re.compile(r"\w+")  # letters, digits and underscores: one word or one whole identifier
TOKEN = re.compile(r"[^\W_]+")  # letters and digits
PLAIN_WORD = re.compile(r"[a-z]+")
# The prefixes of the published silver and gold table names, as the two publish contracts name the tables. The glossary explains each of them.
REQUIRED_PREFIXES = ("bridge_", "dim_", "fct_", "int_", "stg_")
# The short forms that may stay under ``open``, to be explained from the publishers' own dictionaries: the ones the owner accepted for round 11 (Dec 16 2026),
# ``rndrng`` and ``zctas``, which the repository uses without an expansion (lead, Dec 16 2026), the short forms of the bronze consumer columns that no
# tracked file explains, found when the check began to read that contract (owner decision A, Dec 16 2026), and the short forms whose meaning no publisher page
# states in its own words, found when a meaning had to be the publisher's (lead, Dec 17 2026), the two notations of Connecticut county codes included, which
# were a pattern until its quote had to state the rule. A new short form is explained when it arrives, so this list only gets shorter.
APPROVED_OPEN = frozenset(
    {
        "090xx",
        "091xx",
        "1231",
        "1500gm",
        "2500gm",
        "abrvtn",
        "apr",
        "aug",
        "bh",
        "brz",
        "c",
        "c01",
        "c02",
        "cal",
        "card",
        "cat",
        "cath",
        "ccns",
        "cdrs",
        "cehrt",
        "cen",
        "cens",
        "chem",
        "chp",
        "cn",
        "cntl",
        "ctr",
        "cy",
        "dc",
        "dec",
        "defib",
        "depend",
        "dev",
        "diag",
        "dis",
        "ems",
        "emsa",
        "ep",
        "er",
        "exprtn",
        "feb",
        "fqhc",
        "fte",
        "gac",
        "gen",
        "geocat",
        "gnrl",
        "hrt",
        "hsa",
        "ic",
        "icu",
        "ids",
        "inpat",
        "ip",
        "jan",
        "jul",
        "jun",
        "lev",
        "lic",
        "licee",
        "lpnsthr",
        "lvn",
        "mahr",
        "mar",
        "may",
        "med",
        "mins",
        "mup",
        "mx",
        "na",
        "naorathr",
        "nov",
        "nursehr",
        "oct",
        "oper",
        "outpat",
        "pats",
        "pci",
        "peds",
        "perm",
        "ph",
        "pk",
        "prin",
        "proc",
        "prov",
        "ptbv",
        "py",
        "rec",
        "recov",
        "rm",
        "rnahw",
        "rndrng",
        "rnhr",
        "rnsal",
        "rpt",
        "sep",
        "ssa",
        "stateabbr",
        "subtot",
        "surg",
        "teach",
        "ther",
        "toc",
        "trad",
        "v1",
        "v2",
        "vst",
        "w",
        "wo",
        "xxx",
        "xxxxx",
        "zctas",
    }
)
# The project's own short forms, patterns and upper-case forms: the table prefixes, the tools, file formats and type names the models mention, and the project's
# own registry and period notations. Their meaning is the project's, quoted from a tracked file. Every other form is a publisher's and needs its words.
PROJECT_FORMS = frozenset(
    {
        "DATE",
        "INTEGER",
        "[0-9]{4}q[1-4]",
        "bridge",
        "c[0-9]{3}",
        "csv",
        "csvs",
        "dbt",
        "dd",
        "dim",
        "docx",
        "duckdb",
        "e2e",
        "fct",
        "hgi",
        "int",
        "iso",
        "json",
        "m",
        "md5",
        "mm",
        "pdf",
        "s3",
        "s[0-9]{2}",
        "sas",
        "sha",
        "sha256",
        "sha256s",
        "sk",
        "soda3",
        "stg",
        "utf",
        "utf16",
        "yyyy",
    }
)


@dataclass(frozen=True)
class Described:
    """One table as its YAML file describes it: the file, the table's description and each declared column's description, in file order."""

    file: str
    description: str
    columns: dict[str, str]


def text_of(value: Any) -> str:
    """A YAML description on one line; a missing one is empty."""
    return " ".join(str(value or "").split())


def described(path: str, entries: list[dict[str, Any]]) -> dict[str, Described]:
    return {
        str(entry["name"]): Described(
            path, text_of(entry.get("description")), {str(c["name"]): text_of(c.get("description")) for c in entry.get("columns") or []}
        )
        for entry in entries
    }


def read_yaml(path: Path) -> Any:
    return importlib.import_module("yaml").safe_load(path.read_text(encoding="utf-8"))


def read_json(root: Path, relative: str) -> Any:
    return json.loads((root / relative).read_text(encoding="utf-8"))


def models(root: Path, layer: str) -> dict[str, Described]:
    """Every dbt model of the layer by name, from the YAML files of its folder."""
    found: dict[str, Described] = {}
    for path in sorted((root / "dbt/models" / layer).rglob("*.yml")):
        found |= described(path.relative_to(root).as_posix(), (read_yaml(path) or {}).get("models") or [])
    return found


def bronze_sources(root: Path) -> dict[str, Described]:
    found: dict[str, Described] = {}
    for source in read_yaml(root / SOURCES)["sources"]:
        found |= described(SOURCES, source["tables"])
    return found


def generated(root: Path) -> str:
    """The text of the descriptions file: each silver and gold model's description and its described columns."""
    document: dict[str, Any] = {
        "schema": 1,
        "note": "Generated from the silver and gold dbt model files by python -m scripts.quality.layer_glossary --write. The layer dictionaries read it.",
    }
    for layer in MODEL_LAYERS:
        document[layer] = {
            name: {"description": model.description, "columns": dict(sorted(model.columns.items()))} for name, model in sorted(models(root, layer).items())
        }
    return json.dumps(document, indent=1, ensure_ascii=False) + "\n"


def published(root: Path) -> dict[str, list[str]]:
    """The tables of each layer: the bronze table map's tables and the tables each publish contract names."""
    return {
        "bronze": sorted(str(table["table"]) for table in read_json(root, BRONZE_TABLES)["tables"]),
        "silver": sorted(read_json(root, SILVER_CONTRACT)["publish"]["tables"]),
        "gold": sorted(read_json(root, GOLD_CONTRACT)["publish"]["tables"]),
    }


LABEL_HOLD_COLUMNS = ("is_label_held", "label_hold_issue")


def staging_columns(root: Path) -> dict[str, list[str]]:
    """The columns of each published staging table that the bronze consumer contract names, and the file's label hold columns: a silver model reads a
    bronze column through the staging model of its table (``stg_<bronze table>``, which reads one copy of each stored file with
    ``canonical_rows`` or ``canonical_projection`` and adds ``LABEL_HOLD_COLUMNS``), so the column is a column of that staging table.

    Accepted limit (owner A, Dec 18 2026): a bronze column that no silver model reads passes through ``canonical_rows`` undeclared, and a table the
    contract declares as ``any`` names no column; neither needs a staging description, so their staging dictionary rows can hold a null description.
    The bronze dictionary keeps the publisher's definition where the publisher gave one."""
    published_silver = set(read_json(root, SILVER_CONTRACT)["publish"]["tables"])
    return {
        f"stg_{table}": [*(declaration.columns or ()), *LABEL_HOLD_COLUMNS]
        for table, declaration in bronze_consumer_columns.load(root / bronze_consumer_columns.CONTRACT).items()
        if f"stg_{table}" in published_silver
    }


def contract_columns(root: Path) -> dict[str, dict[str, list[str]]]:
    """The columns that the silver column contract, the bronze consumer contract (through the staging tables) and the gold contract name, by layer and
    table, in contract order."""
    gold = read_json(root, GOLD_CONTRACT)
    return {
        "silver": {
            **staging_columns(root),
            **{str(table): [str(column[0]) for column in model["columns"]] for table, model in read_json(root, SILVER_COLUMNS)["models"].items()},
        },
        "gold": {
            str(name): [str(column["name"]) for column in table.get("columns") or []]
            for section in ("dimensions_and_bridges", "facts")
            for name, table in gold[section].items()
        },
    }


def coverage_findings(root: Path, tables: dict[str, list[str]]) -> Iterator[tuple[str, str]]:
    """A file that names no table or no column gives the other findings nothing to judge, which is a failure and not a pass."""
    for layer, file in (("bronze", BRONZE_TABLES), ("silver", SILVER_CONTRACT), ("gold", GOLD_CONTRACT)):
        if not tables[layer]:
            yield file, f"names no {layer} table, so no {layer} table was checked"
    if not any(declaration.columns for declaration in bronze_consumer_columns.load(root / bronze_consumer_columns.CONTRACT).values()):
        yield bronze_consumer_columns.CONTRACT, "names no bronze consumer column, so no bronze consumer column name was checked"
    if not any(model["columns"] for model in read_json(root, SILVER_COLUMNS)["models"].values()):
        yield SILVER_COLUMNS, "names no silver column, so no silver column name was checked"
    gold = read_json(root, GOLD_CONTRACT)
    if not any(table.get("columns") for section in ("dimensions_and_bridges", "facts") for table in gold[section].values()):
        yield GOLD_CONTRACT, "names no gold column, so no gold column name was checked"


def description_findings(root: Path, tables: dict[str, list[str]], layers: dict[str, dict[str, Described]]) -> Iterator[tuple[str, str]]:
    elsewhere = read_json(root, BRONZE_DESCRIPTIONS)["tables"]
    sources = layers["bronze"]
    for name in tables["bronze"]:
        in_sources, in_file = name in sources, name in elsewhere
        if in_sources and in_file:
            yield BRONZE_DESCRIPTIONS, f"bronze.{name} is described here and in {SOURCES}"
        elif not (sources[name].description if in_sources else text_of(elsewhere.get(name))):
            yield SOURCES if in_sources else BRONZE_DESCRIPTIONS, f"bronze.{name} has no description"
    for layer in MODEL_LAYERS:
        for name in tables[layer]:
            if name not in layers[layer] or not layers[layer][name].description:
                yield f"dbt/models/{layer}", f"{layer}.{name} has no description"
    contract = contract_columns(root)
    for layer, entries in layers.items():
        named = contract.get(layer, {})
        for name in sorted(set(entries) | set(named)):
            table = entries.get(name)
            if table and not table.description and (layer == "bronze" and name not in tables["bronze"]):
                yield table.file, f"{layer}.{name} has no description"
            declared = table.columns if table else {}
            for column in [*declared, *(column for column in named.get(name, []) if column not in declared)]:
                if not declared.get(column):
                    yield table.file if table else f"dbt/models/{layer}", f"{layer}.{name}.{column} has no description"


def names_and_descriptions(root: Path, tables: dict[str, list[str]], layers: dict[str, dict[str, Described]]) -> tuple[dict[str, str], dict[str, str]]:
    """Every table and column name of the three layers and every description, each with the file it was first read from."""
    names: dict[str, str] = {}
    descriptions: dict[str, str] = {}
    bronze_map = read_json(root, BRONZE_TABLES)
    for name in [*tables["bronze"], *sorted(bronze_map["classification"]["loader_tables"])]:
        names.setdefault(name, BRONZE_TABLES)
    for name in tables["silver"]:
        names.setdefault(name, SILVER_CONTRACT)
    for name in tables["gold"]:
        names.setdefault(name, GOLD_CONTRACT)
    for table, declaration in bronze_consumer_columns.load(root / bronze_consumer_columns.CONTRACT).items():
        names.setdefault(table, bronze_consumer_columns.CONTRACT)
        for name in declaration.columns or {}:
            names.setdefault(name, bronze_consumer_columns.CONTRACT)
    for layer, file in (("silver", SILVER_COLUMNS), ("gold", GOLD_CONTRACT)):
        for table, columns in contract_columns(root)[layer].items():
            names.setdefault(table, file)
            for column in columns:
                names.setdefault(column, file)
    for entries in layers.values():
        for name, entry in entries.items():
            names.setdefault(name, entry.file)
            descriptions.setdefault(entry.description, entry.file)
            for column, description in entry.columns.items():
                names.setdefault(column, entry.file)
                descriptions.setdefault(description, entry.file)
    for description in read_json(root, BRONZE_DESCRIPTIONS)["tables"].values():
        descriptions.setdefault(text_of(description), BRONZE_DESCRIPTIONS)
    return names, descriptions


def record_problem(record: Any, bronze: set[str]) -> str:
    """Why a publisher dictionary record is not complete, or ``""``."""
    if not isinstance(record, dict) or set(record) != RECORD_KEYS or any(not isinstance(value, str) or not value.strip() for value in record.values()):
        return "its publisher dictionary record needs a table, a column and a quote, each as text, and nothing else"
    if record["table"] not in bronze:
        return f"its publisher dictionary record names {record['table']}, which is not a bronze table"
    if not COLUMN_NAME.fullmatch(record["column"]):
        return f"its publisher dictionary record names the column {record['column']!r}, which is not a column name"
    return ""


def publisher_records(root: Path) -> dict[str, Any] | None:
    """The records of the publisher evidence file by short form, or None when the file is missing or has another shape."""
    try:
        records = read_json(root, PUBLISHER_EVIDENCE)["short_forms"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return records if isinstance(records, dict) else None


def tracked_files(root: Path) -> frozenset[str] | None:
    """The files Git tracks under ``root``, or None when ``root`` is not the top of a Git checkout (an unpacked archive holds only tracked files)."""
    if not (root / ".git").exists():
        return None
    done = run_command("git", ["ls-files", "-z"], cwd=root, timeout=60)
    if done.returncode:
        raise RuntimeError(f"git ls-files failed: {done.stderr.strip()}")
    return frozenset(name for name in done.stdout.split("\0") if name)


def folded(text: str) -> str:
    """Text with case folded and white space collapsed, the only differences allowed between a meaning and its quote."""
    return " ".join(text.split()).casefold()


def holds_form(name: str, form: str, pattern: bool) -> bool:
    """Whether a name of a publisher carries ``form``: as one of its tokens, or for a form of several parts as neighboring tokens, in any case. A pattern must
    match a whole token."""
    parts = [token.text.casefold() for token in tokens(name)]
    if pattern:
        return any(re.fullmatch(form, part) for part in parts)
    wanted = [token.text.casefold() for token in tokens(form)]
    return bool(wanted) and any(parts[at : at + len(wanted)] == wanted for at in range(len(parts)))


def page_problem(evidence: Mapping[str, Any], hosts: frozenset[str]) -> str:
    """Why the evidence of a publisher's short form is not a complete record of a publisher's page, or ``""``."""
    if set(evidence) != PAGE_KEYS or any(not isinstance(value, str) or not value.strip() for value in evidence.values()):
        return "a publisher's short form needs evidence with exactly a url, the date it was read, a quote and form_in_source, each as text"
    scheme, _, rest = evidence["url"].partition("://")
    if scheme != "https" or re.split(r"[/?#]", rest, maxsplit=1)[0] not in hosts:
        return f"its evidence url is not an https page of a host in glossary_publisher_hosts.txt: {evidence['url']}"
    try:
        valid = bool(READ_DATE.fullmatch(evidence["read"])) and bool(date.fromisoformat(evidence["read"]))
    except ValueError:
        valid = False
    return "" if valid else f"its read date {evidence['read']!r} is not a date written as YYYY-MM-DD"


@dataclass(frozen=True)
class Sources:
    """What the evidence of a glossary entry is checked against: the checkout, the files Git tracks, the publisher dictionary records, the bronze tables and the
    publisher hosts."""

    root: Path
    tracked: frozenset[str] | None
    records: dict[str, Any]
    bronze: set[str]
    hosts: frozenset[str]


def project_problem(form: str, evidence: Mapping[str, Any], sources: Sources) -> str:
    """Why the evidence of a form of origin ``project`` does not hold, or ``""``."""
    if form not in PROJECT_FORMS:
        return "is marked as the project's own and is not one of the project's short forms: give it origin publisher and the publisher's words"
    if set(evidence) != FILE_KEYS:
        return "its evidence needs exactly a tracked file and a quote from it: no checkout may skip the quote"
    file = str(evidence["file"])
    path = sources.root / file
    if not path.is_file() or str(evidence["quote"]) not in path.read_text(encoding="utf-8"):
        return f"its evidence quote is not in {file}"
    if sources.tracked is not None and file not in sources.tracked:
        return f"its evidence file {file} is not tracked, so another checkout cannot check the quote"
    return ""


def publisher_problem(form: str, meaning: str, evidence: Mapping[str, Any], pattern: bool, sources: Sources) -> str:
    """Why the evidence of a form of origin ``publisher`` does not prove its meaning, or ``""``: the publisher's page or dictionary row, the meaning word for
    word in the quote, and the form in the name the publisher gives it."""
    if evidence.get("file") == PUBLISHER_EVIDENCE and set(evidence) == FILE_KEYS:
        record = sources.records.get(form)
        if record is None:
            return "glossary_publisher_evidence.json has no record for it"
        if record_problem(record, sources.bronze):
            return ""  # the record itself is reported
        if str(evidence["quote"]) not in record["quote"]:
            return "its evidence quote is not in the publisher text of its record"
        name = record["column"]
    else:
        problem = page_problem(evidence, sources.hosts)
        if problem:
            return problem
        name = evidence["form_in_source"]
    if folded(meaning) not in folded(str(evidence["quote"])):
        return "its meaning is not word for word in its evidence quote: use the publisher's own words, and a note for anything else"
    return "" if holds_form(name, form, pattern) else f"its source name {name!r} does not hold it"


def pattern_problem(pattern: str, meaning: str, quote: str) -> str:
    """Why the quote of a pattern entry does not state a rule, or ``""``: it holds one of the pattern's own forms, or it does not hold the meaning."""
    for token in tokens(quote):
        if re.fullmatch(pattern, token.text.casefold()):
            return f"its evidence quote holds {token.text!r}, one form of the pattern: quote the text that states the rule"
    return "" if folded(meaning) in folded(quote) else "its meaning is not word for word in its evidence quote: a pattern's quote states its rule"


def entry_problems(form: str, entry: Mapping[str, Any], plain: set[str], sources: Sources) -> Iterator[str]:
    """Every reason an entry of the glossary does not explain its form."""
    meaning, evidence, note = str(entry.get("meaning") or ""), entry.get("evidence") or {}, entry.get("note", "")
    for key in sorted(set(entry) - ENTRY_KEYS):
        yield f"has the unknown key {key!r}"
    if not isinstance(note, str):
        yield "its note is not text"
    else:
        for word in sorted({token.text.casefold() for token in tokens(note)} - plain - {token.text.casefold() for token in tokens(meaning)}):
            yield f"its note holds {word!r}, which is neither a plain word nor of its meaning"
    if not meaning.strip() or not str(evidence.get("quote") or "").strip():
        yield "needs a meaning and evidence with a quote"
    elif entry.get("origin") == "project":
        yield project_problem(form, evidence, sources)
    elif entry.get("origin") == "publisher":
        yield publisher_problem(form, meaning, evidence, "pattern" in entry, sources)
    else:
        yield "its origin is neither publisher nor project"
    if "pattern" in entry and str(evidence.get("quote") or "").strip():
        yield pattern_problem(form, meaning, str(evidence["quote"]))


def glossary_findings(root: Path, glossary: dict[str, Any], plain: list[str], bronze: set[str]) -> Iterator[tuple[str, str]]:
    records = publisher_records(root)
    if records is None:
        yield PUBLISHER_EVIDENCE, "glossary_publisher_evidence.json is missing or is not an object with the records under short_forms"
        records = {}
    for token, record in records.items():
        problem = record_problem(record, bronze)
        if problem:
            yield PUBLISHER_EVIDENCE, f"{token}: {problem}"
    sources = Sources(root, tracked_files(root), records, bronze, frozenset((root / PUBLISHER_HOSTS).read_text(encoding="utf-8").split()))
    words = set(plain)
    patterns = ((entry.get("pattern", "a pattern"), entry) for entry in glossary["patterns"])
    for form, entry in [*glossary["short_forms"].items(), *patterns, *(glossary.get("upper_case_forms") or {}).items()]:
        for problem in filter(None, entry_problems(form, entry, words, sources)):
            yield GLOSSARY, f"{form}: {problem}"
    for token in sorted(set(glossary["open"]) - APPROVED_OPEN):
        yield GLOSSARY, f"'{token}' is under open and is not one of the approved open short forms: give it a meaning with its evidence"
    for token in sorted(set(glossary["short_forms"]) & set(glossary["open"])):
        yield GLOSSARY, f"'{token}' has a meaning and is also under open"
    for token in sorted((set(glossary["short_forms"]) | set(glossary["open"])) & set(plain)):
        yield PLAIN_WORDS, f"'{token}' is in the glossary and in the plain words"
    if plain != sorted(set(plain)):
        yield PLAIN_WORDS, "the plain words are not sorted, or a word repeats"


def reviewed_findings(reviewed: Mapping[str, Any], descriptions: Mapping[str, str]) -> Iterator[tuple[str, str]]:
    for form, entry in reviewed.items():
        contexts = entry.get("contexts") or []
        if not str(entry.get("meaning") or "").strip() or not contexts:
            yield GLOSSARY, f"{form}: a reviewed upper-case form needs a meaning and the words around it in a description"
        for context in contexts:
            if form not in RUN.findall(str(context)):
                yield GLOSSARY, f"{form}: its context {context!r} does not hold it"
            elif not any(str(context) in description for description in descriptions):
                yield GLOSSARY, f"{form}: no description holds its context {context!r}"


def within_a_context(description: str, form: str, start: int, end: int, reviewed: Mapping[str, Any]) -> bool:
    """Whether the occurrence of ``form`` at ``start`` to ``end`` of ``description`` lies inside one of the words that the reviewed list gives for it."""
    for context in reviewed.get(form, {}).get("contexts") or []:
        at = description.find(str(context))
        while at >= 0:
            if at <= start and end <= at + len(str(context)):
                return True
            at = description.find(str(context), at + 1)
    return False


@dataclass(frozen=True)
class Token:
    """One maximal run of letters and digits of a text, with the run of letters, digits and underscores that holds it and where that run stands."""

    text: str
    run: str
    start: int
    end: int


def tokens(text: str) -> Iterator[Token]:
    """The one tokenizer of this check, for names and descriptions alike: every token of ``text`` that holds a letter, in order. A character that is neither a
    letter nor a digit ends a token, an underscore included. Digits alone are a number, not a short form."""
    for run in RUN.finditer(text):
        for found in TOKEN.finditer(run.group()):
            if any(character.isalpha() for character in found.group()):
                yield Token(found.group(), run.group(), run.start(), run.end())


def ordinary_word(token: Token) -> bool:
    """Whether a token of a description is a word of its prose and not a possible short form: letters alone, without an underscore or a digit, in lower case or
    capitalized at the first letter only (the first word of a sentence, a name). Everything else is read: upper case, mixed case and every part of an identifier
    in any case, as the parts of a table or column name are."""
    word = token.run
    if not word.isalpha():
        return False
    return word.islower() or (word[0].isupper() and (len(word) == 1 or word[1:].islower()))


def read_tokens(description: str, reviewed: Mapping[str, Any]) -> Iterator[str]:
    """The tokens of a description that the glossary or the plain words must hold, as they are written: all but its ordinary words and the parts of a reviewed
    upper-case form that stands inside one of the words the reviewed list gives for it."""
    for token in tokens(description):
        if ordinary_word(token) or within_a_context(description, token.run, token.start, token.end, reviewed):
            continue
        yield token.text


def token_findings(glossary: dict[str, Any], plain: list[str], names: dict[str, str], descriptions: dict[str, str]) -> Iterator[tuple[str, str]]:
    explained = {*glossary["short_forms"], *glossary["open"]}
    words = set(plain)
    reviewed = glossary.get("upper_case_forms") or {}
    patterns = [re.compile(str(entry["pattern"])) for entry in glossary["patterns"] if entry.get("pattern")]
    unknown: dict[str, tuple[str, str]] = {}
    colliding: dict[str, tuple[str, str]] = {}

    def see(token: str, location: str, where: str) -> None:
        if token in explained or token in words or any(pattern.fullmatch(token) for pattern in patterns):
            return
        unknown.setdefault(token, (location, where))

    for name, location in names.items():
        for part in tokens(name):
            see(part.text.lower(), location, f"the name {name}")
    for description, location in descriptions.items():
        where = f"the description {description[:90]!r}"
        for form in read_tokens(description, reviewed):
            token = form.lower()
            upper = len(form) > 1 and form == form.upper()
            if upper and token in words and token not in explained:
                colliding.setdefault(form, (location, where))
            else:
                see(token, location, where)
    for token, (location, where) in sorted(unknown.items()):
        yield location, f"short form {token!r} in {where} is neither in the glossary nor in the plain words"
    for form, (location, where) in sorted(colliding.items()):
        yield (
            location,
            f"upper-case {form!r} in {where} is also a plain word: write it in lower case, or list it under upper_case_forms with its meaning and these words",
        )
    yield from reviewed_findings(reviewed, descriptions)


def prefix_findings(tables: dict[str, list[str]], glossary: dict[str, Any], plain: list[str]) -> Iterator[tuple[str, str]]:
    """The required prefixes are the ones the publish contracts use, each is explained by the glossary, and no plain word stands in for one."""
    used: dict[str, str] = {}
    for layer, file in (("silver", SILVER_CONTRACT), ("gold", GOLD_CONTRACT)):
        for name in tables[layer]:
            used.setdefault(f"{name.split('_', 1)[0]}_", file)
    for prefix in sorted(set(used) - set(REQUIRED_PREFIXES)):
        yield used[prefix], f"a published table begins with {prefix!r}, which is not one of the required prefixes: add it there and explain it in the glossary"
    for prefix in REQUIRED_PREFIXES:
        short_form = prefix.removesuffix("_")
        if prefix not in used:
            yield GLOSSARY, f"the required prefix {prefix!r} begins no published silver or gold table: take it out of the required prefixes"
        if short_form not in glossary["short_forms"]:
            yield GLOSSARY, f"the required prefix {prefix!r} has no meaning in the glossary"
        if short_form in plain:
            yield PLAIN_WORDS, f"'{short_form}' is a required prefix, so it cannot be a plain word: its meaning belongs in the glossary"
    for word in plain:
        if not PLAIN_WORD.fullmatch(word):
            yield PLAIN_WORDS, f"'{word}' is not a word in lower case: a plain word is made of the letters a to z alone"


def problems(root: Path) -> list[tuple[str, str]]:
    """Every finding as ``(file, problem)``; an empty list is a pass."""
    tables = published(root)
    layers = {"bronze": bronze_sources(root), "silver": models(root, "silver"), "gold": models(root, "gold")}
    glossary = read_json(root, GLOSSARY)
    plain = (root / PLAIN_WORDS).read_text(encoding="utf-8").split()
    names, descriptions = names_and_descriptions(root, tables, layers)
    found = [
        *coverage_findings(root, tables),
        *description_findings(root, tables, layers),
        *glossary_findings(root, glossary, plain, set(tables["bronze"])),
        *prefix_findings(tables, glossary, plain),
        *token_findings(glossary, plain, names, descriptions),
    ]
    path = root / DESCRIPTIONS
    if not path.is_file() or path.read_text(encoding="utf-8") != generated(root):
        found.append((DESCRIPTIONS, "layer_descriptions.json is not what the dbt model files say"))
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", required=True, help="rewrite config/lakehouse/layer_descriptions.json from the dbt model files")
    parser.parse_args(argv)
    path = Path(DESCRIPTIONS)
    text = generated(Path())
    changed = not path.is_file() or path.read_text(encoding="utf-8") != text
    if changed:
        path.write_text(text, encoding="utf-8")
    sys.stdout.write(f"{DESCRIPTIONS}: {'written' if changed else 'unchanged'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
