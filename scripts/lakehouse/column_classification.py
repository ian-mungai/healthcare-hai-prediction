"""Source and derived column classification map and its drift check.

``config/lakehouse/column_classification.json`` lists each person-treated source column and each bronze pseudonym output from
``config/lakehouse/person_policies.json``, together with its treatment, the dbt models that read it and the published columns that carry it across the silver,
gold and features publish contracts.

Usage from the repository root::

    .venv/bin/python -m scripts.lakehouse.column_classification           # check the committed map
    .venv/bin/python -m scripts.lakehouse.column_classification --check   # check the committed map
    .venv/bin/python -m scripts.lakehouse.column_classification --write   # regenerate the committed map

``read_inputs`` reads every input file (``FILES``), the manifest of the compiled dbt models (all layers, through ``bronze_consumer_declare.compile_project``)
and the seeds of that project. It is the only function that compares the names of two files.

DuckDB answers both questions about a model. The models are built in the order of their inputs over empty tables in memory, so the output names are those of
the stored table. The columns that a model reads are the ones that its query plan scans when only the optimizer step that removes unused columns runs. The
empty bronze tables have the columns that ``bronze_consumer_columns.json``, the dbt source YAML and the fixed layouts of ``bronze.py`` declare, and the empty
seeds have the columns of the header of their file. A published table is found by the name of its table in the build file (the dbt alias), not by the name of
the model. The names of the tables that a model reads through any column come from ``dbt/seeds/gold_measure_id_domains.csv``, which
lists every published column of those tables.

A model fails by name when DuckDB cannot bind it, when DuckDB numbers an output because two outputs have one name, when DuckDB needs a second statement to
learn the output names from the rows (a pivot without a value list), when its plan scans a table that is not one of its dbt inputs, when its plan names
something that is not a column of the table, when its plan has a step without inputs that names no table and is not in ``STEPS_WITHOUT_TABLE`` and when dbt
materializes it as something else than a table or a view of its query (ephemeral and incremental models and snapshots). A dbt source fails when its person
fields are cells of a sheet.

Names are checked once, before anything is derived:

- ``strict_json`` refuses two equal keys in one object, also of a file that another module reads afterwards.
- ``names`` builds every name set. It refuses a name given twice, a table name that is not a lower-case identifier and a column name with anything else than
  letters from a to z, digits and underscores, such as a space at its end. It puts a column name in lower case.
- ``bronze_names`` gives each header and each pseudonym output of a policy the name that the bronze load gives it.
- ``person_fields.check_tables`` refuses a policy, a blocked one too, whose name is not exactly that of a table of ``config/lakehouse/bronze_tables.json``. The
  bronze load runs the same check.
- ``REFERENCES`` lists every other relation between the names of two files. A name without its partner is one line, and with any line nothing is derived.

The committed map is compared as text and never parsed: a difference is one line, and ``git diff`` after ``--write`` shows the entries.

A ``Refusal`` holds the file, what is wrong and the position of the entry, never text of the file. A message prints a table name that the bronze table map, the
compiled project, the declared bronze columns or a publish contract holds, and a column name that a query plan or a publish contract holds. A name of a seed is
given by its position. What DuckDB refuses is given by the table or the model and the class of the error, because its error holds the type or the query.

Limits:

- A column is followed from model to model by its name. A model that reads a mapped column is always listed. When it gives the value another name (an alias, a
  column list of a query step or the number that DuckDB adds to a second output of one name inside a query step), the new column is not followed further.
- A model that reads a mapped column and has an output of the same name counts as a carrier, also when that output holds another value. A model that only
  leaves the column out does not read it.
- A model that copies a bronze table with ``select *``, and a model that copies such a copy, shows only the columns that the empty table has. A policy column
  that no model names, a pseudonym output included, is not one of them, so its copies are not listed or refused.
- The plan can list a column that the result does not need, for example when a query step is read twice. The cases of
  ``run_column_classification_e2e`` must pass before the pinned DuckDB changes.
- The models are read as the lint target compiles them. Columns that a model chooses when it runs are not seen, except the reads that
  ``bronze_consumer_declare.DYNAMIC_READERS`` declares.
- A published table that a build step writes without a dbt model (``UNBUILT``) has only the columns that its publish contract names.
- The SQL of dbt hooks is not read.
- A table that the policies block has no entry, because the bronze load refuses it.
"""

from __future__ import annotations

import argparse
import csv
import graphlib
import io
import json
import re
import sys
import tempfile
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import duckdb

from scripts import pseudonym_core
from scripts.acquisition.raw_root import RAW_ROOT, read_roots
from scripts.lakehouse import (
    bronze,
    bronze_consumer_columns,
    bronze_consumer_declare,
    dbt_package_archive,
    file_periods,
    gold_checks,
    gold_publish,
    person_fields,
)

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = "config/lakehouse/column_classification.json"
LAYERS = ("silver", "gold", "features")
VERSION = 1
SILVER_PUBLISH = "data_contracts/lakehouse/silver_publish.json"
SILVER_COLUMNS = "data_contracts/lakehouse/silver_columns.json"
GOLD_CONTRACT = "data_contracts/lakehouse/gold_contract.json"
FEATURES_PUBLISH = "data_contracts/lakehouse/features_publish.json"
BRONZE_TABLES = "config/lakehouse/bronze_tables.json"
WIDE_COLUMNS = "dbt/seeds/gold_measure_id_domains.csv"
BRONZE = "lakehouse.bronze"
# The publishes read ``main.<table>`` of the build file, which the lint target holds in memory.
BUILD = "memory.main"
# Published tables that a build step writes itself (``features_build``), so no dbt model has their columns.
UNBUILT = ("feature_build_inputs",)
# dbt builds these from the rows of their query alone, so the query says every column. Seeds have the columns of their file.
MATERIALIZATIONS = ("table", "view", "seed")
# The plan steps without inputs that read no table: a query without ``from``, a step read again, listed values, the keys of a correlated join and rows that a
# function makes from its arguments. A step that is not listed here and names no table is refused.
STEPS_WITHOUT_TABLE = (
    "DUMMY_SCAN",
    "CTE_SCAN",
    "REC_CTE_SCAN",
    "COLUMN_DATA_SCAN",
    "DELIM_SCAN",
    "HASH_GROUP_BY",
    "UNNEST",
    "RANGE",
    "GENERATE_SERIES",
)
# The tables that the bronze load writes itself, with their fixed columns. The dbt source YAML has the columns of file_metadata.
BRONZE_OWN = {
    "column_map": bronze.COLUMN_MAP_SCHEMA,
    "file_metadata": "",
    "file_periods": file_periods.SCHEMA,
    "file_preambles": bronze.PREAMBLE_SCHEMA,
    "stored_copies": bronze.COPIES_SCHEMA,
}
ENGINE_TYPES = {"ARRAY<STRING>": "VARCHAR[]", "MAP<STRING,STRING>": "MAP(VARCHAR, VARCHAR)"}
BASIS = (
    "Source columns that name or identify a person and bronze pseudonym outputs, derived from config/lakehouse/person_policies.json, "
    "config/lakehouse/bronze_consumer_columns.json, the compiled dbt models and the publish contracts in data_contracts/lakehouse/. "
    "Regenerate with `.venv/bin/python -m scripts.lakehouse.column_classification --write`. "
    "DuckDB gives the output names of each model and the columns that its plan scans, over empty tables. "
    "Limits: a column is followed by its name, so a model that gives the value another name is listed as a reader and the new column is not followed further. "
    "A reader with an output of the same name counts as a carrier. "
    "A model that copies a bronze table with select * is listed only for the columns that a model, the dbt source YAML or a fixed layout names. "
    "A published table that no dbt model builds is listed only for the columns that its publish contract names. "
    "Columns that a model chooses when it runs are not seen, except the reads that scripts/lakehouse/bronze_consumer_declare.py declares."
)
CELL_TREATMENT = "pseudonym_in_cell"
IDENTIFIER = "[a-z][a-z0-9_]*"
TABLE = re.compile(rf"{IDENTIFIER}(\.{IDENTIFIER})*")
COLUMN = re.compile("[A-Za-z_][A-Za-z0-9_]*")
POLICIES = person_fields.POLICY_PATH.as_posix()
CONSUMERS = bronze_consumer_columns.CONTRACT
RAW_READ = bronze.RAW_READ.as_posix()
MANIFEST = "the dbt manifest"
DYNAMIC_SEEDS = "the seeds of bronze_consumer_declare.DYNAMIC_READERS"
PUBLISHES = dict(zip(LAYERS, (SILVER_PUBLISH, GOLD_CONTRACT, FEATURES_PUBLISH), strict=True))
# What the loaders of the other modules raise for a wrong file. The last three come from a pattern that cannot be compiled or a text nested too deep.
LOADER_ERRORS = (OSError, ValueError, LookupError, TypeError, AttributeError, gold_publish.PublishError, re.PatternError, OverflowError, RecursionError)
# What DuckDB raises for a type or a query of the inputs. The last two come from a text that is no UTF-8 or no text. An error of DuckDB holds the text.
ENGINE_ERRORS = (duckdb.Error, ValueError, TypeError)


class Refusal(Exception):
    """An input file that the check cannot use: the file, what is wrong and the position of the entry. It holds no text of the file."""

    def __init__(self, file: Path | str, code: str, position: int = 0) -> None:
        super().__init__(f"{file}: entry {position} {code}" if position else f"{file}: {code}")


@dataclass(frozen=True)
class Reference:
    """A name set that refers to another one and what a name without a partner means. ``seed`` is the seed that holds the names, which a message gives by their
    position. The names of the other sets are printed."""

    names: str
    known: str
    miss: str
    seed: str = ""


# Every relation between the names of two input files, except the policy names, which ``person_fields.check_tables`` compares with the bronze table map.
REFERENCES = (
    Reference("dbt sources", "declared sources", f"{CONSUMERS} does not declare this dbt source as a table of {BRONZE}"),
    Reference("declared tables", "bronze tables", f"{CONSUMERS} declares this table, but {BRONZE_TABLES} does not have it"),
    Reference("tables read through any column", "tables of the wide seed", f"{WIDE_COLUMNS} does not list the columns of this table"),
    Reference("tables of the wide seed", "tables read through any column", f"names a table that {CONSUMERS} does not declare as any", WIDE_COLUMNS),
    Reference("dynamic tables", "declared tables", f"names a table that {CONSUMERS} does not declare", DYNAMIC_SEEDS),
    Reference("dynamic columns", "declared columns", f"names a column that {CONSUMERS} does not declare", DYNAMIC_SEEDS),
    Reference("dynamic models", "models of one version", "bronze_consumer_declare.DYNAMIC_READERS names it, but it is not exactly one compiled model"),
    Reference("published tables", "built tables", "no compiled dbt model builds this published table"),
    Reference("published tables", "tables of one layer", "an earlier layer publishes this table too"),
    Reference("unbuilt tables", "published tables without a model", "UNBUILT names it, but it is not a published table without a model"),
    Reference("described silver tables", "published tables", f"{SILVER_COLUMNS} describes this table, but {SILVER_PUBLISH} does not publish it"),
    Reference("described gold tables", "published gold tables", f"{GOLD_CONTRACT} describes this table, but does not publish it"),
    Reference("published gold tables", "described gold tables", f"{GOLD_CONTRACT} publishes this table, but does not describe it"),
    Reference("typed seed columns", "seed columns", "names a column that its seed does not have", "the column_types of the dbt seeds"),
)


@dataclass(frozen=True)
class PublishedTable:
    """One published table: its layer, name and classification and the columns that its contract and the dbt YAML name."""

    layer: str
    name: str
    classification: str
    columns: frozenset[str]


@dataclass(frozen=True)
class Model:
    """One dbt model: its name in messages, its query and the name in messages of each table that it reads."""

    label: str
    query: str
    inputs: Mapping[str, str]


@dataclass(frozen=True)
class Inputs:
    """The checked content of every input file. A table of dbt has its full name in DuckDB. With ``misses`` nothing is derived.

    ``layouts`` holds the columns of each bronze source and seed, ``dynamic`` the models that read a column which they choose when they run and ``names`` the
    name sets of ``REFERENCES``.
    """

    problems: tuple[str, ...]
    misses: tuple[str, ...]
    names: Mapping[str, Collection[str]]
    policies: Mapping[str, Mapping[str, dict[str, Any]]] = field(default_factory=dict)
    sources: Collection[str] = ()
    layouts: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    models: Mapping[str, Model] = field(default_factory=dict)
    dynamic: Mapping[tuple[str, str], Collection[str]] = field(default_factory=dict)
    published: Mapping[str, PublishedTable] = field(default_factory=dict)


@dataclass(frozen=True)
class Derivation:
    """The derived map entries and every line that refuses the inputs."""

    tables: dict[str, dict[str, Any]]
    violations: list[str]


@dataclass(frozen=True)
class World:
    """What DuckDB says of the models, each under the name of its table: the output names, the models that read each column of each table and the refusals."""

    outputs: dict[str, set[str]]
    readers: dict[tuple[str, str], set[str]]
    refusals: list[str]


def bronze_column(header: str) -> str:
    """The bronze column name of one published header."""
    return bronze.column_names([header])[0]


def condition_text(spec: Mapping[str, Any]) -> str:
    """Readable form of a policy row-selection condition."""
    return f"{spec['column']} = {spec['equals']}"


def relation_of(node: Mapping[str, Any]) -> str:
    """The name of the table that a dbt model, seed or source has in DuckDB. Every lookup of a table goes through this name, never through a model name."""
    return f"{node['database']}.{node['schema']}.{node.get('identifier') or node['alias']}"


def label_of(manifest: Mapping[str, Any], node: Mapping[str, Any]) -> str:
    """The name of a dbt node in messages and in the map: unique in the project, with the version of a versioned model and the package of a foreign one."""
    if node["resource_type"] == "source":
        return str(node["identifier"])
    return str(node["unique_id"]).split(".", 1)[1].removeprefix(f"{manifest['metadata']['project_name']}.")


def one_key_each(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """The object of a JSON file. A key that stands twice is refused, because Python would keep the last value only."""
    found = dict(pairs)
    if len(found) != len(pairs):
        raise Refusal("an object of the file", "holds a key twice")
    return found


def text_of(path: Path, encoding: str = "utf-8") -> str:
    """The text of one file: this module reads every file here. The refusal has no other error attached: a decoding error holds the whole content."""
    try:
        return path.read_bytes().decode(encoding)
    except (OSError, UnicodeError) as error:
        problem = error.__class__.__name__
    raise Refusal(path, f"cannot read the file ({problem})")


def strict_json(path: Path) -> Any:
    """The content of one JSON file, in which no object holds a key twice. The refusal has no other error attached: a parser error holds the whole text."""
    text = text_of(path)
    try:
        return json.loads(text, object_pairs_hook=one_key_each)
    except Refusal:
        problem = "an object of the file holds a key twice"
    except (ValueError, RecursionError) as error:
        problem = f"cannot read JSON ({error.__class__.__name__})"
    raise Refusal(path, problem)


def seed_rows(path: Path, delimiter: str = ",") -> list[list[str]]:
    """Every row of a seed file. The refusal has no other error attached, as in ``strict_json``."""
    text = text_of(path, "utf-8-sig")
    try:
        return list(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)) or [[]]
    except csv.Error as error:
        problem = error.__class__.__name__
    raise Refusal(path, f"cannot read the rows ({problem})")


# Every input file of ``read_inputs`` with its reader. The manifest and the seeds that it lists come from the compiled project.
FILES: dict[str, Callable[[Path], Any]] = {
    **dict.fromkeys((POLICIES, BRONZE_TABLES, CONSUMERS, SILVER_PUBLISH, SILVER_COLUMNS, GOLD_CONTRACT, FEATURES_PUBLISH), strict_json),
    **dict.fromkeys((WIDE_COLUMNS, *(reader.seed for reader in bronze_consumer_declare.DYNAMIC_READERS)), seed_rows),
}


def loaded[Value](file: str, call: Callable[..., Value], *arguments: Any) -> Value:
    """What a loader makes of a file that this module has read before. The refusal has no other error attached: a loader error can hold a value of the file.
    Only the text of a ``PersonFieldError`` is given: the loader of the policy file puts the position and no value in it."""
    try:
        return call(*arguments)
    except person_fields.PersonFieldError as error:
        problem = str(error)
    except LOADER_ERRORS as error:
        problem = f"its loader refuses it ({error.__class__.__name__})"
    raise Refusal(file, problem)


def names[Value](file: Path | str, pairs: Iterable[tuple[str, Value]], tables: bool = False) -> dict[str, Value]:
    """The mapping of the names of one file: the only place that builds one. A name of a table must be a lower-case identifier, because the bronze load compares
    exact names. The name of a column has only letters from a to z, digits and underscores and is put in lower case, as DuckDB compares it. A space, a control
    character or an accent would make another name in DuckDB that looks the same here. Two equal names are refused."""
    found: dict[str, Value] = {}
    for position, (given, value) in enumerate(pairs, 1):
        if not isinstance(given, str) or not (TABLE if tables else COLUMN).fullmatch(given):
            raise Refusal(file, f"is no {'name in lower-case letters' if tables else 'column name of letters'}, digits and underscores", position)
        if given.lower() in found:
            raise Refusal(file, "has the name of an earlier entry", position)
        found[given.lower()] = value
    return found


def column_set(file: Path | str, columns: Iterable[str]) -> frozenset[str]:
    """The checked column names of one table."""
    return frozenset(names(file, ((column, None) for column in columns)))


def record_entry(target: dict[str, dict[str, Any]], column: str, entry: dict[str, Any]) -> None:
    """Store one policy column entry and refuse conflicting definitions across layouts of the same table."""
    if target.setdefault(column, entry) != entry:
        raise Refusal(POLICIES, "of the treated columns of a table has another treatment in another layout", list(target).index(column) + 1)


def bronze_names(policy: Mapping[str, Any]) -> dict[str, str]:
    """The bronze name of each published header and pseudonym output of a policy. The load converts the columns that the policy keeps and its outputs together
    and refuses two of one name, so the check does the same. A header that the policy drops has the name that it would have."""
    kept = pseudonym_core.output_headers(dict(policy))
    return {header: bronze_column(header) for header in policy["headers"]} | dict(zip(kept, bronze.column_names(kept), strict=True))


def table_policy(entry: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Every person-treated source column and pseudonym output of one policy table."""
    columns: dict[str, dict[str, Any]] = {}
    if "policies" in entry:
        for policy in entry["policies"]:
            stored = bronze_names(policy)
            for header, treatment_spec in policy["treatments"].items():
                if treatment_spec["treatment"] == "keep" and "blank_when" not in treatment_spec:
                    continue
                item: dict[str, Any] = {
                    "kind": "source_column",
                    "source_column": str(header),
                    "treatment": "blank_when" if treatment_spec["treatment"] == "keep" else str(treatment_spec["treatment"]),
                }
                if "blank_when" in treatment_spec:
                    item["condition"] = condition_text(treatment_spec["blank_when"])
                record_entry(columns, stored[header], item)
            for pseudo in policy.get("pseudonyms", []):
                derived = [stored[source] for source in pseudo["columns"]]
                if pseudo.get("middle_column"):
                    derived.append(stored[pseudo["middle_column"]])
                item = {
                    "kind": "pseudonym",
                    "treatment": f"pseudonym_{pseudo['kind']}",
                    "namespace": str(pseudo["namespace"]),
                    "derived_from": sorted(derived),
                }
                if "when" in pseudo:
                    item["condition"] = condition_text(pseudo["when"])
                record_entry(columns, stored[pseudo["output"]], item)
    elif "sheet_cells" in entry:
        rule = entry["sheet_cells"]
        owner = rule["individual_owner"]
        namespace = str(rule["pseudonym"]["namespace"])
        owner_condition = f"{owner['column']} = {owner['equals']}"
        in_cell = {"treatment": CELL_TREATMENT, "namespace": namespace}
        treated: list[tuple[str, dict[str, Any]]] = [
            *((header, {"treatment": "blank"}) for header in rule["blank_columns"]),
            *((header, in_cell) for header in rule["name_columns"]),
            (str(owner["name_column"]), {"treatment": f"{CELL_TREATMENT}_when", "condition": owner_condition, "namespace": namespace}),
            *((header, {"treatment": "blank_when", "condition": owner_condition}) for header in owner["blank_columns"]),
        ]
        for header, item in treated:
            record_entry(columns, bronze_column(header), {"kind": "source_column", "source_column": str(header), **item})
    return dict(sorted(columns.items()))


def policy_entries(path: Path, tables: Collection[str]) -> dict[str, dict[str, dict[str, Any]]]:
    """Every person-treated source column and pseudonym output of the policy file, for each table that it does not block."""
    person_fields.read_policies.cache_clear()
    entries = loaded(POLICIES, person_fields.load_policies, path)
    loaded(POLICIES, person_fields.check_tables, tables, path)
    return {table: loaded(POLICIES, table_policy, entry) for table, entry in sorted(entries.items()) if "blocked" not in entry}


def table_formats(path: Path) -> list[tuple[str, str]]:
    """The name and the format of every table that the bronze load writes from files."""
    return [(entry["table"], entry["format"]) for entry in bronze.load_table_map(path)["tables"]]


def wide_columns(rows: list[list[str]]) -> dict[str, dict[str, None]]:
    """The published columns of each bronze table whose every column the seed ``WIDE_COLUMNS`` lists with its publisher header."""
    found: dict[str, dict[str, None]] = defaultdict(dict)
    table, column, headers = (rows[0].index(name) for name in ("source_table", "source_column", "published_headers"))
    for row in rows[1:]:
        if row and row[headers]:
            found[row[table]][row[column]] = None
    return found


def gold_columns(document: Mapping[str, Any], contract: gold_checks.Contract) -> list[tuple[str, set[str]]]:
    """The declared columns of each fact, dimension and bridge of the gold contract."""
    found = [(fact.name, {column.name for column in fact.columns} | {key.name for key in fact.keys}) for fact in contract.facts]
    for table in contract.tables:
        attributes = document["dimensions_and_bridges"][table.name].get("attributes")
        found.append((table.name, {column.name for column in table.columns} | set(attributes if isinstance(attributes, list) else ())))
    return found


def publish_plan(document: Mapping[str, Any]) -> dict[str, tuple[str, ...]]:
    """The merge key of each table of one publish contract."""
    return dict(gold_publish.plan_from(document["publish"]).tables)


def built_nodes(manifest: Mapping[str, Any]) -> tuple[dict[str, Mapping[str, Any]], list[str]]:
    """The seeds and models of which dbt makes one table each, by that table, and why the check cannot follow another node."""
    nodes = [node for node in manifest["nodes"].values() if node["resource_type"] in ("seed", "model", "snapshot")]
    problems = [
        f"{label_of(manifest, node)}: dbt materializes it as {node['config']['materialized']}, not as a table or a view of its query"
        for node in nodes
        if node["config"]["materialized"] not in MATERIALIZATIONS
    ]
    built = ((relation_of(node), node) for node in nodes if node["config"]["materialized"] in MATERIALIZATIONS)
    return names(MANIFEST, built, tables=True), problems


def seed_header(node: Mapping[str, Any]) -> list[str]:
    """The columns of a seed in the order of the header of its file."""
    path = Path(node["root_path"]) / node["original_file_path"]
    return list(names(path, ((column, None) for column in seed_rows(path, node["config"].get("delimiter") or ",")[0])))


def classification_of(node: Mapping[str, Any]) -> Any:
    """The classification that the YAML of a dbt model gives."""
    return (node.get("meta") or node["config"].get("meta") or {}).get("classification")


def bronze_layout(table: str, file_format: str, listed: Collection[str], every_column: bool) -> dict[str, str]:
    """The columns and types of the empty copy of a bronze table: the listed ones, those that every load adds and the fixed layout of its format."""
    fixed = [*bronze.FIXED_COLUMNS.get(file_format, ()), *(tuple(item.split()) for item in BRONZE_OWN.get(table, "").split(", ") if item)]
    texts = dict.fromkeys(sorted({*listed, *(bronze.LINEAGE if every_column else ())}), "VARCHAR")
    return texts | {"_row_number": "BIGINT"} | {name: ENGINE_TYPES.get(kind, kind) for name, kind in fixed}


def missing_names(sets: Mapping[str, Collection[str]]) -> list[str]:
    """One line for each name of a row of ``REFERENCES`` that the other name set does not have."""
    return [
        f"{row.seed}: entry {position} {row.miss}" if row.seed else f"{name}: {row.miss}"
        for row in REFERENCES
        for position, name in enumerate(sets[row.names], 1)
        if name not in sets[row.known]
    ]


def read_inputs(root: Path, manifest: Mapping[str, Any]) -> Inputs:
    """Read every file of ``FILES`` below ``root``, check the names of each file and the rows of ``REFERENCES`` and return only checked names."""
    files = {file: read(root / file) for file, read in FILES.items()}
    for file, read in FILES.items():
        if read is seed_rows:
            column_set(file, files[file][0])
    if RAW_ROOT in read_roots():
        strict_json(root / RAW_READ)
    formats = names(BRONZE_TABLES, loaded(BRONZE_TABLES, table_formats, root / BRONZE_TABLES), tables=True)
    policies = policy_entries(root / POLICIES, formats)

    declared = names(CONSUMERS, loaded(CONSUMERS, bronze_consumer_columns.load, root / CONSUMERS).items(), tables=True)
    wide = names(WIDE_COLUMNS, loaded(WIDE_COLUMNS, wide_columns, files[WIDE_COLUMNS]).items(), tables=True)
    columns = {
        table: column_set(WIDE_COLUMNS, wide.get(table, ())) if entry.columns is None else column_set(CONSUMERS, entry.columns)
        for table, entry in declared.items()
    }
    reads = names(DYNAMIC_SEEDS, loaded(DYNAMIC_SEEDS, bronze_consumer_declare.dynamic_reads, root).items(), tables=True)
    dynamic = {table: names(DYNAMIC_SEEDS, found.items()) for table, found in reads.items()}

    sources = names(MANIFEST, ((relation_of(source), source) for source in manifest["sources"].values()), tables=True)
    nodes, problems = built_nodes(manifest)
    models = {relation: node for relation, node in nodes.items() if node["resource_type"] == "model"}
    seeds = {relation: node for relation, node in nodes.items() if node["resource_type"] == "seed"}
    headers = {relation: seed_header(node) for relation, node in seeds.items()}
    kinds = {relation: names(f"column_types of the seed {node['name']}", node["config"]["column_types"].items()) for relation, node in seeds.items()}

    contract = loaded(f"{GOLD_CONTRACT} with {SILVER_COLUMNS}", gold_checks.load_contract, root / GOLD_CONTRACT, root / SILVER_COLUMNS)
    described: dict[str, dict[str, Collection[str]]] = {
        "silver": names(SILVER_COLUMNS, ((table, [column for column, _ in found]) for table, found in contract.silver.items()), tables=True),
        "gold": names(GOLD_CONTRACT, loaded(GOLD_CONTRACT, gold_columns, files[GOLD_CONTRACT], contract), tables=True),
    }
    plans = {layer: names(file, loaded(file, publish_plan, files[file]).items(), tables=True) for layer, file in PUBLISHES.items()}
    built = {relation.removeprefix(f"{BUILD}.") for relation in models}
    versions = Counter(str(node["name"]) for node in models.values())
    published = [(layer, table) for layer, plan in plans.items() for table in plan]
    first_layer = {table: layer for layer, table in reversed(published)}
    sets: dict[str, Collection[str]] = {
        "dbt sources": sources,
        "declared sources": {f"{BRONZE}.{table}" for table in declared},
        "declared tables": declared,
        "bronze tables": {*formats, *BRONZE_OWN},
        "tables read through any column": [table for table, entry in declared.items() if entry.columns is None],
        "tables of the wide seed": wide,
        "dynamic tables": dynamic,
        "dynamic columns": [f"{table}.{column}" for table, found in dynamic.items() if table in declared for column in found],
        "declared columns": {f"{table}.{column}" for table, found in columns.items() for column in found},
        "dynamic models": [reader.model for reader in bronze_consumer_declare.DYNAMIC_READERS],
        "models of one version": [name for name, count in versions.items() if count == 1],
        "published tables": [f"{layer}.{table}" for layer, table in published],
        "built tables": {f"{layer}.{table}" for layer in LAYERS for table in (*built, *UNBUILT)},
        "tables of one layer": {f"{layer}.{table}" for table, layer in first_layer.items()},
        "unbuilt tables": UNBUILT,
        "published tables without a model": {table for _, table in published} - built,
        "described silver tables": [f"silver.{table}" for table in described["silver"]],
        "described gold tables": [f"gold.{table}" for table in described["gold"]],
        "published gold tables": [f"gold.{table}" for table in plans["gold"]],
        "typed seed columns": [f"{relation}.{column}" for relation, found in kinds.items() for column in found],
        "seed columns": {f"{relation}.{column}" for relation, header in headers.items() for column in header},
    }
    misses = missing_names(sets)
    if misses:
        return Inputs(tuple(problems), tuple(misses), sets)

    layouts = {relation: {column: kinds[relation].get(column, "VARCHAR") for column in header} for relation, header in headers.items()}
    for relation, source in sources.items():
        table = relation.removeprefix(f"{BRONZE}.")
        layouts[relation] = bronze_layout(table, formats.get(table, ""), column_set(MANIFEST, source["columns"]) | columns[table], table in wide)
    named = {**manifest["nodes"], **manifest["sources"]}
    tables: dict[str, PublishedTable] = {}
    for layer, table in published:
        file, relation = PUBLISHES[layer], f"{BUILD}.{table}"
        node: Mapping[str, Any] = models.get(relation, {"columns": {}, "config": {}})
        contract_class, model_class = (str(text or "").strip() for text in (files[file].get("classification"), classification_of(node)))
        if model_class and contract_class and model_class != contract_class:
            problems.append(f"{layer}.{table}: model classification differs from the publish contract")
        shown = column_set(SILVER_COLUMNS if layer == "silver" else file, described.get(layer, {}).get(table, ()))
        listed = column_set(file, plans[layer][table]) | shown | column_set(MANIFEST, node["columns"])
        tables[relation] = PublishedTable(layer, table, model_class or contract_class, listed)
    return Inputs(
        problems=tuple(problems),
        misses=(),
        names=sets,
        policies=policies,
        sources=sources,
        layouts=layouts,
        models={
            relation: Model(
                label_of(manifest, node),
                str(node["compiled_code"]),
                {relation_of(named[item]): label_of(manifest, named[item]) for item in node["depends_on"]["nodes"] if item in named},
            )
            for relation, node in models.items()
        },
        dynamic={
            (f"{BRONZE}.{table}", column): {relation for relation, node in models.items() if node["name"] in readers}
            for table, found in dynamic.items()
            for column, readers in found.items()
        },
        published=tables,
    )


def plan_reads(plan: list[dict[str, Any]], tables: Mapping[str, Collection[str]]) -> tuple[set[tuple[str, str]], list[str]]:
    """The columns that a query plan scans of each input table of a model, and what the plan names beyond those tables and columns."""
    reads: set[tuple[str, str]] = set()
    problems: list[str] = []
    steps = list(plan)
    while steps:
        step = steps.pop()
        steps += step["children"]
        table = step["extra_info"].get("Table")
        if table is None:
            kind = str(step["name"]).strip()
            if not step["children"] and kind not in STEPS_WITHOUT_TABLE:
                problems.append(f"its plan has a {kind} step that names no table")
            continue
        table = str(table).lower()
        if table not in tables:
            problems.append(f"its plan scans {table}, which is not one of its dbt inputs")
            continue
        listed = step["extra_info"].get("Projections")
        entries = [listed] if isinstance(listed, str) else listed
        if not isinstance(entries, list):
            problems.append(f"its plan gives no list of the columns that it scans of {table}")
            continue
        for entry in filter(None, entries):
            # A read of one field of a struct is listed as column.field.
            matches = {entry.lower(), entry.lower().split(".")[0]} & set(tables[table])
            reads |= {(table, name) for name in matches}
            if not matches:
                problems.append(f"its plan scans {entry} of {table}, which is not one of its columns")
    return reads, sorted(set(problems))


def create_table(relation: str, layout: Mapping[str, str]) -> str:
    """The statement that makes one empty table with the given columns and types."""
    return f"create table {relation} ({', '.join(f'"{name}" {kind}' for name, kind in layout.items())})"


def output_names(engine: duckdb.DuckDBPyConnection, query: str) -> list[str]:
    """The output names that DuckDB gives a query or a table."""
    return [str(row[0]) for row in engine.execute(f"describe\n{query}").fetchall()]


def built_model(engine: duckdb.DuckDBPyConnection, relation: str, query: str) -> tuple[list[str], list[dict[str, Any]], list[str]]:
    """Store one model as an empty table: its output names, its query plan and why it is refused. A model without names is not stored."""
    try:
        statements = len(engine.extract_statements(query))
        if statements != 1:
            return [], [], [f"DuckDB runs it in {statements} statements, so its output names depend on values"]
        own = output_names(engine, query)
        engine.execute("\n".join(["create table", relation, "as select * from (", query, ") limit 0"]))
        plan: list[dict[str, Any]] = json.loads(engine.execute(f"explain (format json)\n{query}").fetchall()[0][1])
        stored = output_names(engine, relation)
    except ENGINE_ERRORS as error:
        return [], [], [f"DuckDB cannot bind it ({error.__class__.__name__})"]
    if stored == own:
        return stored, plan, []
    return stored, plan, [f"DuckDB numbered an output because two outputs have one name ({', '.join(sorted(set(stored) - set(own)))})"]


def engine_world(inputs: Inputs) -> World:
    """Build every model over empty tables in DuckDB and read the output names and the scanned columns back."""
    world = World({}, defaultdict(set), [])
    columns: dict[str, Collection[str]] = {}
    order = graphlib.TopologicalSorter({relation: [table for table in model.inputs if table in inputs.models] for relation, model in inputs.models.items()})
    # Without access to files a model that reads one does not bind.
    with duckdb.connect(config={"autoinstall_known_extensions": False, "enable_external_access": False}) as engine:
        engine.execute(f"attach ':memory:' as lakehouse; create schema {BRONZE}")
        for relation, layout in inputs.layouts.items():
            try:
                engine.execute(create_table(relation, layout))
                columns[relation] = layout
            except ENGINE_ERRORS as error:
                world.refusals.append(f"{relation}: DuckDB cannot make its empty table ({error.__class__.__name__})")
        steps = [str(row[0]) for row in engine.execute("select name from duckdb_optimizers()").fetchall()]
        engine.execute(f"set disabled_optimizers = '{','.join(step for step in steps if step != 'unused_columns')}'")
        for relation in order.static_order():
            model = inputs.models[relation]
            missing = sorted(label for table, label in model.inputs.items() if table not in columns)
            if missing:
                world.refusals.append(f"{model.label}: its input {', '.join(missing)} cannot be built")
                continue
            stored, plan, problems = built_model(engine, relation, model.query)
            if stored:
                columns[relation] = world.outputs[relation] = {column.lower() for column in stored}
                reads, unknown = plan_reads(plan, {table: columns[table] for table in model.inputs})
                problems += unknown
                for read in reads:
                    world.readers[read].add(relation)
            world.refusals.extend(f"{model.label}: {problem}" for problem in problems)
    for read, readers in inputs.dynamic.items():
        world.readers[read] |= readers & world.outputs.keys()
    return world


def trace(world: World, table: str, column: str) -> tuple[set[str], set[str]]:
    """Every model that reads ``column`` of a table, also through models that pass it on under its name, and the models that pass it on (by table name)."""
    readers: set[str] = set()
    carriers: set[str] = set()
    queue = [table]
    while queue:
        found = world.readers.get((queue.pop(), column), set())
        readers |= found
        passed = {model for model in found if column in world.outputs[model]} - carriers
        carriers |= passed
        queue += passed
    return readers, carriers


def classify(inputs: Inputs, world: World) -> Derivation:
    """Join the policies and the publish contracts with what DuckDB says of the models."""
    violations = [*inputs.problems, *world.refusals]
    published = {relation: replace(table, columns=table.columns | world.outputs.get(relation, set())) for relation, table in inputs.published.items()}
    derived_tables: dict[str, dict[str, Any]] = {}
    known_carriers: set[tuple[str, str]] = set()
    mapped_source_columns: dict[str, list[str]] = defaultdict(list)
    pseudonym_columns: dict[str, list[str]] = defaultdict(list)

    for table, columns in inputs.policies.items():
        relation = f"{BRONZE}.{table}"
        if relation in inputs.sources and any(spec["treatment"].startswith(CELL_TREATMENT) for spec in columns.values()):
            violations.append(f"{table}: its person fields are cells of a sheet, which the check cannot follow, so no dbt source may name it")
        table_entries: dict[str, dict[str, Any]] = {}
        for column, spec in columns.items():
            readers, carriers = trace(world, relation, column)
            models = sorted(inputs.models[model].label for model in readers)
            if spec["kind"] == "pseudonym":
                pseudonym_columns[column].append(table)
                if readers:
                    violations.append(f"{table}.{column}: pseudonym output must not be read by dbt models ({', '.join(models)})")
            else:
                mapped_source_columns[column].append(table)
                known_carriers |= {(model, column) for model in carriers}
            pub_entries: list[dict[str, str]] = []
            for pub in (published[model] for model in carriers & set(published)):
                if not pub.classification:
                    violations.append(f"{pub.layer}.{pub.name}.{column}: published carrier model has no classification")
                pub_entries.append({"layer": pub.layer, "model": pub.name, "column": column, "classification": pub.classification})
            pub_entries.sort(key=lambda item: (item["layer"], item["model"], item["column"]))
            table_entries[column] = {**spec, "models": models, "published_columns": pub_entries}
        derived_tables[table] = {"columns": table_entries}

    # A column of the same name that comes from a bronze table without a person-field policy is no mapped column.
    for source in inputs.sources:
        if source.removeprefix(f"{BRONZE}.") not in inputs.policies:
            known_carriers |= {(model, column) for column in mapped_source_columns for model in trace(world, source, column)[1]}

    for relation, pub in sorted(published.items(), key=lambda item: item[1].name):
        for column in sorted(pub.columns):
            if column in pseudonym_columns:
                sources = ", ".join(sorted(pseudonym_columns[column]))
                violations.append(f"{pub.layer}.{pub.name}.{column}: pseudonym output from {sources} must not appear in a publish contract")
            elif column in mapped_source_columns and (relation, column) not in known_carriers:
                violations.append(
                    f"{pub.layer}.{pub.name}.{column}: published column matches mapped person-field name from "
                    f"{', '.join(sorted(mapped_source_columns[column]))} in an unlisted model"
                )

    return Derivation(derived_tables, violations)


def derive(root: Path, compiled: Path) -> Derivation:
    """Derive the column classification map of ``root`` and every line that refuses it. Nothing is derived while a name of ``REFERENCES`` is missing."""
    inputs = read_inputs(root, strict_json(compiled.parent / "manifest.json"))
    if inputs.misses:
        return Derivation({}, [*inputs.problems, *inputs.misses])
    return classify(inputs, engine_world(inputs))


def render(derivation: Derivation) -> str:
    """Render the deterministic JSON text of the classification map."""
    document = {"version": VERSION, "basis": BASIS, "tables": derivation.tables}
    return json.dumps(document, indent=1) + "\n"


def compare(root: Path, derivation: Derivation) -> list[str]:
    """Every violation of a derivation or, without one, the line that the committed map of ``root`` has another text. The map is only compared, never parsed."""
    if derivation.violations or text_of(root / CONTRACT) == render(derivation):
        return derivation.violations
    return ["the file is not the text that --write gives; git diff shows the entries after --write"]


def check_project(root: Path, compiled: Path) -> list[str]:
    """Every line that refuses the committed map of ``root`` against ``compiled`` models."""
    return compare(root, derive(root, compiled))


def totals(derivation: Derivation) -> str:
    """The size of a map."""
    return f"{len(derivation.tables)} tables, {sum(len(entry['columns']) for entry in derivation.tables.values())} mapped columns"


def write_project(root: Path, compiled: Path) -> int:
    """Derive and write the classification map for ``root``; refuse to write when policy or publish violations exist."""
    derivation = derive(root, compiled)
    if derivation.violations:
        for line in derivation.violations:
            sys.stderr.write(f"{CONTRACT}: {line}\n")
        return 1
    path = root / CONTRACT
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render(derivation))
    sys.stdout.write(f"wrote {totals(derivation)} to {CONTRACT}\n")
    return 0


def run(root: Path | None = None, write: bool = False) -> int:
    """Compile the dbt project and either write or check the column classification map."""
    base = root or ROOT
    strict_json(base / dbt_package_archive.RECORD)
    with tempfile.TemporaryDirectory(prefix="column_classification_") as folder:
        compiled = bronze_consumer_declare.compile_project(base / "dbt", Path(folder) / "target", select="fqn:*")
        if write:
            return write_project(base, compiled)
        derivation = derive(base, compiled)
    lines = compare(base, derivation)
    for line in lines:
        sys.stderr.write(f"{CONTRACT}: {line}\n")
    if lines:
        sys.stderr.write(f"{len(lines)} differences. Regenerate with: .venv/bin/python -m scripts.lakehouse.column_classification --write\n")
        return 1
    sys.stdout.write(f"column classification ok: {totals(derivation)}\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Check or write the column classification map against the person policies, compiled models and publish contracts."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the classification map from the policies, models and publish contracts")
    mode.add_argument("--check", action="store_true", help="check the committed classification map (default)")
    parser.add_argument("--root", type=Path, default=None, help="repository root")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    return run(args.root, write=args.write)


if __name__ == "__main__":
    from scripts.lakehouse.column_classification import main as packaged_main

    sys.exit(packaged_main())
