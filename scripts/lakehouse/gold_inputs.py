"""The silver tables that a gold build reads, derived from the dbt project, the quality suites and the gold contract.

Gold pins the whole committed silver snapshot set, but it reads only some of the silver tables. ``data_contracts/lakehouse/gold_silver_inputs.json`` lists
them, and the gold pin extracts (``silver_input``) and the gold build imports (``pipeline_build.import_silver``) only those. The list is the sorted union of:

- ``dbt_parents``: the silver models that are parents of a dbt node under ``models/gold`` (models, YAML tests) and of any test that reads a gold model;
- ``suite_tables``: the silver models that the suites of the gold validate cross pass name (the ``suites`` and ``gold`` folders of
  ``data_contracts/great_expectations``);
- ``reconcile_models``: the silver models that the gold reconcile reads, the ``silver_model`` of each fact of the gold contract.

The file is not written by hand: ``python -m scripts.lakehouse.gold_inputs_declare --write`` derives it from a ``dbt parse`` of the project, and the default
command fails when the file and the derivation differ. The gold pin runs in an image without dbt, so it reads the file; the gold build runs with the manifest
of its own dbt build and fails (``check_build``) when gold reads a silver table that was not extracted. This module reads only the standard library.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any

CONTRACT = "data_contracts/lakehouse/gold_silver_inputs.json"
GOLD_CONTRACT = "data_contracts/lakehouse/gold_contract.json"
SUITES = "data_contracts/great_expectations"
# The suite files of the folders that the cross pass runs. ``gold_inputs_declare`` fails when a folder holds another file, so a new suite file is listed here.
SUITE_FILES = {
    "suites": ("silver_contract.json", "silver_row_counts.json", "silver_spatial.json"),
    "gold": ("gold_contract.json", "gold_keys.json", "gold_published_text.json", "gold_source_dates.json"),
}
VERSION = 1
GOLD_PATH = "models/gold/"
SILVER_PATH = "models/silver/"
GROUPS = ("dbt_parents", "suite_tables", "reconcile_models")
SHOWN = 12


class GoldInputsError(ValueError):
    """The list, a suite, the gold contract or the dbt manifest cannot give a consistent set of silver tables."""


def silver_models(manifest: Mapping[str, Any]) -> dict[str, str]:
    """Unique ID to name of every silver model of the manifest."""
    return {
        unique_id: str(item["name"])
        for unique_id, item in manifest["nodes"].items()
        if item["resource_type"] == "model" and str(item["original_file_path"]).startswith(SILVER_PATH)
    }


def dbt_parents(manifest: Mapping[str, Any]) -> list[str]:
    """The silver models that gold dbt nodes read: parents of every node under ``models/gold`` and of every test that reads a gold model."""
    nodes = manifest["nodes"]
    silver = silver_models(manifest)
    gold = {unique_id for unique_id, item in nodes.items() if str(item["original_file_path"]).startswith(GOLD_PATH)}
    gold_models = {unique_id for unique_id in gold if nodes[unique_id]["resource_type"] == "model"}
    reading = gold | {
        unique_id for unique_id, item in nodes.items() if item["resource_type"] == "test" and gold_models & set(item["depends_on"].get("nodes", []))
    }
    return sorted({silver[parent] for unique_id in reading for parent in nodes[unique_id]["depends_on"].get("nodes", []) if parent in silver})


def suite_tables(suites_root: Path) -> set[str]:
    """Every table named by an expectation of the cross pass's suite files."""
    found: set[str] = set()
    for folder, names in SUITE_FILES.items():
        for name in names:
            path = suites_root / folder / name
            if not path.is_file():
                raise GoldInputsError(f"the suite file {path} is missing")
            found |= {str(item["table"]) for item in json.loads(path.read_text())["expectations"]}
    return found


def reconcile_models(gold_contract: Path) -> set[str]:
    """The silver model of every fact of the gold contract, which the gold reconcile fingerprints."""
    return {str(entry["silver_model"]) for entry in json.loads(gold_contract.read_text())["facts"].values()}


def known_names(manifest: Mapping[str, Any]) -> set[str]:
    return {str(item["name"]) for item in manifest["nodes"].values() if item["resource_type"] in ("model", "seed")}


def silver_part(manifest: Mapping[str, Any], names: Collection[str], source: str) -> list[str]:
    """The silver models among ``names``. A name that is no model or seed of the project is refused, so a misspelled table does not shrink the list."""
    silver = set(silver_models(manifest).values())
    unknown = sorted(set(names) - known_names(manifest))
    if unknown:
        raise GoldInputsError(f"{source} names tables that are not models or seeds of the project: {', '.join(unknown[:SHOWN])}")
    return sorted(set(names) & silver)


def derive(manifest: Mapping[str, Any], suites_root: Path, gold_contract: Path) -> dict[str, list[str]]:
    """The three groups and their sorted union (``tables``)."""
    groups = {
        "dbt_parents": dbt_parents(manifest),
        "suite_tables": silver_part(manifest, suite_tables(suites_root), "the suites"),
        "reconcile_models": silver_part(manifest, reconcile_models(gold_contract), "the gold contract's reconcile"),
    }
    return {**groups, "tables": sorted(set().union(*groups.values()))}


def check_build(manifest: Mapping[str, Any], extracted: Collection[str], suites_root: Path | None = None, gold_contract: Path | None = None) -> None:
    """Raise when gold reads a silver table that was not extracted. The dbt parents always count; the suites and the reconcile models count when their files are
    given. Extra extracted tables are allowed."""
    needed: dict[str, list[str]] = {name: ["dbt"] for name in dbt_parents(manifest)}
    if suites_root is not None:
        for name in silver_part(manifest, suite_tables(suites_root), "the suites"):
            needed.setdefault(name, []).append("a quality suite")
    if gold_contract is not None:
        for name in silver_part(manifest, reconcile_models(gold_contract), "the gold contract's reconcile"):
            needed.setdefault(name, []).append("the gold reconcile")
    missing = sorted(set(needed) - set(extracted))
    if missing:
        shown = ", ".join(f"{name} (read by {' and '.join(needed[name])})" for name in missing[:SHOWN])
        raise GoldInputsError(f"gold reads {len(missing)} silver tables that were not extracted: {shown}")


def load(root: Path) -> list[str]:
    """The committed list of silver tables to extract."""
    path = root / CONTRACT
    try:
        document = json.loads(path.read_text())
        tables = document["tables"]
        if document["version"] != VERSION or not isinstance(tables, list) or not tables or tables != sorted(set(map(str, tables))):
            raise ValueError("version or tables")
        return [str(name) for name in tables]
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise GoldInputsError(f"{path}: the list cannot be read ({error.__class__.__name__}); regenerate it with --write") from error
