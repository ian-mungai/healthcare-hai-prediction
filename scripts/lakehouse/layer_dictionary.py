"""The data dictionaries of the silver and gold tables, and the one write that replaces a dictionary table.

``silver_dictionary.<table>`` and ``gold_dictionary.<table>`` describe ``silver.<table>`` and ``gold.<table>``: one row per column in table order, with
its Iceberg type, the description of the dbt model file, the glossary meaning of each short form in the name and the table's description. ``glossary`` in each
of the two namespaces lists the short forms that have a meaning. This module builds the rows; the publish that commits the tables rebuilds them
(``gold_publish.dictionaries_after_commit``) and records what it rebuilt in the run's ``publish/dictionary.json``, from which the layer job's lineage events
draw each dictionary's edges (``orchestration/ecs_lineage.py``). The bronze dictionaries are built by ``dictionary`` and written with the same
``replace_table``. This module imports no loader code, because the publish containers mount only what a publish needs.

The description of a column is null where no dbt model file declares the column. scripts/quality/layer_glossary.py requires a description for every column
of the silver column contract and the gold contract and for every staging column that a silver model reads (the bronze consumer contract) with the label hold
columns. A staging column that no silver model reads passes through undeclared and keeps a null description (accepted limit, owner A, Dec 18 2026).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

LAYER_SCHEMA = "position INT, column_name STRING, data_type STRING, description STRING, short_forms ARRAY<STRING>, table_description STRING"
GLOSSARY_TABLE = "glossary"
GLOSSARY_SCHEMA = "short_form STRING, meaning STRING, publisher STRING, publisher_name STRING"
# The descriptions are generated from the dbt model files (scripts/quality/layer_glossary.py), because the Spark image has no YAML reader.
LAYER_DESCRIPTIONS = "config/lakehouse/layer_descriptions.json"
GLOSSARY = "config/lakehouse/glossary.json"


def replace_table(spark: Any, name: str, rows: Sequence[tuple[Any, ...]], schema: str) -> int:
    """Replace one dictionary table whole, in one Iceberg commit, so a rerun is safe; returns its row count."""
    spark.createDataFrame(list(rows), schema).coalesce(1).writeTo(name).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    return len(rows)


def layer_texts(root: Path, layer: str) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """The descriptions of a layer's tables by table name, and the glossary, from the config folder under ``root``."""
    descriptions = json.loads((root / LAYER_DESCRIPTIONS).read_text(encoding="utf-8"))
    return descriptions[layer], json.loads((root / GLOSSARY).read_text(encoding="utf-8"))


def short_forms_of(name: str, glossary: Mapping[str, Any]) -> list[str]:
    """``<short form>: <meaning>`` for each part of a column name that the glossary explains, in the order of the name."""
    found = []
    for token in dict.fromkeys(part for part in name.lower().split("_") if part):
        entry = glossary["short_forms"].get(token) or next((item for item in glossary["patterns"] if re.fullmatch(item["pattern"], token)), None)
        if entry:
            found.append(f"{token}: {entry['meaning']}")
    return found


def uses_glossary_table(columns: Sequence[tuple[str, str]], glossary: Mapping[str, Any]) -> bool:
    """Whether a column name holds a short form that the layer's glossary table lists. A meaning from a pattern is not in that table."""
    return any(part in glossary["short_forms"] for name, _ in columns for part in name.lower().split("_"))


def layer_rows(columns: Sequence[tuple[str, str]], described: Mapping[str, Any] | None, glossary: Mapping[str, Any]) -> list[tuple[Any, ...]]:
    """The dictionary rows of one silver or gold table: ``columns`` are its names and Iceberg types in table order, ``described`` its model's descriptions."""
    texts = (described or {}).get("columns", {})
    table_description = (described or {}).get("description") or None
    return [
        (position, name, kind, texts.get(name) or None, short_forms_of(name, glossary), table_description) for position, (name, kind) in enumerate(columns, 1)
    ]


def glossary_rows(glossary: Mapping[str, Any]) -> list[tuple[Any, ...]]:
    """The glossary table's rows: every short form that has a meaning."""
    return [(token, entry["meaning"], entry.get("publisher"), entry.get("publisher_name")) for token, entry in sorted(glossary["short_forms"].items())]
