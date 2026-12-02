"""Cases of how the features build stores its models and logs its slowest nodes, called by the feature store build runner on the fixture build.

A view is computed again by every test and every table that reads it, so a feature model that many nodes read is a table. The build also prints
``event=slowest_nodes {json}`` to stdout, so the slowest nodes of a live run reach the task log.
"""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from typing import Any

# The models that more than ten nodes read through views in the base build (counted from the fixture manifest), and the domain matrices
HEAVY = (
    "int_cost_report_measures",
    "int_occmix_measures",
    "int_registry_measure_windows",
    "int_impact_measures",
    "int_mup_measures",
    "int_spine_care_compare_measures",
    "int_spine_hai_outcomes",
    "int_validation_measure_windows",
    "int_validation_program_values",
    "int_spine_county_context",
    "int_spine_hospital_measures",
    "int_spine_county_measures",
    "int_spine_linkage",
    "int_spine_operations_measures",
    "int_spine_validation_measures",
)
# The model-set matrices stay views: a set build would otherwise hold each set's table twice (its build file and the copy that becomes staging.duckdb)
SET_VIEWS = tuple(f"feature_matrix_m{number}" for number in range(1, 7))
EVENT = "event=slowest_nodes "
TOP = 25


def check_stdout(stdout: str, seconds_by_node: dict[str, float], nodes: int) -> bool:
    """Whether a build's stdout holds exactly one well-formed ``slowest_nodes`` line, followed by the receipt line as its last line.

    The event has exactly the keys ``nodes``, ``seconds`` and ``slowest``; ``slowest`` holds at most 25 entries of exactly ``node`` and ``seconds``, slowest
    first, each a node of the build with its own time; the receipt line is a JSON object with ``layer``, ``nodes`` and ``receipt_sha256``."""
    lines = [line for line in stdout.splitlines() if line.strip()]
    marked = [index for index, line in enumerate(lines) if line.startswith(EVENT)]
    if len(marked) != 1 or marked[0] != len(lines) - 2:
        return False
    try:
        payload = json.loads(lines[marked[0]][len(EVENT) :])
        receipt = json.loads(lines[-1])
    except ValueError:
        return False
    if not isinstance(payload, dict) or set(payload) != {"nodes", "seconds", "slowest"} or not isinstance(receipt, dict):
        return False
    if set(receipt) != {"layer", "nodes", "receipt_sha256"} or receipt["nodes"] != nodes or payload["nodes"] != nodes:
        return False
    shown = payload["slowest"]
    if not isinstance(shown, list) or len(shown) != min(TOP, len(seconds_by_node)):
        return False
    if any(not isinstance(item, dict) or set(item) != {"node", "seconds"} for item in shown):
        return False
    if any(abs(seconds_by_node.get(item["node"], -1) - item["seconds"]) > 0.001 for item in shown):
        return False
    if len({item["node"] for item in shown}) != len(shown) or [item["seconds"] for item in shown] != sorted((item["seconds"] for item in shown), reverse=True):
        return False
    return abs(payload["seconds"] - sum(seconds_by_node.values())) < 0.2


def relation_types(database: Path) -> dict[str, str]:
    """The kind of each relation in the build file (``BASE TABLE`` or ``VIEW``), read from the file the build wrote."""
    duckdb: Any = importlib.import_module("duckdb")
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return dict(connection.execute("select table_name, table_type from information_schema.tables where table_schema = 'main'").fetchall())
    finally:
        connection.close()


def run(report: Any, folder: Path, database: str = "features.duckdb", label: str = "base") -> None:
    """The cases on one fixture build folder (the base build or one set build): the relation types in its build file, and its stdout and dbt results."""
    work = folder / "features_work"
    results = json.loads((work / "build" / "target" / "run_results.json").read_text())["results"]
    built = {item["unique_id"].split(".")[2] for item in results if item["unique_id"].startswith("model.")}
    found = relation_types(work / database)
    tables = [name for name in HEAVY if name in built] if label == "base" else []
    if label == "base":
        tables += sorted(name for name in built if name.startswith(("feature_matrix_", "label_matrix_")) and name not in SET_VIEWS)
    views = [name for name in SET_VIEWS if name in built]
    wrong = sorted([name for name in tables if found.get(name) != "BASE TABLE"] + [name for name in views if found.get(name) != "VIEW"])
    report.case(
        "P01",
        "FS1",
        f"the {label} build file holds the heavy models and the domain matrices as tables and the model-set matrices as views",
        not wrong and (len(tables) >= len(HEAVY) if label == "base" else bool(views)),
        wrong=wrong,
        tables=len(tables),
        views=len(views),
    )
    seconds = {item["unique_id"].split(".")[2]: round(float(item["execution_time"]), 3) for item in results}
    stdout = (folder / "build_stdout.txt").read_text()
    report.case(
        "P02",
        "FS1",
        f"the {label} build prints one well-formed slowest_nodes line of its own nodes and ends with the receipt line",
        check_stdout(stdout, seconds, len(results)),
        nodes=len(results),
    )
    lines = [line for line in stdout.splitlines() if line.strip()]
    receipt = lines[-1] if lines else "{}"
    event = next((line for line in lines if line.startswith(EVENT)), EVENT + "{}")
    first = next(iter(seconds), "")
    broken = {
        "the receipt line first": "\n".join([receipt, event]),
        "no event": receipt,
        "an unknown node": "\n".join([event.replace(f'"node": "{first}"', '"node": "no_such_node"'), receipt]),
        "an extra key": "\n".join([event[:-1] + ', "extra": 1}', receipt]),
        "two events": "\n".join([event, event, receipt]),
    }
    refused = sorted(name for name, text in broken.items() if not check_stdout(text, seconds, len(results)))
    report.case(
        "P03",
        "FS1",
        f"the {label} stdout check refuses a misplaced receipt, a missing event, an unknown node, an extra key and a repeated event",
        len(refused) == len(broken),
        refused=refused,
    )
