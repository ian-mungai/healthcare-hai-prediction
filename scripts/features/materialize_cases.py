"""Cases of how the features build stores its models and logs its slowest nodes, called by the feature store build runner on the fixture build.

A view is computed again by every test and every table that reads it, so a feature model that many nodes read is a table. The build also prints
``event=slowest_nodes {json}`` to stdout, so the slowest nodes of a live run reach the task log.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

# The models that more than ten nodes read through views in the base build (counted from the fixture manifest), and the domain and model-set matrices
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
EVENT = "event=slowest_nodes "
TOP = 25


def event_of(stdout: str) -> dict[str, Any] | None:
    """The payload of the ``slowest_nodes`` line of a build's stdout, or None when the line is missing or is not one JSON object."""
    lines = [line for line in stdout.splitlines() if line.startswith(EVENT)]
    if len(lines) != 1:
        return None
    try:
        payload = json.loads(lines[0][len(EVENT) :])
    except ValueError:
        return None
    return payload if isinstance(payload, dict) else None


def run(report: Any, folder: Path) -> None:
    """The cases on one fixture build folder: its ``build_stdout.txt`` and its dbt manifest and results."""
    target = folder / "features_work" / "build" / "target"
    manifest = json.loads((target / "manifest.json").read_text())
    results = json.loads((target / "run_results.json").read_text())["results"]
    kinds = {node["name"]: node["config"]["materialized"] for node in manifest["nodes"].values() if node["resource_type"] == "model"}
    matrices = sorted(name for name in kinds if name.startswith(("feature_matrix_", "label_matrix_")))
    views = sorted(name for name in [*HEAVY, *matrices] if kinds.get(name) != "table")
    report.case("P01", "FS1", "the models that many nodes read, and every matrix, are tables in the build", not views and bool(matrices), views=views)
    payload = event_of((folder / "build_stdout.txt").read_text())
    seconds = sorted((round(item["execution_time"], 3) for item in results), reverse=True)
    shown = payload["slowest"] if payload else []
    report.case(
        "P02",
        "FS1",
        "the build prints one slowest_nodes line with the node count, the total and the 25 slowest nodes, slowest first",
        payload is not None
        and payload.get("nodes") == len(results)
        and abs(payload.get("seconds", -1) - round(sum(seconds), 1)) < 0.2
        and len(shown) == min(TOP, len(results))
        and [item["seconds"] for item in shown] == seconds[: len(shown)],
        nodes=payload.get("nodes") if payload else None,
    )
