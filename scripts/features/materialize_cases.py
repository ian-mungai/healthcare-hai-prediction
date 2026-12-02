"""Cases of how the features build stores its models and logs its slowest nodes, called by the feature store build runner on the fixture build.

A view is computed again by every test and every table that reads it, so a feature model that many nodes read is a table. The build also prints
``event=slowest_nodes {json}`` to stdout, so the slowest nodes of a live run reach the task log.
"""

from __future__ import annotations

import hashlib
import importlib
import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

# The feature models that the build stores as tables; every other feature model is a view. The int_ models set the table in their own file: the cmi models and
# the spine, and the models that more than ten nodes read through views in the base build (counted from the fixture manifest). The matrices are the ones that
# dbt/dbt_project.yml makes tables: the domain matrices and the label matrix. The model-set matrices stay views: a set build would otherwise hold each set's
# table twice (its build file and the copy that becomes staging.duckdb). The checksum case of the feature sources runner checks the same list.
TABLES = (
    "int_cmi_holds",
    "int_cmi_hospital_data_years",
    "int_cmi_hospital_years",
    "int_hospital_spine",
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
    "feature_matrix_care_compare",
    "feature_matrix_county_context",
    "feature_matrix_county_measures",
    "feature_matrix_hospital",
    "feature_matrix_hospital_window",
    "feature_matrix_operations",
    "label_matrix_hai_outcomes",
)
EVENT = "event=slowest_nodes "
TOP = 25


def check_stdout(stdout: str, seconds_by_node: dict[str, float], nodes: int, receipt_sha256: str) -> bool:
    """Whether a build's stdout holds exactly one well-formed ``slowest_nodes`` line, followed by the receipt line as its last line.
    The receipt's digest must be the one of ``build_receipt.json`` and the displayed times must be the largest ones of the build.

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
    if set(receipt) != {"layer", "nodes", "receipt_sha256"} or receipt["layer"] != "features" or receipt["nodes"] != nodes or payload["nodes"] != nodes:
        return False
    if not receipt_sha256 or receipt["receipt_sha256"] != receipt_sha256:
        return False
    shown = payload["slowest"]
    if not isinstance(shown, list) or len(shown) != min(TOP, len(seconds_by_node)):
        return False
    if any(not isinstance(item, dict) or set(item) != {"node", "seconds"} for item in shown):
        return False
    if any(seconds_by_node.get(item["node"]) != item["seconds"] for item in shown):
        return False
    if (
        len({item["node"] for item in shown}) != len(shown)
        or [item["seconds"] for item in shown] != sorted(seconds_by_node.values(), reverse=True)[: len(shown)]
    ):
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


def table_problems(types: dict[str, str], built: set[str], listed: Iterable[str] = TABLES) -> dict[str, list[str]]:
    """The built models whose kind in ``types`` (``relation_types``) differs from ``TABLES``: ``missing_tables`` are listed models that are not a table,
    ``extra_tables`` are other models that are one and ``not_views`` are other models that are neither (absent from the file or of another kind)."""
    expected = set(listed) & built
    others = built - expected
    return {
        "missing_tables": sorted(name for name in expected if types.get(name) != "BASE TABLE"),
        "extra_tables": sorted(name for name in others if types.get(name) == "BASE TABLE"),
        "not_views": sorted(name for name in others if types.get(name) not in ("BASE TABLE", "VIEW")),
    }


def run(report: Any, folder: Path, database: str = "features.duckdb", label: str = "base") -> None:
    """The cases on one fixture build folder (the base build or one set build): the relation types in its build file, and its stdout and dbt results."""
    work = folder / "features_work"
    results = json.loads((work / "build" / "target" / "run_results.json").read_text())["results"]
    built = {item["unique_id"].split(".")[2] for item in results if item["unique_id"].startswith("model.")}
    found = relation_types(work / database)
    problems = table_problems(found, built)
    tables = set(TABLES) & built
    views = built - tables
    report.case(
        "P01",
        "FS1",
        f"the {label} build file holds exactly the listed table models of its build as tables and every other model of its build as a view",
        not any(problems.values()) and (set(TABLES) <= built if label == "base" else bool(views)),
        tables=len(tables),
        views=len(views),
        **problems,
    )
    seconds = {item["unique_id"].split(".")[2]: round(float(item["execution_time"]), 3) for item in results}
    stdout = (folder / "build_stdout.txt").read_text()
    digest = hashlib.sha256((folder / "build_receipt.json").read_bytes()).hexdigest()
    report.case(
        "P02",
        "FS1",
        f"the {label} build prints one well-formed slowest_nodes line of its own nodes and ends with the receipt line",
        check_stdout(stdout, seconds, len(results), digest),
        nodes=len(results),
    )
    lines = [line for line in stdout.splitlines() if line.strip()]
    receipt = lines[-1] if lines else "{}"
    event = next((line for line in lines if line.startswith(EVENT)), EVENT + "{}")
    shown = json.loads(event[len(EVENT) :]).get("slowest", [])
    ranked = sorted(seconds.items(), key=lambda item: -item[1])
    bottom = {"nodes": len(results), "seconds": round(sum(seconds.values()), 1), "slowest": [{"node": n, "seconds": t} for n, t in ranked[-TOP:]]}
    wrong_digest = json.loads(receipt) | {"receipt_sha256": "0" * 64}

    def with_event(payload: dict[str, Any]) -> str:
        return "\n".join([EVENT + json.dumps(payload, sort_keys=True), receipt])

    renamed = json.loads(event[len(EVENT) :])
    if shown:
        renamed["slowest"][0]["node"] = "no_such_node"
    swapped = json.loads(event[len(EVENT) :])
    pair = next(
        (index for index in range(len(swapped["slowest"]) - 1) if swapped["slowest"][index]["seconds"] != swapped["slowest"][index + 1]["seconds"]), None
    )
    if pair is not None:
        one, two = swapped["slowest"][pair], swapped["slowest"][pair + 1]
        one["node"], two["node"] = two["node"], one["node"]
    broken = {
        "a receipt of another layer": "\n".join([event, json.dumps(json.loads(receipt) | {"layer": "silver"})]),
        "the receipt line first": "\n".join([receipt, event]),
        "no event": receipt,
        "a displayed node renamed": with_event(renamed),
        "an extra key": "\n".join([event[:-1] + ', "extra": 1}', receipt]),
        "two events": "\n".join([event, event, receipt]),
        "a receipt digest that is not the file's": "\n".join([event, json.dumps(wrong_digest)]),
        "an empty receipt digest": "\n".join([event, json.dumps(json.loads(receipt) | {"receipt_sha256": ""})]),
    }
    if pair is not None:
        broken["two displayed nodes with different times swapped"] = with_event(swapped)
    if len(ranked) > TOP:
        broken["the slowest 25 of more nodes replaced by the fastest"] = with_event(bottom)
    refused = sorted(name for name, text in broken.items() if not check_stdout(text, seconds, len(results), digest))
    report.case(
        "P03",
        "FS1",
        f"the {label} stdout check refuses a misplaced receipt, a missing event, an unknown node, an extra key and a repeated event",
        len(refused) == len(broken),
        refused=refused,
    )
    if label == "base":
        report.case("P04", "FS1", "the stdout check takes a synthetic event and refuses two nodes swapped that are 1 ms apart", synthetic_swap_refused())


def synthetic_swap_refused() -> bool:
    """A correct synthetic stdout passes, and the same stdout with two nodes 0.001 second apart swapped is refused (a tolerance of 0.001 would take it)."""
    seconds = {"slow": 2.002, "next": 2.001, "last": 2.0}
    digest = "a" * 64
    receipt = json.dumps({"layer": "features", "nodes": 3, "receipt_sha256": digest})

    def text(order: list[tuple[str, float]]) -> str:
        payload = {"nodes": 3, "seconds": round(sum(seconds.values()), 1), "slowest": [{"node": name, "seconds": value} for name, value in order]}
        return EVENT + json.dumps(payload, sort_keys=True) + "\n" + receipt

    right = [("slow", 2.002), ("next", 2.001), ("last", 2.0)]
    wrong = [("next", 2.002), ("slow", 2.001), ("last", 2.0)]
    return check_stdout(text(right), seconds, 3, digest) and not check_stdout(text(wrong), seconds, 3, digest)
