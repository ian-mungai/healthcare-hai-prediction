"""Exercise offline image report acceptance through the real consumer and CLI with synthetic launcher replies."""

from __future__ import annotations

import ast
import copy
import hashlib
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scripts.orchestration import offline_checks as offline
from tests.support import check

SOURCE_ROOT = Path(__file__).resolve().parents[1]
GRAPH_CASES = {
    "reference": None,
    "extra leaf": "leaf",
    "setup task": "setup_or_teardown",
    "teardown task": "setup_or_teardown",
    "final_gate all_success": "trigger_rule",
    "release_run all_success": "trigger_rule",
    "work task all_done": "trigger_rule",
    "missing edge into final_gate": "upstream",
    "missing edge into catalog_release": "upstream",
    "cycle": "cycle",
}
PIPELINE_DAGS = (
    "training_dag",
    "model_promotion_dag",
    "serving_deploy_dag",
    "silver_transform_dag",
    "gold_transform_dag",
    "features_base_dag",
    "features_m1_dag",
    "features_m2_dag",
    "features_m3_dag",
    "features_m4_dag",
    "features_m5_dag",
    "features_m6_dag",
    "research_dag",
    "pipeline_dag",
    "bronze_dag",
)
DISPLAY_DAGS = (
    "features_base_dag",
    "features_m1_dag",
    "features_m2_dag",
    "features_m3_dag",
    "features_m4_dag",
    "features_m5_dag",
    "features_m6_dag",
    "training_dag",
    "drift_monitoring_dag",
    "drift_live_check_dag",
    "research_dag",
)
DISPLAY_VIOLATION = {"rule": "display_name", "task": "drift_monitoring_dag", "detail": "the doc lacks m2 (Elastic Net)"}
IMAGE_CHECK = "image labels, user and top layers"
DAG_CHECK = "every DAG file imports in the image with no error or cycle"
PINS_CHECK = "image packages equal the constraints file and the release pins"
TRANSFORM_CHECK = "transform_dag passes the graph validator (Airflow object)"
REAL_RAN = "real-image DAG runs ran"
REAL_COVERAGE = "real-image DAG runs cover every DAG file in the image"
REAL_SCENARIO = "real-image DAG run: synthetic scenario"
REAL_VERDICT = "real-image DAG runs report a pass"
TASK_CHECK = "Airflow task ID inventory equals the DAGs of the image"
TASK_FILE = "config/quality/airflow_task_ids.json"
VIOLATION = {"rule": "upstream", "task": "final_gate", "detail": "synthetic missing upstream edge"}
ALLOCATION = "synthetic-offline-report-allocation"
TRANSPORT_ERROR = "synthetic image job transport failure"
CLEANUP_ERROR = "synthetic allocation cleanup refusal"
DAG_FILE_TEXT = "# synthetic DAG file\n"
IN_IMAGE_SOURCE = "scripts/orchestration/in_image_checks.py"
RUN_TIME = "stamped when the synthetic image job runs"


def _display_check(name: str) -> str:
    return f"{name} shows the display name of each model (Airflow object)"


def _platform() -> dict[str, Any]:
    return {
        "airflow": {
            "labels": {"org.example.image": "synthetic-offline-image", "org.example.constraints": "synthetic-constraints"},
            "user": "50000:0",
            "base_history_sha256": {"arm64": [hashlib.sha256(b"base layer").hexdigest()]},
            "release_packages": {"synthetic-release-package": "1.0"},
        }
    }


def _inputs() -> dict[str, Any]:
    """The inventory of the disposable checkout that the ``boundary`` fixture builds: the one linked source it holds and its one DAG file."""
    return {
        "sources": {IN_IMAGE_SOURCE: hashlib.sha256((SOURCE_ROOT / IN_IMAGE_SOURCE).read_bytes()).hexdigest()},
        "dag_files": {"synthetic_dag.py": hashlib.sha256(DAG_FILE_TEXT.encode()).hexdigest()},
    }


def _document(transform_present: bool = False) -> dict[str, Any]:
    dag_ids = ["transform_dag"] if transform_present else list(PIPELINE_DAGS)
    return {
        "dags": {"files": ["synthetic_dag.py"], "dag_ids": dag_ids, "import_errors": {}},
        "task_ids": {"dags": {name: ["gate", "job"] for name in dag_ids}},
        "real_dags": {
            "ok": True,
            "at": RUN_TIME,
            "inputs": _inputs(),
            "dags": list(dag_ids),
            "import_errors": {},
            "scenarios": [{"name": "synthetic scenario", "ok": True, "detail": None, "seconds": 0.1, "steps": []}],
        },
        "graph_cases": {name: {"expected": rule, "rules": [] if rule is None else [rule], "ok": True} for name, rule in GRAPH_CASES.items()},
        "transform_graph": {"present": transform_present, "violations": [], "tasks": ["synthetic_task"] if transform_present else []},
        "pipeline_graphs": {name: {"present": True, "violations": []} for name in PIPELINE_DAGS},
        "display_names": {name: {"present": True, "violations": []} for name in DISPLAY_DAGS},
        "constraints": {
            "pinned": 1,
            "installed": 4,
            "differing": {},
            "unpinned": [],
            "build_tools": {"pip": {"ok": True}, "uv": {"ok": True}},
            "release": {"synthetic-release-package": "1.0"},
            "release_problems": [],
        },
    }


def _stdout(document: dict[str, Any]) -> str:
    return "ordinary image startup output\nIN_IMAGE " + json.dumps(document) + "\nordinary image shutdown output\n"


class ImageJobTransport:
    """Supply image metadata and one finite job reply without a launcher, process fixture or Airflow import."""

    def __init__(self, root: Path, platform: dict[str, Any]) -> None:
        self.root = root
        self.description: dict[str, Any] = {
            "inspect": {
                "Architecture": "arm64",
                "Config": {"Labels": copy.deepcopy(platform["airflow"]["labels"]), "User": platform["airflow"]["user"]},
            },
            "history": [
                {"CreatedBy": "LABEL " + " ".join(f"{name}={value}" for name, value in platform["airflow"]["labels"].items())},
                {"CreatedBy": "COPY /subreaper_exec /opt/hai/subreaper_exec"},
                {"CreatedBy": "COPY /deadline_run /opt/hai/deadline_run"},
                {
                    "CreatedBy": "RUN /bin/bash -o pipefail -o errexit -o nounset -o nolog -c python -m pip install --no-cache-dir --no-deps --require-hashes "
                    "--only-binary=:all: -r /opt/hai/upgrades.txt && python -m pip check # buildkit"
                },
                {"CreatedBy": "COPY upgrades.txt /opt/hai/upgrades.txt # buildkit"},
                {"CreatedBy": "base layer"},
            ],
        }
        self.attempt = offline.launcher.AttemptResult("synthetic-image-attempt", "exited", 0, _stdout(_document()), "", {})
        self.events: list[str] = []
        self.refuse_attempt = False
        self.refuse_cleanup = False
        self.during: Callable[[], object] | None = None

    def call(self, operation: str, payload: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        """Return only the image description requested by the real consumer."""
        self.events.append("image")
        check(operation == "image", "only the image description transport is substituted")
        check(
            payload == {"service": "airflow-check", "compose": "orchestration", "history": True, "checkout": str(self.root)},
            "the real image request is retained",
        )
        check(timeout == 300, "the image request retains its deadline")
        return copy.deepcopy(self.description)

    def allocate(self) -> str:
        """Record allocation admission without acquiring a real allocation."""
        self.events.append("allocate")
        return ALLOCATION

    def principal_alloc(self, allocation: str) -> dict[str, str]:
        """Record the allocation principal requested by the real consumer."""
        self.events.append("principal")
        check(allocation == ALLOCATION, "the admitted allocation is used")
        return {"kind": "alloc", "alloc_id": allocation}

    def run_attempt(
        self, principal: dict[str, Any], template: str, launch_id: str, arguments: list[str], parameters: dict[str, Any], *, checkout: Path, seconds: float
    ) -> offline.launcher.AttemptResult:
        """Return saved job output or an explicit synthetic transport refusal."""
        self.events.append("attempt")
        check(principal == {"kind": "alloc", "alloc_id": ALLOCATION}, "the image job uses its allocation principal")
        check(
            (template, launch_id, arguments, parameters, checkout, seconds) == ("orchestration_check", "offline-checks", [], {}, self.root, 1200),
            "the real image job is requested",
        )
        if self.refuse_attempt:
            raise offline.launcher.ClientError(TRANSPORT_ERROR, "unavailable")
        if self.during is not None:
            self.during()
        stdout = self.attempt.stdout.replace(json.dumps(RUN_TIME), json.dumps(datetime.now(UTC).isoformat()))  # the image reports a time inside the attempt
        return replace(self.attempt, stdout=stdout)

    def release_allocation(self, allocation: str) -> offline.launcher.ReleaseOutcome:
        """Record cleanup and preserve a refused release as an exception."""
        self.events.append("release")
        check(allocation == ALLOCATION, "cleanup releases the admitted allocation")
        if self.refuse_cleanup:
            raise offline.launcher.ClientError(CLEANUP_ERROR, "refused")
        return offline.launcher.ReleaseOutcome.RELEASED


@dataclass
class ImageBoundary:
    """A disposable CLI output root and its synthetic image-job transport."""

    root: Path
    platform: dict[str, Any]
    transport: ImageJobTransport


@pytest.fixture
def boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ImageBoundary:
    """Redirect filesystem inputs and the launcher boundary while retaining the real parser, checks and CLI."""
    platform = _platform()
    platform_path = tmp_path / "synthetic_platform.json"
    platform_path.write_text(json.dumps(platform), encoding="utf-8")
    pending = tmp_path / "config/quality/mypy_runtimes.json"
    pending.parent.mkdir(parents=True)
    pending.write_text(json.dumps({"pending": {}}), encoding="utf-8")
    for relative in ("scripts/orchestration/in_image_checks.py", "orchestration/graph.py"):
        source = tmp_path / relative
        source.parent.mkdir(parents=True, exist_ok=True)
        source.symlink_to(SOURCE_ROOT / relative)
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags/synthetic_dag.py").write_text(DAG_FILE_TEXT, encoding="utf-8")
    transport = ImageJobTransport(tmp_path, platform)
    monkeypatch.setattr(offline, "ROOT", tmp_path)
    monkeypatch.setattr(offline, "PLATFORM_FILE", platform_path)
    monkeypatch.setattr(offline.launcher, "load_client", lambda registry: transport)
    monkeypatch.setattr(sys, "argv", [str(offline.__file__), "--only", "image"])
    _write_inventory(tmp_path, _document())
    return ImageBoundary(tmp_path, platform, transport)


def _write_inventory(root: Path, document: dict[str, Any]) -> None:
    """The committed task ID inventory of the disposable checkout: the file that the image report's own section would write."""
    (root / TASK_FILE).parent.mkdir(parents=True, exist_ok=True)
    (root / TASK_FILE).write_text(offline.task_inventory_text(document["task_ids"]["dags"]), encoding="utf-8")


def _released(boundary: ImageBoundary, calls: int = 1) -> None:
    check(
        boundary.transport.events == ["image", "allocate", "principal", "attempt", "release"] * calls,
        "every image attempt releases its allocation exactly once",
    )


def _run_cli(boundary: ImageBoundary) -> tuple[int, dict[str, Any]]:
    code = offline.main()
    reports = list((boundary.root / "data/e2e/orchestration_offline").glob("*/report.json"))
    check(len(reports) == 1, "the real outer CLI persists exactly one report")
    report: dict[str, Any] = json.loads(reports[0].read_text(encoding="utf-8"))
    check(report["sections"] == ["image"], "only the actual image-report path ran")
    return code, report


def _failures(code: int, report: dict[str, Any]) -> dict[str, Any]:
    check(code == 1, "the real outer CLI must refuse this image evidence")
    check(report["status"] == "fail", "the persisted outer verdict must fail")
    failures = {name: row for name, row in report["results"].items() if row["ok"] is False}
    check(bool(failures), "a named false check must explain the refusal")
    return failures


def _complete(code: int, report: dict[str, Any], transform_present: bool = False) -> None:
    required = {
        IMAGE_CHECK,
        DAG_CHECK,
        PINS_CHECK,
        TASK_CHECK,
        REAL_COVERAGE,
        REAL_VERDICT,
        REAL_SCENARIO,
        *(f"graph (Airflow objects): {name}" for name in GRAPH_CASES),
    }
    required |= {_display_check(name) for name in DISPLAY_DAGS}
    required |= {TRANSFORM_CHECK} if transform_present else {f"{name} passes the graph validator (Airflow object)" for name in PIPELINE_DAGS}
    check(code == 0 and report["status"] == "pass", "complete consistent image evidence passes the real outer CLI")
    check(required <= report["results"].keys(), "all independently pinned required checks survive result projection")
    check(all(row["ok"] is True for row in report["results"].values()), "every computed control succeeds")


def test_literal_inventory_matches_the_declared_producers() -> None:
    producer = ast.parse((SOURCE_ROOT / "scripts/orchestration/in_image_checks.py").read_text(encoding="utf-8"))
    function = next(node for node in producer.body if isinstance(node, ast.FunctionDef) and node.name == "graph_cases")
    declaration = next(
        node.value for node in function.body if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "cases"
    )
    if not isinstance(declaration, ast.Dict):
        raise AssertionError("the producer declares its graph inventory as a dictionary")
    declared: dict[str, str | None] = {}
    for key, value in zip(declaration.keys, declaration.values, strict=True):
        if key is None or not isinstance(value, ast.Tuple) or len(value.elts) != 2:
            raise AssertionError("each graph case declares its options and expected rule")
        declared[ast.literal_eval(key)] = ast.literal_eval(value.elts[1])
    check(declared == GRAPH_CASES, "the independent ten-case inventory and expected rules match the actual producer declaration")
    graph = ast.parse((SOURCE_ROOT / "orchestration/graph.py").read_text(encoding="utf-8"))
    chains = next(
        node.value
        for node in graph.body
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "PIPELINE_CHAINS" for target in node.targets)
    )

    def frozen_names(target: str) -> set[str]:
        value = next(
            node.value for node in graph.body if isinstance(node, ast.Assign) and any(isinstance(item, ast.Name) and item.id == target for item in node.targets)
        )
        if not isinstance(value, ast.Call) or len(value.args) != 1:
            raise AssertionError("the producer declares split DAG names without importing Airflow")
        return set(ast.literal_eval(value.args[0]))

    if not isinstance(chains, ast.Dict) or any(key is None for key in chains.keys):
        raise AssertionError("the producer declares split DAG names without importing Airflow")
    first = next(
        node.value
        for node in graph.body
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "FIRST_CHAINS" for target in node.targets)
    )
    if not isinstance(first, ast.Dict) or any(key is None for key in first.keys):
        raise AssertionError("the producer declares the first and bronze DAG names as literals without importing Airflow")
    declared_dags = (
        {ast.literal_eval(key) for key in chains.keys if key is not None}
        | {ast.literal_eval(key) for key in first.keys if key is not None}
        | frozen_names("COLLAPSED_DAGS")
        | frozen_names("RESEARCH_DAGS")
    )
    check(
        declared_dags == set(PIPELINE_DAGS),
        "the independent fifteen-DAG inventory matches PIPELINE_CHAINS, FIRST_CHAINS, COLLAPSED_DAGS and RESEARCH_DAGS",
    )


@pytest.mark.parametrize("transform_present", [False, True], ids=["split", "transform"])
def test_complete_branches_allow_ordinary_stdout(boundary: ImageBoundary, transform_present: bool) -> None:
    document = _document(transform_present)
    document["graph_cases"] = dict(reversed(list(document["graph_cases"].items())))
    document["pipeline_graphs"] = dict(reversed(list(document["pipeline_graphs"].items())))
    if transform_present:
        document.pop("pipeline_graphs")
    _write_inventory(boundary.root, document)
    boundary.transport.attempt.stdout = _stdout(document)
    _complete(*_run_cli(boundary), transform_present)
    _released(boundary)


@pytest.mark.parametrize("transform_present", [False, True], ids=["split", "transform"])
@pytest.mark.parametrize("damage", ["missing", "empty", "partial", "replacement", "unexpected"])
def test_exact_graph_case_inventory_is_required(boundary: ImageBoundary, transform_present: bool, damage: str) -> None:
    document = _document(transform_present)
    _write_inventory(boundary.root, document)
    if damage == "missing":
        document.pop("graph_cases")
    elif damage == "empty":
        document["graph_cases"] = {}
    else:
        if damage in {"partial", "replacement"}:
            document["graph_cases"].pop("cycle")
        if damage in {"replacement", "unexpected"}:
            document["graph_cases"]["synthetic unexpected case"] = {"ok": True, "expected": None, "rules": []}
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    detail = json.dumps(failures).lower()
    check("graph" in detail, "the refusal identifies graph-case inventory evidence")
    if damage in {"partial", "replacement"}:
        check("cycle" in detail, "the refusal identifies the omitted declared graph case")
    _released(boundary)


@pytest.mark.parametrize("damage", ["missing", "empty", "partial", "replacement", "unexpected"])
def test_exact_split_pipeline_inventory_is_required(boundary: ImageBoundary, damage: str) -> None:
    document = _document()
    if damage == "missing":
        document.pop("pipeline_graphs")
    elif damage == "empty":
        document["pipeline_graphs"] = {}
    else:
        if damage in {"partial", "replacement"}:
            document["pipeline_graphs"].pop("features_base_dag")
        if damage in {"replacement", "unexpected"}:
            document["pipeline_graphs"]["synthetic_unexpected_dag"] = {"present": True, "violations": []}
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    detail = json.dumps(failures).lower()
    check("pipeline" in detail or "dag" in detail, "the refusal identifies the split pipeline inventory")
    if damage in {"partial", "replacement"}:
        check("features_base_dag" in detail, "the refusal identifies the omitted declared split DAG")
    _released(boundary)


@pytest.mark.parametrize("damage", ["task added to the DAGs", "task removed from the DAGs", "DAG added", "file missing", "file not JSON", "file not sorted"])
def test_the_task_inventory_file_must_equal_the_dags_of_the_image(boundary: ImageBoundary, damage: str) -> None:
    document = _document()
    committed = copy.deepcopy(document)
    if damage == "task added to the DAGs":
        document["task_ids"]["dags"]["pipeline_dag"].append("new_task")
    elif damage == "task removed from the DAGs":
        document["task_ids"]["dags"]["pipeline_dag"].remove("gate")
    elif damage == "DAG added":
        document["dags"]["dag_ids"].append("new_dag")
        document["real_dags"]["dags"].append("new_dag")
        document["task_ids"]["dags"]["new_dag"] = ["gate"]
    _write_inventory(boundary.root, committed)
    if damage == "file missing":
        (boundary.root / TASK_FILE).unlink()
    elif damage == "file not JSON":
        (boundary.root / TASK_FILE).write_text("{", encoding="utf-8")
    elif damage == "file not sorted":
        (boundary.root / TASK_FILE).write_text(json.dumps({"dags": committed["task_ids"]["dags"]}), encoding="utf-8")
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(TASK_CHECK in failures, "the task ID inventory check names the refusal")
    check(set(failures) == {TASK_CHECK}, "only the inventory comparison fails")
    check(TASK_FILE in json.dumps(failures[TASK_CHECK]), "the refusal names the inventory file")
    _released(boundary)


TASK_MAP_SHAPES = (
    "missing",
    "not a mapping",
    "a DAG with no list",
    "a task that is no string",
    "empty",
    "a subset of the loaded DAGs",
    "a foreign DAG in place of the loaded ones",
    "a foreign DAG beside the loaded ones",
    "a DAG with no task",
    "no DAG loaded",
)


def _damaged_task_map(shape: str) -> dict[str, Any]:
    document = _document()
    listed = document["task_ids"]["dags"]
    if shape == "missing":
        document.pop("task_ids")
    elif shape == "not a mapping":
        document["task_ids"] = []
    elif shape == "a DAG with no list":
        listed["pipeline_dag"] = "gate"
    elif shape == "a task that is no string":
        listed["pipeline_dag"] = [1]
    elif shape == "empty":
        listed.clear()
    elif shape == "a subset of the loaded DAGs":
        document["task_ids"]["dags"] = {"pipeline_dag": listed["pipeline_dag"]}
    elif shape == "a foreign DAG in place of the loaded ones":
        document["task_ids"]["dags"] = {"synthetic_foreign_dag": ["synthetic_task"]}
    elif shape == "a foreign DAG beside the loaded ones":
        listed["synthetic_foreign_dag"] = ["synthetic_task"]
    elif shape == "a DAG with no task":
        listed["pipeline_dag"] = []
    else:
        document["dags"]["dag_ids"] = []
        listed.clear()
    return document


@pytest.mark.parametrize("shape", TASK_MAP_SHAPES[:-1])
def test_a_report_without_a_usable_task_inventory_is_refused(boundary: ImageBoundary, shape: str) -> None:
    document = _damaged_task_map(shape)
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(failures.get("in-image checks ran", {}).get("ok") is False, "an unusable task inventory fails at the report boundary")
    _released(boundary)


def test_the_writer_writes_the_inventory_from_the_image_report(boundary: ImageBoundary, monkeypatch: pytest.MonkeyPatch) -> None:
    document = _document()
    document["task_ids"]["dags"]["pipeline_dag"] = ["b_task", "a_task"]
    (boundary.root / TASK_FILE).unlink()
    boundary.transport.attempt.stdout = _stdout(document)
    monkeypatch.setattr(sys, "argv", [str(offline.__file__), "--write-task-ids"])
    check(offline.main() == 0, "the writer succeeds on a complete image report")
    written = json.loads((boundary.root / TASK_FILE).read_text(encoding="utf-8"))
    check(written["dags"]["pipeline_dag"] == ["a_task", "b_task"], "the writer sorts the task IDs of each DAG")
    check(list(written["dags"]) == sorted(written["dags"]), "the writer sorts the DAGs")
    check(
        (boundary.root / TASK_FILE).read_text(encoding="utf-8") == offline.task_inventory_text(document["task_ids"]["dags"]), "the file is the canonical text"
    )
    _released(boundary)


@pytest.mark.parametrize("shape", TASK_MAP_SHAPES[4:])
def test_the_writer_refuses_a_task_map_that_is_not_the_loaded_dags(boundary: ImageBoundary, monkeypatch: pytest.MonkeyPatch, shape: str) -> None:
    before = (boundary.root / TASK_FILE).read_text(encoding="utf-8")
    boundary.transport.attempt.stdout = _stdout(_damaged_task_map(shape))
    monkeypatch.setattr(sys, "argv", [str(offline.__file__), "--write-task-ids"])
    check(offline.main() == 1, "the writer refuses a task map that is not exactly the DAGs of the same load")
    check((boundary.root / TASK_FILE).read_text(encoding="utf-8") == before, "a refused writer leaves the file as it was")
    _released(boundary)


def test_the_writer_refuses_a_report_with_import_errors(boundary: ImageBoundary, monkeypatch: pytest.MonkeyPatch) -> None:
    document = _document()
    document["dags"]["import_errors"] = {"broken_dag.py": "SyntaxError"}
    before = (boundary.root / TASK_FILE).read_text(encoding="utf-8")
    boundary.transport.attempt.stdout = _stdout(document)
    monkeypatch.setattr(sys, "argv", [str(offline.__file__), "--write-task-ids"])
    check(offline.main() == 1, "the writer refuses a load that had an import error: its DAGs are not all there")
    check((boundary.root / TASK_FILE).read_text(encoding="utf-8") == before, "a refused writer leaves the file as it was")
    _released(boundary)


DAG_LOAD_SHAPES = (
    "a DAG ID that is a number",
    "a DAG ID that is null",
    "a DAG ID that is a list",
    "DAG IDs that are no list",
    "import errors that are no mapping",
)
# The repeated key holds the same valid value twice: a decoder that keeps the last one would read a complete report.
NOT_JSON_MEMBERS = {
    "NaN": '"retries": NaN',
    "Infinity": '"retries": Infinity',
    "-Infinity": '"retries": -Infinity',
    "a repeated key": '"dags": ' + json.dumps(_document()["dags"]),
}


def _damaged_dag_load(shape: str) -> str:
    document = _document()
    load = document["dags"]
    if shape == "a DAG ID that is a number":
        load["dag_ids"].append(1)
    elif shape == "a DAG ID that is null":
        load["dag_ids"].append(None)
    elif shape == "a DAG ID that is a list":
        load["dag_ids"].append(["pipeline_dag"])
    elif shape == "DAG IDs that are no list":
        load["dag_ids"] = "pipeline_dag"
    else:
        load["import_errors"] = []
    return _stdout(document)


def _not_json_report(member: str) -> str:
    return "ordinary image startup output\nIN_IMAGE " + json.dumps(_document())[:-1] + ", " + member + "}\nordinary image shutdown output\n"


# A real-image DAG of the wrong type, and a report nested past the depth the report boundary reads (64 levels) or past the decoder's own limit: each is a
# named refusal, never a TypeError or RecursionError out of the writer or the report.
REPORT_SHAPES = {
    "a real-run DAG that is a list": lambda document: document["real_dags"]["dags"].append(["pipeline_dag"]),
    "a real-run DAG that is a number": lambda document: document["real_dags"]["dags"].append(1),
    "a report nested 100 levels deep": lambda document: document.update(extra=json.loads("[" * 100 + "]" * 100)),
}
DEEP_REPORT = "ordinary image startup output\nIN_IMAGE " + json.dumps(_document())[:-1] + ', "extra": ' + "[" * 10000 + "0" + "]" * 10000 + "}\n"


def _shaped_report(shape: str) -> str:
    document = _document()
    REPORT_SHAPES[shape](document)
    return _stdout(document)


MALFORMED_REPORTS = [
    *map(_damaged_dag_load, DAG_LOAD_SHAPES),
    *map(_not_json_report, NOT_JSON_MEMBERS.values()),
    *map(_shaped_report, REPORT_SHAPES),
    DEEP_REPORT,
]
MALFORMED_NAMES = [*DAG_LOAD_SHAPES, *(f"a report with {kind}" for kind in NOT_JSON_MEMBERS), *REPORT_SHAPES, "a report nested 10,000 levels deep"]


@pytest.mark.parametrize("stdout", MALFORMED_REPORTS, ids=MALFORMED_NAMES)
def test_a_report_with_a_field_of_the_wrong_type_or_no_json_is_a_named_refusal(boundary: ImageBoundary, stdout: str) -> None:
    boundary.transport.attempt.stdout = stdout
    failures = _failures(*_run_cli(boundary))
    check(failures.get("in-image checks ran", {}).get("ok") is False, "a malformed report fails at the report boundary, not with a traceback")
    _released(boundary)


@pytest.mark.parametrize("stdout", MALFORMED_REPORTS, ids=MALFORMED_NAMES)
def test_the_writer_refuses_a_report_with_a_field_of_the_wrong_type_or_no_json(
    boundary: ImageBoundary, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], stdout: str
) -> None:
    before = (boundary.root / TASK_FILE).read_text(encoding="utf-8")
    boundary.transport.attempt.stdout = stdout
    monkeypatch.setattr(sys, "argv", [str(offline.__file__), "--write-task-ids"])
    check(offline.main() == 1, "the writer refuses a malformed report with its exit code, not with a traceback")
    check("task ID inventory not written: IN_IMAGE" in capsys.readouterr().err, "the refusal names the report")
    check((boundary.root / TASK_FILE).read_text(encoding="utf-8") == before, "a refused writer leaves the file as it was")
    _released(boundary)


def test_import_errors_cannot_be_overwritten_by_incoming_ok(boundary: ImageBoundary) -> None:
    document = _document()
    document["dags"].update(import_errors={"synthetic_dag.py": "synthetic import error"}, ok=True)
    boundary.transport.attempt.stdout = _stdout(document)
    code, report = _run_cli(boundary)
    failures = _failures(code, report)
    check(set(failures) == {DAG_CHECK}, "the computed DAG import verdict is the intended and only failure")
    check(failures[DAG_CHECK]["import_errors"] == document["dags"]["import_errors"], "the import-error evidence survives projection")
    _released(boundary)


@pytest.mark.parametrize(
    "field,value",
    [
        ("differing", {"synthetic-pinned-package": {"expected": "1.0", "installed": "2.0"}}),
        ("unpinned", ["synthetic-unpinned-package"]),
        ("build_tools", {"pip": {"ok": False}, "uv": {"ok": True}}),
        ("release_problems", ["synthetic release version mismatch"]),
        ("release", {}),
    ],
)
def test_constraint_failures_cannot_be_overwritten_by_incoming_ok(boundary: ImageBoundary, field: str, value: Any) -> None:
    document = _document()
    document["constraints"].update({field: value, "ok": True})
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {PINS_CHECK}, "the computed constraint verdict is the intended and only failure")
    check(failures[PINS_CHECK][field] == value, "the failed constraint evidence survives projection")
    _released(boundary)


@pytest.mark.parametrize(
    "tools",
    [
        pytest.param({"pip": {"ok": True}}, id="uv_record_removed"),
        pytest.param({"uv": {"ok": True}}, id="pip_record_removed"),
        pytest.param({}, id="both_records_removed"),
        pytest.param({"pip": {"ok": True}, "uv": {"ok": True}, "setuptools": {"ok": True}}, id="unexpected_tool_record"),
        pytest.param({"pip": {"ok": True}, "uv": {"ok": "true"}}, id="string_verdict"),
        pytest.param({"pip": {"ok": True}, "uv": {}}, id="verdict_removed"),
    ],
)
def test_incomplete_build_tool_inventory_cannot_pass(boundary: ImageBoundary, tools: dict[str, Any]) -> None:
    document = _document()
    document["constraints"]["build_tools"] = tools
    boundary.transport.attempt.stdout = _stdout(document)
    code, report = _run_cli(boundary)
    check(code == 1 and report["status"] == "fail", "a build tool inventory other than pip and uv with Boolean verdicts is a failed run")
    check(report["results"]["in-image checks ran"]["ok"] is False, "the report boundary refuses the incomplete build tool evidence")
    check(PINS_CHECK not in report["results"] or report["results"][PINS_CHECK]["ok"] is False, "no aggregate pass remains for the package check")
    _released(boundary)


@pytest.mark.parametrize("graph_kind", ["transform", "pipeline_violations", "pipeline_absent"])
def test_graph_failures_cannot_be_overwritten_by_incoming_ok(boundary: ImageBoundary, graph_kind: str) -> None:
    document = _document(graph_kind == "transform")
    _write_inventory(boundary.root, document)
    if graph_kind == "transform":
        graph = document["transform_graph"]
        name = TRANSFORM_CHECK
    else:
        graph = document["pipeline_graphs"]["gold_transform_dag"]
        name = "gold_transform_dag passes the graph validator (Airflow object)"
    graph.update(ok=True)
    if graph_kind == "pipeline_absent":
        graph.update(present=False)
    else:
        graph.update(violations=[VIOLATION])
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {name}, "the computed graph verdict is the intended and only failure")
    check(failures[name]["present"] == graph["present"] and failures[name]["violations"] == graph["violations"], "the graph evidence survives projection")
    _released(boundary)


@pytest.mark.parametrize("records", [0, 2, 3])
def test_exactly_one_in_image_document_is_required(boundary: ImageBoundary, records: int) -> None:
    line = "IN_IMAGE " + json.dumps(_document()) + "\n"
    boundary.transport.attempt.stdout = "ordinary image startup output\n" + line * records + "ordinary image shutdown output\n"
    failures = _failures(*_run_cli(boundary))
    check(boundary.transport.attempt.ok, "the refusal cannot be attributed to failed job transport")
    check(failures.get("in-image checks ran", {}).get("ok") is False, "the report boundary rejects missing or ambiguous image documents")
    _released(boundary)


@pytest.mark.parametrize("shape", ["empty", "partial"])
def test_empty_or_partial_document_is_a_recorded_refusal(boundary: ImageBoundary, shape: str) -> None:
    document = {} if shape == "empty" else _document()
    if shape == "partial":
        document.pop("constraints")
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(failures.get("in-image checks ran", {}).get("ok") is False, "incomplete report evidence fails at its owning boundary")
    _released(boundary)


@pytest.mark.parametrize("broken", ["labels", "user", "layers", "dag_ids", "graph_case", "constraints"])
def test_existing_image_checks_still_refuse_their_intended_failure(boundary: ImageBoundary, broken: str) -> None:
    document = _document()
    expected = IMAGE_CHECK
    if broken == "labels":
        boundary.transport.description["inspect"]["Config"]["Labels"].pop("org.example.constraints")
    elif broken == "user":
        boundary.transport.description["inspect"]["Config"]["User"] = "0:0"
    elif broken == "layers":
        boundary.transport.description["history"].insert(0, {"CreatedBy": "RUN pip install synthetic-package"})
    elif broken == "dag_ids":
        document["dags"]["dag_ids"] = []
        document["task_ids"]["dags"] = {}
        expected = DAG_CHECK
    elif broken == "graph_case":
        document["graph_cases"]["cycle"]["ok"] = False
        expected = "graph (Airflow objects): cycle"
    else:
        document["constraints"]["unpinned"] = ["synthetic-unpinned-package"]
        expected = PINS_CHECK
    also = {TASK_CHECK} if broken == "dag_ids" else set()
    boundary.transport.attempt.stdout = _stdout(document)
    check(
        set(_failures(*_run_cli(boundary))) == {expected, *also},
        "only the intended preexisting control fails (a load with no DAG also differs from the inventory)",
    )
    _released(boundary)


@pytest.mark.parametrize("failure", ["job_exit", "transport_refusal"])
def test_failed_transport_cannot_be_rescued_by_passing_stdout(boundary: ImageBoundary, failure: str) -> None:
    if failure == "transport_refusal":
        boundary.transport.refuse_attempt = True
    else:
        boundary.transport.attempt.exit_code = 7
        boundary.transport.attempt.stderr = TRANSPORT_ERROR
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {"in-image checks ran"}, "transport failure prevents image evidence acceptance")
    check(TRANSPORT_ERROR in failures["in-image checks ran"]["error"], "the refusal preserves the actual transport cause")
    _released(boundary)


def test_cleanup_refusal_is_not_a_successful_outer_result(boundary: ImageBoundary) -> None:
    boundary.transport.refuse_cleanup = True
    try:
        code = offline.main()
    except offline.launcher.ClientError as refusal:
        check(refusal.code == "refused" and str(refusal) == CLEANUP_ERROR, "the specific allocation-release refusal remains visible")
        reports = list((boundary.root / "data/e2e/orchestration_offline").glob("*/report.json"))
        check(all(json.loads(path.read_text())["status"] == "fail" for path in reports), "cleanup refusal cannot leave a passing report")
    else:
        reports = list((boundary.root / "data/e2e/orchestration_offline").glob("*/report.json"))
        check(len(reports) == 1, "a handled cleanup refusal persists a failed report")
        failures = _failures(code, json.loads(reports[0].read_text()))
        check(CLEANUP_ERROR in json.dumps(failures), "a handled cleanup refusal preserves its specific cause")
    _released(boundary)


def test_parse_error_releases_allocation_and_does_not_skip_the_next_control(boundary: ImageBoundary) -> None:
    boundary.transport.attempt.stdout = "ordinary output\nIN_IMAGE {\n"
    try:
        answer = offline.in_image(boundary.platform, None)
    except json.JSONDecodeError as error:
        check(error.doc == "{", "the parse failure comes from the intended malformed image document")
    else:
        check("error" in answer, "a handled malformed image document must remain an explicit refusal")
    _released(boundary)
    boundary.transport.attempt.stdout = _stdout(_document())
    _complete(*_run_cli(boundary))
    _released(boundary, 2)


@pytest.mark.parametrize(
    "field,value", [("release", None), ("release", ["synthetic-release-package"]), ("release", "synthetic-release-package"), ("release_problems", None)]
)
def test_malformed_release_fields_preserve_failed_report(boundary: ImageBoundary, field: str, value: Any) -> None:
    document = _document()
    document["constraints"][field] = value
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(failures.get("in-image checks ran", {}).get("ok") is False, "malformed release evidence is a persisted report refusal")
    _released(boundary)


def test_a_failed_real_image_scenario_cannot_be_overwritten_by_incoming_ok(boundary: ImageBoundary) -> None:
    document = _document()
    document["real_dags"]["scenarios"][0].update(ok=False, detail="synthetic DAG run refusal")
    document["real_dags"]["ok"] = True
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {REAL_SCENARIO}, "the failed scenario is the intended and only failure")
    check("synthetic DAG run refusal" in json.dumps(failures), "the scenario's own detail survives projection")
    _released(boundary)


@pytest.mark.parametrize("verdict", [False, None, "true"])
def test_a_real_image_run_that_does_not_declare_a_pass_is_refused(boundary: ImageBoundary, verdict: object) -> None:
    document = _document()
    document["real_dags"]["ok"] = verdict
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {REAL_VERDICT}, "the undeclared verdict is the intended and only failure")
    _released(boundary)


def _refused_verdict(boundary: ImageBoundary, document: dict[str, Any]) -> dict[str, Any]:
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {REAL_VERDICT}, f"the unbound or unfinished run is the intended and only failure: {sorted(failures)}")
    _released(boundary)
    row: dict[str, Any] = failures[REAL_VERDICT]
    return row


def test_a_passing_row_names_the_attempt_and_the_inputs_it_is_bound_to(boundary: ImageBoundary) -> None:
    boundary.transport.attempt.stdout = _stdout(_document())
    code, report = _run_cli(boundary)
    _complete(code, report)
    row = report["results"][REAL_VERDICT]
    check(row["attempt_id"] == "synthetic-image-attempt" and row["inputs"] == _inputs(), f"the pass row carries its binding: {row}")


def test_an_old_real_image_result_is_refused(boundary: ImageBoundary) -> None:
    document = _document()
    document["real_dags"]["at"] = "2000-01-01T00:00:00+00:00"
    _refused_verdict(boundary, document)


@pytest.mark.parametrize("at", [None, 7, "not a time", "2026-11-11T10:00:00", "2099-01-01T00:00:00+00:00"], ids=["none", "number", "text", "naive", "future"])
def test_a_real_image_result_without_a_usable_run_time_is_refused(boundary: ImageBoundary, at: object) -> None:
    document = _document()
    document["real_dags"]["at"] = at
    _refused_verdict(boundary, document)


@pytest.mark.parametrize("seconds", [-20, 20, -2, 2], ids=["20s_before", "20s_after", "2s_before", "2s_after"])
def test_a_real_image_result_outside_the_attempt_window_is_refused_without_any_clock_allowance(boundary: ImageBoundary, seconds: int) -> None:
    document = _document()
    document["real_dags"]["at"] = (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()
    row = _refused_verdict(boundary, document)
    check(any("outside this attempt" in item for item in row["problems"]), f"the window is named: {row}")


def test_a_real_image_result_without_a_run_time_key_is_refused(boundary: ImageBoundary) -> None:
    document = _document()
    del document["real_dags"]["at"]
    _refused_verdict(boundary, document)


def test_a_foreign_real_image_result_is_refused(boundary: ImageBoundary) -> None:
    document = _document()
    document["real_dags"]["inputs"] = {"sources": {IN_IMAGE_SOURCE: "0" * 64}, "dag_files": {"synthetic_dag.py": "0" * 64}}
    _refused_verdict(boundary, document)


@pytest.mark.parametrize("damage", ["missing", "not_a_mapping", "extra_dag", "no_dags", "extra_source"])
def test_a_real_image_result_without_the_matching_input_inventory_is_refused(boundary: ImageBoundary, damage: str) -> None:
    document = _document()
    section = document["real_dags"]
    if damage == "missing":
        del section["inputs"]
    elif damage == "not_a_mapping":
        section["inputs"] = "same"
    elif damage == "extra_dag":
        section["inputs"]["dag_files"]["other_dag.py"] = "1" * 64
    elif damage == "no_dags":
        section["inputs"]["dag_files"] = {}
    else:
        section["inputs"]["sources"]["orchestration/ecs_launch.py"] = "1" * 64
    _refused_verdict(boundary, document)


def test_inputs_that_change_while_the_attempt_runs_are_refused(boundary: ImageBoundary) -> None:
    boundary.transport.during = lambda: (boundary.root / "dags/synthetic_dag.py").write_text(DAG_FILE_TEXT + "# changed\n", encoding="utf-8")
    _refused_verdict(boundary, _document())


def test_a_real_image_step_that_is_not_a_finished_expected_run_is_refused_beside_a_covering_step(boundary: ImageBoundary) -> None:
    document = _document()
    steps = [
        {"dag_id": "training_dag", "run_state": "success", "expected": "success"},
        {"dag_id": "training_dag", "run_state": "running", "expected": "running"},
    ]
    document["real_dags"]["scenarios"][0]["steps"] = steps
    _refused_verdict(boundary, document)


def test_a_saved_record_is_not_certification(boundary: ImageBoundary) -> None:
    saved = _document()
    image = {"real_dags": saved["real_dags"], "dags": saved["dags"]}
    rows = offline.real_dags_results(image)
    check(rows[REAL_VERDICT]["ok"] is False, "a result with no run binding of this execution does not pass the row")
    check(rows[REAL_SCENARIO]["ok"] is True, "the scenario rows still show what the record says")


def test_a_dag_without_a_real_image_run_is_refused(boundary: ImageBoundary) -> None:
    document = _document()
    document["real_dags"]["dags"].remove("features_base_dag")
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {REAL_COVERAGE}, "an uncovered DAG is the intended and only failure")
    check("features_base_dag" in json.dumps(failures), "the refusal names the DAG that no scenario runs")
    _released(boundary)


def test_a_crashed_real_image_run_is_a_named_failure(boundary: ImageBoundary) -> None:
    document = _document()
    document["real_dags"] = {"ok": False, "error": "synthetic driver crash"}
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(set(failures) == {REAL_RAN}, "a driver crash fails its own check and nothing else")
    check("synthetic driver crash" in json.dumps(failures), "the crash cause survives projection")
    _released(boundary)


@pytest.mark.parametrize("damage", ["missing", "not_a_mapping", "no_scenarios", "scenario_without_verdict"])
def test_a_malformed_real_image_section_is_a_recorded_refusal(boundary: ImageBoundary, damage: str) -> None:
    document = _document()
    if damage == "missing":
        document.pop("real_dags")
    elif damage == "not_a_mapping":
        document["real_dags"] = ["synthetic"]
    elif damage == "no_scenarios":
        document["real_dags"]["scenarios"] = []
    else:
        document["real_dags"]["scenarios"][0].pop("ok")
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    check(failures.get("in-image checks ran", {}).get("ok") is False, "an incomplete real-image section fails at its owning boundary")
    _released(boundary)


@pytest.mark.parametrize("transform_present", [False, True], ids=["split", "transform"])
@pytest.mark.parametrize("damage", ["missing", "empty", "partial", "unexpected"])
def test_exact_display_name_inventory_is_required(boundary: ImageBoundary, transform_present: bool, damage: str) -> None:
    document = _document(transform_present)
    if damage == "missing":
        document.pop("display_names")
    elif damage == "empty":
        document["display_names"] = {}
    elif damage == "partial":
        document["display_names"].pop("drift_monitoring_dag")
    else:
        document["display_names"]["synthetic_unexpected_dag"] = {"present": True, "violations": []}
    boundary.transport.attempt.stdout = _stdout(document)
    detail = json.dumps(_failures(*_run_cli(boundary))).lower()
    check("display_names" in detail, "the refusal identifies the display name inventory")
    if damage == "partial":
        check("drift_monitoring_dag" in detail, "the refusal identifies the DAG that the report left out")
    _released(boundary)


@pytest.mark.parametrize("transform_present", [False, True], ids=["split", "transform"])
@pytest.mark.parametrize("defect", ["violation", "absent"])
def test_a_drift_dag_without_its_model_names_fails_the_in_image_check(boundary: ImageBoundary, transform_present: bool, defect: str) -> None:
    document = _document(transform_present)
    _write_inventory(boundary.root, document)
    row = document["display_names"]["drift_monitoring_dag"]
    row.update(ok=True, violations=[DISPLAY_VIOLATION] if defect == "violation" else [], present=defect != "absent")
    boundary.transport.attempt.stdout = _stdout(document)
    failures = _failures(*_run_cli(boundary))
    name = _display_check("drift_monitoring_dag")
    check(set(failures) == {name}, f"the drift display check is not the intended and only failure: {sorted(failures)}")
    check(failures[name]["present"] == row["present"] and failures[name]["violations"] == row["violations"], "the display evidence survives projection")
    _released(boundary)
