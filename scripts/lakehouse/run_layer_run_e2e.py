"""E2E of the layer driver on a throwaway catalog model, with stand-ins for the modules that need the Spark, analytics and quality images (no Docker, no AWS).

    .venv/bin/python -m scripts.lakehouse.run_layer_run_e2e [--report data/e2e/layer_run/<stamp>/report.json]

The driver (``scripts/lakehouse/layer_run.py``) runs for real through ``main``: the archive and tree digests, the seal, the consumer acceptance rule, the
publish acceptance checks, the dry run and the upload keys. The stand-ins replace only the modules of the images (pins, inputs, build, quality, exports and
publish steps, Feast). Each stand-in checks the digest arguments the driver gave it, so a wrong digest stops the chain. Every write to the shared catalog or
bucket goes through ``shared_write``, so a case can prove what a run wrote, and in what order.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import fnmatch
import functools
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from string import Template
from types import SimpleNamespace
from typing import Any
from unittest import mock

import duckdb
from botocore.exceptions import ClientError as BotoClientError
from botocore.exceptions import ConnectionClosedError

from orchestration.training_contract import MODEL_NAMES
from scripts import data_key
from scripts.features import feature_sets, features_input, features_publish
from scripts.lakehouse import catalog_setup_stand_in, code_archive, layer_run, manifest_source, provenance, silver_carry
from scripts.lakehouse.layer_run import Job, StepError
from scripts.lakehouse.run_silver_carry_cases import CARRIED_REAL_ONLY, STRAY_PLANTS, plant_file, plant_stray, unplant
from scripts.process import run_command

DRY_PLAN_PREFIX = layer_run.PLAN_PREFIX
REVISION = "0123456789abcdef0123456789abcdef01234567"
SILVER_RUN = "silver_0a1b2c3d"
MARKER = "int_silver_build_marker"
GOLD_RUN = "gold_1b2c3d4e"
FEATURES_RUN = "features_2c3d4e5f"
CODE_RUN = "20261029T230000Z-c0dec0de"  # the run whose staged code every layer task fetches: not the layer run's own ID
CODE_RUN_EXPECTED = [CODE_RUN]  # the prefix the stand-in bucket serves; the walk cases set it to the run the launch names
BUCKET = "hai-test-bucket"
# The task definition names the bucket and the data key together, so a case names the stand-in key wherever it names the stand-in bucket.
KEY_ENVIRONMENT = {data_key.VARIABLE: catalog_setup_stand_in.STAND_IN_DATA_KEY}
BASE_RUN = "features_3d4e5f60"  # the committed base run that the six model sets read
SET_RUNS = {f"m{number}": f"features_{MODEL_NAMES[f'm{number}']}_4e5f607{number}" for number in range(1, 7)}  # one run of each model set, pinned together
CHAIN = {"silver": SILVER_RUN, "gold": GOLD_RUN, "features": FEATURES_RUN}
INPUT_OF = {"silver": None, "gold": SILVER_RUN, "features": GOLD_RUN}
CATALOG: list[Path] = []  # the throwaway catalog folder of the case being run
DEFECTS: set[str] = set()  # the stand-in defects of the case being run
FEAST_PUBLICATION: dict[str, str] = {}  # the publication that the stand-in Feast apply of a run names, when it is not the run itself
FEAST_LOAD_PUBLICATION: dict[
    str, dict[str, str]
] = {}  # the fields of the publication that the stand-in single path materialize of a run names, when they differ
FEAST_COMMITTED_AT: dict[str, str] = {}  # the commit time that the stand-in Feast apply of a run records, when it is not the usual one
UPLOADS: list[tuple[str, str]] = []
# The (anon, file) bytes, raw file bytes or DENIED (the file stays and its reads are refused) that a stand-in quality module writes into the fake
# memory.stat, one after another.
MEMORY_SCRIPT: list[tuple[int, int] | bytes | str] = []
DENIED = "denied"
MEMORY_LAST: list[bytes] = []  # raw bytes the stand-in writes into memory.stat as its last act, with no pause after them
QUALITY_CALLS: list[tuple[str, str, tuple[str, ...]]] = []  # each quality module a case ran: the module, the run's layer and the suite folders it was given
LOCKS: list[catalog_setup_stand_in.FakeS3] = []  # the bucket of the publish lease objects: conditional writes with IfNoneMatch and IfMatch
LEASE_PREFIX = "lakehouse/publish_locks/"
PUBLISH_CALLS: list[tuple[str, str]] = []  # each publish module step a stand-in ran: the run and the step
AFTER_STEP: dict[tuple[str, str], Callable[[], None]] = {}  # an action a case runs when the stand-in step of a run has ended
MAINTAIN_LEASES: list[dict[str, Any] | None] = []  # the gold lease object as each stand-in maintenance found it
BEFORE_ROW: dict[str, Callable[[], None]] = {}  # an action a case runs in a run's commit after its table writes and before its publish_runs row


def require(condition: bool, evidence: object = "") -> None:
    if not condition:
        raise AssertionError(evidence)


def option(arguments: Sequence[str | Path], name: str) -> str:
    values = [str(item) for item in arguments]
    return values[values.index(name) + 1]


def sha_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fail(module: str) -> None:
    raise StepError(f"{module} exited 1")


def contract(layer: str, mode: str = "real", feature_set: str = "") -> tuple[str, Any]:
    """The namespace of the mode and the publish contract of the layer, as the real publish modules read them."""
    from scripts.features import features_publish
    from scripts.lakehouse import gold_publish, silver_publish

    plan = {
        "silver": lambda: silver_publish.publish_plan(mode),
        "gold": gold_publish.load_plan,
        "features": lambda: features_publish.publish_plan(mode, feature_set=feature_set),
    }[layer]()
    return plan.namespaces[mode], plan


def shared_write(kind: str, **detail: Any) -> None:
    with (CATALOG[0] / "writes.log").open("a") as handle:
        handle.write(json.dumps({"kind": kind, **detail}, sort_keys=True) + "\n")


def writes() -> list[dict[str, Any]]:
    file = CATALOG[0] / "writes.log"
    return [json.loads(line) for line in file.read_text().splitlines()] if file.exists() else []


def model(name: str, default: Any) -> Any:
    file = CATALOG[0] / name
    return json.loads(file.read_text()) if file.exists() else default


def export_rows(index: int) -> dict[str, str]:
    return {f"k{number}": f"v{index}" for number in range(2 + index % 3)}


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


# Options a step never reads although the parser gives them a /workspace default: the pin step pins the input layer and touches no publish folder, and
# the four publish steps write their records into the publish folder, not to --record.
UNUSED_DEFAULTS = {("silver_publish", "pin"): {"publish_dir"}, ("silver_publish", "head"): {"publish_dir"}} | {
    (module, step): {"record"} for module in ("silver_publish", "gold_publish", "features_publish") for step in ("candidates", "reconcile", "backup", "commit")
}


def parser_options(module: str) -> dict[str, tuple[bool, str | None]]:
    """Each ``--option`` the module's parser declares: whether it is required and its default when that is a literal, a module constant that holds one or
    ``Path`` of either. The source is read, not imported, because the quality and Spark modules need packages that only their images carry."""
    tree = ast.parse((Path(__file__).resolve().parents[2] / (module.replace(".", "/") + ".py")).read_text())
    constants = {
        target.id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    options: dict[str, tuple[bool, str | None]] = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "add_argument" and node.args):
            continue
        names = [arg.value for arg in node.args if isinstance(arg, ast.Constant) and isinstance(arg.value, str) and arg.value.startswith("--")]
        keywords = {keyword.arg: keyword.value for keyword in node.keywords}
        default = keywords.get("default")
        if isinstance(default, ast.Call) and default.args:
            default = default.args[0]
        value = default.value if isinstance(default, ast.Constant) else constants.get(default.id) if isinstance(default, ast.Name) else None
        flag = keywords.get("required")
        required = isinstance(flag, ast.Constant) and flag.value is True
        for name in names:
            options[name] = (required, value if isinstance(value, str) else None)
    return options


def pins_table_map() -> Path:
    return Path(__file__).resolve().parents[2] / "config/lakehouse/bronze_tables.json"


def argument_contract(module: str, arguments: Sequence[str | Path]) -> None:
    """Check the driver's arguments against the module's own parser: every option must exist, every required one must be given, and no option that has a
    default under /workspace may be left to it, because the task's code folder is elsewhere and a default would read or write the wrong run."""
    options = parser_options(module)
    require(bool(options), f"{module} declares no parser options")
    given = [str(item) for item in arguments if str(item).startswith("--")]
    step = str(arguments[0]) if arguments else ""
    unused = UNUSED_DEFAULTS.get((module.rsplit(".", 1)[1], step), set())
    problems = [f"{name} is not an option of {module}" for name in given if name not in options]
    problems += [f"{name} is required by {module}" for name, (required, _) in options.items() if required and name not in given]
    problems += [
        f"{module} {step}: {name} is left at the default {default}"
        for name, (_, default) in options.items()
        if default and default.startswith("/workspace") and name not in given and name[2:].replace("-", "_") not in unused
    ]
    require(not problems, "; ".join(problems))


def memory_stat(text: str | bytes) -> None:
    """The fake cgroup file that the driver reads in place of /sys/fs/cgroup/memory.stat."""
    path = CATALOG[0] / "cgroup/sys/fs/cgroup/memory.stat"
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.chmod(0o600)
    path.write_bytes(text if isinstance(text, bytes) else text.encode())


def deny_memory_stat() -> None:
    """memory.stat stays in place and every read of it raises PermissionError until the next ``memory_stat``."""
    (CATALOG[0] / "cgroup/sys/fs/cgroup/memory.stat").chmod(0)


def suite_folders(arguments: Sequence[str | Path]) -> tuple[str, ...]:
    """The folders after ``--suites``, up to the next option."""
    values = [str(item) for item in arguments]
    names: list[str] = []
    for item in values[values.index("--suites") + 1 :]:
        if item.startswith("--"):
            break
        names.append(item)
    return tuple(names)


@functools.cache
def quality_module() -> Any:
    """The real ``silver_quality`` with a stand-in for Great Expectations, which only the quality image carries."""
    names = ("great_expectations", "great_expectations.expectations", "great_expectations.execution_engine")
    with mock.patch.dict(sys.modules, dict.fromkeys(names, mock.MagicMock())):
        return importlib.import_module("scripts.lakehouse.silver_quality")


def read_marker(database: Path) -> dict[str, str]:
    """The marker as the real quality module reads it, without the spill limits, which only a task derives."""
    with mock.patch.dict(os.environ, {"HAI_DUCKDB_TEMP_DIRECTORY": "", "HAI_DUCKDB_MAX_TEMP_BYTES": ""}):
        return dict(quality_module().read_marker(database))


def write_marker(connection: Any, environment: dict[str, str]) -> None:
    """The marker row of the real build: the provenance values the driver gave dbt, or ``unrecorded`` for each one a fixture build does not get."""
    names = {
        "git_revision": provenance.VARIABLE_REVISION,
        "run_id": provenance.VARIABLE_RUN_ID,
        "dbt_tree_sha256": provenance.VARIABLE_TREE,
        "bronze_pins_sha256": provenance.VARIABLE_PINS_SHA,
        "pins_json": provenance.VARIABLE_PINS_JSON,
    }
    columns = ", ".join(f"? as {column}" for column in names)
    values = [environment.get(name, "unrecorded") for name in names.values()]
    connection.execute(f"create or replace table {MARKER} as select 'invocation' as dbt_invocation_id, version() as duckdb_version, {columns}", values)


def standin(job: Job, module: str, arguments: Sequence[str | Path], environment: dict[str, str] | None = None) -> None:
    """One stand-in for every module the driver runs; the digest checks are the ones the real modules make."""
    argument_contract(module, arguments)
    folder = job.folder
    name = module.rsplit(".", 1)[1]
    step = str(arguments[0]) if arguments else ""
    if name == "pins":
        if step == "pin":
            tables = manifest_source.mapped_tables(pins_table_map())
            if "pin_tables" in DEFECTS:
                tables = tables[1:]
            snapshot = model("bronze_snapshot.json", "11")
            (folder / "pins.json").write_text(json.dumps({name: snapshot for name in tables}, sort_keys=True) + "\n")
        elif not (folder / "pins.json").is_file():
            fail(module)
    elif name in ("silver_publish", "features_input", "features_publish", "gold_publish") and step in (
        "pin",
        "read",
        "record",
        "candidates",
        "reconcile",
        "backup",
        "commit",
        "head",
        "carry",
    ):
        layer_step(job, module, name, step, arguments)
    elif name in ("silver_input",):
        if option(arguments, "--expected-pin-sha256") != sha_of(folder / "silver_pins.json"):
            fail(module)
        (folder / "silver_input").mkdir(exist_ok=True)
        (folder / "silver_input/manifest.json").write_text(json.dumps({"run_id": job.run}) + "\n")
    elif name in ("pipeline_build", "features_build"):
        build(job, module, arguments, environment or {})
    elif name in ("silver_quality", "gold_reconcile", "feature_validation"):
        if name == "feature_validation":
            validation_files(job, arguments)
        database = Path(option(arguments, "--database"))
        QUALITY_CALLS.append((name, job.layer, suite_folders(arguments)))
        for entry in MEMORY_SCRIPT:
            if entry == DENIED:
                deny_memory_stat()
            else:
                memory_stat(entry if isinstance(entry, bytes | str) else f"anon {entry[0]}\nfile {entry[1]}\n")
            time.sleep(0.15)
        for raw in MEMORY_LAST:
            memory_stat(raw)
        if "quality_crash" in DEFECTS:
            fail(module)
        counts = {"pass": 3, "warn": 1 if "quality_warn" in DEFECTS else 0, "fail": 0}
        result: dict[str, Any] = {"counts": counts, "build_file_sha256": sha_of(database)}
        if name == "gold_reconcile":
            result["reconciliation"] = {"facts": 2, "facts_in_contract": 2, "problems": {}}
        elif name == "silver_quality":
            result["marker"] = read_marker(database)
        Path(option(arguments, "--output")).write_text(json.dumps(result) + "\n")
    elif name.endswith("_export"):
        export(job, module, arguments)
    elif name == "publish_plan":
        plan_state(job, arguments)
    elif name == "feast_job":
        if "feast_fails" in DEFECTS:
            fail(module)
        shared_write("feast", step=step, run=job.run)
        record: dict[str, Any] = {"step": step, "run_id": job.run}
        if step == "apply":
            publication = {
                "run_id": FEAST_PUBLICATION.get(job.run, job.run),
                "tables": 47,
                "snapshot_set_sha256": "a" * 64,
                "committed_at": FEAST_COMMITTED_AT.get(job.run, "2026-10-30T03:15:00+00:00"),
            }
            record |= {"schema": 1, "mode": job.mode, "publication": publication}
        elif not job.feature_set:
            publication = {"run_id": job.run, "snapshot_set_sha256": "a" * 64, **FEAST_LOAD_PUBLICATION.get(job.run, {})}
            record |= {"schema": 1, "mode": job.mode, "publication": publication, "feature_schema_sha256": "c" * 64}
        (folder / f"feast_{step}.json").write_text(json.dumps(record) + "\n")
    elif name == "online_release":
        if "release_fails" in DEFECTS:
            fail(module)
        shared_write(
            "release", model=option(arguments, "--model"), features_run=option(arguments, "--features-run"), mode=option(arguments, "--mode"), run=job.run
        )
    elif name == "online_reload":
        if "reload_fails" in DEFECTS:
            fail(module)
        shared_write("reload", model=option(arguments, "--model"), launch_run=option(arguments, "--run"), mode=option(arguments, "--mode"), run=job.run)
    elif name == "gold_maintenance":
        maintain_step(job, arguments)
    else:
        raise AssertionError(f"no stand-in for {module}")


def validation_files(job: Job, arguments: Sequence[str | Path]) -> None:
    """The features validation reads the feature schema and the publish contract. The module runs in the task's code folder, which is ``<work>/code`` on
    the task and not ``/workspace``, so each file must be given and must resolve to that file of the unpacked code."""
    for name, relative in (("--schema", "data_contracts/features/feature_schema.json"), ("--contract", "data_contracts/lakehouse/features_publish.json")):
        require(name in map(str, arguments), f"the features validation is not given {name}, so it reads a default outside the task's code folder")
        given = job.code / option(arguments, name)
        require(given.is_file() and given.resolve() == (job.code / relative).resolve(), f"{name} {option(arguments, name)} is not {relative} of the code")


def profile_database(job: Job) -> None:
    """Every DuckDB output of the tracked dbt profiles writes under /workspace/out. On the task that folder is the shared volume, so the database path of the
    profile must resolve to the staging file of this run, which validation and the sealed copy read. The outputs that merge another one share its path."""
    text = (Path(__file__).resolve().parents[2] / "dbt/profiles.yml").read_text()
    paths: dict[str, str] = {}
    output = ""
    for line in text.splitlines():
        if match := re.match(r"^    (\w+):", line):
            output = match.group(1)
        elif match := re.match(r"^      path: (/workspace/\S+)\s*$", line):
            paths[output] = match.group(1)
    require(bool(paths), "no profile output keeps its database under /workspace")
    for name, path in paths.items():
        here = job.code.parent / Path(path).relative_to("/workspace")
        require(here.resolve() == (job.folder / "staging.duckdb").resolve(), f"profile {name} writes {path}, which is not this run's staging database")


def features_source_root(project: Path) -> None:
    """The features builder takes the parent of ``--project`` as the repository root and reads its contracts from there."""
    from scripts.features import features_build

    for relative in (features_build.CONTRACT, features_build.GOLD_PLAN):
        require((project.parent / relative).is_file(), f"the source root {project.parent} has no {relative}")


def build(job: Job, module: str, arguments: Sequence[str | Path], environment: dict[str, str]) -> None:
    from scripts.lakehouse import provenance

    folder = job.folder
    source = provenance.tree_digest(folder / "snapshot")
    expected_input = sha_of(folder / job.pin_name)
    if option(arguments, "--source-sha256") != source or option(arguments, "--input-sha256") != expected_input:
        fail(module)
    if job.layer != "silver":
        extract = folder / job.input_name / "manifest.json"
        if option(arguments, "--extract-sha256") != sha_of(extract):
            fail(module)
    if job.layer == "silver" and job.mode == "real" and (environment or {}).get(provenance.VARIABLE_REQUIRED) != "1":
        fail(module)
    if ("--suites" in arguments) != (job.layer == "gold") or (job.layer == "gold" and option(arguments, "--suites") != "data_contracts/great_expectations"):
        fail(module)  # only the gold build checks its silver inputs against the quality suites
    profile_database(job)
    if module.endswith("features_build"):
        features_source_root(Path(option(arguments, "--project")))
    connection = duckdb.connect(str(folder / "staging.duckdb"))
    connection.execute("create or replace table t as select 1 as x")
    if job.layer == "silver":
        write_marker(connection, environment)
    connection.close()
    if module.endswith("features_build"):  # the real builder leaves its bulk working copies of gold and the dbt project here
        (folder / "features_work").mkdir(exist_ok=True)
        (folder / "features_work/full.duckdb").write_text("bulk\n")
    receipt = {"run_id": job.run, "layer": job.layer, "mode": job.mode, "source_sha256": source, "input_sha256": expected_input}
    (folder / "build_receipt.json").write_text(json.dumps(receipt) + "\n")
    # The features build writes its dbt artifacts and its scratch databases under features_work, as scripts/features/features_build.py does.
    target = folder / ("features_work/build/target" if module.endswith("features_build") else "target")
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text('{"metadata": {"project_name": "stand_in"}}\n')
    (target / "run_results.json").write_text('{"results": []}\n')
    if module.endswith("features_build"):
        for name in SCRATCH_DATABASES:
            (folder / "features_work" / name).write_text("scratch database with imported gold rows\n")


def export(job: Job, module: str, arguments: Sequence[str | Path]) -> None:
    sealed, expected = Path(option(arguments, "--sealed")), option(arguments, "--sealed-sha256")
    actual = sha_of(sealed)
    publish = Path(option(arguments, "--publish-dir"))
    export_dir = publish / "export"
    export_dir.mkdir(exist_ok=True)
    tables = {}
    names = sorted(contract(job.layer, job.mode, job.feature_set)[1].tables) + (["outside_table"] if "foreign_table" in DEFECTS else [])
    for index, table in enumerate(names):
        rows = export_rows(index)
        (export_dir / f"{table}.json").write_text(json.dumps(rows))
        tables[table] = {"file": f"{table}.json", "rows": len(rows), "columns": [["key", "string"], ["value", "string"]], "merge_key": ["key"]}
    manifest = {"run_id": job.run, "sealed_sha256": expected, "in_container_sha256": actual, "tables": tables}
    (export_dir / "manifest.json").write_text(json.dumps(manifest, sort_keys=True) + "\n")
    result = {"run_id": job.run, "expected_sha256": expected, "in_container_sha256": actual, "exported": actual == expected}
    result["manifest_sha256"] = sha_of(export_dir / "manifest.json")
    (publish / "consumer_result.json").write_text(json.dumps(result) + "\n")
    if actual != expected:
        fail(module)


class FingerprintSpark:
    """Answers the publisher's fingerprint query the way Spark does: the row count and the decimal string of the sum of 64-bit hashes cast to DECIMAL(38, 0)."""

    def __init__(self, rows: dict[str, str]) -> None:
        self.rows = rows

    def sql(self, text: str) -> SimpleNamespace:
        require("xxhash64" in text and "DECIMAL(38, 0)" in text and "AS STRING" in text, text)
        hashes = (int.from_bytes(hashlib.sha256(f"{key}={value}".encode()).digest()[:8], "big", signed=True) for key, value in self.rows.items())
        return SimpleNamespace(collect=lambda: [(len(self.rows), str(sum(hashes) - 3 * 10**18))])


def publisher_fingerprint(rows: dict[str, str], columns: Sequence[Sequence[str]]) -> str:
    """The fingerprint the real publisher function computes, from a stand-in Spark that returns the publisher's own output format."""
    from scripts.lakehouse import gold_publish

    context: Any = SimpleNamespace(spark=FingerprintSpark(rows))  # the function reads only the Spark session of its context
    return gold_publish.fingerprint(context, columns, "export_view")[1]


def layer_step(job: Job, module: str, name: str, step: str, arguments: Sequence[str | Path]) -> None:
    folder = job.folder
    publish = folder / "publish"
    runs = model("publish_runs.json", [])
    if step == "pin":
        source = option(arguments, "--source-run") if "--source-run" in [str(item) for item in arguments] else ""
        if source and not any(row["run_id"] == source for row in runs):
            fail(module)
        if job.model_set:
            require(source == BASE_RUN and any(row["run_id"] == source for row in runs), f"a model set pins the committed base run: {source}")
        elif job.layer == "features":
            # The chain rule of features_input: the AWS features job pins only the newest committed gold run.
            if "--newest-only" not in [str(item) for item in arguments]:
                raise StepError("the features pin of the chain must pass --newest-only")
            newest = [row["run_id"] for row in runs if row["layer"] == "gold"][-1:]
            if newest != [source]:
                raise StepError(f"gold run {source} is not the newest committed gold run ({''.join(newest) or 'none'})")
        target = Path(option(arguments, "--record")) if "--record" in [str(item) for item in arguments] else folder / "gold_pins.json"
        pinned = features_input.base_tables() if job.model_set else sorted(contract("silver" if job.layer == "gold" else "gold", job.mode)[1].tables)
        if "pin_tables" in DEFECTS:
            pinned = pinned[1:]
        if "pin_source" in DEFECTS:
            source = "silver_deadbeef"
        record: dict[str, Any] = {"source_run_id": source, "snapshot_set": {name: 1 for name in pinned}}
        if job.model_set:
            record["base_row_sha256"] = feature_sets.base_row_digest(next(row for row in runs if row["run_id"] == source))
        target.write_text(json.dumps(record) + "\n")
    elif step == "read":
        if option(arguments, "--expected-pin-sha256") != sha_of(folder / job.pin_name):
            fail(module)
        (folder / job.input_name).mkdir(exist_ok=True)
        (folder / job.input_name / "manifest.json").write_text(json.dumps({"run_id": job.run}) + "\n")
    elif step == "record":
        PUBLISH_CALLS.append((job.run, step))
        Path(option(arguments, "--record")).write_text(json.dumps(record_document(job)) + "\n")
    elif step == "head":
        head_step(job, arguments)
    elif step == "carry":
        PUBLISH_CALLS.append((job.run, step))
        carry_step(job, module, arguments)
    else:
        PUBLISH_CALLS.append((job.run, step))
        publish_step(job, module, step, arguments, publish)
    if (job.run, step) in AFTER_STEP:
        AFTER_STEP.pop((job.run, step))()


def silver_rows() -> list[dict[str, Any]]:
    return [row for row in model("publish_runs.json", []) if row["layer"] == "silver"]


def record_document(job: Job) -> dict[str, Any]:
    """The record step's file: for silver the five keys of ``silver_publish.record_committed``, from the run's row in the stand-in catalog."""
    if job.layer != "silver":
        return {"run_id": job.run}
    row = next(row for row in silver_rows() if row["run_id"] == job.run)
    return {"schema": 1, "run_id": job.run, "mode": job.mode, "namespace": contract("silver", job.mode)[0], "snapshot_set": row["snapshot_set"]}


def silver_heads(namespace: str) -> dict[str, int | None]:
    heads = model("main_heads.json", {})
    return {name: heads.get(f"{namespace}.{name}") for name in sorted(contract("silver")[1].tables)}


def head_step(job: Job, arguments: Sequence[str | Path]) -> None:
    """Stand-in of ``silver_publish head``, read-only: the newest silver row and the tables whose main head is not its snapshot (``silver_carry.moved``)."""
    namespace = contract("silver", job.mode)[0]
    rows = silver_rows()
    record: dict[str, Any] = {"schema": 1, "mode": job.mode, "namespace": namespace, "run_id": None, "snapshot_set": None, "moved": []}
    if rows:
        record |= {
            "run_id": rows[-1]["run_id"],
            "snapshot_set": rows[-1]["snapshot_set"],
            "moved": silver_carry.moved(rows[-1]["snapshot_set"], silver_heads(namespace)),
        }
    Path(option(arguments, "--record")).write_text(json.dumps(record) + "\n")


def carry_step(job: Job, module: str, arguments: Sequence[str | Path]) -> None:
    """Stand-in of ``silver_publish carry`` (``scripts/lakehouse/run_silver_carry_cases.py`` proves the real step): the run must be carried, the newest
    row must be the source with the carried set and every main head must be that set's snapshot before anything is written; then the backup, one row, the
    recovery snapshot, ``commit.json`` and ``silver_snapshot.json``. A repeat adds no row."""
    namespace, plan = contract("silver", job.mode)
    require(option(arguments, "--carry") == str(job.folder / silver_carry.RECORD), "the carry step is given the run's carry record")
    require(option(arguments, "--record") == str(job.folder / "silver_snapshot.json"), "the carry step writes the run's silver_snapshot.json")
    found = silver_carry.shape(job.folder, job.run, namespace)
    if not isinstance(found, silver_carry.Carried):
        raise StepError(f"{module} exited 1: the run is not carried")
    snapshot_set = dict(found.snapshot_set)
    rows = silver_rows()
    publish = job.publish_folder
    publish.mkdir(exist_ok=True)
    if not any(row["run_id"] == job.run for row in rows):
        if not rows or rows[-1]["run_id"] != found.source_run or rows[-1]["snapshot_set"] != snapshot_set:
            fail(module)
        if silver_carry.moved(snapshot_set, silver_heads(namespace)):
            fail(module)
        shared_write("backup", layer="silver", run=job.run)
        data = json.dumps({"run_id": job.run, "tables": sorted(snapshot_set)}).encode()
        name = f"backup_{job.run}"
        STORED[f"{plan.backup_prefix}{name}"] = data
        bucket_write(f"{plan.backup_prefix}{name}")
        record = {"run_id": job.run, "read_back": True, "carry_sha256": sha_of(job.folder / silver_carry.RECORD), "name": name}
        (publish / "backup.json").write_text(json.dumps(record | {"backup_sha256": hashlib.sha256(data).hexdigest()}, sort_keys=True) + "\n")
        (CATALOG[0] / "publish_runs.json").write_text(
            json.dumps([*model("publish_runs.json", []), {"layer": "silver", "run_id": job.run, "snapshot_set": snapshot_set}])
        )
        shared_write("publish_runs", layer="silver", run=job.run)
        bucket_write(f"lakehouse/{namespace}/publish_runs/data/{job.run}.parquet")
    document = {"schema": 2, "kind": "committed", "run_id": job.run, "namespace": namespace, "snapshot_set": snapshot_set}
    document["tables"] = {name: {"main_snapshot_id": value} for name, value in snapshot_set.items()}
    key = f"{plan.backup_prefix}catalog_committed_{job.run}.json"
    STORED[key] = json.dumps(document, sort_keys=True).encode()
    receipt = {"run_id": job.run, "backup_sha256": sha_of(publish / "backup.json"), "snapshot_set": snapshot_set, "state": "committed"}
    (publish / "commit.json").write_text(json.dumps(receipt, sort_keys=True) + "\n")
    Path(option(arguments, "--record")).write_text(json.dumps(record_document(job)) + "\n")


def maintain_step(job: Job, arguments: Sequence[str | Path]) -> None:
    """Stand-in for gold maintenance: the chain rule, this run, its own publish folder, and one shared write."""
    require(job.layer == "gold", "only gold runs maintenance")
    require(option(arguments, "--protection") == "chain" and "--protected" not in [str(item) for item in arguments], arguments)
    require(option(arguments, "--run") == job.run and option(arguments, "--publish-dir") == str(job.publish_folder), arguments)
    MAINTAIN_LEASES.append(lease_document("gold"))
    shared_write("maintenance", run=job.run, mode=option(arguments, "--mode"))


def publish_step(job: Job, module: str, step: str, arguments: Sequence[str | Path], publish: Path) -> None:
    result_file = publish / "consumer_result.json"
    if (
        option(arguments, "--accepted-result-sha256") != sha_of(result_file)
        or option(arguments, "--sealed-sha256") != read_json(result_file)["in_container_sha256"]
    ):
        fail(module)
    if step == "backup" and job.mode == "real" and read_json(layer_run.BUCKET_FILE) != {"data_bucket_name": BUCKET}:
        fail(module)
    namespace, plan = contract(job.layer, job.mode, job.feature_set)
    manifest = read_json(publish / "export/manifest.json")
    if job.model_set and step in ("candidates", "commit"):
        pin = Path(option(arguments, "--base-pin")) if "--base-pin" in [str(item) for item in arguments] else None
        try:
            document = features_publish.base_pin_of(pin, job.feature_set)
            feature_sets.check_base_row(model("publish_runs.json", []), document or {})
        except features_publish.PublishError as error:
            raise StepError(f"{module} exited 1: {error}") from error
    if step == "candidates":
        if set(manifest["tables"]) != set(plan.tables):
            fail(module)
        shared_write("branch", layer=job.layer, run=job.run)
        earlier = [row for row in silver_rows() if row["run_id"] != job.run] if job.layer == "silver" else []
        first = 100 + 1000 * len(earlier)  # each silver run writes new snapshot IDs, and a rerun of a run the same ones
        snapshots = {name: first + index for index, name in enumerate(sorted(plan.tables))}
        record = {
            "run_id": job.run,
            "complete": True,
            "export_manifest_sha256": sha_of(publish / "export/manifest.json"),
            "sealed_sha256": option(arguments, "--sealed-sha256"),
        }
        record["tables"] = {name: {"candidate_snapshot_id": snapshot, "base_snapshot_id": None} for name, snapshot in snapshots.items()}
        (publish / "candidates.json").write_text(json.dumps(record, sort_keys=True) + "\n")
    elif step == "reconcile":
        candidates = read_json(publish / "candidates.json")
        tables = {}
        for name, item in manifest["tables"].items():
            rows = item["rows"] + (1 if "reconcile_rows" in DEFECTS else 0)
            fingerprint = publisher_fingerprint(read_json(publish / "export" / item["file"]), item["columns"])
            entry = {
                "candidate_snapshot_id": candidates["tables"][name]["candidate_snapshot_id"],
                "rows": rows,
                "export_rows": item["rows"],
                "manifest_rows": item["rows"],
            }
            other = publisher_fingerprint({"extra": "row"}, item["columns"])
            entry |= {"fingerprint": fingerprint if "reconcile_fingerprint" not in DEFECTS else other, "export_fingerprint": fingerprint}
            entry["equal"] = True
            tables[name] = entry
        record = {"run_id": job.run, "candidates_sha256": sha_of(publish / "candidates.json"), "tables": tables, "pass": True}
        (publish / "reconcile.json").write_text(json.dumps(record, sort_keys=True) + "\n")
    elif step == "backup":
        shared_write("backup", layer=job.layer, run=job.run)
        data = json.dumps({"run_id": job.run, "tables": sorted(manifest["tables"])}).encode()
        name = f"backup_{job.run}"
        STORED[f"{plan.backup_prefix}{name}"] = data + (b" altered" if "backup_object" in DEFECTS else b"")
        bucket_write(f"{plan.backup_prefix}{name}")
        record = {
            "run_id": job.run,
            "read_back": True,
            "reconcile_sha256": sha_of(publish / "reconcile.json"),
            "name": name,
            "backup_sha256": hashlib.sha256(data).hexdigest(),
        }
        (publish / "backup.json").write_text(json.dumps(record, sort_keys=True) + "\n")
    elif step == "commit":
        commit(job, publish, namespace)


def commit(job: Job, publish: Path, namespace: str) -> None:
    candidates = read_json(publish / "candidates.json")
    snapshot_set = {name: item["candidate_snapshot_id"] for name, item in sorted(candidates["tables"].items())}
    if "commit_snapshots" in DEFECTS:
        snapshot_set[sorted(snapshot_set)[0]] += 1
    runs = model("publish_runs.json", [])
    tables = model("tables.json", {})
    committed = any(row["run_id"] == job.run for row in runs)
    export_dir = publish / "export"
    for name, item in sorted(read_json(export_dir / "manifest.json")["tables"].items()):
        wanted = read_json(export_dir / item["file"])
        current = tables.get(f"{namespace}.{name}")
        action = "create" if current is None else ("unchanged" if current == wanted else "change")
        if not committed:
            tables[f"{namespace}.{name}"] = wanted
            shared_write("table", table=f"{namespace}.{name}", action=action)
            bucket_write(f"lakehouse/{namespace}/{name}/data/{job.run}.parquet")
    (CATALOG[0] / "tables.json").write_text(json.dumps(tables, sort_keys=True))
    if job.run in BEFORE_ROW:
        BEFORE_ROW.pop(job.run)()
    if not committed:
        runs = model("publish_runs.json", [])
        row: dict[str, Any] = {"layer": job.layer, "run_id": job.run}
        if job.layer == "silver":
            row["snapshot_set"] = snapshot_set
            heads = model("main_heads.json", {}) | {f"{namespace}.{name}": value for name, value in snapshot_set.items()}
            (CATALOG[0] / "main_heads.json").write_text(json.dumps(heads))
        (CATALOG[0] / "publish_runs.json").write_text(json.dumps([*runs, row]))
        shared_write("publish_runs", layer=job.layer, run=job.run)
        bucket_write(f"lakehouse/{namespace}/publish_runs/data/{job.run}.parquet")
    if "committed_snapshot_missing" not in DEFECTS:
        wanted = {name: value + (1 if "committed_snapshot_set" in DEFECTS else 0) for name, value in snapshot_set.items()}
        document = {
            "schema": 2,
            "kind": "committed",
            "run_id": job.run,
            "namespace": namespace,
            "snapshot_set": wanted,
            "tables": {name: {"main_snapshot_id": value} for name, value in wanted.items()},
        }
        key = f"{plan_backup_prefix(job)}catalog_committed_{job.run}.json"
        STORED[key] = json.dumps(document, sort_keys=True).encode() + (b" altered" if "committed_snapshot_object" in DEFECTS else b"")
        shared_write("committed_snapshot", layer=job.layer, run=job.run)
        bucket_write(key)
    receipt = {"run_id": job.run, "backup_sha256": sha_of(publish / "backup.json"), "snapshot_set": snapshot_set, "state": "committed"}
    (publish / "commit.json").write_text(json.dumps(receipt, sort_keys=True) + "\n")
    mirror = {"run_id": job.run, "status": "ok", "tables": dict.fromkeys(snapshot_set, "updated")}
    (publish / "mirror.json").write_text(json.dumps(mirror, sort_keys=True) + "\n")


def plan_backup_prefix(job: Job) -> str:
    """The backup prefix of the job's publish contract, which the stand-in commit step writes its recovery snapshot under."""
    return str(contract(job.layer, job.mode, job.feature_set)[1].backup_prefix)


def plan_state(job: Job, arguments: Sequence[str | Path]) -> None:
    """Stand-in for the read-only catalog module: it reads the model and the export and writes nothing to the catalog."""
    if "plan_unreadable" in DEFECTS:
        fail("scripts.lakehouse.publish_plan")
    namespace, plan = contract(job.layer, job.mode, job.feature_set)
    tables_now = model("tables.json", {})
    runs = model("publish_runs.json", [])
    tables: dict[str, Any] = {}
    publish = job.folder / "publish"
    manifest = read_json(publish / "export/manifest.json")
    for name, item in manifest["tables"].items():
        wanted = read_json(publish / "export" / item["file"])
        current = tables_now.get(f"{namespace}.{name}")
        if current is None:
            tables[name] = {"exists": False}
        else:
            tables[name] = {
                "exists": True,
                "rows_now": len(current),
                "same": current == wanted,
                "added": len(wanted.keys() - current.keys()),
                "removed": len(current.keys() - wanted.keys()),
            }
    state = {"namespace_exists": True, "tables": tables}
    state["runs_table"] = {"exists": True, "rows_now": len(runs), "run_committed": any(row["run_id"] == job.run for row in runs)}
    Path(option(arguments, "--output")).write_text(json.dumps(state, sort_keys=True) + "\n")


INPUT_VERSIONS: list[dict[str, Any]] = []  # the object versions of the input layers in the stand-in bucket
LIST_PAGE = 2  # versions per page of the stand-in listing, small so that every listing paginates


def reset_input_versions() -> None:
    features = [*sorted(features_publish.publish_plan("real").tables), "publish_runs"]
    INPUT_VERSIONS[:] = [
        {"Key": f"lakehouse/{layer}/{table}/data/{number}.parquet", "VersionId": f"v{number}", "ETag": f'"{layer}{table}{number}"', "Size": 100 + number}
        for layer, tables in (("bronze", ("a", "b")), ("silver", ("a", "b")), ("gold", ("a", "b")), ("features", features))
        for table in tables
        for number in (1, 2)
    ]


def bucket_write(key: str) -> None:
    """A stand-in publish step writes an object to the bucket: a new version of the key, which every later listing of its prefix holds."""
    INPUT_VERSIONS.append({"Key": key, "VersionId": f"w{len(INPUT_VERSIONS)}", "ETag": f'"{key}"', "Size": 1})


STATE: dict[str, bytes] = {}  # the run state objects the driver writes at pin
SCRATCH_DATABASES = ("full.duckdb", "shell.duckdb", "features.duckdb")  # the features build's scratch databases, which never leave the task
DBT_COPIES: dict[str, bytes] = {}  # the write-once dbt copies of each layer run under metadata/dbt/<layer>/<run>/
STORED: dict[str, bytes] = {}  # the bucket objects the stand-in publish steps write: the catalog backups
UPLOADED: dict[str, bytes] = {}  # the run folder files the upload phase put, which a later silver run reads back
SLOW_UPLOAD = [0.0]  # seconds the stand-in bucket takes for each upload
STAGED_VERSION = ["1"]  # the object version of the staged code files; a case changes it to model an input replaced during the run


class FakeS3:
    """The data bucket. Its policy denies a write that does not name the data key, so a write without the key fails the case."""

    def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any]) -> None:
        require(bucket == BUCKET, bucket)
        require(ExtraArgs == data_key.upload_extra_args(KEY_ENVIRONMENT), f"an upload does not name the data key: {key}")
        time.sleep(SLOW_UPLOAD[0])
        UPLOADS.append((bucket, key))
        UPLOADED[key] = Path(filename).read_bytes()
        shared_write("upload", key=key)

    class ClientError(Exception):
        def __init__(self, code: str) -> None:
            super().__init__(code)
            self.response = {"Error": {"Code": code}}

    exceptions = SimpleNamespace()

    def put_object(self, Bucket: str, Key: str, Body: bytes | str, IfNoneMatch: str = "", **conditions: Any) -> dict[str, Any]:
        named = {name: conditions.pop(name, None) for name in data_key.put_arguments(KEY_ENVIRONMENT)}
        require(named == data_key.put_arguments(KEY_ENVIRONMENT), f"a put does not name the data key: {Key}")
        if Key.startswith(LEASE_PREFIX):
            require(Bucket == BUCKET, Bucket)
            return LOCKS[0].put_object(Key=Key, Body=Body, **({"IfNoneMatch": IfNoneMatch} if IfNoneMatch else {}), **conditions)
        require(not conditions, f"only a lease object is written with a version condition: {Key}")
        if Key.startswith("metadata/dbt/"):
            require(Bucket == BUCKET and IfNoneMatch == "*" and len(Key.split("/")) == 5, f"a dbt copy is a write-once put of one layer run: {Key}")
            if Key in DBT_COPIES:
                raise BotoClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")  # what S3 answers a write-once put of a stored key
            DBT_COPIES[Key] = Body.encode() if isinstance(Body, str) else Body
            shared_write("dbt_copy", key=Key)
            return {}
        require(Bucket == BUCKET and Key.startswith("lakehouse/layer_runs/"), (Bucket, Key))
        if IfNoneMatch == "*" and Key in STATE:
            raise self.ClientError("PreconditionFailed")
        STATE[Key] = Body.encode() if isinstance(Body, str) else Body
        if Key.endswith(("/feast_apply.json", "/feast_materialize.json")):
            UPLOADS.append((Bucket, Key))
            shared_write("upload", key=Key)
        return {}

    def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        require(
            Bucket == BUCKET and Key.startswith(f"lakehouse/run_stage/{CODE_RUN_EXPECTED[0]}/inputs/"), f"the staged code is read from another prefix: {Key}"
        )
        return {"VersionId": STAGED_VERSION[0], "ETag": f'"{Key.rsplit("/", 1)[1]}"', "ContentLength": 64}

    def list_object_versions(self, Bucket: str, Prefix: str, KeyMarker: str = "", VersionIdMarker: str = "") -> dict[str, Any]:
        require(Bucket == BUCKET, Bucket)
        ordered = sorted((item for item in INPUT_VERSIONS if item["Key"].startswith(Prefix)), key=lambda item: (item["Key"], item["VersionId"]))
        after = [item for item in ordered if (item["Key"], item["VersionId"]) > (KeyMarker, VersionIdMarker)]
        page = after[:LIST_PAGE]
        found = {
            "Versions": [item for item in page if not item.get("DeleteMarker")],
            "DeleteMarkers": [item for item in page if item.get("DeleteMarker")],
            "IsTruncated": len(after) > len(page),
        }
        if found["IsTruncated"]:
            found |= {"NextKeyMarker": page[-1]["Key"], "NextVersionIdMarker": page[-1]["VersionId"]}
        return found

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if Key.startswith(LEASE_PREFIX):
            require(Bucket == BUCKET, Bucket)
            return LOCKS[0].get_object(Key=Key)
        if Key in DBT_COPIES:
            return {"Body": io.BytesIO(DBT_COPIES[Key])}
        if Key in STATE:
            return {"Body": io.BytesIO(STATE[Key])}
        if Key in UPLOADED:
            return {"Body": io.BytesIO(UPLOADED[Key])}
        if Key.startswith("metadata/dbt/"):
            raise BotoClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        if Key.startswith("lakehouse/layer_runs/"):
            raise self.ClientError("NoSuchKey")
        require(Bucket == BUCKET and Key in STORED, (Bucket, Key))
        return {"Body": io.BytesIO(STORED[Key])}


def commit_repository(folder: Path) -> Path:
    """A throwaway Git repository with the files the layer tasks read from their code: the dbt project and its package lock, and the contracts."""
    source = folder / "src"
    (source / "dbt").mkdir(parents=True)
    (source / "dbt/dbt_project.yml").write_text("name: hai\n")
    (source / "dbt/package-lock.yml").write_text("packages:\n  - name: dbt_utils\n    package: dbt-labs/dbt_utils\n    version: 1.4.1\nsha1_hash: x\n")
    repository = Path(__file__).resolve().parents[2]
    for relative in (
        *manifest_source.FILES,
        "data_contracts/features/feature_schema.json",
    ):
        (source / relative).parent.mkdir(parents=True, exist_ok=True)
        (source / relative).write_bytes((repository / relative).read_bytes())
    identity = ["-c", "user.name=E2E", "-c", "user.email=e2e@example.invalid"]
    fixed_time = {"GIT_AUTHOR_DATE": "2026-10-30T12:00:00Z", "GIT_COMMITTER_DATE": "2026-10-30T12:00:00Z"}  # the same commit ID and times on every build
    for arguments in (["init", "-q"], ["add", "-A"], [*identity, "commit", "-q", "-m", "e2e"]):
        done = run_command("git", arguments, cwd=source, env={**os.environ, **fixed_time}, timeout=60)
        require(done.returncode == 0, done.stderr)
    return source


def plain_git_archive(folder: Path) -> tuple[Path, str]:
    """What ``git archive`` alone makes: no installed dbt packages, so no archive that the layer pin can use."""
    source = commit_repository(folder)
    path = folder / "plain.tar.gz"
    done = run_command("git", ["archive", "--format=tar.gz", f"--output={path}", "HEAD"], cwd=source, timeout=60)
    require(done.returncode == 0, done.stderr)
    return path, sha_of(path)


def archive(folder: Path) -> tuple[Path, str]:
    """The artifact of the real builder: the commit's Git archive plus the installed dbt packages, with the commit ID in the pax global header."""
    source = commit_repository(folder)
    packages = folder / "installed_packages"
    (packages / "dbt_utils").mkdir(parents=True)
    (packages / "dbt_utils/dbt_project.yml").write_text("name: dbt_utils\n")
    git_tar = folder / "git.tar"
    done = run_command("git", ["archive", "--format=tar", f"--output={git_tar}", "HEAD"], cwd=source, timeout=60)
    require(done.returncode == 0, done.stderr)
    path = folder / "code.tar.gz"
    code_archive.compose(git_tar, packages, path)
    code_archive.check(path, expected=sha_of(path))
    return path, sha_of(path)


class Case:
    """One workspace: its own catalog model, code archive and work folder."""

    def __init__(self, root: Path) -> None:
        self.root = root
        CATALOG[:] = [root / "catalog"]
        CATALOG[0].mkdir()
        UPLOADS.clear()
        QUALITY_CALLS.clear()
        MEMORY_SCRIPT.clear()
        MEMORY_LAST.clear()
        DEFECTS.clear()
        FEAST_PUBLICATION.clear()
        FEAST_LOAD_PUBLICATION.clear()
        FEAST_COMMITTED_AT.clear()
        STORED.clear()
        UPLOADED.clear()
        STATE.clear()
        DBT_COPIES.clear()
        LOCKS[:] = [catalog_setup_stand_in.FakeS3()]
        PUBLISH_CALLS.clear()
        AFTER_STEP.clear()
        BEFORE_ROW.clear()
        MAINTAIN_LEASES.clear()
        reset_input_versions()
        CODE_RUN_EXPECTED[0] = CODE_RUN
        STAGED_VERSION[0] = "1"
        SLOW_UPLOAD[0] = 0.0
        self.archive, self.digest = archive(root)
        self.out = ""
        self.err = ""

    def work(self, layer: str, label: str = "w") -> Path:
        path = self.root / f"{label}_{layer}"
        path.mkdir(exist_ok=True)
        if not (path / "code.tar.gz").exists():
            (path / "code.tar.gz").write_bytes(self.archive.read_bytes())
        return path

    def phase(
        self,
        layer: str,
        phase: str,
        *,
        label: str = "w",
        digest: str | None = None,
        extra: Sequence[str] = (),
        environment: dict[str, str] | None = None,
        run: str = "",
    ) -> int:
        work = self.work(layer, label)
        arguments = [
            phase,
            "--layer",
            layer,
            "--run",
            run or CHAIN[layer],
            "--work",
            str(work),
            "--code-sha256",
            digest or self.digest,
            "--code-run-id",
            CODE_RUN,
            "--bucket",
            BUCKET,
            *extra,
        ]
        if INPUT_OF[layer] and "--input-run" not in extra:
            arguments += ["--input-run", INPUT_OF[layer] or ""]
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = layer_run.main(arguments)
            except SystemExit as stop:
                code = int(stop.code or 0)
        self.out += out.getvalue()
        self.err += err.getvalue()
        return code

    def set_phase(self, feature_set: str, phase: str) -> int:
        """One phase of a model set run: its own run ID and work folder, the committed base run as its input."""
        extra = ["--feature-set", feature_set, "--input-run", BASE_RUN]
        return self.phase("features", phase, label=feature_set, run=SET_RUNS[feature_set], extra=extra)

    def chain(self, layer: str, *, label: str = "w", extra: Sequence[str] = ()) -> list[int]:
        codes = []
        for phase in layer_run.PHASES[layer]:
            codes.append(self.phase(layer, phase, label=label, extra=extra))
            if codes[-1]:
                break
        return codes


@contextlib.contextmanager
def patched(root: Path) -> Iterator[Case]:
    FakeS3.exceptions.ClientError = FakeS3.ClientError
    with (
        mock.patch.object(layer_run, "run_module", standin),
        mock.patch.object(layer_run, "CGROUP_ROOT", root / "catalog/cgroup", create=True),
        mock.patch.object(layer_run, "MEMORY_SAMPLE_SECONDS", 0.03, create=True),
        mock.patch.object(layer_run, "BUCKET_FILE", root / "deployment.auto.tfvars.json"),
        mock.patch.object(layer_run, "s3_client", lambda: FakeS3()),
        mock.patch.dict(os.environ, {"LAYER_DRY_RUN": "", "INPUT_RUN_ID": "", **KEY_ENVIRONMENT}),
    ):
        yield Case(root)


def kinds() -> list[str]:
    return [item["kind"] for item in writes()]


def case_silver_chain(case: Case) -> None:
    codes = case.chain("silver")
    require(codes == [0] * len(layer_run.PHASES["silver"]), (codes, case.err))
    require(len(model("publish_runs.json", [])) == 1, "one publish_runs row")
    require(kinds().index("publish_runs") > max(index for index, kind in enumerate(kinds()) if kind == "table"), "publish_runs is the last catalog write")
    prefix = f"lakehouse/layer_runs/silver/{SILVER_RUN}/"
    outside = [key for _, key in UPLOADS if not key.startswith(prefix)]
    require(
        len(UPLOADS) > 1 and outside == [f"metadata/dbt/silver/{SILVER_RUN}/mirror.json"], f"only the catalog's mirror copy is outside the prefix: {outside}"
    )
    require(not any("/snapshot/" in key or "staging.duckdb" in key or "silver_input" in key for _, key in UPLOADS), "bulk files are not uploaded")
    require("publish acceptance passed" in case.out, case.out)


def case_gold_and_features_chain(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    require(case.chain("gold") == [0] * 7, case.err)
    require(case.chain("features") == [0] * 7, case.err)
    require([row["layer"] for row in model("publish_runs.json", [])] == ["silver", "gold", "features"], model("publish_runs.json", []))
    require(kinds().count("feast") == 2, "feast applies and materializes")
    for layer in ("silver", "gold", "features"):
        require(any(key.startswith(f"lakehouse/layer_runs/{layer}/") for _, key in UPLOADS), layer)
    prefix = f"lakehouse/layer_runs/features/{FEATURES_RUN}/"
    sent = [key.removeprefix(prefix) for _, key in UPLOADS if key.startswith(prefix)]
    for name in ("layer_run.json", "gold_pins.json", "features_snapshot.json", "publish/commit.json", "feast_apply.json", "feast_materialize.json"):
        require(name in sent, f"the features evidence holds {name}: {sent}")
    require(not any(name.startswith(("features_work/", "gold_input/", "snapshot/")) for name in sent), f"bulk files are not uploaded: {sent}")
    order = [(item["kind"], item.get("key", "").rsplit("/", 1)[-1]) for item in writes()]
    require(order.index(("upload", "commit.json")) < order.index(("feast", "")), "the evidence of a committed publish is uploaded before Feast can fail")
    mirrors = [f"metadata/dbt/{layer}/{run}/mirror.json" for layer, run in (("silver", SILVER_RUN), ("gold", GOLD_RUN), ("features", FEATURES_RUN))]
    dbt_uploads = [key for _, key in UPLOADS if key.startswith("metadata/dbt/")]
    require([key for key in dbt_uploads if key.endswith("/mirror.json")] == mirrors, f"each run's mirror record is copied for the catalog: {dbt_uploads}")
    dbt_keys = sorted(set(dbt_uploads) - set(mirrors))
    require(dbt_keys == ["metadata/dbt/manifest.json", "metadata/dbt/run_results.json"], f"the gold run publishes its dbt files for the catalog: {dbt_keys}")
    catalog = [item["key"] for item in writes() if item["kind"] in ("upload", "dbt_copy") and item["key"].startswith("metadata/dbt/")]
    for layer, run in (("silver", SILVER_RUN), ("gold", GOLD_RUN), ("features", FEATURES_RUN)):
        first = next(key for key in catalog if key.startswith(f"metadata/dbt/{layer}/{run}/"))
        require(first in mirrors, f"the mirror record is the first copy of a run, so a listed folder without one is a failure: {first}")
    for layer in ("silver", "gold", "features"):
        copies = sorted(key.rsplit("/", 1)[1] for key in DBT_COPIES if key.startswith(f"metadata/dbt/{layer}/"))
        require(
            copies == ["manifest.json", "run_results.json", "table_inputs.json"],
            f"the {layer} run copies its dbt files and its per-table inputs once under metadata/dbt/{layer}/<run>/: {copies}",
        )


def case_gold_maintenance_runs_last_under_the_chain_rule(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    require(layer_run.PHASES["gold"][-1] == "maintain", layer_run.PHASES["gold"])
    require(case.chain("gold") == [0] * 7, case.err)
    order = kinds()
    require(order[-1] == "maintenance" and order.count("maintenance") == 1, order)
    require(order.index("maintenance") > max(index for index, kind in enumerate(order) if kind == "upload"), "maintenance runs after the upload")
    require(writes()[-1]["run"] == GOLD_RUN, writes()[-1])


def case_gold_maintenance_needs_an_accepted_publish(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    refuses(case, "gold", ["pin", "build", "validate", "export", "maintain"], "maintain")
    require("maintenance" not in kinds(), kinds())


def case_features_pins_only_the_newest_gold_run(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7, case.err)
    newer = "silver_9e9e9e9e"
    (CATALOG[0] / "publish_runs.json").write_text(json.dumps([*model("publish_runs.json", []), {"layer": "gold", "run_id": newer}]))
    refuses(case, "features", ["pin"], "pin")
    require(GOLD_RUN in case.err and newer in case.err and "not the newest" in case.err, case.err)
    require(not (case.root / "w_features/code/data/analytics/dbt/runs" / FEATURES_RUN / "gold_pins.json").exists(), "nothing pinned")


class FailingDbtS3(FakeS3):
    """A bucket that refuses the catalog's dbt files and takes every other object."""

    def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any]) -> None:
        if key.startswith("metadata/dbt/"):
            raise OSError("access denied")
        super().upload_file(filename, bucket, key, ExtraArgs)


def case_dbt_upload_failure_does_not_fail_the_gold_upload(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    with mock.patch.object(layer_run, "s3_client", lambda: FailingDbtS3()):
        codes = case.chain("gold")
    require(codes == [0] * 7, (codes, case.err))
    require(any(key.startswith("lakehouse/layer_runs/gold/") for _, key in UPLOADS), "the run folder still uploads")
    accepted = [key for _, key in UPLOADS if key.startswith("metadata/dbt/")]
    require(accepted == [f"metadata/dbt/silver/{SILVER_RUN}/mirror.json"], f"the refused files of the gold run are not recorded as uploaded: {accepted}")
    require(f"the mirror record was not copied to metadata/dbt/gold/{GOLD_RUN}/mirror.json" in case.err, case.err)
    require("dbt" in case.err and "not uploaded" in case.err, f"the failure must be reported: {case.err}")


class AlarmingS3(FakeS3):
    """A bucket where the task deadline's alarm goes off during the call for a key that ends with ``ending``."""

    def __init__(self, ending: str) -> None:
        super().__init__()
        self.ending = ending

    def alarm(self, key: str) -> None:
        if key.endswith(self.ending):
            signal.pthread_kill(threading.main_thread().ident or 0, signal.SIGALRM)
            time.sleep(1)

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        self.alarm(Key)
        return super().get_object(Bucket, Key)

    def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs: dict[str, Any]) -> None:
        self.alarm(key)
        super().upload_file(filename, bucket, key, ExtraArgs)


def case_the_task_alarm_during_an_upload_ends_the_phase(case: Case) -> None:
    """The task deadline passes while the upload reads the recovery snapshot or sends a best-effort copy: the phase fails by the deadline's name, and the alarm
    is not taken for a failed read or copy."""
    require(case.chain("silver") == [0] * 7, case.err)
    require(case.chain("gold") == [0] * 7, case.err)
    for ending in (f"catalog_committed_{GOLD_RUN}.json", f"{layer_run.DBT_ARTIFACT_PREFIX}manifest.json", f"gold/{GOLD_RUN}/mirror.json"):
        with mock.patch.object(layer_run, "s3_client", functools.partial(AlarmingS3, ending)), mock.patch.object(layer_run, "kill_descendants", lambda: None):
            before = len(case.err)
            code = case.phase("gold", "upload")
        said = case.err[before:]
        require(code != 0 and "the task deadline passed during the phase" in said, f"{ending}: {code} {said}")


def case_retry_of_a_run_is_refused_at_the_pin(case: Case) -> None:
    """A run ID that already has state in the bucket is not resumed: the review scenario, where bronze moves from snapshot 11 to 12 between two tasks."""
    require(case.phase("silver", "pin", label="first") == 0, case.err)
    first = json.loads((case.work("silver", "first") / "code/data/analytics/dbt/runs" / CHAIN["silver"] / "pins.json").read_text())
    require(set(first.values()) == {"11"}, first)
    (CATALOG[0] / "bronze_snapshot.json").write_text('"12"')
    before = len(writes())
    require(case.phase("silver", "pin", label="second") != 0 and "start a new run ID" in case.err, case.err)
    require(len(writes()) == before and len(STATE) == 1, "the refused pin wrote nothing shared")
    require(not (case.work("silver", "second") / "code").exists(), "the refused pin unpacked and pinned nothing")
    # The same workspace may still repeat a later phase: only a new pin is a new task.
    for phase in ("build", "validate", "verify", "export", "publish"):
        require(case.phase("silver", phase, label="first") == 0, case.err)
    rows = model("publish_runs.json", [])
    require(case.phase("silver", "publish", label="first") == 0, case.err)
    require(model("publish_runs.json", []) == rows, "publish twice in one workspace writes no second row")


def case_a_task_without_the_data_key_claims_no_run(case: Case) -> None:
    """The same pin in a task that names no data key: its first write is refused, the refusal names the variable and the run ID stays free."""
    refusal = ""
    with mock.patch.dict(os.environ):
        del os.environ[data_key.VARIABLE]
        try:
            case.phase("silver", "pin", label="keyless")
        except data_key.DataKeyError as error:
            refusal = str(error)
    require(data_key.VARIABLE in refusal, f"a pin without the data key was not refused by name: {refusal!r}")
    require(not STATE and not UPLOADS, "a pin without the data key wrote to the bucket")
    require(case.phase("silver", "pin") == 0 and len(STATE) == 1, case.err)


def case_plain_git_archive_is_refused_before_the_run_id_is_claimed(case: Case) -> None:
    plain, digest = plain_git_archive(case.root / "plain")
    (case.work("silver") / "code.tar.gz").write_bytes(plain.read_bytes())
    require(case.phase("silver", "pin", digest=digest) != 0 and "code_archive" in case.err, case.err)
    require(not STATE, "a pin of an unusable archive claimed the run ID")
    (case.work("silver") / "code.tar.gz").write_bytes(case.archive.read_bytes())
    require(case.phase("silver", "pin") == 0 and len(STATE) == 1, "the run ID was not free after the refused archive")


def case_builder_output_is_the_same_bytes_every_time(case: Case) -> None:
    again, digest = archive(case.root / "again")
    require(digest == case.digest, "the builder wrote different bytes for the same commit and packages")


def case_dry_run_leaves_no_state_that_blocks_the_real_run(case: Case) -> None:
    require(case.phase("silver", "pin", extra=["--dry-run"]) == 0, case.err)
    require(not STATE, "a dry run wrote state to the bucket")
    require(case.phase("silver", "pin", label="real") == 0 and len(STATE) == 1, case.err)
    require(case.phase("silver", "pin", label="again") != 0 and "start a new run ID" in case.err, case.err)


def refuses(case: Case, layer: str, phases: Sequence[str], at: str, **options: Any) -> None:
    """Run phases until ``at``, which must exit non-zero, and name the phase in the message."""
    for phase in phases:
        code = case.phase(layer, phase, **options) if phase == at else case.phase(layer, phase)
        if phase == at:
            require(code != 0, f"{at} must fail ({case.err})")
            require(f"step {at}" in case.err, case.err)
            return
        require(code == 0, (phase, case.err))


def case_wrong_code_digest(case: Case) -> None:
    refuses(case, "silver", ["pin"], "pin", digest="0" * 64)
    require(not (case.root / "w_silver/code/data/analytics/dbt/runs" / SILVER_RUN / "pins.json").exists(), "nothing pinned")


def case_missing_input_run(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    for layer in ("gold", "features"):
        if layer == "features":
            require(case.chain("gold") == [0] * 7, case.err)
        code = case.phase(layer, "pin", extra=["--input-run", ""])
        require(code != 0 and "input" in case.err, case.err)


def features_up_to(case: Case, last: str) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7, case.err)
    for phase in layer_run.PHASES["features"]:
        if phase == last:
            return
        require(case.phase("features", phase) == 0, (phase, case.err))


def base_row() -> dict[str, Any]:
    """The ledger row of the committed base run: its commit time and the snapshot of every table of the features contract."""
    snapshots = {table: 5000 + number for number, table in enumerate(sorted(features_publish.publish_plan("real").tables))}
    snapshots |= {table: 1 for table in features_input.base_tables()}  # the snapshot that the stand-in pin records for each domain matrix
    snapshots |= {"label_matrix_hai_outcomes": 2001, "int_hospital_spine": 2000}
    return {"layer": "features", "run_id": BASE_RUN, "committed_at": "2026-10-30T03:15:00+00:00", "snapshot_set": snapshots, "base_run": None}


def write_base_row(row: dict[str, Any] | None = None) -> None:
    (CATALOG[0] / "publish_runs.json").write_text(json.dumps([row or base_row()]))


def rewrite_base_row(change: Callable[[dict[str, Any]], None]) -> Callable[[], None]:
    """A later change of the chosen base run's row in the ledger, the table files of the 47 tables untouched, and the ledger table's own new object."""

    def run() -> None:
        rows = model("publish_runs.json", [])
        change(next(row for row in rows if row["run_id"] == BASE_RUN))
        (CATALOG[0] / "publish_runs.json").write_text(json.dumps(rows))
        bucket_write("lakehouse/features/publish_runs/metadata/rewritten-base-row.metadata.json")

    return run


def sets_up_to(case: Case, names: Sequence[str], last: str = "publish") -> None:
    """The base run is committed and each named model set has run its phases before ``last``, as six sibling tasks do before any of them publishes."""
    write_base_row()
    for name in names:
        for phase in layer_run.PHASES["features"]:
            if phase == last:
                break
            require(case.set_phase(name, phase) == 0, (name, phase, case.err))


def committed_sets() -> list[str]:
    return [row["run_id"] for row in model("publish_runs.json", []) if row["run_id"] in SET_RUNS.values()]


def case_sibling_model_sets_publish_side_by_side(case: Case) -> None:
    names = sorted(SET_RUNS)
    sets_up_to(case, names)
    for name in names:
        require(case.set_phase(name, "publish") == 0, (name, case.err))
    require(committed_sets() == [SET_RUNS[name] for name in names], committed_sets())
    require(case.err == "", case.err)


def case_model_set_publish_ignores_unrelated_features_paths(case: Case) -> None:
    sets_up_to(case, ["m1"])
    for key in (
        "lakehouse/features/publish_runs/data/new.parquet",
        "lakehouse/features/catalog_backups/backup_other",
        "lakehouse/features/feature_matrix_m2/data/new.parquet",
    ):
        bucket_write(key)
    INPUT_VERSIONS.append({"Key": "lakehouse/features/feature_matrix_m3/data/1.parquet", "VersionId": "v8", "DeleteMarker": True, "ETag": '""', "Size": 0})
    require(case.set_phase("m1", "publish") == 0, case.err)
    require(committed_sets() == [SET_RUNS["m1"]], committed_sets())


def changed_base_table(change: Callable[[], None], text: str, reason: str = "input version changed") -> Callable[[Case], None]:
    def run(case: Case) -> None:
        sets_up_to(case, ["m1"])
        change()
        before = len(writes())
        require(case.set_phase("m1", "publish") != 0 and reason in case.err and text in case.err, case.err)
        require(len(writes()) == before and not committed_sets(), "a changed input stops publish before any catalog write")

    return run


def case_model_set_publish_rerun_commits_nothing_more(case: Case) -> None:
    sets_up_to(case, ["m1"])
    require(case.set_phase("m1", "publish") == 0, case.err)
    committed = [item for item in writes() if item["kind"] in ("table", "publish_runs")]
    require(case.set_phase("m1", "publish") == 0, case.err)
    require([item for item in writes() if item["kind"] in ("table", "publish_runs")] == committed and committed_sets() == [SET_RUNS["m1"]], "no second commit")


def case_model_set_pin_lists_every_base_table_and_no_set_table(case: Case) -> None:
    sets_up_to(case, ["m1"], last="build")
    listed = read_json(case.root / "m1_features/code/data/analytics/dbt/runs" / SET_RUNS["m1"] / "layer_run.json")["input_listing"]["prefixes"]
    wanted = {f"lakehouse/features/{table}/" for table in features_publish.publish_plan("real").tables}
    require(set(listed) == wanted, sorted(set(listed) ^ wanted))
    require(not any("feature_matrix_m" in prefix for prefix in listed), "a model set table is not an input of a sibling")


def case_model_set_pin_refuses_a_base_table_without_objects(case: Case) -> None:
    INPUT_VERSIONS[:] = [item for item in INPUT_VERSIONS if "/feature_matrix_hospital/" not in item["Key"]]
    write_base_row()
    require(case.set_phase("m1", "pin") != 0 and "feature_matrix_hospital" in case.err and "no object" in case.err, case.err)


def case_features_h3_table_list(case: Case) -> None:
    features_up_to(case, "publish")
    pin = case.root / "w_features/code/data/analytics/dbt/runs" / FEATURES_RUN / "gold_pins.json"
    document = read_json(pin)
    document["snapshot_set"].popitem()
    pin.write_text(json.dumps(document) + "\n")
    before = len(writes())
    require(case.phase("features", "publish") != 0 and "the features pin's table list differs from the gold publish contract" in case.err, case.err)
    require(len(writes()) == before, "nothing is written after a refused features pin")


def case_features_h3_extra_table(case: Case) -> None:
    features_up_to(case, "publish")
    pin = case.root / "w_features/code/data/analytics/dbt/runs" / FEATURES_RUN / "gold_pins.json"
    document = read_json(pin)
    document["snapshot_set"]["outside_table"] = 1
    pin.write_text(json.dumps(document) + "\n")
    require(case.phase("features", "publish") != 0 and "extra ['outside_table']" in case.err, case.err)


def case_features_h3_other_source(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7, case.err)
    DEFECTS.add("pin_source")
    require(case.phase("features", "pin") != 0 and "names another gold run than INPUT_RUN_ID" in case.err, case.err)


OTHER_PUBLICATION = "silver_5e6f7a8b"  # the run of another publication, which a stand-in Feast apply can be told to name


def apply_key() -> str:
    return f"lakehouse/layer_runs/features/{FEATURES_RUN}/feast_apply.json"


def case_features_apply_record_is_write_once(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7 and case.chain("features") == [0] * 7, case.err)
    kept = STATE.get(apply_key())
    require(kept is not None and json.loads(kept)["publication"]["run_id"] == FEATURES_RUN, f"the apply record of the run is in the bucket: {kept!r}")
    require(case.phase("features", "feast") == 0, f"a re-apply of the same publication succeeds: {case.err}")
    require(STATE[apply_key()] == kept, "a re-apply of the same publication changes nothing")
    job = Job("features", FEATURES_RUN, "real", case.root / "uploadable")
    folder = job.folder
    folder.mkdir(parents=True)
    for name in ("feast_apply.json", "feast_materialize.json", "layer_run.json"):
        (folder / name).write_text("{}\n")
    require(
        [path.name for path in layer_run.uploadable(job)] == ["layer_run.json"],
        "the upload of the run folder leaves the apply and the single path materialize records to their own puts",
    )
    require(
        [path.name for path in layer_run.uploadable(replace(job, feature_set="m1"))] == ["feast_materialize.json", "layer_run.json"],
        "the upload of the run folder of a model set still carries its materialize record",
    )
    require([key for _, key in UPLOADS].count(apply_key()) == 1, f"the apply record is written once: {[key for _, key in UPLOADS if key == apply_key()]}")


def case_features_reapply_of_another_publication_is_refused(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7 and case.chain("features") == [0] * 7, case.err)
    kept = STATE[apply_key()]
    FEAST_COMMITTED_AT[FEATURES_RUN] = "2026-10-30T09:00:00+00:00"
    require(case.phase("features", "feast") != 0, "a re-apply that names another publication is refused")
    require("publication" in case.err and apply_key() in case.err, case.err)
    require(STATE[apply_key()] == kept, "the stored apply record is kept")


def materialize_key() -> str:
    return f"lakehouse/layer_runs/features/{FEATURES_RUN}/feast_materialize.json"


def case_features_materialize_record_is_write_once(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7 and case.chain("features") == [0] * 7, case.err)
    kept = STATE.get(materialize_key())
    require(kept is not None and json.loads(kept)["publication"]["run_id"] == FEATURES_RUN, f"the materialize record of the run is in the bucket: {kept!r}")
    require(case.phase("features", "feast") == 0, f"a repeat of the same publication succeeds: {case.err}")
    require(STATE[materialize_key()] == kept, "a repeat of the same publication changes nothing")
    puts = [key for _, key in UPLOADS if key == materialize_key()]
    require(len(puts) == 1, f"the materialize record is written once: {puts}")


def case_features_rematerialize_of_another_publication_is_refused(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7 and case.chain("features") == [0] * 7, case.err)
    kept = STATE[materialize_key()]
    FEAST_LOAD_PUBLICATION[FEATURES_RUN] = {"snapshot_set_sha256": "d" * 64}
    require(case.phase("features", "feast") != 0, "a repeat that names another snapshot set is refused")
    require("publication" in case.err and materialize_key() in case.err, case.err)
    require(STATE[materialize_key()] == kept, "the stored materialize record is kept")


def case_features_materialize_record_of_another_publication_is_not_uploaded(case: Case) -> None:
    features_up_to(case, "feast")
    FEAST_LOAD_PUBLICATION[FEATURES_RUN] = {"run_id": OTHER_PUBLICATION}
    require(case.phase("features", "feast") != 0, "a materialize record that names another publication than the run's own is refused")
    require(materialize_key() not in STATE and materialize_key() not in [key for _, key in UPLOADS], "nothing of it is in the bucket")


IAM_FOLDER = Path(__file__).resolve().parents[2] / "infra/iam"


def features_role_statements() -> list[dict[str, Any]]:
    """The statements of the features writer role that reach a run's records, rendered from the checked-in templates: the record names come from the
    locals that ``job_writer.tf`` hands to the Feast policy, so a record the role cannot read stays unreadable here."""
    terraform = (IAM_FOLDER / "job_writer.tf").read_text()
    reads = re.search(r"^\s*RUN_RECORD_OBJECT_ARNS\s*=.*$", terraform, re.MULTILINE)
    require(reads is not None, "job_writer.tf hands the Feast policy no RUN_RECORD_OBJECT_ARNS")
    names: list[str] = []
    for local in re.findall(r"local\.(\w+)", reads.group(0) if reads else ""):
        listed = re.search(rf"^\s*{local}\s*=\s*(\[[^\]]*\])", terraform, re.MULTILINE)
        names += json.loads(listed.group(1)) if listed else []
    bucket_arn = f"arn:aws:s3:::{BUCKET}"
    prefix = f"{bucket_arn}/lakehouse/layer_runs/features/"
    feast = Template((IAM_FOLDER / "owner_policies/job_writer_features_feast.json").read_text()).substitute(
        BUCKET_ARN=bucket_arn,
        REGISTRY_OBJECT_ARNS="[]",
        REDIS_PARAMETER_ARNS="[]",
        PRODUCTION_OBJECT_ARNS="[]",
        PRODUCTION_LIST_PREFIXES="[]",
        LEASE_LIST_PREFIXES="[]",
        RUN_RECORD_OBJECT_ARNS=json.dumps([f"{prefix}*/{name}" for name in names]),
        RUN_RECORD_LIST_PREFIXES="[]",
    )
    activation = Template((IAM_FOLDER / "owner_policies/job_writer_features_activation.json").read_text()).substitute(
        RUN_OBJECT_ARNS=json.dumps([prefix + "*"])
    )
    return [*json.loads(feast)["Statement"], *json.loads(activation)["Statement"]]


def case_features_feast_phase_retry_runs_under_the_role_grants(case: Case) -> None:
    statements = features_role_statements()
    records = {apply_key(), materialize_key()}

    def allowed(action: str, key: str) -> bool:
        resource = f"arn:aws:s3:::{BUCKET}/{key}"
        return any(action in item["Action"] and any(fnmatch.fnmatchcase(resource, pattern) for pattern in item["Resource"]) for item in statements)

    real_put, real_get = FakeS3.put_object, FakeS3.get_object

    def put(self: FakeS3, Bucket: str, Key: str, Body: Any, IfNoneMatch: str = "", **conditions: str) -> dict[str, Any]:
        if Key in records and not allowed("s3:PutObject", Key):
            raise self.ClientError("AccessDenied")
        return real_put(self, Bucket, Key, Body, IfNoneMatch, **conditions)

    def get(self: FakeS3, Bucket: str, Key: str) -> dict[str, Any]:
        if Key in records and not allowed("s3:GetObject", Key):
            raise self.ClientError("AccessDenied")
        return real_get(self, Bucket, Key)

    with mock.patch.object(FakeS3, "put_object", put), mock.patch.object(FakeS3, "get_object", get):
        features_up_to(case, "feast")
        require(case.phase("features", "feast") == 0, f"the first Feast phase runs under the role's grants: {case.err}")
        kept = {key: STATE[key] for key in records}
        require(case.phase("features", "feast") == 0, f"an identical retry of the Feast phase runs under the role's grants: {case.err}")
    require({key: STATE[key] for key in records} == kept, "an identical retry changes neither record")
    for key in records:
        require([stored for _, stored in UPLOADS].count(key) == 1, f"{key} is written once")


def case_features_apply_record_of_another_publication_is_not_uploaded(case: Case) -> None:
    features_up_to(case, "feast")
    FEAST_PUBLICATION[FEATURES_RUN] = OTHER_PUBLICATION
    require(case.phase("features", "feast") != 0, "an apply record that names another publication than the run's own is refused")
    require(apply_key() not in STATE and apply_key() not in [key for _, key in UPLOADS], "nothing of it is in the bucket")


def case_apply_identity_ignores_what_a_re_apply_may_change(case: Case) -> None:
    """A model set's record names its own publication and its base's: a re-apply that changes only the Feast version or the object counts is the same
    identity, and one that names another base publication is not."""
    folder = case.root / "identity"
    folder.mkdir()
    record: dict[str, Any] = {
        "schema": 1,
        "step": "apply",
        "run_id": FEATURES_RUN,
        "mode": "real",
        "feature_set": "m1",
        "publication": {"run_id": FEATURES_RUN, "tables": 1, "snapshot_set_sha256": "a" * 64, "committed_at": "2026-10-30T04:00:00+00:00"},
        "base_publication": {"run_id": BASE_RUN, "tables": 47, "snapshot_set_sha256": "b" * 64},
        "feast_version": "1",
    }
    path = folder / "feast_apply.json"

    def put(value: dict[str, Any]) -> None:
        path.write_text(json.dumps(value) + "\n")
        layer_run.put_apply_record(FakeS3(), BUCKET, apply_key(), path, FEATURES_RUN)

    put(record)
    kept = STATE[apply_key()]
    put({**record, "feast_version": "2", "objects": {"entity": 9}})
    require(STATE[apply_key()] == kept, "the same identity changes nothing")
    try:
        put({**record, "base_publication": {**record["base_publication"], "run_id": OTHER_PUBLICATION}})
    except layer_run.StepError as error:
        require("base_publication" in str(error) and STATE[apply_key()] == kept, f"{error}")
    else:
        raise AssertionError("another base publication was accepted")


def case_features_failed_feast_keeps_the_evidence(case: Case) -> None:
    features_up_to(case, "feast")
    prefix = f"lakehouse/layer_runs/features/{FEATURES_RUN}/"
    require(any(key == f"{prefix}publish/commit.json" for _, key in UPLOADS), "the run records are in the bucket before the feast phase starts")
    require(not any(key.endswith(("feast_apply.json", "feast_materialize.json")) for _, key in UPLOADS), UPLOADS)


def case_input_run_not_published(case: Case) -> None:
    code = case.phase("gold", "pin", extra=["--input-run", "silver_deadbeef"])
    require(code != 0, "the pin of a silver run that was never committed must fail")


def case_quality_warning_stops_the_chain(case: Case) -> None:
    DEFECTS.add("quality_warn")
    refuses(case, "silver", ["pin", "build", "validate"], "validate")
    require(case.phase("silver", "export") != 0, "export must refuse an unvalidated build")
    require(writes() == [], "no shared write")


def build_file(case: Case) -> Path:
    return run_folder(case, SILVER_RUN) / "staging.duckdb"


def case_silver_validate_records_every_marker_column(case: Case) -> None:
    for phase in ("pin", "build", "validate"):
        require(case.phase("silver", phase) == 0, (phase, case.err))
    folder = run_folder(case, SILVER_RUN)
    pins = (folder / "pins.json").read_text()
    expected = {
        "dbt_invocation_id": "invocation",
        "git_revision": read_json(folder / "layer_run.json")["git_revision"],
        "run_id": SILVER_RUN,
        "dbt_tree_sha256": provenance.tree_digest(folder / "snapshot"),
        "bronze_pins_sha256": hashlib.sha256(pins.encode()).hexdigest(),
        "pins_json": pins,
        "duckdb_version": f"v{duckdb.__version__}",
    }
    found = read_json(folder / "quality_silver/result.json")["marker"]
    require(found == expected, found)


# The marker column a case changes after the build and the value it gets.
OTHER_MARKERS = {
    "another run": ("run_id", "silver_ffffffff"),
    "another code tree": ("dbt_tree_sha256", "b" * 64),
    "another pins digest": ("bronze_pins_sha256", "c" * 64),
    "a pins text that is not the pinned one": ("pins_json", '{"other_table": "1"}\n'),
    "no recorded revision": ("git_revision", "unrecorded"),
}


def silver_validate_with_other_marker(case: Case, column: str, value: str) -> None:
    for phase in ("pin", "build"):
        require(case.phase("silver", phase) == 0, (phase, case.err))
    with duckdb.connect(str(build_file(case))) as connection:
        connection.table(MARKER).update({column: duckdb.ConstantExpression(value)})
    require(case.phase("silver", "validate") != 0, f"validate accepted a build whose marker holds another {column}")
    require(f"the build marker does not match this run: {column}\n" in case.err, case.err)


def case_silver_validate_refuses_pins_that_changed_after_the_build(case: Case) -> None:
    for phase in ("pin", "build"):
        require(case.phase("silver", phase) == 0, (phase, case.err))
    pins = run_folder(case, SILVER_RUN) / "pins.json"
    pins.write_text(pins.read_text() + "\n")
    require(case.phase("silver", "validate") != 0, "validate accepted a build that read other pins")
    require("the build marker does not match this run: bronze_pins_sha256, pins_json\n" in case.err, case.err)


def case_a_fixture_silver_build_needs_no_recorded_marker(case: Case) -> None:
    warehouse = case.root / "local_warehouse"
    warehouse.mkdir()
    require(case.chain("silver", extra=["--mode", "publish_fixture", "--local-warehouse", str(warehouse)]) == [0] * 7, case.err)
    marker = read_json(run_folder(case, SILVER_RUN) / "quality_silver/result.json")["marker"]
    require({marker[name] for name in ("run_id", "dbt_tree_sha256", "bronze_pins_sha256", "pins_json", "git_revision")} == {"unrecorded"}, marker)


def gold_validate_up_to(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build", "validate"):
        require(case.phase("gold", phase) == 0, (phase, case.err))


def case_gold_validate_runs_every_quality_check_once(case: Case) -> None:
    gold_validate_up_to(case)
    gold_calls = [call for call in QUALITY_CALLS if call[1] == "gold"]
    suites = "data_contracts/great_expectations/"
    require(gold_calls == [("gold_reconcile", "gold", (suites + "suites", suites + "gold"))], f"gold validate ran {gold_calls}")
    require(not (case.root / "w_gold/code/data/analytics/dbt/runs" / GOLD_RUN / "quality_gold").exists(), "a separate gold quality result was written")
    result = read_json(case.root / "w_gold/code/data/analytics/dbt/runs" / GOLD_RUN / "quality_cross/result.json")
    require(result["counts"]["fail"] == 0 and bool(result.get("reconciliation")), result)


def case_a_failing_gold_quality_check_fails_gold_validate(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    DEFECTS.add("quality_warn")
    refuses(case, "gold", ["pin", "build", "validate"], "validate")
    require(case.phase("gold", "export") != 0, "export must refuse a gold build whose quality result has a warning")


def case_gold_without_its_cross_result_cannot_export(case: Case) -> None:
    gold_validate_up_to(case)
    (case.root / "w_gold/code/data/analytics/dbt/runs" / GOLD_RUN / "quality_cross/result.json").unlink()
    require(case.phase("gold", "export") != 0, "export must refuse a gold build without its cross-layer result")


def memory_record(case: Case) -> dict[str, Any]:
    return read_json(case.root / "w_gold/code/data/analytics/dbt/runs" / GOLD_RUN / "validate_memory.json")


def case_gold_validate_records_the_memory_the_task_held(case: Case) -> None:
    MEMORY_SCRIPT.extend([(5000, 7000), (1000, 200)])
    memory_stat("anon 1\nfile 2\n")
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build", "validate"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    found = memory_record(case)
    require(found["phase"] == "validate" and found["readable"] is True, found)
    require((found["end_anon_bytes"], found["end_file_bytes"]) == (1000, 200), found)
    require((found["max_anon_bytes"], found["max_file_bytes"]) == (5000, 7000), f"the sampler missed the high of the run: {found}")
    require(found["samples"] >= 3, found)
    for phase in ("export", "publish", "upload"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    require(any(key.endswith(f"layer_runs/gold/{GOLD_RUN}/validate_memory.json") for _, key in UPLOADS), "the record is not uploaded with the run folder")


def case_a_failed_validate_still_records_the_memory(case: Case) -> None:
    MEMORY_SCRIPT.append((4000, 6000))
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    DEFECTS.add("quality_warn")
    require(case.phase("gold", "validate") != 0, "a warning must fail validate")
    found = memory_record(case)
    require(found["readable"] is True and found["max_anon_bytes"] == 4000 and found["end_file_bytes"] == 6000, found)


def case_a_crashed_quality_module_still_records_the_memory(case: Case) -> None:
    MEMORY_SCRIPT.append((8000, 9000))
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    DEFECTS.add("quality_crash")
    require(case.phase("gold", "validate") != 0 and "exited 1" in case.err, case.err)
    found = memory_record(case)
    require(found["readable"] is True and found["max_anon_bytes"] == 8000 and found["max_file_bytes"] == 9000, found)


def case_validate_without_a_readable_cgroup_records_that_and_passes(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build", "validate"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    require(memory_record(case) == {"phase": "validate", "readable": False}, memory_record(case))


UNDECODABLE_STAT = b"anon \xff\xfe\nfile 2\n"  # not UTF-8: the read of memory.stat raises UnicodeDecodeError
MEMORY_FAULTS = {
    "start": "memory.stat is undecodable when validate starts",
    "during": "memory.stat turns undecodable while the quality check runs",
    "cleanup": "memory.stat turns undecodable as the quality check ends",
    "thread": "the sampler thread cannot start",
    "missing": "memory.stat is missing",
    "hung": "a memory.stat read hangs past the join bound",
    "denied_start": "memory.stat cannot be read (permission denied) when validate starts",
    "denied_during": "memory.stat turns unreadable (permission denied) while the quality check runs",
}


def validate_with_memory_fault(case: Case, fault: str, crash: bool) -> None:
    """Memory telemetry never changes validate: the quality check always runs, a quality failure reaches the phase unchanged, and the
    record says what the sampler could not do, keeping the last sample it completed."""
    require(case.chain("silver") == [0] * 7, case.err)
    for phase in ("pin", "build"):
        require(case.phase("gold", phase) == 0, (phase, case.err))
    # The faults apply to gold validate only: silver's quality run reads the same fake file.
    if fault != "missing":
        memory_stat(UNDECODABLE_STAT if fault == "start" else "anon 1\nfile 2\n")
    if fault == "denied_start":
        deny_memory_stat()
    scripts: dict[str, list[tuple[int, int] | bytes | str]] = {
        "start": [(5000, 7000)],
        "during": [(5000, 7000), UNDECODABLE_STAT, (1000, 200)],
        "cleanup": [(5000, 7000)],
        "denied_start": [(5000, 7000)],
        "denied_during": [(5000, 7000), DENIED, (1000, 200)],
    }
    MEMORY_SCRIPT.extend(scripts.get(fault, []))
    if fault == "cleanup":
        MEMORY_LAST.append(UNDECODABLE_STAT)
    if crash:
        DEFECTS.add("quality_crash")
    with contextlib.ExitStack() as stack:
        if fault == "thread":
            stack.enter_context(mock.patch.object(layer_run.threading.Thread, "start", side_effect=RuntimeError("can't start new thread")))
        if fault == "hung":
            stack.enter_context(mock.patch.object(layer_run.task_capacity, "read_memory_use", lambda _root: time.sleep(3)))
            stack.enter_context(mock.patch.object(layer_run, "MEMORY_SAMPLE_JOIN_SECONDS", 0.3))
        began = time.monotonic()
        code = case.phase("gold", "validate")
        seconds = time.monotonic() - began
    require([call[0] for call in QUALITY_CALLS if call[1] == "gold"] == ["gold_reconcile"], f"the quality check did not run once: {QUALITY_CALLS}")
    failures = [line for line in case.err.splitlines() if " failed: " in line]
    if crash:
        require(code == 1 and failures == [f"layer_run: step validate (gold, run {GOLD_RUN}) failed: scripts.lakehouse.gold_reconcile exited 1"], case.err)
    else:
        require(code == 0 and not failures, case.err)
    found = memory_record(case)
    require(found["phase"] == "validate", found)
    problem = str(found.get("unavailable", ""))
    if fault == "missing":
        require(found == {"phase": "validate", "readable": False}, found)
    elif fault in ("start", "thread", "hung", "denied_start"):
        require(found["readable"] is False, found)
        reason = {"start": "UnicodeDecodeError", "thread": "did not start", "hung": "did not stop", "denied_start": "PermissionError"}[fault]
        require(reason in problem, f"the record does not say the telemetry is unavailable ({reason}): {found}")
    else:
        require(
            found["readable"] is True and found["max_anon_bytes"] == 5000 and found["max_file_bytes"] == 7000, f"the last completed sample is lost: {found}"
        )
        reason = "PermissionError" if fault == "denied_during" else "UnicodeDecodeError"
        require(reason in problem, f"the record does not say the telemetry is unavailable ({reason}): {found}")
    if fault == "hung":
        require(seconds < 2.5, f"validate waited {seconds:.1f} s for a hung sampler")


def case_snapshot_tamper(case: Case) -> None:
    require(case.phase("silver", "pin") == 0, case.err)
    (case.root / "w_silver/code/data/analytics/dbt/runs" / SILVER_RUN / "snapshot/project/marker.txt").write_text("tampered")
    require(case.phase("silver", "build") != 0 and "snapshot changed" in case.err, case.err)


def case_reconcile_mismatch_stops_before_commit(case: Case) -> None:
    DEFECTS.add("reconcile_fingerprint")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "fingerprint" in case.err, case.err)
    require("table" not in kinds() and "publish_runs" not in kinds(), kinds())


def case_reconcile_rows_mismatch(case: Case) -> None:
    DEFECTS.add("reconcile_rows")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "rows" in case.err, case.err)
    require("publish_runs" not in kinds(), kinds())


def case_commit_names_wrong_snapshots(case: Case) -> None:
    DEFECTS.add("commit_snapshots")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "snapshot" in case.err, case.err)
    require(case.phase("silver", "upload") != 0, "a run that failed acceptance uploads nothing")
    require(not UPLOADS, UPLOADS)


def case_staged_input_changes_after_the_pin(case: Case) -> None:
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    STAGED_VERSION[0] = "2"
    require(case.phase("silver", "publish") != 0 and "staged input" in case.err, case.err)
    require(writes() == [], "a changed input object stops publish before any catalog write")


def case_input_prefix_changes_during_the_run(case: Case) -> None:
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    INPUT_VERSIONS.append({"Key": "lakehouse/bronze/a/data/3.parquet", "VersionId": "v3", "ETag": '"new"', "Size": 1})
    require(case.phase("silver", "publish") != 0 and "input version" in case.err, case.err)
    require(writes() == [], "a changed input prefix stops publish before any catalog write")


def case_input_object_replaced_by_a_new_version(case: Case) -> None:
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    INPUT_VERSIONS[0] = INPUT_VERSIONS[0] | {"VersionId": "v9", "ETag": '"replaced"'}
    require(case.phase("silver", "publish") != 0 and "input version" in case.err, case.err)
    require(writes() == [], "a replaced input object stops publish before any catalog write")


def case_input_delete_marker_is_a_change(case: Case) -> None:
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    INPUT_VERSIONS.append({"Key": "lakehouse/bronze/a/data/1.parquet", "VersionId": "v7", "DeleteMarker": True, "ETag": '""', "Size": 0})
    require(case.phase("silver", "publish") != 0 and "input version" in case.err, case.err)


def case_input_listing_beyond_the_bound_fails_closed(case: Case) -> None:
    with mock.patch.object(layer_run, "LIST_PAGES", 1):
        require(case.phase("silver", "pin") != 0 and "larger than" in case.err, case.err)


def case_pin_table_list_must_match_the_bronze_config(case: Case) -> None:
    DEFECTS.add("pin_tables")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "pin" in case.err and "run_manifest" in case.err, case.err)
    require(writes() == [], "a pin that misses a configured bronze table stops publish before any catalog write")


def case_gold_pin_table_list_must_match_the_silver_contract(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    DEFECTS.add("pin_tables")
    for phase in ("pin", "build", "validate", "export"):
        require(case.phase("gold", phase) == 0, case.err)
    before = len(writes())
    require(case.phase("gold", "publish") != 0 and "silver" in case.err and "pin" in case.err, case.err)
    require(len(writes()) == before, "a gold pin that misses a silver table stops publish before any catalog write")


def case_stored_backup_differs_from_its_record(case: Case) -> None:
    DEFECTS.add("backup_object")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "stored backup" in case.err, case.err)
    require("publish_runs" not in kinds() and "table" not in kinds(), "a backup that differs from its record stops the publish before the commit")


def case_missing_recovery_snapshot_stops_the_acceptance(case: Case) -> None:
    DEFECTS.add("committed_snapshot_missing")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "recovery snapshot" in case.err, case.err)
    require(case.phase("silver", "upload") != 0, "a run whose recovery snapshot is missing uploads nothing")
    require(not UPLOADS, UPLOADS)


def case_recovery_snapshot_that_differs_from_the_commit_stops_the_acceptance(case: Case) -> None:
    DEFECTS.add("committed_snapshot_set")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "recovery snapshot" in case.err and "snapshot set" in case.err, case.err)
    require(not UPLOADS, UPLOADS)


def case_stored_recovery_snapshot_that_is_not_json_stops_the_acceptance(case: Case) -> None:
    DEFECTS.add("committed_snapshot_object")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "publish") != 0 and "recovery snapshot" in case.err, case.err)
    require(not UPLOADS, UPLOADS)


def case_a_passing_publish_leaves_one_recovery_snapshot_per_layer(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    require(case.chain("gold") == [0] * 7, case.err)
    stored = sorted(key for key in STORED if "catalog_committed_" in key)
    require(len(stored) == 2 and all(key.endswith(".json") for key in stored), stored)
    require([row["kind"] for row in writes() if row["kind"] == "committed_snapshot"] == ["committed_snapshot"] * 2, writes())
    commits = [index for index, row in enumerate(writes()) if row["kind"] == "publish_runs"]
    snapshots = [index for index, row in enumerate(writes()) if row["kind"] == "committed_snapshot"]
    require(all(snapshot > commit for commit, snapshot in zip(commits, snapshots, strict=True)), "the recovery snapshot is written after the run row")


def case_the_dry_run_plan_declares_the_recovery_snapshot(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    case.out = ""
    require(case.chain("gold", extra=["--dry-run"]) == [0] * 7, case.err)
    plan = json.loads(case.out.split("DRY_RUN_PLAN ", 1)[1].splitlines()[0])
    kinds_planned = [item["kind"] for item in plan["other_writes"]]
    declared: dict[str, Any] = next((item for item in plan["other_writes"] if item["kind"] == "catalog_committed_snapshot"), {})
    require("catalog_backup" in kinds_planned and "catalog_committed_snapshot" in kinds_planned, kinds_planned)
    require("catalog_committed_" in declared.get("where", "") and "never" in declared.get("overwrites", ""), declared)


def started_seconds_ago(case: Case, layer: str, seconds: float) -> None:
    """Move the task's start time, which the init container writes, to a moment in the past."""
    (case.work(layer) / "task_started").write_text(f"{time.time() - seconds:.0f}\n")


def case_expired_task_deadline_stops_the_next_phase(case: Case) -> None:
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase) == 0, case.err)
    started_seconds_ago(case, "silver", 30 * 3600)
    require(case.phase("silver", "publish") != 0 and "deadline" in case.err, case.err)
    require(writes() == [], "a task past its deadline writes nothing to the catalog")


def launch_deadline(seconds: float) -> dict[str, str]:
    """The absolute deadline of the launch (epoch seconds) that the launch library sets in the environment of every driver container."""
    return {"HAI_DEADLINE_UTC": f"{time.time() + seconds:.0f}"}


def case_a_late_init_container_cannot_outlive_the_launch(case: Case) -> None:
    started_seconds_ago(case, "silver", 10)  # the init container ran long after the launch: counted from it, the driver has almost the whole 21600 seconds
    job = layer_run.Job("silver", CHAIN["silver"], "real", case.work("silver") / "code")
    with mock.patch.dict(os.environ, launch_deadline(120)):
        left = layer_run.task_seconds_left(job)
        features = layer_run.Job("features", CHAIN["features"], "real", case.work("features") / "code")
        started_seconds_ago(case, "features", 10)
        with mock.patch.object(layer_run, "STEP_SECONDS", 10**6):
            phase_end = float(layer_run.phase_deadline_environment(features)[layer_run.PHASE_DEADLINE])
    require(0 < left <= 121, f"the driver's limit {left:.0f} s must not pass the launch's 120 s")
    require(phase_end <= time.time() + 121, "the features phase deadline must not pass the launch deadline")
    with mock.patch.dict(os.environ, {"HAI_DEADLINE_UTC": ""}):
        require(layer_run.task_seconds_left(job) > 21000, "a task with no launch deadline (hand-started) counts from its init container")


def case_a_passed_launch_deadline_stops_the_next_phase(case: Case) -> None:
    for phase in ("pin", "build"):
        require(case.phase("silver", phase) == 0, case.err)
    with mock.patch.dict(os.environ, launch_deadline(-5)):
        require(case.phase("silver", "validate") != 0 and "deadline" in case.err, case.err)
        require(case.phase("silver", "publish") != 0 and "deadline" in case.err, case.err)
    require(writes() == [], "a task past the launch deadline writes nothing to the catalog")


def case_a_launch_deadline_that_is_no_time_fails_by_name(case: Case) -> None:
    with mock.patch.dict(os.environ, {"HAI_DEADLINE_UTC": "soon"}):
        require(case.phase("silver", "pin") != 0 and "HAI_DEADLINE_UTC" in case.err, case.err)


def case_phase_that_outlives_the_deadline_is_stopped(case: Case) -> None:
    require(case.chain("silver")[:-1] == [0] * 6, case.err)
    started_seconds_ago(case, "silver", 21600 - 1)
    SLOW_UPLOAD[0] = 5.0
    uploads = len(UPLOADS)
    require(case.phase("silver", "upload") != 0 and "deadline" in case.err, case.err)
    require(len(UPLOADS) <= uploads + 1, "the upload went on after the deadline")


def real_driver() -> Any:
    """The driver module with its real ``run_module``. The other cases run with a stand-in for it, so this loads its own copy of the module."""
    spec = importlib.util.spec_from_file_location("layer_run_real", layer_run.__file__)
    if spec is None or spec.loader is None:
        raise AssertionError("the driver module cannot be loaded again")
    real = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"layer_run_real": real}):  # dataclasses look their module up here while the class bodies run
        spec.loader.exec_module(real)
    return real


def write_slow_phase(code: Path) -> None:
    """A module that starts children the way the Spark session of a publish step does: one in its process group and one in a session of its own."""
    code.mkdir(parents=True)
    (code / "slow_phase.py").write_text(
        "import os, subprocess, sys, time\n"
        "sleeper = [sys.executable, '-c', 'import time; time.sleep(120)']\n"
        "child = subprocess.Popen(sleeper)\n"
        "separate = subprocess.Popen(sleeper, start_new_session=True)\n"
        "open(sys.argv[1], 'w').write(f'{os.getpid()} {child.pid} {separate.pid}')\n"
        "time.sleep(120)\n"
    )


def survivors_of(pids: Path) -> list[int]:
    """The processes named in the file that still run; they are stopped so that a failing case leaves nothing behind."""
    survivors = []
    for pid in (int(item) for item in pids.read_text().split()):
        try:
            os.kill(pid, 0)
            survivors.append(pid)
        except ProcessLookupError:
            pass
    for pid in survivors:
        os.kill(pid, 9)
    return survivors


def case_deadline_leaves_no_descendant_of_the_phase_module(case: Case) -> None:
    """The real path: ``run_module`` starts a module that starts its own children. When the task deadline passes during the phase, the module and everything
    it started must be gone before the driver reports the failure."""
    work = case.root / "deadline_work"
    write_slow_phase(work / "code")
    pids = work / "pids.txt"
    real = real_driver()
    job = real.Job("silver", SILVER_RUN, "real", work / "code")
    started = time.monotonic()
    with mock.patch.object(real, "task_seconds_left", lambda job: 5.0):
        try:
            with real.task_deadline(job):
                real.run_module(job, "slow_phase", [pids])
            raise AssertionError("the phase outlived its deadline without an error")
        except real.StepError as error:
            require("deadline" in str(error), str(error))
    require(time.monotonic() - started < 25, "the driver waited for the module after the deadline")
    survivors = survivors_of(pids)
    require(not survivors, f"processes of the phase survived the deadline: {survivors}")


def case_features_validation_reads_its_files_from_the_code_it_runs_from(case: Case) -> None:
    """The task unpacks the code under ``<work>/code``, not at ``/workspace``. Started there without ``--schema`` and ``--contract``, the real validation
    module must read the schema and the contract of that code, whatever the working folder: here an empty build file must reach the checks (exit 1 with
    failed expectations), not stop on a missing file (exit 2)."""
    repository = Path(__file__).resolve().parents[2]
    code = case.root / "aws_work" / "code"
    for relative in ("scripts", "orchestration", "data_contracts/features", "data_contracts/lakehouse"):
        shutil.copytree(repository / relative, code / relative, ignore=shutil.ignore_patterns("__pycache__"))
    database = case.root / "aws_work" / "staging.duckdb"
    duckdb.connect(str(database)).close()
    output = case.root / "aws_work" / "result.json"
    environment = {**os.environ, "PYTHONPATH": str(code), "PYTHONDONTWRITEBYTECODE": "1"}
    arguments = ["-m", "scripts.features.feature_validation", "--database", str(database), "--output", str(output)]
    done = run_command(sys.executable, arguments, cwd=case.root, env=environment, timeout=300)
    require(done.returncode == 1, (done.returncode, done.stderr[-2000:]))
    record = read_json(output)
    require(record.get("feature_schema_sha256") == sha_of(code / "data_contracts/features/feature_schema.json"), record.get("error", record.get("counts")))


def case_step_timeout_leaves_no_descendant_of_the_phase_module(case: Case) -> None:
    """The step limit is the other way a module stops. The module is killed first there, so its children would be orphans that the driver can no longer
    find: the whole tree must go down at the limit, and the error names the module."""
    work = case.root / "step_work"
    write_slow_phase(work / "code")
    pids = work / "pids.txt"
    real = real_driver()
    job = real.Job("silver", SILVER_RUN, "real", work / "code")
    started = time.monotonic()
    with mock.patch.object(real, "STEP_SECONDS", 3):
        try:
            real.run_module(job, "slow_phase", [pids])
            raise AssertionError("the module outlived its step limit without an error")
        except real.StepError as error:
            require("slow_phase ran longer than 3 seconds" in str(error), str(error))
    require(time.monotonic() - started < 40, "the driver waited for the module after the step limit")
    survivors = survivors_of(pids)
    require(not survivors, f"processes of the module survived the step limit: {survivors}")


def case_export_names_foreign_table(case: Case) -> None:
    DEFECTS.add("foreign_table")
    for phase in ("pin", "build", "validate", "verify"):
        require(case.phase("silver", phase) == 0, case.err)
    require(case.phase("silver", "export") != 0 and "tables" in case.err, case.err)
    require(writes() == [], "a table outside the layer's namespace is refused before any write")


SILVER_RUN_B, SILVER_RUN_C, SILVER_RUN_D = "silver_0a1b2c3e", "silver_0a1b2c3f", "silver_0a1b2c40"  # later silver runs on the same code and bronze
CARRIED_SKIPS = ("build", "validate", "verify", "export")  # the phases a carried silver run ends at once


def silver_run(case: Case, run: str, extra: Sequence[str] = (), after_pin: Callable[[], None] | None = None) -> list[int]:
    """Every phase of one silver run under its own run ID and work folder; returns the exit codes up to the first failure."""
    codes = []
    for phase in layer_run.PHASES["silver"]:
        codes.append(case.phase("silver", phase, label=run, run=run, extra=extra))
        if phase == "pin" and after_pin is not None:
            after_pin()
        if codes[-1]:
            break
    return codes


def run_folder(case: Case, run: str) -> Path:
    label = "w" if run == SILVER_RUN else run
    return case.work("silver", label) / "code/data/analytics/dbt/runs" / run


def carry_record(case: Case, run: str) -> dict[str, Any]:
    return read_json(run_folder(case, run) / silver_carry.RECORD)


def passed(codes: list[int]) -> bool:
    return codes == [0] * len(layer_run.PHASES["silver"])


def move_one_head() -> None:
    heads = model("main_heads.json", {})
    name = sorted(heads)[0]
    (CATALOG[0] / "main_heads.json").write_text(json.dumps(heads | {name: heads[name] + 5}))


def case_an_unchanged_silver_rerun_is_carried(case: Case) -> None:
    """The rerun builds, validates, verifies and exports nothing, commits one row with the first run's set and leaves no
    file of a built run; its silver_snapshot.json keeps the five keys."""
    require(passed(case.chain("silver")), case.err)
    require(carry_record(case, SILVER_RUN)["shape"] == "built" and "no earlier" in carry_record(case, SILVER_RUN)["reason"], carry_record(case, SILVER_RUN))
    calls, builds = len(QUALITY_CALLS), len(PUBLISH_CALLS)
    codes = silver_run(case, SILVER_RUN_B)
    require(passed(codes), (codes, case.err[-2000:]))
    record = carry_record(case, SILVER_RUN_B)
    require((record["shape"], record["source_run"]) == ("carried", SILVER_RUN), record)
    for phase in CARRIED_SKIPS:
        require(f'"phase": "{phase}", "skipped": true, "shape": "carried"' in case.out, f"the {phase} phase of the carried run ends at once")
    folder = run_folder(case, SILVER_RUN_B)
    require(silver_carry.stray_paths(folder, provenance.tree_digest) == [], silver_carry.stray_paths(folder, provenance.tree_digest))
    require(len(QUALITY_CALLS) == calls and [step for run, step in PUBLISH_CALLS[builds:]] == ["carry"], PUBLISH_CALLS[builds:])
    first, second = silver_rows()
    require(second["run_id"] == SILVER_RUN_B and second["snapshot_set"] == first["snapshot_set"] == record["snapshot_set"], (first, second))
    produced = read_json(folder / "silver_snapshot.json")
    require(set(produced) == silver_carry.SNAPSHOT_KEYS and produced["snapshot_set"] == first["snapshot_set"], produced)
    prefix = f"lakehouse/layer_runs/silver/{SILVER_RUN_B}/"
    sent = {key.removeprefix(prefix) for _, key in UPLOADS if key.startswith(prefix)}
    require({silver_carry.RECORD, "silver_snapshot.json", "publish/commit.json", "publish/backup.json"} <= sent, sent)


def case_a_carried_folder_with_a_stray_path_is_refused(case: Case) -> None:
    """The publish of a carried run whose folder holds any path a carried run does not write stops before the carry step (no carry call,
    no row, no change to the lease) and names the path. The folder with the paths a launched carried run writes commits once; a stray path that appears
    during the carry step is refused by the acceptance after it."""
    require(passed(case.chain("silver")), case.err)
    require(case.phase("silver", "pin", label=SILVER_RUN_B, run=SILVER_RUN_B) == 0, case.err[-2000:])
    require(carry_record(case, SILVER_RUN_B)["shape"] == "carried", carry_record(case, SILVER_RUN_B))
    folder, namespace = run_folder(case, SILVER_RUN_B), contract("silver")[0]

    def expire_own_lease() -> None:
        if (lease_document(namespace) or {}).get("run_id") == SILVER_RUN_B:
            plant_lease(namespace, SILVER_RUN_B, time.time() - 1)  # a refusal that took the lease: let the next attempt run

    wrong = {}
    for entry in STRAY_PLANTS:
        made = plant_stray(folder, entry)
        calls, start, lease = len(PUBLISH_CALLS), len(case.err), lease_document(namespace)
        code = case.phase("silver", "publish", label=SILVER_RUN_B, run=SILVER_RUN_B)
        said = case.err[start:]
        if code == 0 or PUBLISH_CALLS[calls:] or len(silver_rows()) != 1 or entry not in said or lease_document(namespace) != lease:
            wrong[f"before: {entry}"] = f"exit {code}, calls {PUBLISH_CALLS[calls:]}, rows {len(silver_rows())}: {said[-200:]}"
        unplant(made)
        expire_own_lease()
    for relative in CARRIED_REAL_ONLY:
        plant_file(folder, relative)
    require(case.phase("silver", "publish", label=SILVER_RUN_B, run=SILVER_RUN_B) == 0, case.err[-2000:])
    require([row["run_id"] for row in silver_rows()] == [SILVER_RUN, SILVER_RUN_B], silver_rows())
    for entry in STRAY_PLANTS:
        planted: list[Path] = []

        def plant_after(entry: str = entry, planted: list[Path] = planted) -> None:
            planted.extend(plant_stray(folder, entry))

        AFTER_STEP[(SILVER_RUN_B, "carry")] = plant_after
        start = len(case.err)
        code = case.phase("silver", "publish", label=SILVER_RUN_B, run=SILVER_RUN_B)
        said = case.err[start:]
        if code == 0 or not planted or entry not in said or len(silver_rows()) != 2:
            wrong[f"after: {entry}"] = f"exit {code}, planted {bool(planted)}: {said[-200:]}"
        unplant(planted)
        expire_own_lease()
    require(not wrong, wrong)
    require(case.phase("silver", "publish", label=SILVER_RUN_B, run=SILVER_RUN_B) == 0, case.err[-2000:])


def dbt_copies_of(run: str) -> dict[str, bytes]:
    prefix = f"metadata/dbt/silver/{run}/"
    return {key.removeprefix(prefix): body for key, body in DBT_COPIES.items() if key.startswith(prefix)}


def case_a_carried_upload_forwards_the_source_dbt_copy(case: Case) -> None:
    """The upload of a carried run puts its own record of no table and the source run's dbt files byte for
    byte, each once, and never the source's record; a repeat puts nothing; a source without a manifest forwards none and says so; a stored copy that differs
    is kept and named."""
    from scripts.lakehouse import dbt_catalog_artifacts as artifacts

    require(passed(case.chain("silver")), case.err)
    source = dbt_copies_of(SILVER_RUN)
    require(json.loads(source["table_inputs.json"])["run_id"] == SILVER_RUN, "the built run's record is its own")
    require(passed(silver_run(case, SILVER_RUN_B)), case.err[-2000:])
    record = artifacts.encoded(artifacts.table_inputs({}, {}, "silver", SILVER_RUN_B))
    forwarded = {name: body for name, body in source.items() if name != "table_inputs.json"}
    require(dbt_copies_of(SILVER_RUN_B) == {**forwarded, "table_inputs.json": record}, sorted(dbt_copies_of(SILVER_RUN_B)))
    require(set(forwarded) == {"manifest.json", "run_results.json"}, f"the source run's dbt files are forwarded: {sorted(forwarded)}")
    before = dict(DBT_COPIES)
    require(case.phase("silver", "upload", label=SILVER_RUN_B, run=SILVER_RUN_B) == 0, case.err[-2000:])
    require(before == DBT_COPIES, "a repeat of the carried upload puts nothing")
    DBT_COPIES.pop(f"metadata/dbt/silver/{SILVER_RUN_B}/manifest.json")
    require(passed(silver_run(case, SILVER_RUN_C)), case.err[-2000:])
    require(carry_record(case, SILVER_RUN_C)["source_run"] == SILVER_RUN_B, carry_record(case, SILVER_RUN_C))
    require("manifest.json" not in dbt_copies_of(SILVER_RUN_C), "a source without a manifest forwards none")
    require(f"metadata/dbt/silver/{SILVER_RUN_B}/manifest.json" in case.err, "the absent source manifest is named on standard error")
    kept = b'{"other": true}'
    DBT_COPIES[f"metadata/dbt/silver/{SILVER_RUN_D}/run_results.json"] = kept
    require(passed(silver_run(case, SILVER_RUN_D)), case.err[-2000:])
    require(dbt_copies_of(SILVER_RUN_D)["run_results.json"] == kept, "a stored copy that differs is kept")
    require(f"metadata/dbt/silver/{SILVER_RUN_D}/run_results.json already holds a copy that differs" in case.err, case.err[-1000:])


def case_a_moved_head_makes_the_next_silver_run_built(case: Case) -> None:
    """Run A commits; a silver table's main moves; run B with the same inputs is Built and commits; run C is Carried from B."""
    require(passed(case.chain("silver")), case.err)
    move_one_head()
    require(passed(silver_run(case, SILVER_RUN_B)), case.err[-2000:])
    record = carry_record(case, SILVER_RUN_B)
    require(record["shape"] == "built" and "main head" in record["reason"], record)
    require([row["run_id"] for row in silver_rows()] == [SILVER_RUN, SILVER_RUN_B], silver_rows())
    require(passed(silver_run(case, SILVER_RUN_C)), case.err[-2000:])
    record = carry_record(case, SILVER_RUN_C)
    require((record["shape"], record["source_run"]) == ("carried", SILVER_RUN_B), record)
    require(silver_rows()[-1]["snapshot_set"] == silver_rows()[1]["snapshot_set"] != silver_rows()[0]["snapshot_set"], silver_rows())


def case_a_head_that_moves_after_the_decision_stops_the_carry(case: Case) -> None:
    """A head that moves between the decision and the carried commit stops the run with no new row, and the next run is Built."""
    require(passed(case.chain("silver")), case.err)
    AFTER_STEP[(SILVER_RUN_B, "head")] = move_one_head
    codes = silver_run(case, SILVER_RUN_B)
    require(codes[-1] != 0 and len(codes) == layer_run.PHASES["silver"].index("publish") + 1, (codes, case.err[-2000:]))
    require(carry_record(case, SILVER_RUN_B)["shape"] == "carried", "the decision saw the head before it moved")
    require([row["run_id"] for row in silver_rows()] == [SILVER_RUN], "the stopped carry adds no row")
    namespace = contract("silver")[0]
    require((lease_document(namespace) or {}).get("run_id") == SILVER_RUN_B, "a failed carry step keeps the lease until it expires, as a failed built step")
    plant_lease(namespace, SILVER_RUN_B, time.time() - 1)  # its expiry
    require(passed(silver_run(case, SILVER_RUN_C)), case.err[-2000:])
    require(carry_record(case, SILVER_RUN_C)["shape"] == "built", carry_record(case, SILVER_RUN_C))


def damaged_record(case: Case, run: str, change: Callable[[dict[str, Any]], Any]) -> Callable[[], None]:
    def damage() -> None:
        path = run_folder(case, run) / silver_carry.RECORD
        document = read_json(path)
        result = change(document)
        path.write_text(result if isinstance(result, str) else json.dumps(document) + "\n")

    return damage


def case_a_stale_carried_record_builds_the_whole_layer(case: Case) -> None:
    """A carried record with absent inputs, inputs of other pins, of another run or that cannot be read makes build run."""
    require(passed(case.chain("silver")), case.err)
    damages: dict[str, Callable[[dict[str, Any]], Any]] = {
        "absent inputs": lambda document: document.pop("inputs"),
        "inputs of other pins": lambda document: document["inputs"].update(pins_sha256="0" * 64),
        "another run": lambda document: document.update(run_id=SILVER_RUN),
        "unreadable": lambda document: "{not json",
    }
    for index, (label, change) in enumerate(damages.items()):
        run = f"silver_0a1b2d{index:02x}"
        builds = len(QUALITY_CALLS)
        codes = []
        for phase in ("pin", "build", "validate"):
            codes.append(case.phase("silver", phase, label=run, run=run))
            if phase == "pin":
                require(carry_record(case, run)["shape"] == "carried", f"{label}: the pin carries")
                damaged_record(case, run, change)()
        require(codes == [0, 0, 0], (label, codes, case.err[-2000:]))
        require((run_folder(case, run) / "build_receipt.json").is_file() and len(QUALITY_CALLS) == builds + 1, f"{label}: the build and validate ran")


def case_full_no_predecessor_and_no_record_build_the_silver_layer(case: Case) -> None:
    """--full, the first run and a predecessor without silver_carry.json give Built."""
    require(passed(case.chain("silver")), case.err)
    require(carry_record(case, SILVER_RUN)["reason"] == "no earlier committed silver run", carry_record(case, SILVER_RUN))
    require(passed(silver_run(case, SILVER_RUN_B, ["--full"])), case.err[-2000:])
    require(carry_record(case, SILVER_RUN_B)["reason"] == "the run was started with --full", carry_record(case, SILVER_RUN_B))
    UPLOADED.pop(f"lakehouse/layer_runs/silver/{SILVER_RUN_B}/{silver_carry.RECORD}")
    require(passed(silver_run(case, SILVER_RUN_C)), case.err[-2000:])
    record = carry_record(case, SILVER_RUN_C)
    require(record["shape"] == "built" and silver_carry.RECORD in record["reason"], record)


def case_full_applies_to_silver_only(case: Case) -> None:
    code = case.phase("gold", "pin", extra=["--full"])
    require(code == 2 and "applies to the silver layer only" in case.err, (code, case.err[-1000:]))


def case_dry_run_writes_nothing(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    before = len(writes())
    uploads = len(UPLOADS)
    case.out = ""
    require(case.chain("gold", extra=["--dry-run"]) == [0] * 7, case.err)
    require(len(writes()) == before and len(UPLOADS) == uploads, writes()[before:])
    require(case.out.count("DRY_RUN_PLAN ") == 1 and "CREATE" in case.out, case.out)
    plan = json.loads(case.out.split("DRY_RUN_PLAN ", 1)[1].splitlines()[0])
    require(plan["layer"] == "gold" and plan["summary"]["create"] == plan["summary"]["tables"] > 0, plan["summary"])
    require(plan["blocked"] == [] and plan["runs_table"]["action"] == "append_row", plan)
    require("publish_runs" not in [row["layer"] for row in model("publish_runs.json", [])][1:], "no gold run row")
    # The first dry phase marks the folder, so a later phase without the flag stays dry.
    require(case.phase("gold", "publish") == 0 and len(writes()) == before, "a later phase of a dry task stays dry")


def case_dry_run_with_unreadable_catalog_state_fails(case: Case) -> None:
    """The plan still prints, with UNKNOWN lines, but a dry run that could not read the catalog proves nothing and must not end well."""
    DEFECTS.add("plan_unreadable")
    for phase in ("pin", "build", "validate", "verify", "export"):
        require(case.phase("silver", phase, extra=["--dry-run"]) == 0, case.err)
    case.out = ""
    require(case.phase("silver", "publish", extra=["--dry-run"]) != 0, "a dry publish with unknown catalog state ended well")
    require("UNKNOWN" in case.out and "CATALOG" in case.out and DRY_PLAN_PREFIX in case.out, "the plan was not printed with its unknown lines")
    require("unknown catalog state" in case.err, case.err)
    require(not writes(), "the dry run wrote to the shared catalog")


def case_dry_run_features_skips_feast(case: Case) -> None:
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7, case.err)
    before = len(writes())
    require(case.chain("features", extra=["--dry-run"]) == [0] * 7, case.err)
    require(len(writes()) == before and "feast" not in kinds(), kinds())


def case_dry_run_flags_a_committed_run(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    case.out = ""
    require(case.chain("silver", label="again", extra=["--dry-run"]) == [0] * 7, case.err)
    plan = json.loads(case.out.split("DRY_RUN_PLAN ", 1)[1].splitlines()[0])
    require(plan["blocked"] and plan["runs_table"]["action"] == "refused", plan)
    require(plan["summary"]["unchanged"] == plan["summary"]["tables"], plan["summary"])


def case_dry_run_from_the_environment(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    before = len(writes())
    with mock.patch.dict(os.environ, {"LAYER_DRY_RUN": "1"}):
        require(case.chain("gold") == [0] * 7, case.err)
    require(len(writes()) == before, "LAYER_DRY_RUN=1 behaves as --dry-run")


RELEASE_RUN = "silver_5f607182"  # the run of a release launch: its own ID, never the features run it releases
RELEASE_ENVIRONMENT = {"LAYER_PHASE": "release", "RELEASE_MODEL": "m2", "FEATURES_RUN": FEATURES_RUN}


def release_phase(case: Case, phase: str = "feast", layer: str = "features", extra: Sequence[str] = (), **changes: str) -> int:
    """One phase of a release launch: the variables the launch gives the containers of the features task, changed by ``changes``. The feast container runs the
    release (``feast`` is the default phase). No run before it: the release has no pin and no run folder of its own to rely on."""
    with mock.patch.dict(os.environ, {**RELEASE_ENVIRONMENT, **changes}):
        return case.phase(layer, phase, label="release", run=RELEASE_RUN, extra=extra)


def case_release_phase_releases_the_run_the_launch_names(case: Case) -> None:
    require(release_phase(case) == 0, case.err)
    released = [item for item in writes() if item["kind"] == "release"]
    require(
        released == [{"kind": "release", "model": "m2", "features_run": FEATURES_RUN, "mode": "real", "run": RELEASE_RUN}],
        f"the release module was not run once for the model and the features run of the launch: {released}",
    )
    require(kinds() == ["release"], f"the release wrote something else: {kinds()}")


def case_release_phase_runs_only_when_the_launch_asks(case: Case) -> None:
    """A features build applies Feast in its feast container and never releases or reloads, even when the release variables hold values."""
    require(case.chain("silver") == [0] * 7 and case.chain("gold") == [0] * 7, case.err)
    with mock.patch.dict(os.environ, {"LAYER_PHASE": "", "RELEASE_MODEL": "m2", "FEATURES_RUN": FEATURES_RUN}):
        require(case.chain("features") == [0] * 7, case.err)
    require(kinds().count("feast") == 2, f"the feast container of a build did not apply Feast: {kinds()}")
    require(not {"release", "reload"} & set(kinds()), f"a features build released or reloaded a model set's online load: {kinds()}")


def case_a_release_launch_skips_every_build_phase(case: Case) -> None:
    builds = [phase for phase in layer_run.PHASES["features"] if phase != layer_run.RELEASE_RUNNER]
    require(layer_run.PHASES["features"][-1] == layer_run.RELEASE_RUNNER and len(builds) == 6, layer_run.PHASES["features"])
    for phase in builds:
        require(release_phase(case, phase) == 0, f"{phase}: {case.err}")
    require(kinds() == [], f"a build phase worked in a release launch: {kinds()}")
    require(not list((case.root / "release_features").rglob("*.json")), "a build phase left a record in a release launch")
    require(case.out.count("skipped") == len(builds), case.out)


def case_a_release_without_its_model_or_run_fails_by_name(case: Case) -> None:
    for name, value in (("RELEASE_MODEL", ""), ("FEATURES_RUN", ""), ("FEATURES_RUN", "latest")):
        case.err = ""
        require(release_phase(case, **{name: value}) != 0 and name in case.err, f"{name}={value!r}: {case.err}")
    require(kinds() == [], f"a release that names no model or run released something: {kinds()}")


def case_a_refused_release_fails_the_phase(case: Case) -> None:
    DEFECTS.add("release_fails")
    require(release_phase(case) != 0 and "online_release" in case.err and "release" in case.err, case.err)
    require(kinds() == [], f"a refused release wrote something: {kinds()}")


def case_a_dry_release_loads_nothing(case: Case) -> None:
    require(release_phase(case, extra=["--dry-run"]) == 0, case.err)
    require(kinds() == [] and "dry_run" in case.out, f"{kinds()} {case.out}")


def case_layer_phase_names_one_phase_of_a_features_task(case: Case) -> None:
    require(release_phase(case, LAYER_PHASE="bogus") != 0 and "LAYER_PHASE" in case.err, case.err)
    for layer, phase in (("silver", "pin"), ("gold", "pin"), ("silver", "build"), ("gold", "build")):
        case.err = ""
        require(release_phase(case, phase, layer) != 0 and "LAYER_PHASE" in case.err, f"{layer} {phase} took a release launch's phase: {case.err}")
    case.err = ""
    require(release_phase(case, "release") != 0 and "invalid choice" in case.err, f"release is a launch name, no phase of its own: {case.err}")
    require(kinds() == [], f"{kinds()}")


RELOAD_ENVIRONMENT = {"LAYER_PHASE": "reload", "RELEASE_MODEL": "m2", "FEATURES_RUN": ""}


def reload_phase(case: Case, phase: str = "feast", layer: str = "features", extra: Sequence[str] = (), **changes: str) -> int:
    """One phase of a reload launch (``host_session start``): the feast container of the features task runs the reload of the model set. The launch
    names no features run, because the reload picks the run of each set itself."""
    with mock.patch.dict(os.environ, {**RELOAD_ENVIRONMENT, **changes}):
        return case.phase(layer, phase, label="reload", run=RELEASE_RUN, extra=extra)


def case_reload_phase_reloads_the_set_the_launch_names(case: Case) -> None:
    require(reload_phase(case) == 0, case.err)
    reloaded = [item for item in writes() if item["kind"] == "reload"]
    require(
        reloaded == [{"kind": "reload", "model": "m2", "launch_run": RELEASE_RUN, "mode": "real", "run": RELEASE_RUN}],
        f"the reload module was not run once for the model set and the run of the launch: {reloaded}",
    )
    require(kinds() == ["reload"], f"the reload wrote something else: {kinds()}")


def case_a_reload_launch_skips_every_build_phase(case: Case) -> None:
    builds = [phase for phase in layer_run.PHASES["features"] if phase != layer_run.RELEASE_RUNNER]
    for phase in builds:
        require(reload_phase(case, phase) == 0, f"{phase}: {case.err}")
    require(kinds() == [], f"a build phase worked in a reload launch: {kinds()}")
    require(case.out.count("skipped") == len(builds), case.out)


def case_a_reload_without_its_model_fails_by_name(case: Case) -> None:
    require(reload_phase(case, RELEASE_MODEL="") != 0 and "RELEASE_MODEL" in case.err, case.err)
    require(kinds() == [], f"a reload that names no model set loaded something: {kinds()}")


def case_a_refused_reload_fails_the_phase(case: Case) -> None:
    DEFECTS.add("reload_fails")
    require(reload_phase(case) != 0 and "online_reload" in case.err, case.err)
    require(kinds() == [], f"a refused reload wrote something: {kinds()}")


def case_a_dry_reload_loads_nothing(case: Case) -> None:
    require(reload_phase(case, extra=["--dry-run"]) == 0, case.err)
    require(kinds() == [] and "dry_run" in case.out, f"{kinds()} {case.out}")


def case_a_reload_launch_names_the_features_task_only(case: Case) -> None:
    for layer, phase in (("silver", "pin"), ("gold", "pin")):
        case.err = ""
        require(reload_phase(case, phase, layer) != 0 and "LAYER_PHASE" in case.err, f"{layer} {phase} took a reload launch's phase: {case.err}")
    require(kinds() == [], f"{kinds()}")


def case_phase_not_in_layer(case: Case) -> None:
    require(case.phase("gold", "verify") != 0 and "not a phase of gold" in case.err, case.err)
    require(case.phase("features", "verify") != 0, case.err)
    require(case.phase("silver", "feast") != 0, case.err)
    require(case.phase("silver", "maintain") != 0 and case.phase("features", "maintain") != 0, case.err)


GOLD_OTHER = "gold_5e6f7a8b"  # a second gold run of the same layer and namespace
LEASE_WAIT = 1.0  # about how long a case's lease wait lasts: the task deadline is this much plus the reserve from now (whole seconds, so +-0.5 s)
LEASE_RESERVE = 5.0  # the wait reserve of the cases: the publish phase still has this long before its task deadline when the wait ends
HELD_FIELDS = {"layer": "gold", "token": "f" * 32}


def lease_key(name: str) -> str:
    return f"{LEASE_PREFIX}{name}.json"


def lease_document(name: str) -> dict[str, Any] | None:
    found = LOCKS[0].objects.get(lease_key(name))
    return None if found is None else json.loads(found[0])


def plant_lease(name: str, run: str, expires_at: float) -> None:
    """A lease object as another run left it: held until ``expires_at`` (a past time is a crashed holder)."""
    document = {**HELD_FIELDS, "run_id": run, "expires_at": expires_at, "expires_utc": datetime.fromtimestamp(expires_at, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}
    LOCKS[0].put_object(Key=lease_key(name), Body=json.dumps(document).encode())


@contextlib.contextmanager
def short_lease_wait() -> Iterator[None]:
    """A task deadline close enough that the lease wait, which is what is left of it less the reserve, lasts about ``LEASE_WAIT`` seconds."""
    with (
        mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
        mock.patch.dict(os.environ, launch_deadline(LEASE_WAIT + LEASE_RESERVE)),
    ):
        yield


def gold_up_to_publish(case: Case, label: str = "w", run: str = GOLD_RUN) -> None:
    for phase in ("pin", "build", "validate", "export"):
        require(case.phase("gold", phase, label=label, run=run) == 0, (run, phase, case.err))


def steps_of(run: str) -> list[str]:
    return [step for owner, step in PUBLISH_CALLS if owner == run]


def case_lease_a_second_run_of_the_layer_waits_then_fails_by_name(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    until = time.time() + 3600
    plant_lease("gold", GOLD_RUN, until)
    started = time.monotonic()
    with short_lease_wait():
        code = case.phase("gold", "publish", label="b", run=GOLD_OTHER)
    waited = time.monotonic() - started
    require(code != 0 and "step publish" in case.err, case.err)
    expiry = (lease_document("gold") or {}).get("expires_utc", "?")
    require(GOLD_RUN in case.err and expiry in case.err, f"the failure names the holder and its expiry: {case.err}")
    require(LEASE_WAIT - 0.6 <= waited < LEASE_WAIT + 10, f"the run waited the bounded time and no longer: {waited:.2f} s")
    require(steps_of(GOLD_OTHER) == [], f"no publish step of the waiting run started: {PUBLISH_CALLS}")
    require((lease_document("gold") or {}).get("run_id") == GOLD_RUN, "the holder's lease is untouched")


def case_lease_wait_ends_at_the_task_deadline(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    plant_lease("gold", GOLD_RUN, time.time() + 3600)
    started = time.monotonic()
    with mock.patch.dict(os.environ, launch_deadline(3)):
        code = case.phase("gold", "publish", label="b", run=GOLD_OTHER)
    waited = time.monotonic() - started
    require(code != 0 and GOLD_RUN in case.err and "waited" in case.err, f"the wait ends at the task deadline and names the holder: {case.err}")
    require(waited < 10, f"the wait did not outlast the task deadline: {waited:.1f} s")
    require(steps_of(GOLD_OTHER) == [], PUBLISH_CALLS)


def case_lease_of_a_crashed_run_is_taken_over_and_ends_at_the_task_deadline(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    deadline = time.time() + 1000
    held: list[dict[str, Any] | None] = []
    AFTER_STEP[(GOLD_RUN, "candidates")] = lambda: held.append(lease_document("gold"))
    with mock.patch.dict(os.environ, launch_deadline(1000)):
        require(case.phase("gold", "publish") == 0, case.err)
    lease = held[0] or {}
    margin = layer_run.STEP_GRACE_SECONDS + getattr(layer_run, "LEASE_STOP_MARGIN_SECONDS", 0)
    require(lease.get("run_id") == GOLD_RUN and lease.get("layer") == "gold", f"the expired lease was taken over by this run: {lease}")
    require(abs(float(lease.get("expires_at", 0)) - (deadline + margin)) < 3, f"the lease ends at the task deadline plus the stop margin: {lease}, {deadline}")
    require(set(lease) >= {"run_id", "layer", "token", "expires_at", "expires_utc"}, lease)
    takeover = [conditions for kind, key, conditions in LOCKS[0].calls if kind == "put" and key == lease_key("gold") and "IfMatch" in conditions]
    require(len(takeover) >= 1, f"the takeover replaced the lease at the version read: {LOCKS[0].calls}")


class OrderedLeaseS3(FakeS3):
    """The bucket as one run's client sees it, in a forced order: both runs read the expired lease before either replaces it (``both_read``), and every
    later read and the takeover write of run B wait until run A's takeover write has ended (``a_took_over``)."""

    def __init__(self, who: str, both_read: threading.Barrier, a_took_over: threading.Event) -> None:
        self.who, self.both_read, self.a_took_over, self.reads = who, both_read, a_took_over, 0

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        self.reads += 1
        if self.who == "b" and self.reads > 1:
            self.a_took_over.wait(10)
        found = super().get_object(Bucket, Key)
        if self.reads == 1:
            self.both_read.wait()
        return found

    def put_object(self, Bucket: str, Key: str, Body: bytes | str, IfNoneMatch: str = "", **conditions: str) -> dict[str, Any]:
        takeover = "IfMatch" in conditions and b'"expires_at": 0' not in (Body.encode() if isinstance(Body, str) else Body)
        if self.who == "b" and takeover:
            self.a_took_over.wait(10)
        try:
            return super().put_object(Bucket, Key, Body, IfNoneMatch, **conditions)
        finally:
            if self.who == "a" and takeover:
                self.a_took_over.set()


def case_lease_two_runs_that_read_one_expired_lease_one_wins(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "a", GOLD_RUN)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    both_read, a_took_over = threading.Barrier(2, timeout=10), threading.Event()
    outcomes: dict[str, str] = {}

    def take(label: str, run: str) -> None:
        job = Job("gold", run, "real", case.work("gold", label) / "code", code_run=CODE_RUN)
        try:
            with layer_run.publish_lease(job, BUCKET, OrderedLeaseS3(label, both_read, a_took_over)):
                outcomes[run] = "won"
                time.sleep(LEASE_WAIT * 3)
        except StepError as error:
            outcomes[run] = f"refused: {error}"

    with short_lease_wait():
        threads = [threading.Thread(target=take, args=item) for item in (("a", GOLD_RUN), ("b", GOLD_OTHER))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
    require(a_took_over.is_set(), "run A replaced the expired lease")
    require(outcomes.get(GOLD_RUN) == "won" and outcomes.get(GOLD_OTHER, "").startswith("refused"), f"exactly one run holds the lease: {outcomes}")


def case_lease_released_after_success_kept_after_a_failing_write_step(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    require(case.phase("gold", "publish") == 0, case.err)
    released = lease_document("gold") or {}
    require(released.get("expires_at") == 0, f"a passing publish releases its lease: {released}")
    gold_up_to_publish(case, "b", GOLD_OTHER)
    DEFECTS.add("reconcile_fingerprint")
    with short_lease_wait():
        require(case.phase("gold", "publish", label="b", run=GOLD_OTHER) != 0 and "fingerprint" in case.err, case.err)
    kept = lease_document("gold") or {}
    require(kept.get("run_id") == GOLD_OTHER and float(kept.get("expires_at", 0)) > time.time(), f"a failed write step keeps the lease to its expiry: {kept}")
    require("gold publish lease stays held" in case.err and kept.get("expires_utc", "?") in case.err, f"the log names the kept lease: {case.err}")
    require(not any(run == GOLD_OTHER for run in (row["run_id"] for row in model("publish_runs.json", []))), "the failed run wrote no row")


def case_lease_an_alarm_during_a_write_step_keeps_the_lease(case: Case) -> None:
    """Review round 5, finding 2: the task deadline passes while a write step runs. A catalog write that step sent can still land, so the lease stays held
    until its own expiry (the task deadline plus the stop margin) and the log names it; a refusal before any write step releases it (see the input check
    under the lease)."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    AFTER_STEP[(GOLD_RUN, "reconcile")] = functools.partial(time.sleep, 10)  # the reconcile step still runs when the task deadline passes
    with mock.patch.object(layer_run, "kill_descendants", lambda: None), mock.patch.dict(os.environ, launch_deadline(3)):
        code = case.phase("gold", "publish")
    require(code != 0 and "task deadline passed" in case.err, case.err)
    require(steps_of(GOLD_RUN) == ["candidates", "reconcile"], f"no step ran after the alarm: {PUBLISH_CALLS}")
    kept = lease_document("gold") or {}
    require(kept.get("run_id") == GOLD_RUN and float(kept.get("expires_at", 0)) > time.time(), f"the alarm left the lease held to its expiry: {kept}")
    require("gold publish lease stays held" in case.err and kept.get("expires_utc", "?") in case.err, f"the log names the kept lease: {case.err}")


def case_lease_a_failed_release_hides_no_result(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)

    def refuse_writes() -> None:
        LOCKS[0].fail_put = True

    AFTER_STEP[(GOLD_RUN, "commit")] = refuse_writes
    require(case.phase("gold", "publish") == 0 and "publish acceptance passed" in case.out, case.err)
    require("lease" in case.err and "not released" in case.err, f"the failed release is reported: {case.err}")
    LOCKS[0].fail_put = False
    gold_up_to_publish(case, "b", GOLD_OTHER)
    STAGED_VERSION[0] = "2"  # a refusal before any write step, which releases the lease
    real_check = layer_run.check_input_objects

    def refuse_writes_then_check(job: Job, bucket: str, client: Any) -> None:
        refuse_writes()
        real_check(job, bucket, client)

    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    case.err = ""
    with short_lease_wait(), mock.patch.object(layer_run, "check_input_objects", refuse_writes_then_check):
        require(case.phase("gold", "publish", label="b", run=GOLD_OTHER) != 0, case.err)
    require("staged input object changed" in case.err and "not released" in case.err, f"the refusal stays the result: {case.err}")


def case_lease_keys_of_other_layers_and_namespaces_block_nothing(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    for name in ("silver", "features", "gold_e2e", "silver_e2e", "features_e2e"):
        plant_lease(name, "silver_99999999", time.time() + 3600)
    held: list[dict[str, Any] | None] = []
    AFTER_STEP[(GOLD_RUN, "candidates")] = lambda: held.append(lease_document("gold"))
    started = time.monotonic()
    with short_lease_wait():
        require(case.phase("gold", "publish") == 0, case.err)
    require(time.monotonic() - started < LEASE_WAIT, "the gold run did not wait for another key")
    require(bool(held) and (held[0] or {}).get("run_id") == GOLD_RUN, f"the gold run held the gold key: {held}")
    require(all((lease_document(name) or {}).get("run_id") == "silver_99999999" for name in ("silver", "gold_e2e")), "other keys are untouched")


def case_lease_lost_between_steps_stops_before_the_commit(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)

    def replace_token() -> None:
        stored = lease_document("gold") or {}
        LOCKS[0].put_object(Key=lease_key("gold"), Body=json.dumps({**stored, "token": "0" * 32, "run_id": GOLD_OTHER}).encode())

    AFTER_STEP[(GOLD_RUN, "backup")] = replace_token
    require(case.phase("gold", "publish") != 0, case.err)
    require("lease" in case.err and GOLD_OTHER in case.err, f"the run names the lost lease and its new holder: {case.err}")
    require(steps_of(GOLD_RUN) == ["candidates", "reconcile", "backup"], f"the run stopped before the commit step: {PUBLISH_CALLS}")
    require(not any(row["run_id"] == GOLD_RUN for row in model("publish_runs.json", [])), "no row was written")
    require((lease_document("gold") or {}).get("token") == "0" * 32, "a run that lost the lease does not release the new holder's lease")


def case_lease_gold_maintenance_takes_the_gold_lease(case: Case) -> None:
    require(case.chain("silver") == [0] * 7, case.err)
    codes = [case.phase("gold", phase) for phase in layer_run.PHASES["gold"][:-1]]
    require(codes == [0] * 6, (codes, case.err))
    plant_lease("gold", GOLD_OTHER, time.time() + 3600)
    with short_lease_wait():
        require(case.phase("gold", "maintain") != 0 and GOLD_OTHER in case.err, case.err)
    require("maintenance" not in kinds(), "maintenance did not run beside a held gold lease")
    plant_lease("gold", GOLD_OTHER, time.time() - 1)
    require(case.phase("gold", "maintain") == 0, case.err)
    require(kinds().count("maintenance") == 1, kinds())
    seen = MAINTAIN_LEASES
    require(bool(seen) and (seen[0] or {}).get("run_id") == GOLD_RUN, f"maintenance ran under this run's gold lease: {seen}")
    require((lease_document("gold") or {}).get("expires_at") == 0, "maintenance released the lease")


def case_lease_r1_a_second_run_cannot_publish_inside_the_first_runs_commit(case: Case) -> None:
    """Review round 4, R1: run A has passed its final checks and pauses before its row; run B of the same layer must not publish in that window."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "a", GOLD_RUN)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    inside: list[int] = []

    def second_run() -> None:
        with short_lease_wait():
            inside.append(case.phase("gold", "publish", label="b", run=GOLD_OTHER))

    BEFORE_ROW[GOLD_RUN] = second_run
    require(case.phase("gold", "publish", label="a", run=GOLD_RUN) == 0, case.err)
    require(bool(inside) and inside[0] != 0 and GOLD_RUN in case.err, f"run B was refused while A held the lease: {inside}, {case.err}")
    require(steps_of(GOLD_OTHER) == [], f"run B started no publish step inside A's commit: {PUBLISH_CALLS}")
    require(case.phase("gold", "publish", label="b", run=GOLD_OTHER) == 0, case.err)
    gold_rows = [row["run_id"] for row in model("publish_runs.json", []) if row["layer"] == "gold"]
    require(gold_rows == [GOLD_RUN, GOLD_OTHER], f"the ledger names the runs in commit order: {gold_rows}")


FEATURES_OTHER = "features_9a8b7c6d"  # a run of the features layer that holds the features lease


def case_lease_inputs_that_change_during_the_wait_stop_the_publish(case: Case) -> None:
    """Review round 5, finding 3: a model set waits for the features lease while the holder publishes and changes a table the set read. The input checks
    run once the lease is held, so the set refuses by name, runs no step and releases the lease, which it took before any write."""
    sets_up_to(case, ["m1"])
    plant_lease("features", FEATURES_OTHER, time.time() + 3600)

    def holder_publishes_and_releases() -> None:
        bucket_write("lakehouse/features/feature_matrix_hospital/data/new.parquet")
        LOCKS[0].put_object(Key=lease_key("features"), Body=json.dumps({"token": "f" * 32, "expires_at": 0, "released": True}).encode())

    holder = threading.Timer(0.5, holder_publishes_and_releases)
    before = len(writes())
    with (
        mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
        mock.patch.object(layer_run, "LEASE_POLL_SECONDS", 0.1, create=True),
        mock.patch.dict(os.environ, launch_deadline(LEASE_RESERVE + 4)),
    ):
        holder.start()
        try:
            code = case.set_phase("m1", "publish")
        finally:
            holder.join(10)
    require(code != 0 and "input version changed" in case.err and "feature_matrix_hospital" in case.err, f"the set refused by name: {case.err}")
    require(steps_of(SET_RUNS["m1"]) == [] and len(writes()) == before and not committed_sets(), f"no step ran after the inputs changed: {PUBLISH_CALLS}")
    lease = lease_document("features") or {}
    require(lease.get("expires_at") == 0 and lease.get("token") not in (None, "f" * 32), f"the set took the lease and released it: {lease}")


class StalledCreateS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket whose second create of the lease (``IfNoneMatch``) gets no answer for ``STALL_SECONDS``, as a stalled S3 request would."""

    def __init__(self) -> None:
        super().__init__()
        self.creates = 0

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        if kwargs.get("IfNoneMatch") == "*":
            self.creates += 1
            if self.creates == 2:
                time.sleep(STALL_SECONDS)
        return super().put_object(**kwargs)


STALL_SECONDS = 4.0  # longer than the case's lease wait and shorter than its reserve: only the acquisition deadline can end the stalled call in time


def case_lease_a_stalled_s3_call_ends_at_the_acquisition_deadline(case: Case) -> None:
    """Review round 5, finding 5: one S3 call of the wait stalls. The acquisition deadline ends it, so the wait lasts about as long as it may and the
    refusal still names the holder that an earlier read saw."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    LOCKS[0] = StalledCreateS3()
    plant_lease("gold", GOLD_RUN, time.time() + 3600)
    started = time.monotonic()
    with short_lease_wait(), mock.patch.object(layer_run, "LEASE_POLL_SECONDS", 0.2, create=True):
        code = case.phase("gold", "publish", label="b", run=GOLD_OTHER)
    waited = time.monotonic() - started
    require(isinstance(LOCKS[0], StalledCreateS3) and LOCKS[0].creates >= 2, "the second create of the lease stalled")
    require(code != 0 and GOLD_RUN in case.err, f"the refusal names the holder seen before the stalled call: {case.err}")
    require(waited < LEASE_WAIT + 2, f"the stalled call ended at the acquisition deadline: the wait took {waited:.2f} s")
    require("a lease write of this run may have landed" in case.err, f"the unanswered create may still land, and the refusal says so: {case.err}")
    require(steps_of(GOLD_OTHER) == [], f"no publish step started: {PUBLISH_CALLS}")


class LostAnswerS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket that takes the create of the lease and then closes the connection before its answer."""

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        reply = super().put_object(**kwargs)
        if kwargs.get("IfNoneMatch") == "*":
            raise ConnectionClosedError(endpoint_url="stand-in")
        return reply


def case_lease_a_create_that_loses_its_connection_warns_of_the_write(case: Case) -> None:
    """S3 takes the create of the lease and the connection closes before the answer. The refusal says that the write may have landed, as it did here."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = LostAnswerS3()
    code = zero_wait_publish(case)
    require((lease_document("gold") or {}).get("run_id") == GOLD_RUN, "the create landed")
    require(code != 0 and "a lease write of this run may have landed" in case.err, f"the refusal warns of the write: {case.err}")
    require(steps_of(GOLD_RUN) == [], f"no publish step started: {PUBLISH_CALLS}")


class RetriedPutS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket for a client that tries a write again: the first lease write lands, its answer is lost and the second try is refused. With
    ``unread`` the first read after that write fails as well."""

    def __init__(self, unread: bool = False) -> None:
        super().__init__()
        self.unread = unread
        self.landed = False

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        answer = super().put_object(**kwargs)
        if self.landed or not kwargs["Key"].startswith(f"{layer_run.LEASE_PREFIX}/"):
            return answer
        self.landed = True
        return super().put_object(**kwargs)

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.landed and self.unread:
            self.unread = False
            raise catalog_setup_stand_in.refusal("ServiceUnavailable", "GetObject")
        return super().get_object(**kwargs)


def case_lease_a_landed_write_that_is_refused_on_retry_is_the_runs_own(case: Case) -> None:
    """The run's own lease write lands, its answer is lost and the client's second try is refused. The run reads its own token, holds the lease and
    publishes; it does not wait for itself. This holds for the create, for the takeover of an expired lease and when the read after the takeover fails."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    for name, expired, unread in (("create", False, False), ("takeover", True, False), ("takeover, unread", True, True)):
        LOCKS[0] = bucket = RetriedPutS3(unread)
        PUBLISH_CALLS.clear()
        if expired:
            bucket.landed = True
            plant_lease("gold", "gold_deadbeef", time.time() - 1)
            bucket.landed = False
        with (
            mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
            mock.patch.dict(os.environ, launch_deadline(LEASE_RESERVE + 8)),
        ):
            code = case.phase("gold", "publish")
        require(bucket.landed, f"{name}: the lease write landed and was refused on the second try")
        require(code == 0, f"{name}: the run published under its own lease: {case.err}")
        require(steps_of(GOLD_RUN) == ["candidates", "reconcile", "backup", "commit"], f"{name}: {PUBLISH_CALLS}")
        require((lease_document("gold") or {}).get("released") is True, f"{name}: the lease was released: {lease_document('gold')}")


class StalledReadS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket that refuses every create of the held lease and gives the second read of it no answer for ``STALL_SECONDS``."""

    def __init__(self) -> None:
        super().__init__()
        self.reads = 0

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        self.reads += 1
        if self.reads == 2:
            time.sleep(STALL_SECONDS)
        return super().get_object(**kwargs)


def case_lease_a_stalled_read_after_refused_writes_warns_of_no_write(case: Case) -> None:
    """Every conditional write of the wait was refused and the last read of the lease gets no answer. No write of this run can land later, so the refusal
    names the holder and the acquisition deadline and does not warn of a write."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case, "b", GOLD_OTHER)
    LOCKS[0] = StalledReadS3()
    plant_lease("gold", GOLD_RUN, time.time() + 3600)
    with short_lease_wait(), mock.patch.object(layer_run, "LEASE_POLL_SECONDS", 0.2, create=True):
        code = case.phase("gold", "publish", label="b", run=GOLD_OTHER)
    require(isinstance(LOCKS[0], StalledReadS3) and LOCKS[0].reads == 2, "the second read of the lease stalled")
    require(code != 0 and GOLD_RUN in case.err and "acquisition deadline" in case.err, f"the refusal names the holder and the deadline: {case.err}")
    require("may have landed" not in case.err, f"the refusal warns of a write although every write was refused: {case.err}")
    require((lease_document("gold") or {}).get("run_id") == GOLD_RUN, "the holder's lease is untouched")
    require(steps_of(GOLD_OTHER) == [], f"no publish step started: {PUBLISH_CALLS}")


class LostTakeoversS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket where another run wins each of the first ``LOST_TAKEOVERS`` takeovers of an expired lease and releases it at once: the lease is free
    again every time, at a new version."""

    def __init__(self) -> None:
        super().__init__()
        self.takeovers = 0

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        body = kwargs.get("Body", b"")
        if "IfMatch" in kwargs and b'"expires_at": 0' not in (body.encode() if isinstance(body, str) else body):
            self.takeovers += 1
            if self.takeovers <= LOST_TAKEOVERS:
                released = {"run_id": f"gold_0000000{self.takeovers}", "token": "e" * 32, "expires_at": 0, "released": True}
                super().put_object(Key=kwargs["Key"], Body=json.dumps(released).encode())
        return super().put_object(**kwargs)


LOST_TAKEOVERS = 5  # more than the three takeovers that one acquisition tried before


def case_lease_lost_takeovers_retry_until_the_deadline(case: Case) -> None:
    """Review round 5, finding 6: other runs win several takeovers of a free lease in a row. The run keeps trying, after a short pause each time, until it
    holds the lease or the wait ends; it never waits out the deadline on a lease that is free."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = LostTakeoversS3()
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    with (
        mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
        mock.patch.dict(os.environ, launch_deadline(LEASE_RESERVE + 8)),
    ):
        code = case.phase("gold", "publish")
    require(isinstance(LOCKS[0], LostTakeoversS3) and LOCKS[0].takeovers == LOST_TAKEOVERS + 1, f"the run lost {LOST_TAKEOVERS} takeovers, then won one")
    require(code == 0, f"the run published once it held the free lease: {case.err}")
    require(steps_of(GOLD_RUN) == ["candidates", "reconcile", "backup", "commit"], PUBLISH_CALLS)


class WonTakeoverS3(catalog_setup_stand_in.FakeS3):
    """The lease bucket where run ``GOLD_OTHER`` takes over the expired lease just before this run's takeover write: that write's version condition
    fails. With ``stall_after_loss`` every read after the lost write gets no answer for ``STALL_SECONDS``. With ``alarm_after_loss`` the task deadline
    alarm goes off during that read."""

    def __init__(self, stall_after_loss: bool = False, released_winner: bool = False, alarm_after_loss: bool = False) -> None:
        super().__init__()
        self.stall_after_loss, self.released_winner, self.alarm_after_loss = stall_after_loss, released_winner, alarm_after_loss
        self.lost, self.failed_read = False, False
        self.taken_by: list[str | None] = []  # the run of every lease write that landed

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        body = kwargs.get("Body", b"")
        raw = body.encode() if isinstance(body, str) else body
        if "IfMatch" in kwargs and b'"expires_at": 0' not in raw and not self.lost:
            self.lost = True
            expires = 0 if self.released_winner else time.time() + 3600
            winner = {**HELD_FIELDS, "run_id": GOLD_OTHER, "expires_at": expires, "expires_utc": "2099-01-01T00:00:00Z"}
            super().put_object(Key=kwargs["Key"], Body=json.dumps(winner).encode())
        reply = super().put_object(**kwargs)
        self.taken_by.append(json.loads(raw).get("run_id"))
        return reply

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.lost and self.alarm_after_loss:
            signal.pthread_kill(threading.main_thread().ident or 0, signal.SIGALRM)
            time.sleep(1)
        if self.lost and self.stall_after_loss:
            time.sleep(STALL_SECONDS)
        if self.lost and self.released_winner and not self.failed_read:
            self.failed_read = True
            raise catalog_setup_stand_in.refusal("ServiceUnavailable", "GetObject")
        return super().get_object(**kwargs)


def zero_wait_publish(case: Case, attempt: float = 10.0) -> int:
    """The gold publish with a task deadline inside the wait reserve: the run gets one acquisition attempt of at most ``attempt`` seconds and no wait."""
    with (
        mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
        mock.patch.object(layer_run, "LEASE_ATTEMPT_SECONDS", attempt, create=True),
        mock.patch.dict(os.environ, launch_deadline(LEASE_RESERVE - 2)),
    ):
        return case.phase("gold", "publish")


def case_lease_a_lost_takeover_with_zero_wait_names_the_winner(case: Case) -> None:
    """Review round 6, finding 3: with no wait left, another run's conditional write beats this run's takeover of an expired lease. The refusal names
    the run that now holds the lease, read in the rest of the acquisition window, and not the expired holder whose version was just replaced."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = WonTakeoverS3()
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    code = zero_wait_publish(case)
    require(isinstance(LOCKS[0], WonTakeoverS3) and LOCKS[0].lost, "the run's takeover write lost to another run's")
    require(code != 0 and GOLD_OTHER in case.err and "gold_deadbeef" not in case.err, f"the refusal names the winner, not the expired holder: {case.err}")
    require(steps_of(GOLD_RUN) == [], f"no publish step started: {PUBLISH_CALLS}")
    require((lease_document("gold") or {}).get("run_id") == GOLD_OTHER, "the winner's lease is untouched")


def case_lease_an_unreadable_winner_is_reported_unknown(case: Case) -> None:
    """Review round 6, finding 3: as above, but the read of the winner stalls until the acquisition window ends. The refusal reports the holder as
    unknown and does not name the expired holder. The window (``attempt``) ends well before the task deadline, so the store deadline ends the read and
    not the task alarm."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = WonTakeoverS3(stall_after_loss=True)
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    started = time.monotonic()
    code = zero_wait_publish(case, attempt=1.0)
    waited = time.monotonic() - started
    require(isinstance(LOCKS[0], WonTakeoverS3) and LOCKS[0].lost, "the run's takeover write lost to another run's")
    require(code != 0 and "unknown" in case.err and "gold_deadbeef" not in case.err, f"the refusal reports the holder as unknown: {case.err}")
    require(waited < STALL_SECONDS + 3, f"the stalled read ended at the acquisition deadline: {waited:.2f} s")
    require(steps_of(GOLD_RUN) == [], f"no publish step started: {PUBLISH_CALLS}")


def case_lease_an_alarm_while_the_winner_is_read_is_the_task_deadline(case: Case) -> None:
    """The task deadline passes while the run reads the winner of a lost takeover. The run stops for the task deadline, and it does not report an unknown
    holder."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = WonTakeoverS3(alarm_after_loss=True)
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    with mock.patch.object(layer_run, "kill_descendants", lambda: None):
        code = zero_wait_publish(case)
    require(isinstance(LOCKS[0], WonTakeoverS3) and LOCKS[0].lost, "the run's takeover write lost to another run's")
    require(code != 0 and "the task deadline passed during the phase" in case.err, f"the refusal names the task deadline: {case.err}")
    require("unknown run" not in case.err, f"the refusal names no unknown holder: {case.err}")
    require(steps_of(GOLD_RUN) == [], f"no publish step started: {PUBLISH_CALLS}")


def case_lease_a_failed_read_after_a_lost_takeover_keeps_trying(case: Case) -> None:
    """Review round 7, finding 1: another run wins this run's takeover of an expired lease and releases it at once, and the one read that follows the lost
    write fails (ServiceUnavailable). That read only names the winner, so its failure must not end the wait: the run tries again and takes the released
    lease."""
    require(case.chain("silver") == [0] * 7, case.err)
    gold_up_to_publish(case)
    LOCKS[0] = WonTakeoverS3(released_winner=True)
    plant_lease("gold", "gold_deadbeef", time.time() - 1)
    with (
        mock.patch.object(layer_run, "LEASE_WAIT_RESERVE_SECONDS", LEASE_RESERVE, create=True),
        mock.patch.dict(os.environ, launch_deadline(LEASE_RESERVE + 8)),
    ):
        code = case.phase("gold", "publish")
    stand_in = LOCKS[0]
    if not isinstance(stand_in, WonTakeoverS3):
        raise AssertionError("the lease bucket is the won-takeover stand-in")
    require(stand_in.lost and stand_in.failed_read, "the takeover write lost and the read after it failed")
    require(GOLD_RUN in stand_in.taken_by, f"the run took the released lease: {stand_in.taken_by}; {case.err}")
    require(code == 0, f"the run published once it held the released lease: {case.err}")
    require(steps_of(GOLD_RUN) == ["candidates", "reconcile", "backup", "commit"], PUBLISH_CALLS)


def set_publish_arguments(case: Case, name: str) -> list[str]:
    """The arguments of the publish phase of one model set run, as ``Case.set_phase`` gives them."""
    work = case.work("features", name)
    return [
        "publish",
        *("--layer", "features", "--run", SET_RUNS[name], "--work", str(work), "--code-sha256", case.digest, "--code-run-id", CODE_RUN, "--bucket", BUCKET),
        *("--feature-set", name, "--input-run", BASE_RUN),
    ]


@contextlib.contextmanager
def no_task_alarm(job: Job) -> Iterator[None]:
    """The task deadline without its alarm: a signal handler can be set only in the main thread, and these publishes run in threads."""
    yield


def case_lease_three_model_sets_contend_and_publish_in_turn(case: Case) -> None:
    """Up to three model sets of the features layer publish at once and share the features lease (one namespace, one publish_runs ledger): each waits for
    the others' publishes and all three commit, one after another, none failing for its wait."""
    names = ["m1", "m2", "m3"]
    sets_up_to(case, names)
    for name in names:
        BEFORE_ROW[SET_RUNS[name]] = functools.partial(time.sleep, 0.5)  # a publish that holds the lease for a while
    codes: dict[str, int] = {}

    def publish(name: str) -> None:
        try:
            codes[name] = layer_run.main(set_publish_arguments(case, name))
        except SystemExit as stop:
            codes[name] = int(stop.code or 0)

    real_write, guard = layer_run.write_bucket_file, threading.Lock()

    def write_one_at_a_time(bucket: str) -> None:
        with guard:  # its temporary name holds the process ID, which the threads of one process share; each real task is its own process
            real_write(bucket)

    out, err = io.StringIO(), io.StringIO()
    with (
        mock.patch.object(layer_run, "task_deadline", no_task_alarm),
        mock.patch.object(layer_run, "LEASE_POLL_SECONDS", 0.05, create=True),
        mock.patch.object(layer_run, "write_bucket_file", write_one_at_a_time),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        threads = [threading.Thread(target=publish, args=(name,)) for name in names]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(120)
    case.err += err.getvalue()
    require(codes == dict.fromkeys(names, 0), f"every set published, none failed for its wait: {codes} {err.getvalue()[-600:]}")
    require(sorted(committed_sets()) == sorted(SET_RUNS[name] for name in names), committed_sets())
    order = [run for run, _ in PUBLISH_CALLS if run in {SET_RUNS[name] for name in names}]
    blocks = [run for index, run in enumerate(order) if index == 0 or order[index - 1] != run]
    require(len(blocks) == 3 and len(set(blocks)) == 3, f"each set ran its publish steps in one turn, never between another's: {blocks}")
    refused = [key for kind, key, conditions in LOCKS[0].calls if kind == "put" and conditions.get("IfNoneMatch") == "*"]
    require(len(refused) > 3, f"the sets contended for the one features lease: {len(refused)} attempts to create it")
    require("publish lease is held" not in err.getvalue(), err.getvalue())


def case_lease_a_fixture_publish_on_a_remote_catalog_is_refused(case: Case) -> None:
    """A fixture run without a local warehouse has no S3 client (only a real run gets one), so it could hold no lease: its publish and its maintenance fail
    by name before any step, and no lease object is written."""
    fixture = ["--mode", "publish_fixture"]
    warehouse = case.root / "local_warehouse"
    warehouse.mkdir()
    require(case.chain("silver", extra=[*fixture, "--local-warehouse", str(warehouse)]) == [0] * 7, case.err)
    for phase in ("pin", "build", "validate", "export"):
        require(case.phase("gold", phase, extra=fixture) == 0, (phase, case.err))
    with short_lease_wait():
        require(case.phase("gold", "publish", extra=fixture) != 0, f"a fixture publish on a remote catalog ran without a lease: {PUBLISH_CALLS}")
    require("gold_e2e publish lease" in case.err and "S3 client" in case.err, f"the refusal names the target and the missing client: {case.err}")
    require(steps_of(GOLD_RUN) == [], f"no publish step ran without a lease: {PUBLISH_CALLS}")
    with short_lease_wait():
        require(case.phase("gold", "maintain", extra=fixture) != 0 and "gold_e2e publish lease" in case.err, f"maintenance without a lease: {case.err}")
    require("maintenance" not in kinds(), "maintenance did not run without a lease")
    require(not [key for kind, key, _ in LOCKS[0].calls if kind == "put"], f"no lease object was written: {LOCKS[0].calls}")


HOLDER_SCRIPT = """
import os, signal, sys, time
from pathlib import Path
from scripts.lakehouse import layer_run
with layer_run.local_lease(Path(sys.argv[1]), sys.argv[2], sys.argv[3], wait=5.0):
    time.sleep(float(sys.argv[4]))
    os.kill(os.getpid(), signal.SIGKILL)
"""
HOLD_SECONDS = 6.0  # how long the holder process keeps the lock before it is killed with the lock still taken


def case_lease_local_warehouse_lock_holds_until_its_process_dies(case: Case) -> None:
    warehouse = case.root / "local_warehouse"
    warehouse.mkdir()
    fixture = ["--mode", "publish_fixture", "--local-warehouse", str(warehouse)]
    require(case.chain("silver", extra=fixture) == [0] * 7, case.err)
    for phase in ("pin", "build", "validate", "export"):
        require(case.phase("gold", phase, extra=fixture) == 0, (phase, case.err))
    repository = Path(__file__).resolve().parents[2]
    ended: list[Any] = []
    arguments = ["-c", HOLDER_SCRIPT, str(warehouse), "gold_e2e", GOLD_OTHER, str(HOLD_SECONDS)]
    holder = threading.Thread(target=lambda: ended.append(run_command(sys.executable, arguments, cwd=repository, timeout=60)))
    holder.start()
    lock_file = warehouse / layer_run.LOCAL_LEASE_FILE.format(name="gold_e2e")
    try:
        until = time.monotonic() + 30
        while time.monotonic() < until and not (lock_file.is_file() and lock_file.read_text() == GOLD_OTHER):
            time.sleep(0.05)
        require(lock_file.is_file() and lock_file.read_text() == GOLD_OTHER, "the holder process took the lock")
        with layer_run.local_lease(case.root / "other_warehouse", "gold_e2e", GOLD_RUN, wait=0):
            pass  # another warehouse's lock of the same target is taken at once
        with short_lease_wait():
            require(case.phase("gold", "publish", extra=fixture) != 0 and GOLD_OTHER in case.err, case.err)
        require(steps_of(GOLD_RUN) == [], f"no publish step ran beside the holder: {PUBLISH_CALLS}")
    finally:
        holder.join(60)
    require(bool(ended) and ended[0].returncode == -9, f"the holder was killed with its lock taken: {ended}")
    require(lock_file.read_text() == GOLD_OTHER, "the killed holder left its name in the file")
    with short_lease_wait():
        require(case.phase("gold", "publish", extra=fixture) == 0, f"the killed holder's lock was freed by the kernel: {case.err}")
    require(steps_of(GOLD_RUN) == ["candidates", "reconcile", "backup", "commit"], PUBLISH_CALLS)


KILLED_DRIVER_MODULE = """
import os, signal, sys, threading, time
from pathlib import Path
from scripts import process
from scripts.lakehouse import layer_run
os.environ.pop(process.SESSION_VARIABLE, None)  # a task's driver is no launch of run_command: its modules start in their own sessions
code, warehouse = Path(sys.argv[1]), Path(sys.argv[2])
job = layer_run.Job("gold", sys.argv[3], "publish_fixture", code, warehouse)

def kill_the_driver_once_its_child_runs():
    end = time.monotonic() + 30
    while time.monotonic() < end and not (code / "child_running").is_file():
        time.sleep(0.02)
    os.kill(os.getpid(), signal.SIGKILL)

threading.Thread(target=kill_the_driver_once_its_child_runs, daemon=True).start()
with layer_run.local_lease(warehouse, "gold_e2e", job.run, wait=5.0):
    layer_run.run_module(job, "lease_child", [])
"""
LEASE_CHILD_MODULE = """
import os, time
from pathlib import Path
Path("child_running").write_text(str(os.getpid()))
end = time.monotonic() + 30
while time.monotonic() < end and not Path("child_may_end").is_file():
    time.sleep(0.02)
Path("child_ended").touch()
"""


def case_lease_local_lock_outlives_a_killed_driver_until_its_child_ends(case: Case) -> None:
    """Review round 5, finding 1: the driver is killed while a publish module it started still runs. That module can still write, so the warehouse lock
    stays held until it has ended; only then can another driver take it."""
    code, warehouse = case.root / "lease_code", case.root / "local_warehouse"
    code.mkdir()
    (code / "lease_child.py").write_text(LEASE_CHILD_MODULE)
    (code / "lease_driver.py").write_text(KILLED_DRIVER_MODULE)
    environment = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])}
    ended: list[Any] = []
    arguments = ["-m", "lease_driver", str(code), str(warehouse), GOLD_OTHER]
    driver = threading.Thread(target=lambda: ended.append(run_command(sys.executable, arguments, cwd=code, env=environment, timeout=60)))
    driver.start()
    child = 0
    try:
        driver.join(60)
        require(bool(ended) and ended[0].returncode == -9, f"the driver was killed while its child ran: {ended}")
        child = int((code / "child_running").read_text())
        require(not (code / "child_ended").exists(), "the child still runs after the driver was killed")
        try:
            with layer_run.local_lease(warehouse, "gold_e2e", GOLD_RUN, wait=0):
                taken = True
        except StepError as error:
            taken = False
            require(GOLD_OTHER in str(error), f"the refusal names the killed driver's run: {error}")
        require(not taken, "another driver took the warehouse lock while the killed driver's child could still write")
        (code / "child_may_end").touch()
        with layer_run.local_lease(warehouse, "gold_e2e", GOLD_RUN, wait=20):
            require((code / "child_ended").exists(), "the lock was free only once the child had ended")
    finally:
        (code / "child_may_end").touch()
        driver.join(60)
        if child and not (code / "child_ended").exists():
            with contextlib.suppress(ProcessLookupError):
                os.kill(child, 9)  # the child this case started, should it still run after a failed assertion


CASES: dict[str, Callable[[Case], None]] = {
    "a task without the data key is refused by name and claims no run": case_a_task_without_the_data_key_claims_no_run,
    "silver chain publishes once, uploads under its run prefix": case_silver_chain,
    "an unchanged silver rerun is carried: no build, one row of the same set": case_an_unchanged_silver_rerun_is_carried,
    "a carried upload puts its own record of no table and forwards the source dbt copy": case_a_carried_upload_forwards_the_source_dbt_copy,
    "a carried folder that holds a path a carried run does not write is refused": case_a_carried_folder_with_a_stray_path_is_refused,
    "a moved silver head makes the next run built, and the one after carries it": case_a_moved_head_makes_the_next_silver_run_built,
    "a silver head that moves after the decision stops the carry with no row": case_a_head_that_moves_after_the_decision_stops_the_carry,
    "a stale carried silver record builds the whole layer": case_a_stale_carried_record_builds_the_whole_layer,
    "--full, the first run and a predecessor without its carry record build silver": case_full_no_predecessor_and_no_record_build_the_silver_layer,
    "--full applies to the silver layer only": case_full_applies_to_silver_only,
    "gold and features chains follow silver, features uploads its evidence": case_gold_and_features_chain,
    "gold maintenance is the last gold phase and runs under the chain rule": case_gold_maintenance_runs_last_under_the_chain_rule,
    "gold maintenance refuses a run without an accepted publish": case_gold_maintenance_needs_an_accepted_publish,
    "features refuses a gold run that is not the newest committed one": case_features_pins_only_the_newest_gold_run,
    "model sets that run side by side each publish": case_sibling_model_sets_publish_side_by_side,
    "a model set publish ignores changes to paths it did not read": case_model_set_publish_ignores_unrelated_features_paths,
    "a new object under a table the model set read stops publish": changed_base_table(
        lambda: bucket_write("lakehouse/features/feature_matrix_hospital/data/new.parquet"), "feature_matrix_hospital"
    ),
    "a replaced object of a table the model set read stops publish": changed_base_table(
        lambda: INPUT_VERSIONS.__setitem__(
            next(index for index, item in enumerate(INPUT_VERSIONS) if "/feature_matrix_operations/" in item["Key"]),
            INPUT_VERSIONS[next(index for index, item in enumerate(INPUT_VERSIONS) if "/feature_matrix_operations/" in item["Key"])]
            | {"VersionId": "v9", "ETag": '"replaced"'},
        ),
        "feature_matrix_operations",
    ),
    "a delete marker under a table the model set read stops publish": changed_base_table(
        lambda: INPUT_VERSIONS.append(
            {"Key": "lakehouse/features/feature_matrix_care_compare/data/1.parquet", "VersionId": "v7", "DeleteMarker": True, "ETag": '""', "Size": 0}
        ),
        "feature_matrix_care_compare",
    ),
    "a new object under the label table metadata stops model set publish": changed_base_table(
        lambda: bucket_write("lakehouse/features/label_matrix_hai_outcomes/metadata/new.metadata.json"), "label_matrix_hai_outcomes"
    ),
    "a new object under a spine table stops model set publish": changed_base_table(
        lambda: bucket_write("lakehouse/features/int_hospital_spine/data/new.parquet"), "int_hospital_spine"
    ),
    "a new object under a support table stops model set publish": changed_base_table(
        lambda: bucket_write("lakehouse/features/feature_bridge_mup_measures/metadata/new.metadata.json"), "feature_bridge_mup_measures"
    ),
    "a new object under the build inputs table stops model set publish": changed_base_table(
        lambda: bucket_write("lakehouse/features/feature_build_inputs/data/new.parquet"), "feature_build_inputs"
    ),
    "a rewritten snapshot in the chosen base run row stops model set publish": changed_base_table(
        rewrite_base_row(lambda row: row["snapshot_set"].__setitem__("label_matrix_hai_outcomes", 9001)), BASE_RUN, "differs from the one the base pin recorded"
    ),
    "a table added to the chosen base run row stops model set publish": changed_base_table(
        rewrite_base_row(lambda row: row["snapshot_set"].__setitem__("feature_matrix_m2", 8000)), BASE_RUN, "differs from the one the base pin recorded"
    ),
    "a chosen base run row that left the ledger stops model set publish": changed_base_table(
        rewrite_base_row(lambda row: row.__setitem__("run_id", "silver_3d4e5f61")), BASE_RUN, "holds 0 rows"
    ),
    "a model set pin lists every table of the base run and no model set table": case_model_set_pin_lists_every_base_table_and_no_set_table,
    "a model set publish rerun after its own commit passes and commits nothing more": case_model_set_publish_rerun_commits_nothing_more,
    "a model set pin refuses a base table that holds no object": case_model_set_pin_refuses_a_base_table_without_objects,
    "features H3: a pin that misses a gold table is refused": case_features_h3_table_list,
    "features H3: a pin with an extra table is refused": case_features_h3_extra_table,
    "features H3: a pin of another gold run is refused": case_features_h3_other_source,
    "features: the evidence is in the bucket before Feast can fail": case_features_failed_feast_keeps_the_evidence,
    "features: the apply record is kept and a same publication re-apply changes nothing": case_features_apply_record_is_write_once,
    "features: a re-apply of another publication is refused": case_features_reapply_of_another_publication_is_refused,
    "features: an apply record of another publication is not uploaded": case_features_apply_record_of_another_publication_is_not_uploaded,
    "features: the apply identity ignores what a re-apply may change": case_apply_identity_ignores_what_a_re_apply_may_change,
    "features: the materialize record is kept and a same publication repeat changes nothing": case_features_materialize_record_is_write_once,
    "features: a materialize repeat of another publication is refused": case_features_rematerialize_of_another_publication_is_refused,
    "features: a materialize record of another publication is not uploaded": case_features_materialize_record_of_another_publication_is_not_uploaded,
    "features: an identical retry of the Feast phase runs under the role's grants": case_features_feast_phase_retry_runs_under_the_role_grants,
    "a second pin of a run ID is refused before any shared write": case_retry_of_a_run_is_refused_at_the_pin,
    "a plain git archive is refused before the run ID is claimed": case_plain_git_archive_is_refused_before_the_run_id_is_claimed,
    "the archive builder writes the same bytes every time": case_builder_output_is_the_same_bytes_every_time,
    "a dry run leaves no state that blocks the real run": case_dry_run_leaves_no_state_that_blocks_the_real_run,
    "a refused dbt upload does not fail the gold upload": case_dbt_upload_failure_does_not_fail_the_gold_upload,
    "the task alarm during an upload ends the phase": case_the_task_alarm_during_an_upload_ends_the_phase,
    "a wrong code digest stops the first phase": case_wrong_code_digest,
    "gold and features refuse a missing input run": case_missing_input_run,
    "gold refuses a silver run that was never committed": case_input_run_not_published,
    "a quality warning stops validate and export": case_quality_warning_stops_the_chain,
    "silver validate records every marker column of the build": case_silver_validate_records_every_marker_column,
    **{
        f"silver validate refuses a marker with {label}": functools.partial(silver_validate_with_other_marker, column=column, value=value)
        for label, (column, value) in OTHER_MARKERS.items()
    },
    "silver validate refuses pins that changed after the build": case_silver_validate_refuses_pins_that_changed_after_the_build,
    "a fixture silver build needs no recorded marker value": case_a_fixture_silver_build_needs_no_recorded_marker,
    "gold validate runs every quality check once, in the cross pass": case_gold_validate_runs_every_quality_check_once,
    "a failing gold quality check fails gold validate": case_a_failing_gold_quality_check_fails_gold_validate,
    "a gold build without its cross-layer result cannot export": case_gold_without_its_cross_result_cannot_export,
    "gold validate records the memory the task held and the highest it reached": case_gold_validate_records_the_memory_the_task_held,
    "a failed validate still records the memory the task held": case_a_failed_validate_still_records_the_memory,
    "a crashed quality module still leaves the memory record": case_a_crashed_quality_module_still_records_the_memory,
    **{
        f"memory telemetry: {label}{' (with a failing quality check)' if crash else ''}": functools.partial(
            validate_with_memory_fault, fault=fault, crash=crash
        )
        for fault, label in MEMORY_FAULTS.items()
        for crash in (False, True)
    },
    "validate with no readable cgroup records that and passes": case_validate_without_a_readable_cgroup_records_that_and_passes,
    "a changed code snapshot stops build": case_snapshot_tamper,
    "a fingerprint mismatch stops before any table or run row is written": case_reconcile_mismatch_stops_before_commit,
    "a row count mismatch stops before the run row": case_reconcile_rows_mismatch,
    "a commit naming other snapshots fails and uploads nothing": case_commit_names_wrong_snapshots,
    "an input object replaced after the pin stops publish before any write": case_staged_input_changes_after_the_pin,
    "a new object in the input prefix stops publish before any write": case_input_prefix_changes_during_the_run,
    "a replaced input object stops publish before any write": case_input_object_replaced_by_a_new_version,
    "a delete marker in the input prefix counts as a change": case_input_delete_marker_is_a_change,
    "an input listing beyond the bound fails closed": case_input_listing_beyond_the_bound_fails_closed,
    "a silver pin that misses a configured bronze table stops publish": case_pin_table_list_must_match_the_bronze_config,
    "a gold pin that misses a silver contract table stops publish": case_gold_pin_table_list_must_match_the_silver_contract,
    "a stored backup that differs from its record stops before the commit": case_stored_backup_differs_from_its_record,
    "a missing recovery snapshot stops the publish acceptance": case_missing_recovery_snapshot_stops_the_acceptance,
    "a recovery snapshot of another snapshot set stops the publish acceptance": case_recovery_snapshot_that_differs_from_the_commit_stops_the_acceptance,
    "a stored recovery snapshot that is not JSON stops the publish acceptance": case_stored_recovery_snapshot_that_is_not_json_stops_the_acceptance,
    "a passing publish leaves one recovery snapshot per layer, written after the run row": case_a_passing_publish_leaves_one_recovery_snapshot_per_layer,
    "the dry run plan declares the recovery snapshot": case_the_dry_run_plan_declares_the_recovery_snapshot,
    "a task past its deadline stops at the next phase": case_expired_task_deadline_stops_the_next_phase,
    "a late init container leaves the driver limit at or before the launch deadline": case_a_late_init_container_cannot_outlive_the_launch,
    "a passed launch deadline stops the next phase": case_a_passed_launch_deadline_stops_the_next_phase,
    "a launch deadline that is no time fails by name": case_a_launch_deadline_that_is_no_time_fails_by_name,
    "a phase that outlives the task deadline is stopped": case_phase_that_outlives_the_deadline_is_stopped,
    "a phase that passes the task deadline leaves no process behind": case_deadline_leaves_no_descendant_of_the_phase_module,
    "a module that passes the step limit leaves no process behind": case_step_timeout_leaves_no_descendant_of_the_phase_module,
    "features validation reads its schema and contract from the code it runs from": case_features_validation_reads_its_files_from_the_code_it_runs_from,
    "an export with a table outside the contract is refused": case_export_names_foreign_table,
    "dry run writes nothing and prints one plan": case_dry_run_writes_nothing,
    "a dry run with unreadable catalog state fails after printing the plan": case_dry_run_with_unreadable_catalog_state_fails,
    "dry run of features skips Feast": case_dry_run_features_skips_feast,
    "dry run marks an already committed run as blocked": case_dry_run_flags_a_committed_run,
    "LAYER_DRY_RUN=1 starts a dry run": case_dry_run_from_the_environment,
    "a phase outside the layer exits non-zero": case_phase_not_in_layer,
    "release: the phase releases the run the launch names and nothing else": case_release_phase_releases_the_run_the_launch_names,
    "release: a features build applies Feast and never releases": case_release_phase_runs_only_when_the_launch_asks,
    "release: a release launch skips every build phase": case_a_release_launch_skips_every_build_phase,
    "release: a missing model or run fails by name": case_a_release_without_its_model_or_run_fails_by_name,
    "release: a refused release fails the phase": case_a_refused_release_fails_the_phase,
    "release: a dry run loads nothing": case_a_dry_release_loads_nothing,
    "release: LAYER_PHASE names one phase of a features task only": case_layer_phase_names_one_phase_of_a_features_task,
    "reload: the feast container reloads the set the launch names and nothing else": case_reload_phase_reloads_the_set_the_launch_names,
    "reload: a reload launch skips every build phase": case_a_reload_launch_skips_every_build_phase,
    "reload: a missing model set fails by name": case_a_reload_without_its_model_fails_by_name,
    "reload: a refused reload fails the phase": case_a_refused_reload_fails_the_phase,
    "reload: a dry run loads nothing": case_a_dry_reload_loads_nothing,
    "reload: only the features task takes a reload launch": case_a_reload_launch_names_the_features_task_only,
    "publish lease: a second run of the layer waits, then fails naming the holder": case_lease_a_second_run_of_the_layer_waits_then_fails_by_name,
    "publish lease: an expired lease is taken over and ends at the task deadline plus the stop margin": (
        case_lease_of_a_crashed_run_is_taken_over_and_ends_at_the_task_deadline
    ),
    "publish lease: the wait for a held lease ends at the task deadline": case_lease_wait_ends_at_the_task_deadline,
    "publish lease: three model sets contend for the features lease and publish in turn": case_lease_three_model_sets_contend_and_publish_in_turn,
    "publish lease: of two runs that read one expired lease, exactly one wins": case_lease_two_runs_that_read_one_expired_lease_one_wins,
    "publish lease: released after a passing publish, kept after a failing write step": case_lease_released_after_success_kept_after_a_failing_write_step,
    "publish lease: an alarm during a write step keeps the lease to its expiry": case_lease_an_alarm_during_a_write_step_keeps_the_lease,
    "publish lease: a failed release hides no result": case_lease_a_failed_release_hides_no_result,
    "publish lease: other layers and E2E namespaces have their own keys": case_lease_keys_of_other_layers_and_namespaces_block_nothing,
    "publish lease: a lease lost between steps stops the run before the commit": case_lease_lost_between_steps_stops_before_the_commit,
    "publish lease: gold maintenance takes the gold lease": case_lease_gold_maintenance_takes_the_gold_lease,
    "publish lease: R1, no second run publishes inside the first run's commit": case_lease_r1_a_second_run_cannot_publish_inside_the_first_runs_commit,
    "publish lease: inputs that change during the wait stop the publish": case_lease_inputs_that_change_during_the_wait_stop_the_publish,
    "publish lease: a stalled S3 call ends at the acquisition deadline": case_lease_a_stalled_s3_call_ends_at_the_acquisition_deadline,
    "publish lease: a create that loses its connection warns of the write": case_lease_a_create_that_loses_its_connection_warns_of_the_write,
    "publish lease: a landed write that is refused on retry is the run's own": case_lease_a_landed_write_that_is_refused_on_retry_is_the_runs_own,
    "publish lease: a stalled read after refused writes warns of no write": case_lease_a_stalled_read_after_refused_writes_warns_of_no_write,
    "publish lease: lost takeovers of a free lease retry until the deadline": case_lease_lost_takeovers_retry_until_the_deadline,
    "publish lease: a lost takeover with zero wait names the winner": case_lease_a_lost_takeover_with_zero_wait_names_the_winner,
    "publish lease: a lost takeover whose winner cannot be read names no stale holder": case_lease_an_unreadable_winner_is_reported_unknown,
    "publish lease: an alarm while the winner is read is the task deadline": case_lease_an_alarm_while_the_winner_is_read_is_the_task_deadline,
    "publish lease: a failed read after a lost takeover keeps trying": case_lease_a_failed_read_after_a_lost_takeover_keeps_trying,
    "publish lease: a local warehouse lock holds until its process dies": case_lease_local_warehouse_lock_holds_until_its_process_dies,
    "publish lease: a killed driver's lock holds until its child ends": case_lease_local_lock_outlives_a_killed_driver_until_its_child_ends,
    "publish lease: a fixture publish on a remote catalog is refused by name": case_lease_a_fixture_publish_on_a_remote_catalog_is_refused,
}


def run_all(selected: Sequence[str]) -> list[dict[str, Any]]:
    results = []
    for name, case in CASES.items():
        if selected and not any(part in name for part in selected):
            continue
        with tempfile.TemporaryDirectory() as folder, patched(Path(folder)) as workspace:
            try:
                case(workspace)
                outcome, detail = "PASS", ""
            except (Exception, SystemExit) as error:
                outcome, detail = "FAIL", f"{type(error).__name__}: {error}\n{traceback.format_exc(limit=3)}"
        sys.stdout.write(f"{outcome} {name}\n")
        if detail:
            sys.stdout.write(detail + "\n")
        results.append({"case": name, "outcome": outcome, "detail": detail})
    return results


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", type=Path)
    parser.add_argument("--only", action="append", default=[], help="run the cases whose name contains this text")
    args = parser.parse_args(argv)
    unknown = [text for text in args.only if not any(text in name for name in CASES)]
    if unknown:
        parser.error(f"no case name contains {' or '.join(unknown)}")
    results = run_all(args.only)
    failed = [item for item in results if item["outcome"] != "PASS"]
    sys.stdout.write(f"{len(results) - len(failed)} of {len(results)} cases passed\n")
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps({"at": datetime.now(UTC).isoformat(), "revision": REVISION, "results": results}, indent=2) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
