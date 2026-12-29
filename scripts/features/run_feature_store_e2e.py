"""End-to-end cases of the feature store package: the schema and generated files, the publish contract, the gold pin, the build, the
validation and the export. Each case plants one defect or condition and requires the check that owns it to fail or pass, and the report lists
the failure-mode IDs the case proves.

Run from the repository root:

    .venv/bin/python -m scripts.features.run_feature_store_e2e --mode static
    .tools/sqlfluff/bin/python -m scripts.features.run_feature_store_e2e --mode build_local
    .venv/bin/python -m scripts.features.run_feature_store_e2e --mode publish_offline        # launcher and Docker: run outside the agent sandbox

Modes:

- ``static``: pure Python, no dbt, no DuckDB, no Docker (CI group ``lakehouse_features``). The schema generator and its checks with planted defects,
  the publish contract, the gold pin with a stand-in Spark, the pin and plan refusals.
- ``build_local``: the host half of the offline cases. It builds the synthetic fixture in the SQLFluff tool environment (dbt and DuckDB, no Docker),
  runs ``features_build`` and ``feature_validation`` exactly as the containers do, plants its defects and requires each to fail its own
  check, mutates the validation to prove each case would notice a weakened check, and exports the build through the shared consumer. About three
  minutes.
- ``masks_local``: the three generated matrix queries and their mask validation on synthetic rows using the accepted spine source labels. It needs
  DuckDB from the SQLFluff tool environment, no producer build, launcher or Docker. ``build_local`` includes the same projection case.
- ``publish_offline``: three fixture builds exported through the shared consumer and published to a local Iceberg catalog in the Spark image by the
  Spark case suite (``features_publish_cases``). It needs the launcher job ``features_publish_e2e`` (template ``spark_e2e``); without it the mode
  reports the case as blocked and fails. Run it under ``.venv/bin/python`` (the launcher needs it); its build children run in the tool environment.

Report: ``data/e2e/feature_store/<UTC stamp>/report.json`` with case ID, failure-mode IDs, verdict (``pass``, ``fail`` or ``pending`` for a case whose
launcher jobs or configuration are missing), counts, hashes and timings; never a row value.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import hashlib
import importlib
import importlib.util
import io
import json
import math
import re
import shutil
import sys
import tempfile
import time
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.command_flags import Once
from scripts.features import feature_schema as schema_module
from scripts.features import features_input, features_publish, features_publish_cases, materialize_cases, rebuild_cases
from scripts.lakehouse import dbt_package_archive, gold_publish, publish_case_report
from scripts.lakehouse import feature_columns as columns
from scripts.lakehouse.gold_publish_record import PublishError
from scripts.process import CompletedProcess, TimeoutExpired, run_command

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data" / "e2e" / "feature_store"
MODES = ("static", "build_local", "masks_local", "publish_offline")
RUN = "features_00000001"
RUN_B = "features_00000002"
RUN_2 = "features_00000003"
GOLD_RUN = "gold_0000ab01"
# The values a case puts into the placeholders of a features override command line.
OWNER_PLACEHOLDERS = {"<RUN_ID>": RUN, "<CODE_SHA256>": "ab" * 32, "<HOST_PRIVATE_IP>": "10.0.1.20", "<GOLD_RUN_ID>": GOLD_RUN}
SUITE_FOLDER = "data_contracts/great_expectations/features"
# The launcher jobs the publish_offline mode needs: the mode stays pending until the launcher defines them.
Step = dict[str, Any]
ZERO_COUNT = 'select count(*) from feature_matrix_county_measures where "{column}" = 0'
# The yearly salaries by staff of a 92-day report, 4600000 * 365 / (92 * 300): a double that needs 17 significant digits.
EXACT = 60833.333333333336
PARQUET_VALUE = "select c036__value__number from read_parquet('{file}') where spine_key = '990005:2022'"
# The rows of gold that the version before the sub-controls C060.03, C087.01 and C087.02 did not publish: table, their number and the copy without them.
OLDER_GOLD = (
    (
        "bridge_measure_control",
        7,
        "copy (select * from read_parquet('{file}') where measure_control not in ('C060.03', 'C087.01', 'C087.02')) to '{older}' (format parquet)",
    ),
    (
        "dim_measure",
        5,
        "copy (select * from read_parquet('{file}') where not (fact = 'fct_medicare_inpatient_drg' and measure_key in ('329', '330', '331', '742', '743'))) "
        "to '{older}' (format parquet)",
    ),
)
# Gold without the bridge row of one sub-control whose name stays in a recipe: only the published bridge shows that it is missing.
GOLD_WITHOUT_ONE = (
    (
        "bridge_measure_control",
        3,
        "copy (select * from read_parquet('{file}') where measure_control <> 'C087.01') to '{older}' (format parquet)",
    ),
)
SUB_CONTROLS = ("C060.03", "C087.01", "C087.02")
BRIDGE_TEST = "assert_bridge_measure_control_holds_seeds"
BRIDGE_ROWS = 'select rowid, measure_control, source_seed from "full".main.bridge_measure_control order by rowid'
DELETE_ROW = "delete from edited.main.bridge_measure_control where rowid = ?"
DELETE_CONTROL = "delete from edited.main.bridge_measure_control where measure_control = ?"
EDITED_TABLES = ("bridge_measure_control", "dim_measure")
COPY_TABLE = 'create table edited.main.{table} as select * from "full".main.{table} order by rowid'
DELETE_MEASURE = "delete from edited.main.dim_measure where measure_sk = ?"
ONE_ROW = (
    "select b.measure_sk, b.source_seed, b.measure_control from edited.main.bridge_measure_control as b "
    "where coalesce(b.vintage_start, '') = ? and coalesce(b.vintage_end, '') = '' "
    "and 1 = (select count(*) from edited.main.bridge_measure_control as o where o.measure_sk = b.measure_sk) order by b.rowid limit 1"
)
ADD_EDITION = (
    "insert into edited.main.dim_measure select * replace (? as measure_sk, ? as edition_start, ? as edition_end) "
    "from edited.main.dim_measure where measure_sk = ?"
)
ADD_BRIDGE_ROW = (
    "insert into edited.main.bridge_measure_control select * replace (? as measure_sk) from edited.main.bridge_measure_control where measure_sk = ?"
)
DELETE_BRIDGE_MEASURE = "delete from edited.main.bridge_measure_control where measure_sk = ?"
PARQUET_ROWS = "select count(*) from read_parquet('{file}')"
PARQUET_SCHEMA = "select name, logical_type from parquet_schema('{file}')"


class Report:
    """The steps of one run, with the verdict of each."""

    def __init__(self) -> None:
        self.steps: list[Step] = []

    def case(self, case: str, modes: str, name: str, ok: bool, **evidence: Any) -> bool:
        """Record one check: ``ok`` is the verdict; the evidence holds names, counts and hashes only."""
        self.steps.append({"case": case, "failure_modes": modes, "name": name, "verdict": "pass" if ok else "fail", **evidence})
        return ok

    def pending(self, case: str, modes: str, name: str, owner: str, reason: str) -> None:
        """A case whose launcher jobs or configuration are missing: reported as pending, never as passed."""
        self.steps.append({"case": case, "failure_modes": modes, "name": name, "verdict": "pending", "owner": owner, "reason": reason})

    @property
    def failed(self) -> list[str]:
        return [f"{step['case']}: {step['name']}" for step in self.steps if step["verdict"] == "fail"]


StepRefusal = importlib.import_module("scripts.lakehouse.layer_run").StepError


def refuses(action: Callable[[], Any], *words: str) -> bool:
    """True when the action raises a refusal whose text holds every word (a refusal for the right reason)."""
    try:
        action()
    except (PublishError, schema_module.SchemaError, features_input.PipelineError, StepRefusal) as error:
        return all(word in str(error) for word in words)
    except Exception:
        return False
    return False


def scratch_root(folder: Path) -> Path:
    """A copy of the files the generator reads and writes, to plant a defect in."""
    root = folder / "root"
    for name in (
        schema_module.SEEDS,
        "data_contracts/features",
        "data_contracts/lakehouse",
        "data_contracts/training",
        "config/training",
        schema_module.MATRIX_FOLDER,
        "feature_store",
    ):
        shutil.copytree(ROOT / name, root / name)
    shutil.copy2(ROOT / "dbt/models/features/_features__models.yml", root / "dbt/models/features")
    return root


# ----------------------------------------------------------------------------------------------------
# static


class FakeSpark:
    """The few Spark calls the pin makes, answered from lists: the committed runs and the snapshots the catalog holds. ``schemas`` holds the feature schema
    digests of the build inputs table by snapshot."""

    def __init__(self, runs: list[tuple[Any, ...]], snapshots: set[int], tables: bool = True, schemas: dict[int, list[Any]] | None = None) -> None:
        self.runs, self.snapshots, self.tables = runs, snapshots, tables
        self.schemas = schemas or {}
        self.catalog = self

    def tableExists(self, name: str) -> bool:
        return self.tables

    def table(self, name: str) -> Any:
        return RunsSpark([name for name, _ in gold_publish.RUNS_COLUMNS], []).table(name)

    def sql(self, text: str) -> Any:
        class Frame:
            def __init__(self, rows: list[Any]) -> None:
                self.rows = rows

            def collect(self) -> list[Any]:
                return self.rows

        if ".snapshots WHERE snapshot_id =" in text:
            snapshot = int(text.rsplit("=", 1)[1])
            return Frame([(snapshot,)] if snapshot in self.snapshots else [])
        if "feature_build_inputs version as of" in text:
            return Frame([(digest,) for digest in self.schemas[int(text.rsplit(" ", 1)[1])]])
        if "ORDER BY committed_at DESC" in text:
            return Frame(self.runs[-1:])
        return Frame(list(self.runs))


def gold_run_row(
    plan: gold_publish.Plan, mode: str = "publish_fixture", run: str = GOLD_RUN, tables: list[str] | None = None, ids: Any = None, base_run: str | None = None
) -> tuple[Any, ...]:
    """A ``publish_runs`` row of the gold namespace."""
    names = tables if tables is not None else sorted(plan.tables)
    snapshot_set = ids if ids is not None else {name: 1000 + index for index, name in enumerate(names)}
    return (run, mode, datetime(2026, 10, 14, 4, 0, tzinfo=UTC), "a" * 64, "b" * 64, "catalog_backup_x.json", "c" * 64, json.dumps(snapshot_set), base_run)


def pin_cases(report: Report) -> None:
    """E02: the gold pin accepts a complete committed set once and refuses every incomplete, foreign or absent set."""
    plan = features_input.gold_plan()
    names = sorted(plan.tables)
    every = {1000 + index for index in range(len(names))}

    def context(spark: FakeSpark, mode: str = "publish_fixture") -> gold_publish.Context:
        return gold_publish.Context(spark, plan, "features_00000001", mode, Path("/nonexistent"), "", needs_sealed=False)

    with tempfile.TemporaryDirectory(prefix="pin_cases_") as folder:
        path = Path(folder) / features_input.PIN_NAME
        good = FakeSpark([gold_run_row(plan)], every)
        record = features_input.pin(context(good), path)
        again = FakeSpark([gold_run_row(plan), gold_run_row(plan, run="features_0000ab02")], every)
        retried = features_input.pin(context(again), path)
        features_input.check_gold_pin(record, "features_00000001", "publish_fixture", set(names))
        report.case(
            "E02",
            "A1",
            "the pin of the head gold set names every gold table and is immutable on a retry after the head moved",
            retried == record and len(record["snapshot_set"]) == 71,
        )
        report.case(
            "E02",
            "A1",
            "a retry that asks for another gold run than the pin is refused",
            refuses(lambda: features_input.pin(context(again), path, "features_0000ab02"), "gold", "immutable"),
        )

        def pin_with(spark: FakeSpark, mode: str = "publish_fixture", source: str | None = None) -> Any:
            return features_input.pin(context(spark, mode), Path(folder) / f"{len(list(Path(folder).iterdir()))}.json", source)

        report.case(
            "E02", "A1", "no committed gold set is refused", refuses(lambda: pin_with(FakeSpark([], every, tables=False)), "no matching committed gold")
        )
        report.case(
            "E02", "A1", "a set of the other mode is refused", refuses(lambda: pin_with(FakeSpark([gold_run_row(plan, mode="real")], every)), "gold", "mode")
        )
        report.case(
            "E02",
            "A1",
            "a partial set (one table missing) is refused",
            refuses(lambda: pin_with(FakeSpark([gold_run_row(plan, tables=names[:-1])], every)), "gold", "exactly"),
        )
        report.case(
            "E02",
            "A1",
            "a snapshot absent from the catalog is refused",
            refuses(lambda: pin_with(FakeSpark([gold_run_row(plan)], every - {1003})), "gold", "absent"),
        )
        zero = {name: (0 if index == 0 else 1000 + index) for index, name in enumerate(names)}
        report.case(
            "E02", "A1", "an invalid snapshot ID is refused", refuses(lambda: pin_with(FakeSpark([gold_run_row(plan, ids=zero)], every)), "gold", "invalid")
        )
        report.case(
            "E02",
            "A1",
            "a run named with a bad ID is refused",
            refuses(lambda: pin_with(good, source="not-a-run"), "gold", "invalid"),
        )
        newer_run = "features_0000ab02"
        two = FakeSpark([gold_run_row(plan), gold_run_row(plan, run=newer_run)], every)

        def chain_pin(source: str | None) -> Any:
            return features_input.pin(context(two), Path(folder) / f"{len(list(Path(folder).iterdir()))}.json", source, newest_only=True)

        report.case("E02", "A1", "the chain pin of the newest committed gold run is accepted", chain_pin(newer_run)["source_run_id"] == newer_run)
        report.case(
            "E02",
            "A1",
            "the chain pin refuses an older committed gold run and names it and the newest one",
            refuses(lambda: chain_pin(GOLD_RUN), GOLD_RUN, newer_run, "not the newest committed gold run"),
        )
        report.case("E02", "A1", "the chain pin refuses to run without a named gold run", refuses(lambda: chain_pin(None), "names no gold run"))
        report.case(
            "E02",
            "A1",
            "the chain pin refuses when no gold set is committed",
            refuses(
                lambda: features_input.pin(context(FakeSpark([], every, tables=False)), Path(folder) / "none.json", newer_run, newest_only=True),
                "no committed gold run",
            ),
        )
        bad_records = {
            "wrong run": {**record, "run_id": "features_00000009"},
            "wrong namespace": {**record, "namespace": "silver_e2e"},
            "extra key": {**record, "extra": 1},
            "missing table": {**record, "snapshot_set": dict(list(record["snapshot_set"].items())[:-1])},
            "boolean snapshot": {**record, "snapshot_set": {**record["snapshot_set"], names[0]: True}},
        }
        refused = {
            label: refuses(partial(features_input.check_gold_pin, document, "features_00000001", "publish_fixture", set(names)), "gold pin")
            for label, document in bad_records.items()
        }
        report.case("E02", "A1", "a pin record of another shape, run, namespace or table set is refused", all(refused.values()), refused=refused)


BASE_RUN, BASE_RUN_2, MODEL_RUN = "features_elastic_net_0000b001", "features_0000b002", "features_0000c001"


def base_pin_cases(report: Report) -> None:
    """B01 to B13: a model set pins the domain matrices of the newest committed base run once, refuses every other base run, and records the base run."""
    feature_sets: Any = importlib.import_module("scripts.features.feature_sets")
    plan = features_publish.publish_plan("publish_fixture")
    schema = schema_module.load_schema()
    names, domain = sorted(plan.tables), feature_sets.domain_tables(schema)
    every = {1000 + index for index in range(len(names) + 10)}
    model_plan = features_publish.publish_plan("publish_fixture", feature_set="m1")

    def context(spark: FakeSpark, run: str = RUN) -> gold_publish.Context:
        return gold_publish.Context(spark, plan, run, "publish_fixture", Path("/nonexistent"), "", needs_sealed=False)

    def base(run: str) -> tuple[Any, ...]:
        return gold_run_row(plan, run=run)

    def model(run: str) -> tuple[Any, ...]:
        return gold_run_row(model_plan, run=run)

    pin_base = getattr(features_input, "pin_base", None)
    with tempfile.TemporaryDirectory(prefix="base_pin_cases_") as folder:
        path = Path(folder) / "base_pins.json"
        rows = [base(BASE_RUN), base(BASE_RUN_2), model(MODEL_RUN)]
        record = pin_base(context(FakeSpark(rows, every)), path, BASE_RUN_2) if pin_base else {}
        report.case(
            "B01",
            "FS3",
            "the pin of the newest base run names exactly the six domain matrices and not the model row that came after it",
            record.get("source_run_id") == BASE_RUN_2 and sorted(record.get("snapshot_set", {})) == domain,
        )
        later = FakeSpark([*rows, base("features_0000b003")], every)
        report.case(
            "B02",
            "FS3",
            "a retry after a newer base run was committed returns the pin unchanged",
            pin_base is not None and pin_base(context(later), path, BASE_RUN_2) == record,
        )

        def pin_with(spark: FakeSpark, source: str | None) -> Any:
            return features_input.pin_base(context(spark), Path(folder) / f"{len(list(Path(folder).iterdir()))}.json", source)

        report.case(
            "B03",
            "FS3",
            "an older base run is refused and the message names both runs",
            bool(pin_base) and refuses(lambda: pin_with(FakeSpark(rows, every), BASE_RUN), BASE_RUN, BASE_RUN_2, "not the newest committed base run"),
        )
        report.case(
            "B04",
            "FS3",
            "a model set run is no base run",
            bool(pin_base) and refuses(lambda: pin_with(FakeSpark(rows, every), MODEL_RUN), MODEL_RUN, "not the newest committed base run"),
        )
        report.case(
            "B05", "FS3", "no named base run is refused", bool(pin_base) and refuses(lambda: pin_with(FakeSpark(rows, every), None), "names no base run")
        )
        report.case(
            "B06",
            "FS3",
            "no committed base run is refused",
            bool(pin_base) and refuses(lambda: pin_with(FakeSpark([model(MODEL_RUN)], every), BASE_RUN), "no committed base run"),
        )
        report.case(
            "B07",
            "FS3",
            "a snapshot of a domain matrix that the catalog does not hold is refused",
            bool(pin_base) and refuses(lambda: pin_with(FakeSpark(rows, every - {1000 + names.index(domain[0])}), BASE_RUN_2), "base", "absent"),
        )
        check = getattr(features_input, "check_base_pin", None)
        bad = {
            "another run": {**record, "run_id": "features_0000000a"},
            "the gold namespace": {**record, "namespace": "gold_e2e"},
            "an extra key": {**record, "extra": 1},
            "a missing table": {**record, "snapshot_set": dict(list(record.get("snapshot_set", {}).items())[:-1])},
        }
        refused = {
            label: check is not None and refuses(partial(check, document, RUN, "publish_fixture", set(domain)), "base pin") for label, document in bad.items()
        }
        report.case("B08", "FS3", "a base pin record of another shape, run, namespace or table set is refused", all(refused.values()), refused=refused)
        committed = {"feature_matrix_m1": 1000}
        publish_dir = Path(folder) / "publish"
        publish_dir.mkdir()
        (publish_dir / "commit.json").write_text(json.dumps({"schema": 1, "run_id": RUN, "state": "committed", "snapshot_set": committed}))
        spark = FakeSpark([gold_run_row(model_plan, run=RUN, ids=committed)], every)
        ctx = gold_publish.Context(spark, model_plan, RUN, "publish_fixture", publish_dir, "", needs_sealed=False)
        try:
            recorded = features_publish.record_committed(ctx, Path(folder) / "features_snapshot.json", feature_set="m1", base_run=BASE_RUN_2)
        except TypeError as error:
            recorded = {"error": str(error)}
        report.case(
            "B09",
            "FS3",
            "a model set record names its set and the base run it read",
            recorded.get("feature_set") == "m1" and recorded.get("base_run") == BASE_RUN_2,
            keys=sorted(recorded),
        )
        (publish_dir / "commit.json").write_text(json.dumps({"schema": 1, "run_id": RUN, "state": "committed", "snapshot_set": committed}))
        plain = FakeSpark([gold_run_row(model_plan, run=RUN, ids=committed)], every)
        single = features_publish.record_committed(
            gold_publish.Context(plain, model_plan, RUN, "publish_fixture", publish_dir, "", needs_sealed=False), Path(folder) / "single.json"
        )
        report.case(
            "B10",
            "FS3",
            "the record of the single path keeps its five keys and gains none",
            sorted(single) == ["mode", "namespace", "run_id", "schema", "snapshot_set"],
        )
        ledger = gold_publish.published_runs(context(FakeSpark(rows, every)))
        chosen = next(row for row in ledger if row["run_id"] == BASE_RUN_2)
        report.case(
            "B11",
            "FS3",
            "the base pin records the digest of the ledger row it chose",
            record.get("base_row_sha256") == feature_sets.base_row_digest(chosen),
        )
        check_row = feature_sets.check_base_row
        rewritten = [{**row, "snapshot_set": {**row["snapshot_set"], domain[0]: 1}} if row["run_id"] == BASE_RUN_2 else row for row in ledger]
        extended = [{**row, "snapshot_set": {**row["snapshot_set"], "feature_matrix_m2": 8000}} if row["run_id"] == BASE_RUN_2 else row for row in ledger]
        outcomes = {
            "unchanged": not refuses(partial(check_row, ledger, record), "base run") and check_row(ledger, record) is None,
            "a sibling row appended": check_row([*ledger, {**ledger[-1], "run_id": "features_0000a007"}], record) is None,
            "a snapshot rewritten": refuses(partial(check_row, rewritten, record), "differs"),
            "a table added": refuses(partial(check_row, extended, record), "differs"),
            "the row gone": refuses(partial(check_row, [row for row in ledger if row["run_id"] != BASE_RUN_2], record), "holds 0 rows"),
        }
        report.case(
            "B12",
            "FS3",
            "a publish refuses a base row that was rewritten or removed after the pin and accepts rows that other runs appended",
            all(outcomes.values()),
            outcomes=outcomes,
        )
        inputs = 1000 + names.index("feature_build_inputs")
        moved = base("features_0000b003")
        read = partial(getattr(features_input, "base_schema_sha256", lambda *_: ""), pins=record)

        def with_schemas(*digests: Any, runs: list[tuple[Any, ...]] | None = None) -> gold_publish.Context:
            return context(FakeSpark(runs or rows, every, schemas={inputs: list(digests)}))

        schemas = {
            "the digest of the pinned base run, also after a newer base run": read(with_schemas("d" * 64, runs=[*rows, moved])) == "d" * 64,
            "no inputs row": refuses(lambda: read(with_schemas()), BASE_RUN_2, "feature schema", "Build the features base with this code first"),
            "two inputs rows": refuses(
                lambda: read(with_schemas("d" * 64, "e" * 64)), BASE_RUN_2, "feature schema", "Build the features base with this code first"
            ),
            "a value that is no digest": refuses(
                lambda: read(with_schemas(None)), BASE_RUN_2, "feature schema", "Build the features base with this code first"
            ),
            "the row of the base run gone": refuses(lambda: read(with_schemas("d" * 64, runs=rows[:1])), "holds 0 rows"),
        }
        report.case(
            "B13",
            "FS3",
            "the extract reads the feature schema digest from the inputs table of the pinned base run and refuses an unclear one",
            all(schemas.values()),
            outcomes=schemas,
        )


def plan_cases(report: Report) -> None:
    """E05: the write guard of the plan, and the writer's grants."""
    fixture, real = features_publish.publish_plan("publish_fixture"), features_publish.publish_plan("real")
    report.case(
        "E05",
        "A7",
        "the plan maps the fixture to features_e2e and real to features, each with its own backup prefix",
        fixture.namespaces == {"publish_fixture": "features_e2e", "real": "features"}
        and fixture.backup_prefix == "lakehouse/features_e2e/catalog_backups/"
        and real.backup_prefix == "lakehouse/features/catalog_backups/",
    )
    report.case("E05", "A7", "any other mode is refused", refuses(lambda: features_publish.publish_plan("test"), "invalid"))
    with tempfile.TemporaryDirectory(prefix="plan_cases_") as folder:
        document = json.loads(features_publish.CONTRACT.read_text())
        swapped = json.loads(json.dumps(document))
        swapped["publish"]["namespaces"] = {"publish_fixture": "features", "real": "features_e2e"}
        other_writer = json.loads(json.dumps(document))
        other_writer["publish"]["writer_principal"] = "gold_writer"
        for label, changed in (("a swapped namespace mapping", swapped), ("another writer principal", other_writer)):
            path = Path(folder) / f"{label.replace(' ', '_')}.json"
            path.write_text(json.dumps(changed))
            report.case("E05", "A7", f"a contract with {label} is refused", refuses(partial(features_publish.publish_plan, "real", path), "invalid"))
    from scripts.features import features_writer_setup
    from scripts.lakehouse import polaris_writer

    grants = polaris_writer.grants(features_writer_setup.FEATURES)
    namespaces = {grant["grant"]["namespace"][0] for grant in grants if grant["grant"]["type"] == "namespace"}
    privileges = {grant["grant"]["privilege"] for grant in grants}
    report.case(
        "E05",
        "H14",
        "the features writer may write the two features namespaces and holds none of the forbidden privileges",
        namespaces == {"features", "features_e2e"} and not privileges & set(polaris_writer.FORBIDDEN_PRIVILEGES) and "NAMESPACE_CREATE" not in privileges,
    )
    report.pending(
        "E05",
        "A7, A17",
        "the broker refuses a real features run without a matching approval record; fixture renders carry no AWS profile",
        "launcher features jobs",
        "launcher files",
    )


def contract_cases(report: Report) -> None:
    """E02: the publish contract against the schema, the models and their tests."""
    schema = schema_module.load_schema()
    contract = json.loads((ROOT / "data_contracts/lakehouse/features_publish.json").read_text())["publish"]["tables"]
    wide = set(schema["tables"])
    longs = {table["long_table"] for table in schema["tables"].values()}
    support = {"int_spine_validation_measures", "int_county_adjacency"}
    models = {path.stem for path in (ROOT / columns.MODELS).rglob("*.sql")}
    # The six model-set tables have their own DAGs and the domain check table is read inside the base build: none is in the base contract.
    outside = {entry["table"] for entry in schema["model_sets"].values()} | {"int_cost_report_domain_checks"}
    models -= outside
    report.case(
        "E02",
        "H1",
        "the contract names the wide, long, linkage, inputs and two non-Feast support tables",
        wide | longs | {"int_spine_linkage", "feature_build_inputs"} | support <= set(contract),
    )
    report.case(
        "E02",
        "H1",
        "the contract names every feature model and the inputs table: no model stays only in the build file",
        set(contract) == models | {"feature_build_inputs"},
        unpublished=sorted(models - set(contract)),
        outside_the_base_contract=sorted(outside),
    )
    bridge_key = json.loads((ROOT / "data_contracts/lakehouse/gold_contract.json").read_text())["publish"]["tables"]["bridge_measure_control"]["merge_key"]
    bridges = sorted(name for name in models if columns.FILTER_NAME.fullmatch(name))
    report.case(
        "E02",
        "H1",
        "every bridge filter model is keyed by the gold control bridge's tested grain, of which its rows are a subset",
        bool(bridges) and all(contract.get(name, {}).get("merge_key") == bridge_key for name in bridges),
        bridges=len(bridges),
    )
    report.case(
        "E02",
        "DT2",
        "neither support table is a Feast schema table or reference",
        not (support & wide) and not any(ref.split(":")[0] in support for ref in schema["servable"]),
    )
    report.case("E02", "H1", "every contract table is a model except the inputs table", (set(contract) - {"feature_build_inputs"}) <= models)
    yaml: Any = importlib.import_module("yaml")
    tested: dict[str, dict[str, list[str]]] = {}
    for path in columns.yaml_files(ROOT):
        for model in yaml.safe_load(path.read_text())["models"]:
            tested[model["name"]] = {column["name"]: column.get("data_tests") or [] for column in model.get("columns") or []}
    missing = [
        name
        for name, entry in contract.items()
        if name != "feature_build_inputs"
        and name not in bridges
        and any({"unique", "not_null"} - set(tested.get(name, {}).get(key, [])) for key in entry["merge_key"])
    ]
    report.case(
        "E02", "H1", "every merge key outside the bridge filters has a unique and a not_null test in the model YAML", not missing, tables_without_tests=missing
    )
    nullable = {name: entry.get("nullable_key_columns", []) for name, entry in contract.items() if entry.get("nullable_key_columns")}
    report.case(
        "E02",
        "H1",
        "only the bridge filters allow nulls in a key, and only in the two vintage columns that are null when open",
        set(nullable) == set(bridges) and all(listed == ["vintage_start", "vintage_end"] for listed in nullable.values()),
    )
    suite = json.loads((ROOT / SUITE_FOLDER / "features_keys.json").read_text())
    covered = {entry["table"] for entry in suite["expectations"]}
    report.case(
        "E02",
        "H1",
        "the Great Expectations suite folder has a grain expectation for every contract table",
        covered == set(contract),
        uncovered=sorted(set(contract) - covered),
    )


def yaml_without_arguments(source: list[dict[str, Any]], changed: object = None) -> str:
    """The outcome models as YAML, with the accepted values of ``alignment_status`` replaced by ``changed``."""
    models = copy.deepcopy(source)
    outcomes = next(model for model in models if model["name"] == "int_spine_hai_outcomes")
    status = next(column for column in outcomes["columns"] if column["name"] == "alignment_status")
    next(test for test in status["data_tests"] if "accepted_values" in test)["accepted_values"] = changed
    return str(columns.yaml.safe_dump({"models": models}))


def generator_cases(report: Report) -> None:
    """E04s and E11s: the generator and its checks, each defect planted in a scratch copy."""
    problems = schema_module.check(ROOT)
    report.case("E04s", "G2", "the committed schema, models, YAML and definitions are what the generator writes", not problems, problems=problems[:3])
    schema = schema_module.load_schema()
    models = columns.yaml.safe_load((ROOT / schema_module.MATRIX_YAML).read_text())["models"]
    labels = next(model for model in models if model["name"] == schema_module.LABEL_TABLE)
    statuses = [column for column in labels["columns"] if column["name"].endswith("__alignment_status__category")]
    source = columns.yaml.safe_load((ROOT / "dbt/models/features/_features__models.yml").read_text())["models"]
    outcomes = next(model for model in source if model["name"] == "int_spine_hai_outcomes")
    status = next(column for column in outcomes["columns"] if column["name"] == "alignment_status")
    domain = next(test for test in status["data_tests"] if "accepted_values" in test)
    report.case(
        "E04s",
        "G2",
        "Each label alignment column enforces the outcome alignment domain.",
        len(statuses) == len(schema_module.HAI_TYPES) and all(domain in column.get("data_tests", []) for column in statuses),
    )
    malformed = {
        "no file": None,
        "not YAML": "models: [",
        "no models": "version: 2\n",
        "no arguments": yaml_without_arguments(source),
        "values not a list": yaml_without_arguments(source, {"arguments": {"values": "held"}}),
        "no values": yaml_without_arguments(source, {"arguments": {"values": []}}),
    }
    answers = {}
    for label, text in malformed.items():
        with tempfile.TemporaryDirectory() as folder:
            outcome_file = Path(folder) / schema_module.OUTCOME_MODELS
            outcome_file.parent.mkdir(parents=True)
            if text is not None:
                outcome_file.write_text(text)
            try:
                answers[label] = f"accepted {schema_module.alignment_values(Path(folder))}"
            except schema_module.SchemaError as error:
                answers[label] = "refused" if schema_module.OUTCOME_MODELS in str(error) and "alignment_status" in str(error) else f"unclear: {error}"
            except Exception as error:
                answers[label] = f"{type(error).__name__}: {error}"
    report.case(
        "E04s",
        "G2",
        "A missing or malformed outcome domain stops the generator with an error that names the file and the column.",
        set(answers.values()) == {"refused"},
        answers=answers,
    )
    inventory: dict[str, set[Any]] = {
        "care_compare": {row["measure_control"] for row in schema_module.read_seed(ROOT, "frozen_care_compare_controls")},
        "hospital": {(row["measure_source"], row["measure_control"], row["field"]) for row in schema_module.read_seed(ROOT, "frozen_hospital_controls")},
        "operations": {
            (row["measure_source"], row["measure_control"])
            for row in schema_module.read_seed(ROOT, "frozen_operations_controls")
            if row["is_carried"] == "true"
        },
    }
    rules = json.loads((ROOT / schema_module.RULES).read_text())
    derived = {
        family: sum(entry["family"] == family for name in DERIVED_LISTS for entry in rules.get(name, []))
        for family in ("care_compare", "hospital", "operations")
    }
    extra = {"care_compare": derived["care_compare"], "hospital": derived["hospital"], "operations": len(rules["both_kinds"]) + derived["operations"]}
    counts = {}
    for family, keys in inventory.items():
        table = schema["tables"][f"feature_matrix_{family}"]
        counts[family] = (len(keys), sum(column["role"] == "predictor" for column in table["columns"]))
    report.case(
        "E04s",
        "G4",
        "predictor columns equal the frozen controls of the family (plus one per both-kinds key and one per derived field)",
        all(wide == keys + extra[name] for name, (keys, wide) in counts.items()),
        counts=counts,
    )
    with tempfile.TemporaryDirectory(prefix="generator_cases_") as folder:
        base = Path(folder)

        def planted(name: str, change: Callable[[Path], None]) -> Path:
            root = scratch_root(base / name)
            change(root)
            return root

        def append_row(root: Path, seed: str, row: str) -> None:
            with (root / schema_module.SEEDS / f"{seed}.csv").open("a") as handle:
                handle.write(row + "\n")

        clash = planted(
            "clash",
            lambda root: append_row(
                root,
                "frozen_hospital_controls",
                "cost_report,C001,v.1,value,x,,,cost_report_measures,90\ncost_report,C001,v-1,value,x,,,cost_report_measures,91",
            ),
        )
        report.case(
            "E04s",
            "G1",
            "two keys that fold to one column name stop the generator",
            refuses(lambda: schema_module.generated_files(clash), "fold to the column name"),
        )
        long = planted("long", lambda root: append_row(root, "frozen_hospital_controls", f"cost_report,C001,{'f' * 130},value,x,,,cost_report_measures,90"))
        report.case("E04s", "G1", "a column name over 128 characters stops the generator", refuses(lambda: schema_module.generated_files(long), "limit is 128"))
        leaked = planted("leak", lambda root: append_row(root, "frozen_care_compare_controls", "C269,fct_x,m,v,registry_measure_sources,99"))
        report.case(
            "E04s",
            "G10",
            "an outcome control among the predictors stops the generator",
            refuses(lambda: schema_module.generated_files(leaked), "excluded from predictors"),
        )

        def unknown_rule(root: Path) -> None:
            path = root / schema_module.RULES
            document = json.loads(path.read_text())
            document["categories"].append({"family": "hospital", "source": "x", "control": "C999", "field": "y", "reason": "planted"})
            path.write_text(json.dumps(document))

        report.case(
            "E04s",
            "G4",
            "a reviewed rule that names no control stops the generator",
            refuses(lambda: schema_module.generated_files(planted("rule", unknown_rule)), "no control seed gives"),
        )

        def drop_code_rule(root: Path) -> None:
            path = root / schema_module.RULES
            document = json.loads(path.read_text())
            document["categories"] = [entry for entry in document["categories"] if entry["control"] != "C002"]
            path.write_text(json.dumps(document))

        report.case(
            "E04s",
            "G5",
            "a rule-code hospital control that is not classed as a category stops the generator",
            refuses(lambda: schema_module.generated_files(planted("code", drop_code_rule)), "not a category"),
        )
        stale = {
            "stale_schema": schema_module.SCHEMA,
            "stale_model": f"{schema_module.MATRIX_FOLDER}/feature_matrix_care_compare.sql",
            "stale_yaml": schema_module.MATRIX_YAML,
            "stale_definitions": schema_module.DEFINITIONS,
        }
        for name, path in stale.items():
            root = planted(name, partial(hand_edit, path))
            found = schema_module.check(root)
            report.case(
                "E04s", "G2", f"{name}: a hand-edited generated file is named", len(found) == 1 and path in found[0], found=[line[:80] for line in found]
            )

        def add_model(root: Path) -> None:
            (root / schema_module.MATRIX_FOLDER / "feature_matrix_extra.sql").write_text("select 1 as spine_key\n")

        found = schema_module.check(planted("unregistered", add_model))
        report.case("E04s", "G3", "a feature_matrix model without a schema entry is named", len(found) == 1 and "feature_matrix_extra" in found[0], found=found)
        missing = planted("missing", lambda root: (root / schema_module.DEFINITIONS).unlink())
        report.case("E04s", "G2", "a missing generated file is named", any("missing" in line for line in schema_module.check(missing)))
    broken = copy.deepcopy(schema)
    for column in broken["tables"][schema_module.WINDOW_TABLE]["columns"]:
        if column["name"] == "ccn":
            column.update({"role": "predictor", "view": schema_module.WINDOW_TABLE, "feast_type": "String"})
    broken["servable"].append(f"{schema_module.WINDOW_TABLE}:ccn")
    report.case("E04s", "G10", "an identifier registered as a predictor is refused", bool(schema_module.role_problems(broken)))
    planted_columns = tuple(
        (name, kind, "predictor" if name == "ccn" else role, source, mask) for name, kind, role, source, mask in schema_module.WINDOW_COLUMNS
    )
    with mock.patch.object(schema_module, "WINDOW_COLUMNS", planted_columns):
        report.case(
            "E04s", "G10", "the generator itself stops when an identifier is made a predictor", refuses(lambda: schema_module.build_schema(ROOT), "identifier")
        )
    served = {item.split(":", 1)[1] for item in schema["servable"]}
    forbidden = {
        column["name"] for table in schema["tables"].values() for column in table["columns"] if column["role"] in ("key", "event_time", "identifier", "label")
    }
    report.case(
        "E04s",
        "G10",
        "no key, event time, identifier or label is served; no excluded control is a predictor column",
        not served & forbidden and not schema_module.role_problems(schema),
    )
    masks = {column["name"]: column["mask"] for column in schema["tables"][schema_module.WINDOW_TABLE]["columns"]}
    families = {name: {column["mask"] for column in table["columns"] if column["pivot"] is not None} for name, table in schema["tables"].items()}
    report.case(
        "E04s",
        "G8",
        "the mask rules are in the schema: attributes from the own snapshot, county families from a clean own county, RUCA from the own ZIP",
        masks["state_code"] == "own_snapshot_state"
        and masks["county_fips"] == "own_snapshot_county"
        and masks["control_type_code"] == "own_snapshot_classification"
        and families["feature_matrix_county_measures"] == {"county_family"}
        and families["feature_matrix_county_context"] == {"county_family", "ruca_zip"}
        and families["feature_matrix_hospital"] == {"none"}
        and set(schema["masks"]) >= {"county_family", "ruca_zip", "own_snapshot_state"},
        masks=sorted(set(masks.values())),
    )
    types = {column["feast_type"] for table in schema["tables"].values() for column in table["columns"] if column["role"] in ("predictor", "label")}
    report.case("E11s", "G9", "only Float64, Int64, String and Bool reach Feast", types <= {"Float64", "Int64", "String", "Bool"}, types=sorted(types))
    definitions = (ROOT / schema_module.DEFINITIONS).read_text()
    registered = schema_module.servable_in_definitions(definitions)
    report.case(
        "E11s",
        "G11",
        "the servable list equals the predictor features the definitions register",
        registered == schema["servable"] and len(registered) == len(set(registered)),
        registered=len(registered),
    )
    cut = definitions.replace('        ("c119__value__number", "Float64"),\n', "", 1)
    report.case("E11s", "G11", "a predictor missing from the definitions is noticed", schema_module.servable_in_definitions(cut) != schema["servable"])
    label_views = [name for name in schema_module.servable_in_definitions(definitions) if name.startswith("label_")]
    report.case(
        "E11s", "G10", "no label view is online", not label_views and "online = False" not in definitions and 'view("label_hai_1", False)' in definitions
    )
    sql_text = "\n".join(path.read_text() for path in (ROOT / schema_module.MATRIX_FOLDER).glob("*.sql"))
    report.case("E04s", "G6", "no generated model fills a missing value (no coalesce, no ifnull, no zero literal in an aggregate)", not zero_fill(sql_text))
    report.case(
        "E04s",
        "G6",
        "the zero-fill detector finds a planted coalesce",
        zero_fill(
            sql_text.replace("max(value_number) filter", "coalesce(max(value_number) filter", 1).replace(
                " as c119__value__number", ", 0) as c119__value__number", 1
            )
        ),
    )


def hand_edit(path: str, root: Path) -> None:
    """Append a line to a generated file of a scratch root."""
    (root / path).write_text((root / path).read_text() + "\n-- hand edit\n")


def zero_fill(sql: str) -> bool:
    """Whether generated model SQL replaces a missing value with a default."""
    lowered = sql.lower()
    return "coalesce(" in lowered or "ifnull(" in lowered or "nvl(" in lowered or ", 0)" in lowered


EARLIER_OUTCOMES = "config/training/earlier_outcomes.json"
EARLIER_CONTROLS = [f"C{number}" for number in range(275, 281)]
EARLIER_SLOTS = ["m2_elastic_net", "m4_boosting"]
HISTORY_FIELDS = [{"field": "prior_sir_shrunk", "reason": "planted"}, {"field": "last_sir", "reason": "planted"}]
HOSPITAL_LOG = {"family": "hospital", "source": "cost_report", "control": "C038", "field": "value", "reason": "planted"}
HOSPITAL_CHANGE = {"family": "hospital", "source": "cost_report", "control": "C040", "field": "value", "reason": "planted"}
CARE_LOG = {"family": "care_compare", "source": "", "control": "C143", "field": "value", "reason": "planted"}
CARE_ORDINAL = {"family": "care_compare", "source": "", "control": "C141", "field": "value", "reason": "planted"}
DERIVED_SEED = "dbt/seeds/features/derived_fields.csv"
DERIVED_LISTS = ("log_fields", "change_fields", "ordinal_fields", "computed_fields")
WINDOW_GROUPS = {
    "state_code": "pos",
    "county_fips": "pos",
    "provider_subtype_code": "pos",
    "control_type_code": "pos",
    "bed_count": "pos",
    "certified_bed_count": "pos",
    "is_active": "pos",
    "has_pos_snapshot": "pos",
    "cmi": "cmi",
    "cmi_cases": "cmi",
    "has_cmi": "cmi",
    "is_cmi_held": "cmi",
    "is_critical_access": "ccn",
    "is_veterans_affairs": "ccn",
    "log_bed_count": "pos",
    "or_per_100_beds": "pos",
    "rn_per_bed": "pos",
    "ownership_class": "pos",
    "cmi_cases_log": "cmi",
    "cmi_change": "cmi",
}


def planted_root(base: Path, name: str, *changes: Callable[[Path], None]) -> Path:
    """A scratch copy of the generator's files with each change applied."""
    root = scratch_root(base / name)
    for change in changes:
        change(root)
    return root


def edit_json(path: str, change: Callable[[dict[str, Any]], None]) -> Callable[[Path], None]:
    """A change that edits one JSON file of a scratch root."""

    def apply(root: Path) -> None:
        target = root / path
        document = json.loads(target.read_text())
        change(document)
        target.write_text(json.dumps(document))

    return apply


def earlier_config(controls: list[str] | None = None, slots: list[str] | None = None) -> Callable[[Path], None]:
    """A change that writes the earlier-outcome config of a scratch root (the committed file is not assumed)."""

    def write(root: Path) -> None:
        document = {"schema": 1, "controls": controls or EARLIER_CONTROLS, "slots": slots or EARLIER_SLOTS, "rule": "planted"}
        (root / EARLIER_OUTCOMES).write_text(json.dumps(document))

    return write


def with_rules(**entries: Any) -> Callable[[Path], None]:
    """A change that sets keys of the reviewed rules file."""
    return edit_json(schema_module.RULES, lambda document: document.update(entries))


def narrow_sets(root: Path) -> None:
    """Keep one model set with one column, so a planted change of the domain columns is judged without the model lists that name the removed columns."""
    edit_json(schema_module.RULES, lambda document: document.update(model_sets={"m1": {"list": "m1_ols", "online": True}}))(root)
    edit_json("config/training/feature_lists/m1_ols.json", lambda document: document.update(references=["feature_matrix_hospital_window:bed_count"]))(root)


def attempt(root: Path) -> tuple[dict[str, Any] | None, str]:
    """The schema a root generates, or the text of whatever stopped it."""
    try:
        return schema_module.build_schema(root), ""
    except Exception as error:
        return None, f"{type(error).__name__}: {error}"


def columns_of(schema: dict[str, Any] | None, table: str) -> dict[str, dict[str, Any]]:
    """The columns of one table by name; empty when the schema or the table is absent."""
    found = (schema or {"tables": {}})["tables"].get(table)
    return {column["name"]: column for column in found["columns"]} if found else {}


def predictor_copy(schema: dict[str, Any] | None, table: str, name: str) -> dict[str, Any]:
    """A copy of the first predictor column of a table, or a bare one named ``name`` when the schema or the table is absent."""
    found = [column for column in columns_of(schema, table).values() if column["role"] == "predictor"]
    return copy.deepcopy(found[0]) if found else {"name": name, "role": "predictor", "view": None, "feast_type": "Float64", "type": "double"}


def role_cases(report: Report) -> None:
    """R1 to R9: the roles and the format of the feature schema (restricted tables, weight, grouping, source groups, derived fields, field match)."""
    schema = schema_module.load_schema()
    care_compare_field_cases(report, schema)
    label_weight_cases(report, schema)
    source_group_cases(report, schema)
    with tempfile.TemporaryDirectory(prefix="role_cases_") as folder:
        base = Path(folder)
        restricted_table_cases(report, base)
        derived_field_cases(report, base, schema)
        grouping_role_cases(report, base)
        regeneration_cases(report, base)


# The Care Compare controls read as categories: C141 (emergency department volume) and C167 (SM_7, the maternal morbidity structural measure).
CATEGORY_CONTROLS = ("C141", "C167")


def derived_children(family: str) -> set[tuple[str, str]]:
    """The (control, field) of each derived field the committed rules add to a family: ``<field>_<transform>``, or the stated field of a computed entry."""
    rules = json.loads((ROOT / schema_module.RULES).read_text())
    transforms = {"log_fields": "log", "change_fields": "change", "ordinal_fields": "ordinal", "computed_fields": ""}
    return {
        (entry["control"], entry["field"] if not transform else f"{entry['field']}_{transform}")
        for name, transform in transforms.items()
        for entry in rules.get(name, [])
        if entry["family"] == family
    }


def care_compare_field_cases(report: Report, schema: dict[str, Any]) -> None:
    """R1: the Care Compare family matches on control and field; the names of its columns do not change."""
    table = schema["tables"]["feature_matrix_care_compare"]
    controls = {row["measure_control"] for row in schema_module.read_seed(ROOT, "frozen_care_compare_controls")}
    expected = {schema_module.column_name(control, "value", "category" if control in CATEGORY_CONTROLS else "number") for control in controls}
    children = derived_children("care_compare")
    expected |= {schema_module.column_name(control, field, "number") for control, field in children}
    names = {column["name"] for column in table["columns"] if column["role"] == "predictor"}
    report.case(
        "R1",
        "G12",
        "the Care Compare column names are the control and the field value, as before, plus the derived fields of the reviewed lists",
        names == expected,
        columns=len(names),
    )
    matched = all(
        column["pivot"]["match"]["field"] in {"value", *(field for _, field in children)} and set(column["pivot"]["match"]) == {"measure_control", "field"}
        for column in table["columns"]
        if column["role"] == "predictor"
    )
    report.case(
        "R1",
        "G12",
        "the Care Compare family matches on control and field, field value for every existing column and the derived field for a derived one",
        table["match_columns"] == ["measure_control", "field"] and matched,
    )
    text = schema_module.generated_files(ROOT)[f"{schema_module.MATRIX_FOLDER}/feature_matrix_care_compare.sql"]
    report.case(
        "R1",
        "G12",
        "the generated Care Compare model pivots on control and field",
        "measures.measure_control || '|' || measures.field as pivot_key" in text and "pivot_key = 'C119|value'" in text,
    )


def label_weight_cases(report: Report, schema: dict[str, Any]) -> None:
    """R2: the expected-count weight column of each label view is a weight, never a predictor and never served."""
    labels = schema["tables"][schema_module.LABEL_TABLE]
    weights = {column["name"]: column for column in labels["columns"] if column["role"] == "weight"}
    numbers = range(1, 7)
    names = {f"hai_{number}__predicted__number" for number in numbers}
    right = all(
        weights.get(f"hai_{number}__predicted__number", {}).get("view") == f"label_hai_{number}"
        and weights[f"hai_{number}__predicted__number"]["type"] == "double"
        and weights[f"hai_{number}__predicted__number"]["feast_type"] == "Float64"
        and weights[f"hai_{number}__predicted__number"]["pivot"] == {"kind": "number", "match": {"hai_type": f"HAI_{number}"}, "value_column": "predicted"}
        and f"hai_{number}__predicted__number" in labels["label_views"][f"label_hai_{number}"]
        for number in numbers
    )
    report.case("R2", "G13", "each label view carries its type's predicted count as a weight column", set(weights) == names and right, found=sorted(weights))
    served = {item.split(":", 1)[1] for item in schema["servable"]}
    definitions = (ROOT / schema_module.DEFINITIONS).read_text()
    registered = {item.split(":", 1)[1] for item in schema_module.servable_in_definitions(definitions)}
    report.case(
        "R2",
        "G13",
        "no weight column is servable or registered in an online view; the offline label views register it",
        not names & served and not names & registered and all(f'("{name}", "Float64")' in definitions for name in names),
    )
    sql = schema_module.generated_files(ROOT)[f"{schema_module.MATRIX_FOLDER}/{schema_module.LABEL_TABLE}.sql"]
    report.case(
        "R2",
        "G13",
        "the generated label model pivots the predicted count of the window's own outcome",
        all(f"max(predicted) filter (where pivot_key = 'HAI_{number}') as hai_{number}__predicted__number" in sql for number in numbers),
    )
    served_weight = copy.deepcopy(schema)
    served_weight["servable"].append(f"{schema_module.LABEL_TABLE}:hai_1__predicted__number")
    report.case(
        "R2",
        "G13",
        "a weight column in the servable list is refused as a weight",
        any("weight" in problem for problem in schema_module.role_problems(served_weight)),
    )
    moved = copy.deepcopy(schema)
    moved["tables"][schema_module.WINDOW_TABLE]["columns"].append(
        {
            "name": "hai_1__predicted__number",
            "role": "weight",
            "type": "double",
            "view": schema_module.WINDOW_TABLE,
            "feast_type": "Float64",
            "pivot": {"copy": "x"},
        }
    )
    report.case(
        "R2",
        "G13",
        "a weight column in a predictor table is refused as a weight",
        any("weight" in problem for problem in schema_module.role_problems(moved)),
    )
    wrong_view = copy.deepcopy(schema)
    for column in wrong_view["tables"][schema_module.LABEL_TABLE]["columns"]:
        if column["role"] == "weight":
            column["view"] = schema_module.WINDOW_TABLE
    report.case(
        "R2",
        "G13",
        "a weight column outside a label view is refused as a weight",
        any("weight" in problem for problem in schema_module.role_problems(wrong_view)),
    )


def source_group_cases(report: Report, schema: dict[str, Any]) -> None:
    """R3: every predictor column names its source group, from the seeds; nothing else has one."""
    columns = [(name, column) for name, table in schema["tables"].items() for column in table["columns"]]
    predictors = [(name, column) for name, column in columns if column["role"] == "predictor"]
    others = [column for _, column in columns if column["role"] != "predictor"]
    report.case(
        "R3",
        "G14",
        "every predictor column has a source group and no other column has one",
        all(isinstance(column.get("source_group"), str) and column["source_group"] for _, column in predictors)
        and not any("source_group" in c for c in others),
    )
    groups = {
        name: {column.get("source_group") for table, column in predictors if table == name} for name in schema["tables"] if name != schema_module.LABEL_TABLE
    }
    report.case(
        "R3",
        "G14",
        "the Care Compare groups are the facts of its controls",
        groups["feature_matrix_care_compare"] == {"hcahps", "hgi", "maternal_health", "timely_effective_care"},
        groups=sorted(map(str, groups["feature_matrix_care_compare"])),
    )
    by_source = all(
        column.get("source_group") == column["pivot"]["match"]["measure_source"]
        for name, column in predictors
        if "measure_source" in schema["tables"][name]["match_columns"]
    )
    report.case("R3", "G14", "the hospital, operations and county groups are the measure sources", by_source)
    window = {column["name"]: column.get("source_group") for column in schema["tables"][schema_module.WINDOW_TABLE]["columns"] if column["role"] == "predictor"}
    report.case("R3", "G14", "the window columns come from pos, cmi or the CCN", window == WINDOW_GROUPS, window=window)
    seen: dict[str, set[str]] = {}
    for name, column in predictors:
        seen.setdefault(str(column.get("source_group")), set()).add(name)
    report.case("R3", "G14", "a source group never spans two feature tables", all(len(tables) == 1 for tables in seen.values()))
    missing = {key: value for key, value in WINDOW_GROUPS.items() if key != "bed_count"}
    with mock.patch.object(schema_module, "WINDOW_SOURCE_GROUPS", missing, create=True):
        report.case(
            "R3", "G14", "a window predictor without a source group stops the generator", refuses(lambda: schema_module.build_schema(ROOT), "source group")
        )
    spanning = {**WINDOW_GROUPS, "bed_count": "cost_report"}
    with mock.patch.object(schema_module, "WINDOW_SOURCE_GROUPS", spanning, create=True):
        report.case("R3", "G14", "a source group in two feature tables stops the generator", refuses(lambda: schema_module.build_schema(ROOT), "source group"))


def restricted_table_cases(report: Report, base: Path) -> None:
    """R4 to R6: the restricted earlier-outcome table, built from the reviewed config; the lifted controls stay refused everywhere else."""
    history = planted_root(base, "history", earlier_config(), with_rules(hai_history_fields=HISTORY_FIELDS))
    built, error = attempt(history)
    table = (built or {"tables": {}})["tables"].get("feature_matrix_hai_history", {})
    names = {column["name"] for column in table.get("columns", []) if column["role"] == "predictor"}
    expected = {schema_module.column_name(control, entry["field"], "number") for control in EARLIER_CONTROLS for entry in HISTORY_FIELDS}
    restriction = {"kind": "earlier_outcome", "controls": EARLIER_CONTROLS, "slots": EARLIER_SLOTS}
    report.case(
        "R4",
        "G15",
        "an earlier-outcome control is accepted in its restricted table, which carries the config's controls and slots",
        names == expected and table.get("restriction") == restriction and table.get("family") == "hai_history" and not error,
        error=error[:120],
        columns=len(names),
    )
    groups = {column.get("source_group") for column in table.get("columns", []) if column["role"] == "predictor"}
    report.case(
        "R4",
        "G15",
        "the restricted table is one source group and is servable like any predictor table",
        groups == {"hai_history"} and built is not None and expected <= {item.split(":", 1)[1] for item in built["servable"]},
    )
    files = schema_module.generated_files(history) if built else {}
    report.case(
        "R4",
        "G15",
        "the restricted table has its model, YAML entry and Feast view",
        f"{schema_module.MATRIX_FOLDER}/feature_matrix_hai_history.sql" in files
        and "name: feature_matrix_hai_history" in files.get(schema_module.MATRIX_YAML, "")
        and 'feature_matrix_hai_history = view("feature_matrix_hai_history", True)' in files.get(schema_module.DEFINITIONS, ""),
    )
    report.case(
        "R4",
        "G15",
        "a lifted control has no problem in its own table",
        built is not None and bool(names) and not schema_module.role_problems(built),
    )
    committed = schema_module.load_schema()
    lifted = {control.lower() for control in EARLIER_CONTROLS}
    report.case(
        "R4",
        "G15",
        "without history fields the committed schema has no restricted table and no lifted control among its columns",
        not any("restriction" in item for item in committed["tables"].values())
        and not any(column["name"].split("__", 1)[0] in lifted for item in committed["tables"].values() for column in item["columns"]),
    )

    def seed_row(root: Path) -> None:
        with (root / schema_module.SEEDS / "frozen_care_compare_controls.csv").open("a") as handle:
            handle.write("C275,fct_x,m,v,registry_measure_sources,99\n")

    elsewhere = planted_root(base, "elsewhere", earlier_config(), with_rules(hai_history_fields=HISTORY_FIELDS), seed_row)
    report.case(
        "R5",
        "G15",
        "a lifted control outside its restricted table still stops the generator",
        refuses(lambda: schema_module.generated_files(elsewhere), "excluded from predictors"),
    )
    outside = copy.deepcopy(built) if built else copy.deepcopy(committed)
    moved = predictor_copy(built, "feature_matrix_hai_history", "c275__prior_sir_shrunk__number")
    moved.update(role="predictor", view="feature_matrix_care_compare", feast_type="Float64", type="double")
    outside["tables"]["feature_matrix_care_compare"]["columns"].append(moved)
    outside["servable"].append(f"feature_matrix_care_compare:{moved['name']}")
    report.case(
        "R5",
        "G15",
        "a lifted control column inside another predictor table is refused as a restricted control",
        any("restricted" in problem for problem in schema_module.role_problems(outside)),
    )
    for name, control in (("candidate_c281", "C281"), ("target_c269", "C269"), ("validation_e038", "E038")):
        planted = planted_root(base, name, earlier_config([*EARLIER_CONTROLS, control]), with_rules(hai_history_fields=HISTORY_FIELDS))
        report.case(
            "R5",
            "G15",
            f"another outcome control ({control}) named in the earlier-outcome config stops the generator",
            refuses(partial(schema_module.generated_files, planted), "earlier-outcome candidate"),
        )
    foreign = copy.deepcopy(built) if built else copy.deepcopy(committed)
    other = predictor_copy(built, "feature_matrix_hai_history", "c281__prior_sir_shrunk__number")
    other.update(name="c281__prior_sir_shrunk__number", role="predictor", view="feature_matrix_hai_history", feast_type="Float64", type="double")
    foreign["tables"].setdefault("feature_matrix_hai_history", {"role": "predictor", "restriction": restriction, "columns": []})["columns"].append(other)
    foreign["servable"].append(f"feature_matrix_hai_history:{other['name']}")
    report.case(
        "R5",
        "G15",
        "a control the config does not lift is refused inside the restricted table",
        any("restricted" in problem for problem in schema_module.role_problems(foreign)),
    )
    plain = copy.deepcopy(built) if built else copy.deepcopy(committed)
    ordinary = predictor_copy(built, "feature_matrix_hai_history", "c119__prior_sir_shrunk__number")
    ordinary.update(name="c119__prior_sir_shrunk__number", view="feature_matrix_hai_history")
    plain["tables"].setdefault("feature_matrix_hai_history", {"role": "predictor", "restriction": restriction, "columns": []})["columns"].append(ordinary)
    plain["servable"].append("feature_matrix_hai_history:c119__prior_sir_shrunk__number")
    report.case(
        "R5",
        "G15",
        "a control that is not lifted, even one that is no outcome control, is refused inside the restricted table",
        any("restricted table carries only" in problem for problem in schema_module.role_problems(plain)),
    )
    slot = planted_root(base, "slot", earlier_config(slots=[*EARLIER_SLOTS, "m1_ols"]), with_rules(hai_history_fields=HISTORY_FIELDS))
    report.case(
        "R6",
        "G15",
        "a slot outside the two prediction models stops the generator",
        refuses(lambda: schema_module.generated_files(slot), "earlier_outcomes.json", "schema"),
    )
    unknown = planted_root(
        base, "unknown_key", earlier_config(), edit_json(EARLIER_OUTCOMES, lambda d: d.update(unreviewed=True)), with_rules(hai_history_fields=HISTORY_FIELDS)
    )
    report.case(
        "R6",
        "G15",
        "an unknown key in the earlier-outcome config stops the generator",
        refuses(lambda: schema_module.generated_files(unknown), "earlier_outcomes.json", "schema"),
    )
    extra = planted_root(base, "history_unknown_key", earlier_config(), with_rules(hai_history_fields=[dict(HISTORY_FIELDS[0], unexpected="planted")]))
    report.case(
        "R6",
        "G15",
        "an unknown key in a history field entry stops the generator",
        refuses(lambda: schema_module.generated_files(extra), "hai_history_fields", "unknown key"),
    )
    report.case(
        "R6",
        "G15",
        "the refusal of a bad slot names where and why, never the rejected value",
        refuses(lambda: schema_module.generated_files(slot), "earlier_outcomes.json", "schema")
        and not refuses(lambda: schema_module.generated_files(slot), "m1_ols"),
    )
    absent = planted_root(base, "absent", with_rules(hai_history_fields=HISTORY_FIELDS), lambda root: (root / EARLIER_OUTCOMES).unlink(missing_ok=True))
    report.case(
        "R6", "G15", "a missing earlier-outcome config stops the generator", refuses(lambda: schema_module.generated_files(absent), "earlier_outcomes.json")
    )


def derived_field_cases(report: Report, base: Path, schema: dict[str, Any]) -> None:
    """R7: log, change and ordinal fields of a control are keys of the same family, named from the field; they carry the parent's control."""
    rules = {"log_fields": [HOSPITAL_LOG, CARE_LOG], "change_fields": [HOSPITAL_CHANGE], "ordinal_fields": [CARE_ORDINAL]}
    root = planted_root(base, "derived", with_rules(**rules, computed_fields=[]), narrow_sets)
    built, error = attempt(root)
    hospital, care = columns_of(built, "feature_matrix_hospital"), columns_of(built, "feature_matrix_care_compare")
    wanted = {
        "c038__value_log__number": (hospital, "value_log"),
        "c040__value_change__number": (hospital, "value_change"),
        "c143__value_log__number": (care, "value_log"),
        "c141__value_ordinal__number": (care, "value_ordinal"),
    }
    right = all(
        name in found
        and found[name]["pivot"]["match"]["field"] == field
        and found[name]["pivot"]["kind"] == "number"
        and found[name]["type"] == "double"
        and found[name]["role"] == "predictor"
        for name, (found, field) in wanted.items()
    )
    report.case(
        "R7",
        "G16",
        "log, change and ordinal fields become number columns that match the derived field",
        right,
        error=error[:120],
        found=sorted(set(wanted) & (set(hospital) | set(care))),
    )
    yearly = {row["measure_control"].lower() for row in schema_module.read_seed(ROOT, "cost_report_measures_recipe") if "per_year" in row["rule"]}
    unscaled = [
        name
        for name, column in columns_of(schema, "feature_matrix_hospital").items()
        if name.split("__value")[0] in yearly and "scaled to 365 days" not in column["description"]
    ]
    report.case(
        "R7",
        "G16",
        "the description of every cost report column of a yearly amount, its log included, names the 365 days",
        len(yearly) == 7 and not unscaled,
        controls=sorted(yearly),
        unscaled=unscaled,
    )
    plain = planted_root(base, "derived_plain", with_rules(log_fields=[], change_fields=[], ordinal_fields=[], computed_fields=[]), narrow_sets)
    plain_schema, _ = attempt(plain)
    old = {name: set(columns_of(plain_schema, name)) for name in ("feature_matrix_hospital", "feature_matrix_care_compare")}
    report.case(
        "R7",
        "G16",
        "derived fields only add columns: every existing column keeps its name",
        built is not None
        and old["feature_matrix_hospital"] <= set(hospital)
        and old["feature_matrix_care_compare"] <= set(care)
        and len(hospital) - len(old["feature_matrix_hospital"]) == 2,
    )
    report.case(
        "R7",
        "G16",
        "the derived columns raise no role problem",
        built is not None and set(wanted) <= set(hospital) | set(care) and not schema_module.role_problems(built),
    )
    for name, entry, words in (
        ("unknown", dict(HOSPITAL_LOG, control="C999"), ("no control seed gives",)),
        ("log_of_category", dict(CARE_ORDINAL, reason="planted"), ("number",)),
        ("no_reason", {key: value for key, value in HOSPITAL_LOG.items() if key != "reason"}, ("reason",)),
        ("with_an_unknown_key", dict(HOSPITAL_LOG, unexpected="planted"), ("unknown key",)),
    ):
        planted = planted_root(base, f"derived_{name}", with_rules(log_fields=[entry]))
        report.case(
            "R7",
            "G16",
            f"a log field that is {name.replace('_', ' ')} stops the generator",
            refuses(partial(schema_module.generated_files, planted), *words),
        )

    def seed_key(root: Path) -> None:
        with (root / schema_module.SEEDS / "frozen_hospital_controls.csv").open("a") as handle:
            handle.write("cost_report,C038,value_log,value,x,,,cost_report_measures,90\n")

    existing = planted_root(base, "existing_key", seed_key, with_rules(log_fields=[HOSPITAL_LOG]))
    report.case(
        "R7", "G16", "a derived field that is already a key stops the generator", refuses(lambda: schema_module.generated_files(existing), "already a key")
    )

    def plant_unknown_key(rules: dict[str, Any], name: str) -> None:
        rules[name][0].update(unexpected="planted")

    for listed in ("categories", "both_kinds"):
        extra_key = planted_root(base, f"{listed}_unknown_key", edit_json(schema_module.RULES, partial(plant_unknown_key, name=listed)))
        report.case(
            "R7",
            "G16",
            f"an unknown key in a {listed} entry stops the generator",
            refuses(partial(schema_module.generated_files, extra_key), listed, "unknown key"),
        )
    ordinal = planted_root(base, "ordinal_of_number", with_rules(ordinal_fields=[HOSPITAL_LOG]))
    report.case("R7", "G16", "an ordinal field of a number key stops the generator", refuses(lambda: schema_module.generated_files(ordinal), "category"))
    twice = planted_root(base, "twice", with_rules(log_fields=[HOSPITAL_LOG, HOSPITAL_LOG]))
    report.case("R7", "G16", "the same derived field listed twice stops the generator", refuses(lambda: schema_module.generated_files(twice), "twice"))


PACKAGE_THREE_WINDOW = {
    "log_bed_count": ("double", "none", "pos"),
    "or_per_100_beds": ("double", "none", "pos"),
    "rn_per_bed": ("double", "none", "pos"),
    "ownership_class": ("varchar", "own_snapshot_classification", "pos"),
    "cmi_cases_log": ("double", "none", "cmi"),
    "cmi_change": ("double", "none", "cmi"),
}
PACKAGE_THREE_COLUMNS = {
    "feature_matrix_hospital": {
        "c038__value_log__number": "value_log",
        "c057__value_log__number": "value_log",
        "c028__value_change__number": "value_change",
        "c040__value_change__number": "value_change",
        "c045__value_change__number": "value_change",
        "c054__value_change__number": "value_change",
        "c030__rnhr_change__number": "rnhr_change",
    },
    "feature_matrix_care_compare": {"c143__value_log__number": "value_log", "c141__value_ordinal__number": "value_ordinal"},
    "feature_matrix_county_measures": {"c198__rucc_code_ordinal__number": "rucc_code_ordinal"},
    "feature_matrix_county_context": {"c191__density_log__number": "density_log"},
    "feature_matrix_operations": {
        "c069__any_event__number": "any_event",
        "c060_03__owner_system_size_log__number": "owner_system_size_log",
        "c060_03__is_system_member__number": "is_system_member",
    },
}
DENSITY = {"family": "county_context", "source": "svi", "control": "C191", "field": "density_log", "reason": "planted"}


REGISTER_SEED = "dbt/seeds/features/register_coverage.csv"
REGISTER_MODEL = "dbt/models/features/int_spine_operations_measures.sql"
REGISTER_COVERAGE = ("cms_change_of_ownership", "2016-01-01")


def register_coverage_problems(model_text: str, seed_text: str) -> list[str]:
    """What is wrong with the coverage start of the change-of-ownership register: it must be the one reviewed row of the seed, read by the model, and the
    model must not take it from the earliest event of the data or write it as a date."""
    problems = []
    rows = [line.split(",") for line in seed_text.strip().splitlines()[1:]]
    if [row[:2] for row in rows] != [list(REGISTER_COVERAGE)]:
        problems.append("the seed does not hold the one reviewed coverage row")
    elif not rows[0][2].startswith("https://data.cms.gov/") or not rows[0][3]:
        problems.append("the coverage row has no citation")
    if "ref('register_coverage')" not in model_text:
        problems.append("the model does not read the reviewed coverage seed")
    if "min(effective_date)" in model_text:
        problems.append("the model takes the coverage start from the earliest event")
    if f"date '{REGISTER_COVERAGE[1]}'" in model_text:
        problems.append("the model writes the coverage start as a date")
    return problems


def register_coverage_cases(report: Report) -> None:
    """R9: the coverage start of the change-of-ownership register has one reviewed place, the seed, and the true zero of C069 reads it (design 2.6)."""
    model, seed = (ROOT / REGISTER_MODEL).read_text(), (ROOT / REGISTER_SEED).read_text()
    report.case("R9", "G18", "the coverage start of the register is the reviewed seed row, read by the model", not register_coverage_problems(model, seed))
    old_rule = model.replace("select coverage_start as register_start", "select min(effective_date) as register_start")
    literal = model.replace("select coverage_start as register_start", "select date '2016-01-01' as register_start")
    for name, planted_model, planted_seed in (
        ("takes the coverage start from the earliest event", old_rule, seed),
        ("writes the coverage start as a date in the model", literal, seed),
        ("has a seed date other than the cited one", model, seed.replace("2016-01-01", "2017-01-01")),
        ("has a seed row without a citation", model, seed.replace("https://data.cms.gov/", "https://example.invalid/")),
    ):
        report.case("R9", "G18", f"a register coverage that {name} is refused", bool(register_coverage_problems(planted_model, planted_seed)))


def package_three_cases(report: Report, base: Path, schema: dict[str, Any]) -> None:
    """R9: the hospital-window and derived columns of package 3 (design 2.5, 2.6, 2.10, 2.11): their names, kinds and masks, the computed-field list, the
    generated seed that tells the long models which derived rows to write, and RNs per bed (an RN count of 0 is missing, owner decision of Nov 9 2026)."""
    volumes = columns_of(schema, "feature_matrix_hospital")
    described = {name: volumes.get(name, {}).get("description", "") for name in ("c087_01__tot_dschrgs__number", "c087_02__tot_dschrgs__number")}
    report.case(
        "R9",
        "PV1",
        "the description of each procedure volume says that it is the sum of the published rows and a lower bound",
        all("sum of the published" in text and "lower bound" in text for text in described.values())
        and "lower bound" not in volumes["c087__tot_dschrgs__number"]["description"],
        descriptions=described,
    )
    window = columns_of(schema, schema_module.WINDOW_TABLE)
    found = {
        name: (window[name]["type"], window[name]["mask"], window[name].get("source_group"))
        for name in PACKAGE_THREE_WINDOW
        if name in window and window[name]["role"] == "predictor"
    }
    report.case(
        "R9",
        "G18",
        "the window table has log beds, ORs per 100 beds, RNs per bed, ownership class, log CMI cases and CMI change with their masks",
        found == PACKAGE_THREE_WINDOW,
        found=sorted(found),
    )
    report.case(
        "R9",
        "G18",
        "RNs per bed is a predictor of the window table, and the table holds neither the RN count nor the operating room count",
        "rn_per_bed" in window and window["rn_per_bed"]["role"] == "predictor" and not {"rn_count", "operating_room_count"} & set(window),
    )
    for table, wanted in PACKAGE_THREE_COLUMNS.items():
        columns = columns_of(schema, table)
        right = all(
            name in columns
            and columns[name]["pivot"]["kind"] == "number"
            and columns[name]["pivot"]["match"].get("field") == field
            and columns[name]["role"] == "predictor"
            for name, field in wanted.items()
        )
        report.case("R9", "G18", f"{table} carries the derived columns {', '.join(sorted(wanted))} that match their derived field", right)
    operations = columns_of(schema, "feature_matrix_operations")
    report.case(
        "R9",
        "G18",
        "every operations column matches the field value or the field of its derived key, so a derived key does not collide with its control",
        all("field" in column["pivot"]["match"] for column in operations.values() if column["pivot"] is not None),
    )
    seed = schema_module.generated_files(ROOT).get(DERIVED_SEED, "")
    seed_rows = seed.splitlines()[1:]
    wanted_rows = sum(len(json.loads((ROOT / schema_module.RULES).read_text()).get(name, [])) for name in DERIVED_LISTS)
    report.case(
        "R9",
        "G19",
        "the generated derived-field seed has one row for each reviewed derived field",
        len(seed_rows) == wanted_rows and wanted_rows > 0,
        rows=len(seed_rows),
    )
    report.case(
        "R9",
        "G19",
        "a hand-edited derived-field seed is named",
        any(DERIVED_SEED in line for line in schema_module.check(planted_root(base, "stale_seed", partial(hand_edit, DERIVED_SEED)))),
    )
    for name, entry, words in (
        ("unknown_control", dict(DENSITY, control="C999"), ("no control seed gives",)),
        ("unknown_key", dict(DENSITY, unexpected="planted"), ("unknown key",)),
        ("no_reason", {key: value for key, value in DENSITY.items() if key != "reason"}, ("reason",)),
        ("already_a_key", dict(DENSITY, field="e_totpop"), ("already a key",)),
    ):
        planted = planted_root(base, f"computed_{name}", with_rules(computed_fields=[entry]))
        report.case(
            "R9",
            "G18",
            f"a computed field that is {name.replace('_', ' ')} stops the generator",
            refuses(partial(schema_module.generated_files, planted), *words),
        )
    twice = planted_root(base, "computed_twice", with_rules(computed_fields=[DENSITY, DENSITY]))
    report.case("R9", "G18", "the same computed field listed twice stops the generator", refuses(lambda: schema_module.generated_files(twice), "twice"))


def grouping_role_cases(report: Report, base: Path) -> None:
    """R8: the grouping role is offline only: never a predictor, never in a view, never served."""
    planted = (*schema_module.WINDOW_COLUMNS, ("owner_group_id", "varchar", "grouping", "owner_group_id", "none"))
    described = {**schema_module.WINDOW_DESCRIPTIONS, "owner_group_id": "planted group"}
    with mock.patch.object(schema_module, "WINDOW_COLUMNS", planted), mock.patch.object(schema_module, "WINDOW_DESCRIPTIONS", described):
        built, error = attempt(ROOT)
        column = columns_of(built, schema_module.WINDOW_TABLE).get("owner_group_id", {})
        files = schema_module.generated_files(ROOT) if built else {}
    report.case(
        "R8",
        "G17",
        "a grouping column is stored in its table with no view, no Feast type, no source group and no place in the servable list",
        column.get("role") == "grouping"
        and column.get("view") is None
        and column.get("feast_type") is None
        and "source_group" not in column
        and built is not None
        and not any(item.endswith(":owner_group_id") for item in built["servable"])
        and "owner_group_id" not in files.get(schema_module.DEFINITIONS, "")
        and not schema_module.role_problems(built or {"excluded_controls": [], "tables": {}, "servable": []}),
        error=error[:120],
    )
    broken = copy.deepcopy(built) if built else copy.deepcopy(schema_module.load_schema())
    for entry in columns_of(broken, schema_module.WINDOW_TABLE).values():
        if entry["name"] == "owner_group_id":
            entry.update(view=schema_module.WINDOW_TABLE, feast_type="String")
    report.case(
        "R8",
        "G17",
        "a grouping column registered in a view is refused as a grouping column",
        any("grouping" in problem for problem in schema_module.role_problems(broken)),
    )
    served = copy.deepcopy(built) if built else copy.deepcopy(schema_module.load_schema())
    served["servable"].append(f"{schema_module.WINDOW_TABLE}:owner_group_id")
    report.case(
        "R8",
        "G17",
        "a grouping column in the servable list is refused as a grouping column",
        any("grouping" in problem for problem in schema_module.role_problems(served)),
    )
    unknown = tuple((name, kind, "bogus" if name == "ccn" else role, source, mask) for name, kind, role, source, mask in schema_module.WINDOW_COLUMNS)
    with mock.patch.object(schema_module, "WINDOW_COLUMNS", unknown):
        report.case(
            "R8", "G17", "a window column with a role outside the closed list stops the generator", refuses(lambda: schema_module.build_schema(ROOT), "role")
        )


def regeneration_cases(report: Report, base: Path) -> None:
    """R9: regeneration is byte-identical to the committed files and to itself."""
    root = planted_root(base, "regenerate")
    first = {path: (root / path).read_bytes() for path in schema_module.generate(root)}
    second = {path: (root / path).read_bytes() for path in schema_module.generate(root)}
    committed = {path: (ROOT / path).read_bytes() for path in first}
    report.case(
        "R9", "G2", "generating twice, and generating from the committed rules, gives the committed bytes", first == second == committed, files=len(first)
    )


def settings_cases(report: Report) -> None:
    """E30: no teardown, closed settings, database numbers."""
    files = [*sorted((ROOT / "feature_store").glob("*.py")), *sorted((ROOT / "scripts/features").glob("*.py"))]
    needle = ".teardown("
    # The AWS profile cases call the project registry store's method against a stand-in bucket, to show it deletes only the registry object.
    cases = {Path(__file__).name, "feast_aws_cases.py"}
    hits = [path.name for path in files if needle in path.read_text() and path.name not in cases]
    report.case("E30", "B7", "no code calls Feast teardown", not hits, files=len(files), hits=hits)
    report.case("E30", "B7", "the teardown scan finds a planted call", needle in "store.teardown()")
    definitions = (ROOT / schema_module.DEFINITIONS).read_text()
    sources = definitions.count("IcebergSource(")
    report.case(
        "E30",
        "B8",
        "every IcebergSource in the definitions sets credential_vending=False (Polaris cannot vend credentials)",
        sources == 2 and definitions.count("credential_vending=False,") == sources,
        sources=sources,
    )
    report.case(
        "E30",
        "B8",
        "the vending detector finds a source without the option",
        definitions.replace("        credential_vending=False,\n", "", 1).count("credential_vending=False,") != sources,
    )
    report.case(
        "E30",
        "G13",
        "the definitions close the namespace and catalog type, and allow the SQL catalog only for features_e2e inside the run folder",
        'NAMESPACES = ("features", "features_e2e")' in definitions
        and 'CATALOG_TYPES = ("rest", "sql")' in definitions
        and 'namespace != "features_e2e"' in definitions
        and 'startswith(f"sqlite:///{folder}/")' in definitions,
    )
    yaml_path = ROOT / "feature_store/feature_store.yaml"
    if yaml_path.is_file():
        text = yaml_path.read_text()
        report.case(
            "E30",
            "D13",
            "feature_store.yaml keeps the entity hashes in database 1, skips deduplication and holds no literal password",
            "db=1" in text and "skip_dedup: true" in text and "password=${REDIS_PASSWORD}" in text,
        )
    else:
        report.pending(
            "E30",
            "D13, B9",
            "feature_store.yaml database numbers and unset-variable refusal",
            "feature store configuration",
            "feature_store/feature_store.yaml is missing",
        )


def pipeline_quality_case(report: Report) -> None:
    """E04: ``pipeline_quality --kind features`` hands the launcher's arguments to the features validation."""
    from scripts.lakehouse import pipeline_quality

    seen: list[list[str]] = []

    def fake_main() -> int:
        seen.append(list(sys.argv[1:]))
        return 0

    from scripts.features import feature_validation

    arguments = ["--kind", "features", "--database", "/x/staging.duckdb", "--suites", "/s", "--baselines", "/b.json", "--output", "/o/result.json"]
    with (
        mock.patch.object(feature_validation, "main", fake_main),
        mock.patch.object(pipeline_quality, "read_record", lambda *_: ({"counts": {}}, "d" * 64)),
        mock.patch.object(sys, "argv", ["pipeline_quality", *arguments]),
        mock.patch.object(sys, "stdout", new=mock.MagicMock()),
    ):
        code = pipeline_quality.main()
    report.case(
        "E04",
        "H8",
        "--kind features calls the features validation with the launcher's arguments minus --kind",
        code == 0 and seen == [arguments[2:]],
        seen=len(seen),
    )


def tool_interpreter_case(report: Report) -> None:
    """The dbt build children run in the tool environment's interpreter whatever interpreter runs this runner, so publish_offline can run under .venv."""
    child = run_tool(["-c", "import sys; print(sys.prefix)"], 60)
    reported = Path(child.stdout.strip()) if child.returncode == 0 else None
    report.case(
        "E02",
        "H5",
        "a build child runs .tools/sqlfluff/bin/python, not the runner's own interpreter",
        reported is not None and reported.resolve() == (ROOT / ".tools/sqlfluff").resolve(),
    )


MODEL_SETS = {
    "m1": ("m1_ols", True),
    "m2": ("m2_elastic_net", True),
    "m3": ("m3_mixed", False),
    "m4": ("m4_boosting", True),
    "m5": ("m5_spatial", False),
    "m6": ("m6_fixed_effects", False),
}
LIST_FOLDER = "config/training/feature_lists"
LABEL_VIEW_NAMES = [f"label_hai_{number}" for number in range(1, 7)]


def list_references(slot: str, root: Path = ROOT) -> list[str]:
    """The references of one feature list file, in file order."""
    references: list[str] = json.loads((root / LIST_FOLDER / f"{slot}.json").read_text())["references"]
    return references


def model_set_cases(report: Report) -> None:
    """M01 to M10: the model sets of the schema (one table, one Feast view and one Feast service per feature list), each defect planted in a scratch copy."""
    schema = schema_module.load_schema()
    sets: dict[str, Any] = schema.get("model_sets", {})
    definitions = (ROOT / schema_module.DEFINITIONS).read_text()
    report.case("M01", "FS1", "the schema names the six model sets m1 to m6", sorted(sets) == sorted(MODEL_SETS), sets=sorted(sets))
    exact, flags = [], []
    for set_id, (slot, online) in MODEL_SETS.items():
        entry = sets.get(set_id, {})
        columns = entry.get("columns", [])
        names = [column["name"] for column in columns if column["role"] == "predictor"]
        exact.append(
            names == [reference.split(":", 1)[1] for reference in list_references(slot)]
            and [c["name"] for c in columns[:2]] == ["spine_key", "event_timestamp"]
        )
        flags.append(entry.get("table") == f"feature_matrix_{set_id}" and entry.get("online") is online and entry.get("view") == f"model_{set_id}")
    report.case(
        "M02", "FS1", "each set holds the key, the event time and exactly the columns of its list in list order", all(exact) and len(exact) == 6, exact=exact
    )
    report.case(
        "M03",
        "FS5",
        "the tables are feature_matrix_<set>, the views model_<set>, and only m1, m2 and m4 are online",
        all(flags) and len(flags) == 6,
        flags=flags,
    )
    views: dict[str, tuple[str, bool, list[str]]] = getattr(schema_module, "model_views_in_definitions", lambda text: {})(definitions)
    report.case(
        "M04",
        "FS5",
        "the definitions register one view model_<set> over feature_matrix_<set> per set with the set's online flag and columns",
        all(
            views.get(f"model_{set_id}") == (f"feature_matrix_{set_id}", online, [reference.split(":", 1)[1] for reference in list_references(slot)])
            for set_id, (slot, online) in MODEL_SETS.items()
        ),
        views=sorted(views),
    )
    services: dict[str, list[str]] = getattr(schema_module, "model_services_in_definitions", lambda text: {})(definitions)
    report.case(
        "M05",
        "FS5",
        "the definitions register one feature service model_<set> per set with its view and the six label views, and no group attribute",
        all(services.get(f"model_{set_id}") == [f"model_{set_id}_view", *LABEL_VIEW_NAMES] for set_id in MODEL_SETS),
        services=sorted(services),
    )
    domain: list[str] = getattr(schema_module, "servable_in_definitions", lambda text: [])(definitions)
    report.case(
        "M06", "FS5", "the domain predictor views stay registered beside the model views until nothing reads them", len(domain) == len(schema["servable"]) > 0
    )
    hashes = {set_id: getattr(schema_module, "set_schema_sha256", lambda name, **options: "")(set_id) for set_id in MODEL_SETS}
    report.case(
        "M07", "FS6", "every set has its own 64-digit schema hash", all(len(value) == 64 for value in hashes.values()) and len(set(hashes.values())) == 6
    )
    with tempfile.TemporaryDirectory(prefix="model_set_cases_") as folder:
        base = Path(folder)

        def edit_list(slot: str, change: Callable[[list[str]], None]) -> Callable[[Path], None]:
            return edit_json(f"{LIST_FOLDER}/{slot}.json", lambda document: change(document["references"]))

        unknown, message = attempt(planted_root(base, "unknown", edit_list("m1_ols", lambda refs: refs.append("feature_matrix_hospital:c999__value__number"))))
        report.case(
            "M08",
            "FS1",
            "a list reference that is no predictor column of the schema is refused and named",
            unknown is None and "feature_matrix_hospital:c999__value__number" in message,
            message=message[:200],
        )
        doubled, message = attempt(planted_root(base, "doubled", edit_list("m3_mixed", lambda refs: refs.append(refs[0]))))
        report.case(
            "M09",
            "FS1",
            "a list that names a column twice is refused and the column is named",
            doubled is None and refs_name(list_references("m3_mixed")[0]) in message,
        )
        missing, message = attempt(planted_root(base, "missing", lambda root: (root / LIST_FOLDER / "m5_spatial.json").unlink()))
        report.case("M10", "FS1", "a set whose list file is missing is refused and the file is named", missing is None and "m5_spatial" in message)

        def drop_last(refs: list[str]) -> None:
            refs.pop()

        shorter = planted_root(base, "shorter", edit_list("m1_ols", drop_last))
        short_schema, _ = attempt(shorter)
        changed = getattr(schema_module, "set_schema_sha256", lambda name, **options: "")
        report.case(
            "M11",
            "FS6",
            "dropping one reference changes that set's hash and no other set's hash",
            short_schema is not None
            and changed("m1", root=shorter, schema=short_schema) != hashes["m1"]
            and all(changed(name, root=shorter, schema=short_schema) == hashes[name] for name in MODEL_SETS if name != "m1"),
        )
        try:
            flipped = planted_root(base, "flipped", edit_json(schema_module.RULES, lambda document: document["model_sets"]["m3"].update(online=True)))
        except KeyError:
            report.case("M12", "FS5", "the rules file has no model_sets entry to flip", False)
            report.case("M13", "FS1", "no scratch copy to hand edit", False)
            return
        report.case(
            "M12",
            "FS5",
            "the generator check notices a set whose online flag differs from the committed definitions",
            any(schema_module.DEFINITIONS in problem for problem in schema_module.check(flipped)),
        )
        hand_edit("dbt/models/features/matrix/feature_matrix_m1.sql", flipped)
        report.case(
            "M13",
            "FS1",
            "the generator check notices a hand edit of a generated set model",
            any("feature_matrix_m1.sql" in problem for problem in schema_module.check(flipped)),
        )


def service_mapping_cases(report: Report) -> None:
    """M14 to M17: the generated services name no hospital window view, so the state and county group attributes stay in the offline read; no feature list
    names them; and the mapping from the domain references of a model's lists to the service's references is defined, validated and equal to what the
    services serve."""
    from scripts.features import training_extract

    schema = schema_module.load_schema()
    definitions = (ROOT / schema_module.DEFINITIONS).read_text()
    served: dict[str, tuple[str, ...]] = getattr(schema_module, "service_references_in_definitions", lambda text: {})(definitions)
    window = "feature_matrix_hospital_window"
    offline = getattr(schema_module, "offline_group_references", lambda: ())()
    report.case(
        "M14",
        "FS5",
        "no generated service names the hospital window view: m1, m2 and m4 (the online sets) select only their own view and the label views",
        len(served) == len(MODEL_SETS)
        and all(not any(name.startswith(f"{window}:") for name in references) for references in served.values())
        and all(all(name.startswith((f"model_{set_id}:", "label_hai_")) for name in served[f"model_{set_id}"]) for set_id in ("m1", "m2", "m4")),
        services=sorted(served),
        offline=list(offline),
    )
    lists = {name for slot, _ in MODEL_SETS.values() for name in (reference.split(":", 1)[1] for reference in list_references(slot))}
    report.case(
        "M15",
        "FS5",
        "no feature list names state_code or county_fips: they are identity, not predictors",
        not lists & {"state_code", "county_fips"},
        lists=len(lists),
    )
    mapping = getattr(schema_module, "service_references", None)
    equal: dict[str, bool | str] = {}
    for set_id in MODEL_SETS:
        try:
            domain, _, _ = training_extract.model_references(ROOT, schema, set_id)
            equal[set_id] = (
                bool(offline)
                and set(offline) <= set(domain)
                and mapping is not None
                and sorted(mapping(schema, set_id, [name for name in domain if name not in offline])) == sorted(served.get(f"model_{set_id}", ())) != []
            )
        except Exception as error:
            equal[set_id] = False
            equal[f"{set_id} error"] = type(error).__name__
    report.case(
        "M16",
        "FS5",
        "the mapped references of each model's lists and labels equal the references its service serves, and the offline group attributes are the rest",
        all(value is True for value in equal.values()) and len(equal) == len(MODEL_SETS),
        equal=equal,
    )
    own = next(reference for reference in list_references("m1_ols") if not reference.startswith(window))
    first = schema["model_sets"]["m1"]["columns"][2]["name"]
    outside = next(name for name in (column["name"] for column in schema["model_sets"]["m2"]["columns"]) if name not in lists_of(schema, "m1"))
    table = {
        "a listed column maps to its model view": mapping(schema, "m1", [own]) == [f"model_m1:{own.split(':', 1)[1]}"] if mapping else False,
        "a label keeps its own view": mapping(schema, "m1", ["label_hai_1:hai_1__sir__number"]) == ["label_hai_1:hai_1__sir__number"] if mapping else False,
        "the first listed column maps": bool(first) and mapping is not None,
    }
    refused = {}
    for label, reference in (
        (
            "a column that is not in the model's view",
            next((f"{c['source_table']}:{outside}" for c in schema["model_sets"]["m2"]["columns"] if c["name"] == outside), ""),
        ),
        ("a column of a view other than its source table", f"label_hai_1:{own.split(':', 1)[1]}"),
        ("an unknown view", "no_such_view:c001__value__number"),
        ("an offline group attribute", f"{window}:state_code"),
        ("the other offline group attribute", f"{window}:county_fips"),
    ):
        refused[label] = mapping is not None and refuses(partial(mapping, schema, "m1", [reference]), reference.split(":", 1)[1]) if reference else False
    report.case(
        "M17",
        "FS5",
        "the mapping maps listed columns to the model view, keeps labels, and refuses any other reference, the offline group attributes included, by name",
        all(table.values()) and all(refused.values()),
        table=table,
        refused=refused,
    )


def lists_of(schema: dict[str, Any], set_id: str) -> set[str]:
    """The column names of one model set's view."""
    return {column["name"] for column in schema["model_sets"][set_id]["columns"]}


def refs_name(reference: str) -> str:
    """The column name of a ``<view>:<column>`` reference."""
    return reference.split(":", 1)[1]


def feature_set_cases(report: Report) -> None:
    """F01 to F10: the set ids, the tables each set publishes, the newest base run and the online decision (nothing, offline, load or hold)."""
    feature_sets: Any = importlib.import_module("scripts.features.feature_sets")
    schema = schema_module.load_schema()
    plan = features_publish.publish_plan("publish_fixture")
    legacy = sorted(plan.tables)
    accepted = [feature_sets.checked(value) for value in ("", None, "all", "base", "m1", "m6")]
    report.case("F01", "FS2", "an empty set and all are the single path and base, m1 to m6 are accepted", accepted == ["", "", "", "base", "m1", "m6"])
    report.case(
        "F02",
        "FS2",
        "any other set value is refused by value",
        all(refuses(partial(feature_sets.checked, value), repr(value)) for value in ("m7", "M1", "ALL", " m1", "base,m1")),
    )
    domain = feature_sets.domain_tables(schema)
    base = feature_sets.set_tables("base", legacy, schema)
    report.case(
        "F03",
        "FS1",
        "base publishes every contract table, the six domain matrices included, and the single path publishes the same tables",
        len(domain) == 6
        and base == legacy
        and set(domain) <= set(base)
        and {"int_hospital_spine", "label_matrix_hai_outcomes", "feature_build_inputs"} <= set(base),
        tables=len(base),
    )
    report.case(
        "F04",
        "FS1",
        "each model set publishes exactly feature_matrix_<set>, keyed by the spine key",
        all(
            feature_sets.set_tables(name, legacy, schema) == [f"feature_matrix_{name}"]
            and feature_sets.scoped_plan(plan, name, schema).tables == {f"feature_matrix_{name}": ("spine_key",)}
            for name in feature_sets.MODEL_SETS
        ),
    )
    scoped = feature_sets.scoped_plan(plan, "m2", schema)
    report.case(
        "F05",
        "FS2",
        "a scoped plan keeps the namespaces and the runs table; base and the single path keep the whole contract",
        scoped.namespaces == plan.namespaces
        and scoped.runs_table == plan.runs_table
        and sorted(scoped.tables) == ["feature_matrix_m2"]
        and feature_sets.scoped_plan(plan, "", schema) is plan
        and feature_sets.scoped_plan(plan, "base", schema) is plan,
    )

    def row(run: str, tables: list[str], committed: str = "2026-11-09T00:00:00Z") -> dict[str, Any]:
        return {"run_id": run, "committed_at": committed, "snapshot_set": dict.fromkeys(tables, 1)}

    base_run, model_run = (lambda run: row(run, base)), (lambda run: row(run, ["feature_matrix_m1"]))
    rows = [
        base_run("features_00000001"),
        model_run("features_elastic_net_00000002"),
        base_run("features_00000003"),
        model_run("features_elastic_net_00000004"),
    ]
    found = feature_sets.newest_base_row(rows, base)
    report.case(
        "F06",
        "FS3",
        "the newest base run is the newest row that names every base table, past later model rows",
        found is not None and found["run_id"].endswith("00000003"),
    )
    report.case(
        "F07",
        "FS3",
        "model rows alone, or a base row short of one table, are no base run",
        feature_sets.newest_base_row([model_run("features_elastic_net_00000002"), row("features_00000003", base[:-1])], base) is None,
    )
    report.case(
        "F08",
        "FS3",
        "a run of the single path counts as a base run",
        feature_sets.newest_base_row([row("features_00000001", legacy)], base) is not None,
    )
    retired_run = row("features_14bad53c", base, "2026-11-07T13:37:42Z")
    fresh_run = row("features_00000005", base, "2026-11-13T01:00:00Z")

    def newest_in(namespace: str, rows: list[dict[str, Any]]) -> str | None:
        """The run ID of the newest base row of the namespace, None for no base run or for a call that fails."""
        try:
            found = feature_sets.newest_base_row(rows, base, namespace=namespace)
        except Exception:
            return "raised"
        return None if found is None else str(found["run_id"])

    report.case(
        "F18",
        "FS7",
        "a run committed before the features cutover is no base run: the newest base run is the first row after it, or none",
        newest_in("features", [retired_run]) is None and newest_in("features", [retired_run, fresh_run]) == fresh_run["run_id"],
    )
    report.case(
        "F19",
        "FS7",
        "the cutover covers the real features namespace only: the same old row is a base run in the fixture namespace",
        newest_in("features_e2e", [retired_run]) == retired_run["run_id"],
    )
    cutover = (
        json.loads((ROOT / "data_contracts/features/retired_publications.json").read_text()).get("namespaces", {}).get("features", {}).get("retired_before", "")
    )
    report.case(
        "F20",
        "FS7",
        "the recorded cutover follows the last single-path run (committed 2026-11-07T13:37:42Z) and precedes the first per-model run (2026-11-12T19:36:36Z)",
        isinstance(cutover, str) and "2026-11-07T13:37:42Z" < cutover <= "2026-11-12T19:36:36Z",
        cutover=cutover,
    )
    names = json.loads(feature_sets.MODEL_CONTRACT.read_text())["registered_models"]
    hashes = {name: schema_module.set_schema_sha256(name, schema=schema) for name in feature_sets.MODEL_SETS}

    def decide(feature_set: str, models: dict[str, dict[str, str]]) -> str:
        # The newest Production record of each infection type (None for a type no promotion wrote a record for), as feast_sets.stored_production reads them.
        records = {hai_type: (dict(models[hai_type]) if hai_type in models else None) for hai_type in names}
        production = list(feature_sets.production_models(records, feature_set).values())
        return str(feature_sets.online_action(feature_set, schema, hashes.get(feature_set, ""), production))

    same = {"feature_set": "m1", "feature_set_schema_sha256": hashes["m1"]}
    other = {"feature_set": "m1", "feature_set_schema_sha256": "0" * 64}
    untagged = {"feature_set": "m1"}
    elsewhere = {"feature_set": "m2", "feature_set_schema_sha256": "0" * 64}
    table = {
        "base never loads online": decide("base", {"HAI_1": other}) == "none",
        "a set that is not online publishes offline": decide("m3", {"HAI_1": {"feature_set": "m3", "feature_set_schema_sha256": "0" * 64}}) == "offline",
        "no Production model at all loads online": decide("m1", {}) == "load",
        "a Production model of another set only loads online": decide("m1", {"HAI_1": elsewhere}) == "load",
        "a Production model with the same set hash loads online": decide("m1", {"HAI_1": same}) == "load",
        "a Production model with another set hash holds the load": decide("m1", {"HAI_1": other}) == "hold",
        "a Production model without the hash tag holds the load": decide("m1", {"HAI_1": untagged}) == "hold",
        "one differing model of six types holds the load": decide("m1", {"HAI_1": same, "HAI_2": same, "HAI_3": other}) == "hold",
        "all models of the set with the same hash load online": decide("m1", {"HAI_1": same, "HAI_2": same}) == "load",
    }
    report.case(
        "F09", "FS6", "the online decision for base, an offline set, no model, a matching model and a differing model", all(table.values()), table=table
    )
    from scripts.lakehouse import layer_run

    def job(feature_set: str, layer: str = "features") -> Any:
        return layer_run.Job(layer, RUN, "publish_fixture", Path("/nonexistent"), input_run=BASE_RUN, feature_set=feature_set)

    report.case(
        "F11",
        "FS2",
        "a model set job reads base_pins.json and base_input; base, the single path and gold read the gold pin",
        all(job(name).pin_name == "base_pins.json" and job(name).input_name == "base_input" for name in feature_sets.MODEL_SETS)
        and all(job(name).pin_name == "gold_pins.json" and job(name).input_name == "gold_input" for name in ("", "base"))
        and job("", "gold").pin_name == "silver_pins.json"
        and [job(name).model_set for name in ("", "base", "m1")] == [False, False, True],
    )
    with tempfile.TemporaryDirectory(prefix="layer_set_cases_") as folder:
        record = job("m1", "features")
        run_folder = Path(folder)
        (run_folder / "layer_run.json").write_text(json.dumps({"feature_set": "m1"}) + "\n")
        with mock.patch.object(layer_run.Job, "folder", run_folder):
            layer_run.check_feature_set(record)
            report.case(
                "F12",
                "FS2",
                "a phase that names another set than the pin recorded, or none, is refused",
                refuses(lambda: layer_run.check_feature_set(job("m2")), "FEATURE_SET", "'m1'")
                and refuses(lambda: layer_run.check_feature_set(job("")), "FEATURE_SET"),
            )
            (run_folder / "layer_run.json").write_text(json.dumps({"schema": 1}) + "\n")
            layer_run.check_feature_set(job(""))
            report.case(
                "F13",
                "FS2",
                "a run of the single path records no set and every phase names none",
                refuses(lambda: layer_run.check_feature_set(job("base")), "FEATURE_SET"),
            )
    report.case(
        "F10",
        "FS6",
        "a model set whose online flag is false never reaches the hold path, whatever its model hash",
        all(decide(name, {"HAI_1": {"feature_set": name, "feature_set_schema_sha256": "0" * 64}}) == "offline" for name in ("m3", "m5", "m6")),
    )
    single_path_value_cases(report, layer_run)
    column_change_cases(report, schema)


class ColumnSpark:
    """The Spark call ``gold_publish.column_changes`` makes: ``spark.table(name).schema.fields``, answered from a table of name to column types. The read of
    the committed snapshots' fields (``uncommitted_columns``) needs Iceberg, so ``column_change_cases`` answers it."""

    def __init__(self, tables: dict[str, dict[str, str]]) -> None:
        self.tables = tables

    def table(self, name: str) -> Any:
        fields = [Field(column, kind) for column, kind in self.tables[name].items()]
        return type("Frame", (), {"schema": type("Schema", (), {"fields": fields})()})()


class Field:
    """A Spark struct field: its name and a type whose simple string is ``kind``."""

    def __init__(self, name: str, kind: str) -> None:
        self.name = name
        self.dataType = type("DataType", (), {"simpleString": staticmethod(lambda: kind)})()


def column_change_cases(report: Report, schema: dict[str, Any]) -> None:
    """F17: the features publish refuses a removed or retyped committed column of a model set table by table and column, and says the change waits for the
    new-table path (owner decision "Removed or retyped predictors in a published set", Nov 10 2026). Another table keeps the plain refusal, and an added
    column still evolves the table. A column that no committed snapshot holds is dropped, not refused. The publish engine's own column check runs against a
    stand-in of its Spark call and of ``uncommitted_columns``."""
    table = schema["model_sets"]["m1"]["table"]
    plain = sorted(name for name in features_publish.publish_plan("publish_fixture").tables if not name.startswith("feature_matrix_m"))[0]
    committed = {"spine_key": "string", "beds": "double", "rate": "double"}

    def changes(name: str, export: dict[str, str], feature_set: str, uncommitted: frozenset[str] = frozenset()) -> Any:
        spark = ColumnSpark({f"ns.{name}": committed, "export": export})
        plan = features_publish.publish_plan("publish_fixture", feature_set=feature_set)
        ctx = type("Ctx", (), {"spark": spark, "plan": plan, "fq": staticmethod(lambda item: f"ns.{item}")})()
        with mock.patch.object(gold_publish, "uncommitted_columns", return_value=set(uncommitted)):
            return gold_publish.column_changes(ctx, name, "export")

    def refusal(name: str, export: dict[str, str], feature_set: str, uncommitted: frozenset[str] = frozenset()) -> str:
        try:
            changes(name, export, feature_set, uncommitted)
        except PublishError as error:
            return str(error)
        return ""

    removed = refusal(table, {"spine_key": "string", "rate": "double"}, "m1")
    retyped = refusal(table, {"spine_key": "string", "beds": "bigint", "rate": "double"}, "m1")
    single = refusal(table, {"spine_key": "string", "rate": "double"}, "")
    other = refusal(plain, {"spine_key": "string", "rate": "double"}, "")
    added = changes(table, {**committed, "added": "double"}, "m1").added
    leftover = changes(table, {"spine_key": "string", "rate": "double"}, "m1", frozenset({"beds"}))
    mixed = refusal(table, {"spine_key": "string"}, "m1", frozenset({"beds"}))
    table_view = {
        "a removed predictor names the table and the column": table in removed and "removes column beds" in removed,
        "a removed predictor says the change waits for the new-table path": "new-table path" in removed,
        "a retyped predictor names the column and both types and the new-table path": "beds from double to bigint" in retyped and "new-table path" in retyped,
        "the single path names the same limit for a model set table": "new-table path" in single,
        "a table that is not a model set table keeps the plain refusal": "removes column beds" in other and "new-table path" not in other,
        "an added predictor still evolves the table": added == ["added"],
        "a predictor that no committed snapshot holds is dropped, not refused": leftover.dropped == ["beds"] and leftover.added == [],
        "a committed predictor beside it is refused by its own name only": "removes column rate" in mixed and "beds" not in mixed,
    }
    report.case(
        "F17",
        "FS2",
        "a removed or retyped predictor of a model set table is refused by name and waits for the new-table path",
        all(table_view.values()),
        table=table_view,
    )


FEATURES_CONTAINER_SETS = {
    "fetch": [],
    "pin": ["all"],
    "build": ["all"],
    "validate": ["all"],
    "export": ["all"],
    "publish": ["all"],
    "upload": ["all"],
    "feast": ["all"],
}


def single_path_value_cases(report: Report, layer_run: Any) -> None:
    """F14 and F15: the single path's value ``all`` through the callers that give it. The override generator starts a features task with no set argument,
    and the layer driver runs every phase module with the task's
    environment, where ``FEATURE_SET`` is ``all``."""
    arguments = (
        "--job features --run <RUN_ID> --code-run <RUN_ID> --code-sha256 <CODE_SHA256> --polaris-uri http://<HOST_PRIVATE_IP>:8181/api/catalog"
        " --input-run <GOLD_RUN_ID>"
    )
    command = [f"{arguments} --dry-run", arguments]
    filled = [re.sub(r"<[A-Z0-9_]+>", lambda found: OWNER_PLACEHOLDERS.get(found.group(0), found.group(0)), text) for text in command]
    job_overrides: Any = importlib.import_module("scripts.orchestration.job_overrides")
    outcomes = []
    for text in filled:
        printed, refused = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(refused):
            code = job_overrides.main(text.split())
        containers = json.loads(printed.getvalue())["containerOverrides"] if code == 0 else []
        emitted = {entry["name"]: [item["value"] for item in entry["environment"] if item["name"] == "FEATURE_SET"] for entry in containers}
        outcomes.append(code == 0 and emitted == FEATURES_CONTAINER_SETS and len(containers) == 8 and "<" not in text)
    report.case(
        "F14",
        "FS2",
        "the features override commands (no set argument, dry run, real) give the seven build containers FEATURE_SET=all and the fetch none",
        len(outcomes) == 2 and all(outcomes),
        commands=len(outcomes),
        passed=sum(outcomes),
    )
    with tempfile.TemporaryDirectory(prefix="layer_set_environment_") as folder:
        code = Path(folder)
        (code / "set_probe.py").write_text("import os, sys\nopen(sys.argv[1], 'w').write(os.environ.get('FEATURE_SET', '<unset>'))\n")
        seen = {}
        for given, chosen in (("all", ""), ("m1", "m1"), ("base", "base")):
            job = layer_run.Job("features", RUN, "publish_fixture", code, None, input_run=GOLD_RUN, feature_set=chosen, code_run=RUN)
            with mock.patch.dict("os.environ", {"FEATURE_SET": given}):
                layer_run.run_module(job, "set_probe", [code / f"seen_{given}"])
            seen[given] = (code / f"seen_{given}").read_text()
    report.case(
        "F15",
        "FS2",
        "the layer driver gives each phase module the set it checked: all becomes the single path's empty value, a set stays itself",
        seen == {"all": "", "m1": "m1", "base": "base"},
        seen=seen,
    )


class RunsSpark:
    """A ``publish_runs`` table of the given columns: the schema, the column change and the selects of the runs reads, as Spark answers them.

    A select that names a column the table lacks fails, as Spark's analysis does; a column the select gives as a typed null reads null."""

    def __init__(self, columns: list[str], rows: list[dict[str, Any]], exists: bool = True) -> None:
        self.columns, self.rows, self.exists = list(columns), rows, exists
        self.statements: list[str] = []
        self.catalog = self

    def tableExists(self, name: str) -> bool:
        return self.exists

    def table(self, name: str) -> Any:
        return type("Frame", (), {"schema": type("Schema", (), {"fields": [Field(column, "string") for column in self.columns]})()})()

    def sql(self, text: str) -> Any:
        self.statements.append(text)
        rows: list[tuple[Any, ...]] = []
        if text.startswith("ALTER TABLE") and "ADD COLUMNS" in text:
            self.columns += re.findall(r"`(\w+)` \w+", text.split("ADD COLUMNS", 1)[1])
        elif text.startswith("CREATE TABLE"):
            self.exists, self.columns = True, re.findall(r"`(\w+)` \w+", text)
        elif match := re.match(r"SELECT (.+?) FROM ", text):
            for row in self.rows:
                values: list[object] = []
                for item in match[1].split(", "):
                    name = item.strip("`")
                    if item.startswith("CAST(NULL"):
                        values.append(None)
                    elif name in self.columns:
                        values.append(row.get(name))
                    else:
                        raise RuntimeError(f"cannot resolve column {name}")
                rows.append(tuple(values))
        return type("Rows", (), {"collect": staticmethod(lambda: rows)})()


def runs_column_cases(report: Report) -> None:
    """The publish_runs table gains a nullable base_run column: a new table has it, an old table gains it by a column change and its old rows read null,
    a model set commit writes the base run it read and every other run writes none, and the commit step receives the base pin that names it."""
    plan = features_publish.publish_plan("publish_fixture", feature_set="m1")
    old_columns = [name for name, _ in gold_publish.RUNS_COLUMNS if name != "base_run"]
    old_row = {
        "run_id": RUN,
        "mode": "publish_fixture",
        "committed_at": datetime(2026, 10, 14, 4, 0, tzinfo=UTC),
        "sealed_sha256": "a" * 64,
        "export_manifest_sha256": "b" * 64,
        "backup_name": "catalog_backup_x.json",
        "backup_sha256": "c" * 64,
        "snapshot_set": json.dumps({"feature_matrix_m1": 1}),
    }

    def context(spark: RunsSpark, **options: Any) -> gold_publish.Context:
        return gold_publish.Context(spark, plan, RUN, "publish_fixture", Path("/nonexistent"), "", needs_sealed=False, **options)

    def attempt(action: Callable[[], Any]) -> Any:
        try:
            return action()
        except Exception as error:
            return error

    old = RunsSpark(old_columns, [old_row])
    unevolved = attempt(lambda: gold_publish.published_runs(context(old)))
    report.case(
        "R01",
        "FS3",
        "an old publish_runs table without base_run still reads, and its old rows read base_run as null",
        isinstance(unevolved, list) and len(unevolved) == 1 and unevolved[0].get("base_run", "absent") is None and unevolved[0]["run_id"] == RUN,
        error=type(unevolved).__name__ if isinstance(unevolved, Exception) else "",
    )
    attempt(lambda: gold_publish.ensure_runs_table(context(old)))
    changes = [text for text in old.statements if text.startswith("ALTER TABLE")]
    attempt(lambda: gold_publish.ensure_runs_table(context(old)))
    after = attempt(lambda: gold_publish.published_runs(context(old)))
    report.case(
        "R02",
        "FS3",
        "the commit's table check adds base_run to an old publish_runs table once, and the old rows still read null",
        len(changes) == 1
        and "`base_run` STRING" in changes[0]
        and len([text for text in old.statements if text.startswith("ALTER TABLE")]) == 1
        and isinstance(after, list)
        and after[0].get("base_run", "absent") is None,
        statements=len(changes),
    )
    fresh = RunsSpark([], [], exists=False)
    attempt(lambda: gold_publish.ensure_runs_table(context(fresh)))
    report.case("R03", "FS3", "a new publish_runs table is created with base_run", "base_run" in fresh.columns, columns=len(fresh.columns))
    backup = {"name": "catalog_backup_x.json", "backup_sha256": "c" * 64}
    record = getattr(gold_publish, "run_record", None)
    model_row = attempt(lambda: record(context(old, base_run=BASE_RUN_2), "b" * 64, backup, {"feature_matrix_m1": 1})) if record else None
    plain_row = attempt(lambda: record(context(old), "b" * 64, backup, {"feature_matrix_m1": 1})) if record else None
    report.case(
        "R04",
        "FS3",
        "a model set commit's row holds the base run it read and any other run's row holds none",
        isinstance(model_row, dict)
        and model_row.get("base_run") == BASE_RUN_2
        and isinstance(plain_row, dict)
        and plain_row.get("base_run", "absent") is None
        and set(model_row) == {name for name, _ in gold_publish.RUNS_COLUMNS},
    )
    with tempfile.TemporaryDirectory(prefix="runs_base_run_") as folder:
        pin = Path(folder) / "base_pins.json"
        pin.write_text(json.dumps({"source_run_id": BASE_RUN_2}))
        step_base_run = getattr(features_publish, "step_base_run", None)
        found = {
            "commit of a model set": attempt(lambda: step_base_run("commit", pin, "m1")) if step_base_run else "no helper",
            "record of a model set": attempt(lambda: step_base_run("record", pin, "m1")) if step_base_run else "no helper",
            "candidates of a model set": attempt(lambda: step_base_run("candidates", pin, "m1")) if step_base_run else "no helper",
            "commit of base": attempt(lambda: step_base_run("commit", None, "base")) if step_base_run else "no helper",
            "commit of the single path": attempt(lambda: step_base_run("commit", None, "")) if step_base_run else "no helper",
        }
        report.case(
            "R05",
            "FS3",
            "only the commit and record steps of a model set run read the base run from the base pin",
            found
            == {
                "commit of a model set": BASE_RUN_2,
                "record of a model set": BASE_RUN_2,
                "candidates of a model set": None,
                "commit of base": None,
                "commit of the single path": None,
            },
            found={label: str(value) for label, value in found.items()},
        )
    from scripts.lakehouse import layer_run

    def steps_of(feature_set: str) -> dict[str, list[str]]:
        recorder = mock.Mock()
        job = layer_run.Job("features", RUN, "publish_fixture", Path("/nonexistent"), input_run=BASE_RUN, feature_set=feature_set)
        ok = mock.Mock()
        with (
            mock.patch.multiple(
                layer_run,
                sealed=lambda item: ("a" * 64, Path("/nonexistent")),
                accepted_result=lambda item, sha: "d" * 64,
                check_pin_tables=ok,
                accept_reconcile=ok,
                accept_commit=ok,
                run_publish=recorder,
                publish_lease=lambda job, bucket, client: contextlib.nullcontext(lambda before: None),  # the case checks step arguments, not the lease
            ),
            mock.patch.object(layer_run.Job, "folder", Path("/nonexistent/run")),
        ):
            layer_run.publish(job, "bucket")
        return {str(call.args[1][0]): [str(item) for item in call.args[1]] for call in recorder.call_args_list}

    model_steps, base_steps = steps_of("m1"), steps_of("base")
    pin_text = "/nonexistent/run/base_pins.json"
    report.case(
        "R06",
        "FS3",
        "a model set run's candidates, commit and record steps receive its base pin; the other steps and a base run's steps do not",
        all("--base-pin" in model_steps.get(step, []) and pin_text in model_steps.get(step, []) for step in ("candidates", "commit", "record"))
        and not any("--base-pin" in model_steps.get(step, []) for step in ("reconcile", "backup"))
        and not any("--base-pin" in arguments for arguments in base_steps.values()),
        steps=sorted(model_steps),
    )


def static(report: Report) -> None:
    """Every static case."""
    generator_cases(report)
    with tempfile.TemporaryDirectory(prefix="package_three_cases_") as folder:
        package_three_cases(report, Path(folder), schema_module.load_schema())
    register_coverage_cases(report)
    model_set_cases(report)
    service_mapping_cases(report)
    feature_set_cases(report)
    role_cases(report)
    contract_cases(report)
    pin_cases(report)
    base_pin_cases(report)
    runs_column_cases(report)
    plan_cases(report)
    settings_cases(report)
    pipeline_quality_case(report)
    build_process_cases(report)
    tool_interpreter_case(report)
    report.pending("E01", "A1, A3, A21", "the pinned build receipt passes in the launcher (publish_offline)", "lead", "needs the launcher; see publish_offline")


# ----------------------------------------------------------------------------------------------------
# build_local (runs under .tools/sqlfluff/bin/python)

# The interpreter of the build children: the SQLFluff tool environment holds dbt, which .venv does not.
TOOL_PYTHON = ROOT / ".tools/sqlfluff/bin/python"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_tool(arguments: list[str], seconds: int, extra: dict[str, str] | None = None) -> Any:
    """Run the tool environment's interpreter (dbt and DuckDB) with the arguments in the repository root, with a deadline.

    It names the interpreter instead of using this runner's own, so publish_offline can run under .venv (the launcher needs it) while its
    dbt build children still get dbt."""
    return run_command(str(TOOL_PYTHON), arguments, cwd=ROOT, env={**columns.tool_environment(), **(extra or {})}, timeout=seconds)


class LocalBuild:
    """The synthetic fixture built by the real ``features_build`` in child processes, in one folder."""

    def __init__(self, base: Path) -> None:
        self.base = base
        self.shell: Path | None = None
        self.environment: dict[str, str] = {}  # the task's variables, for the case that builds as the task does

    def make_shell(self) -> Path:
        if self.shell is None:
            self.shell = columns.build_shell(ROOT, self.base / "shell_build")
        return self.shell

    def run_folder(self, name: str, run: str, version: int, source: Path | None = None) -> Path:
        """Make a run folder with the gold extract of one fixture version (or a copy of another run's extract) and build it."""
        folder = self.base / name
        folder.mkdir()
        if source is None:
            tables = sorted(gold_publish.load_plan().tables)
            shell_copy = self.base / f"shell_{name}.duckdb"
            shutil.copy2(self.make_shell(), shell_copy)
            made = run_tool(
                ["-m", "scripts.features.feature_fixture", "make-input", str(shell_copy), str(folder), run, "publish_fixture", str(version), *tables], 600
            )
            if made.returncode != 0:
                raise RuntimeError(f"fixture exited {made.returncode}: {(made.stdout + made.stderr)[-800:]}")
            shell_copy.unlink()
        else:
            shutil.copytree(source / "gold_input", folder / "gold_input")
            pin = json.loads((source / "gold_pins.json").read_text())
            pin["run_id"] = run
            text = json.dumps(pin, indent=2, sort_keys=True) + "\n"
            (folder / "gold_pins.json").write_text(text)
            manifest = json.loads((source / "gold_input/manifest.json").read_text())
            manifest.update({"run_id": run, "pins_sha256": hashlib.sha256(text.encode()).hexdigest()})
            (folder / "gold_input/manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        result = self.build(folder, run)
        (folder / "build_stdout.txt").write_text(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"features build exited {result.returncode}: {(result.stdout + result.stderr)[-600:]}")
        return folder

    def build(self, folder: Path, run: str, extra: list[str] | None = None, project: Path = ROOT / "dbt") -> Any:
        """Build ``project`` in a run folder, with the package set that this project pins."""
        packages = dbt_package_archive.dbt_setting(project)
        arguments = [
            "-m",
            "scripts.features.features_build",
            "--mode",
            "publish_fixture",
            "--run",
            run,
            "--folder",
            str(folder),
            "--project",
            str(project),
            "--source-sha256",
            "a" * 64,
            "--input-sha256",
            sha256(folder / "gold_pins.json"),
            "--extract-sha256",
            sha256(folder / "gold_input/manifest.json"),
            *(extra or []),
        ]
        return run_tool(arguments, 1500, {**self.environment, **packages})


def build_process_cases(report: Report) -> None:
    """Check child exit handling with completed synthetic artifacts and a build stand-in, without running dbt."""

    def completed_build(folder: Path, run: str, returncode: int) -> CompletedProcess[str]:
        (folder / "staging.duckdb").write_bytes(b"synthetic artifact stand-in")
        (folder / "build_receipt.json").write_text(json.dumps({"run_id": run, "nodes": 151}))
        return CompletedProcess([sys.executable], returncode, "", "synthetic child status")

    with tempfile.TemporaryDirectory(prefix="feature_build_process_") as temporary:
        base = Path(temporary)
        source = base / "source"
        (source / "gold_input").mkdir(parents=True)
        for path in (source / "gold_pins.json", source / "gold_input/manifest.json"):
            path.write_text("{}\n")
        for code in (0, 7, -15):
            name = f"build_{abs(code)}"
            build = LocalBuild(base)
            error, returned = "", None
            with mock.patch.object(build, "build", side_effect=partial(completed_build, returncode=code)) as child:
                try:
                    returned = build.run_folder(name, RUN, 1, source)
                except RuntimeError as caught:
                    error = str(caught)
            folder = base / name
            outputs = (folder / "staging.duckdb").is_file() and (folder / "build_receipt.json").is_file()
            expected = returned == folder and not error if code == 0 else error == f"features build exited {code}: synthetic child status"
            report.case(
                "E01",
                "H5",
                f"completed fixture artifacts {'pass' if code == 0 else 'are refused'} with child exit {code}",
                child.call_count == 1 and outputs and expected,
                child_exit=code,
            )


def rows(connection: Any, sql: str, parameters: list[Any] | None = None) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in connection.execute(sql, parameters or []).fetchall()]


def open_db(path: Path, read_only: bool = True) -> Any:
    duckdb: Any = importlib.import_module("duckdb")
    return duckdb.connect(str(path), read_only=read_only)


def validate_file(database: Path) -> list[dict[str, Any]]:
    """The validation's expectations on a build file."""
    from scripts.features import feature_validation

    return feature_validation.validate(database, ROOT / schema_module.SCHEMA, ROOT / "data_contracts/lakehouse/features_publish.json", [ROOT / SUITE_FOLDER])


def failed_checks(expectations: list[dict[str, Any]]) -> set[tuple[str, str]]:
    return {(item["id"], item["table"]) for item in expectations if item["level"] == "fail"}


DAMAGE: dict[str, tuple[str, set[tuple[str, str]]]] = {
    "zero_fill": (
        "update feature_matrix_care_compare set c119__value__number = 0 where c119__value__number is null",
        {("pivot_round_trip", "feature_matrix_care_compare")},
    ),
    "dropped_control": (
        "delete from int_spine_care_compare_measures where measure_control = 'C119'",
        {("long_key_set_equals_schema", "feature_matrix_care_compare")},
    ),
    "wrong_column": (
        "update feature_matrix_care_compare set c119__value__number = c284__value__number",
        {("pivot_round_trip", "feature_matrix_care_compare")},
    ),
    "duplicate_key": (
        "insert into feature_matrix_operations select * from feature_matrix_operations limit 1",
        {
            ("one_row_per_spine_key", "feature_matrix_operations"),
            ("merge_key", "feature_matrix_operations"),
            ("suite:feature_matrix_operations.grain", "feature_matrix_operations"),
        },
    ),
    "missing_key_row": ("delete from feature_matrix_operations where spine_key = '990005:2022'", {("one_row_per_spine_key", "feature_matrix_operations")}),
    "extra_key_row": (
        "insert into feature_matrix_operations select 'zzz:2099', * exclude (spine_key) from feature_matrix_operations limit 1",
        {("one_row_per_spine_key", "feature_matrix_operations")},
    ),
    "null_key": (
        "update feature_matrix_operations set spine_key = null where spine_key = '990005:2022'",
        {("one_row_per_spine_key", "feature_matrix_operations"), ("merge_key", "feature_matrix_operations")},
    ),
    "shifted_event_time": (
        "update feature_matrix_care_compare set event_timestamp = event_timestamp + interval 1 day",
        {("event_time_equals_window_start", "feature_matrix_care_compare")},
    ),
    "null_event_time": (
        "update feature_matrix_county_context set event_timestamp = null where spine_key = '990001:2022'",
        {("event_time_equals_window_start", "feature_matrix_county_context")},
    ),
    "wrong_type": ("alter table feature_matrix_hospital alter c001__value__number type float", {("columns_equal_schema", "feature_matrix_hospital")}),
    "date_column": (
        "alter table feature_matrix_operations add column extra_date date",
        {("no_date_or_32bit_integer", "feature_matrix_operations"), ("columns_equal_schema", "feature_matrix_operations")},
    ),
    "int32_column": (
        "alter table feature_matrix_hospital_window alter bed_count type integer",
        {("no_date_or_32bit_integer", "feature_matrix_hospital_window"), ("columns_equal_schema", "feature_matrix_hospital_window")},
    ),
    "unmasked_future_attribute": (
        "update feature_matrix_hospital_window set state_code = 'TX' where spine_key = '990002:2023'",
        {("masks_have_own_snapshot_provenance", "feature_matrix_hospital_window"), ("pivot_round_trip", "feature_matrix_hospital_window")},
    ),
    "unmasked_connecticut_region": (
        "update feature_matrix_county_measures set c203__diabetes_ageadjprv__number = 9.5 where spine_key = '990004:2022'",
        {("masks_have_own_snapshot_provenance", "feature_matrix_county_measures"), ("pivot_round_trip", "feature_matrix_county_measures")},
    ),
    "unmasked_zip_from_later_snapshot": (
        "update feature_matrix_county_context set c199__primary_ruca__number = 1 where spine_key = '990005:2022'",
        {("masks_have_own_snapshot_provenance", "feature_matrix_county_context"), ("pivot_round_trip", "feature_matrix_county_context")},
    ),
    "category_has_number": (
        "update int_spine_care_compare_measures set value_number = 1.0 where measure_control = 'C141'",
        {("category_has_no_number", "feature_matrix_care_compare")},
    ),
    "receipt_node_failed": (
        "update feature_build_receipt set status = 'error' where node like '%int_hospital_spine'",
        {("receipt", "feature_build_receipt")},
    ),
    "inputs_schema_digest": (
        "update feature_build_inputs set feature_schema_sha256 = repeat('0', 64)",
        {("inputs_one_row_with_schema_digest", "feature_build_inputs")},
    ),
    "inputs_outcome_digest_null": (
        "update feature_build_inputs set hai_outcome_controls_sha256 = null",
        {("inputs_hai_outcome_digest", "feature_build_inputs")},
    ),
    "inputs_outcome_digest_malformed": (
        "update feature_build_inputs set hai_outcome_controls_sha256 = 'not-a-sha256'",
        {("inputs_hai_outcome_digest", "feature_build_inputs")},
    ),
    "inputs_outcome_digest_missing": (
        "alter table feature_build_inputs drop column hai_outcome_controls_sha256",
        {("inputs_columns", "feature_build_inputs"), ("inputs_hai_outcome_digest", "feature_build_inputs")},
    ),
    "adjacency_duplicate_key": (
        "insert into int_county_adjacency select * from int_county_adjacency limit 1",
        {("merge_key", "int_county_adjacency"), ("suite:int_county_adjacency.grain", "int_county_adjacency")},
    ),
    "validation_duplicate_key": (
        "insert into int_spine_validation_measures select * from int_spine_validation_measures limit 1",
        {("merge_key", "int_spine_validation_measures"), ("suite:int_spine_validation_measures.grain", "int_spine_validation_measures")},
    ),
    "adjacency_null_key": (
        "update int_county_adjacency set edge_key = null where edge_key = (select min(edge_key) from int_county_adjacency)",
        {("merge_key", "int_county_adjacency"), ("suite:int_county_adjacency.grain", "int_county_adjacency")},
    ),
    "validation_null_key": (
        "update int_spine_validation_measures set alignment_key = null where alignment_key = (select min(alignment_key) from int_spine_validation_measures)",
        {("merge_key", "int_spine_validation_measures"), ("suite:int_spine_validation_measures.grain", "int_spine_validation_measures")},
    ),
}


def damaged_copy(source: Path, target: Path, sql: str) -> Path:
    shutil.copy2(source, target)
    connection = open_db(target, read_only=False)
    try:
        connection.execute(sql)
    finally:
        connection.close()
    return target


def mutated_validation(folder: Path, old: str, new: str) -> Any:
    """The validation module with one code change, loaded from its own scratch file (one file name per change, and no bytecode written, so no change reuses
    the cached bytecode of another)."""
    source = (ROOT / "scripts/features/feature_validation.py").read_text()
    if old not in source:
        raise RuntimeError(f"the mutation target {old!r} is not in feature_validation.py")
    changed = source.replace(old, new)
    path = folder / f"feature_validation_mutant_{hashlib.sha256(changed.encode()).hexdigest()[:12]}.py"
    path.write_text(changed)
    spec = importlib.util.spec_from_file_location(path.stem, path)
    if spec is None or spec.loader is None:
        raise RuntimeError("the mutant module cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    saved, sys.dont_write_bytecode = sys.dont_write_bytecode, True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = saved
    return module


def task_environment_case(report: Report, build: LocalBuild, base: Path, first: Path) -> None:
    """The build and the validation with the variables that the driver and the task definition give them. The silver marker defect stayed hidden because no
    fixture ran with those values. Each step ends as it does in the task, and a new process reads the file, as the validate container does."""
    folder = base / "run_task"
    build.environment = {
        "HAI_DUCKDB_TEMP_DIRECTORY": str(base / "task_spill"),
        "HAI_DUCKDB_MAX_TEMP_BYTES": str(1 << 30),
        "DUCKDB_MEMORY_LIMIT": "2GB",
        "JOB_THREADS": "2",
        "DBT_TARGET_PATH": str(folder / "target"),
        "DBT_LOG_PATH": str(folder / "logs"),
        "STAGING_E2E_CASE": str(folder),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    try:
        build.run_folder("run_task", RUN, 1, first)
        staging = folder / "staging.duckdb"
        report.case(
            "E01",
            "H5",
            "the fixture builds with the variables of the task and leaves no write-ahead log beside the staging file",
            staging.is_file() and (folder / "build_receipt.json").is_file() and not list(folder.glob("staging*.wal")),
        )
        if not staging.is_file():
            return
        output = folder / "quality_features.json"
        arguments = ["-m", "scripts.features.feature_validation", "--database", str(staging), "--output", str(output), "--suites", str(ROOT / SUITE_FOLDER)]
        arguments += ["--schema", str(ROOT / schema_module.SCHEMA), "--contract", str(ROOT / "data_contracts/lakehouse/features_publish.json")]
        done = run_tool(arguments, 600, build.environment)
        counts = json.loads(output.read_text()).get("counts", {}) if output.is_file() else {}
        report.case(
            "E01",
            "H5",
            "a new process validates that file with the variables of the task: every expectation passes",
            done.returncode == 0 and counts.get("fail") == 0 and counts.get("pass", 0) > 0,
            counts=counts,
        )
    finally:
        build.environment = {}


def base_selection_case(report: Report, build: LocalBuild, base: Path, first: Path) -> None:
    """F16: the base job builds the tables the model sets read and none of the six model-set tables or their tests, so a broken model set fails only its
    own job. The project is a scratch copy whose feature_matrix_m1 reads a column that does not exist; every other file is the repository's."""
    schema = schema_module.load_schema()
    model_tables = sorted(entry["table"] for entry in schema["model_sets"].values())
    root = base / "broken_set_root"
    root.mkdir()
    for entry in ROOT.iterdir():
        if entry.name not in ("dbt", ".git"):
            (root / entry.name).symlink_to(entry)
    shutil.copytree(ROOT / "dbt", root / "dbt", ignore=shutil.ignore_patterns("target", "logs", "dbt_packages"))
    broken = root / schema_module.MATRIX_FOLDER / "feature_matrix_m1.sql"
    broken.write_text("select spine_key, event_timestamp, no_such_column from {{ ref('feature_matrix_hospital_window') }}\n")
    folder = base / "run_base_set"
    folder.mkdir()
    shutil.copytree(first / "gold_input", folder / "gold_input")
    shutil.copy2(first / "gold_pins.json", folder / "gold_pins.json")
    done = build.build(folder, RUN, ["--feature-set", "base"], root / "dbt")
    results_path = folder / "features_work/build/target/run_results.json"
    nodes = [str(item["unique_id"]) for item in json.loads(results_path.read_text())["results"]] if results_path.is_file() else []
    model_set_nodes = [node for node in nodes if any(table in node for table in model_tables)]
    report.case(
        "F16",
        "FS1",
        "a base build with a broken model set passes, selects none of the model-set tables or their tests and writes the staging file",
        done.returncode == 0 and bool(nodes) and not model_set_nodes and (folder / "staging.duckdb").is_file(),
        exit=done.returncode,
        nodes=len(nodes),
        model_set_nodes=len(model_set_nodes),
        failure=(done.stdout + done.stderr).strip()[-300:] if done.returncode else "",
    )


def older_gold_case(report: Report, build: LocalBuild, base: Path, first: Path) -> None:
    """F17: gold published before the sub-controls C060.03, C087.01 and C087.02 lacks their seven bridge rows and five measure rows. The ordinary build
    refuses it by name before it builds a model: without the refusal the build passes and the system size is empty for every hospital. F18: the same for
    gold that lacks only the bridge rows of C087.01, which a recipe also names."""
    refused_gold(report, "F17", "a build from gold that is older than the code", build, base / "run_older_gold", first, OLDER_GOLD)
    refused_gold(report, "F18", "a build from gold without the bridge rows of one sub-control", build, base / "run_gold_without_one", first, GOLD_WITHOUT_ONE)


def bridge_rows_case(report: Report, build: LocalBuild, base: Path, first: Path) -> None:
    """F19: the SQL that the build ran on the published gold, on that gold with one bridge row removed at a time (every row of the 15 bridges), and with each
    sub-control removed whole. Each removal is found and named, and the unchanged gold passes. F20: a measure that the published gold lacks, and a measure
    split into two editions, whose bridge row is wanted once for each edition that overlaps its range."""
    del build, base
    duckdb: Any = importlib.import_module("duckdb")
    compiled = first / f"features_work/bridge_check/target/compiled/hai/tests/{BRIDGE_TEST}.sql"
    missed, seeds, unchanged, whole = [], set(), None, {}
    measures: dict[str, bool] = {}
    if compiled.is_file():
        query = compiled.read_text()
        connection = duckdb.connect()
        try:
            connection.execute(f"attach '{first / 'features_work/full.duckdb'}' as \"full\" (read_only)")
            published = rows(connection, BRIDGE_ROWS)
            unchanged = rows(connection, query)
            connection.execute("attach ':memory:' as edited")
            # The query reads the published bridge and measures from an edited copy and everything else from the build's own file.
            for table in EDITED_TABLES:
                query = query.replace(f'"full"."main"."{table}"', f"edited.main.{table}")
                connection.execute(COPY_TABLE.format(table=table))

            def without(delete: str, value: Any) -> set[tuple[str, str]]:
                """The seed and control of each failure when the rows that ``delete`` names by ``value`` are gone."""
                connection.execute("begin")
                connection.execute(delete, [value])
                found = {(row[0], row[1]) for row in rows(connection, query)}
                connection.execute("rollback")
                return found

            for row_id, control, seed in published:
                seeds.add(seed)
                if without(DELETE_ROW, row_id) != {(seed, control)}:
                    missed.append((seed, control))

            def failures() -> set[tuple[str, str]]:
                return {(row[0], row[1]) for row in rows(connection, query)}

            for start, wanted in (("", ("first", "second")), ("2012", ("second",))):
                measure, seed, control = rows(connection, ONE_ROW, [start])[0]
                name = f"a row from {start or 'any year'}"
                connection.execute("begin")
                connection.execute(DELETE_MEASURE, [measure])
                measures[f"{name}: the measure is absent"] = failures() == {(seed, control)}
                connection.execute("rollback")
                connection.execute("begin")
                for edition, first_day, last_day in (("first", "2009-01-01", "2011-06-01"), ("second", "2013-01-01", "2020-01-01")):
                    connection.execute(ADD_EDITION, [edition, first_day, last_day, measure])
                connection.execute(DELETE_MEASURE, [measure])
                measures[f"{name}: no edition has its row"] = failures() == {(seed, control)}
                for edition in wanted:
                    connection.execute(ADD_BRIDGE_ROW, [edition, measure])
                connection.execute(DELETE_BRIDGE_MEASURE, [measure])
                measures[f"{name}: each overlapping edition has its row"] = failures() == set()
                connection.execute(DELETE_BRIDGE_MEASURE, ["second"])
                measures[f"{name}: one overlapping edition lacks its row"] = failures() == {(seed, control)}
                connection.execute("rollback")
            whole = {control: {name for _, name in without(DELETE_CONTROL, control)} == {control} for control in SUB_CONTROLS}
        finally:
            connection.close()
    report.case(
        "F19",
        "H3",
        "each row of the 15 control bridges that the published gold lacks is found by its control, and so is each sub-control alone",
        unchanged == [] and len(seeds) == 15 and not missed and whole == dict.fromkeys(SUB_CONTROLS, True),
        seeds=len(seeds),
        missed=missed[:10],
        whole=whole,
    )
    report.case(
        "F20",
        "H3",
        "a control bridge row is wanted on its published measure, once for each edition that overlaps its years",
        len(measures) == 8 and all(measures.values()),
        outcomes=measures,
    )


def refused_gold(report: Report, case: str, name: str, build: LocalBuild, folder: Path, first: Path, changes: tuple[tuple[str, int, str], ...]) -> None:
    """Build from a copy of the first run's gold without the rows that ``changes`` leaves out, and expect the refusal that names the step to take."""
    duckdb: Any = importlib.import_module("duckdb")
    folder.mkdir()
    shutil.copytree(first / "gold_input", folder / "gold_input")
    shutil.copy2(first / "gold_pins.json", folder / "gold_pins.json")
    manifest_path = folder / "gold_input/manifest.json"
    manifest = json.loads(manifest_path.read_text())
    dropped = {}
    connection = duckdb.connect()
    try:
        for table, _, copy_sql in changes:
            part = folder / f"gold_input/{table}/part-00000.parquet"
            older = part.with_suffix(".older")
            connection.execute(copy_sql.format(file=part, older=older))
            dropped[table] = rows(connection, PARQUET_ROWS.format(file=part))[0][0] - rows(connection, PARQUET_ROWS.format(file=older))[0][0]
            older.replace(part)
            manifest["files"][f"{table}/part-00000.parquet"] = sha256(part)
    finally:
        connection.close()
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    done = build.build(folder, RUN)
    results_path = folder / "features_work/build/target/run_results.json"
    report.case(
        case,
        "H3",
        f"{name} fails with the step to take, before it builds a model, and leaves no staging file",
        dropped == {table: count for table, count, _ in changes}
        and done.returncode == 1
        and "Publish gold with this code first, then build the features" in done.stderr
        and not results_path.exists()
        and not (folder / "staging.duckdb").exists(),
        exit=done.returncode,
        dropped=dropped,
        message=done.stderr.strip()[-400:],
    )


def source_date_cases(report: Report, connection: Any) -> None:
    """The label and the HHS values of hospital 990005's window 2022, which depend on a publication date and on the weeks of the prior year."""
    labels = rows(
        connection,
        "select hai_2__sir__number, hai_2__alignment_status__category, hai_3__sir__number, hai_3__alignment_status__category "
        "from label_matrix_hai_outcomes where spine_key = '990005:2022'",
    )
    report.case(
        "E14",
        "HR1",
        "a file published again unchanged after the last baseline review keeps its label, and a file first published after it is held",
        labels == [(0.75, "aligned", None, "held_in_staging")],
        labels=labels,
    )
    hhs = rows(
        connection,
        "select measure_control, value_number, value_text, alignment_status, unit_count from int_spine_operations_measures "
        "where spine_key = '990005:2022' and measure_control in ('C260', 'E034.01', 'E034.02', 'E034.03', 'E034.04', 'E035.01')",
    )
    found = {control: values for control, *values in hhs}
    for mode, name, control, expected in (
        (
            "HW1",
            "a full year of 52 weeks gives its sum, with the week that ends on December 31 and without the week that ends inside the window",
            "E034.01",
            (52.0, None, "aligned", 52),
        ),
        ("HW2", "50 weeks of 0 and 2 hidden weeks give no sum and the reason", "E034.02", (None, "suppressed_weeks", "aligned", 50)),
        ("HW3", "50 reported weeks give their sum", "E034.03", (151.0, None, "aligned", 50)),
        (
            "HW4",
            "49 reported weeks give no sum and the reason, and the week that ends inside the window is not the 50th",
            "E034.04",
            (None, "fewer_than_50_weeks", "aligned", 49),
        ),
        ("HW5", "a field without a report in the year is not in the source", "E035.01", (None, None, "not_in_source", 0)),
        ("HW6", "a ratio of two weekly averages needs no full year", "C260", (0.5, None, "aligned", 4)),
    ):
        report.case("E14", mode, name, found.get(control) == list(expected), found=found.get(control))
    matrix = rows(
        connection,
        "select e034_01__value__number, e034_02__value__number, e034_03__value__number, e034_04__value__number from feature_matrix_operations "
        "where spine_key = '990005:2022'",
    )
    report.case("E14", "HW7", "the wide table carries the sums of full years only", matrix == [(52.0, None, 151.0, None)], matrix=matrix)


def report_length_cases(report: Report, connection: Any) -> None:
    """The cost report values of hospital 990005 by report length: an amount that adds up over time is for 365 days, every other value is as reported. The
    wanted number is one quotient of two whole numbers, which is the double nearest to the exact value."""
    found: dict[str, dict[str, tuple[float | None, str]]] = {}
    for number, control, value, status in rows(
        connection, "select rpt_rec_num, measure_control, value_number, domain_status from int_cost_report_measures where ccn = '990005' and rule <> 'code'"
    ):
        found.setdefault(number, {})[control] = (value, status)
    amounts = {"C035": 9200, "C037": 5000, "C038": 1000, "C051": 460, "C058": 920}
    others = {"C001": 130.0, "C027": 300.0, "C029": 12.0, "C040": 5000 / 11960, "C042": 5.0, "C055": 0.25, "C056": 700.0}
    salary, yearly_salary, throughput = 4600000 / 300, 4600000 * 365 / (300 * 92), 1000 * 365 / 11960
    quarter = {control: value for control, (value, _) in found["LEN-92"].items()}
    report.case(
        "E14",
        "CL1",
        "the yearly amounts of a 92-day report are scaled to 365 days",
        all(quarter[control] == amount * 365 / 92 for control, amount in amounts.items()),
        found={control: quarter[control] for control in amounts},
    )
    report.case(
        "E14",
        "CL2",
        "a ratio of two amounts, a count at one time, a reported ratio and a value by day of a 92-day report are not scaled",
        {control: quarter[control] for control in others} == others and (quarter["C039"], quarter["C028"]) == (5000 / 92, 300 * 92 / 11960),
        found={control: quarter[control] for control in (*others, "C028", "C039")},
    )
    report.case(
        "E14",
        "CL3",
        "a 365-day report keeps every amount as reported",
        {control: found["LEN-365"][control][0] for control in amounts | others} == amounts | others,
        found={control: found["LEN-365"][control][0] for control in amounts},
    )
    without = {number: {control: found[number][control] for control in amounts} for number in ("LEN-NONE", "LEN-ZERO")}
    report.case(
        "E14",
        "CL4",
        "a report without a usable number of days gives no yearly amount and the reason, and keeps its other values",
        all(row == dict.fromkeys(amounts, (None, "no_reporting_days")) for row in without.values())
        and all(found[number][control] == (value, "in_domain") for number in without for control, value in others.items()),
        found=without,
    )
    matrix = rows(
        connection,
        "select c038__value__number, c042__value__number, c036__value__number, c041__value__number, c038__value_log__number "
        "from feature_matrix_hospital where spine_key = '990005:2022'",
    )
    discharges = 1000 * 365 / 92
    wanted = (discharges, 5.0, yearly_salary, throughput)
    report.case(
        "E14",
        "CL5",
        "the wide table carries the scaled discharges, their log, the unscaled length of stay and the yearly salaries by staff and discharges by bed",
        # Two math libraries may round a log apart in its last place.
        len(matrix) == 1 and matrix[0][:4] == wanted and abs((matrix[0][4] or 0.0) - math.log(discharges)) <= math.ulp(math.log(discharges)),
        matrix=matrix,
    )
    by_days = ("C028", "C036", "C039", "C041")
    levels = {number: {control: found[number][control] for control in by_days} for number in ("LEN-365", "LEN-92", "LEN-NONE", "LEN-ZERO")}
    report.case(
        "E14",
        "CL6",
        "the salaries by staff and the discharges by bed of a 92-day report are for 365 days",
        (levels["LEN-92"]["C036"][0], levels["LEN-92"]["C041"][0]) == (yearly_salary, throughput),
        found=levels["LEN-92"],
    )
    report.case(
        "E14",
        "CL7",
        "a 365-day report keeps its salaries by staff and its discharges by bed",
        (levels["LEN-365"]["C036"][0], levels["LEN-365"]["C041"][0]) == (salary, throughput),
        found=levels["LEN-365"],
    )
    report.case(
        "E14",
        "CL8",
        "a report without a usable number of days gives no value by day or by year of a ratio and the reason",
        all(levels[number] == dict.fromkeys(by_days, (None, "no_reporting_days")) for number in ("LEN-NONE", "LEN-ZERO")),
        found={number: levels[number] for number in ("LEN-NONE", "LEN-ZERO")},
    )
    same_rate = rows(connection, "select c041__value__number, c038__value__number from feature_matrix_hospital where spine_key = '990020:2023'")
    report.case(
        "E14",
        "CL9",
        "two reports of 91 and 92 days with one end and one yearly rate of discharges by bed agree, and their different yearly discharges are held",
        same_rate == [(36.5, None)],
        found=same_rate,
    )


def build_cases(report: Report, build: LocalBuild, base: Path) -> None:
    """The cases that need the fixture build."""
    started = time.monotonic()
    first = build.run_folder("run_a", RUN, 1)
    receipt = json.loads((first / "build_receipt.json").read_text()) if (first / "build_receipt.json").is_file() else {}
    staging = first / "staging.duckdb"
    report.case(
        "E01",
        "A1, A21, H5",
        "the fixture builds with every model and test node passing (contracts enforced)",
        bool(receipt) and receipt.get("nodes", 0) > 150,
        nodes=receipt.get("nodes"),
        seconds=round(time.monotonic() - started),
    )
    if not staging.is_file():
        report.case("E01", "H5", "the build wrote staging.duckdb", False)
        return
    materialize_cases.run(report, first)
    task_environment_case(report, build, base, first)
    base_selection_case(report, build, base, first)
    older_gold_case(report, build, base, first)
    bridge_rows_case(report, build, base, first)
    from scripts.features.cost_report_domain_cases import built_domains
    from scripts.features.county_successor_cases import built_successors
    from scripts.features.delta_cases import built_support
    from scripts.features.derived_column_cases import built_derived
    from scripts.features.rank_tie_cases import built_ties, permuted_ties

    built_support(report, staging, ROOT, first)
    built_domains(report, first)
    built_derived(report, first)
    built_ties(report, first)
    permuted_ties(report)
    built_successors(report, first)
    connection = open_db(staging)
    try:
        tables = {row[0] for row in rows(connection, "select table_name from information_schema.tables where table_schema = 'main'")}
        contract = set(json.loads((ROOT / "data_contracts/lakehouse/features_publish.json").read_text())["publish"]["tables"])
        report.case(
            "E01",
            "H1",
            "staging.duckdb holds every contract table as a plain table",
            contract <= tables and not {row[0] for row in rows(connection, "select table_name from information_schema.tables where table_type = 'VIEW'")},
            extra=sorted(tables - contract),
        )
        inputs = rows(connection, "select * from feature_build_inputs")
        report.case(
            "E06a",
            "H7",
            "feature_build_inputs holds one row of identifiers and digests, no time and no invocation ID",
            len(inputs) == 1 and RUN in inputs[0] and GOLD_RUN in inputs[0] and not any(isinstance(value, datetime) for value in inputs[0]),
        )
        spine = rows(connection, "select spine_key, state_code, county_fips, provider_subtype_code, bed_count from feature_matrix_hospital_window order by 1")
        by_key = {row[0]: row for row in spine}
        masked = [by_key[key][1:4] for key in ("990002:2023", "990003:2023")]
        report.case(
            "E14",
            "A19",
            "windows whose state, county and classification came from a later snapshot, an enrollment row or a mid-window period are null",
            masked == [(None, None, None)] * 2,
        )
        report.case(
            "E14",
            "A19",
            "windows with an own snapshot keep state, county and classification",
            by_key["990001:2022"][1:4] == ("AL", "01001", "01") and by_key["990005:2022"][1] == "FL",
        )
        first_year = int(importlib.import_module("yaml").safe_load((ROOT / "dbt/dbt_project.yml").read_text())["vars"]["first_window_year"])
        history = rows(
            connection,
            "select count(*) from read_parquet(?) where entity_id = '990007' and window_start < make_date(?, 1, 1)",
            [str(first / "gold_input/fct_hai_hospital_window/*.parquet"), first_year],
        )[0][0]
        report.case(
            "E14",
            "FY1",
            "the spine starts at first_window_year: an earlier window is absent while the gold input keeps it for history; that year and later ones stay",
            all(int(key.split(":")[1]) >= first_year for key in by_key)
            and history > 0
            and "990007:2017" not in by_key
            and {"990007:2018", "990007:2019"} <= set(by_key),
            first_window_year=first_year,
            earlier_gold_rows=history,
            spine_years=sorted({int(key.split(":")[1]) for key in by_key}),
        )
        influenza = dict(
            rows(connection, "select spine_key, c154__value__number from feature_matrix_care_compare where spine_key in ('990007:2018', '990007:2019')")
        )
        report.case(
            "E14",
            "IM1",
            "C154 is one identity over two published IDs: the 2018 window takes the 2016-17 season of the old ID, the 2019 window the 2017-18 season, "
            "and neither takes the 2018-19 season of IMM_3, which ends after the window starts",
            influenza == {"990007:2018": 80.0, "990007:2019": 84.0},
            values=influenza,
        )
        categories = {
            row[0]: row[1:]
            for row in rows(
                connection,
                "select spine_key, c167__value__category, c141__value__category from feature_matrix_care_compare "
                "where spine_key in ('990001:2022', '990001:2023', '990001:2024', '990002:2023') order by 1",
            )
        }
        report.case(
            "E14",
            "SM1",
            "C167 is a category like C141: Yes, No and Not Applicable are categories and Not Available stays missing",
            categories
            == {
                "990001:2022": ("yes", "very high"),
                "990001:2023": ("not applicable", "very high"),
                "990001:2024": (None, "very high"),
                "990002:2023": ("no", None),
            },
            values=categories,
        )
        county = dict(rows(connection, "select spine_key, c203__diabetes_ageadjprv__number from feature_matrix_county_measures"))
        context = {
            row[0]: row[1:]
            for row in rows(connection, "select spine_key, c175__s1701_c01_001e__number, c199__primary_ruca__number from feature_matrix_county_context")
        }
        report.case(
            "E14",
            "A20",
            "a Connecticut window with a complete own snapshot and a HUD planning region has no county-family value, and keeps its RUCA",
            county["990004:2022"] is None and context["990004:2022"] == (None, 1.0),
        )
        report.case(
            "E14",
            "A20",
            "a window whose ZIP only a later snapshot gives has no RUCA value but keeps its own county's values",
            context["990005:2022"] == (12.5, None) and county["990005:2022"] == 9.5,
        )
        report.case(
            "E14",
            "C1",
            "a source period that ends on the window start is absent from that window and present in the next",
            county["990001:2022"] == 9.5 and county["990001:2023"] == 11.25,
        )
        hospital = dict(rows(connection, "select spine_key, c001__value__number from feature_matrix_hospital"))
        report.case(
            "E16",
            "B2",
            "a 17-significant-digit double passes through the wide table exactly",
            rows(connection, "select c036__value__number from feature_matrix_hospital where spine_key = '990005:2022'") == [(EXACT,)],
        )
        report.case(
            "E14",
            "C1",
            "a cost report that ends on the window start is not used for that window",
            (hospital["990001:2022"], hospital["990001:2023"]) == (120.12345678, 999.0),
        )
        source_date_cases(report, connection)
        report_length_cases(report, connection)
        zeros = sum(
            rows(connection, ZERO_COUNT.format(column=column))[0][0]
            for column in [
                row[0]
                for row in rows(
                    connection,
                    "select column_name from information_schema.columns where table_name = 'feature_matrix_county_measures' and data_type = 'DOUBLE'",
                )
            ]
        )
        report.case("E04", "G6", "no wide county measure holds a zero on the fixture (nulls are never zero)", zeros == 0)
        timestamps = rows(
            connection,
            "select spine_key, epoch(event_timestamp) from feature_matrix_hospital_window where spine_key in ('990001:2022', '990001:2024') order by 1",
        )
        report.case(
            "E12",
            "B3",
            "event_timestamp is the window start at 00:00 UTC",
            timestamps == [("990001:2022", 1640995200.0), ("990001:2024", 1704067200.0)],
            timestamps=len(timestamps),
        )
    finally:
        connection.close()
    result_path = base / "result_a.json"
    try:
        validation = run_tool(
            [
                "-m",
                "scripts.features.feature_validation",
                "--database",
                str(staging),
                "--output",
                str(result_path),
                "--suites",
                str(ROOT / SUITE_FOLDER),
                "--schema",
                str(ROOT / schema_module.SCHEMA),
                "--contract",
                str(ROOT / "data_contracts/lakehouse/features_publish.json"),
            ],
            600,
        )
    except TimeoutExpired:
        validation = None
    record = json.loads(result_path.read_text()) if result_path.is_file() else {}
    counts = record.get("counts", {})
    report.case(
        "E04",
        "H8",
        "validation of the clean build passes every expectation and carries the build file digest",
        validation is not None
        and validation.returncode == 0
        and counts.get("fail") == 0
        and counts.get("pass", 0) > 60
        and record.get("build_file_sha256") == sha256(staging),
        counts=counts,
        failing=[f"{item['id']} {item['table']}: {item['detail']}"[:300] for item in record.get("expectations", []) if item["level"] == "fail"],
    )
    text = result_path.read_text() if result_path.is_file() else ""
    report.case(
        "E19",
        "H9",
        "the validation record holds no ccn, no vendor name and no value of the fixture",
        not any(token in text for token in ("990001", "Vendor A", "CEHRT1", "35005")),
    )
    clean = validate_file(staging)
    report.case(
        "E04",
        "H8",
        "validation of the clean build in process has no failing expectation",
        not failed_checks(clean),
        expectations=len(clean),
        failing=sorted(f"{item_id} {table}" for item_id, table in failed_checks(clean)),
    )
    work = base / "damage"
    work.mkdir()
    for name, (sql, expected) in DAMAGE.items():
        found = failed_checks(validate_file(damaged_copy(staging, work / f"{name}.duckdb", sql)))
        report.case(
            "E04",
            "A4, A5, A15, A18, A19, A20, G9",
            f"planted {name}: validation fails the expected checks",
            expected <= found,
            expected=sorted(f"{a}:{b}" for a, b in expected),
            found=sorted(f"{a}:{b}" for a, b in found)[:8],
        )
    mutants = work / "mutants"
    mutants.mkdir()
    zero = damaged_copy(staging, work / "mutant_zero.duckdb", DAMAGE["zero_fill"][0])
    shifted = damaged_copy(staging, work / "mutant_shifted.duckdb", DAMAGE["shifted_event_time"][0])
    numbered = damaged_copy(staging, work / "mutant_numbered.duckdb", DAMAGE["category_has_number"][0])
    future = damaged_copy(staging, work / "mutant_future.duckdb", DAMAGE["unmasked_connecticut_region"][0])
    connection_group = {
        "null-safe compare weakened to <>": (
            "e.value is distinct from a.value",
            "e.value <> a.value",
            zero,
            ("pivot_round_trip", "feature_matrix_care_compare"),
        ),
        "event-time check removed": (
            'self.expect("event_time_equals_window_start", name, wrong == 0,',
            'self.expect("event_time_equals_window_start", name, True,',
            shifted,
            ("event_time_equals_window_start", "feature_matrix_care_compare"),
        ),
        "category-with-number check removed": (
            'failed += kinds == {"category"} and has_number',
            "failed += 0",
            numbered,
            ("category_has_no_number", "feature_matrix_care_compare"),
        ),
        "own-county provenance check removed": (
            "o.county_fips is not null and s.county_fips = o.county_fips and s.planning_region_fips is null",
            "true",
            future,
            ("masks_have_own_snapshot_provenance", "feature_matrix_county_measures"),
        ),
    }
    for label, (old, new, database, key) in connection_group.items():
        module = mutated_validation(mutants, old, new)
        missed = key not in failed_checks(
            module.validate(database, ROOT / schema_module.SCHEMA, ROOT / "data_contracts/lakehouse/features_publish.json", [ROOT / SUITE_FOLDER])
        )
        report.case("E04", "G6, G8", f"mutant ({label}): the planted defect is missed, so its case depends on that part of the validation", missed)
    malformed = damaged_copy(staging, work / "mutant_control_hash.duckdb", DAMAGE["inputs_outcome_digest_malformed"][0])
    weakened = mutated_validation(mutants, "regexp_full_match(hai_outcome_controls_sha256, '[a-f0-9]{64}')", "hai_outcome_controls_sha256 is not null")
    missing_check = mutated_validation(mutants, "rows == 1 and controls == 1", "True")
    for label, module in (("outcome digest rule widened", weakened), ("outcome digest check removed", missing_check)):
        found = failed_checks(
            module.validate(malformed, ROOT / schema_module.SCHEMA, ROOT / "data_contracts/lakehouse/features_publish.json", [ROOT / SUITE_FOLDER])
        )
        report.case(
            "E04",
            "DT8",
            f"mutant ({label}): malformed digest case detects the missing protection",
            ("inputs_hai_outcome_digest", "feature_build_inputs") not in found,
        )
    from scripts.features.delta_cases import planted_support_rules

    planted_support_rules(report, staging, ROOT, first, work)
    second = build.run_folder("run_b", RUN_B, 1, source=first)
    other = open_db(second / "staging.duckdb")
    this = open_db(staging)
    try:
        pair_of_inputs = rows(other, "select * from feature_build_inputs")[0], rows(this, "select * from feature_build_inputs")[0]
        names = [
            row[0]
            for row in rows(this, "select column_name from information_schema.columns where table_name = 'feature_build_inputs' order by ordinal_position")
        ]
        changed = [name for name, a, b in zip(names, *pair_of_inputs, strict=True) if a != b]
        report.case(
            "E06b",
            "A8, H7",
            "a new run ID with the same pin gives a second build whose provenance differs only in features_run_id",
            changed == ["features_run_id"],
            changed=changed,
        )
        differing = rebuild_cases.differing_tables(this, other, contract - {"feature_build_inputs"})
        report.case(
            "E06b",
            "A8",
            "the data tables of the second build have the same ordered columns and types and the same rows (EXCEPT ALL both ways)",
            not differing,
            tables=sorted(differing),
            details=differing,
        )
        for table, outcome in rebuild_cases.synthetic_cases().items():
            verdict = "reports" if rebuild_cases.SYNTHETIC_TABLES[table][2] else "does not report"
            description = rebuild_cases.SYNTHETIC_DESCRIPTIONS[table]
            report.case("E06b", "A8", f"the table comparison {verdict} a table with {description}", outcome.pop("passed"), **outcome)
    finally:
        other.close()
        this.close()
    third = build.run_folder("run_v2", RUN_2, 2)
    after = open_db(third / "staging.duckdb")
    try:
        keys = {row[0] for row in rows(after, "select spine_key from feature_matrix_hospital_window")}
        beds = rows(after, "select bed_count from feature_matrix_hospital_window where spine_key = '990001:2022'")
        report.case(
            "E07",
            "A9",
            "version 2 drops the removed hospital, adds a new one and changes a value",
            "990003:2023" not in keys and "990006:2023" in keys and beds == [(110,)],
            keys=len(keys),
        )
    finally:
        after.close()
    export_cases(report, staging, first, base)
    guard_cases(report, build, first, base)
    from scripts.features.model_set_cases import model_set_build_cases

    model_set_build_cases(report, first, base)


def export_cases(report: Report, staging: Path, folder: Path, base: Path) -> None:
    """E09 and E10: the shared consumer exports the build; a replaced copy and a repeated merge key are refused; types survive the Parquet files."""
    from scripts.lakehouse import gold_export

    plan = features_publish.publish_plan("publish_fixture")
    publish = base / "export"
    publish.mkdir()
    digest = sha256(staging)
    result = gold_export.export_sealed(staging, digest, publish, plan, RUN)
    manifest = json.loads((publish / "export/manifest.json").read_text())
    report.case(
        "E10",
        "H10",
        "the consumer exports exactly the contract's tables",
        result["exported"] is True and set(manifest["tables"]) == set(plan.tables),
        tables=len(manifest["tables"]),
    )
    types = {name: dict(entry["columns"]) for name, entry in manifest["tables"].items()}
    schema = schema_module.load_schema()
    expected_types = {name: {column["name"]: column["type"].upper() for column in table["columns"]} for name, table in schema["tables"].items()}
    report.case(
        "E10", "H10, G9", "the exported types of every wide table equal the schema's", all(types[name] == wanted for name, wanted in expected_types.items())
    )
    connection = open_db(staging)
    parquet = importlib.import_module("duckdb").connect()
    try:
        file = publish / "export" / manifest["tables"]["feature_matrix_hospital"]["file"]
        read = parquet.execute(PARQUET_VALUE.format(file=file)).fetchone()
        read_types = dict(parquet.execute(PARQUET_SCHEMA.format(file=file)).fetchall())
        report.case(
            "E10",
            "B2",
            "the exported Parquet keeps the 17-digit double and the timestamp with time zone",
            read is not None and read[0] == EXACT and "isAdjustedToUTC=1" in str(read_types.get("event_timestamp")),
            exact=read is not None and read[0] == EXACT,
        )
    finally:
        connection.close()
        parquet.close()
    replaced = base / "replaced.duckdb"
    shutil.copy2(staging, replaced)
    with replaced.open("ab") as handle:
        handle.write(b"\0replaced")
    refused_dir = base / "export_refused"
    refused_dir.mkdir()
    report.case(
        "E09",
        "H11",
        "a build file replaced after validation is refused and nothing is exported",
        refuses(lambda: gold_export.export_sealed(replaced, digest, refused_dir, plan, RUN), "differs") and not (refused_dir / "export").exists(),
    )
    repeated = damaged_copy(staging, base / "repeated.duckdb", DAMAGE["duplicate_key"][0])
    repeated_dir = base / "export_repeated"
    repeated_dir.mkdir()
    report.case(
        "E09",
        "H10",
        "a repeated merge key is refused by the export",
        refuses(lambda: gold_export.export_sealed(repeated, sha256(repeated), repeated_dir, plan, RUN), "repeat the merge key"),
    )
    del folder


def guard_cases(report: Report, build: LocalBuild, first: Path, base: Path) -> None:
    """E03 and the bounded waits: the build refuses a changed input, a changed pin, and a late step."""
    from orchestration.pipeline_protocol import PipelineError
    from scripts.features import features_build

    duckdb: Any = importlib.import_module("duckdb")
    manifest_sha = sha256(first / "gold_input/manifest.json")
    pin_sha = sha256(first / "gold_pins.json")
    scratch = base / "guard"
    shutil.copytree(first, scratch, ignore=shutil.ignore_patterns("features_work", "staging.duckdb", "layer_sealed"))
    connection = duckdb.connect()
    try:
        report.case(
            "E03",
            "H3",
            "an extract whose manifest or pin differs from the accepted digest is refused",
            refuses(lambda: features_build.import_gold(scratch, "0" * 64, pin_sha, RUN, connection, 60), "differs")
            and refuses(lambda: features_build.import_gold(scratch, manifest_sha, "0" * 64, RUN, connection, 60), "differs"),
        )
        victim = next((scratch / "gold_input").glob("*/part-00000.parquet"))
        victim.chmod(0o644)
        victim.write_bytes(victim.read_bytes() + b"x")
        report.case(
            "E03",
            "H3",
            "an exported file changed after the manifest is refused",
            refuses(lambda: features_build.import_gold(scratch, manifest_sha, pin_sha, RUN, connection, 60), "changed before import"),
        )
        report.case(
            "E03",
            "H15",
            "the import copy loop stops at its deadline",
            refuses(lambda: features_build.import_gold(scratch, manifest_sha, pin_sha, RUN, connection, -1), "exceeded"),
        )
    finally:
        connection.close()
    try:
        features_build.run_child(["-c", "import time; time.sleep(30)"], ROOT, "sleeper", 1)
        late = False
    except PipelineError as error:
        late = "longer than 1 seconds" in str(error)
    report.case("E03", "H15", "a child step that runs past its deadline is stopped and reported", late)
    results = scratch / "results" / "target"
    results.mkdir(parents=True)
    models = [f"model.hai.{name}" for name in sorted(path.stem for path in (ROOT / columns.MODELS).rglob("*.sql")) if not name.startswith("feature_bridge_")]

    def write_results(statuses: dict[str, str], skip: str = "") -> None:
        items = [{"unique_id": node, "status": statuses.get(node, "success")} for node in models if not node.endswith(skip or "\0")]
        (results / "run_results.json").write_text(json.dumps({"metadata": {"invocation_id": "x"}, "results": items}))

    write_results({})
    passes = features_build.check_results(scratch / "results", ROOT)[1]
    write_results({models[0]: "error"})
    failed_node = refuses(lambda: features_build.check_results(scratch / "results", ROOT), "nonpassing")
    write_results({}, skip="feature_matrix_operations")
    missing_model = refuses(lambda: features_build.check_results(scratch / "results", ROOT), "did not build feature_matrix_operations")
    report.case(
        "E01",
        "H5",
        "the build receipt accepts all-passing nodes and refuses a failed node and a feature model that was not built",
        len(passes) == len(models) and failed_node and missing_model,
    )
    stopped = build.build(scratch, RUN)
    report.case(
        "E03",
        "H3",
        "the build refuses the tampered extract and leaves no staging file",
        stopped.returncode == 1 and "changed before import" in stopped.stderr and not (scratch / "staging.duckdb").exists(),
    )
    wrong = run_tool(
        [
            "-m",
            "scripts.features.features_build",
            "--mode",
            "publish_fixture",
            "--run",
            RUN,
            "--folder",
            str(scratch),
            "--project",
            str(ROOT / "dbt"),
            "--source-sha256",
            "a" * 64,
            "--input-sha256",
            "f" * 64,
            "--extract-sha256",
            manifest_sha,
        ],
        300,
    )
    report.case("E03", "H3", "the build refuses an input digest that is not the pin's", wrong.returncode == 1 and "accepted input digest" in wrong.stderr)

    from scripts.features.delta_cases import snapshot_identity

    snapshot_identity(report, build, first, base)


def build_local(report: Report) -> None:
    """Run the build_local cases under the tool environment."""
    if importlib.util.find_spec("duckdb") is None:
        report.case("E01", "H5", "build_local runs under .tools/sqlfluff/bin/python (DuckDB and dbt are not in .venv)", False)
        return
    masks_local(report)
    with tempfile.TemporaryDirectory(prefix="feature_store_build_local_") as folder:
        base = Path(folder)
        build_cases(report, LocalBuild(base), base)


def masks_local(report: Report) -> None:
    """Run generated projections against the accepted producer's source-label contract without changing the producer."""
    from scripts.features.mask_cases import run

    run(report, ROOT)
    receipt_local(report)


def receipt_local(report: Report) -> None:
    """The receipt check requires dbt success only for the models dbt builds: the bridge filters come from the fixed-SQL worker (``features_build``
    excludes their paths from ``dbt build``) and are checked as published tables, so a dbt-only receipt passes and a missing dbt model still fails."""
    import duckdb

    from scripts.features import feature_validation
    from scripts.features.features_build import RECEIPT_SQL

    contract = json.loads((ROOT / "data_contracts/lakehouse/features_publish.json").read_text())
    models = sorted(path.stem for path in (ROOT / columns.MODELS).rglob("*.sql") if not columns.FILTER_NAME.fullmatch(path.stem))

    def level(rows: list[str]) -> str:
        connection = duckdb.connect(":memory:")
        try:
            connection.execute(RECEIPT_SQL)
            connection.executemany("insert into feature_build_receipt values (?, ?, ?)", [(f"model.hai.{name}", "model", "success") for name in rows])
            checker = feature_validation.Checker(connection, {}, contract, "a" * 64)
            checker.receipt()
            return checker.record[-1]["level"]
        finally:
            connection.close()

    bridges = [name for name in contract["publish"]["tables"] if columns.FILTER_NAME.fullmatch(name)]
    dbt_only = level(models)
    without_matrix = level([name for name in models if name != "feature_matrix_operations"])
    report.case(
        "E01",
        "H5",
        "the receipt passes a dbt receipt without the worker-built bridge filters and refuses one missing a dbt-built model",
        bool(bridges) and dbt_only == "pass" and without_matrix == "fail",
        bridges=len(bridges),
        dbt_only=dbt_only,
        without_matrix=without_matrix,
    )
    blocked = run_tool(["-B", "-c", "import sys; sys.modules['yaml'] = None; import scripts.features.feature_validation"], 120)
    report.case(
        "E01",
        "H5",
        "the feature validator imports without PyYAML, which the quality image does not install",
        blocked.returncode == 0,
        stderr=blocked.stderr[-300:],
    )


# ----------------------------------------------------------------------------------------------------
# publish_offline


def publish_exports(base: Path, report_folder: Path) -> dict[str, Any]:
    """Build runs A, B (the same pin and data as A) and V2 (changed data), export each through the shared consumer and write ``inputs.json``."""
    from scripts.lakehouse import gold_export

    build = LocalBuild(base)
    first = build.run_folder("run_a", RUN, 1)
    second = build.run_folder("run_b", RUN_B, 1, source=first)
    third = build.run_folder("run_v2", RUN_2, 2)
    plan = features_publish.publish_plan("publish_fixture")
    container = f"/workspace/data/e2e/feature_store/{report_folder.name}"
    runs = {}
    for name, folder, run in (("a", first, RUN), ("b", second, RUN_B), ("v2", third, RUN_2)):
        staging = folder / "staging.duckdb"
        publish_dir = report_folder / "exports" / name
        publish_dir.mkdir(parents=True)
        digest = sha256(staging)
        gold_export.export_sealed(staging, digest, publish_dir, plan, run)
        runs[name] = {"publish_dir": f"{container}/exports/{name}", "run_id": run, "sealed_sha256": digest}
    document = {"runs": runs}
    (report_folder / "inputs.json").write_text(json.dumps(document, indent=2) + "\n")
    return document


def require_report_root(report_folder: Path) -> None:
    """The Spark suite reads ``inputs.json`` and writes ``cases_all.json`` in ``data/e2e/feature_store/<folder name>`` of the mounted checkout, so a report
    folder anywhere else holds exports the suite cannot see and takes none of its results."""
    if report_folder.resolve().parent != OUT.resolve():
        raise ValueError(
            f"publish_offline needs its report folder directly under {OUT.relative_to(ROOT)} (got {report_folder}): "
            "the Spark suite finds the exports and writes its cases there. Omit --output-directory or name a new folder under it."
        )


def publish_offline(report: Report, report_folder: Path) -> None:
    """The Spark case suite on the exports of runs A, B and V2. The launcher must define the job ``features_publish_e2e``; without it the mode fails."""
    require_report_root(report_folder)
    from orchestration import launcher

    if "features_publish_e2e" not in getattr(launcher, "SPARK_JOBS", {}):
        report.case(
            "E06a",
            "A8, A10, A13",
            "publish_offline needs the launcher job features_publish_e2e (template spark_e2e, module scripts.features.features_publish_cases): not defined",
            False,
            blocked_on=["features_publish_e2e"],
        )
        return
    from scripts.lakehouse.run_gold_publish_e2e import SUITE_SECONDS, Session

    with tempfile.TemporaryDirectory(prefix="feature_store_publish_offline_") as folder:
        publish_exports(Path(folder), report_folder)
    session = Session()
    try:
        session.start()
        ran = session.job("features_publish_e2e", "suite", ["--stamp", report_folder.name], SUITE_SECONDS)
        cases = publish_case_report.read_cases(report_folder / "cases_all.json", list(features_publish_cases.CASES))
        report.case("E06a", "A8", "the case suite ran in the Spark image", ran.ok, exit=ran.exit_code)
        for item in cases:
            report.case(
                "E06a, E06b, E07, E08, E09, E10",
                "A8, A9, A10, A11, A12",
                f"case {item['case']}",
                item["status"] == "pass",
                checks=item["checks"],
                error=item["error"],
            )
    finally:
        cleanup = session.close()
        report.case(
            "E06a",
            "RS4",
            "the session left no launcher and no container",
            not (cleanup.get("launcher_left") or cleanup.get("containers_left") or cleanup.get("errors")),
            cleanup=cleanup,
        )


# ----------------------------------------------------------------------------------------------------


def main() -> int:
    """Run one mode and write the report."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", action=Once, required=True, choices=MODES)
    parser.add_argument("--output-directory", type=Path)
    args = parser.parse_args()
    report = Report()
    folder_for_modes = args.output_directory or OUT / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder_for_modes.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    error = ""
    try:
        if args.mode == "publish_offline":
            publish_offline(report, folder_for_modes)
        else:
            {"static": static, "build_local": build_local, "masks_local": masks_local}[args.mode](report)
    except Exception as exception:
        error = f"{type(exception).__name__}: {exception}\n{traceback.format_exc()[-1500:]}"
    folder = folder_for_modes
    verdicts = [step["verdict"] for step in report.steps]
    status = "fail" if error or "fail" in verdicts or not report.steps else "pass"
    summary = {
        "mode": args.mode,
        "command": f"{Path(sys.executable).name} -m scripts.features.run_feature_store_e2e --mode {args.mode}",
        "status": status,
        "counts": {verdict: verdicts.count(verdict) for verdict in ("pass", "fail", "pending")},
        "seconds": round(time.monotonic() - started),
        "schema_sha256": schema_module.schema_sha256(),
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "error": error,
        "steps": report.steps,
    }
    (folder / "report.json").write_text(json.dumps(summary, indent=2) + "\n")
    sys.stdout.write(f"feature store e2e {args.mode}: {status}; {summary['counts']}; {folder / 'report.json'}\n")
    for failure in report.failed[:20]:
        sys.stderr.write(f"failed: {failure}\n")
    if error:
        sys.stderr.write(error.splitlines()[0] + "\n")
    return 0 if status == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
