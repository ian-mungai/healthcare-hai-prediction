"""Check the Glue mirror of published tables with stand-ins only: a fake Glue client and a fake Polaris pointer source.

Run from the repository root: ``.venv/bin/python -m scripts.lakehouse.run_glue_mirror_e2e --out <NEW_DIRECTORY>``. No AWS service is contacted, no
container starts and no Spark runs. Each case states one failure mode of the mirror and its required behavior. The report holds names and outcomes only.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib
import io
import json
import re
import sys
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError

from scripts.lakehouse import glue_mirror, gold_publish
from scripts.lakehouse.gold_publish_record import PublishError

REPO_ROOT = Path(__file__).resolve().parents[2]
BUCKET = "example-lakehouse-bucket"
PILOT = "bridge_county_neighbor"
SECOND_TABLE = "dim_state"
RUN_ID = "silver_0123abcd"
DIGEST = "a" * 64
FIRST = f"s3://{BUCKET}/lakehouse/gold/{PILOT}/metadata/00001-aaaa.metadata.json"
SECOND = f"s3://{BUCKET}/lakehouse/gold/{PILOT}/metadata/00002-bbbb.metadata.json"
COLUMNS = [("county_sk", "string"), ("neighbor_sk", "string"), ("loaded_at", "timestamp")]
WRITES = ("create_table", "update_table")
Check = dict[str, bool]


class FakeGlue:
    """The Glue calls the mirror may use. ``fail`` names calls that raise a service error; every call is logged."""

    def __init__(
        self,
        databases: Sequence[str] = ("gold", "features", "silver", "bronze", "bronze_dictionary", "silver_dictionary", "gold_dictionary"),
        fail: dict[str, str] | None = None,
    ) -> None:
        self.databases = set(databases)
        self.tables: dict[tuple[str, str], dict[str, Any]] = {}
        self.calls: list[tuple[str, str, str]] = []
        self.fail = fail or {}
        self.updates: list[dict[str, Any]] = []

    def _error(self, operation: str, code: str) -> ClientError:
        return ClientError({"Error": {"Code": code, "Message": "stand-in"}}, operation)

    def _enter(self, operation: str, database: str, name: str) -> None:
        self.calls.append((operation, database, name))
        if operation in self.fail:
            raise self._error(operation, self.fail[operation])

    def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
        self._enter("get_table", DatabaseName, Name)
        if (DatabaseName, Name) not in self.tables:
            raise self._error("get_table", "EntityNotFoundException")
        return {"Table": self.tables[(DatabaseName, Name)]}

    def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
        self._enter("create_table", DatabaseName, TableInput["Name"])
        if DatabaseName not in self.databases:
            raise self._error("create_table", "EntityNotFoundException")
        self.tables[(DatabaseName, TableInput["Name"])] = {**TableInput, "VersionId": "1"}
        return {}

    def update_table(self, DatabaseName: str, TableInput: dict[str, Any], VersionId: str) -> dict[str, Any]:
        self._enter("update_table", DatabaseName, TableInput["Name"])
        current = self.tables[(DatabaseName, TableInput["Name"])]
        if current["VersionId"] != VersionId:
            raise self._error("update_table", "ConcurrentModificationException")
        self.updates.append(TableInput)
        self.tables[(DatabaseName, TableInput["Name"])] = {**TableInput, "VersionId": str(int(VersionId) + 1)}
        return {}

    def writes(self) -> list[tuple[str, str, str]]:
        return [call for call in self.calls if call[0] in WRITES]


class FakeSource:
    """The Polaris side. ``pointers`` is the live main. ``by_snapshot`` maps (table, snapshot ID) to the metadata file of that snapshot."""

    def __init__(self, pointers: dict[str, str | None], error: Exception | None = None, by_snapshot: dict[tuple[str, int], str] | None = None) -> None:
        self.pointers = pointers
        self.error = error
        self.by_snapshot = by_snapshot
        self.asked: list[tuple[str, int | None]] = []

    def pointer(self, table: str, snapshot_id: int | None = None) -> str | None:
        self.asked.append((table, snapshot_id))
        if self.error is not None:
            raise self.error
        if self.by_snapshot is not None and snapshot_id is not None:
            return self.by_snapshot.get((table, snapshot_id))
        return self.pointers.get(table)

    def columns(self, table: str) -> list[tuple[str, str]]:
        return list(COLUMNS)


def ids(names: Sequence[str], snapshot: int = 10) -> dict[str, int]:
    """A committed snapshot set: one snapshot ID for each table."""
    return dict.fromkeys(names, snapshot)


def hook(
    ctx: gold_publish.Context, source: Any, glue: Any, config: Any = None, names: Sequence[str] = (PILOT, SECOND_TABLE), snapshot: int = 10
) -> dict[str, Any]:
    """The post-commit hook with the newest committed set stood in: the set the publish_runs table would name."""
    head = {"run_id": RUN_ID, "snapshot_set": ids(names, snapshot)}
    with mock.patch.object(gold_publish, "published_head", return_value=head):
        return gold_publish.mirror_after_commit(ctx, source=source, glue=glue, config=config or enabled())


def enabled() -> glue_mirror.MirrorConfig:
    return replace(glue_mirror.load_config(), enabled=True)


def table_of(glue: FakeGlue, name: str = PILOT) -> dict[str, Any]:
    return glue.tables[("gold", name)]


def case_first_publish_registers() -> Check:
    glue = FakeGlue()
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT, SECOND_TABLE]), FakeSource({PILOT: FIRST, SECOND_TABLE: FIRST}), glue)
    table = glue.tables.get(("gold", PILOT), {})
    parameters = table.get("Parameters", {})
    return {
        "every_published_table_created": glue.writes() == [("create_table", "gold", PILOT), ("create_table", "gold", SECOND_TABLE)],
        "reported_ok": report.get("status") == "ok" and report.get("tables") == {PILOT: "created", SECOND_TABLE: "created"},
        "points_at_polaris_file": parameters.get("metadata_location") == FIRST,
        "marked_iceberg_and_mirror": parameters.get("table_type") == "ICEBERG" and parameters.get("hai_mirror") == "true",
        "location_is_table_folder": table.get("StorageDescriptor", {}).get("Location") == f"s3://{BUCKET}/lakehouse/gold/{PILOT}",
        "columns_listed": [(c["Name"], c["Type"]) for c in table.get("StorageDescriptor", {}).get("Columns", [])] == COLUMNS,
        "external_table": table.get("TableType") == "EXTERNAL_TABLE",
    }


def case_repeat_is_a_no_op() -> Check:
    glue = FakeGlue()
    source = FakeSource({PILOT: FIRST})
    glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), source, glue)
    before = repr(sorted(glue.tables.items()))
    glue.calls.clear()
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), source, glue)
    return {
        "no_write_call": glue.writes() == [],
        "read_once": glue.calls == [("get_table", "gold", PILOT)],
        "reported_unchanged": report.get("status") == "unchanged" and report.get("tables") == {PILOT: "unchanged"},
        "table_identical": repr(sorted(glue.tables.items())) == before,
    }


def case_new_commit_moves_the_pointer() -> Check:
    glue = FakeGlue()
    glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
    glue.calls.clear()
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: SECOND}), glue)
    parameters = table_of(glue).get("Parameters", {})
    return {
        "one_update": glue.writes() == [("update_table", "gold", PILOT)],
        "reported_updated": report.get("tables") == {PILOT: "updated"},
        "new_pointer": parameters.get("metadata_location") == SECOND,
        "previous_pointer_kept": parameters.get("previous_metadata_location") == FIRST,
        "still_marked": parameters.get("hai_mirror") == "true",
    }


def case_glue_error_is_reported_not_raised() -> Check:
    glue = FakeGlue(fail={"create_table": "ThrottlingException"})
    try:
        report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
        raised = False
    except Exception:
        report, raised = {}, True
    reason = json.dumps(report)
    return {
        "did_not_raise": not raised,
        "status_failed": report.get("status") == "failed",
        "names_table_and_cause": PILOT in reason and "ThrottlingException" in reason,
        "nothing_registered": glue.tables == {},
    }


def case_missing_database_says_so() -> Check:
    glue = FakeGlue(databases=())
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
    return {"status_failed": report.get("status") == "failed", "names_database": "gold" in json.dumps(report)}


def context(directory: Path, namespace: str = "gold", mode: str = "real") -> gold_publish.Context:
    plan = replace(
        gold_publish.load_plan(),
        tables={PILOT: ("county_sk", "neighbor_sk"), SECOND_TABLE: ("state_sk",)},
        namespaces={"publish_fixture": f"{namespace}_e2e", "real": namespace},
    )
    return gold_publish.Context(None, plan, RUN_ID, mode, directory, DIGEST, accepted_result_sha256=DIGEST, needs_sealed=True)


def case_hook_never_fails_the_publish() -> Check:
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        folder = Path(directory)
        ctx = context(folder)
        outcomes: dict[str, Any] = {}
        for label, source, glue in (
            ("glue_down", FakeSource({PILOT: FIRST}), FakeGlue(fail={"get_table": "InternalServiceException"})),
            ("polaris_down", FakeSource({}, error=RuntimeError("catalog unreachable")), FakeGlue()),
        ):
            try:
                outcomes[label] = hook(ctx, source, glue)
            except Exception as error:
                outcomes[label] = {"raised": repr(error)}
        record = json.loads((folder / "mirror.json").read_text()) if (folder / "mirror.json").is_file() else {}
        return {
            "glue_down_reported": outcomes["glue_down"].get("status") == "failed",
            "polaris_down_reported": outcomes["polaris_down"].get("status") == "failed" and "catalog unreachable" in json.dumps(outcomes["polaris_down"]),
            "record_written_for_the_run": record.get("run_id") == RUN_ID and record.get("status") == "failed",
        }


def case_hook_repeat_is_a_no_op() -> Check:
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        ctx, glue, source = context(Path(directory)), FakeGlue(), FakeSource({PILOT: FIRST, SECOND_TABLE: FIRST})
        first = hook(ctx, source, glue)
        glue.calls.clear()
        again = hook(ctx, source, glue)
        return {
            "first_created": first.get("tables") == {PILOT: "created", SECOND_TABLE: "created"},
            "repeat_writes_nothing": glue.writes() == [],
            "repeat_unchanged": again.get("status") == "unchanged",
        }


SECOND_OF = {name: FIRST.replace(PILOT, name).replace("00001-aaaa", "00002-bbbb") for name in (PILOT, SECOND_TABLE)}
FIRST_OF = {name: FIRST.replace(PILOT, name) for name in (PILOT, SECOND_TABLE)}


def later_failed_publish_source() -> FakeSource:
    """Snapshot 10 is the committed set. A later publish failed after moving main to snapshot 20, so the live pointers are ahead of the committed set."""
    by_snapshot = {(name, 10): FIRST_OF[name] for name in FIRST_OF} | {(name, 20): SECOND_OF[name] for name in SECOND_OF}
    return FakeSource(dict(SECOND_OF), by_snapshot=by_snapshot)


def case_committed_retry_mirrors_the_committed_set() -> Check:
    glue = FakeGlue()
    source = later_failed_publish_source()
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        report = hook(context(Path(directory)), source, glue)
    held = {name: glue.tables[("gold", name)]["Parameters"] for name in FIRST_OF}
    return {
        "mirrored_ok": report.get("status") == "ok",
        "points_at_the_committed_snapshot_not_the_live_main": all(held[name]["metadata_location"] == FIRST_OF[name] for name in held),
        "asked_polaris_for_the_committed_snapshots": sorted(source.asked) == sorted((name, 10) for name in FIRST_OF),
        "records_the_snapshot_and_the_run": all(held[name].get("hai_snapshot_id") == "10" and held[name].get("hai_run_id") == RUN_ID for name in held),
    }


OLDER_RUN, NEWER_RUN = "gold_0123abcd", "gold_4567cdef"


def at_head(ctx: gold_publish.Context, head_run: str | None, snapshot: int, source: Any, glue: Any) -> dict[str, Any]:
    """The post-commit hook of ``ctx`` while ``head_run`` with ``snapshot`` for every table is the newest committed set."""
    head = {"run_id": head_run, "snapshot_set": ids([PILOT, SECOND_TABLE], snapshot)}
    with mock.patch.object(gold_publish, "published_head", return_value=head):
        return gold_publish.mirror_after_commit(ctx, source=source, glue=glue, config=enabled())


def case_superseded_retry_keeps_its_record_and_the_head_keeps_its_registration() -> Check:
    """Run A committed and mirrored snapshot 10; run B committed later and mirrored snapshot 20. A retry of A's commit step then reads B as the newest
    committed run. It skips the mirror and keeps A's record, so no record under A's run ID names B's registration, and B's registration stays recorded under
    B, in B's record and in Glue. A retry that cannot read the newest run keeps the record the run already has."""
    source = later_failed_publish_source()
    glue = FakeGlue()

    def stored(ctx: gold_publish.Context) -> bytes | None:
        path = ctx.path("mirror.json")
        return path.read_bytes() if path.is_file() else None

    def registrations() -> dict[str, tuple[str | None, str | None, str | None]]:
        held = {name: glue.tables.get(("gold", name), {}).get("Parameters", {}) for name in FIRST_OF}
        return {name: (found.get("metadata_location"), found.get("hai_snapshot_id"), found.get("hai_run_id")) for name, found in held.items()}

    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as first, tempfile.TemporaryDirectory(prefix="glue_mirror_") as second:
        older, newer = replace(context(Path(first)), run_id=OLDER_RUN), replace(context(Path(second)), run_id=NEWER_RUN)
        own = at_head(older, OLDER_RUN, 10, source, glue)
        later = at_head(newer, NEWER_RUN, 20, source, glue)
        kept, newest, registered = stored(older), stored(newer), registrations()
        glue.calls.clear()
        retry = at_head(older, NEWER_RUN, 20, source, glue)
        newest_record = json.loads(newest or b"{}")
        checks = {
            "A mirrored its own set and B then moved the mirror to its set": own.get("status") == "ok"
            and later.get("tables") == dict.fromkeys(FIRST_OF, "updated")
            and kept is not None,
            "the retry of the superseded run is skipped and names the run that superseded it": retry.get("status") == "skipped"
            and NEWER_RUN in str(retry.get("reason", "")),
            "the retry of the superseded run makes no Glue call": glue.calls == [],
            "the superseded run keeps the record it wrote": stored(older) == kept,
            "the head's registration is recorded under the head's run": stored(newer) == newest
            and newest_record.get("run_id") == NEWER_RUN
            and newest_record.get("status") == "ok",
            "Glue still holds the head's snapshots under the head's run": registered == registrations()
            and registered == {name: (SECOND_OF[name], "20", NEWER_RUN) for name in FIRST_OF},
        }
        older.path("mirror.json").unlink()
        again = at_head(older, NEWER_RUN, 20, source, glue)
        checks["a superseded run without a record gets none"] = again.get("status") == "skipped" and stored(older) is None
        older.path("mirror.json").write_bytes(kept or b"")
        with mock.patch.object(gold_publish, "published_head", side_effect=OSError("stand-in head failure")):
            unread = gold_publish.mirror_after_commit(older, source=source, glue=glue, config=enabled())
        checks["a head that cannot be read is reported failed"] = unread.get("status") == "failed" and "stand-in head failure" in str(unread.get("reason", ""))
        checks["a head that cannot be read leaves the record the run already has"] = stored(older) == kept
        older.path("mirror.json").unlink()
        with mock.patch.object(gold_publish, "published_head", side_effect=OSError("stand-in head failure")):
            gold_publish.mirror_after_commit(older, source=source, glue=glue, config=enabled())
        first_record = json.loads(stored(older) or b"{}")
        checks["a run without a record whose head cannot be read records the failure"] = (
            first_record.get("run_id") == OLDER_RUN and first_record.get("status") == "failed"
        )
        older.path("mirror.json").write_bytes(kept or b"")
        for bad in (None, "", "not-a-run-id"):
            invalid = at_head(older, bad, 20, source, glue)
            checks[f"a newest run with run ID {bad!r} is reported failed, not superseded, and the record stays"] = (
                invalid.get("status") == "failed" and "run ID" in str(invalid.get("reason", "")) and stored(older) == kept
            )
        checks["no Glue call followed the superseded retries"] = glue.calls == []
    return checks


def case_check_is_bound_to_the_committed_set() -> Check:
    source = later_failed_publish_source()
    glue = FakeGlue()
    glue_mirror.mirror(enabled(), "gold", "real", ids(list(FIRST_OF)), source, glue, RUN_ID)
    committed = glue_mirror.check(enabled(), "gold", ids(list(FIRST_OF)), source, glue, RUN_ID)
    for name in SECOND_OF:
        glue.tables[("gold", name)]["Parameters"]["metadata_location"] = SECOND_OF[name]
    ahead = glue_mirror.check(enabled(), "gold", ids(list(FIRST_OF)), source, glue, RUN_ID)
    return {
        "mirror_at_the_committed_set_passes": committed["ok"] is True,
        "mirror_at_the_uncommitted_main_fails": ahead["ok"] is False and all("differs" in outcome for outcome in ahead["tables"].values()),
    }


def case_missing_committed_snapshot_is_refused() -> Check:
    glue = FakeGlue()
    source = FakeSource(dict(SECOND_OF), by_snapshot={(PILOT, 20): SECOND_OF[PILOT]})
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), source, glue, RUN_ID)
    return {
        "failed_and_says_why": report.get("status") == "failed" and "committed snapshot" in json.dumps(report),
        "did_not_fall_back_to_the_live_main": glue.writes() == [],
    }


class SlowSource(FakeSource):
    """A source whose reads block, as a stalled Spark collection does. ``delay`` is how long each read holds."""

    def __init__(self, pointers: dict[str, str | None], delay: float, **kwargs: Any) -> None:
        super().__init__(pointers, **kwargs)
        self.delay = delay

    def pointer(self, table: str, snapshot_id: int | None = None) -> str | None:
        time.sleep(self.delay)
        return super().pointer(table, snapshot_id)

    def columns(self, table: str) -> list[tuple[str, str]]:
        time.sleep(self.delay)
        return super().columns(table)


class SlowGlue(FakeGlue):
    """A Glue client whose writes block. ``delay`` is how long a write holds before it lands."""

    def __init__(self, delay: float, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.delay = delay

    def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
        time.sleep(self.delay)
        return super().create_table(DatabaseName, TableInput)


def short(seconds: float) -> glue_mirror.MirrorConfig:
    return replace(enabled(), mirror_seconds=seconds)


def case_deadline_bounds_a_blocking_read() -> Check:
    glue = FakeGlue()
    source = SlowSource({PILOT: FIRST}, delay=0.6)
    started = time.monotonic()
    report = glue_mirror.mirror(short(0.3), "gold", "real", ids([PILOT]), source, glue, RUN_ID)
    returned_after = time.monotonic() - started
    time.sleep(1.5)
    return {
        "returned_at_the_deadline": returned_after < 0.55,
        "reported_failed_with_the_deadline": report.get("status") == "failed" and "deadline" in report.get("reason", ""),
        "no_write_followed_the_late_read": glue.writes() == [],
    }


def case_no_write_is_issued_after_the_deadline() -> Check:
    glue = FakeGlue()
    source = SlowSource({PILOT: FIRST}, delay=0.2)
    report = glue_mirror.mirror(short(0.3), "gold", "real", ids([PILOT]), source, glue, RUN_ID)
    time.sleep(1.0)
    return {
        "reported_failed_with_the_deadline": report.get("status") == "failed" and "deadline" in report.get("reason", ""),
        "the_reads_finished_late_and_wrote_nothing": glue.writes() == [] and glue.tables == {},
    }


def case_a_write_past_the_deadline_is_reported_as_possibly_landed() -> Check:
    glue = SlowGlue(delay=0.6)
    started = time.monotonic()
    report = glue_mirror.mirror(short(0.3), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue, RUN_ID)
    returned_after = time.monotonic() - started
    time.sleep(1.0)
    return {
        "returned_at_the_deadline": returned_after < 0.55,
        "reported_failed": report.get("status") == "failed",
        "says_the_write_may_have_landed": "may have" in json.dumps(report) and "check" in json.dumps(report),
        "later_tables_not_attempted": True,
    }


def case_a_write_is_refused_when_the_deadline_passes_as_it_starts() -> Check:
    """The deadline passes between the check that starts a write and the call itself. The write must not be issued."""
    state = {"armed": False, "calls": 0}

    def clock() -> float:
        if not state["armed"]:
            return 0.0
        state["calls"] += 1
        return 0.0 if state["calls"] == 1 else 100.0

    class ArmingSource(FakeSource):
        def columns(self, table: str) -> list[tuple[str, str]]:
            state["armed"] = True
            return super().columns(table)

    glue = FakeGlue()
    budget = glue_mirror.Budget(1.0, clock=clock)
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), ArmingSource({PILOT: FIRST}), glue, RUN_ID, budget)
    time.sleep(0.3)
    return {
        "reported_failed_with_the_deadline": report.get("status") == "failed" and "deadline" in report.get("reason", ""),
        "no_write_was_issued": glue.writes() == [] and glue.tables == {},
    }


def case_later_tables_are_not_attempted_after_the_deadline() -> Check:
    glue = FakeGlue()
    names = [PILOT, SECOND_TABLE, "dim_hospital"]
    source = SlowSource({name: FIRST for name in names}, delay=0.15)
    report = glue_mirror.mirror(short(0.4), "gold", "real", ids(names), source, glue, RUN_ID)
    time.sleep(0.8)
    return {
        "reported_failed_with_the_deadline": report.get("status") == "failed" and "deadline" in report.get("reason", ""),
        "the_last_table_was_not_written": ("gold", "dim_hospital") not in glue.tables,
    }


def case_hook_deadline_starts_at_entry() -> Check:
    glue = FakeGlue()
    config = short(0.3)

    def slow_head(ctx: Any) -> dict[str, Any]:
        time.sleep(0.6)
        return {"run_id": RUN_ID, "snapshot_set": ids([PILOT, SECOND_TABLE])}

    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory, mock.patch.object(gold_publish, "published_head", side_effect=slow_head):
        report = gold_publish.mirror_after_commit(context(Path(directory)), source=FakeSource(dict(FIRST_OF)), glue=glue, config=config)
    returned_after = time.monotonic() - started
    time.sleep(0.8)
    return {
        "returned_at_the_deadline": returned_after < 0.55,
        "reported_failed_with_the_deadline": report.get("status") == "failed" and "deadline" in report.get("reason", ""),
        "no_glue_call": glue.calls == [],
    }


def case_check_compares_the_run() -> Check:
    glue = FakeGlue()
    source = later_failed_publish_source()
    glue_mirror.mirror(enabled(), "gold", "real", ids(list(FIRST_OF)), source, glue, "silver_0000aaaa")
    older = glue_mirror.check(enabled(), "gold", ids(list(FIRST_OF)), source, glue, RUN_ID)
    glue_mirror.mirror(enabled(), "gold", "real", ids(list(FIRST_OF)), source, glue, RUN_ID)
    current = glue_mirror.check(enabled(), "gold", ids(list(FIRST_OF)), source, glue, RUN_ID)
    return {
        "same_pointer_with_an_older_run_fails": older["ok"] is False and all("run" in outcome for outcome in older["tables"].values()),
        "same_pointer_with_the_expected_run_passes": current["ok"] is True,
    }


def case_glue_client_has_short_timeouts() -> Check:
    settings = glue_mirror.client_config()
    return {
        "connect_timeout_is_short": settings.connect_timeout <= 10,
        "read_timeout_is_short": settings.read_timeout <= 30,
        "retries_are_total_attempts": settings.retries.get("total_max_attempts") == 2 and "max_attempts" not in settings.retries,
        "config_has_an_overall_deadline": 0 < glue_mirror.load_config().mirror_seconds <= 600,
    }


class BrokenStream:
    def write(self, text: str) -> int:
        raise BrokenPipeError("diagnostic pipe closed")

    def flush(self) -> None:
        return None


def case_closed_diagnostic_pipe_does_not_escape() -> Check:
    glue = FakeGlue(fail={"get_table": "InternalServiceException"})
    raised = False
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory, mock.patch.object(gold_publish.sys, "stderr", BrokenStream()):
        try:
            report = hook(context(Path(directory)), FakeSource(dict(FIRST_OF)), glue)
        except Exception:
            report, raised = {}, True
        record = json.loads((Path(directory) / "mirror.json").read_text()) if (Path(directory) / "mirror.json").is_file() else {}
    return {
        "did_not_raise": not raised,
        "outcome_kept_in_the_result": report.get("status") == "failed",
        "outcome_kept_in_the_record": record.get("status") == "failed",
    }


def case_disabled_touches_nothing() -> Check:
    glue = FakeGlue()
    report = glue_mirror.mirror(replace(glue_mirror.load_config(), enabled=False), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
    return {"no_call": glue.calls == [], "skipped": report.get("status") == "skipped"}


def case_tracked_config_turns_the_mirror_on() -> Check:
    config = glue_mirror.load_config()
    wanted, reason = glue_mirror.tables_to_mirror(config, "gold", "real", [PILOT])
    return {"tracked_config_is_on": config.enabled is True, "a_real_gold_publish_mirrors": wanted == [PILOT] and reason == ""}


def case_test_namespace_touches_nothing() -> Check:
    glue = FakeGlue()
    report = glue_mirror.mirror(enabled(), "gold", "publish_fixture", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        hooked = hook(context(Path(directory), mode="publish_fixture"), FakeSource({PILOT: FIRST}), glue)
    return {"no_call": glue.calls == [], "skipped": report.get("status") == "skipped" and hooked.get("status") == "skipped"}


def case_bronze_dictionary_qualification_namespace_and_other_layers_touch_nothing() -> Check:
    glue = FakeGlue()
    direct = glue_mirror.mirror(enabled(), "bronze_dictionary_e2e", "real", ids(["any_table"]), FakeSource({"any_table": FIRST}), glue)
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        hooked = hook(context(Path(directory), namespace="bronze_dictionary_e2e"), FakeSource({PILOT: FIRST}), glue)
        runs = hook(context(Path(directory)), FakeSource({"publish_runs": FIRST}), glue)
    return {
        "no_call": glue.calls == [],
        "bronze_dictionary_e2e_skipped": direct.get("status") == "skipped" and hooked.get("status") == "skipped",
        "runs_table_never_listed": "publish_runs" not in json.dumps(runs) and ("create_table", "gold", "publish_runs") not in glue.calls,
    }


def case_second_gold_table_is_mirrored() -> Check:
    glue = FakeGlue()
    published = [PILOT, SECOND_TABLE, "dim_hospital"]
    report = glue_mirror.mirror(enabled(), "gold", "real", ids(published), FakeSource({name: FIRST for name in published}), glue)
    return {
        "all_three_created": sorted(table for (_, table) in glue.tables) == sorted(published),
        "second_dimension_created": ("create_table", "gold", SECOND_TABLE) in glue.calls,
        "reported_ok": report.get("status") == "ok",
    }


def case_other_layers_touch_nothing() -> Check:
    glue = FakeGlue()
    reports = {
        layer: glue_mirror.mirror(enabled(), layer, "real", ids(["int_acs_county_values"]), FakeSource({"int_acs_county_values": FIRST}), glue)
        for layer in ("bronze_dictionary_e2e", "bronze_e2e", "silver_e2e", "features_e2e", "gold_e2e")
    }
    return {
        "no_call": glue.calls == [],
        "every_layer_skipped": all(report.get("status") == "skipped" for report in reports.values()),
        "no_qualification_or_test_database_in_config": not any(layer.endswith("_e2e") for layer in glue_mirror.load_config().layers),
        "the_dictionary_layer_is_in_config": "bronze_dictionary" in glue_mirror.load_config().layers,
    }


SILVER = "int_acs_county_values"
SILVER_FILE = f"s3://{BUCKET}/lakehouse/silver/{SILVER}/metadata/00001-dddd.metadata.json"


def case_silver_layer_is_mirrored() -> Check:
    glue = FakeGlue()
    report = glue_mirror.mirror(enabled(), "silver", "real", ids([SILVER]), FakeSource({SILVER: SILVER_FILE}), glue, RUN_ID)
    fixture = glue_mirror.mirror(enabled(), "silver", "publish_fixture", ids([SILVER]), FakeSource({SILVER: SILVER_FILE}), FakeGlue())
    return {
        "created_in_the_silver_database": glue.writes() == [("create_table", "silver", SILVER)],
        "points_at_the_committed_file": glue.tables.get(("silver", SILVER), {}).get("Parameters", {}).get("metadata_location") == SILVER_FILE,
        "reported_ok": report.get("status") == "ok",
        "fixture_mode_skipped": fixture.get("status") == "skipped",
    }


def case_silver_publish_hook_mirrors_silver() -> Check:
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        glue = FakeGlue()
        report = hook(context(Path(directory), namespace="silver"), FakeSource({SILVER: SILVER_FILE}), glue, names=(SILVER,))
        fixture = hook(context(Path(directory), namespace="silver", mode="publish_fixture"), FakeSource({SILVER: SILVER_FILE}), FakeGlue(), names=(SILVER,))
        broken = hook(context(Path(directory), namespace="silver"), FakeSource({}, error=RuntimeError("catalog unreachable")), FakeGlue(), names=(SILVER,))
    return {
        "hook_created_the_silver_table": glue.writes() == [("create_table", "silver", SILVER)],
        "hook_reported_ok": report.get("status") == "ok",
        "fixture_hook_skipped": fixture.get("status") == "skipped",
        "a_failure_is_reported_not_raised": broken.get("status") == "failed",
        "runs_table_never_listed": all(call[2] != "publish_runs" for call in glue.calls),
    }


def case_silver_publish_plan_reaches_the_hook() -> Check:
    from scripts.lakehouse import silver_publish

    plan = silver_publish.publish_plan("real")
    config = glue_mirror.load_config()
    return {
        "silver_commit_is_the_gold_engine": silver_publish.commit_publish is gold_publish.commit_publish,
        "real_layer_is_silver": plan.namespaces["real"] == "silver",
        "silver_layer_is_configured": "silver" in config.layers and config.layers["silver"].database == "silver",
        "contract_tables_are_listed": glue_mirror.tables_to_mirror(replace(config, enabled=True), "silver", "real", list(plan.tables))[0] == list(plan.tables),
        "silver_plan_is_read": glue_mirror.layer_plan("silver").namespaces["real"] == "silver",
    }


FEATURE = "feature_matrix_hospital"
FEATURE_FILE = f"s3://{BUCKET}/lakehouse/features/{FEATURE}/metadata/00001-cccc.metadata.json"


def case_features_layer_is_mirrored() -> Check:
    glue = FakeGlue()
    report = glue_mirror.mirror(enabled(), "features", "real", ids([FEATURE]), FakeSource({FEATURE: FEATURE_FILE}), glue, RUN_ID)
    table = glue.tables.get(("features", FEATURE), {})
    fixture = glue_mirror.mirror(enabled(), "features", "publish_fixture", ids([FEATURE]), FakeSource({FEATURE: FEATURE_FILE}), FakeGlue())
    return {
        "created_in_the_features_database": glue.writes() == [("create_table", "features", FEATURE)],
        "nothing_in_the_gold_database": not any(database == "gold" for (database, _) in glue.tables),
        "points_at_the_committed_file": table.get("Parameters", {}).get("metadata_location") == FEATURE_FILE,
        "reported_ok": report.get("status") == "ok",
        "fixture_mode_skipped": fixture.get("status") == "skipped",
    }


def case_features_publish_hook_mirrors_features() -> Check:
    with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
        glue = FakeGlue()
        report = hook(context(Path(directory), namespace="features"), FakeSource({FEATURE: FEATURE_FILE}), glue, names=(FEATURE,))
        fixture = hook(
            context(Path(directory), namespace="features", mode="publish_fixture"), FakeSource({FEATURE: FEATURE_FILE}), FakeGlue(), names=(FEATURE,)
        )
        record = json.loads((Path(directory) / "mirror.json").read_text()) if (Path(directory) / "mirror.json").is_file() else {}
    return {
        "hook_created_the_features_table": glue.writes() == [("create_table", "features", FEATURE)],
        "hook_reported_ok": report.get("status") == "ok" and record.get("status") == "ok",
        "fixture_hook_skipped": fixture.get("status") == "skipped",
    }


def case_features_publish_plan_reaches_the_hook() -> Check:
    from scripts.features import features_publish

    plan = features_publish.publish_plan("real")
    config = glue_mirror.load_config()
    return {
        "features_commit_is_the_gold_engine": features_publish.commit_publish is gold_publish.commit_publish,
        "real_layer_is_features": plan.namespaces["real"] == "features",
        "features_layer_is_configured": "features" in config.layers and config.layers["features"].database == "features",
        "contract_tables_are_listed": glue_mirror.tables_to_mirror(replace(config, enabled=True), "features", "real", list(plan.tables))[0]
        == list(plan.tables),
    }


def case_foreign_table_is_refused() -> Check:
    glue = FakeGlue()
    glue.tables[("gold", PILOT)] = {"Name": PILOT, "Parameters": {"owner": "someone"}, "VersionId": "1"}
    report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue)
    return {"no_write": glue.writes() == [], "failed_and_says_why": report.get("status") == "failed" and "not a mirror" in json.dumps(report)}


def case_plain_named_database_keeps_a_table_the_mirror_did_not_write() -> Check:
    """The databases are named bronze, silver, gold and features, plain names another tool in the account could also use: a table of a published name that
    has no ``hai_mirror`` marker, or a marker that is not ``true``, is never changed, by a publish or by the S3 registration."""
    checks: Check = {}
    for label, parameters in (("no_marker", {"owner": "someone"}), ("marker_not_true", {"hai_mirror": "false", "owner": "someone"})):
        foreign = {"Name": PILOT, "Parameters": dict(parameters), "VersionId": "1"}
        publish_glue = FakeGlue()
        publish_glue.tables[("gold", PILOT)] = dict(foreign)
        report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), publish_glue)
        checks[f"{label}_publish_writes_nothing"] = publish_glue.writes() == [] and publish_glue.tables[("gold", PILOT)] == foreign
        checks[f"{label}_publish_says_why"] = report.get("status") == "failed" and "not a mirror" in json.dumps(report)
        s3 = FakeS3()
        s3.put(metadata_key(PILOT, 1), metadata_document(PILOT, 10))
        register_glue = FakeGlue()
        register_glue.tables[("gold", PILOT)] = dict(foreign)
        registered = register(s3, register_glue, [PILOT])
        checks[f"{label}_register_writes_nothing"] = register_glue.writes() == [] and register_glue.tables[("gold", PILOT)] == foreign
        checks[f"{label}_register_fails_for_the_table"] = registered["status"] == "failed" and registered["tables"][PILOT].startswith("failed")
    checks["the_marker_is_still_hai_mirror"] = enabled().marker == "hai_mirror"
    return checks


def case_other_pointers_are_refused() -> Check:
    checks: Check = {}
    for label, pointer in (
        ("local_file", "file:///tmp/x/metadata/00001.metadata.json"),
        ("s3a_scheme", f"s3a://{BUCKET}/t/metadata/00001.metadata.json"),
        ("not_metadata", f"s3://{BUCKET}/t/data/a.parquet"),
        ("absent", None),
    ):
        glue = FakeGlue()
        report = glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: pointer}), glue)
        checks[f"{label}_refused"] = glue.writes() == [] and report.get("status") == "failed"
    return checks


def case_config_scope_is_the_seven_configured_layers() -> Check:
    config = glue_mirror.load_config()
    gold = config.layers["gold"]
    return {
        "only_the_seven_layers_are_configured_bronze_first": list(config.layers)
        == ["bronze", "bronze_dictionary", "silver", "silver_dictionary", "gold", "gold_dictionary", "features"]
        and all(config.layers[layer].namespace == config.layers[layer].database == layer for layer in config.layers)
        and config.layers["bronze"].database == "bronze"
        and config.layers["bronze_dictionary"].database == "bronze_dictionary",
        "real_config_has_no_violation": glue_mirror.violations(config) == [],
        "silver_is_allowed": glue_mirror.violations(replace(config, layers={"silver": replace(gold, namespace="silver")})) == [],
        "silver_test_namespace_is_flagged": any(
            "silver_e2e" in line for line in glue_mirror.violations(replace(config, layers={"silver": replace(gold, namespace="silver_e2e")}))
        ),
        "features_is_allowed": glue_mirror.violations(replace(config, layers={"features": replace(gold, namespace="features")})) == [],
        "bronze_is_allowed": glue_mirror.violations(replace(config, layers={"bronze": replace(gold, namespace="bronze")})) == [],
        "bronze_test_namespace_is_flagged": any(
            "bronze_e2e" in line for line in glue_mirror.violations(replace(config, layers={"bronze": replace(gold, namespace="bronze_e2e")}))
        ),
        "bronze_dictionary_is_allowed": glue_mirror.violations(replace(config, layers={"bronze_dictionary": replace(gold, namespace="bronze_dictionary")}))
        == [],
        "bronze_dictionary_qualification_is_flagged": any(
            "bronze_dictionary_e2e" in line
            for line in glue_mirror.violations(replace(config, layers={"bronze_dictionary_e2e": replace(gold, namespace="bronze_dictionary_e2e")}))
        ),
        "bronze_dictionary_in_a_test_namespace_is_flagged": any(
            "bronze_dictionary_e2e" in line
            for line in glue_mirror.violations(replace(config, layers={"bronze_dictionary": replace(gold, namespace="bronze_dictionary_e2e")}))
        ),
        "features_test_namespace_is_flagged": any(
            "features_e2e" in line for line in glue_mirror.violations(replace(config, layers={"features": replace(gold, namespace="features_e2e")}))
        ),
        "test_namespace_is_flagged": any(
            "gold_e2e" in line for line in glue_mirror.violations(replace(config, layers={"gold": replace(gold, namespace="gold_e2e")}))
        ),
        "no_class_filter_left": not hasattr(glue_mirror, "PUBLIC")
        and all("tables" not in spec for spec in json.loads(glue_mirror.CONFIG.read_text())["layers"].values()),
    }


def source_files(pattern: str) -> dict[str, str]:
    return {str(path.relative_to(REPO_ROOT)): path.read_text() for path in sorted((REPO_ROOT / "infra").rglob(pattern)) if ".terraform" not in path.parts}


# The boundary inventory lists every project role and inline policy so that the plan test decides each grant against the role's boundary. It declares
# only locals and outputs, so the reader role may appear there as one element of the policy list and one of the boundary list, and nowhere else.
BOUNDARY_INVENTORY = "infra/iam/project_boundaries.tf"
# The one other file that names the reader role: the data key stack reads the reader's policy to derive what it does in the data bucket and lists the role
# among those that get the grant of that bucket's key.
KEY_GRANTS = "infra/iam/data_key.tf"
KEY_GRANT_LINES = [
    '{ for key, policy in aws_iam_role_policy.athena_reader : "athena_reader/${key}" => { role = policy.role, policy = policy.policy } },',
    '{ for role in aws_iam_role.athena_reader : "athena_reader" => role.name },',
]
# Every other way from the grants to the reader role: the locals of the data key stack, which all start with data_key_ but the bucket's ARN, the grant
# resources and what the inventory derives from them. Outside its own file the stack is read only by these two lines of the inventory, and what they define is
# read only inside the inventory, which declares no resource. The names are read from locals blocks with one definition per line at the indentation that
# terraform fmt writes. A block or a line in another form is refused, so no definition is skipped.
LOCALS_BLOCK = re.compile(r"^locals \{\n(.*?)^\}$", re.MULTILINE | re.DOTALL)
LOCALS_HEADER = re.compile(r"\blocals\s*\{")
KEY_GRANT_LOCAL = re.compile(r"^  ([\w-]+)\s*=(?!=)")
KEY_STACK_REFERENCE = re.compile(r"\blocal\s*\.\s*data_key_\w+|\baws_iam_role_policy\s*\.\s*data_key\b")
KEY_GRANT_RESOURCE = re.compile(r"\baws_iam_role_policy\s*\.\s*data_key\b")
# The one line of the stack itself that reads the grant resources.
KEY_GRANT_OF = "data_key_grant_of = { for policy in aws_iam_role_policy.data_key : policy.role => jsondecode(policy.policy).Statement[0] }"
KEY_STACK_READS = [
    (BOUNDARY_INVENTORY, "project_role_key_grants = [for policy in values(aws_iam_role_policy.data_key) : { role = policy.role, policy = policy.policy }]"),
    (
        BOUNDARY_INVENTORY,
        "project_delivery_key_roles = { for key, role in aws_iam_role.github : role.name => role.permissions_boundary "
        'if contains(keys(aws_iam_role_policy.data_key), "gh_${key}") }',
    ),
]
KEY_INVENTORY_REFERENCE = re.compile(r"\blocal\s*\.\s*(?:project_role_key_grants|project_delivery_key_\w+)\b")
KEY_INVENTORY_READS = 4
KEY_GRANT_REFERENCE = re.compile(r"\blocal\s*\.\s*(?:data_key_role_candidates|data_key_grants)\b")
# The two places that read the grant list: its switch, off while the stack names no key, and the for_each of the one policy.
KEY_GRANT_READS = [
    "data_key_grants = var.data_bucket_kms_key_arn == null ? {} : local.data_key_role_candidates",
    "for_each = local.data_key_grants",
]
# The whole key grant policy without layout and comments: the use of the one key through S3, and nothing else.
KEY_GRANT_POLICY = (
    'for_each=local.data_key_grantsname="data_key"role=each.valuepolicy=jsonencode({Version="2012-10-17"Statement=[{Sid="UseTheDataBucketKeyThroughS3"'
    'Effect="Allow"Action=try(local.data_key_needs[each.value].write,false)?["kms:Decrypt","kms:GenerateDataKey"]:["kms:Decrypt"]'
    'Resource=var.data_bucket_kms_key_arnCondition={StringEquals={"kms:ViaService"="s3.${var.aws_region}.amazonaws.com"}}}]})'
)
INVENTORY_LISTS = {
    "aws_iam_role_policy.athena_reader,": r"project_role_policies = \[for policy in concat\((.*?)\) : \{ role = policy\.role",
    "aws_iam_role.athena_reader,": r"project_role_boundaries = merge\(local\.project_delivery_key_roles, \{ for role in concat\((.*?)\) : role\.name =>",
}
# A for_each over either list reaches the reader role without naming it, so each list is read only by its own output, the plan test's input. The value of
# each output, as the inventory writes it.
INVENTORY_OUTPUTS = {
    "project_role_policies": "concat(local.project_role_policies, local.project_role_managed_policies, local.project_role_key_grants)",
    "project_role_boundaries": "local.project_role_boundaries",
}
INVENTORY_REFERENCE = re.compile(r"\blocal\s*\.\s*(?:project_role_policies|project_role_boundaries)\b")
# The role-name maps key the reader role by its name, so a for_each over either reaches it by name. The family map is read only by the boundary map and
# its output; the boundary map is read only as a role's permissions boundary lookup. Outside its stack file the reader's name is only the
# family map key and its keys in the two lists of the data key stack.
FAMILY_REFERENCE = re.compile(r"\blocal\s*\.\s*project_role_family\b")
BOUNDARY_REFERENCE = re.compile(r"\blocal\s*\.\s*project_role_boundary\b")
BOUNDARY_LOOKUP = re.compile(r"^\s*permissions_boundary\s*=\s*lookup\(\s*local\.project_role_boundary\s*,", re.MULTILINE)
BOUNDARY_MAP = (
    "project_role_boundary = { for key, family in local.project_role_family : format(local.platform_name, key) => local.project_boundary_arn[family] }"
)
FAMILY_OUTPUT = re.compile(r'^output "project_role_family" \{\n  description = "[^"\n]*"\n  value       = local\.project_role_family\n\}$', re.MULTILINE)
READER_REFERENCE = re.compile(r"\baws_iam_role(?:_policy)?\s*\.\s*athena_reader\b")
READER_NAME = re.compile(r"(?<!aws_iam_role\.)(?<!aws_iam_role_policy\.)athena_reader")
READER_NAME_LINES = [*((KEY_GRANTS, line) for line in KEY_GRANT_LINES), (BOUNDARY_INVENTORY, 'athena_reader           = "catalog"')]


def unwrapped(text: str) -> str:
    """The text with every call's arguments on one line: white space inside parentheses becomes one space, with none after ``(`` or before ``)`` and no
    trailing comma, so a ``terraform fmt`` wrap of a call compares like the one-line form."""
    parts, depth = [], 0
    for part in re.split(r"(\s+|[()])", text):
        if part == "(":
            depth += 1
        elif part == ")":
            depth = max(depth - 1, 0)
        elif depth and part.isspace():
            part = " "
        parts.append(part)
    return re.sub(r",? ?\)", ")", re.sub(r"\( ", "(", "".join(parts)))


def without_layout(text: str) -> str:
    """The text without white space outside its quoted strings, so a value that differs only by a space still differs."""
    return re.sub(r'("(?:[^"\\]|\\.)*")|\s+', lambda found: found[1] or "", text)


def references(pattern: re.Pattern[str], files: dict[str, str]) -> dict[str, int]:
    return {name: len(pattern.findall(text)) for name, text in files.items() if pattern.search(text)}


# The stack's lines that name the reader role or its policy: the role with its name and boundary, the one policy and its binding, and the contract output.
READER_STACK_LINES = [
    'resource "aws_iam_role" "athena_reader" {',
    'name                 = format(local.platform_name, "athena_reader")',
    'permissions_boundary = lookup(local.project_role_boundary, format(local.platform_name, "athena_reader"), local.project_boundary_arn.role)',
    'resource "aws_iam_role_policy" "athena_reader" {',
    "role   = aws_iam_role.athena_reader[0].name",
    "reader_role_arn     = try(aws_iam_role.athena_reader[0].arn, null)",
]
# The whole trust policy without layout: one statement that lets the one owner user assume the role.
READER_TRUST = (
    'jsonencode({Version="2012-10-17"Statement=[{Effect="Allow"Action="sts:AssumeRole"'
    'Principal={AWS="arn:aws:iam::${var.expected_account_id}:user/${var.athena_owner_user}"}}]})'
)
# The stack's IAM resources by type and name, in any layout or label quoting: the layer writers' policies, the reader role and its policy and the catalog
# task's read policy, and nothing that attaches a managed policy. The two policies that are not the reader's keep their role arguments, and the writer role
# map keeps its definition, so no IAM block of this file but the reader's own policy reaches the reader role, however its name is written. The header
# pattern reads each resource block's type and name with or without quoted labels.
RESOURCE_HEADER = re.compile(r'^\s*resource\s+"?([\w-]+)"?\s+"?([\w-]+)"?\s*\{', re.MULTILINE)
STACK_IAM_BLOCKS = [
    ("aws_iam_role", "athena_reader"),
    ("aws_iam_role_policy", "athena_mirror_writer"),
    ("aws_iam_role_policy", "athena_reader"),
    ("aws_iam_role_policy", "openmetadata_glue_read"),
]
OTHER_POLICY_ARGUMENTS = {
    "athena_mirror_writer": {"for_each": ["local.athena_writer_roles"], "role": ["each.value"]},
    "openmetadata_glue_read": {"role": ["aws_iam_role.openmetadata_task[0].name"]},
}
# The writer role map without layout: each layer's writer role and the bronze writer role, behind their switches.
WRITER_ROLES = (
    "merge(var.athena_mirror_prepared&&var.job_writer_layers_prepared?{forlayer,writerinlocal.athena_writer_layer:layer=>"
    "aws_iam_role.job_write_layer_task[writer].nameifcontains(keys(local.job_writer_layer_definitions),writer)}:{},"
    'var.athena_mirror_prepared&&var.bronze_writer_prepared?{forlayer,writerinlocal.athena_writer_layer:layer=>aws_iam_role.bronze_writer[0].nameifwriter=="bronze"}:{},)'
)


def case_reader_access_is_one_role_for_one_user() -> Check:
    template = (REPO_ROOT / "infra/iam/owner_policies/athena_reader.json").read_text()
    stack = (REPO_ROOT / "infra/iam/athena_mirror.tf").read_text()
    terraform = source_files("*.tf") | source_files("*.tf.json")
    users = [name for name, text in terraform.items() if "aws_iam_role_policy.athena_reader" in text or "aws_iam_role.athena_reader" in text]
    sources = terraform | source_files("*.tftest.hcl")
    readers = references(INVENTORY_REFERENCE, sources)
    names = [
        (name, line.strip())
        for name, text in terraform.items()
        if name != "infra/iam/athena_mirror.tf"
        for line in text.splitlines()
        if READER_NAME.search(line)
    ]
    blocks = {(kind, name): body for kind, name, body in re.findall(r'^resource "(\w+)" "(\w+)" \{\n(.*?)^\}', stack, re.MULTILINE | re.DOTALL)}
    role, policy = blocks.get(("aws_iam_role", "athena_reader"), ""), blocks.get(("aws_iam_role_policy", "athena_reader"), "")
    trust = re.search(r"^  assume_role_policy = (jsonencode\(\{\n.*?^  \}\))$", role, re.MULTILINE | re.DOTALL)
    inventory = terraform[BOUNDARY_INVENTORY]
    inventory_lines = [line.strip() for line in inventory.splitlines() if "aws_iam_role_policy.athena_reader" in line or "aws_iam_role.athena_reader" in line]
    listed = [
        (found := re.search(pattern, inventory, re.DOTALL)) is not None and [line.strip() for line in found[1].splitlines()].count(element) == 1
        for element, pattern in INVENTORY_LISTS.items()
    ]
    grants = terraform[KEY_GRANTS]
    local_blocks = LOCALS_BLOCK.findall(grants)
    definitions = [line for block in local_blocks for line in block.splitlines() if re.match(r" {0,3}[^\s#)}\]]", line)]
    local_names = {found[1] if (found := KEY_GRANT_LOCAL.match(line)) is not None else line for line in definitions}
    key_policy = re.search(r'^resource "aws_iam_role_policy" "data_key" \{\n(.*?)^\}', grants, re.MULTILINE | re.DOTALL)
    attachments = re.findall(r'resource "(aws_iam_[a-z_]*attachment|aws_iam_policy)" "(\w+)"', stack)
    roles = re.findall(r'resource "aws_iam_role" "(\w+)"', stack)
    writer_roles = re.search(r"^\s*athena_writer_roles\s*=\s*(merge\(.*?^\s*\))$", stack, re.MULTILINE | re.DOTALL)
    return {
        "reader_policy_names_no_principal": not re.search(r'"(Principal|NotPrincipal|NotAction|NotResource)"', template),
        "reader_policy_only_allows_and_denies_the_runs_table": template.count('"Effect": "Allow"') + 1 == template.count('"Effect"')
        and re.search(r'"Sid": "DenyPublishRunsBookkeeping",\s*"Effect": "Deny",\s*"Action": \["s3:GetObject"\]', template) is not None,
        "reader_role_used_only_by_its_stack_file_the_key_grants_and_the_boundary_inventory": users
        == ["infra/iam/athena_mirror.tf", KEY_GRANTS, BOUNDARY_INVENTORY]
        and inventory_lines == list(INVENTORY_LISTS)
        and all(listed)
        and not re.search(r"^\s*(resource|data|module)\s", inventory, re.MULTILINE),
        "inventory_lists_read_only_by_their_outputs": readers == {BOUNDARY_INVENTORY: len(INVENTORY_OUTPUTS)}
        and all(
            re.search(rf'^output "{name}" \{{\n  description = "[^"\n]*"\n  value       = {re.escape(value)}\n\}}$', inventory, re.MULTILINE)
            for name, value in INVENTORY_OUTPUTS.items()
        ),
        "the_one_policy_of_the_key_grants_gives_the_reader_only_the_use_of_the_data_key": references(KEY_GRANT_REFERENCE, sources)
        == {KEY_GRANTS: len(KEY_GRANT_READS)}
        and [line.strip() for line in grants.splitlines() if KEY_GRANT_REFERENCE.search(line)] == KEY_GRANT_READS
        and RESOURCE_HEADER.findall(grants) == [("aws_iam_role_policy", "data_key")]
        and key_policy is not None
        and without_layout(re.sub(r"^\s*#.*$", "", key_policy[1], flags=re.MULTILINE)) == KEY_GRANT_POLICY
        and [line.strip() for line in grants.splitlines() if READER_REFERENCE.search(line)] == KEY_GRANT_LINES
        and not re.search(r"^\s*(data|module)\s", grants, re.MULTILINE),
        "the_key_grants_reach_the_reader_role_nowhere_else": len(LOCALS_HEADER.findall(grants)) == len(local_blocks)
        and [line.strip() for line in grants.splitlines() if KEY_GRANT_RESOURCE.search(line)] == [KEY_GRANT_OF]
        and {name for name in local_names if not name.startswith("data_key_")} == {"data_bucket_arn"}
        and [
            (name, line.strip())
            for name, text in terraform.items()
            if name.startswith("infra/iam/") and name != KEY_GRANTS
            for line in text.splitlines()
            if KEY_STACK_REFERENCE.search(line)
        ]
        == KEY_STACK_READS
        and references(KEY_INVENTORY_REFERENCE, terraform) == {BOUNDARY_INVENTORY: KEY_INVENTORY_READS},
        "role_name_maps_reach_the_reader_only_through_boundary_lookups": references(FAMILY_REFERENCE, sources) == {BOUNDARY_INVENTORY: 2}
        and [line.strip() for line in inventory.splitlines()].count(BOUNDARY_MAP) == 1
        and FAMILY_OUTPUT.search(inventory) is not None
        and references(BOUNDARY_REFERENCE, sources) == references(BOUNDARY_LOOKUP, terraform)
        and names == READER_NAME_LINES,
        "one_inline_policy_named_mirror_review_binds_the_reader_role": [
            line.strip() for line in unwrapped(stack).splitlines() if re.search(r'aws_iam_role(_policy)?\.athena_reader\b|"athena_reader"', line)
        ]
        == READER_STACK_LINES
        and re.search(r'^  name   = "mirror_review"\n  role   = aws_iam_role\.athena_reader\[0\]\.name\n', policy, re.MULTILINE) is not None
        and not re.search(r"^\s*(inline_policy|managed_policy_arns)\b", role, re.MULTILINE),
        "reader_role_trusts_only_the_owner_user": trust is not None and without_layout(trust[1]) == READER_TRUST,
        "no_attachment_or_managed_policy": attachments == [],
        "one_role_reaches_the_reader_policy": roles == ["athena_reader"],
        "stack_iam_blocks_are_the_known_four_and_the_other_policies_keep_their_roles": sorted(
            (kind, name) for kind, name in RESOURCE_HEADER.findall(stack) if kind.startswith("aws_iam_")
        )
        == STACK_IAM_BLOCKS
        and all(
            re.findall(rf"^\s*{argument}\s*=\s*(.*?)\s*$", blocks.get(("aws_iam_role_policy", name), ""), re.MULTILINE) == values
            for name, arguments in OTHER_POLICY_ARGUMENTS.items()
            for argument, values in arguments.items()
        )
        and writer_roles is not None
        and without_layout(writer_roles[1]) == WRITER_ROLES,
        "no_resource_policy_or_public_path": not any(
            re.fullmatch(r"aws_glue_resource_policy|aws_s3_bucket_policy|aws_s3_bucket_public_access_block|aws_lakeformation_\w+", kind)
            for kind, _ in RESOURCE_HEADER.findall(stack)
        )
        and '"*"' not in template,
    }


def run_check(arguments: Sequence[str], source: FakeSource, glue: FakeGlue) -> tuple[int, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = glue_mirror.main(arguments, source=source, glue=glue, config=enabled(), snapshots=ids([PILOT]), run_id=RUN_ID)
    return code, out.getvalue() + err.getvalue()


def case_check_accepts_the_features_layer() -> Check:
    glue = FakeGlue()
    glue_mirror.mirror(enabled(), "features", "real", ids([FEATURE]), FakeSource({FEATURE: FEATURE_FILE}), glue, RUN_ID)
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
        code = glue_mirror.main(
            ["check", "--layer", "features"], source=FakeSource({FEATURE: FEATURE_FILE}), glue=glue, config=enabled(), snapshots=ids([FEATURE]), run_id=RUN_ID
        )
    return {
        "features_check_passes": code == 0 and f"features.{FEATURE}: match" in out.getvalue(),
        "features_plan_is_read": glue_mirror.layer_plan("features").namespaces["real"] == "features",
    }


def case_check_compares_the_two_pointers() -> Check:
    glue = FakeGlue()
    glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT]), FakeSource({PILOT: FIRST}), glue, RUN_ID)
    glue.calls.clear()
    same_code, same_text = run_check(["check", "--layer", "gold"], FakeSource({PILOT: FIRST}), glue)
    drift_code, drift_text = run_check(["check", "--layer", "gold"], FakeSource({PILOT: SECOND}), glue)
    missing_code, missing_text = run_check(["check", "--layer", "gold"], FakeSource({PILOT: FIRST}), FakeGlue())
    return {
        "equal_pointers_pass": same_code == 0 and PILOT in same_text,
        "drift_fails_and_names_both": drift_code == 1 and PILOT in drift_text and "00001-aaaa" in drift_text and "00002-bbbb" in drift_text,
        "missing_registration_fails": missing_code == 1 and "missing" in missing_text,
        "check_writes_nothing": glue.writes() == [],
    }


S3_FIELDS = [
    {"id": 1, "name": "county_sk", "required": False, "type": "string"},
    {"id": 2, "name": "visits", "required": False, "type": "long"},
    {"id": 3, "name": "amount", "required": False, "type": "decimal(12, 2)"},
    {"id": 4, "name": "loaded_at", "required": False, "type": "timestamptz"},
    {"id": 5, "name": "tags", "required": False, "type": {"type": "list", "element-id": 6, "element": "string", "element-required": False}},
    {"id": 7, "name": "pair", "required": False, "type": {"type": "struct", "fields": [{"id": 8, "name": "a", "required": False, "type": "int"}]}},
]
S3_COLUMNS = [
    ("county_sk", "string"),
    ("visits", "bigint"),
    ("amount", "decimal(12,2)"),
    ("loaded_at", "timestamp"),
    ("tags", "array<string>"),
    ("pair", "struct<a:int>"),
]


def metadata_name(version: int, tag: str = "0") -> str:
    return f"{version:05d}-{tag * 8}-0000-4000-8000-{tag * 12}.metadata.json"


def metadata_key(table: str, version: int, tag: str = "0", layer: str = "gold") -> str:
    return f"lakehouse/{layer}/{table}/metadata/{metadata_name(version, tag)}"


def snapshot_entries(chain: Sequence[int], branches: Sequence[int], main: int | None) -> list[dict[str, Any]]:
    """The snapshot list of a metadata file: the main chain oldest first, each with its sequence number, time and parent, then branch snapshots off main."""
    entries: list[dict[str, Any]] = []
    for index, snapshot in enumerate(chain):
        entry: dict[str, Any] = {"snapshot-id": snapshot, "sequence-number": index + 1, "timestamp-ms": 1000 * (index + 1)}
        if index:
            entry["parent-snapshot-id"] = chain[index - 1]
        entries.append(entry)
    for offset, snapshot in enumerate(branch for branch in branches if branch not in chain):
        number = len(chain) + offset + 1
        entries.append(
            {"snapshot-id": snapshot, "sequence-number": number, "timestamp-ms": 1000 * number, **({"parent-snapshot-id": main} if main is not None else {})}
        )
    return entries


def metadata_document(
    table: str,
    main: int | None,
    branches: dict[str, int] | None = None,
    layer: str = "gold",
    changes: dict[str, Any] | None = None,
    history: Sequence[int] = (),
) -> dict[str, Any]:
    """An Iceberg v2 metadata file: ``main`` is the snapshot of the main branch, ``history`` the earlier snapshots of its chain, ``branches`` the other refs."""
    refs: dict[str, Any] = {name: {"snapshot-id": snapshot, "type": "branch"} for name, snapshot in (branches or {}).items()}
    chain = [*history, *([main] if main is not None else [])]
    if main is not None:
        refs["main"] = {"snapshot-id": main, "type": "branch"}
    document: dict[str, Any] = {
        "format-version": 2,
        "table-uuid": "11111111-1111-4111-8111-111111111111",
        "location": f"s3://{BUCKET}/lakehouse/{layer}/{table}",
        "current-snapshot-id": -1 if main is None else main,
        "refs": refs,
        "snapshots": snapshot_entries(chain, list((branches or {}).values()), main),
        "current-schema-id": 1,
        "schemas": [{"schema-id": 0, "type": "struct", "fields": []}, {"schema-id": 1, "type": "struct", "fields": S3_FIELDS}],
    }
    document.update(changes or {})
    return document


class FakeS3:
    """The two read calls the S3 source may use. There is no write call: any other attribute raises, so a write fails the case."""

    def __init__(self, objects: dict[str, bytes] | None = None, delay: float = 0.0) -> None:
        self.objects = objects or {}
        self.calls: list[tuple[str, str]] = []
        self.delay = delay

    def put(self, key: str, document: Any) -> None:
        self.objects[key] = document if isinstance(document, bytes) else json.dumps(document).encode()

    def get_paginator(self, operation: str) -> Any:
        if operation != "list_objects_v2":
            raise AssertionError(operation)
        outer = self

        class Pages:
            def paginate(self, Bucket: str, Prefix: str) -> list[dict[str, Any]]:
                if Bucket != BUCKET:
                    raise AssertionError(Bucket)
                outer.calls.append(("list_objects_v2", Prefix))
                time.sleep(outer.delay)
                keys = sorted(key for key in outer.objects if key.startswith(Prefix))
                pages: list[dict[str, Any]] = [{"Contents": [{"Key": key} for key in keys[index : index + 2]]} for index in range(0, len(keys), 2)] or [{}]
                for number, page in enumerate(pages, 1):
                    page.update({"IsTruncated": True, "NextContinuationToken": f"page_{number + 1}"} if number < len(pages) else {"IsTruncated": False})
                return pages

        return Pages()

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if Bucket != BUCKET:
            raise AssertionError(Bucket)
        self.calls.append(("get_object", Key))
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "stand-in"}}, "get_object")
        return {"Body": io.BytesIO(self.objects[Key])}


def s3_with(tables: Sequence[str], main: int = 10, layer: str = "gold") -> FakeS3:
    s3 = FakeS3()
    for table in tables:
        s3.put(metadata_key(table, 1, layer=layer), metadata_document(table, main, layer=layer))
    return s3


def register(s3: FakeS3, glue: FakeGlue, tables: Sequence[str], layer: str = "gold", dry_run: bool = False, config: Any = None) -> dict[str, Any]:
    return glue_mirror.register_from_s3(config or enabled(), layer, list(tables), s3, BUCKET, glue, dry_run=dry_run)


def case_s3_register_creates_each_table_at_its_main_snapshot() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT, SECOND_TABLE])
    report = register(s3, glue, [PILOT, SECOND_TABLE])
    held = table_of(glue)
    parameters = held["Parameters"]
    return {
        "both_created": report.get("status") == "ok" and report["tables"] == {PILOT: "created", SECOND_TABLE: "created"},
        "points_at_the_newest_file_of_main": parameters["metadata_location"] == f"s3://{BUCKET}/{metadata_key(PILOT, 1)}",
        "records_snapshot_and_s3_origin": parameters["hai_snapshot_id"] == "10" and parameters["hai_run_id"] == "registered_from_s3",
        "marked_as_a_mirror_of_iceberg": parameters["hai_mirror"] == "true" and parameters["table_type"] == "ICEBERG",
        "columns_come_from_the_current_schema": [(c["Name"], c["Type"]) for c in held["StorageDescriptor"]["Columns"]] == S3_COLUMNS,
        "location_is_the_table_folder": held["StorageDescriptor"]["Location"] == f"s3://{BUCKET}/lakehouse/gold/{PILOT}",
        "s3_was_only_read": {call for call, _ in s3.calls} <= {"list_objects_v2", "get_object"},
    }


def case_s3_register_picks_the_newest_main_never_a_branch() -> Check:
    glue, s3 = FakeGlue(), FakeS3()
    s3.put(metadata_key(PILOT, 1), metadata_document(PILOT, 10))
    s3.put(metadata_key(PILOT, 2), metadata_document(PILOT, 20, {"audit": 19}))
    s3.put(metadata_key(PILOT, 3), metadata_document(PILOT, 20, {"audit": 30, "staged": 31}))
    s3.put(metadata_key(SECOND_TABLE, 1), metadata_document(SECOND_TABLE, 10))
    s3.put(metadata_key(SECOND_TABLE, 2), metadata_document(SECOND_TABLE, 10, {"staged": 40}))
    register(s3, glue, [PILOT, SECOND_TABLE])
    pilot, second = table_of(glue)["Parameters"], table_of(glue, SECOND_TABLE)["Parameters"]
    return {
        "snapshot_is_main_not_a_branch": pilot["hai_snapshot_id"] == "20" and second["hai_snapshot_id"] == "10",
        "file_is_the_newest_with_that_main": pilot["metadata_location"].endswith(metadata_name(3)) and second["metadata_location"].endswith(metadata_name(2)),
        "no_branch_snapshot_is_recorded": not {"19", "30", "31", "40"} & {pilot["hai_snapshot_id"], second["hai_snapshot_id"]},
    }


def case_s3_register_refuses_a_table_it_cannot_resolve() -> Check:
    names = ["dup", "empty", "oddname", "nomain", "emptytable", "moved", "mismatch", "badjson", "missingsnap", "futuretype", "tagmain"]
    s3 = FakeS3()
    s3.put(metadata_key("dup", 1, "a"), metadata_document("dup", 10))
    s3.put(metadata_key("dup", 1, "b"), metadata_document("dup", 11))
    s3.put(metadata_key("oddname", 1), metadata_document("oddname", 10))
    s3.put("lakehouse/gold/oddname/metadata/v2.metadata.json", metadata_document("oddname", 11))
    s3.put(metadata_key("nomain", 1), metadata_document("nomain", None, {"audit": 5}, changes={"current-snapshot-id": 5}))
    s3.put(metadata_key("emptytable", 1), metadata_document("emptytable", None))
    s3.put(metadata_key("moved", 1), metadata_document("moved", 10, changes={"location": f"s3://{BUCKET}/lakehouse/gold/another_table"}))
    s3.put(metadata_key("mismatch", 1), metadata_document("mismatch", 10, changes={"current-snapshot-id": 11}))
    s3.put(metadata_key("badjson", 1), b"{not json")
    s3.put(metadata_key("missingsnap", 1), metadata_document("missingsnap", 10, changes={"snapshots": []}))
    s3.put(
        metadata_key("futuretype", 1),
        metadata_document("futuretype", 10, changes={"schemas": [{"schema-id": 1, "fields": [{"id": 1, "name": "x", "type": "variant"}]}]}),
    )
    s3.put(metadata_key("tagmain", 1), metadata_document("tagmain", 10, changes={"refs": {"main": {"snapshot-id": 10, "type": "tag"}}}))
    s3.put(metadata_key("good", 1), metadata_document("good", 10))
    glue = FakeGlue()
    report = register(s3, glue, [*names, "good"])
    outcomes = report["tables"]
    return {
        "every_unresolvable_table_failed": all(outcomes[name].startswith("failed") for name in names),
        "the_resolvable_table_is_still_registered": outcomes["good"] == "created",
        "only_the_good_table_was_written": glue.writes() == [("create_table", "gold", "good")],
        "duplicate_version_is_named": "same version" in outcomes["dup"],
        "report_is_failed": report["status"] == "failed",
    }


def case_s3_register_is_idempotent_and_follows_a_new_commit() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT, SECOND_TABLE])
    register(s3, glue, [PILOT, SECOND_TABLE])
    writes_after_first = list(glue.writes())
    again = register(s3, glue, [PILOT, SECOND_TABLE])
    s3.put(metadata_key(PILOT, 2), metadata_document(PILOT, 20, history=[10]))
    moved = register(s3, glue, [PILOT, SECOND_TABLE])
    parameters = table_of(glue)["Parameters"]
    return {
        "rerun_changes_nothing": glue.writes()[: len(writes_after_first)] == writes_after_first
        and again["tables"] == {PILOT: "unchanged", SECOND_TABLE: "unchanged"},
        "rerun_status_is_unchanged": again["status"] == "unchanged",
        "new_commit_updates_only_its_table": moved["tables"] == {PILOT: "updated", SECOND_TABLE: "unchanged"},
        "update_moves_the_pointer_and_keeps_the_old_one": parameters["metadata_location"].endswith(metadata_name(2))
        and parameters["previous_metadata_location"].endswith(metadata_name(1)),
    }


def case_s3_register_keeps_a_registration_a_publish_wrote() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT])
    glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT], 5), FakeSource({PILOT: FIRST}), glue, RUN_ID)
    before = dict(table_of(glue)["Parameters"])
    glue.calls.clear()
    report = register(s3, glue, [PILOT])
    return {
        "nothing_written": glue.writes() == [] and table_of(glue)["Parameters"] == before,
        "reported_as_kept_with_the_run": report["tables"][PILOT].startswith("kept") and RUN_ID in report["tables"][PILOT],
        "status_is_unchanged": report["status"] == "unchanged",
    }


def case_s3_register_dry_run_writes_nothing() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT])
    report = register(s3, glue, [PILOT], dry_run=True)
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = glue_mirror.main(
            ["register", "--source", "s3", "--layer", "gold", "--dry-run", "--bucket", BUCKET], glue=glue, s3=s3, config=enabled(), tables=[PILOT]
        )
    return {
        "plans_a_create": report["tables"] == {PILOT: "created"},
        "no_write_issued": glue.writes() == [] and glue.tables == {},
        "cli_says_nothing_was_written": code == 0 and f"gold.{PILOT}: created (dry run, nothing written)" in out.getvalue(),
    }


def case_s3_register_obeys_the_switch_and_the_layer_scope() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT])
    off = register(s3, glue, [PILOT], config=replace(glue_mirror.load_config(), enabled=False))
    quiet = glue.calls == [] and s3.calls == []
    bronze = register(s3, glue, [PILOT], layer="bronze_dictionary_e2e")
    plans = {layer: glue_mirror.layer_plan(layer) for layer in glue_mirror.PUBLISHED_LAYERS}
    return {
        "off_touches_nothing": off["status"] == "skipped" and quiet,
        "bronze_dictionary_e2e_touches_nothing": bronze["status"] == "skipped" and glue.calls == [] and s3.calls == [],
        "runs_table_is_not_in_any_layer_contract": all("publish_runs" not in plan.tables for plan in plans.values()),
    }


def case_s3_register_stays_inside_the_layer_folder() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT, "dim_unlisted"])
    s3.put(metadata_key(PILOT, 1, layer="gold_e2e"), metadata_document(PILOT, 99, layer="gold_e2e"))
    register(s3, glue, [PILOT])
    listed = [prefix for call, prefix in s3.calls if call == "list_objects_v2"]
    return {
        "lists_only_the_gold_table_folder": listed == [f"lakehouse/gold/{PILOT}/metadata/"],
        "unlisted_table_is_not_registered": ("gold", "dim_unlisted") not in glue.tables,
        "test_namespace_is_never_read": table_of(glue)["Parameters"]["hai_snapshot_id"] == "10",
        "bad_table_name_is_refused": register(s3, FakeGlue(), ["../gold_e2e/x"])["tables"]["../gold_e2e/x"].startswith("failed"),
    }


def case_s3_register_obeys_one_deadline() -> Check:
    glue, s3 = FakeGlue(), FakeS3(delay=0.6)
    s3.put(metadata_key(PILOT, 1), metadata_document(PILOT, 10))
    started = time.monotonic()
    report = register(s3, glue, [PILOT, SECOND_TABLE], config=short(0.3))
    returned_after = time.monotonic() - started
    time.sleep(1.5)
    return {
        "returned_at_the_deadline": returned_after < 0.8,
        "failed_and_names_the_deadline": report["status"] == "failed" and "deadline" in json.dumps(report),
        "no_write_followed_the_late_read": glue.writes() == [],
    }


def case_s3_register_command_reports_and_exits() -> Check:
    glue, s3 = FakeGlue(), s3_with([PILOT])
    s3.put(metadata_key("broken", 1), b"[]")

    def run(arguments: Sequence[str], tables: Sequence[str]) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = glue_mirror.main(list(arguments), glue=glue, s3=s3, config=enabled(), tables=list(tables))
            except SystemExit as error:
                code = int(error.code or 0)
        return code, out.getvalue() + err.getvalue()

    good, good_text = run(["register", "--source", "s3", "--layer", "gold", "--bucket", BUCKET], [PILOT])
    bad, bad_text = run(["register", "--source", "s3", "--layer", "gold", "--bucket", BUCKET], [PILOT, "broken"])
    no_source, _ = run(["register", "--layer", "gold", "--bucket", BUCKET], [PILOT])
    other_source, _ = run(["register", "--source", "polaris", "--layer", "gold", "--bucket", BUCKET], [PILOT])
    no_bucket, no_bucket_text = run(["register", "--source", "s3", "--layer", "gold"], [PILOT])
    return {
        "success_exits_zero_and_names_the_table": good == 0 and f"gold.{PILOT}: created" in good_text,
        "a_refused_table_exits_one_and_says_why": bad == 1 and "gold.broken: failed" in bad_text and f"gold.{PILOT}: unchanged" in bad_text,
        "source_is_required": no_source == 2,
        "only_the_s3_source_exists": other_source == 2,
        "bucket_is_required": no_bucket == 2 and "bucket" in no_bucket_text,
    }


def case_s3_register_maps_iceberg_types_to_glue_types() -> Check:
    mapped = {
        kind: glue_mirror.glue_type(kind)
        for kind in ("boolean", "int", "long", "float", "double", "date", "string", "uuid", "binary", "fixed[16]", "timestamp", "timestamptz", "decimal(10, 2)")
    }
    nested = glue_mirror.glue_type({"type": "map", "key-id": 1, "key": "string", "value-id": 2, "value": {"type": "list", "element-id": 3, "element": "long"}})
    refused = []
    for kind in ("variant", {"type": "weird"}, "decimal(x)"):
        try:
            glue_mirror.glue_type(kind)
        except glue_mirror.MirrorError:
            refused.append(True)
    return {
        "scalars": mapped
        == {
            "boolean": "boolean",
            "int": "int",
            "long": "bigint",
            "float": "float",
            "double": "double",
            "date": "date",
            "string": "string",
            "uuid": "string",
            "binary": "binary",
            "fixed[16]": "binary",
            "timestamp": "timestamp",
            "timestamptz": "timestamp",
            "decimal(10, 2)": "decimal(10,2)",
        },
        "nested_map_of_lists": nested == "map<string,array<bigint>>",
        "unknown_types_are_refused": refused == [True, True, True],
    }


def listed_bronze_names() -> set[str]:
    return {item["table"] for item in json.loads((REPO_ROOT / "config/lakehouse/bronze_tables.json").read_text())["tables"]}


def silver_bronze_sources() -> set[str]:
    """Every bronze table that a silver dbt model reads, from the dbt sources file."""
    yaml = importlib.import_module("yaml")

    document = yaml.safe_load((REPO_ROOT / "dbt/models/silver/staging/_bronze__sources.yml").read_text())
    return {
        str(table.get("identifier") or table["name"])
        for source in document["sources"]
        if source.get("schema", source["name"]) == "bronze"
        for table in source["tables"]
    }


def bronze_names() -> list[str]:
    return sorted(listed_bronze_names() | silver_bronze_sources())


def case_bronze_tables_are_the_listed_bronze_tables() -> Check:
    names = glue_mirror.layer_tables("bronze")
    return {
        "every_listed_table_and_silver_source": names == bronze_names() and len(names) == len(set(names)) and listed_bronze_names() <= set(names),
        "the_four_bookkeeping_sources_are_in": {"column_map", "file_metadata", "file_preambles", "stored_copies"} <= set(names),
        "no_other_table_than_the_two_files_name": set(names) == listed_bronze_names() | silver_bronze_sources(),
        "every_name_is_plain": all(glue_mirror.TABLE_NAME.fullmatch(name) for name in names),
        "other_layers_still_follow_their_contract": glue_mirror.layer_tables("gold") == list(glue_mirror.layer_plan("gold").tables),
    }


def case_s3_register_registers_bronze_in_its_own_database() -> Check:
    first, second = bronze_names()[:2]
    s3 = FakeS3()
    s3.put(metadata_key(first, 1, layer="bronze"), metadata_document(first, 10, layer="bronze"))
    s3.put(metadata_key(second, 1, layer="bronze"), metadata_document(second, 20, {"audit": 21}, layer="bronze"))
    s3.put(metadata_key(second, 2, layer="bronze"), metadata_document(second, 20, {"audit": 22}, layer="bronze"))
    glue = FakeGlue()
    report = register(s3, glue, [first, second], layer="bronze")
    held = glue.tables[("bronze", second)]["Parameters"]
    again = register(s3, glue, [first, second], layer="bronze")
    return {
        "both_created_in_the_bronze_database": report["tables"] == {first: "created", second: "created"} and {db for db, _ in glue.tables} == {"bronze"},
        "main_snapshot_and_newest_file_with_it": held["hai_snapshot_id"] == "20" and held["metadata_location"].endswith(metadata_name(2)),
        "location_is_the_bronze_folder": glue.tables[("bronze", first)]["StorageDescriptor"]["Location"] == f"s3://{BUCKET}/lakehouse/bronze/{first}",
        "only_the_bronze_folders_are_listed": {prefix for call, prefix in s3.calls if call == "list_objects_v2"}
        == {f"lakehouse/bronze/{first}/metadata/", f"lakehouse/bronze/{second}/metadata/"},
        "rerun_changes_nothing": again["status"] == "unchanged" and len(glue.writes()) == 2,
    }


def case_register_command_covers_bronze_and_check_refuses_it() -> Check:
    first = bronze_names()[0]
    s3 = FakeS3()
    s3.put(metadata_key(first, 1, layer="bronze"), metadata_document(first, 10, layer="bronze"))
    glue = FakeGlue()
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = glue_mirror.main(["register", "--source", "s3", "--layer", "bronze", "--bucket", BUCKET], glue=glue, s3=s3, config=enabled(), tables=[first])
        except SystemExit as error:
            code = int(error.code or 0)
        try:
            refused = glue_mirror.main(["check", "--layer", "bronze"], source=FakeSource({}), glue=glue, config=enabled(), snapshots={}, run_id=RUN_ID)
        except SystemExit as error:
            refused = int(error.code or 0)
    return {
        "bronze_registered_by_the_command": code == 0 and f"bronze.{first}: created" in out.getvalue(),
        "check_has_no_bronze_head_and_exits_two": refused == 2 and "publish_runs" in err.getvalue(),
        "no_publish_hook_for_bronze": glue_mirror.PUBLISHED_LAYERS == ("silver", "gold", "features"),
    }


def bronze_run_record(run: str, loaded: Sequence[str], skipped: Sequence[str]) -> dict[str, Any]:
    """A complete record as the bronze check phase writes it (the shape ``raw_lineage.loaded_objects`` checks)."""
    return {
        "schema_version": 1,
        "run_id": run,
        "target": "real",
        "namespaces": ["bronze", "bronze_dictionary"],
        "tables": list(loaded),
        "report_sha256": "a" * 64,
        "metadata_generation": "7",
        "snapshots": {name: 100 + number for number, name in enumerate(loaded)},
        "objects": [{"table": name, "bucket": BUCKET, "key": f"raw/{name}/1.csv", "version_id": "v1", "sha256": "b" * 64, "byte_count": 1} for name in loaded],
        "skipped_tables": [{"table": name, "reason": "no source object"} for name in skipped],
    }


class FakeSources:
    """The versioned source bucket the route reads with its own credentials: objects by key and version. ``delete`` puts a delete marker on a key, so the
    current view (``list_keys`` and ``list_current``, what the loader sees) drops it while every version stays readable and ``list_history`` still lists it."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.deleted: set[str] = set()

    def put(self, key: str, data: bytes) -> str:
        version = f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}"
        self.objects[(key, version)] = data
        return version

    def delete(self, key: str) -> None:
        self.deleted.add(key)

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return sorted(
            identity
            for identity in self.objects
            if identity[0].startswith(prefix) and identity[0].endswith("/manifest.json") and identity[0] not in self.deleted
        )

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return sorted(identity for identity in self.objects if identity[0].startswith(prefix) and identity[0] not in self.deleted)

    def list_history(self, bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
        found = [(key, version, False) for key, version in sorted(self.objects) if key.startswith(prefix)]
        return found + [(key, "delete-marker", True) for key in sorted(self.deleted) if key.startswith(prefix)]

    def get(self, bucket: str, key: str, version_id: str) -> bytes:
        return self.objects[(key, version_id)]

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
        path.write_bytes(self.objects[(key, version_id)])


class VersionedClient:
    """A boto-compatible S3 client over a versioned bucket: ``metadata`` answers the current-object listing and reads of the registration route, ``sources``
    answers ``list_object_versions`` (versions, newest first, and delete markers) and reads by version ID. It is the client the real ``S3Storage`` adapter
    wraps, so a case that uses it runs the route's own listing code."""

    def __init__(self, sources: FakeSources, metadata: FakeS3, fail_listing: bool = False) -> None:
        self.sources, self.metadata, self.fail_listing = sources, metadata, fail_listing
        self.lists: list[str] = []

    def get_paginator(self, operation: str) -> Any:
        if operation == "list_objects_v2":
            return self.metadata.get_paginator(operation)
        if operation != "list_object_versions":
            raise AssertionError(operation)
        outer = self

        class Pages:
            def paginate(self, Bucket: str, Prefix: str) -> list[dict[str, Any]]:
                outer.lists.append(Prefix)
                if outer.fail_listing:
                    raise ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "ListObjectVersions")
                versions = [
                    {"Key": key, "VersionId": version, "IsLatest": key not in outer.sources.deleted}
                    for key, version in sorted(outer.sources.objects)
                    if key.startswith(Prefix)
                ]
                markers = [{"Key": key, "VersionId": "delete-marker", "IsLatest": True} for key in sorted(outer.sources.deleted) if key.startswith(Prefix)]
                return [{"Versions": versions, "DeleteMarkers": markers, "IsTruncated": False}]

        return Pages()

    def get_object(self, Bucket: str, Key: str, VersionId: str | None = None) -> dict[str, Any]:
        if VersionId is None:
            return self.metadata.get_object(Bucket, Key)
        return {"Body": io.BytesIO(self.sources.objects[(Key, VersionId)])}


def store_source(sources: FakeSources, collection: str, file_name: str, *, status: str | None = None) -> None:
    """One stored data object and its manifest, as the acquisition storage step writes them; ``status`` rejects the manifest's capture."""
    payload = b"synthetic source bytes for discovery only"
    digest = hashlib.sha256(payload).hexdigest()
    key = f"{collection}/datasets/synthetic/release_date=2026-01-01/{digest}/{file_name}"
    version = sources.put(key, payload)
    entry = {
        "role": "data",
        "dataset_id": "synthetic",
        "object": {"bucket": BUCKET, "key": key, "version_id": version, "sha256": digest, "byte_count": len(payload)},
    }
    manifest = {"snapshot_id": "synthetic_capture", "source_id": "SYNTHETIC", "dataset_id": "synthetic", "release_id": "2026-01-01", "objects": [entry]}
    if status:
        manifest["snapshot_status"] = status
    sources.put(f"{collection}/manifests/release_date=2026-01-01/synthetic_capture/synthetic/manifest.json", json.dumps(manifest).encode())


def delete_sources(sources: FakeSources, collection: str, *, manifests: bool, payloads: bool) -> None:
    """Put a delete marker on the manifest keys, the payload keys or both of one collection."""
    for key, _ in list(sources.objects):
        if key.startswith(collection + "/") and (key.endswith("/manifest.json") and manifests or not key.endswith("/manifest.json") and payloads):
            sources.delete(key)


def store_payload_only(sources: FakeSources, collection: str, file_name: str) -> None:
    """A payload object that matches the selector and has no manifest at all (an orphan), then a delete marker on it."""
    key = f"{collection}/datasets/synthetic/release_date=2026-01-01/orphan/{file_name}"
    sources.put(key, b"synthetic orphan bytes")
    sources.delete(key)


def store_role_correction(sources: FakeSources, collection: str) -> None:
    """Add a valid correction manifest that supersedes the manifest of ``store_source`` and changes its object's role from data to reference (the reviewer's
    reproduction). Both manifests stay stored; ordinary discovery then drops the superseded matching entry because no earlier generation published it."""
    (key, version), raw = next(
        (identity, body)
        for identity, body in sources.objects.items()
        if identity[0].startswith(collection + "/manifests/") and identity[0].endswith("/manifest.json")
    )
    corrected = json.loads(raw)
    stored = corrected["objects"][0]["object"]
    corrected["supersedes"] = {"key": key, "version_id": version, "sha256": hashlib.sha256(raw).hexdigest()}
    corrected["correction"] = {"changes": [{"key": stored["key"], "version_id": stored["version_id"], "from_role": "data", "to_role": "reference"}]}
    corrected["objects"][0]["role"] = "reference"
    sources.put(collection + "/manifests/correction/manifest.json", json.dumps(corrected).encode())


def register_bronze_command(s3: Any, glue: FakeGlue, sources: FakeSources | None = None, *, own_reader: bool = False) -> tuple[int, str]:
    """The real command. With ``own_reader`` no source reader is injected: the route builds its own from ``s3`` (a ``VersionedClient``), as it does live."""
    out = io.StringIO()
    arguments = ["register", "--source", "s3", "--layer", "bronze", "--bucket", BUCKET]
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
        code = glue_mirror.main(arguments, glue=glue, s3=s3, config=enabled(), sources=None if own_reader else sources or FakeSources())
    return code, out.getvalue()


ABSENT = "hcai_util_workbook_sheet_rows"


def bronze_bucket(skip_in: str | None = None) -> FakeS3:
    """Metadata for every bronze table except ``ABSENT``, and a complete run record that skips it when ``skip_in`` names a run."""
    names = glue_mirror.layer_tables("bronze")
    s3 = FakeS3()
    for name in names:
        if name != ABSENT:
            s3.put(metadata_key(name, 1, layer="bronze"), metadata_document(name, 10, layer="bronze"))
    if skip_in:
        s3.put(f"lakehouse/bronze_runs/{skip_in}/check.json", bronze_run_record(skip_in, [name for name in names if name != ABSENT], [ABSENT]))
    return s3


def case_bronze_register_leaves_out_the_table_the_committed_run_skipped() -> Check:
    names = glue_mirror.layer_tables("bronze")
    without_record, text_without = register_bronze_command(bronze_bucket(), FakeGlue())
    s3, glue = bronze_bucket("bronze_00000001"), FakeGlue()
    code, text = register_bronze_command(s3, glue)
    registered = {name for _, name in glue.tables}
    again, _ = register_bronze_command(s3, glue)
    s3.put("lakehouse/bronze_runs/bronze_ffffffff/check.json", bronze_run_record("bronze_ffffffff", names, []))
    later, text_later = register_bronze_command(s3, FakeGlue())
    return {
        "without_a_run_record_the_absent_table_fails_the_command_as_before": without_record == 1 and f"bronze.{ABSENT}: failed" in text_without,
        "with_the_record_the_command_succeeds": code == 0 and f"bronze.{ABSENT}: left out" in text and "no source object" in text,
        "every_other_table_is_registered_and_the_absent_one_is_not": registered == set(names) - {ABSENT},
        "a_rerun_changes_nothing": again == 0 and len(glue.writes()) == len(names) - 1,
        "a_record_that_loaded_the_table_requires_it_again_whatever_the_run_names": later == 1
        and f"bronze.{ABSENT}: failed" in text_later
        and "left out" not in text_later,
    }


def case_bronze_register_never_leaves_out_a_table_that_has_metadata_or_trusts_a_forged_record() -> Check:
    """Review round 2 (High). Valid metadata for every table, then a record that skips one of them: first a complete record, then the reviewer's forged body."""
    names = glue_mirror.layer_tables("bronze")
    control = FakeGlue()
    s3 = bronze_bucket()
    s3.put(metadata_key(ABSENT, 1, layer="bronze"), metadata_document(ABSENT, 10, layer="bronze"))
    control_code, _ = register_bronze_command(s3, control)
    s3.put("lakehouse/bronze_runs/bronze_00000001/check.json", bronze_run_record("bronze_00000001", [name for name in names if name != ABSENT], [ABSENT]))
    skipped, text = FakeGlue(), ""
    code, text = register_bronze_command(s3, skipped)
    forged = bronze_bucket()
    forged.put(metadata_key(ABSENT, 1, layer="bronze"), metadata_document(ABSENT, 10, layer="bronze"))
    forged.put(
        "lakehouse/bronze_runs/not_a_run/check.json",
        {"schema_version": 1, "target": "real", "tables": [], "skipped_tables": [{"table": ABSENT, "reason": None}]},
    )
    forged_glue = FakeGlue()
    forged_code, _ = register_bronze_command(forged, forged_glue)
    bad = bronze_bucket()
    bad.put(metadata_key(ABSENT, 1, layer="bronze"), metadata_document(ABSENT, 10, layer="bronze"))
    bad.put(
        "lakehouse/bronze_runs/bronze_00000002/check.json",
        {"schema_version": 1, "target": "real", "tables": [], "skipped_tables": [{"table": ABSENT, "reason": None}]},
    )
    bad_glue = FakeGlue()
    bad_code, bad_text = register_bronze_command(bad, bad_glue)
    return {
        "control_registers_every_table": control_code == 0 and ("bronze", ABSENT) in control.tables and len(control.tables) == len(names),
        "a_complete_record_cannot_hide_a_table_that_has_metadata": code == 0 and ("bronze", ABSENT) in skipped.tables and len(skipped.tables) == len(names),
        "the_command_says_the_record_and_the_metadata_disagree": f"bronze.{ABSENT}" in text and "metadata exists" in text,
        "a_forged_body_under_a_wrong_key_is_not_evidence": forged_code == 0 and ("bronze", ABSENT) in forged_glue.tables,
        "a_forged_body_under_a_run_key_fails_the_layer_and_registers_nothing": bad_code == 1 and not bad_glue.tables and "run record" in bad_text,
    }


def bronze_table_entry() -> dict[str, Any]:
    return next(entry for entry in json.loads((REPO_ROOT / "config/lakehouse/bronze_tables.json").read_text())["tables"] if entry["table"] == ABSENT)


def case_bronze_register_never_trusts_a_complete_record_over_the_source_collection() -> Check:
    """Review round 3, M1. A complete record skips ``ABSENT`` and no run loaded it, but the table's own collection holds an object its member pattern selects
    (the reviewer's reproduction), or only a rejected capture of it. The route lists the collection itself and keeps the table required, so the command fails
    clearly for the table (it has no metadata) instead of reporting success with the table left out. A genuinely empty collection is the positive control."""
    names = glue_mirror.layer_tables("bronze")
    collection = bronze_table_entry()["collection"]
    control_code, control_text = register_bronze_command(bronze_bucket("bronze_00000001"), FakeGlue())
    sourced = FakeSources()
    store_source(sourced, collection, "hcai_util_2026.xlsx")
    glue_sourced = FakeGlue()
    sourced_code, sourced_text = register_bronze_command(bronze_bucket("bronze_00000001"), glue_sourced, sourced)
    rejected = FakeSources()
    store_source(rejected, collection, "hcai_util_2026.xlsx", status="rejected")
    rejected_code, rejected_text = register_bronze_command(bronze_bucket("bronze_00000001"), FakeGlue(), rejected)
    raw_root = FakeSources()
    store_source(raw_root, "raw/" + collection, "hcai_util_2026.xlsx")
    raw_code, raw_text = register_bronze_command(bronze_bucket("bronze_00000001"), FakeGlue(), raw_root)
    return {
        "control_with_an_empty_collection_leaves_the_table_out": control_code == 0 and f"bronze.{ABSENT}: left out" in control_text,
        "a_matching_object_keeps_the_table_required": sourced_code == 1
        and f"bronze.{ABSENT}: required" in sourced_text
        and "source collection" in sourced_text,
        "the_required_table_fails_clearly_and_every_other_table_registers": f"bronze.{ABSENT}: failed" in sourced_text
        and len(glue_sourced.tables) == len(names) - 1,
        "only_a_rejected_capture_keeps_the_table_required": rejected_code == 1 and f"bronze.{ABSENT}: required" in rejected_text,
        "an_object_under_the_raw_root_keeps_the_table_required": raw_code == 1 and f"bronze.{ABSENT}: required" in raw_text,
    }


def case_bronze_register_keeps_a_table_required_when_a_correction_superseded_its_source_manifest() -> Check:
    """Review round 4, M1. A valid correction manifest supersedes the manifest of a matching object and changes the object's role from data to reference. Both
    stay stored, no earlier generation published the superseded copy, and the table has no metadata and no Glue entry. The route must still count the
    superseded copy: under the bucket root and under ``raw/``, the table stays required."""
    names = glue_mirror.layer_tables("bronze")
    collection = bronze_table_entry()["collection"]
    checks: Check = {}
    for label, root in (("root", ""), ("raw", "raw/")):
        sources = FakeSources()
        store_source(sources, root + collection, "hcai_util_2026.xlsx")
        before = FakeGlue()
        register_bronze_command(bronze_bucket("bronze_00000001"), before, sources)
        store_role_correction(sources, root + collection)
        glue = FakeGlue()
        code, text = register_bronze_command(bronze_bucket("bronze_00000001"), glue, sources)
        checks[f"{label}_the_table_is_required_before_and_after_the_correction"] = (
            f"bronze.{ABSENT}: required" in text and ("bronze", ABSENT) not in before.tables
        )
        checks[f"{label}_the_command_fails_clearly_for_the_table"] = code == 1 and f"bronze.{ABSENT}: failed" in text and "left out" not in text
        checks[f"{label}_every_other_table_registers"] = len(glue.tables) == len(names) - 1
    return checks


def case_bronze_register_keeps_a_table_required_when_its_source_has_only_version_history() -> Check:
    """Review round 5. The route's own version listing (the real ``S3Storage`` adapter over a versioned client) must count a manifest whose current version is a
    delete marker and a payload with a delete marker, under both read roots. The genuinely never-existing source is the control and a failed version listing
    fails the layer."""
    names = glue_mirror.layer_tables("bronze")
    collection = bronze_table_entry()["collection"]
    checks: Check = {}
    for label, root in (("root", ""), ("raw", "raw/")):
        scenarios: dict[str, FakeSources] = {}
        for name, manifests, payloads in (("manifest_deleted", True, False), ("payload_deleted", False, True), ("both_deleted", True, True)):
            sources = FakeSources()
            store_source(sources, root + collection, "hcai_util_2026.xlsx")
            delete_sources(sources, root + collection, manifests=manifests, payloads=payloads)
            scenarios[name] = sources
        orphan = FakeSources()
        store_payload_only(orphan, root + collection, "hcai_util_2026.xlsx")
        scenarios["orphan_payload_deleted"] = orphan
        for name, sources in scenarios.items():
            glue = FakeGlue()
            code, text = register_bronze_command(VersionedClient(sources, bronze_bucket("bronze_00000001")), glue, own_reader=True)
            checks[f"{label}_{name}_keeps_the_table_required"] = code == 1 and f"bronze.{ABSENT}: required" in text and "left out" not in text
            checks[f"{label}_{name}_fails_clearly_and_every_other_table_registers"] = f"bronze.{ABSENT}: failed" in text and len(glue.tables) == len(names) - 1
        control = FakeGlue()
        control_code, control_text = register_bronze_command(VersionedClient(FakeSources(), bronze_bucket("bronze_00000001")), control, own_reader=True)
        checks[f"{label}_a_source_that_never_existed_leaves_the_table_out"] = control_code == 0 and f"bronze.{ABSENT}: left out" in control_text
        broken = FakeGlue()
        broken_code, broken_text = register_bronze_command(
            VersionedClient(scenarios["manifest_deleted"], bronze_bucket("bronze_00000001"), fail_listing=True), broken, own_reader=True
        )
        checks[f"{label}_a_failed_version_listing_fails_the_layer"] = broken_code == 1 and not broken.tables and "cannot be listed" in broken_text
    return checks


def case_the_glue_source_cases_fail_when_the_evidence_is_discarded() -> Check:
    """Review round 4, L1 for the Glue route: real discovery runs and its answer is thrown away. The source-presence cases must notice."""
    from scripts.lakehouse import bronze_source_history

    real = bronze_source_history.source_evidence

    def discarding(*arguments: Any, **keywords: Any) -> frozenset[str]:
        real(*arguments, **keywords)
        return frozenset()

    with mock.patch.object(bronze_source_history, "source_evidence", discarding):
        held = {
            "the_source_collection_case": case_bronze_register_never_trusts_a_complete_record_over_the_source_collection(),
            "the_role_correction_case": case_bronze_register_keeps_a_table_required_when_a_correction_superseded_its_source_manifest(),
            "the_version_history_case": case_bronze_register_keeps_a_table_required_when_its_source_has_only_version_history(),
        }
    return {f"{name}_fails_when_the_evidence_is_discarded": not all(checks.values()) for name, checks in held.items()}


def case_bronze_register_keeps_an_existing_glue_entry_required_even_without_s3_metadata() -> Check:
    """Review round 3, M2. An Iceberg entry for ``ABSENT`` already exists in Glue and points at metadata that is gone from S3. A complete record skips the
    table. It stays required and fails clearly in normal metadata resolution; a real table-not-found response is the control; any other Glue
    failure fails the layer."""
    names = glue_mirror.layer_tables("bronze")
    entry = {
        "Name": ABSENT,
        "Parameters": {"table_type": "ICEBERG", "metadata_location": f"s3://{BUCKET}/lakehouse/bronze/{ABSENT}/metadata/00001-lost.metadata.json"},
        "VersionId": "1",
    }
    existing = FakeGlue()
    existing.tables[("bronze", ABSENT)] = entry
    code, text = register_bronze_command(bronze_bucket("bronze_00000001"), existing)
    absent = FakeGlue()
    absent_code, absent_text = register_bronze_command(bronze_bucket("bronze_00000001"), absent)
    broken = FakeGlue(fail={"get_table": "AccessDeniedException"})
    broken_code, broken_text = register_bronze_command(bronze_bucket("bronze_00000001"), broken)
    return {
        "the_command_asked_glue_about_the_candidate": ("get_table", "bronze", ABSENT) in existing.calls,
        "an_existing_entry_stays_required_and_fails_in_metadata_resolution": code == 1 and f"bronze.{ABSENT}: failed" in text and "no metadata file" in text,
        "the_entry_is_not_changed_and_every_other_table_registers": existing.tables[("bronze", ABSENT)] == entry and len(existing.tables) == len(names),
        "the_command_says_the_record_and_glue_disagree": f"bronze.{ABSENT}: required" in text and "Glue" in text and "left out" not in text,
        "control_with_a_table_not_found_response_leaves_it_out": absent_code == 0
        and f"bronze.{ABSENT}: left out" in absent_text
        and ("bronze", ABSENT) not in absent.tables,
        "a_glue_failure_other_than_not_found_fails_the_layer_and_registers_nothing": broken_code == 1 and not broken.writes() and "Glue" in broken_text,
    }


def case_every_silver_bronze_source_is_registered() -> Check:
    sources = silver_bronze_sources()
    names = set(glue_mirror.layer_tables("bronze"))
    return {
        "silver_reads_bronze_tables": len(sources) > 50,
        "every_silver_bronze_source_is_in_the_registration_list": sources <= names,
        "the_four_outside_the_table_list_are_named": sources - listed_bronze_names() == {"column_map", "file_metadata", "file_preambles", "stored_copies"},
        "the_dictionary_namespace_is_not_in_the_list": not any(name.startswith("bronze_dictionary") for name in names),
        "every_name_is_plain": all(glue_mirror.TABLE_NAME.fullmatch(name) for name in names),
    }


def case_silver_sources_that_the_list_cannot_name_are_refused() -> Check:
    def read(text: str) -> str:
        with tempfile.TemporaryDirectory(prefix="glue_mirror_") as directory:
            path = Path(directory) / "sources.yml"
            path.write_text(text)
            try:
                return ",".join(sorted(glue_mirror.silver_bronze_sources(path)))
            except glue_mirror.MirrorError as error:
                return f"refused: {error}"

    plain = "sources:\n  - name: bronze\n    schema: bronze\n    tables:\n      - name: alpha\n      - name: beta\n"
    return {
        "a_plain_source_lists_its_tables": read(plain) == "alpha,beta",
        "a_table_with_an_identifier_is_refused": read(plain + "      - name: gamma\n        identifier: gamma_physical\n").startswith("refused: "),
        "a_source_in_another_schema_is_refused": read(plain + "  - name: other\n    schema: elsewhere\n    tables:\n      - name: delta\n").startswith(
            "refused: "
        ),
        "a_source_without_a_schema_is_refused": read("sources:\n  - name: bronze\n    tables:\n      - name: alpha\n").startswith("refused: "),
        "a_name_that_is_not_plain_is_refused": read("sources:\n  - name: bronze\n    schema: bronze\n    tables:\n      - name: Bad-Name\n").startswith(
            "refused: "
        ),
    }


class PublishDuringRead(FakeS3):
    """Complete a real publish mirror between the registration's first Glue read and its write: the first metadata read arms it."""

    def __init__(self, glue: FakeGlue) -> None:
        super().__init__()
        self.glue = glue
        self.armed = False
        self.writes_after_publish = 0
        self.publish_parameters: dict[str, str] = {}

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        response = super().get_object(Bucket, Key)
        if self.armed:
            self.armed = False
            self.put(metadata_key(PILOT, 2), metadata_document(PILOT, 20, history=[10]))
            second = f"s3://{BUCKET}/{metadata_key(PILOT, 2)}"
            glue_mirror.mirror(enabled(), "gold", "real", ids([PILOT], 20), FakeSource({PILOT: second}), self.glue, RUN_ID)
            self.publish_parameters = dict(table_of(self.glue)["Parameters"])
            self.writes_after_publish = len(self.glue.writes())
        return response


def held_registration(glue: FakeGlue, table: str, snapshot: str, run: str = glue_mirror.S3_RUN_ID, layer_database: str = "gold") -> None:
    pointer = f"s3://{BUCKET}/{metadata_key(table, 1)}"
    parameters = {"table_type": "ICEBERG", "metadata_location": pointer, "hai_mirror": "true", "hai_snapshot_id": snapshot, "hai_run_id": run}
    glue.tables[(layer_database, table)] = {"Name": table, "Parameters": parameters, "VersionId": "1"}


def case_s3_register_never_replaces_a_publish_that_lands_during_its_reads() -> Check:
    checks: Check = {}
    for label, earlier_s3_registration in (("no_row", False), ("s3_row", True)):
        glue = FakeGlue()
        s3 = PublishDuringRead(glue)
        s3.put(metadata_key(PILOT, 1), metadata_document(PILOT, 10))
        if earlier_s3_registration:
            register(s3, glue, [PILOT])
        s3.armed = True
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = glue_mirror.main(["register", "--source", "s3", "--layer", "gold", "--bucket", BUCKET], glue=glue, s3=s3, config=enabled(), tables=[PILOT])
        after = table_of(glue)["Parameters"]
        checks[f"{label}_publish_pointer_survives"] = (
            after["hai_run_id"] == RUN_ID and after["hai_snapshot_id"] == "20" and after["metadata_location"] == s3.publish_parameters["metadata_location"]
        )
        checks[f"{label}_register_wrote_nothing_after_the_publish"] = len(glue.writes()) == s3.writes_after_publish
        checks[f"{label}_kept_by_name_and_exit_zero"] = code == 0 and f"gold.{PILOT}: kept: registered by publish run {RUN_ID}" in out.getvalue()
    return checks


def case_s3_register_refuses_an_older_or_unrelated_snapshot_and_changes_nothing() -> Check:
    s3 = FakeS3()
    # older: the registration holds 20, the metadata read now ends at 10 and does not know 20
    s3.put(metadata_key("older", 1), metadata_document("older", 10))
    # newer: the metadata knows snapshot 30 (sequence 3) while main is at 10 (sequence 1)
    s3.put(
        metadata_key("newer", 1),
        metadata_document(
            "newer",
            10,
            changes={
                "snapshots": [
                    {"snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000},
                    {"snapshot-id": 30, "sequence-number": 3, "timestamp-ms": 3000, "parent-snapshot-id": 10},
                ]
            },
        ),
    )
    # divergent: the registration holds 15, a sibling of the new main 20 (both children of 10)
    s3.put(
        metadata_key("divergent", 1),
        metadata_document(
            "divergent",
            20,
            changes={
                "snapshots": [
                    {"snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000},
                    {"snapshot-id": 15, "sequence-number": 2, "timestamp-ms": 2000, "parent-snapshot-id": 10},
                    {"snapshot-id": 20, "sequence-number": 3, "timestamp-ms": 3000, "parent-snapshot-id": 10},
                ]
            },
        ),
    )
    s3.put(metadata_key("unreadable", 1), metadata_document("unreadable", 10))
    s3.put(metadata_key("good", 1), metadata_document("good", 10))
    glue = FakeGlue()
    for table, snapshot in (("older", "20"), ("newer", "30"), ("divergent", "15"), ("unreadable", "abc")):
        held_registration(glue, table, snapshot)
    before = {table: json.dumps(glue.tables[("gold", table)], sort_keys=True) for table in ("older", "newer", "divergent", "unreadable")}
    report = register(s3, glue, ["older", "newer", "divergent", "unreadable", "good"])
    outcomes = report["tables"]
    after = {table: json.dumps(glue.tables[("gold", table)], sort_keys=True) for table in before}
    return {
        "nothing_changed_for_the_four": before == after and not [w for w in glue.writes() if w[2] != "good"],
        "older_is_refused_as_not_listed": outcomes["older"].startswith("failed")
        and "not listed" in outcomes["older"]
        and "nothing was changed" in outcomes["older"],
        "newer_is_refused_as_newer": outcomes["newer"].startswith("failed") and "newer" in outcomes["newer"] and "nothing was changed" in outcomes["newer"],
        "divergent_is_refused_as_not_an_ancestor": outcomes["divergent"].startswith("failed") and "not an ancestor" in outcomes["divergent"],
        "an_unreadable_snapshot_id_is_refused": outcomes["unreadable"].startswith("failed") and "nothing was changed" in outcomes["unreadable"],
        "the_other_table_is_still_registered": outcomes["good"] == "created",
        "the_report_is_failed": report["status"] == "failed",
    }


def case_s3_register_identical_writes_nothing_and_an_ancestor_moves_up() -> Check:
    glue, s3 = FakeGlue(), FakeS3()
    s3.put(metadata_key("same", 1), metadata_document("same", 10))
    s3.put(metadata_key("same", 2), metadata_document("same", 10, {"staged": 11}))
    s3.put(metadata_key("published", 1), metadata_document("published", 10))
    s3.put(metadata_key("climb", 1), metadata_document("climb", 20, history=[10]))
    held_registration(glue, "same", "10")
    held_registration(glue, "published", "10", run=RUN_ID)
    held_registration(glue, "climb", "10")
    report = register(s3, glue, ["same", "published", "climb"])
    held = glue.tables[("gold", "climb")]["Parameters"]
    return {
        "identical_snapshot_writes_nothing": report["tables"]["same"] == "unchanged" and ("update_table", "gold", "same") not in glue.calls,
        "identical_snapshot_of_a_publish_is_kept": report["tables"]["published"].startswith("kept") and ("update_table", "gold", "published") not in glue.calls,
        "an_ancestor_registration_moves_up": report["tables"]["climb"] == "updated" and held["hai_snapshot_id"] == "20",
        "the_run_stays_a_registration_run": held["hai_run_id"] == glue_mirror.S3_RUN_ID,
    }


def case_s3_register_refuses_a_parent_that_the_metadata_does_not_list() -> Check:
    s3 = FakeS3()
    # direct: main 20 names parent 10, but the snapshot list holds 20 only
    s3.put(
        metadata_key("direct", 1),
        metadata_document("direct", 20, changes={"snapshots": [{"snapshot-id": 20, "sequence-number": 2, "timestamp-ms": 2000, "parent-snapshot-id": 10}]}),
    )
    # indirect: main 30 names the listed 20, which names the unlisted 10
    s3.put(
        metadata_key("indirect", 1),
        metadata_document(
            "indirect",
            30,
            changes={
                "snapshots": [
                    {"snapshot-id": 20, "sequence-number": 2, "timestamp-ms": 2000, "parent-snapshot-id": 10},
                    {"snapshot-id": 30, "sequence-number": 3, "timestamp-ms": 3000, "parent-snapshot-id": 20},
                ]
            },
        ),
    )
    # listed: the same shape with the held snapshot 10 in the list, which is the ordinary ancestor case
    s3.put(metadata_key("listed", 1), metadata_document("listed", 30, history=[10, 20]))
    glue = FakeGlue()
    for table in ("direct", "indirect", "listed"):
        held_registration(glue, table, "10")
    before = {table: json.dumps(glue.tables[("gold", table)], sort_keys=True) for table in ("direct", "indirect")}
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = glue_mirror.main(
            ["register", "--source", "s3", "--layer", "gold", "--bucket", BUCKET], glue=glue, s3=s3, config=enabled(), tables=["direct", "indirect", "listed"]
        )
    after = {table: json.dumps(glue.tables[("gold", table)], sort_keys=True) for table in before}
    text = out.getvalue()
    return {
        "nothing_changed_for_the_two_unlisted": before == after and not [w for w in glue.writes() if w[2] in before],
        "direct_is_refused_by_name": "gold.direct: failed" in text and "not listed" in text and "nothing was changed" in text,
        "indirect_is_refused_by_name": "gold.indirect: failed" in text and "snapshot 10" in text,
        "a_listed_ancestor_still_moves_up": "gold.listed: updated" in text,
        "the_command_exits_one": code == 1,
    }


def case_dictionary_layer_is_written_only_by_the_bronze_load() -> Check:
    return {
        "is_a_configured_layer": "bronze_dictionary" in glue_mirror.CONFIG_LAYERS,
        "has_no_publish_contract": "bronze_dictionary" not in glue_mirror.LAYER_CONTRACTS and "bronze_dictionary" not in glue_mirror.PUBLISHED_LAYERS,
        "is_not_in_the_register_choices": "bronze_dictionary" not in glue_mirror.MIRRORED_LAYERS,
        "register_refuses_it_by_name": _refuses_the_layer("register"),
        "check_refuses_it_by_name": _refuses_the_layer("check"),
    }


class DictionarySnapshots:
    """The one read the dictionary mirror makes of Spark: the main snapshot of each dictionary table it rebuilt."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    def sql(self, statement: str) -> Any:
        self.statements.append(statement)
        return SimpleNamespace(collect=lambda: [(10,)])


def dictionary_mirror(layer: str, mode: str, glue: FakeGlue) -> tuple[dict[str, Any], list[str]]:
    """One ``mirror_dictionaries`` call of a committed publish of ``layer``, over one rebuilt table and the glossary."""
    names = ["glossary", "int_acs_county_values" if layer == "silver" else PILOT]
    space = f"{layer}_dictionary" + ("" if mode == "real" else "_e2e")
    spark = DictionarySnapshots()
    plan = replace(gold_publish.load_plan(), namespaces={"publish_fixture": f"{layer}_e2e", "real": layer})
    ctx = gold_publish.Context(spark, plan, RUN_ID, mode, Path("/nonexistent"), "", needs_sealed=False)
    source = FakeSource({name: f"s3://{BUCKET}/lakehouse/{space}/{name}/metadata/00001-eeee.metadata.json" for name in names})
    return gold_publish.mirror_dictionaries(ctx, space, names, RUN_ID, source=source, glue=glue, config=enabled()), spark.statements


def case_layer_dictionaries_are_mirrored_in_their_own_databases() -> Check:
    checks: Check = {}
    for layer, table in (("silver", "int_acs_county_values"), ("gold", PILOT)):
        glue = FakeGlue()
        report, statements = dictionary_mirror(layer, "real", glue)
        database = f"{layer}_dictionary"
        checks[f"{layer}_dictionaries_and_glossary_created_in_{database}"] = sorted(glue.writes()) == sorted(
            [("create_table", database, "glossary"), ("create_table", database, table)]
        )
        checks[f"{layer}_dictionaries_reported_ok"] = report.get("status") == "ok"
        checks[f"{layer}_snapshots_read_from_the_dictionary_namespace"] = len(statements) == 2 and all(f".{database}." in text for text in statements)
        checks[f"{layer}_registration_names_the_publish_run"] = glue.tables[(database, table)]["Parameters"]["hai_run_id"] == RUN_ID
    return checks


def case_layer_dictionaries_of_a_test_publish_touch_nothing() -> Check:
    checks: Check = {}
    for layer in ("silver", "gold"):
        glue = FakeGlue()
        report, statements = dictionary_mirror(layer, "publish_fixture", glue)
        checks[f"{layer}_test_dictionaries_skipped"] = report.get("status") == "skipped" and glue.calls == [] and statements == []
    return checks


def case_layer_dictionary_mirror_failure_is_reported_not_raised() -> Check:
    glue = FakeGlue(databases=("gold",))
    report, _ = dictionary_mirror("gold", "real", glue)
    return {"reported_failed_with_the_cause": report.get("status") == "failed" and "gold_dictionary does not exist" in str(report.get("reason"))}


def case_layer_dictionaries_are_written_only_by_their_publish() -> Check:
    document = json.loads(glue_mirror.CONFIG.read_text())["layers"]
    checks: Check = {}
    for layer in ("silver", "gold"):
        name = f"{layer}_dictionary"
        checks[f"{name}_writer_is_the_{layer}_writer"] = document.get(name, {}).get("writer") == layer
        checks[f"{name}_is_a_configured_layer"] = name in glue_mirror.CONFIG_LAYERS
        checks[f"{name}_has_no_publish_contract"] = name not in glue_mirror.LAYER_CONTRACTS and name not in glue_mirror.PUBLISHED_LAYERS
        checks[f"{name}_is_not_in_the_register_choices"] = name not in glue_mirror.MIRRORED_LAYERS
    return checks


def _refuses_the_layer(command: str) -> bool:
    arguments = ["register", "--source", "s3", "--bucket", BUCKET] if command == "register" else ["check"]
    try:
        glue_mirror.main([*arguments, "--layer", "bronze_dictionary"], glue=FakeGlue(), s3=FakeS3(), config=enabled())
    except SystemExit as stop:
        return stop.code == 2
    return False


CASES: dict[str, Callable[[], Check]] = {
    "first_publish_registers": case_first_publish_registers,
    "repeat_is_a_no_op": case_repeat_is_a_no_op,
    "new_commit_moves_the_pointer": case_new_commit_moves_the_pointer,
    "glue_error_is_reported_not_raised": case_glue_error_is_reported_not_raised,
    "missing_database_says_so": case_missing_database_says_so,
    "hook_never_fails_the_publish": case_hook_never_fails_the_publish,
    "hook_repeat_is_a_no_op": case_hook_repeat_is_a_no_op,
    "disabled_touches_nothing": case_disabled_touches_nothing,
    "tracked_config_turns_the_mirror_on": case_tracked_config_turns_the_mirror_on,
    "test_namespace_touches_nothing": case_test_namespace_touches_nothing,
    "bronze_dictionary_qualification_namespace_and_other_layers_touch_nothing": case_bronze_dictionary_qualification_namespace_and_other_layers_touch_nothing,
    "dictionary_layer_is_written_only_by_the_bronze_load": case_dictionary_layer_is_written_only_by_the_bronze_load,
    "layer_dictionaries_are_mirrored_in_their_own_databases": case_layer_dictionaries_are_mirrored_in_their_own_databases,
    "layer_dictionaries_of_a_test_publish_touch_nothing": case_layer_dictionaries_of_a_test_publish_touch_nothing,
    "layer_dictionary_mirror_failure_is_reported_not_raised": case_layer_dictionary_mirror_failure_is_reported_not_raised,
    "layer_dictionaries_are_written_only_by_their_publish": case_layer_dictionaries_are_written_only_by_their_publish,
    "second_gold_table_is_mirrored": case_second_gold_table_is_mirrored,
    "other_layers_touch_nothing": case_other_layers_touch_nothing,
    "silver_layer_is_mirrored": case_silver_layer_is_mirrored,
    "silver_publish_hook_mirrors_silver": case_silver_publish_hook_mirrors_silver,
    "silver_publish_plan_reaches_the_hook": case_silver_publish_plan_reaches_the_hook,
    "features_layer_is_mirrored": case_features_layer_is_mirrored,
    "features_publish_hook_mirrors_features": case_features_publish_hook_mirrors_features,
    "features_publish_plan_reaches_the_hook": case_features_publish_plan_reaches_the_hook,
    "check_accepts_the_features_layer": case_check_accepts_the_features_layer,
    "foreign_table_is_refused": case_foreign_table_is_refused,
    "plain_named_database_keeps_a_table_the_mirror_did_not_write": case_plain_named_database_keeps_a_table_the_mirror_did_not_write,
    "other_pointers_are_refused": case_other_pointers_are_refused,
    "committed_retry_mirrors_the_committed_set": case_committed_retry_mirrors_the_committed_set,
    "superseded_retry_keeps_its_record_and_the_head_keeps_its_registration": case_superseded_retry_keeps_its_record_and_the_head_keeps_its_registration,
    "check_is_bound_to_the_committed_set": case_check_is_bound_to_the_committed_set,
    "missing_committed_snapshot_is_refused": case_missing_committed_snapshot_is_refused,
    "deadline_bounds_a_blocking_read": case_deadline_bounds_a_blocking_read,
    "no_write_is_issued_after_the_deadline": case_no_write_is_issued_after_the_deadline,
    "a_write_past_the_deadline_is_reported_as_possibly_landed": case_a_write_past_the_deadline_is_reported_as_possibly_landed,
    "a_write_is_refused_when_the_deadline_passes_as_it_starts": case_a_write_is_refused_when_the_deadline_passes_as_it_starts,
    "later_tables_are_not_attempted_after_the_deadline": case_later_tables_are_not_attempted_after_the_deadline,
    "hook_deadline_starts_at_entry": case_hook_deadline_starts_at_entry,
    "check_compares_the_run": case_check_compares_the_run,
    "glue_client_has_short_timeouts": case_glue_client_has_short_timeouts,
    "closed_diagnostic_pipe_does_not_escape": case_closed_diagnostic_pipe_does_not_escape,
    "config_scope_is_the_seven_configured_layers": case_config_scope_is_the_seven_configured_layers,
    "reader_access_is_one_role_for_one_user": case_reader_access_is_one_role_for_one_user,
    "check_compares_the_two_pointers": case_check_compares_the_two_pointers,
    "s3_register_creates_each_table_at_its_main_snapshot": case_s3_register_creates_each_table_at_its_main_snapshot,
    "s3_register_picks_the_newest_main_never_a_branch": case_s3_register_picks_the_newest_main_never_a_branch,
    "s3_register_refuses_a_table_it_cannot_resolve": case_s3_register_refuses_a_table_it_cannot_resolve,
    "s3_register_is_idempotent_and_follows_a_new_commit": case_s3_register_is_idempotent_and_follows_a_new_commit,
    "s3_register_keeps_a_registration_a_publish_wrote": case_s3_register_keeps_a_registration_a_publish_wrote,
    "s3_register_dry_run_writes_nothing": case_s3_register_dry_run_writes_nothing,
    "s3_register_obeys_the_switch_and_the_layer_scope": case_s3_register_obeys_the_switch_and_the_layer_scope,
    "s3_register_stays_inside_the_layer_folder": case_s3_register_stays_inside_the_layer_folder,
    "s3_register_obeys_one_deadline": case_s3_register_obeys_one_deadline,
    "s3_register_command_reports_and_exits": case_s3_register_command_reports_and_exits,
    "s3_register_maps_iceberg_types_to_glue_types": case_s3_register_maps_iceberg_types_to_glue_types,
    "bronze_tables_are_the_listed_bronze_tables": case_bronze_tables_are_the_listed_bronze_tables,
    "every_silver_bronze_source_is_registered": case_every_silver_bronze_source_is_registered,
    "silver_sources_that_the_list_cannot_name_are_refused": case_silver_sources_that_the_list_cannot_name_are_refused,
    "s3_register_never_replaces_a_publish_that_lands_during_its_reads": case_s3_register_never_replaces_a_publish_that_lands_during_its_reads,
    "s3_register_refuses_an_older_or_unrelated_snapshot_and_changes_nothing": case_s3_register_refuses_an_older_or_unrelated_snapshot_and_changes_nothing,
    "s3_register_identical_writes_nothing_and_an_ancestor_moves_up": case_s3_register_identical_writes_nothing_and_an_ancestor_moves_up,
    "s3_register_refuses_a_parent_that_the_metadata_does_not_list": case_s3_register_refuses_a_parent_that_the_metadata_does_not_list,
    "s3_register_registers_bronze_in_its_own_database": case_s3_register_registers_bronze_in_its_own_database,
    "register_command_covers_bronze_and_check_refuses_it": case_register_command_covers_bronze_and_check_refuses_it,
    "bronze_register_leaves_out_the_table_the_committed_run_skipped": case_bronze_register_leaves_out_the_table_the_committed_run_skipped,
    "bronze_register_never_leaves_out_a_table_that_has_metadata_or_trusts_a_forged_record": (
        case_bronze_register_never_leaves_out_a_table_that_has_metadata_or_trusts_a_forged_record
    ),
    "bronze_register_never_trusts_a_complete_record_over_the_source_collection": case_bronze_register_never_trusts_a_complete_record_over_the_source_collection,
    "bronze_register_keeps_a_table_required_when_a_correction_superseded_its_source_manifest": (
        case_bronze_register_keeps_a_table_required_when_a_correction_superseded_its_source_manifest
    ),
    "bronze_register_keeps_a_table_required_when_its_source_has_only_version_history": (
        case_bronze_register_keeps_a_table_required_when_its_source_has_only_version_history
    ),
    "the_glue_source_cases_fail_when_the_evidence_is_discarded": case_the_glue_source_cases_fail_when_the_evidence_is_discarded,
    "bronze_register_keeps_an_existing_glue_entry_required_even_without_s3_metadata": (
        case_bronze_register_keeps_an_existing_glue_entry_required_even_without_s3_metadata
    ),
}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="a new folder for cases.json")
    args = parser.parse_args(argv)
    if args.out.exists():
        sys.stderr.write(f"glue mirror E2E: {args.out} exists; give a new folder\n")
        return 1
    results: dict[str, Any] = {}
    for name, case in CASES.items():
        try:
            checks = case()
        except (PublishError, Exception) as error:
            checks = {f"case_ran ({type(error).__name__}: {error})": False}
        results[name] = {"pass": all(checks.values()) and bool(checks), "checks": checks}
        sys.stdout.write(f"{'PASS' if results[name]['pass'] else 'FAIL'} {name}\n")
        for label, ok in checks.items():
            if not ok:
                sys.stdout.write(f"     failed: {label}\n")
    args.out.mkdir(parents=True)
    (args.out / "cases.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    failed = [name for name, item in results.items() if not item["pass"]]
    sys.stdout.write(f"{len(results) - len(failed)} of {len(results)} cases passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
