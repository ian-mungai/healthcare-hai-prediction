"""Gold maintenance: snapshot expiry and orphan-file removal that keep every protected snapshot set.

Two protection sources exist, and the caller names one (``--protection``):

- ``registry`` (local runs, the default): the launcher registry's fenced protected file described below.
- ``chain`` (the last container of the AWS gold job): no reader record at all. The AWS DAGs run as one chain, and the features job pins only the gold run
  its chain has just published, which is the newest committed set (``scripts/features/features_input.py``, ``--newest-only``). The newest ``retain_sets``
  sets are always kept, so the chain rule protects every set a reader of the chain can name. The source is bound to this run and holds no fence attempt; it is
  not a missing file, and a protected file beside it is refused. It holds no reader registration or reservation: a reader registered on an older set
  loses it once ``retain_sets`` newer sets exist and its snapshots pass the cutoff (owner rule). What it holds instead is the list of gold runs behind
  trained models, ``config/lakehouse/gold_model_runs.json`` (``load_model_runs``: ``{"schema": 1, "runs": [{"run_id": ..., "model": ...}]}``, the run
  being the ``gold_run_id`` tag of the model's MLflow run). Each listed run is kept exactly as a registered set is kept, so a model can be rebuilt
  from the gold snapshots it was trained on. It differs from a reader registration in its source and its life: a committed file the owner edits, not
  the launcher registry, so it needs no fence and no reservation, and a run stays kept until the owner removes it from the file. A listed run that is
  not a committed set stops maintenance before any expiry; a listed run that an earlier maintenance already expired is reported as
  ``model_runs_expired`` in the record and on standard error. To keep any other
  older set, tag each table's snapshot of that set (``ALTER TABLE ... CREATE TAG ... AS OF VERSION ...``); maintenance keeps every tag head.

In registry mode, a reader that wants a published set takes a reservation first, then reads the newest ``publish_runs`` row, then pins the set (a
registration). Maintenance never expires a snapshot of a set that a reservation or a registration names.

The launcher registry owns the protection and the fence around it. At the admission of a maintenance job it writes the protected file this module reads
and, in the same registry transaction, takes the maintenance fence; the fence refuses every new reservation and registration until the attempt of the job
has ended. The file therefore stays true for the whole run, up to and including the expiry call:

    {"schema": 1,
     "fence": {"run_id": "<this maintenance run>", "attempt_id": "<the attempt that holds the fence>", "taken_at": "<UTC time>"},
     "items": [
        {"kind": "registration", "id": "<reader>", "run_id": "<a committed run ID>"},
        {"kind": "pending", "id": "<reader>", "since": "<UTC time the reservation was taken>"}
     ]}

The module accepts no other shape: a missing or unknown field, a fence of another run, an absent file or a file that changes while the job runs stops it
before any expiry. A registration names a committed run. A pending reservation does not name a set yet, so it protects the set that was the newest at the
time it was taken (less a margin for clock difference) and every set committed after.

Beyond the protected sets maintenance always keeps: the newest ``retain_sets`` committed sets (the newest is the published head), every branch and tag head of
a table (a candidate in flight is a branch) and every snapshot newer than the expiry cutoff. Orphan removal never uses a cutoff newer than one day (a file
of a running write is unreferenced until it commits). The gold publish lease keeps a publish and maintenance apart only when maintenance runs through the
layer driver (the maintain phase of ``scripts.lakehouse.layer_run`` holds it); the pipeline's maintenance step (``orchestration.pipeline_render``) runs
this module directly, without the lease.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.lakehouse.gold_publish import MODES, REPO_ROOT, Context, Plan, ident, load_plan, published_runs, table_exists, table_refs, write_record
from scripts.lakehouse.gold_publish_record import READER_NAME, RUN_ID, STORED_RUN, PublishError

SCHEMA = 1
TOP_KEYS = frozenset({"schema", "fence", "items"})
FENCE_KEYS = frozenset({"run_id", "attempt_id", "taken_at"})
ITEM_KEYS = {"registration": frozenset({"kind", "id", "run_id"}), "pending": frozenset({"kind", "id", "since"})}
ATTEMPT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
MODEL_RUNS_FILE = REPO_ROOT / "config/lakehouse/gold_model_runs.json"
MODEL_RUN_KEYS = frozenset({"run_id", "model"})
MARGIN_SECONDS = 60
MIN_ORPHAN_AGE = timedelta(days=1)
LIST_SNAPSHOTS = "SELECT snapshot_id, committed_at FROM {table}.snapshots ORDER BY committed_at"
EXPIRE = "CALL {catalog}.system.expire_snapshots(table => '{namespace}.{name}', older_than => TIMESTAMP '1970-01-01 00:00:00', snapshot_ids => ARRAY({ids}))"
ORPHANS = "CALL {catalog}.system.remove_orphan_files(table => '{namespace}.{name}', older_than => TIMESTAMP '{older_than}', prefix_listing => true)"


@dataclass(frozen=True)
class Item:
    """One reader reservation or registration from the launcher registry."""

    kind: str
    id: str
    run_id: str | None = None
    since: datetime | None = None


PROTECTIONS = ("registry", "chain")


@dataclass(frozen=True)
class Protected:
    """The registry's protected file: the items and the fence (the maintenance run and the attempt that holds it) they were written under.

    ``rule`` names the source: ``registry`` for the file, ``chain`` for the AWS chain (``chain_protection``), whose
    items are the model runs of ``load_model_runs`` and never a reader registration or reservation."""

    items: tuple[Item, ...] = ()
    fence_run: str | None = None
    fence_attempt: str | None = None
    rule: str = "registry"


@dataclass
class Hooks:
    """A case's way to act between the plan and the expiry, as a second process would."""

    after_plan: Callable[[], None] | None = None
    log: list[str] = field(default_factory=list)


def parse_time(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def timestamp(value: Any, what: str) -> datetime:
    """A UTC time from a protected-file field, or a refusal."""
    if not isinstance(value, str):
        raise PublishError(f"the protected file's {what} is not a time")
    try:
        return parse_time(value)
    except ValueError as error:
        raise PublishError(f"the protected file's {what} is not a time") from error


def load_protected(path: Path | None) -> Protected:
    """The registry's protected file. No file, an unreadable file and any shape but the one in the module docstring refuse the run."""
    if path is None:
        raise PublishError("no protected file is named: maintenance runs only under the registry's fence")
    try:
        document = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise PublishError(f"the protected file {path.name} cannot be read") from error
    if not isinstance(document, dict) or set(document) != TOP_KEYS:
        raise PublishError(f"the protected file {path.name} does not have exactly the fields {sorted(TOP_KEYS)}")
    if document["schema"] != SCHEMA:
        raise PublishError(f"the protected file {path.name} has another schema")
    fence = document["fence"]
    if not isinstance(fence, dict) or set(fence) != FENCE_KEYS:
        raise PublishError(f"the protected file {path.name} has no complete fence")
    if not isinstance(fence["run_id"], str) or not RUN_ID.fullmatch(fence["run_id"]) or not ATTEMPT_ID.fullmatch(str(fence["attempt_id"])):
        raise PublishError(f"the protected file {path.name} has a fence with a bad run or attempt")
    timestamp(fence["taken_at"], "fence time")
    if not isinstance(document["items"], list):
        raise PublishError(f"the protected file {path.name} holds no list of items")
    items = []
    for raw in document["items"]:
        keys = ITEM_KEYS.get(str(raw.get("kind"))) if isinstance(raw, dict) else None
        if keys is None or set(raw) != keys or not isinstance(raw["id"], str) or not READER_NAME.fullmatch(raw["id"]):
            raise PublishError(
                "the protected file holds an item that is neither a registration of a run nor a pending reservation, or has a field it does not define"
            )
        if raw["kind"] == "registration":
            if not isinstance(raw["run_id"], str) or not STORED_RUN.fullmatch(raw["run_id"]):
                raise PublishError("the protected file holds a registration that names no run")
            items.append(Item("registration", raw["id"], run_id=raw["run_id"]))
        else:
            items.append(Item("pending", raw["id"], since=timestamp(raw["since"], "reservation time")))
    return Protected(tuple(items), str(fence["run_id"]), str(fence["attempt_id"]))


def load_model_runs(path: Path = MODEL_RUNS_FILE) -> tuple[Item, ...]:
    """The gold runs behind trained models, each as the registration of its model. A missing file, a field the file does not define, a run that is not a
    stored run ID and a run listed twice refuse the run, so a typo never reads as an empty list."""
    try:
        document = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise PublishError(f"the model runs file {path.name} cannot be read") from error
    if not isinstance(document, dict) or set(document) != {"schema", "runs"} or document["schema"] != SCHEMA or not isinstance(document["runs"], list):
        raise PublishError(f"the model runs file {path.name} is not a schema {SCHEMA} document with exactly the fields schema and runs")
    items: list[Item] = []
    for raw in document["runs"]:
        if not isinstance(raw, dict) or set(raw) != MODEL_RUN_KEYS or not isinstance(raw["model"], str) or not raw["model"].strip():
            raise PublishError(f"the model runs file {path.name} holds an entry that is not a run and its model")
        if not isinstance(raw["run_id"], str) or not STORED_RUN.fullmatch(raw["run_id"]):
            raise PublishError(f"the model runs file {path.name} holds a run that is not a stored run ID")
        if any(item.run_id == raw["run_id"] for item in items):
            raise PublishError(f"the model runs file {path.name} lists a run twice")
        items.append(Item("registration", f"model {raw['model'].strip()}", run_id=raw["run_id"]))
    return tuple(items)


def chain_protection(run_id: str, model_runs: Sequence[Item] = ()) -> Callable[[], Protected]:
    """The source of the AWS chain: the gold runs behind trained models (``load_model_runs``) and no reader item, bound to the maintenance run ``run_id`` (the
    gold run whose job runs it)."""
    if not RUN_ID.fullmatch(run_id):
        raise PublishError("the chain protection needs the gold run ID of its job")
    return lambda: Protected(tuple(model_runs), run_id, None, "chain")


def kept_runs(runs: Sequence[Mapping[str, Any]], protected: Protected, retain_sets: int) -> set[str]:
    """The run IDs whose snapshot sets must stay: the newest sets, every registered set and the sets a pending reservation may read."""
    known = [str(run["run_id"]) for run in runs]
    keep = set(known[-retain_sets:]) if retain_sets > 0 else set(known[-1:])
    for item in protected.items:
        if item.kind == "registration":
            if item.run_id not in known:
                raise PublishError(f"registration {item.id} names run {item.run_id}, which is not a committed set: maintenance stops")
            keep.add(str(item.run_id))
        elif item.since is not None:
            floor = item.since - timedelta(seconds=MARGIN_SECONDS)
            at_or_before = [index for index, run in enumerate(runs) if parse_time(str(run["committed_at"])) <= floor]
            start = at_or_before[-1] if at_or_before else 0
            keep |= set(known[start:])
    return keep


def protected_snapshots(plan: Plan, runs: Sequence[Mapping[str, Any]], protected: Protected, refs: Mapping[str, Mapping[str, int]]) -> dict[str, set[int]]:
    """For each table the snapshot IDs maintenance must not expire."""
    keep = kept_runs(runs, protected, plan.retain_sets)
    result: dict[str, set[int]] = {name: set(heads.values()) for name, heads in refs.items()}
    for run in runs:
        if str(run["run_id"]) in keep:
            for table, snapshot in dict(run["snapshot_set"]).items():
                result.setdefault(str(table), set()).add(int(snapshot))
    return result


def gather_refs(ctx: Context) -> dict[str, dict[str, int]]:
    return {name: table_refs(ctx, name) for name in [*ctx.plan.tables, ctx.plan.runs_table] if table_exists(ctx, name)}


def model_runs_expired(ctx: Context, runs: Sequence[Mapping[str, Any]], protected: Protected) -> list[str]:
    """The gold runs behind trained models (the chain's registrations) that have lost a snapshot already: a run listed after an earlier maintenance expired it
    cannot be kept, and the record says so."""
    if protected.rule != "chain":
        return []
    live: dict[str, set[int]] = {}
    lost: list[str] = []
    for item in protected.items:
        run = next((run for run in runs if run["run_id"] == item.run_id), None)
        if run is None:
            continue
        for table, snapshot in dict(run["snapshot_set"]).items():
            if table not in live:
                live[table] = {int(row[0]) for row in ctx.sql(LIST_SNAPSHOTS, table=ctx.fq(table)).collect()}
            if int(snapshot) not in live[table] and str(item.run_id) not in lost:
                lost.append(str(item.run_id))
    return lost


def candidates_to_expire(ctx: Context, name: str, cutoff: datetime, keep: set[int]) -> list[int]:
    rows = ctx.sql(LIST_SNAPSHOTS, table=ctx.fq(name)).collect()
    return [int(row[0]) for row in rows if row[1].astimezone(UTC) < cutoff and int(row[0]) not in keep]


def utc_now() -> datetime:
    return datetime.now(UTC)


def stamp(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def timing_line(text: str) -> None:
    """Write one timing line to standard error. The lines are evidence only: a write that fails (a closed pipe, a closed stream) is dropped."""
    with contextlib.suppress(OSError, ValueError):
        sys.stderr.write(text)


def timed(
    timing: list[dict[str, Any]], clock: Callable[[], datetime], step: str, table: str, action: Callable[[], Any], count: Callable[[Any], int] = len
) -> Any:
    """Run ``action``, write a start line and an end line to standard error and add the entry to ``timing``: step, table, start, end, seconds, what it did
    (``count`` of the result) and whether it finished. The next live run shows from these which step costs the time. A failure is logged and re-raised.
    Neither line can stop the step or replace its error (see ``timing_line``)."""
    started = clock()
    timing_line(f"gold maintenance: {step} {table} start {stamp(started)}\n")
    done, found = False, 0
    try:
        outcome = action()
        found, done = count(outcome), True
        return outcome
    finally:
        ended = clock()
        seconds = (ended - started).total_seconds()
        timing.append(
            {"step": step, "table": table, "started_at": stamp(started), "ended_at": stamp(ended), "seconds": seconds, "count": found, "finished": done}
        )
        timing_line(f"gold maintenance: {step} {table} end {stamp(ended)} ({seconds:.1f} s, {found} {'done' if done else 'failed'})\n")


def maintain(
    ctx: Context,
    source: Callable[[], Protected],
    now: datetime | None = None,
    hooks: Hooks | None = None,
    orphan_now: datetime | None = None,
    clock: Callable[[], datetime] = utc_now,
) -> dict[str, Any]:
    """Expire unprotected snapshots older than the plan's cutoff, then remove orphan files older than the orphan cutoff.

    ``source`` returns the registry's protected file; it must be bound to this maintenance run. The file is read before the plan and again before each table's
    expiry: the fence promises it does not change, so a difference stops the run before that table's expiry. Returns counts per table. ``now`` and
    ``orphan_now`` are the clocks of the two cutoffs; only the end-to-end cases set them apart (a case moves the expiry clock forward to make fresh snapshots
    old, and the orphan clock stays real because Iceberg refuses a cutoff newer than 24 hours). ``clock`` times the steps (see ``timed``): the plan, each
    table's recheck and expiry, and each table's orphan removal. They change nothing that is expired or removed.
    """
    moment = now or datetime.now(UTC)
    hooks = hooks or Hooks()
    cutoff = moment - timedelta(days=ctx.plan.expire_after_days)
    orphan_cutoff = (orphan_now or moment) - timedelta(days=ctx.plan.orphan_after_days)
    if orphan_cutoff > datetime.now(UTC) - MIN_ORPHAN_AGE:
        raise PublishError("the orphan-file cutoff is newer than one day")
    protected = source()
    if protected.fence_run != ctx.run_id:
        raise PublishError("the protected file is not bound to this maintenance run: maintenance stops")
    timing: list[dict[str, Any]] = []
    planned: dict[str, list[int]] = {}

    def plan() -> tuple[list[dict[str, Any]], dict[str, dict[str, int]]]:
        found_runs, found_refs = published_runs(ctx), gather_refs(ctx)
        first = protected_snapshots(ctx.plan, found_runs, protected, found_refs)
        for name in found_refs:
            planned[name] = candidates_to_expire(ctx, name, cutoff, first.get(name, set()))
        return found_runs, found_refs

    runs, refs = timed(timing, clock, "plan", "all", plan, count=lambda found: len(found[1]))
    if hooks.after_plan is not None:
        hooks.log.append("after_plan")
        hooks.after_plan()
    lost = model_runs_expired(ctx, runs, protected)
    if lost:
        sys.stderr.write(f"gold maintenance: the snapshots of model runs {lost} were expired before they were listed\n")
    expired: dict[str, int] = {}
    for name in refs:

        def recheck(name: str = name) -> set[int]:
            if source() != protected:
                raise PublishError("the protected file changed while maintenance runs: the fence was not held, maintenance stops before this expiry")
            return protected_snapshots(ctx.plan, published_runs(ctx), protected, gather_refs(ctx)).get(name, set())

        keep = timed(timing, clock, "recheck", name, recheck, count=len)
        doomed = sorted(set(planned[name]) - keep)

        def expire(doomed: list[int] = doomed, name: str = name) -> list[int]:
            if doomed:
                ctx.sql(EXPIRE, name=ident(name), ids=", ".join(str(int(snapshot)) for snapshot in doomed))
            return doomed

        expired[name] = len(timed(timing, clock, "expire", name, expire))
    orphans: dict[str, int] = {}
    for name in refs:

        def remove(name: str = name) -> list[Any]:
            return list(ctx.sql(ORPHANS, name=ident(name), older_than=orphan_cutoff.strftime("%Y-%m-%d %H:%M:%S")).collect())

        orphans[name] = len(timed(timing, clock, "orphans", name, remove))
    seconds: dict[str, float] = {}
    for entry in timing:
        seconds[entry["step"]] = seconds.get(entry["step"], 0.0) + entry["seconds"]
    return {
        "step": "maintenance",
        "run_id": ctx.run_id,
        "protection": protected.rule,
        "fence_attempt": protected.fence_attempt,
        "expired": expired,
        "model_runs_expired": lost,
        "orphans_removed": orphans,
        "kept_runs": sorted(kept_runs(published_runs(ctx), protected, ctx.plan.retain_sets)),
        "timing": timing,
        "timing_seconds": seconds,
    }


def main(argv: Sequence[str] | None = None) -> int:
    """The maintenance job: ``--run`` names this maintenance run. ``--protection registry`` needs ``--protected``, the registry's fenced file;
    ``--protection chain`` (the AWS gold job) takes none."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run", required=True)
    parser.add_argument("--mode", action=Once, required=True, choices=MODES)
    parser.add_argument("--protection", action=Once, default="registry", choices=PROTECTIONS)
    parser.add_argument("--protected", help="registry: the registry's fenced protected file")
    parser.add_argument("--publish-dir", default="/workspace/out/publish")
    parser.add_argument("--local-warehouse", type=Path)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    if args.protection == "registry" and not args.protected:
        parser.error("the registry protection needs --protected: maintenance runs only under the registry's fence")
    if args.protection == "chain" and args.protected:
        parser.error("the chain protection reads no protected file; --protected is refused")
    plan = load_plan()
    try:
        from scripts.lakehouse.session import spark_session

        if args.local_warehouse is not None and (args.mode != "publish_fixture" or os.environ.get("POLARIS_URI")):
            raise PublishError("a local catalog requires an isolated publish_fixture run")
        spark = spark_session("gold_maintenance", warehouse=args.local_warehouse)
        try:
            ctx = Context(spark, plan, args.run, args.mode, Path(args.publish_dir), "", needs_sealed=False)
            source = chain_protection(args.run, load_model_runs()) if args.protection == "chain" else (lambda: load_protected(Path(args.protected)))
            result = maintain(ctx, source)
            write_record(ctx.path(f"maintenance_{args.run}.json"), result)
            sys.stdout.write(json.dumps(result) + "\n")
        finally:
            spark.stop()
    except PublishError as error:
        sys.stderr.write(f"gold maintenance: {error}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
