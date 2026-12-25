"""Publish silver through candidate branches and pin only committed snapshot sets."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration import run_manifest
from scripts.command_flags import Once
from scripts.lakehouse import provenance, silver_carry
from scripts.lakehouse.gold_publish import (
    MERGE_RUN,
    MODES,
    SCHEMA,
    Context,
    Plan,
    backup_name,
    build_store,
    canonical,
    catalog_backup,
    catalog_state,
    commit_publish,
    commit_receipt,
    committed_run,
    dictionaries_after_commit,
    ensure_committed_snapshot,
    ensure_runs_table,
    load_plan,
    main_head,
    mirror_after_commit,
    plan_from,
    publish_candidates,
    published_head,
    published_runs,
    reconcile_candidates,
    restore_receipt,
    runs_view,
    sha256_bytes,
    write_committed_snapshot,
    write_record,
)
from scripts.lakehouse.gold_publish_record import STORED_RUN, PublishError, read_record

CONTRACT = Path(__file__).resolve().parents[2] / "data_contracts/lakehouse/silver_publish.json"
SNAPSHOT_QUERY = "SELECT snapshot_id FROM {table}.snapshots WHERE snapshot_id = {snapshot}"
MAX_SNAPSHOT = 9223372036854775807


def publish_plan(mode: str, plan: Plan | None = None) -> Plan:
    """Return the fixed silver plan with backups scoped to that mode's storage prefix: ``plan`` (the frozen settings of a run manifest), or the contract of
    the code in use (the staged code of an ECS task, the checkout of a catalog report)."""
    plan = plan or load_plan(CONTRACT)
    if mode not in MODES or plan.namespaces != {"publish_fixture": "silver_e2e", "real": "silver"}:
        raise PublishError("the silver publish mode or namespace is invalid")
    return replace(plan, backup_prefix=f"lakehouse/{plan.namespaces[mode]}/catalog_backups/")


def frozen_plan(mode: str, manifest: Path, manifest_sha256: str) -> Plan:
    """The silver plan of the publish settings frozen in the run manifest at ``manifest``, which must be the one the launcher recorded at submit
    (``manifest_sha256``). A local silver publication reads this, never the contract of a checkout."""
    try:
        frozen = run_manifest.read_file(manifest, manifest_sha256)
    except run_manifest.ManifestError as error:
        raise PublishError(f"the run manifest of the silver publication is refused: {error}") from None
    return publish_plan(mode, plan_from(frozen.silver_publish))


def write_once(path: Path, document: Mapping[str, Any]) -> None:
    """Persist immutable metadata, accepting an identical retry and refusing changed bytes or symlinks."""
    raw = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.urandom(8).hex()}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != raw:
                raise PublishError(f"{path.name} already records another immutable input") from None
        descriptor = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        temporary.unlink(missing_ok=True)


def checked_set(ctx: Context, row: Mapping[str, Any]) -> dict[str, int]:
    """Validate a committed set's complete table membership and each snapshot's catalog existence."""
    if row.get("mode") != ctx.mode or not STORED_RUN.fullmatch(str(row.get("run_id", ""))):
        raise PublishError("the committed silver set belongs to another mode or has no run identity")
    snapshots = row.get("snapshot_set")
    if not isinstance(snapshots, dict) or set(snapshots) != set(ctx.plan.tables):
        raise PublishError("the committed silver set does not name exactly the publish contract's tables")
    result = {}
    for name, snapshot in sorted(snapshots.items()):
        if type(snapshot) is not int or not 0 < snapshot <= MAX_SNAPSHOT:
            raise PublishError(f"{name}: the committed silver snapshot ID is invalid")
        rows = ctx.spark.sql(SNAPSHOT_QUERY.format(table=ctx.fq(name), snapshot=snapshot)).collect()
        if len(rows) != 1 or int(rows[0][0]) != snapshot:
            raise PublishError(f"{name}: the committed silver snapshot is absent")
        result[name] = snapshot
    return result


def pin(ctx: Context, path: Path, source_run: str | None = None) -> dict[str, Any]:
    """Pin a selected committed silver set once, preserving that choice on retries after the published head moves."""
    if source_run is not None and not STORED_RUN.fullmatch(source_run):
        raise PublishError("the selected silver run ID is invalid")
    if path.exists() or path.is_symlink():
        if path.is_symlink():
            raise PublishError("the silver pin is a symlink")
        previous, _ = read_record(path)
        if previous.get("run_id") != ctx.run_id or previous.get("mode") != ctx.mode or previous.get("namespace") != ctx.namespace:
            raise PublishError("the silver pin belongs to another run, mode or namespace")
        selected = previous.get("source_run_id")
        if not isinstance(selected, str) or (source_run is not None and selected != source_run):
            raise PublishError("the selected silver run differs from the immutable pin")
        row = next((entry for entry in published_runs(ctx) if entry["run_id"] == selected), None)
        if row is None or checked_set(ctx, row) != previous.get("snapshot_set"):
            raise PublishError("the silver pin no longer matches its committed set")
        return previous
    row = next((entry for entry in published_runs(ctx) if entry["run_id"] == source_run), None) if source_run else published_head(ctx)
    if row is None:
        raise PublishError("no matching committed silver snapshot set exists")
    record = {
        "schema": 1,
        "run_id": ctx.run_id,
        "mode": ctx.mode,
        "namespace": ctx.namespace,
        "source_run_id": row["run_id"],
        "snapshot_set": checked_set(ctx, row),
    }
    write_once(path, record)
    return record


def head(ctx: Context, path: Path) -> dict[str, Any]:
    """Record the newest committed silver set of the mode's namespace (its ``publish_runs`` head) and the contract tables whose main head is not that set's
    snapshot (``silver_carry.moved``), read-only: the pin phase decides the run's shape with it. A namespace without a committed run records a null run ID."""
    row = published_head(ctx)
    record: dict[str, Any] = {"schema": 1, "mode": ctx.mode, "namespace": ctx.namespace, "run_id": None, "snapshot_set": None, "moved": []}
    if row is not None:
        heads = {name: main_head(ctx, name) for name in sorted(ctx.plan.tables)}
        record |= {"run_id": row["run_id"], "snapshot_set": row["snapshot_set"], "moved": silver_carry.moved(row["snapshot_set"], heads)}
    temporary = path.with_name(f".{path.name}.{os.urandom(8).hex()}.tmp")
    temporary.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)
    return {"tables": len(record["snapshot_set"] or {})}


def carry_backup(ctx: Context, carry_sha256: str) -> tuple[dict[str, Any], str]:
    """Back up the catalog state of the namespace under the run's name, read it back and write ``backup.json``, which names the carry record it follows."""
    if ctx.store is None:
        raise PublishError("no backup location is configured")
    data = canonical({"schema": SCHEMA, "run_id": ctx.run_id, "namespace": ctx.namespace, "tables": catalog_state(ctx)})
    name = backup_name(ctx.run_id)
    ctx.store.put(name, data)
    if sha256_bytes(ctx.store.get(name)) != sha256_bytes(data):
        raise PublishError("the backup read back differs from what was written")
    record = {"schema": SCHEMA, "run_id": ctx.run_id, "carry_sha256": carry_sha256, "name": name, "backup_sha256": sha256_bytes(data), "read_back": True}
    return record, write_record(ctx.path("backup.json"), record)


def carry(ctx: Context, path: Path, record_path: Path) -> dict[str, Any]:
    """Commit a carried run under the publish lease: the run row names the source run's set unchanged and writes no snapshot on any silver table.

    The run must be carried (``silver_carry.shape``, derived again from the run folder), and its folder must hold only the paths a carried run
    writes (``silver_carry.CARRIED_PATHS``). Before anything is written, the newest committed row must still be the
    source run with the carried set, and every contract table's main head must be that set's snapshot (``silver_carry.moved``, the test the next run's
    decision uses through ``head``). Then the catalog is backed up, the row is merged (the source row's sealed and export hashes, this run's backup), and the
    recovery snapshot, ``commit.json`` and ``silver_snapshot.json`` are written. A repeat of a committed carry checks its row and restores what is missing.

    After ``commit.json``, in a first commit and in a repeat, the carried run is the run of the newest row, so it runs the two hooks of ``commit_publish``:
    the Glue mirror moves each registration to this run and the data dictionaries are rebuilt and registered under it. Both never raise: a failure is in
    ``mirror.json`` or ``dictionary.json`` and leaves the commit and the exit code as they are, and a repeat of the step retries it."""
    found = silver_carry.shape(path.parent, ctx.run_id, ctx.namespace)
    if not isinstance(found, silver_carry.Carried):
        raise PublishError(f"the run is not carried: {found.reason}")
    stray = silver_carry.stray_paths(path.parent, provenance.tree_digest)
    if stray:
        raise PublishError(silver_carry.refused_paths(stray) + "; the carry step writes nothing")
    try:
        snapshot_set = silver_carry.checked_set(found.snapshot_set, ctx.plan.tables)
    except silver_carry.CarryError as error:
        raise PublishError(str(error)) from None
    carry_sha = sha256_bytes(path.read_bytes())
    source = next((row for row in published_runs(ctx) if row["run_id"] == found.source_run), None)
    if source is None or source["snapshot_set"] != snapshot_set:
        raise PublishError(f"the carried source run {found.source_run} has no committed row with the carried set")
    existing = committed_run(ctx)
    if existing is None:
        newest = published_head(ctx)
        if newest is None or newest["run_id"] != found.source_run:
            newest_run = None if newest is None else newest["run_id"]
            raise PublishError(
                f"the newest committed silver run is {newest_run}, not the carried source {found.source_run}; nothing is committed, the next run decides again"
            )
        moved = silver_carry.moved(snapshot_set, {name: main_head(ctx, name) for name in sorted(ctx.plan.tables)})
        if moved:
            raise PublishError(f"the main head of {moved[:5]} is not the carried snapshot; nothing is committed and the next run builds the whole layer")
        backup, backup_sha = carry_backup(ctx, carry_sha)
        ctx.faults.hit("carry:before_publish_runs")
        ensure_runs_table(ctx)
        row = {
            "run_id": ctx.run_id,
            "mode": ctx.mode,
            "committed_at": datetime.now(UTC).isoformat(),
            "sealed_sha256": source["sealed_sha256"],
            "export_manifest_sha256": source["export_manifest_sha256"],
            "backup_name": backup["name"],
            "backup_sha256": backup["backup_sha256"],
            "snapshot_set": snapshot_set,
            "base_run": None,
        }
        ctx.spark.sql(MERGE_RUN.format(table=ctx.fq(ctx.plan.runs_table), view=runs_view(ctx, row)))
        ctx.faults.hit("carry:after_publish_runs")
        recovery = write_committed_snapshot(ctx, snapshot_set)
    else:
        backup, backup_sha = read_record(ctx.path("backup.json"))
        identity = {
            "mode": ctx.mode,
            "sealed_sha256": source["sealed_sha256"],
            "export_manifest_sha256": source["export_manifest_sha256"],
            "backup_name": backup.get("name"),
            "backup_sha256": backup.get("backup_sha256"),
            "snapshot_set": snapshot_set,
            "base_run": None,
        }
        if backup.get("carry_sha256") != carry_sha or any(existing[key] != value for key, value in identity.items()):
            raise PublishError("this run is committed with another identity or snapshot set than its carry record")
        recovery = ensure_committed_snapshot(ctx, snapshot_set)
    sha = restore_receipt(ctx.path("commit.json"), commit_receipt(ctx, backup_sha, snapshot_set))
    mirror, dictionaries = mirror_after_commit(ctx), dictionaries_after_commit(ctx)
    record_committed(ctx, record_path)
    hooks = {"mirror": mirror["status"], "dictionaries": dictionaries["status"]}
    return {"tables": len(snapshot_set), "record_sha256": sha, "recovery_snapshot": recovery, **hooks}


def record_committed(ctx: Context, path: Path, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Record this producer's committed set after comparing its commit artifact with the catalog; ``extra`` adds fields to the record."""
    record, _ = read_record(ctx.path("commit.json"))
    row = next((entry for entry in published_runs(ctx) if entry["run_id"] == ctx.run_id), None)
    if record.get("run_id") != ctx.run_id or record.get("state") != "committed" or row is None:
        raise PublishError("the silver producer has no committed publication")
    snapshots = checked_set(ctx, row)
    if record.get("snapshot_set") != snapshots:
        raise PublishError("the silver commit artifact differs from its catalog publication")
    output = {"schema": 1, "run_id": ctx.run_id, "mode": ctx.mode, "namespace": ctx.namespace, "snapshot_set": snapshots, **(extra or {})}
    write_once(path, output)
    return output


def main(argv: Sequence[str] | None = None) -> int:
    """Run one silver publish phase or record a verified committed input or output set."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("candidates", "reconcile", "backup", "commit", "pin", "record", "head", "carry"))
    parser.add_argument("--run", required=True)
    parser.add_argument("--mode", action=Once, required=True, choices=MODES)
    parser.add_argument("--sealed-sha256", default="")
    parser.add_argument("--accepted-result-sha256", default="")
    parser.add_argument("--publish-dir", type=Path, default=Path("/workspace/out/publish"))
    parser.add_argument("--record", type=Path, default=Path("/workspace/out/silver_snapshot.json"))
    parser.add_argument("--source-run")
    parser.add_argument("--local-warehouse", type=Path)
    parser.add_argument("--manifest", type=Path, help="the run manifest whose frozen publish settings the plan is (a local run)")
    parser.add_argument("--manifest-sha256", default="", help="the digest of the run manifest that the launcher recorded at submit")
    parser.add_argument("--carry", type=Path, help="carry: the run's silver_carry.json, beside its layer_run.json and pins.json")
    args = parser.parse_args(argv)
    if args.local_warehouse is not None and (args.mode != "publish_fixture" or os.environ.get("POLARIS_URI")):
        parser.error("a local warehouse is allowed only in publish_fixture without a remote catalog")
    try:
        from scripts.lakehouse.session import spark_session

        plan = frozen_plan(args.mode, args.manifest, args.manifest_sha256) if args.manifest is not None else publish_plan(args.mode)
        spark = spark_session(f"silver_{args.step}", args.local_warehouse)
        try:
            publishing = args.step not in ("pin", "record", "head", "carry")
            ctx = Context(
                spark,
                plan,
                args.run,
                args.mode,
                args.publish_dir,
                args.sealed_sha256,
                build_store(plan, args.local_warehouse) if args.step in ("backup", "commit", "carry") else None,
                create_namespace=args.local_warehouse is not None,
                needs_sealed=publishing,
                accepted_result_sha256=args.accepted_result_sha256,
            )
            if args.step == "pin":
                result = pin(ctx, args.record, args.source_run)
            elif args.step == "record":
                result = record_committed(ctx, args.record)
            elif args.step == "head":
                result = head(ctx, args.record)
            elif args.step == "carry":
                if args.carry is None:
                    raise PublishError("the carry step needs the run's silver_carry.json (--carry)")
                result = carry(ctx, args.carry, args.record)
            else:
                result = {"candidates": publish_candidates, "reconcile": reconcile_candidates, "backup": catalog_backup, "commit": commit_publish}[args.step](
                    ctx
                )
            output = {"step": args.step, "tables": len(result.get("snapshot_set", {})) or result.get("tables", 0)}
            if "branches_left" in result:
                output["branches_left"] = result["branches_left"]
            if args.step in ("pin", "record", "head", "carry"):
                output["sha256"] = hashlib.sha256(args.record.read_bytes()).hexdigest()
            sys.stdout.write(json.dumps(output) + "\n")
        finally:
            spark.stop()
    except PublishError as error:
        sys.stderr.write(f"silver publish: {error}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
