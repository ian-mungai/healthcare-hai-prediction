"""Pin the bronze snapshot every table the silver build reads is at before a build, and check after the build that none moved.

Run from the repository root; the catalog script asks the launcher to run it as a ``pin_read`` attempt with the read-only principal:

    .venv/bin/python -m scripts.lakehouse.catalog job pins -- pin --run <run_id>      # write runs/<run_id>/pins.json
    .venv/bin/python -m scripts.lakehouse.catalog job pins -- verify --run <run_id>   # exit 1 when a table moved

The tables to pin are those of the run manifest (``orchestration/run_manifest.py``): ``runs/<run_id>/run_manifest.json``, or the file that ``--manifest`` names
(a layer job passes the manifest of its staged code archive). The writer opens no declaration file of a checkout.

``pins.json`` is a flat JSON object of bronze table to the snapshot ID of its ``main`` branch, written once and
atomically in the run directory. Passing it to the build marker (failure mode 894) is deferred to wave 2 with the
launcher wiring (amendment A28). The job only reads catalog metadata. Failure modes 890 to 894 are in
plans/wave1_20261011/gate/pins_failure_modes.md.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from orchestration import run_manifest
from orchestration.run_manifest import ManifestError
from orchestration.training_contract import RUN_ID as RUN_ID_PATTERN

RUNS = Path("data/analytics/dbt/runs")
RUN_ID = re.compile(RUN_ID_PATTERN)
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,127}")
# The loader tables every silver pin holds beside the dbt sources it declares: silver reads the generation of file_metadata, the counts of stored_copies and the
# periods of file_periods, and two silver tests read the column labels and the preambles of the files (column_map and file_preambles), so the tests read the
# snapshot the run pinned too.
# This is the policy of the code in use; a run's policy is the one its manifest records (read from the pin code of the run's revision).
PINNED_ALWAYS = ("column_map", "file_metadata", "file_periods", "file_preambles", "stored_copies")
# What to do about a loader table that the last bronze load did not make, because it ran before the table was added.
RECOVERY = {"file_periods": ". Run the bronze load of the whole table map, which creates it: scripts.lakehouse.bronze --bootstrap-all"}
# Iceberg's refs metadata table; every name is checked against IDENTIFIER first.
REFS_SQL = "SELECT snapshot_id FROM {catalog}.{namespace}.{table}.refs WHERE name = 'main'"


class PinError(RuntimeError):
    """A table is missing or has no snapshot, a pin exists already or a pins file is malformed."""


declared_sources = run_manifest.declared_sources


def pinned_tables(mapped: set[str], declared: set[str], always: tuple[str, ...] = PINNED_ALWAYS) -> list[str]:
    """The pin's table list: the mapped tables that a silver source declares, and the loader tables that silver reads (``always``, those of the code in use)."""
    return sorted((mapped & declared) | set(always))


def current_snapshots(spark: Any, catalog: str, namespace: str, tables: list[str]) -> dict[str, str]:
    """Each table's main-branch snapshot ID, read from Iceberg's refs metadata table; read-only [891] [893]."""
    # pyspark exists only in the Spark image; it is imported by name so the launcher can import this module's table map without it.
    AnalysisException = importlib.import_module("pyspark.errors").AnalysisException

    snapshots = {}
    for table in tables:
        try:
            if not all(IDENTIFIER.fullmatch(name) for name in (catalog, namespace, table)):
                raise PinError(f"{catalog}.{namespace}.{table} is not a plain identifier")
            rows = spark.sql(REFS_SQL.format(catalog=catalog, namespace=namespace, table=table)).collect()
        except AnalysisException as exc:
            raise PinError(f"bronze table {table} cannot be read: {type(exc).__name__}{RECOVERY.get(table, '')}") from exc
        if len(rows) != 1 or rows[0]["snapshot_id"] is None:
            raise PinError(f"bronze table {table} has no current snapshot{RECOVERY.get(table, '')}")
        snapshots[table] = str(rows[0]["snapshot_id"])
    return snapshots


def write_once(path: Path, snapshots: dict[str, str]) -> str:
    """Publish the pins once and return the SHA-256 of the bytes written; a hard link from the fsynced temporary file fails when pins exist [892] [904]."""
    if path.exists():
        raise PinError(f"{path} exists; a run is pinned once")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{os.urandom(4).hex()}.tmp")
    text = json.dumps(snapshots, indent=2, sort_keys=True) + "\n"
    try:
        with temporary.open("x") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError as exc:
            raise PinError(f"{path} exists; a run is pinned once") from exc
    finally:
        temporary.unlink(missing_ok=True)
    return hashlib.sha256(text.encode()).hexdigest()


def read_pins(path: Path) -> dict[str, str]:
    """A pins file's table-to-snapshot object; anything else is refused [892]."""
    try:
        document = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise PinError(f"{path} is not a readable JSON pins file: {exc}") from exc
    if not isinstance(document, dict) or not document or not all(isinstance(value, str) and value.isdigit() for value in document.values()):
        raise PinError(f"{path} must be a non-empty JSON object of bronze table to snapshot ID")
    return {str(table): value for table, value in document.items()}


def differences(pinned: dict[str, str], current: dict[str, str]) -> list[str]:
    """Each table that moved, appeared or disappeared since the pin [890]."""
    changed = [f"{table}: {pinned[table]} to {current[table]}" for table in sorted(pinned.keys() & current.keys()) if pinned[table] != current[table]]
    changed += [f"{table}: not pinned" for table in sorted(current.keys() - pinned.keys())]
    changed += [f"{table}: no longer present" for table in sorted(pinned.keys() - current.keys())]
    return changed


def run_path(run_id: str) -> Path:
    """The run's pins file in its run directory."""
    if not RUN_ID.fullmatch(run_id):
        raise PinError(f"run ID {run_id!r} is not of the form <name>_<8 hex>[_<attempt>], for example silver_0a1b2c3d")
    return RUNS / run_id / "pins.json"


def manifest_tables(path: Path) -> tuple[list[str], str]:
    """The pin's table list and the digest of the manifest it comes from: the run manifest at ``path``, the only input that names the tables."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        raise PinError(str(run_manifest.missing(str(path)))) from None
    except OSError as exc:
        raise PinError(f"{path} cannot be read: {type(exc).__name__}") from exc
    try:
        tables = list(run_manifest.parse(data).pin_tables)
    except ManifestError as exc:
        raise PinError(f"{path}: {exc}") from exc
    return tables, run_manifest.digest(data)


def main(argv: list[str] | None = None) -> int:
    """Pin or verify for one run; prints counts and table names only."""
    # Imported by name: session.py needs pyspark, which exists only in the Spark image.
    session = importlib.import_module("scripts.lakehouse.session")

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("pin", "verify"))
    parser.add_argument("--run", required=True)
    parser.add_argument("--manifest", type=Path, help="the run manifest (default: run_manifest.json in the run folder)")
    args = parser.parse_args(argv)
    try:
        path = run_path(args.run)
        tables, manifest_sha256 = manifest_tables(args.manifest or path.with_name(run_manifest.MANIFEST_NAME))
        spark = session.spark_session("bronze-pins", memory=session.job_memory())
        try:
            current = current_snapshots(spark, session.CATALOG, "bronze", tables)
        finally:
            spark.stop()
        if args.command == "pin":
            digest = write_once(path, current)
            sys.stdout.write(json.dumps({"pinned": len(current), "path": str(path), "sha256": digest, "manifest_sha256": manifest_sha256}) + "\n")
            return 0
        changed = differences(read_pins(path), current)
        sys.stdout.write(json.dumps({"tables": len(current), "changed": changed}) + "\n")
        return 1 if changed else 0
    except PinError as error:
        sys.stderr.write(f"pins: {error}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
