"""One-time development step: add the files whose publisher retired their address to the bootstrap queue, each as an asset of its own release of this repository
(owner, Dec 30 2026).

Each entry of ``FILES`` becomes one ``approved_manual`` unit of the mode ``release_file`` and one specification. The unit's address is the release download
address of the file, so the release tag has one place: ``FILES``. The specification binds the file by its SHA-256, says in the receipt text who published the
file, where and when it was first retrieved and when the address ended, and names the retired unit whose stored capture a set may hold already
(``first_capture``: its snapshot ID and unit key). A set that holds that capture keeps it and never asks for the release.

A second run gives the same bytes. The step makes no request and rebinds the queue lock and the hosts file's queue digest (the host list stays as approved).
Run ``build_seed_manifest``, ``build_release_manifest``, ``scripts.ingestion.registry golden`` and ``lock`` and ``check_baseline_run --write-lock`` after
it::

    python -m scripts.acquisition.add_release_files
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, NamedTuple

from scripts.acquisition.capture_mode import unit_key_of
from scripts.acquisition.manual_content import RELEASE_FILE
from scripts.acquisition.redownload_route import queue_hosts
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.transport import RELEASE_DOWNLOAD_PREFIX, hosts_digest
from scripts.ingestion.scope import write_atomically

ROOT = Path("config/acquisition/baseline_run")
KEY = "release_files"
# The queue's record of the units that left it, each with its whole entry, its place and the reason.
RETIRED = "retired_units"
ROUTE = "project_release"
RULE = "add one release file unit for each file that the project keeps after its publisher retired the address, after the last unit (owner, Dec 30 2026)"


class ReleaseFile(NamedTuple):
    """One file: its release, its bytes, the retired unit that captured it from the publisher and what its receipt says about it."""

    tag: str
    name: str
    size: int
    sha256: str
    source_id: str
    first_snapshot: str
    first_retrieved: str
    publisher: str
    label: str
    content: str
    first_address: str
    ended: str
    period: tuple[str, str, str]


FILES = (
    ReleaseFile(
        tag="seed-hhs-hospital-capacity-20261230",
        name="rows.csv",
        size=481_497_539,
        sha256="b3ef37e7e8d9888ff241caab83ec43be7e26be3c592a5a4e120acbf541edea7f",
        source_id="HHS",
        first_snapshot="HHS__20260924T183908Z__75a81524d9344b1f9b93d4d9cf3fe5a5",
        first_retrieved="Sep 24 2026",
        publisher="U.S. Department of Health and Human Services",
        label="COVID-19 Reported Patient Impact and Hospital Capacity by Facility (dataset anag-cw7u)",
        content="The complete weekly hospital capacity file: 1,045,406 data rows and 128 columns.",
        first_address="https://healthdata.gov/api/views/anag-cw7u/rows.csv?accessType=DOWNLOAD",
        ended="Dec 10 2026",
        period=("Collection weeks that start on 2019-12-29 to 2024-04-21", "2019-12-29", "2024-04-21"),
    ),
)


def encode(queue: dict[str, Any]) -> bytes:
    """The bytes of a tracked queue or capture specification: sorted keys, one-space indent, trailing newline."""
    return (json.dumps(queue, indent=1, sort_keys=True) + "\n").encode()


def budgets_with(budgets: dict[str, Any], units: list[dict[str, Any]]) -> dict[str, Any]:
    """The budgets plus UNITS: their count, pages, bytes, route counts and primary attempts (the attempts per unit the budgets already hold)."""
    result = dict(budgets)
    attempts = budgets.get("max_primary_attempts")
    per_unit, rest = divmod(attempts, budgets["acquisition_units"]) if attempts is not None else (0, 0)
    if rest:
        raise ValueError("The attempt budget is not a whole multiple of the unit count")
    routes = dict(result["units_by_route"])
    for unit in units:
        result["acquisition_units"] += 1
        result["pages_recorded"] += unit["pages"]
        result["recorded_bytes"] += unit["bytes"]
        routes[unit["route"]] = routes.get(unit["route"], 0) + 1
    if attempts is not None:
        result["max_primary_attempts"] += per_unit * len(units)
    result["units_by_route"] = dict(sorted(routes.items()))
    return result


def budgets_without(budgets: dict[str, Any], units: list[dict[str, Any]]) -> dict[str, Any]:
    """The budgets less UNITS: their count, pages, bytes, route counts and primary attempts. Other budgets stay as approved."""
    result = dict(budgets)
    attempts = budgets.get("max_primary_attempts")
    per_unit, rest = divmod(attempts, budgets["acquisition_units"]) if attempts is not None else (0, 0)
    if rest:
        raise ValueError("The attempt budget is not a whole multiple of the unit count")
    for unit in units:
        result["acquisition_units"] -= 1
        result["pages_recorded"] -= unit["pages"]
        result["recorded_bytes"] -= unit["bytes"]
        if attempts is not None:
            result["max_primary_attempts"] -= per_unit
        result["units_by_route"] = {route: count - (route == unit["route"]) for route, count in result["units_by_route"].items()}
    if units:
        result["units_by_route"] = {route: count for route, count in result["units_by_route"].items() if count}
    return result


def queue_lock(queue: bytes) -> bytes:
    """Return the lock bytes for a queue: its digest and entry count."""
    return encoded_json({"queue_sha256": hashlib.sha256(queue).hexdigest(), "entries": len(json.loads(queue)["queue"])})


def rewrite_hosts(approved: dict[str, Any], queue: bytes) -> bytes:
    """Return the hosts file for the queue. The host list stays as approved, so the approval still matches its digest."""
    hosts = approved["hosts"]
    if approved["hosts_sha256"] != hosts_digest(hosts):
        raise ValueError("The approved hosts file differs from its digest")
    missing = sorted(queue_hosts(json.loads(queue)) - set(hosts))
    if missing:
        raise ValueError(f"The approved list lacks hosts the queue needs: {', '.join(missing)}")
    return encoded_json({"hosts": hosts, "hosts_sha256": approved["hosts_sha256"], "queue_sha256": hashlib.sha256(queue).hexdigest()})


def unit_of(file: ReleaseFile) -> dict[str, Any]:
    """The queue unit of a file. Its snapshot ID has the time of the first capture and the first 32 characters of the file's SHA-256."""
    return {
        "bytes": file.size,
        "disposition": "approved_manual",
        "flags": [],
        "mode": RELEASE_FILE,
        "pages": 1,
        "route": ROUTE,
        "snapshot_id": "__".join([*file.first_snapshot.split("__")[:2], file.sha256[:32]]),
        "source_id": file.source_id,
        "url": f"{RELEASE_DOWNLOAD_PREFIX}{file.tag}/{file.name}",
    }


def spec_of(file: ReleaseFile, first: dict[str, Any]) -> dict[str, Any]:
    """The specification of a file whose retired unit is FIRST."""
    label, start, end = file.period
    return {
        "expected_format": Path(file.name).suffix.removeprefix("."),
        "first_capture": {"snapshot_id": file.first_snapshot, "unit_sha256": unit_key_of(first, {"mode": first["mode"]})},
        "mode": RELEASE_FILE,
        "receipt_template": {
            "expected_sha256": file.sha256,
            "export_selections": {},
            "governance": {
                "access_class": "public",
                "contains_phi": False,
                "contains_pii": False,
                "credential_reference": None,
                "credentials_required": False,
                "license_or_terms_url": "https://www.usa.gov/government-works",
                "use_restrictions": ["U.S. government work. Name the first publisher as the source and keep its suppressed values as they are."],
            },
            "measurement_periods": [
                {
                    "label": label,
                    "start_date": start,
                    "end_date": end,
                    "period_type": "multi_year",
                    "source_basis": "field_observed",
                    "target_alignment": "unknown",
                }
            ],
            "publisher": file.publisher,
            "release": {
                "advertised_history": None,
                "dataset_version": None,
                "observed_history": f"The publisher ended the address on {file.ended}, so the file has no later version there.",
                "publisher_release_label": file.label,
                "publisher_updated_at": None,
                "release_date": None,
                "revision_status": "unknown",
            },
            "role": "data",
            "scope": (
                f"{file.content} This capture retrieved the file from the project's own release at {unit_of(file)['url']}, not from the publisher. "
                f"The {file.publisher} first published it at {file.first_address}. The project first retrieved it there on {file.first_retrieved}. "
                f"The publisher ended that address on {file.ended}. The file is unchanged."
            ),
            "source_id": file.source_id,
        },
        "source_id": file.source_id,
        "stored_data_files": [file.name],
    }


def add(queue_bytes: bytes, specs_bytes: bytes, files: tuple[ReleaseFile, ...] = FILES) -> tuple[bytes, bytes]:
    """The queue and the capture specification with exactly one unit and specification for each of FILES. Units of an earlier run are replaced."""
    queue, specs = json.loads(queue_bytes), json.loads(specs_bytes)
    old = [unit for unit in queue["queue"] if unit["mode"] == RELEASE_FILE]
    for unit in old:
        specs["specs"].pop(unit["snapshot_id"], None)
    retired = {item["unit"]["snapshot_id"]: item["unit"] for item in queue["derived_from"].get(RETIRED, {}).get("units", [])}
    missing = [file.first_snapshot for file in files if file.first_snapshot not in retired]
    if missing:
        raise ValueError(f"The queue does not record {missing[0]} as a retired unit")
    units = [unit_of(file) for file in files]
    kept = [unit for unit in queue["queue"] if unit["mode"] != RELEASE_FILE]
    if len({unit["snapshot_id"] for unit in [*kept, *units]}) != len(kept) + len(units):
        raise ValueError("A release file repeats a snapshot ID")
    specs["specs"] |= {unit["snapshot_id"]: spec_of(file, retired[file.first_snapshot]) for unit, file in zip(units, files, strict=True)}
    queue["queue"] = [*kept, *units]
    queue["budgets"] = budgets_with(budgets_without(queue["budgets"], old), units)
    queue["entries"] = len(queue["queue"])
    queue["dispositions"] = dict(sorted(Counter(unit["disposition"] for unit in queue["queue"]).items()))
    queue["derived_from"] = {**queue["derived_from"], KEY: {"rule": RULE, "added_snapshot_ids": [unit["snapshot_id"] for unit in units]}}
    new_queue = encode(queue)
    specs["specs"] = dict(sorted(specs["specs"].items()))
    specs["units"] = len(specs["specs"])
    specs["queue_sha256"] = hashlib.sha256(new_queue).hexdigest()
    return new_queue, encode(specs)


def main() -> None:
    """Add the release files to the tracked bundle in ROOT and rebind the queue lock and the hosts file. Follow it with the seed manifest and the locks."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    queue, specs = add((args.root / "queue.json").read_bytes(), (args.root / "capture_specs.json").read_bytes())
    approved = json.loads((args.root / "publisher_hosts_scope.json").read_text(encoding="utf-8"))
    hosts = rewrite_hosts(approved, queue)
    write_atomically(args.root / "queue.json", queue)
    write_atomically(args.root / "capture_specs.json", specs)
    write_atomically(args.root / "queue.lock.json", queue_lock(queue))
    write_atomically(args.root / "publisher_hosts_scope.json", hosts)
    sys.stdout.write(json.dumps({"queue_sha256": hashlib.sha256(queue).hexdigest(), "units": json.loads(queue)["entries"]}) + "\n")


if __name__ == "__main__":
    main()
