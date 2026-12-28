"""One-time development step: retire named units from the bootstrap queue, each with its recorded reason (project standard rule 26, owner Dec 4 2026).

A retired unit leaves the fresh-capture queue and its specification, so no run requests it. Its stored copy and the objects of earlier runs stay as they
are (no storage call is made), and the last stored copy stays the latest. The step records each retired unit in ``derived_from`` with its whole queue entry,
its place in the queue and the reason, so the ACS queue guard can put it back and a second run gives the same bytes. The budgets, the entry count and the
disposition counts lose the unit; the step rebinds the specification, the queue lock and the hosts file's queue digest (the host list stays as approved).
Run ``build_seed_manifest``, ``build_release_manifest``, ``scripts.ingestion.registry golden`` and ``lock`` and ``check_baseline_run --write-lock`` after
it::

    python -m scripts.acquisition.retire_queue_units
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from scripts.acquisition.build_bootstrap_queue import budgets_without, queue_lock, rewrite_hosts
from scripts.acquisition.build_bootstrap_queue import encode_queue as encode
from scripts.ingestion.scope import write_atomically

ROOT = Path("config/acquisition/baseline_run")
KEY = "retired_units"
RULE = "retire each named unit from the fresh-capture queue with its recorded reason; its stored copy stays the latest (rule 26 (owner Dec 4 2026))"
# The units to retire, by snapshot ID, and why.
RETIREMENTS: Mapping[str, str] = {
    "ACS__20260924T174922Z__9b86e6e61dd14780b970e560a0671e93": (
        "Since Dec 3 2026 the Census web firewall answers the ACS 2020 prototype README.txt with a 247-byte HTML 'Request Rejected' page (reproduced from "
        "the Mac on Dec 4 2026) while its sibling ACS2020_Table_Shells.csv still downloads; the stored Sep 24 2026 copy stays the latest and no dbt model "
        "reads the 2020 prototype folder."
    ),
    "SAIPE__20261002T174141Z__3d2533d6648348529fa5e4a22526e70e": (
        "On Dec 28 2026 the Census web firewall answered the SAIPE 2023 file layout with a 246-byte HTML 'Request Rejected' page (reproduced from the Mac on "
        "the same day) while the 2021 and 2022 layouts still download; the stored Oct 2 2026 copy stays the latest."
    ),
    "HHS__20260924T183908Z__75a81524d9344b1f9b93d4d9cf3fe5a5": (
        "HHS ended the HealthData.gov addresses on Dec 10 2026: the hospital capacity export answers HTTP 404 with the code healthdata.endpoint.retired. "
        "On Dec 28 2026 the new HHS catalog (healthdata.hhs.gov/data.json) did not list the dataset and its Data.gov record still named the ended address. "
        "The series stopped in Apr 2024 and the stored Sep 24 2026 copy stays the latest."
    ),
    "HHS_CAPACITY__20261002T184717Z__c6f7d34fc1cd4018b17e9698f8838950": (
        "HHS ended the HealthData.gov addresses on Dec 10 2026: the column list of the hospital capacity dataset answers HTTP 404 with the code "
        "healthdata.endpoint.retired; the stored Oct 2 2026 copy stays the latest."
    ),
}


def retire(queue_bytes: bytes, specs_bytes: bytes, retirements: Mapping[str, str] = RETIREMENTS) -> tuple[bytes, bytes]:
    """The queue and the capture specification without the units of RETIREMENTS, and the retirement recorded.

    A unit already retired must be in the record with the same reason, so a second run gives the same bytes. A named unit that is neither in the queue nor
    in the record, a recorded unit that RETIREMENTS no longer names, and a specification that names other units than the queue are refused. A rerun after
    an interrupted write drops a recorded unit's leftover specification. Every other unit and specification is unchanged.
    """
    queue, specs = json.loads(queue_bytes), json.loads(specs_bytes)
    record = queue["derived_from"].get(KEY, {"rule": RULE, "units": []})
    recorded = {item["unit"]["snapshot_id"]: item for item in record["units"]}
    if set(recorded) - set(retirements):
        raise ValueError("The queue records a retired unit that the step no longer names")
    retired: list[dict[str, Any]] = []
    for snapshot_id, reason in retirements.items():
        if snapshot_id in recorded:
            if recorded[snapshot_id]["reason"] != reason:
                raise ValueError(f"Unit {snapshot_id} is recorded as retired with another reason")
            # A run that stopped after writing the queue but before the specifications leaves the retired unit's specification behind.
            specs["specs"].pop(snapshot_id, None)
            continue
        index = next((position for position, unit in enumerate(queue["queue"]) if unit["snapshot_id"] == snapshot_id), None)
        if index is None:
            raise ValueError(f"Unit {snapshot_id} is neither in the queue nor recorded as retired")
        unit = queue["queue"].pop(index)
        specs["specs"].pop(snapshot_id)
        retired.append(unit)
        record["units"].append({"index": index, "reason": reason, "unit": unit})
    if retired:
        queue["budgets"] = budgets_without(queue["budgets"], retired)
        queue["entries"] = len(queue["queue"])
        counts: dict[str, int] = {}
        for unit in queue["queue"]:
            counts[unit["disposition"]] = counts.get(unit["disposition"], 0) + 1
        queue["dispositions"] = dict(sorted(counts.items()))
        queue["derived_from"] = {**queue["derived_from"], KEY: {"rule": RULE, "units": record["units"]}}
    if set(specs["specs"]) != {unit["snapshot_id"] for unit in queue["queue"]}:
        raise ValueError("The capture specification names other units than the queue")
    new_queue = encode(queue)
    specs["specs"] = dict(sorted(specs["specs"].items()))
    specs["units"] = len(specs["specs"])
    specs["queue_sha256"] = hashlib.sha256(new_queue).hexdigest()
    return new_queue, encode(specs)


def main() -> None:
    """Retire the units of the tracked bundle in ROOT and rebind the queue lock and the hosts file. Follow it with the seed manifest and the locks."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    queue, specs = retire((args.root / "queue.json").read_bytes(), (args.root / "capture_specs.json").read_bytes())
    approved = json.loads((args.root / "publisher_hosts_scope.json").read_text(encoding="utf-8"))
    hosts = rewrite_hosts(approved, queue)
    # Queue first, then the files bound to it; each file is replaced whole, so a stop leaves every file parseable and a rerun finishes the step.
    write_atomically(args.root / "queue.json", queue)
    write_atomically(args.root / "capture_specs.json", specs)
    write_atomically(args.root / "queue.lock.json", queue_lock(queue))
    write_atomically(args.root / "publisher_hosts_scope.json", hosts)
    record = json.loads(queue)["derived_from"].get(KEY, {})
    sys.stdout.write(json.dumps({"queue_sha256": hashlib.sha256(queue).hexdigest(), "retired": len(record.get("units", []))}) + "\n")


if __name__ == "__main__":
    main()
