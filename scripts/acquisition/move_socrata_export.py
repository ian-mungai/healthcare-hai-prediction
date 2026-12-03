"""One-time development step: move the bootstrap queue's units off Socrata's retired file export route onto its SODA3 export (lead, Dec 3 2026).

Socrata retired ``/api/views/<id>/rows.csv?accessType=DOWNLOAD``: the route answers HTTP 410 ``feature_deprecated`` (deprecated Oct 7 2026, sunset Dec 22
2026). Socrata's SODA3 guide names ``/api/v3/views/<id>/export.csv`` for a file download, and it serves the CSV without credentials. Each unit on the retired
route keeps its snapshot ID, stored receipt, byte estimate and flags and gets the SODA3 address on the same host. A recorded export selection drops the query
it copied from the retired address, because the new request sends none; a retired address without exactly that query is refused. The stored file name stays
(``rows.csv`` for a data unit), so bronze's PLACES and HHS tables still read the file. The registry routes and the stored receipts stay as they are: they
record what was fetched then. The step records the moved units in ``derived_from`` (a second run gives the same bytes) and rebinds the specification, the
queue lock and the hosts file's queue digest; the host list stays as approved, because the hosts do not change. Run ``build_seed_manifest``,
``build_release_manifest``, ``scripts.ingestion.registry golden`` and ``lock`` and ``check_baseline_run --write-lock`` after it::

    python -m scripts.acquisition.move_socrata_export
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from scripts.acquisition.build_bootstrap_queue import encode_queue as encode
from scripts.acquisition.build_bootstrap_queue import queue_lock, rewrite_hosts

ROOT = Path("config/acquisition/baseline_run")
KEY = "socrata_soda3_export"
RULE = (
    "move each unit on Socrata's retired file export route, which answers HTTP 410 feature_deprecated, to the SODA3 export on the same host; keep its "
    "snapshot ID, receipt and stored file name (lead, Dec 3 2026)"
)
RETIRED = re.compile(r"/api/views/(?P<dataset>[a-z0-9]{4}-[a-z0-9]{4})/rows\.csv")
# The one query the retired route's addresses in the queue carry, exactly as written there.
RETIRED_QUERY_TEXT = "accessType=DOWNLOAD"
RETIRED_QUERY = {"accessType": ["DOWNLOAD"]}
FROM, TO = "https://<host>/api/views/<id>/rows.csv?accessType=DOWNLOAD", "https://<host>/api/v3/views/<id>/export.csv"


def soda3_url(url: str) -> str | None:
    """The SODA3 export address for an address on the retired route, or None for any other address.

    Only the exact retired address moves: the address as written must equal its parsed scheme, host and path with the query ``accessType=DOWNLOAD`` and no
    fragment. Address parsing drops a tab or line break anywhere, so the parsed parts are not trusted alone. An address on the retired path with no query,
    another query, such a character or a fragment is refused, and the refusal names no part of the address."""
    parts = urlsplit(url)
    match = RETIRED.fullmatch(parts.path)
    if match is None:
        return None
    if url != urlunsplit((parts.scheme, parts.netloc, parts.path, RETIRED_QUERY_TEXT, "")):
        raise ValueError(
            f"An address on the retired route is not spelled as that route with the query {RETIRED_QUERY_TEXT}, so the SODA3 export has no equal for it"
        )
    return urlunsplit((parts.scheme, parts.netloc, f"/api/v3/views/{match['dataset']}/export.csv", "", ""))


def without_retired_query(spec: dict[str, Any], snapshot_id: str) -> None:
    """Remove the retired route's query from the export selection the unit's receipt template records, if it records one."""
    selections = spec.get("receipt_template", {}).get("export_selections", {})
    if "query" not in selections:
        return
    if selections["query"] not in ({}, RETIRED_QUERY):
        raise ValueError(f"Unit {snapshot_id} records an export query that the SODA3 export has no equal for")
    selections["query"] = {}


def move(queue_bytes: bytes, specs_bytes: bytes) -> tuple[bytes, bytes]:
    """The queue and the capture specification with every unit on the retired route moved to the SODA3 export and the move recorded.

    Units already moved stay in the record, so a second run gives the same bytes. Every other unit and specification is unchanged.
    """
    queue, specs = json.loads(queue_bytes), json.loads(specs_bytes)
    moved = set(queue["derived_from"].get(KEY, {}).get("moved", []))
    for unit in queue["queue"]:
        address = soda3_url(unit["url"])
        if address is None:
            continue
        unit["url"] = address
        without_retired_query(specs["specs"][unit["snapshot_id"]], unit["snapshot_id"])
        moved.add(unit["snapshot_id"])
    if moved:
        queue["derived_from"][KEY] = {"rule": RULE, "from": FROM, "to": TO, "moved": sorted(moved)}
    new_queue = encode(queue)
    specs["queue_sha256"] = hashlib.sha256(new_queue).hexdigest()
    return new_queue, encode(specs)


def main() -> None:
    """Move the units of the tracked bundle in ROOT and rebind the queue lock and the hosts file. Follow it with the seed manifest and the locks."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    queue, specs = move((args.root / "queue.json").read_bytes(), (args.root / "capture_specs.json").read_bytes())
    approved = json.loads((args.root / "publisher_hosts_scope.json").read_text(encoding="utf-8"))
    hosts = rewrite_hosts(approved, queue)
    (args.root / "queue.json").write_bytes(queue)
    (args.root / "capture_specs.json").write_bytes(specs)
    (args.root / "queue.lock.json").write_bytes(queue_lock(queue))
    (args.root / "publisher_hosts_scope.json").write_bytes(hosts)
    record = json.loads(queue)["derived_from"].get(KEY, {})
    sys.stdout.write(json.dumps({"queue_sha256": hashlib.sha256(queue).hexdigest(), "moved": len(record.get("moved", []))}) + "\n")


if __name__ == "__main__":
    main()
