"""Build and check the map from each bootstrap unit to the bucket-root captures its completion record supersedes.

Run from the repository root after a reviewed change of the bootstrap queue or its specifications. Nothing reads S3 or any other store:

    .venv/bin/python -m scripts.lakehouse.bootstrap_predecessors          # rewrite config/lakehouse/bootstrap_predecessors.json
    .venv/bin/python -m scripts.lakehouse.bootstrap_predecessors --check  # exit 1 and name the difference when the committed map is not the build

The unit key and the collection come from the writer's own functions (``capture_mode.unit_key_of`` and the collection route), so the key equals the
one the completion record of the unit carries. A unit that capture mode leaves to a person and its manual-unit handler does not serve
(``capture_mode.served_by_handler``: the HUD and WONDER units) never gets a completion record, so it has no entry: its stale record
(``scripts/acquisition/manual_stale.py``) names its capture. Only the collections of the bronze table map get entries, because bronze reads no other.
Units that share one request share one entry with every snapshot ID. The schema is ``scripts/lakehouse/bootstrap_supersession.py``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from scripts.lakehouse.bootstrap_supersession import KIND, PREDECESSORS, VERSION, units_digest

BUNDLE = Path("config/acquisition/baseline_run")
TABLE_MAP = Path("config/lakehouse/bronze_tables.json")
Identify = Callable[[dict[str, Any], Mapping[str, Any]], tuple[str | None, str]]


class PredecessorError(ValueError):
    """The queue and its specifications cannot be turned into a map. The message names the unit."""


def build(
    queue: list[dict[str, Any]],
    specs: Mapping[str, Mapping[str, Any]],
    queue_sha256: str,
    specs_sha256: str,
    identify: Identify,
    table_collections: Iterable[str],
) -> dict[str, Any]:
    """The map document: the plain units, the grouped identities and the table collections no unit covers, bound to the inputs and to itself by digest.

    ``identify`` gives a unit's key and collection. A unit left to a person has no completion record to supersede anything, so its key is None and only its
    collection counts: it covers the collection with its stale record. A unit of a collection outside ``table_collections`` gets no entry. A request
    identity that several queue units share is grouped: one completion of it cannot say which unit's history it replaces, so bronze refuses it by name
    until the identity is fixed.
    """
    found: dict[str, dict[str, Any]] = {}
    snapshots: dict[str, set[str]] = defaultdict(set)
    covered: set[str] = set()
    wanted = set(table_collections)
    for unit in queue:
        spec = specs.get(unit["snapshot_id"])
        if spec is None:
            raise PredecessorError(f"{unit['snapshot_id']}: the unit has no specification")
        key, collection = identify(unit, spec)
        covered.add(collection)
        if key is None:
            continue
        entry = found.setdefault(key, {"unit_sha256": key, "source_id": unit["source_id"], "collection": collection})
        if (entry["source_id"], entry["collection"]) != (unit["source_id"], collection):
            raise PredecessorError(f"{unit['snapshot_id']}: one unit key ({key}) has two sources or collections")
        snapshots[key].add(unit["snapshot_id"])
    entries = [{**found[key], "snapshot_ids": sorted(snapshots[key])} for key in sorted(found) if found[key]["collection"] in wanted]
    ordered = [item for item in entries if len(item["snapshot_ids"]) == 1]
    grouped = [item for item in entries if len(item["snapshot_ids"]) > 1]
    uncovered = sorted(wanted - covered)
    return {
        "version": VERSION,
        "kind": KIND,
        "queue_sha256": queue_sha256,
        "specs_sha256": specs_sha256,
        "units_sha256": units_digest(ordered),
        "units": ordered,
        "grouped_sha256": units_digest(grouped),
        "grouped_units": grouped,
        "uncovered_sha256": units_digest(uncovered),
        "uncovered_collections": uncovered,
    }


def encode(document: Mapping[str, Any]) -> bytes:
    """The bytes the committed file holds: the document with sorted keys and one-space indent, plus a final newline."""
    return (json.dumps(document, indent=1, sort_keys=True) + "\n").encode()


def tracked_identify() -> Identify:
    """The writer's unit key and collection route, over the tracked registry."""
    from scripts.acquisition import capture_mode
    from scripts.acquisition.collection_layout import load_routes
    from scripts.acquisition.source_registry import load_registry

    routes = load_routes(load_registry())

    def identify(unit: dict[str, Any], spec: Mapping[str, Any]) -> tuple[str | None, str]:
        route = routes.get(unit["source_id"])
        if route is None:
            raise PredecessorError(f"{unit['snapshot_id']}: the unit's source has no collection route")
        collection = f"{route['publisher']}/{route['collection']}"
        if unit["disposition"] == "approved_manual" and not capture_mode.served_by_handler(unit):
            return None, collection
        try:
            return capture_mode.unit_key_of(unit, spec), collection
        except capture_mode.SpecError as error:
            raise PredecessorError(f"{unit['snapshot_id']}: {error}") from None

    return identify


def tracked(bundle: Path = BUNDLE) -> dict[str, Any]:
    """The map of the tracked bundle: its queue checked against its lock, and its specifications against the queue."""
    body = (bundle / "queue.json").read_bytes()
    queue_sha256 = hashlib.sha256(body).hexdigest()
    if json.loads((bundle / "queue.lock.json").read_text(encoding="utf-8"))["queue_sha256"] != queue_sha256:
        raise PredecessorError("the queue differs from its lock")
    specs_body = (bundle / "capture_specs.json").read_bytes()
    document = json.loads(specs_body)
    if document.get("queue_sha256") != queue_sha256:
        raise PredecessorError("the specifications belong to another queue")
    tables = json.loads(Path(TABLE_MAP).read_text(encoding="utf-8"))["tables"]
    return build(
        json.loads(body)["queue"],
        document["specs"],
        queue_sha256,
        hashlib.sha256(specs_body).hexdigest(),
        tracked_identify(),
        {table["collection"] for table in tables},
    )


def check(path: Path = PREDECESSORS, bundle: Path = BUNDLE) -> list[str]:
    """The problems of the committed map: it is missing, or it differs from the build of the tracked queue and specifications."""
    if not path.is_file():
        return [f"{path} is missing"]
    if path.read_bytes() != encode(tracked(bundle)):
        return [f"{path} differs from the build of {bundle}; run python -m scripts.lakehouse.bootstrap_predecessors"]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="compare the committed map with a rebuild and write nothing")
    args = parser.parse_args(argv)
    try:
        if args.check:
            problems = check()
            sys.stdout.write("\n".join(problems) + "\n" if problems else "the committed map is the build of the tracked queue\n")
            return 1 if problems else 0
        document = tracked()
    except PredecessorError as error:
        sys.stderr.write(f"bootstrap predecessors: {error}\n")
        return 1
    PREDECESSORS.write_bytes(encode(document))
    sys.stdout.write(f"{len(document['units'])} units and {len(document['grouped_units'])} grouped identities written to {PREDECESSORS}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
