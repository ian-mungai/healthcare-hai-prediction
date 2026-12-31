"""One-time development step: the published copies of the six CDC WONDER exports, with every row of 0 deaths hidden (owner, Dec 30 2026).

CDC's data use restrictions forbid publishing a statistic that represents nine or fewer deaths. CDC hides a count of 1 to 9 itself and shows a count of 0,
and this repository is public. The seed therefore holds a COPY of each export. Each row with 0 deaths has the token ``Suppressed`` in Deaths, Crude Rate, both
confidence limits and the standard error, as a row that CDC hides has it. Every other byte stays, the query record and the notes at the end included. The step
refuses an input with other columns, a count of 1 to 9 or no row with 0 deaths. It never prints or returns the place of a row.

The specification of each unit records the original, the copy, the number of hidden rows and the file rebuilt from the copy (``seeded_copy``). The plan keeps
the digest of the original. Run it from the repository root, with a folder that holds each original as ``<SNAPSHOT_ID>/<stored name>``::

    python -m scripts.acquisition.wonder_seed_copy --originals <folder>

It writes the copies into the seed folder and their records into the specification. The same originals give the same bytes, and a folder that holds the
copies themselves changes nothing. Then run ``build_seed_manifest`` and ``check_baseline_run --write-lock``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

from scripts.acquisition import wonder_export_contract as contract
from scripts.acquisition.check_baseline_run import ROOT, SEED_ROOT
from scripts.acquisition.manual_content import locked_plan

DEATHS = contract.HEADER.index("Deaths")
TOKEN = b"Suppressed"
HIDDEN = [contract.HEADER.index(name) for name in contract.HEADER if name == "Deaths" or name.startswith("Crude Rate")]


def fields_of(line: bytes) -> list[bytes]:
    return line.removesuffix(b"\r").split(b"\t")


def hide(original: bytes) -> tuple[bytes, int]:
    """The export with its rows of 0 deaths hidden, and how many rows that are."""
    lines = original.split(b"\n")
    ends = [number for number, line in enumerate(lines) if line.removesuffix(b"\r") == contract.DIVIDER.encode()]
    if not ends:
        raise ValueError("the input has no query record")
    if [name.strip(b'"').decode("utf-8", "replace") for name in fields_of(lines[0])] != contract.HEADER:
        raise ValueError("the input has other columns than a county export")
    hidden = 0
    for number in range(1, ends[0]):
        fields = fields_of(lines[number])
        if len(fields) != len(contract.HEADER):
            raise ValueError("a row of the input has another number of columns")
        deaths = fields[DEATHS].strip(b'"')
        if not deaths.isdigit():
            continue
        if 1 <= int(deaths) <= contract.LARGEST_HIDDEN_COUNT:
            raise ValueError("the input shows a count of 1 to 9 deaths, which CDC hides")
        if int(deaths) == 0:
            shown = [TOKEN if column in HIDDEN else value for column, value in enumerate(fields)]
            lines[number] = b"\t".join(shown) + (b"\r" if lines[number].endswith(b"\r") else b"")
            hidden += 1
    if hidden == 0:
        raise ValueError("the input has no row with 0 deaths")
    return b"\n".join(lines), hidden


def published(original: bytes, batch: dict[str, Any], plan: dict[str, Any]) -> tuple[bytes, dict[str, Any]]:
    """The published copy of a planned original, and what the unit's specification records about it."""
    body, hidden = hide(original)
    derived, _statistics = contract.validate_export(body, batch, plan)
    record = {
        "original_sha256": batch["sha256"],
        "original_bytes": batch["bytes"],
        "sha256": hashlib.sha256(body).hexdigest(),
        "bytes": len(body),
        "change": contract.CHANGE,
        "rows_hidden": hidden,
        "derived_sha256": hashlib.sha256(derived).hexdigest(),
        "derived_bytes": len(derived),
    }
    contract.stored_file(batch, {name: record[name] for name in contract.COPY_FIELDS})
    return body, record


def main() -> None:
    """Write the copies and their records, or nothing when one input is refused. The output reports the stored names, the digests and the row counts only."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--originals", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--seed", type=Path, default=SEED_ROOT / "manual_units")
    args = parser.parse_args()
    plan = locked_plan(contract.PLAN_PATH)
    path = args.root / "capture_specs.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    copies: dict[Path, bytes] = {}
    said = {}
    for batch in plan["batches"]:
        name = contract.stored_name(batch)
        [snapshot] = [item for item, spec in document["specs"].items() if spec["mode"] == "wonder_export" and name in spec["stored_data_files"]]
        spec, body = document["specs"][snapshot], (args.originals / snapshot / name).read_bytes()
        found = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
        if found == {"sha256": batch["sha256"], "bytes": batch["bytes"]}:
            body, spec["seeded_copy"] = published(body, batch, plan)
        elif not found.items() <= spec.get("seeded_copy", {}).items():
            raise ValueError(f"{name} is neither the recorded original nor its copy")
        copies[args.seed / snapshot / name] = body
        said[name] = {key: spec["seeded_copy"][key] for key in ("sha256", "bytes", "rows_hidden")}
    for target, body in copies.items():
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    sys.stdout.write(json.dumps(said, indent=1) + "\n")


if __name__ == "__main__":
    main()
