"""One-time development step: list the files of the bootstrap seed folder in its manifest.

The seed folder holds what a run in an empty environment cannot fetch: the plan inputs that are data files (12 browser-history CSVs, 3 MMD references and the
2010 county adjacency file), the stored data files of the queue's manual HUD and WONDER units (the ACS units move to the Census API) and the files of the
seed-only units: the 10 AHRQ Compendium files, the 34 hospital archives and the release files. A unit's derived
file (a HUD crosswalk.csv or a WONDER county_year.csv) is rebuilt on the host from its original, so the seed holds the original only. The manifest lists
each file with the folder it takes and, where a tracked source holds one, its SHA-256: the browser CSVs from the comparison report, the MMD references
from the MMD plan, the county adjacency file from the reviewed file vintages, the HUD workbooks from the HUD plan, the published copies of the WONDER
exports from their specifications, the AHRQ files from the AHRQ plan and the release assets from the digest each specification records. Every other file
has no digest until the files are added; the check then refuses a present file without one.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path, PurePosixPath
from typing import Any

from scripts.acquisition.check_baseline_run import EXPECTED_NAME, ROOT, SEED_KIND, SEED_MANIFEST, SEED_MODES, SEED_ROOT, file_entries
from scripts.acquisition.manual_content import MODES, REBUILT_MODES
from scripts.acquisition.redownload_route import RELEASE_SEEDED_MODES

REPORT = "plan_inputs/data/e2e/mmd_api_comparison/20260925/report.json"
MMD_PLAN = "plan_inputs/data/datasets/historical_acquisition/mmd_api_history/20260925/collection_plan.json"
HUD_PLAN = Path("config/acquisition/hud_xlsx_plan_2010q1_2020q4.json")
AHRQ_PLAN = Path("config/acquisition/ahrq_compendium_plan.json")
REVIEWED_FILES = Path("config/lakehouse/reviewed_file_vintages.json")
STRUCTURE_FOLDER = "structure_history"
CAPTURES_FOLDER, RAW_FOLDER = "captures", "raw"
HISTORY = ("data", "datasets", "historical_acquisition")
# The fixed layout of each kind of plan input below the repository root: browser capture, job capture and MMD comparison file. None stands for any name.
LAYOUTS = {
    "mmd_browser_history": (*HISTORY, "mmd_browser_history", None, CAPTURES_FOLDER, None, None, RAW_FOLDER, None),
    STRUCTURE_FOLDER: (*HISTORY, STRUCTURE_FOLDER, "jobs", None, CAPTURES_FOLDER, None, None, RAW_FOLDER, None),
    "mmd_references": ("data", "e2e", "mmd_api_comparison", None, "references", None),
}


def input_folder(path: str) -> str:
    """The seed folder of a plan input: the one whose fixed layout every folder of the path fills, at the position the layout gives it.

    The layouts are ``<history>/mmd_browser_history/<plan>/captures/<source ID>/<snapshot ID>/raw/<file>``,
    ``<history>/structure_history/jobs/<job>/captures/<source ID>/<snapshot ID>/raw/<file>`` and
    ``data/e2e/mmd_api_comparison/<date>/references/<file>``. Text in any other folder of the path chooses nothing, and a path in none of them is refused
    by name.
    """
    parts = PurePosixPath(path).parts
    for folder, layout in LAYOUTS.items():
        if len(parts) == len(layout) and all(want is None or want == part for want, part in zip(layout, parts, strict=True)):
            return folder
    raise ValueError(f"{path} has no seed folder: its layout is none of {', '.join(sorted(LAYOUTS))}")


def build(queue_bytes: bytes, specs: dict[str, Any], inputs: list[str], digests: dict[str, str], originals: dict[str, str]) -> bytes:
    """The manifest bytes for the plan INPUTS held in the seed and the stored files of the manual HUD and WONDER units in SPECS.

    DIGESTS and ORIGINALS map file names to SHA-256. A HUD or WONDER unit lists only its original: the host rebuilds crosswalk.csv or county_year.csv from it.
    """
    files: list[dict[str, Any]] = []
    for path in inputs:
        name = PurePosixPath(path).name
        files.append({"path": f"{input_folder(path)}/{name}", "sha256": digests.get(name), "plan_input": path})
    for unit in json.loads(queue_bytes)["queue"]:
        if unit["disposition"] == "approved_manual" and unit["mode"] in SEED_MODES:
            for name in specs["specs"][unit["snapshot_id"]]["stored_data_files"]:
                if not (unit["mode"] in REBUILT_MODES and name == MODES[unit["mode"]][1]):
                    files.append({"path": f"manual_units/{unit['snapshot_id']}/{name}", "sha256": originals.get(name), "unit": unit["snapshot_id"]})
    document = {"kind": SEED_KIND, "queue_sha256": hashlib.sha256(queue_bytes).hexdigest(), "files": sorted(files, key=lambda item: item["path"])}
    return (json.dumps(document, indent=1, sort_keys=True) + "\n").encode()


def reviewed_digests(inputs: list[str], reviewed: list[dict[str, str]]) -> dict[str, str]:
    """The SHA-256 of each structure capture among INPUTS that a reviewed file vintage names by its file name. Two digests for one input are refused."""
    found: dict[str, str] = {}
    for path in inputs:
        name = PurePosixPath(path).name
        digests = {entry["sha256"] for entry in reviewed if entry["file_name"] == name and input_folder(path) == STRUCTURE_FOLDER}
        if len(digests) > 1:
            raise ValueError(f"{path} has more than one reviewed digest")
        found |= {name: digests.pop()} if digests else {}
    return found


def manifest_body(root: Path) -> bytes:
    """The manifest of the bundle at ROOT: the digests come from tracked files only."""
    tracked = {item["path"].removeprefix("plan_inputs/") for item in file_entries(root) if item["path"].startswith("plan_inputs/")}
    expected = json.loads((root / EXPECTED_NAME).read_text(encoding="utf-8"))["expected_plan_inputs"]
    report = json.loads((root / REPORT).read_text(encoding="utf-8"))
    digests = {PurePosixPath(year["original_path"]).name: year["original_sha256"] for year in report["years"]}
    plan = json.loads((root / MMD_PLAN).read_text(encoding="utf-8"))
    digests |= {PurePosixPath(item["path"]).name: item["sha256"] for item in plan["references"].values()}
    inputs = [path for path in expected if path not in tracked]
    digests |= reviewed_digests(inputs, json.loads(REVIEWED_FILES.read_text(encoding="utf-8"))["files"])
    originals = {batch["file_name"]: batch["sha256"] for batch in json.loads(HUD_PLAN.read_text(encoding="utf-8"))["batches"]}
    originals |= {item["file_name"]: item["sha256"] for item in json.loads(AHRQ_PLAN.read_text(encoding="utf-8"))["files"]}
    specs = json.loads((root / "capture_specs.json").read_text(encoding="utf-8"))
    queue = json.loads((root / "queue.json").read_bytes())["queue"]
    # The seed holds the published copy of a WONDER export, so its digest comes from the unit's specification and not from the plan.
    originals |= {
        name: specs["specs"][unit["snapshot_id"]]["seeded_copy"]["sha256"]
        for unit in queue
        if unit["disposition"] == "approved_manual" and unit["mode"] == "wonder_export"
        for name in specs["specs"][unit["snapshot_id"]]["stored_data_files"]
        if name != MODES["wonder_export"][1]
    }
    originals |= {
        specs["specs"][unit["snapshot_id"]]["stored_data_files"][0]: specs["specs"][unit["snapshot_id"]]["receipt_template"]["expected_sha256"]
        for unit in queue
        if unit["disposition"] == "approved_manual" and unit["mode"] in RELEASE_SEEDED_MODES
    }
    return build((root / "queue.json").read_bytes(), specs, inputs, digests, originals)


def main() -> None:
    """Write the manifest of the tracked bundle into the seed folder."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path, default=SEED_ROOT / SEED_MANIFEST)
    args = parser.parse_args()
    body = manifest_body(args.root)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(body)
    sys.stdout.write(json.dumps({"files": len(json.loads(body)["files"]), "sha256": hashlib.sha256(body).hexdigest()}) + "\n")


if __name__ == "__main__":
    main()
