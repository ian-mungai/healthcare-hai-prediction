"""Every committed collector plan loads through its contract, so a stale lock or plan chain fails the gate (failure mode 261).

Several contracts read the collected captures the plans name, which live in the ignored data/ folder. A clean
checkout, as in GitHub CI, has none, so the test is skipped there and runs in the local gate.

A local capture may have lost its file after S3 verified the object (the folder keeps receipt.json and the storage
record). The loader still runs to its end: a deleted file is read as a stand-in that carries the checksum S3 verified, so the
loader's own comparison with the plan's expected checksum runs, as do the locks, the plan chain and every other metadata check.
A deleted reference dictionary needs the S3-verified dictionary object of the capture whose verified receipt requested its table and year.
A deleted dictionary is rebuilt from the headers of the capture receipt that stored it, and the receipt counts only when its bytes
match the sha256 and byte count of the receipt.json object that S3 verified. The English lines it carries come from the plan that
receipt recorded: the current plan when the hashes agree, else its catalogued predecessor, never an edited plan (then no line is selected
and the loader's own English-line check fails).
Only the checks that need the deleted bytes (the dictionary labels, the payload) cannot run, and the plan is then skipped with a
reason that names the capture.
Any other missing file fails the test: no record, an unverified object or a different checksum proves nothing.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
from collections.abc import Callable
from pathlib import Path

import pytest

from scripts.acquisition import census_acs_api_contract, census_acs_detailed_contract, source_registry
from scripts.acquisition import reference_download_contract as references
from scripts.acquisition.legacy_versions import catalog, predecessor_plan
from scripts.acquisition.redownload import PLANNED
from scripts.acquisition.source_registry import REPO_ROOT, canonical_hash, read_json
from tests.support import check

COLLECTED = REPO_ROOT / "data/datasets"
RECONCILIATION = "s3_collections_reconciliation.json"
VERIFIED = "version_get_sha256_and_length_match"
# A label that the English-line selection of both detailed tables accepts; the labels of a deleted dictionary are unknown.
ENGLISH_LABEL = 'less than "very well" Speak English "well"'


class Stored(bytes):
    """Stand-in for a capture file deleted after S3 verified it; `sha256` is the checksum S3 returned."""

    sha256: str


def verified_objects(record: Path) -> list[dict]:
    """The stored objects of a capture's storage record that S3 returned with the recorded checksum and length."""
    objects = read_json(record).get("objects", [])
    return [
        {**line["object"], "storage_path": line.get("storage_path"), "role": line.get("role")}
        for line in objects
        if line.get("object", {}).get("verification") == VERIFIED
    ]


def verified_receipt(folder: Path) -> dict:
    """The capture's receipt.json, only when its bytes are the object S3 verified (sha256 and byte count of its capture_receipt record); else the test fails."""
    body = (folder / "receipt.json").read_bytes()
    proven = [o for o in verified_objects(folder / RECONCILIATION) if o["role"] == "capture_receipt" and o["storage_path"] == "receipt.json"]
    if not any(o["sha256"] == hashlib.sha256(body).hexdigest() and o["byte_count"] == len(body) for o in proven):
        pytest.fail(f"{folder.relative_to(COLLECTED).as_posix()}: receipt.json differs from the object S3 verified, so it proves nothing")
    return json.loads(body)


def recorded_plan(recorded: str) -> dict | None:
    """The detailed plan a verified receipt recorded: the current plan if it hashes to RECORDED, else its catalogued predecessor; None if neither."""
    plan = read_json(census_acs_detailed_contract.PLAN_PATH)
    return plan if recorded == canonical_hash(plan) else predecessor_plan(plan, recorded)


def pruned_capture_file(missing: Path) -> tuple[str, str] | None:
    """The capture and stored object (label, sha256) that prove a capture file was deleted after S3 verified it, or None."""
    folder = missing.parent
    while folder != COLLECTED and COLLECTED in folder.parents:
        if (folder / RECONCILIATION).is_file() and (folder / "receipt.json").is_file():
            break
        folder = folder.parent
    else:
        return None
    stored_path = missing.relative_to(folder).as_posix()
    artifacts = verified_receipt(folder).get("artifacts", [])
    wanted = [item["sha256"] for item in artifacts if item.get("storage_path") == stored_path]
    # an expanded archive member is stored under the checksum of the archive artifact that the receipt lists
    expanded = (
        {f"mapped_expanded/{item['sha256']}/{stored_path.removeprefix('history_members/')}" for item in artifacts}
        if stored_path.startswith("history_members/")
        else set()
    )
    stored = [
        item
        for item in verified_objects(folder / RECONCILIATION)
        if (item["storage_path"] == stored_path and item["sha256"] in wanted) or item["storage_path"] in expanded
    ]
    return (f"{folder.relative_to(COLLECTED).as_posix()}: {stored[0]['key']}", stored[0]["sha256"]) if stored else None


def pruned_reference_file(missing: Path) -> tuple[str, str] | None:
    """The same proof for a reference file (attempt_NN/group.json): the S3-verified dictionary object of the capture for its table and year.

    The attempt receipt beside the deleted file only points to that object (checksum and byte count); it proves nothing itself.
    """
    receipt_path = missing.parent.parent / "receipt.json"
    if missing.parent.name.startswith("attempt_") and receipt_path.is_file() and (dataset := missing.relative_to(COLLECTED).parts[:2]):
        receipt = read_json(receipt_path)
        if Path(receipt.get("path", "")).parts[-3:] == missing.parts[-3:] and receipt.get("sha256"):
            for record in sorted((COLLECTED.joinpath(*dataset)).rglob(RECONCILIATION)):
                for item in verified_objects(record):
                    if item["role"] == "dictionary" and item["sha256"] == receipt["sha256"] and item["byte_count"] == receipt.get("byte_count"):
                        table, _, year = missing.parent.parent.name.partition("_")
                        request = verified_receipt(record.parent)["acquisition"]
                        if request["request_parameters"].get("get") == f"group({table})" and (not year or f"/data/{year}/" in request["requested_url"]):
                            return f"{missing.parent.parent.relative_to(COLLECTED).as_posix()}: {item['key']}", item["sha256"]
    return None


def dictionary_content(dataset: tuple[str, ...], sha256: str) -> bytes:
    """A deleted group dictionary as its variable names, from the verified receipt that stored it; empty when no capture did.

    The English lines come from the plan that receipt recorded (`recorded_plan`), so the loader's selection check compares the current plan with that plan.
    """
    for record in sorted(COLLECTED.joinpath(*dataset).rglob(RECONCILIATION)):
        if not any(o["role"] == "dictionary" and o["sha256"] == sha256 for o in verified_objects(record)):
            continue
        receipt = verified_receipt(record.parent)
        if any(a.get("role") == "dictionary" and a.get("sha256") == sha256 for a in receipt.get("artifacts", [])):
            query = json.loads(receipt["lineage"]["extraction_or_query"])
            plan = recorded_plan(query["plan_sha256"]) if query.get("mode") == "census_acs_detailed" else None
            # without a proven plan no line is selected, and the loader's own English-line check fails for every table that needs lines
            lines: list[str] = next((b.get("less_lines", []) for b in plan["batches"] if b["id"] == query["batch_id"]), []) if plan else []
            names = [h for h in receipt["schema_profile"]["native_headers"] if h not in {"state", "county"}]
            return json.dumps({"variables": {n: {"label": ENGLISH_LABEL if n in lines else ""} for n in names}}).encode()
    return b""


def reading_stored_files(real: Callable[[Path], bytes], used: list[str]) -> Callable[[Path], bytes]:
    """Path.read_bytes that returns a Stored stand-in for a file proven deleted after S3 verified it, and re-raises any other missing file."""

    def read_bytes(self: Path) -> bytes:
        try:
            return real(self)
        except FileNotFoundError:
            missing = Path(os.path.abspath(self))
            proof = pruned_capture_file(missing) or pruned_reference_file(missing) if COLLECTED in missing.parents else None
            if proof is None:
                raise
            used.append(proof[0])
            stand_in = Stored(dictionary_content(missing.relative_to(COLLECTED).parts[:2], proof[1]))
            stand_in.sha256 = proof[1]
            return stand_in

    return read_bytes


@pytest.mark.skipif(not COLLECTED.is_dir(), reason="the committed plans read collected captures under data/, absent in a clean checkout")
@pytest.mark.parametrize("mode", sorted(PLANNED))
def test_committed_plan_loads(mode: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Load the committed plan the redownload preflight reads for this collector."""
    module_name, loader = PLANNED[mode][:2]
    used: list[str] = []
    monkeypatch.setattr(Path, "read_bytes", reading_stored_files(Path.read_bytes, used))
    for contract in (census_acs_api_contract, census_acs_detailed_contract):
        monkeypatch.setattr(contract, "digest", lambda body, real=contract.digest: body.sha256 if isinstance(body, Stored) else real(body))
    getattr(importlib.import_module(f"scripts.acquisition.{module_name}"), loader)()
    if used:
        pytest.skip(
            f"{mode}: {len(used)} capture files deleted locally after S3 verified them, first {used[0]}; every check that needs no deleted bytes passed"
        )


# The two earlier versions of the reference download plan: version 1, and version 2 as it was while it pinned registry revision 3.
ARCHIVE = "data/acquisition_planning/acquisition_legacy_20261009/pre_seed_plan_versions_20261112"
V1_CANONICAL = "72c2f5b5e38e6b07dfee74216b9cfd4be4b19673513919032d53bf9a1ba4af1c"
V2_REVISION_3_CANONICAL = "4173be2f8879637869b0289a10b03c6d343189499545009814bfa284fcfc7633"


def test_the_committed_reference_plan_is_version_2_with_the_catalogued_version_1_predecessor() -> None:
    plan = references.load_plan()
    check(plan["version"] == 2 and plan["files"] == [], "committed plan holds no file")
    entries = catalog()["plans"][canonical_hash(plan)]
    check(
        [e["canonical_sha256"] for e in entries] == [V1_CANONICAL, V2_REVISION_3_CANONICAL],
        "the predecessors are version 1, then version 2 as registry revision 3 pinned it",
    )
    check(entries[0]["archive_path"] == f"{ARCHIVE}/{references.PLAN_PATH.name}", "archived beside the other predecessors of this round")


def test_the_committed_reference_plan_loads_on_a_tree_that_holds_no_ignored_archive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A clean Git checkout has no legacy registry archive: the plan's registry is the one the repository ships."""
    monkeypatch.setattr(source_registry, "REPO_ROOT", tmp_path)
    plan = references.load_plan()
    shipped = json.loads(Path("config/acquisition/registry_versions.json").read_text(encoding="utf-8"))["current_registry_sha256"]
    check(plan["registry_sha256"] == shipped, "the plan binds the shipped registry")
