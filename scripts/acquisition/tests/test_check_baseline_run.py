"""The offline baseline run check refuses a changed byte, a missing or extra file, a non-active or duplicate unit, a wrong budget, an uncovered host,
a plan input without exactly one home and a bootstrap seed that differs from its manifest, the queue or the Git LFS rule."""

from __future__ import annotations

import csv
import hashlib
import json
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest

from scripts.acquisition import add_release_files as step
from scripts.acquisition import check_baseline_run as check_run
from scripts.acquisition import host_inputs, hud_xlsx_contract, legacy_versions, manual_content, s3_store, wonder_export_contract, wonder_seed_copy
from scripts.acquisition import hud_api_contract as hud_api
from scripts.acquisition.history_routes import lineage_bindings
from scripts.acquisition.run_hud_xlsx_e2e import rows as hud_rows
from scripts.acquisition.run_hud_xlsx_e2e import workbook as hud_workbook
from scripts.acquisition.run_wonder_export_e2e import FLOOR
from scripts.acquisition.run_wonder_export_e2e import export_text as wonder_export_text
from scripts.acquisition.run_wonder_export_e2e import rows as wonder_rows
from scripts.acquisition.transport import hosts_digest
from scripts.process import run_command
from scripts.quality import scan_secrets
from tests.support import check

PLAN_INPUT = "plan_inputs/data/example/input.json"
HOSTS = ["api.example.invalid", "files.example.invalid", "unused.example.invalid"]


def unit(snapshot: str, disposition: str, host: str = "files.example.invalid") -> dict:
    return {
        "bytes": 10,
        "disposition": disposition,
        "flags": [],
        "mode": "file",
        "pages": 1,
        "route": "publisher_url",
        "snapshot_id": snapshot,
        "source_id": "S",
        "url": f"https://{host}/{snapshot}",
    }


def small_queue() -> dict:
    """A capture queue of one unit of each disposition that a run captures."""
    return {
        "budgets": {"acquisition_units": 3, "recorded_bytes": 30, "pages_recorded": 3, "units_by_route": {"publisher_url": 3}},
        "derived_from": {},
        "dispositions": {"api": 1, "approved_manual": 1, "direct_download": 1},
        "entries": 3,
        "execution_status": "frozen_offline_no_requests_made",
        "kind": "bootstrap_capture_queue",
        "loaded_files_no_unit_covers": ["L1"],
        "model_eligible": False,
        "queue": [unit("a", "api", "api.example.invalid"), unit("b", "direct_download"), unit("c", "approved_manual")],
    }


def bundle(root: Path, *, mutate: Callable[[dict], None] | None = None) -> Path:
    """Write a clean bundle: small queue, lock, hosts file, approval, one plan input and the inputs lock."""
    queue = small_queue()
    if mutate:
        mutate(queue)
    body = step.encode(queue)
    approved = {"hosts": HOSTS, "hosts_sha256": hosts_digest(HOSTS), "queue_sha256": "0" * 64}
    root.mkdir(parents=True)
    (root / "queue.json").write_bytes(body)
    (root / "queue.lock.json").write_bytes(step.queue_lock(body))
    (root / "publisher_hosts_scope.json").write_bytes(
        step.rewrite_hosts(approved, body) if not mutate else step.rewrite_hosts(approved, step.encode(source_active_only(queue)))
    )
    (root / "hosts_approval.json").write_text(json.dumps({"hosts_sha256": hosts_digest(HOSTS), "approved_by": "owner"}))
    (root / "capture_specs.json").write_bytes(specs_for(body))
    write_homes(root, homes_document())
    write_secrets(root, secrets_document())
    write_seed(root, seed_document(queue_sha256=hashlib.sha256(body).hexdigest()))
    (root / PLAN_INPUT).parent.mkdir(parents=True)
    (root / PLAN_INPUT).write_text('{"a": 1}\n')
    (root / "inputs.lock.json").write_bytes(check_run.build_lock(root))
    return root


SEED_PATH = "data/example/seeded.csv"
HELD_PATH = "data/example/held.txt"
SEED_BODY = b"a,b\n1,2\n"


def seed_of(root: Path) -> Path:
    """The seed folder of a fixture bundle sits beside the bundle folder."""
    return root.parent / "seed"


def homes_document(**changes: object) -> dict:
    """Three expected plan inputs: one tracked in the bundle, one in the seed and one in the seed with a hold."""
    document = {"expected_plan_inputs": sorted([PLAN_INPUT.removeprefix("plan_inputs/"), SEED_PATH, HELD_PATH])}
    return document | changes


def seed_document(queue_sha256: str = "", **changes: object) -> dict:
    """The manifest of the fixture seed: one present file with its digest and one held file, no digest."""
    document = {
        "kind": "bootstrap_seed_manifest",
        "queue_sha256": queue_sha256,
        "files": [
            {"path": "example/seeded.csv", "sha256": hashlib.sha256(SEED_BODY).hexdigest(), "plan_input": SEED_PATH},
            {"path": "example/held.txt", "sha256": None, "plan_input": HELD_PATH, "hold": "waits for a decision"},
        ],
    }
    return document | changes


def write_homes(root: Path, document: dict) -> None:
    (root / "expected_plan_inputs.json").write_text(json.dumps(document, indent=1, sort_keys=True))


def write_seed(root: Path, document: dict, *, files: dict[str, bytes] | None = None) -> None:
    """Write the manifest and the seed files (the fixture's present file by default)."""
    folder = seed_of(root)
    folder.mkdir(exist_ok=True)
    (folder / "manifest.json").write_text(json.dumps(document, indent=1, sort_keys=True))
    for name, body in (files if files is not None else {"example/seeded.csv": SEED_BODY}).items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_bytes(body)


def secrets_document(names: list[str] | None = None) -> dict:
    """A required secrets list naming the secrets the code reads (or NAMES), each with where it is read, what it is for and how the owner provisions it."""
    chosen = sorted(check_run.secrets_read_by_code()) if names is None else names
    return {"kind": "bootstrap_required_secrets", "secrets": [{"name": n, "read_by": "x", "used_for": "y", "provision": "z"} for n in chosen]}


def write_secrets(root: Path, document: dict) -> None:
    (root / "required_secrets.json").write_text(json.dumps(document, indent=1, sort_keys=True))


def relock(root: Path) -> None:
    (root / "inputs.lock.json").write_bytes(check_run.build_lock(root))


def seed_problems(root: Path, **options: bool) -> list[str]:
    return check_run.problems(root, seed_of(root), **options)


def specs_for(trimmed: bytes) -> bytes:
    queue = json.loads(trimmed)
    document = {
        "kind": "capture_specs",
        "queue_sha256": hashlib.sha256(trimmed).hexdigest(),
        "units": len(queue["queue"]),
        "specs": {u["snapshot_id"]: {"mode": "file", "stored_data_files": []} for u in queue["queue"]},
    }
    return json.dumps(document).encode()


def source_active_only(queue: dict) -> dict:
    return {**queue, "queue": [u for u in queue["queue"] if u["disposition"] in ("api", "direct_download", "approved_manual")]}


def test_clean_bundle_passes(tmp_path: Path) -> None:
    check(seed_problems(bundle(tmp_path / "b")) == [], "clean bundle has no problems")


def test_changed_byte_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    (root / PLAN_INPUT).write_text('{"a": 2}\n')
    check(any("differs from the lock" in p for p in seed_problems(root)), "changed byte")


def test_missing_and_extra_files_are_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    (root / PLAN_INPUT).unlink()
    (root / "plan_inputs/data/example/extra.json").write_text("{}\n")
    found = " ".join(seed_problems(root))
    check("missing from the bundle" in found and "not in the lock" in found, "missing and extra")


def test_lock_binds_a_bundle_digest(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    lock = json.loads((root / "inputs.lock.json").read_text())
    lock["bundle_sha256"] = "0" * 64
    (root / "inputs.lock.json").write_text(json.dumps(lock))
    check(any("bundle digest" in p for p in seed_problems(root)), "bundle digest")


def test_non_active_and_duplicate_units_are_refused(tmp_path: Path) -> None:
    def add(queue: dict) -> None:
        queue["queue"].append({**queue["queue"][0], "disposition": "dropped"})
        queue["queue"].append(dict(queue["queue"][1]))

    root = bundle(tmp_path / "b", mutate=add)
    found = " ".join(seed_problems(root))
    check("not an active disposition" in found and "duplicate snapshot ID" in found, "non-active and duplicate")


def test_wrong_budget_is_refused(tmp_path: Path) -> None:
    def skew(queue: dict) -> None:
        queue["budgets"]["recorded_bytes"] += 1

    check(any("recorded_bytes" in p for p in seed_problems(bundle(tmp_path / "b", mutate=skew))), "budget")


def test_uncovered_host_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    queue = json.loads((root / "queue.json").read_text())
    queue["queue"][0]["url"] = "https://other.example.invalid/x"
    (root / "queue.json").write_bytes(step.encode(queue))
    body = (root / "queue.json").read_bytes()
    (root / "queue.lock.json").write_bytes(step.queue_lock(body))
    hosts = {"hosts": HOSTS, "hosts_sha256": hosts_digest(HOSTS), "queue_sha256": hashlib.sha256(body).hexdigest()}
    (root / "publisher_hosts_scope.json").write_text(json.dumps(hosts))
    (root / "inputs.lock.json").write_bytes(check_run.build_lock(root))
    found = " ".join(seed_problems(root))
    check("other.example.invalid" in found, "uncovered host")


def test_specs_that_name_another_queue_or_miss_a_unit_are_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    document = json.loads((root / "capture_specs.json").read_text())
    document["queue_sha256"] = "0" * 64
    del document["specs"]["a"]
    (root / "capture_specs.json").write_text(json.dumps(document))
    (root / "inputs.lock.json").write_bytes(check_run.build_lock(root))
    found = " ".join(seed_problems(root))
    check("capture specification belongs to another queue" in found and "has no capture specification: a" in found, "specs binding")


def test_specs_with_a_bucket_key_or_local_path_are_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    document = json.loads((root / "capture_specs.json").read_text())
    document["specs"]["a"]["note"] = "s3://example/key"
    (root / "capture_specs.json").write_text(json.dumps(document))
    (root / "inputs.lock.json").write_bytes(check_run.build_lock(root))
    check(any("capture specification holds" in p for p in seed_problems(root)), "environment value")


def test_a_plan_input_with_no_tracked_copy_or_seed_entry_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    write_homes(root, homes_document(expected_plan_inputs=[PLAN_INPUT.removeprefix("plan_inputs/"), SEED_PATH, HELD_PATH, "data/example/forgotten.csv"]))
    relock(root)
    check(any("forgotten.csv has no tracked copy or seed entry" in p for p in seed_problems(root)), "unaccounted plan input")


def test_a_plan_input_with_two_homes_or_a_listing_the_expected_list_lacks_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    both = {"path": "example/dup.json", "sha256": None, "plan_input": PLAN_INPUT.removeprefix("plan_inputs/"), "hold": "x"}
    unknown = {"path": "example/other.csv", "sha256": None, "plan_input": "data/example/other.csv", "hold": "x"}
    write_seed(root, seed_document(queue_sha256=json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]))
    manifest = json.loads((seed_of(root) / "manifest.json").read_text())
    manifest["files"] += [both, unknown]
    write_seed(root, manifest)
    found = " ".join(seed_problems(root))
    check("is tracked and also in the seed manifest" in found and "data/example/other.csv is not an expected plan input" in found, found)


def test_a_seed_that_belongs_to_another_queue_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    write_seed(root, seed_document(queue_sha256="0" * 64))
    check(any("seed manifest belongs to another queue" in p for p in seed_problems(root)), "queue binding")


def test_a_seed_file_with_a_changed_byte_or_no_recorded_digest_or_no_manifest_line_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    write_seed(root, seed_document(queue_sha256=queue_sha), files={"example/seeded.csv": b"changed\n", "example/held.txt": b"x", "example/extra.csv": b"x"})
    found = " ".join(seed_problems(root))
    check("example/seeded.csv differs from the manifest digest" in found, "changed byte")
    check("example/held.txt has no recorded digest" in found, "present file without a digest")
    check("example/extra.csv is not in the manifest" in found, "unlisted file")


def test_missing_seed_files_pass_unless_required_and_a_held_one_passes_always(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    write_seed(root, seed_document(queue_sha256=queue_sha), files={})
    (seed_of(root) / "example/seeded.csv").unlink()
    check(seed_problems(root) == [], "absent files are pending")
    found = seed_problems(root, require_files=True)
    check(found == ["example/seeded.csv is missing from the seed folder"], f"required files: {found}")


def test_the_seed_holds_exactly_the_originals_of_the_manual_units(tmp_path: Path) -> None:
    def manual(queue: dict) -> None:
        queue["queue"][2]["route"] = "manual_browser_download"
        queue["queue"][2]["mode"] = "hud_xlsx"

    root = bundle(tmp_path / "b", mutate=manual)
    specs = json.loads((root / "capture_specs.json").read_text())
    specs["specs"]["c"]["stored_data_files"] = ["c.xlsx", "crosswalk.csv"]
    (root / "capture_specs.json").write_text(json.dumps(specs))
    relock(root)
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    found = " ".join(seed_problems(root))
    check("lacks the stored file c.xlsx of unit c" in found and "lacks the stored file crosswalk.csv" not in found, found)
    unit = [{"path": f"manual_units/c/{name}", "sha256": None, "unit": "c", "hold": "x"} for name in ("c.xlsx", "crosswalk.csv")]
    extra = {"path": "manual_units/zz/z.xlsx", "sha256": None, "unit": "zz", "hold": "x"}
    document = seed_document(queue_sha256=queue_sha)
    write_seed(root, document | {"files": [*document["files"], *unit, extra]})
    found = " ".join(seed_problems(root))
    check("manual_units/c/crosswalk.csv names a stored file the queue does not expect" in found, found)
    check("manual_units/zz/z.xlsx names a stored file the queue does not expect" in found and "lacks" not in found, found)


WONDER_NAME = "wonder_D158_2024_2024.txt"


def wonder_bundle(
    tmp_path: Path, *, recorded: str | None = "derived", original: bytes | None = None, present: bool = True, names: list[str] | None = None
) -> tuple[Path, manual_content.Scopes]:
    """A bundle whose third unit is a manual WONDER export, its seed holding the original, and the plan that binds the original to its recorded digest.

    ``recorded``: "derived" records the right digest of the rebuilt county_year.csv in the last capture, a digest string that one, None none.
    """

    def manual(queue: dict) -> None:
        queue["queue"][2]["route"] = "manual_browser_download"
        queue["queue"][2]["mode"] = "wonder_export"
        queue["budgets"]["units_by_route"] = {"publisher_url": 2, "manual_browser_download": 1}

    root = bundle(tmp_path / "b", mutate=manual)
    export = wonder_export_text("D158", 2024, 2024)
    batch = {"database": "D158", "years": [2024, 2024], "sha256": hashlib.sha256(export).hexdigest(), "bytes": len(export)}
    plan = {
        "header": wonder_export_contract.HEADER,
        "fixed_parameters": wonder_export_contract.FIXED_PARAMETERS,
        "min_counties_per_year": FLOOR,
        "required_state_fips": hud_api.STATE_FIPS,
        "batches": [batch],
    }
    derived = wonder_export_contract.validate_export(export, batch, plan)[0]
    artifacts = [{"role": "data", "key": f"raw/x/{WONDER_NAME}", "sha256": batch["sha256"], "byte_count": batch["bytes"]}]
    if recorded is not None:
        digest = hashlib.sha256(derived).hexdigest() if recorded == "derived" else recorded
        artifacts.append({"role": "data", "key": "raw/x/county_year.csv", "sha256": digest, "byte_count": len(derived)})
    specs = json.loads((root / "capture_specs.json").read_text())
    specs["specs"]["c"] = {
        "mode": "wonder_export",
        "stored_data_files": names or sorted([WONDER_NAME, "county_year.csv"]),
        "last_capture": {"read_root": "raw/", "artifacts": artifacts},
    }
    (root / "capture_specs.json").write_text(json.dumps(specs))
    relock(root)
    if present:
        folder = seed_of(root) / "manual_units" / "c"
        folder.mkdir(parents=True)
        (folder / WONDER_NAME).write_bytes(export if original is None else original)
    return root, manual_content.Scopes(wonder=plan)


def test_the_seed_holds_only_the_original_of_a_wonder_unit_and_refuses_the_file_rebuilt_from_it(tmp_path: Path) -> None:
    root, _ = wonder_bundle(tmp_path, present=False)
    planned = next(batch for batch in manual_content.Scopes().plan("wonder_export")["batches"] if wonder_export_contract.stored_name(batch) == WONDER_NAME)
    copy = {"sha256": "a" * 64, "bytes": 1, "change": wonder_export_contract.CHANGE, "rows_hidden": 1, "derived_sha256": "b" * 64, "derived_bytes": 1}
    record_copy(root, copy | {"original_sha256": planned["sha256"], "original_bytes": planned["bytes"]})
    relock(root)
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    original = {"path": f"manual_units/c/{WONDER_NAME}", "sha256": None, "unit": "c", "hold": "x"}
    derived = {"path": "manual_units/c/county_year.csv", "sha256": None, "unit": "c", "hold": "x"}
    base = seed_document(queue_sha256=queue_sha)
    write_seed(root, base | {"files": [*base["files"], original]})
    check(seed_problems(root) == [], f"the original alone is the whole seed of a WONDER unit: {seed_problems(root)}")
    write_seed(root, base | {"files": [*base["files"], original, derived]})
    found = " ".join(seed_problems(root))
    check("manual_units/c/county_year.csv names a stored file the queue does not expect" in found, found)
    write_seed(root, base)
    found = " ".join(seed_problems(root))
    check(f"the seed manifest lacks the stored file {WONDER_NAME} of unit c" in found and "county_year.csv" not in found, found)


def test_the_derived_file_of_each_seeded_wonder_original_is_rebuilt_and_equals_its_recorded_digest(tmp_path: Path) -> None:
    root, scopes = wonder_bundle(tmp_path)
    check(check_run.derivation_problems(root, seed_of(root), scopes) == [], f"{check_run.derivation_problems(root, seed_of(root), scopes)}")


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"recorded": "0" * 64}, "does not rebuild the recorded county_year.csv of unit c"),
        ({"original": b"not an export\n"}, "does not rebuild the recorded county_year.csv of unit c"),
        ({"recorded": None}, "unit c records no digest of its derived county_year.csv"),
        ({"names": ["county_year.csv", "other.txt", WONDER_NAME]}, "unit c needs exactly one original besides its derived county_year.csv"),
    ],
    ids=["another_recorded_digest", "an_original_the_plan_does_not_bind", "no_recorded_digest", "a_second_original"],
)
def test_a_wonder_original_that_does_not_rebuild_its_recorded_file_or_a_unit_with_no_recorded_digest_is_refused(
    tmp_path: Path, changes: dict, expected: str
) -> None:
    root, scopes = wonder_bundle(tmp_path, **changes)
    found = check_run.derivation_problems(root, seed_of(root), scopes)
    check(len(found) == 1 and expected in found[0], f"{found}")


def test_an_absent_wonder_original_is_pending_but_a_unit_with_no_recorded_digest_is_refused_even_then(tmp_path: Path) -> None:
    root, scopes = wonder_bundle(tmp_path / "a", present=False)
    check(check_run.derivation_problems(root, seed_of(root), scopes) == [], "an absent original is pending")
    root, scopes = wonder_bundle(tmp_path / "c", recorded=None, present=False)
    found = check_run.derivation_problems(root, seed_of(root), scopes)
    check(found == ["unit c records no digest of its derived county_year.csv"], f"{found}")


HUD_NAME = "ZIP-COUNTY_032010.xlsx"


def hud_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, recorded: str | None = "derived", original: bytes | None = None, present: bool = True
) -> tuple[Path, manual_content.Scopes]:
    """A bundle whose third unit is a manual HUD workbook, its seed holding the workbook, and the plan that binds the workbook to its recorded digest.

    ``recorded``: "derived" records the right digest of the rebuilt crosswalk.csv in the last capture, a digest string that one, None none.
    """

    def manual(queue: dict) -> None:
        queue["queue"][2]["route"] = "manual_browser_download"
        queue["queue"][2]["mode"] = "hud_xlsx"
        queue["budgets"]["units_by_route"] = {"publisher_url": 2, "manual_browser_download": 1}

    monkeypatch.setattr(hud_xlsx_contract, "DECISION_PATH", tmp_path / "no_repeat_decision.json")
    root = bundle(tmp_path / "b", mutate=manual)
    book = hud_workbook(hud_rows(2010, 1))
    batch = {"id": "synthetic", "year": 2010, "quarter": 1, "file_name": HUD_NAME, "county_geography": "2000_census"}
    batch |= {"sha256": hashlib.sha256(book).hexdigest(), "bytes": len(book)}
    plan = {"header": hud_xlsx_contract.HEADER, "required_state_fips": hud_api.STATE_FIPS, "batches": [batch]}
    derived = hud_xlsx_contract.validate_workbook(book, batch, plan)[0]
    artifacts = [{"role": "data", "key": f"raw/x/{HUD_NAME}", "sha256": batch["sha256"], "byte_count": batch["bytes"]}]
    if recorded is not None:
        digest = hashlib.sha256(derived).hexdigest() if recorded == "derived" else recorded
        artifacts.append({"role": "data", "key": "raw/x/crosswalk.csv", "sha256": digest, "byte_count": len(derived)})
    specs = json.loads((root / "capture_specs.json").read_text())
    specs["specs"]["c"] = {
        "mode": "hud_xlsx",
        "stored_data_files": sorted([HUD_NAME, "crosswalk.csv"]),
        "last_capture": {"read_root": "raw/", "artifacts": artifacts},
    }
    (root / "capture_specs.json").write_text(json.dumps(specs))
    relock(root)
    if present:
        folder = seed_of(root) / "manual_units" / "c"
        folder.mkdir(parents=True)
        (folder / HUD_NAME).write_bytes(book if original is None else original)
    return root, manual_content.Scopes(hud=plan)


def test_the_seed_holds_only_the_workbook_of_a_hud_unit_and_refuses_the_crosswalk_rebuilt_from_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, _ = hud_bundle(tmp_path, monkeypatch, present=False)
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    original = {"path": f"manual_units/c/{HUD_NAME}", "sha256": None, "unit": "c", "hold": "x"}
    derived = {"path": "manual_units/c/crosswalk.csv", "sha256": None, "unit": "c", "hold": "x"}
    base = seed_document(queue_sha256=queue_sha)
    write_seed(root, base | {"files": [*base["files"], original]})
    check(seed_problems(root) == [], f"the workbook alone is the whole seed of a HUD unit: {seed_problems(root)}")
    write_seed(root, base | {"files": [*base["files"], original, derived]})
    found = " ".join(seed_problems(root))
    check("manual_units/c/crosswalk.csv names a stored file the queue does not expect" in found, found)


def test_the_crosswalk_of_each_seeded_hud_workbook_is_rebuilt_and_equals_its_recorded_digest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, scopes = hud_bundle(tmp_path, monkeypatch)
    found = check_run.derivation_problems(root, seed_of(root), scopes)
    check(found == [], f"{found}")


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"recorded": "0" * 64}, "does not rebuild the recorded crosswalk.csv of unit c"),
        ({"original": hud_workbook([*hud_rows(2010, 1), ["99998", "01001", "1", "0", "0", "1"]])}, "does not rebuild the recorded crosswalk.csv of unit c"),
        ({"recorded": None}, "unit c records no digest of its derived crosswalk.csv"),
    ],
    ids=["another_recorded_digest", "a_tampered_workbook", "no_recorded_digest"],
)
def test_a_hud_workbook_that_does_not_rebuild_its_recorded_crosswalk_or_a_unit_with_no_recorded_digest_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changes: dict, expected: str
) -> None:
    root, scopes = hud_bundle(tmp_path, monkeypatch, **changes)
    found = check_run.derivation_problems(root, seed_of(root), scopes)
    check(len(found) == 1 and expected in found[0], f"{found}")


def test_a_missing_hud_workbook_is_pending_but_a_unit_with_no_recorded_digest_is_refused_even_then(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, scopes = hud_bundle(tmp_path / "a", monkeypatch, present=False)
    check(check_run.derivation_problems(root, seed_of(root), scopes) == [], "an absent workbook is pending")
    root, scopes = hud_bundle(tmp_path / "c", monkeypatch, recorded=None, present=False)
    found = check_run.derivation_problems(root, seed_of(root), scopes)
    check(found == ["unit c records no digest of its derived crosswalk.csv"], f"{found}")


def test_the_committed_seed_lists_the_44_hud_workbooks_by_their_plan_digests_and_leaves_no_entry_without_a_digest() -> None:
    manifest = json.loads((check_run.SEED_ROOT / "manifest.json").read_text(encoding="utf-8"))
    plan = manual_content.Scopes().plan("hud_xlsx")
    wanted = {batch["file_name"]: batch["sha256"] for batch in plan["batches"]}
    listed = {Path(item["path"]).name: item["sha256"] for item in manifest["files"] if "HUD_XLSX" in item["path"]}
    check(listed == wanted and len(listed) == 44, f"listed {len(listed)} HUD files, not the 44 workbooks of the plan")
    check([item["path"] for item in manifest["files"] if item["sha256"] is None] == [], "no seed entry is left without a digest")


def test_the_committed_seed_lists_the_published_copy_of_each_wonder_export_and_never_an_original() -> None:
    manifest = json.loads((check_run.SEED_ROOT / "manifest.json").read_text(encoding="utf-8"))
    specs = json.loads((check_run.ROOT / "capture_specs.json").read_text(encoding="utf-8"))["specs"]
    plan = manual_content.Scopes().plan("wonder_export")
    listed = {item["unit"]: item["sha256"] for item in manifest["files"] if "WONDER_EXPORT" in item["path"]}
    check(len(listed) == 6 and listed == {unit: specs[unit]["seeded_copy"]["sha256"] for unit in listed}, f"listed {sorted(listed)}")
    check(not set(listed.values()) & {batch["sha256"] for batch in plan["batches"]}, "no listed digest is that of an original")


def published_bundle(tmp_path: Path) -> tuple[Path, dict, bytes]:
    """The WONDER bundle with a published copy in its seed: the bundle, the plan and the export with its row of no death."""
    root, scopes = wonder_bundle(tmp_path, present=False)
    plan = scopes.plan("wonder_export")
    table = wonder_rows("D158", range(2024, 2025))
    table[4][5:] = ["0", "800", "0.0", "0.0", "461.1", "0.0"]
    export = wonder_export_text("D158", 2024, 2024, table)
    plan["batches"][0] |= {"sha256": hashlib.sha256(export).hexdigest(), "bytes": len(export)}
    copy, record = wonder_seed_copy.published(export, plan["batches"][0], plan)
    record_copy(root, record)
    place_export(root, f"manual_units/c/{WONDER_NAME}", copy)
    return root, plan, export


def record_copy(root: Path, record: dict | None) -> None:
    specs = json.loads((root / "capture_specs.json").read_text())
    specs["specs"]["c"].pop("seeded_copy", None)
    specs["specs"]["c"] |= {} if record is None else {"seeded_copy": record}
    (root / "capture_specs.json").write_text(json.dumps(specs))


def place_export(root: Path, name: str, body: bytes) -> None:
    (seed_of(root) / name).parent.mkdir(parents=True, exist_ok=True)
    (seed_of(root) / name).write_bytes(body)


def test_a_seed_with_the_published_copy_of_an_export_has_no_problem_and_rebuilds_its_file(tmp_path: Path) -> None:
    root, plan, _export = published_bundle(tmp_path)
    check(check_run.published_copy_problems(root, seed_of(root), plan) == [], f"{check_run.published_copy_problems(root, seed_of(root), plan)}")
    found = check_run.derivation_problems(root, seed_of(root), manual_content.Scopes(wonder=plan))
    check(found == [], f"county_year.csv is rebuilt from the copy: {found}")


NO_DEATHS = b'\t"0"\t"800"\t'
HEADER_LINES: dict[str, Callable[[bytes], bytes]] = {
    "as_exported": lambda header: header,
    "unquoted_first_field": lambda header: header.replace(b'"Notes"', b"Notes"),
    "no_quotes": lambda header: header.replace(b'"', b""),
    "one_quoted_field": lambda header: header.replace(b'"', b"").replace(b"Deaths", b'"Deaths"'),
    "field_over_two_lines": lambda header: header.replace(b'"County Code"', b'"County \r\nCode"'),
    "field_over_many_lines": lambda header: header.replace(b'"County Code"', b'"County ' + b"\r\n" * 40_000 + b'Code"'),
}


def with_header(export: bytes, change: Callable[[bytes], bytes]) -> bytes:
    header, rest = export.split(b"\r\n", 1)
    return change(header) + b"\r\n" + rest


def refusal_of(name: str, line: int) -> str:
    return f"{name} line {line} shows a number of deaths that the CDC data use restrictions forbid to publish, or none that can be read"


@pytest.mark.parametrize("name", [f"manual_units/c/{WONDER_NAME}", "manual_units/another/export.xls", "structure_history/notes.md"])
@pytest.mark.parametrize("header", HEADER_LINES)
def test_an_export_that_shows_too_few_deaths_is_refused_under_every_name_and_quoting(tmp_path: Path, name: str, header: str) -> None:
    root, plan, export = published_bundle(tmp_path)
    body = with_header(export, HEADER_LINES[header])
    wonder_export_contract.validate_export(body, plan["batches"][0], plan)
    place_export(root, name, body)
    line = next(number for number, text in enumerate(body.split(b"\r\n"), 1) if NO_DEATHS in text)
    found = check_run.published_copy_problems(root, seed_of(root), plan)
    check(found == [refusal_of(name, line)], f"the message names the file and the line only: {found}")


def test_the_contract_refuses_a_header_in_another_letter_case(tmp_path: Path) -> None:
    _root, plan, export = published_bundle(tmp_path)
    with pytest.raises(ValueError, match="WONDER header differs"):
        wonder_export_contract.validate_export(with_header(export, bytes.upper), plan["batches"][0], plan)


@pytest.mark.parametrize(
    ("deaths", "refused"),
    [("9", True), ("10", False), ("Suppressed", False), ("Missing", False), (" 5", True), ("5.0", True), ('"5"', True), ("", True)],
)
def test_a_row_passes_only_with_a_known_token_or_ten_deaths_or_more(tmp_path: Path, deaths: str, refused: bool) -> None:
    root, plan, export = published_bundle(tmp_path)
    name = "manual_units/another/export.txt"
    place_export(root, name, export.replace(NO_DEATHS, b"\t" + deaths.encode() + b'\t"800"\t'))
    line = next(number for number, text in enumerate(export.split(b"\r\n"), 1) if NO_DEATHS in text)
    found = check_run.published_copy_problems(root, seed_of(root), plan)
    check(found == ([refusal_of(name, line)] if refused else []), f"{found}")


def test_an_export_without_its_notes_or_with_a_cut_row_is_refused_too(tmp_path: Path) -> None:
    root, plan, export = published_bundle(tmp_path)
    lines = export.split(b"\r\n")
    line = next(number for number, text in enumerate(lines, 1) if NO_DEATHS in text)
    name = "manual_units/another/export.txt"
    open_quote = b'"' + b"x" * (csv.field_size_limit() + 1)
    cut = [b"\r\n".join([*lines[: line - 1], row, *lines[line:]]) for row in (b'\t"County"\t"01001"', open_quote)]
    for body in (b"\r\n".join(lines[: line + 1]), *cut):
        place_export(root, name, body)
        found = check_run.published_copy_problems(root, seed_of(root), plan)
        check(found == [refusal_of(name, line)], f"{found}")


def test_the_first_row_after_a_header_over_two_lines_is_named_by_its_line(tmp_path: Path) -> None:
    root, plan, export = published_bundle(tmp_path)
    name = "manual_units/another/export.txt"
    header = HEADER_LINES["field_over_two_lines"](export.split(b"\r\n", 1)[0])
    place_export(root, name, header + b'\r\n\t"County"\t"01001"\r\n')
    found = check_run.published_copy_problems(root, seed_of(root), plan)
    check(found == [refusal_of(name, 3)], f"{found}")


def test_a_wonder_unit_must_record_its_published_copy_and_the_planned_original(tmp_path: Path) -> None:
    root, plan, _export = published_bundle(tmp_path)
    record = json.loads((root / "capture_specs.json").read_text())["specs"]["c"]["seeded_copy"]
    message = "unit c must record the published copy of its export and the planned original"
    for wrong in (None, record | {"original_sha256": "0" * 64}, record | {"change": "none"}, {k: v for k, v in record.items() if k != "rows_hidden"}):
        record_copy(root, wrong)
        found = check_run.published_copy_problems(root, seed_of(root), plan)
        check(found == [message], f"{found}")
        check(message in seed_problems(root), "the whole check reports it too")


def test_a_seed_path_outside_the_folder_or_listed_twice_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    queue_sha = json.loads((seed_of(root) / "manifest.json").read_text())["queue_sha256"]
    document = seed_document(queue_sha256=queue_sha)
    bad = [{"path": "../escape.csv", "sha256": None, "plan_input": SEED_PATH}, dict(document["files"][1])]
    write_seed(root, document | {"files": [*document["files"], *bad]})
    found = " ".join(seed_problems(root))
    check("../escape.csv is not a relative path inside the seed folder" in found and "example/held.txt is listed twice" in found, found)


def test_every_path_of_the_committed_seed_manifest_is_stored_through_git_lfs() -> None:
    manifest = json.loads((check_run.SEED_ROOT / "manifest.json").read_text(encoding="utf-8"))
    paths = [item["path"] for item in manifest["files"]]
    check(bool(paths) and check_run.lfs_problems(paths) == [], f"not LFS: {check_run.lfs_problems(paths)[:3]}")
    check(check_run.lfs_problems(["notes.json"]) == ["notes.json is not stored through Git LFS"], "a path outside the rule is named")


def test_the_committed_bundle_and_seed_pass_the_whole_check() -> None:
    check(check_run.problems() == [], f"{check_run.problems()[:3]}")


def test_the_committed_checkout_holds_every_seed_file_a_plan_reads_and_the_host_inputs_are_prepared_from_it(tmp_path: Path) -> None:
    """The host build starts from a checkout: ``prepare`` refuses a plan input the seed lacks or holds as an LFS pointer, before any request."""
    manifest = json.loads((check_run.SEED_ROOT / "manifest.json").read_text(encoding="utf-8"))
    wanted = sorted(item["path"] for item in manifest["files"] if "plan_input" in item)
    check(len(wanted) == 16, f"the seed manifest names {len(wanted)} plan input files, not 16")
    shutil.copytree(check_run.ROOT, tmp_path / check_run.ROOT)
    shutil.copytree(check_run.SEED_ROOT, tmp_path / check_run.SEED_ROOT)
    # The seed release assets are downloaded from the network; the cases of test_manual_host_run cover them with a stand-in, and this case stays offline.
    (tmp_path / check_run.SEED_ROOT / host_inputs.RELEASE_MANIFEST).unlink()
    try:
        host_inputs.prepare(tmp_path)
    except host_inputs.InputsError as error:
        raise AssertionError(f"the checkout's seed is not usable: {error}") from None
    present = [path for path in wanted if (tmp_path / check_run.SEED_ROOT / path).is_file()]
    check(present == wanted, f"missing from the checkout: {sorted(set(wanted) - set(present))}")
    check(
        all((tmp_path / item["plan_input"]).is_file() for item in manifest["files"] if "plan_input" in item), "every plan input is a real file in the code root"
    )


def test_the_secrets_the_code_reads_are_the_shared_publisher_keys() -> None:
    check(check_run.secrets_read_by_code() == {"bls_api_key", "census_api_key", "hud_api_key"}, f"{sorted(check_run.secrets_read_by_code())}")


def test_a_secrets_list_that_lacks_a_secret_the_code_reads_or_names_another_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    write_secrets(root, secrets_document(["bls_api_key", "census_api_key", "unread_key"]))
    relock(root)
    found = " ".join(seed_problems(root))
    check("required_secrets.json lacks hud_api_key, which the code reads" in found, found)
    check("required_secrets.json names unread_key, which no code reads" in found, found)


def test_a_secret_entry_without_its_provisioning_or_listed_twice_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    document = secrets_document()
    document["secrets"][0]["provision"] = " "
    document["secrets"].append(dict(document["secrets"][1]))
    write_secrets(root, document)
    relock(root)
    found = " ".join(seed_problems(root))
    check("bls_api_key has no provisioning text" in found and "census_api_key is listed twice" in found, found)


def test_a_manual_unit_that_moves_to_an_api_has_no_seed_files(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    specs = json.loads((root / "capture_specs.json").read_text())
    specs["specs"]["c"]["stored_data_files"] = ["acs.zip"]
    (root / "capture_specs.json").write_text(json.dumps(specs))
    relock(root)
    check(seed_problems(root) == [], "a manual unit of mode file (an ACS file) is not seeded")


def only_tracked_records(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A clean Git checkout: no archived predecessor of any record or plan resolves, as on a host that holds only what Git supplies."""
    monkeypatch.setattr(legacy_versions, "CATALOG_PATH", tmp_path / "no_catalog.json")


def with_spec(root: Path, **changes: object) -> None:
    """Add fields to the first unit's specification and relock."""
    document = json.loads((root / "capture_specs.json").read_text())
    document["specs"]["a"].update(changes)
    (root / "capture_specs.json").write_text(json.dumps(document))
    relock(root)


def released_spec(binding: str = "access_release", source: str = "HCAI_UTIL") -> dict:
    return {"release_binding": binding, "receipt_template": {"source_id": source}}


def test_a_template_that_carries_a_frozen_release_hash_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    with_spec(root, receipt_template={"source_id": "HCAI_UTIL", "lineage_bindings": {"access_release_sha256": "c" * 64}})
    found = " ".join(seed_problems(root))
    check("unit a carries a release hash in its receipt template" in found, found)


def test_a_release_binding_that_names_no_tracked_record_or_does_not_release_the_source_is_refused(tmp_path: Path) -> None:
    root = bundle(tmp_path / "b")
    with_spec(root, **released_spec(binding="archived_record"))
    check("unit a names the release binding archived_record, which is no tracked record" in " ".join(seed_problems(root)), "unknown binding")
    with_spec(root, **released_spec(source="OTHER_SOURCE"))
    check("the tracked access_release record does not release OTHER_SOURCE of unit a" in " ".join(seed_problems(root)), "unreleased source")


def test_a_release_binding_is_accepted_from_the_tracked_records_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    only_tracked_records(monkeypatch, tmp_path)
    root = bundle(tmp_path / "b")
    with_spec(root, **released_spec())
    check(seed_problems(root) == [], f"{seed_problems(root)}")


def test_every_fresh_capture_of_a_held_source_is_released_by_the_tracked_records_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Storage frees a held source's reference document only when its receipt binds a record it can read: on a Git-only tree, the tracked one."""
    only_tracked_records(monkeypatch, tmp_path)
    specs = json.loads((check_run.ROOT / "capture_specs.json").read_text(encoding="utf-8"))["specs"]
    refused = []
    held = 0
    for snapshot, spec in sorted(specs.items()):
        template = spec.get("receipt_template", {})
        name = spec.get("release_binding")
        source = {"source_id": template.get("source_id") or spec.get("source_id")}
        bound = lineage_bindings({"preferred_route": "access_hold"} | source, {"release_binding": name}) if name else {}
        lineage = template.get("lineage_bindings", {}) | bound
        if lineage:
            held += 1
            if not s3_store.access_released(source, lineage):
                refused.append(snapshot)
    check(held == 38 and refused == [], f"{held} held units, storage refuses {len(refused)} on a Git-only tree: {refused[:2]}")


def test_the_committed_capture_specification_passes_the_outgoing_secret_scan(tmp_path: Path) -> None:
    """The outgoing hook scans every file Git holds, so a hydrated specification is scanned by the real scanner, as CI runs it."""
    body = (check_run.ROOT / "capture_specs.json").read_bytes()
    check(body.startswith(b"{"), "the specification is hydrated, not a Git LFS pointer")
    repository = tmp_path / "repository"
    repository.mkdir()
    run_command("git", ["init", "-q"], cwd=repository, check=True)
    (repository / "capture_specs.json").write_bytes(body)
    check(scan_secrets.scan(repository, staged=False) == 0, "the scanner flags a value of the specification")
