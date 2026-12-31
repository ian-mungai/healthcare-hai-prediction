"""The capture specification keeps only what a fresh capture needs from a stored receipt, job and reconciliation, with no bucket, key or local path."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import build_capture_specs as specs
from scripts.acquisition.rewrite_registry_provenance import POINTER_FROM
from tests.support import check

BUCKET = "example-bucket-name"


def write(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def mirror(root: Path) -> list[dict]:
    """Two stored captures: a file unit with a job and a collector unit with an archive member map."""
    first = "data/datasets/snapshots/S1/S1__1/receipt.json"
    second = "data/datasets/snapshots/S2/S2__1/receipt.json"
    write(root / first, {"artifacts": [{"role": "data", "stored_file_name": "a.csv", "sha256": "0" * 64}]})
    write(
        root / Path(first).parent.parent / "job.json",
        {"plan": {"expected_format": "csv"}, "candidate": {"reviewed_unsigned_redirect": "https://example.invalid/r/"}},
    )
    write(root / second, {"artifacts": [{"role": "data", "stored_file_name": "b.zip"}, {"role": "reference", "stored_file_name": "c.txt"}]})
    objects = [
        {"archive_member": '["inner.zip", "m1.csv"]', "role": "data", "dataset_id": "D1", "storage_path": "x", "object": {"key": f"{BUCKET}/k1"}},
        {"archive_member": '["inner.zip", "m1.csv"]', "role": "reference", "dataset_id": "D1", "storage_path": "x", "object": {"key": f"{BUCKET}/k2"}},
        {"archive_member": "m2.txt", "role": "reference", "dataset_id": "D2", "storage_path": "y", "object": {"key": f"{BUCKET}/k3"}},
        {"role": "data", "dataset_id": "D1", "storage_path": "receipt.json", "object": {"key": f"{BUCKET}/k4"}},
    ]
    write(root / Path(second).parent / "s3_collections_reconciliation.json", {"objects": objects, "manifests": [{"object": {"key": f"{BUCKET}/m"}}]})
    return [
        {"snapshot_id": "S1__1", "mode": "file", "receipt": first, "disposition": "direct_download"},
        {"snapshot_id": "S2__1", "mode": "collector", "receipt": second, "disposition": "api"},
    ]


def test_each_unit_keeps_data_file_names_format_redirect_and_member_map(tmp_path: Path) -> None:
    units = mirror(tmp_path)
    result = json.loads(specs.derive(units, tmp_path, "f" * 64))
    check(result["units"] == 2 and result["queue_sha256"] == "f" * 64, "header")
    one, two = result["specs"]["S1__1"], result["specs"]["S2__1"]
    check(one["stored_data_files"] == ["a.csv"] and one["expected_format"] == "csv", "file unit format")
    check(one["reviewed_unsigned_redirect"] == "https://example.invalid/r/", "redirect")
    check(two["stored_data_files"] == ["b.zip"] and "expected_format" not in two, "collector unit")
    members = two["archive_members"]
    check({tuple(m["member_chain"]): m["role"] for m in members} == {("inner.zip", "m1.csv"): "data", ("m2.txt",): "reference"}, "data wins over reference")


def test_output_has_no_bucket_key_or_local_path(tmp_path: Path) -> None:
    text = specs.derive(mirror(tmp_path), tmp_path, "f" * 64).decode()
    check(BUCKET not in text and "s3://" not in text and str(tmp_path) not in text and "/Users/" not in text, "no environment values")


def test_derivation_is_deterministic(tmp_path: Path) -> None:
    units = mirror(tmp_path)
    check(specs.derive(units, tmp_path, "f" * 64) == specs.derive(list(reversed(units)), tmp_path, "f" * 64), "same bytes in any unit order")


def test_a_missing_receipt_is_refused_with_its_unit(tmp_path: Path) -> None:
    units = mirror(tmp_path)
    units.append({"snapshot_id": "S3__1", "mode": "file", "receipt": "data/datasets/snapshots/S3/S3__1/receipt.json", "disposition": "api"})
    with pytest.raises(ValueError, match="S3__1"):
        specs.derive(units, tmp_path, "f" * 64)


CONDITIONS = [{"measure_id": "AMI", "condition_label": "Acute Myocardial Infarction", "domain_label": "Primary chronic conditions"}]
TEMPLATE = {
    "source_id": "S",
    "mode": "file",
    "publisher": "Example Publisher",
    "scope": "an example scope",
    "release": {"observed_history": "none"},
    "measurement_periods": [{"label": "p"}],
    "governance": {"access_class": "public", "credentials_required": False},
    "role": "data",
    "export_selections": {},
}


def stored(root: Path, name: str, receipt: dict, *, job: dict | None = None, objects: list[dict] | None = None) -> str:
    """One stored capture under the mirror: its receipt, an optional job file above it and an optional reconciliation file beside it."""
    path = f"data/datasets/snapshots/{name}/{name}__1/receipt.json"
    write(root / path, {"artifacts": [{"role": "data", "stored_file_name": f"{name}.csv"}], **receipt})
    if job is not None:
        write(root / Path(path).parent.parent / "job.json", job)
    if objects is not None:
        write(root / Path(path).parent / "s3_collections_reconciliation.json", {"objects": objects, "manifests": []})
    return path


def collector_receipt(**lineage: object) -> dict:
    return {"lineage": {"extraction_or_query": json.dumps(lineage)}}


def full_receipt(**changes: object) -> dict:
    """A stored receipt of a file unit that has no job file: the fields a fresh capture plan needs sit in the receipt itself."""
    receipt = {
        "source": {"source_record_id": TEMPLATE["source_id"], "publisher": TEMPLATE["publisher"]},
        "release": TEMPLATE["release"],
        "measurement_periods": TEMPLATE["measurement_periods"],
        "governance": TEMPLATE["governance"],
        "acquisition": {"export_selections": {}},
        "lineage": {"extraction_or_query": json.dumps({"mode": "file", "scope": TEMPLATE["scope"]})},
    }
    return receipt | changes


def collector_units(root: Path) -> list[dict[str, Any]]:
    """Two BLS units that share one URL, an MMD API unit, a flagged browser export, a file unit with a job plan, one without, and manual units."""
    url = "https://api.example.invalid/timeseries"
    units: list[dict[str, Any]] = [
        {"snapshot_id": "B1", "mode": "bls_api_v2", "receipt": stored(root, "B1", collector_receipt(batch_id="b1")), "url": url},
        {"snapshot_id": "B2", "mode": "bls_api_v2", "receipt": stored(root, "B2", collector_receipt(batch_id="b2")), "url": url},
        {"snapshot_id": "M1", "mode": "mmd_api", "receipt": stored(root, "M1", collector_receipt(measure_id="AMI", year=2020))},
        {
            "snapshot_id": "M2",
            "mode": "file",
            "flags": ["browser_export_moved_to_api:parity_verified"],
            "receipt": stored(
                root,
                "M2",
                {
                    "acquisition": {
                        "export_selections": {
                            "condition": CONDITIONS[0]["condition_label"],
                            "domain": CONDITIONS[0]["domain_label"],
                            "geography": "County",
                            "year": "2019",
                        }
                    }
                },
            ),
        },
        {
            "snapshot_id": "F1",
            "mode": "file",
            "receipt": stored(root, "F1", {}, job={"plan": {**TEMPLATE, "route_id": "r", "file_name": "f.csv", "expected_format": "csv"}}),
        },
        {"snapshot_id": "F2", "mode": "file", "receipt": stored(root, "F2", full_receipt())},
        {"snapshot_id": "O1", "mode": "cms_owners_org", "receipt": stored(root, "O1", collector_receipt(release_id="r1"))},
    ]
    objects: list[dict[str, Any]] = [
        {
            "role": "data",
            "storage_path": "raw/h.xlsx",
            "object": {"bucket": BUCKET, "key": "hud/x/h.xlsx", "version_id": "v1", "sha256": "1" * 64, "byte_count": 7},
        },
        {
            "role": "export_receipt",
            "storage_path": "evidence/p.json",
            "object": {"bucket": BUCKET, "key": "hud/x/p.json", "version_id": "v2", "sha256": "2" * 64, "byte_count": 3},
        },
    ]
    held = {"snapshot_id": "H1", "mode": "hud_xlsx", "disposition": "approved_manual"}
    units.append(held | {"receipt": stored(root, "H1", {"acquisition": {"retrieved_at_utc": "2026-09-28T21:36:18Z"}}, objects=objects)})
    units.append({"snapshot_id": "H2", "mode": "file", "disposition": "approved_manual", "receipt": stored(root, "H2", {}, objects=objects)})
    units.append(held | {"snapshot_id": "H4", "receipt": stored(root, "H4", {})})
    units.append(
        held | {"snapshot_id": "H3", "receipt": stored(root, "H3", {}, objects=[{**objects[0], "object": {**objects[0]["object"], "key": "raw/h3.xlsx"}}])}
    )
    return units


def derived(tmp_path: Path) -> dict:
    return json.loads(specs.derive(collector_units(tmp_path), tmp_path, "f" * 64, CONDITIONS))["specs"]


def test_two_units_with_one_url_get_distinct_planned_item_ids(tmp_path: Path) -> None:
    result = derived(tmp_path)
    check(result["B1"]["plan_item"] == "b1" and result["B2"]["plan_item"] == "b2", "batch IDs")
    check(result["O1"]["plan_item"] == "r1", "release ID")


def test_a_collector_unit_whose_receipt_has_no_planned_item_id_is_refused(tmp_path: Path) -> None:
    units = collector_units(tmp_path)
    units[0]["receipt"] = stored(tmp_path, "B9", collector_receipt(other="x"))
    units[0]["snapshot_id"] = "B9"
    with pytest.raises(ValueError, match="B9.*planned item"):
        specs.derive(units, tmp_path, "f" * 64, CONDITIONS)


def test_an_mmd_unit_names_its_measure_and_year_from_its_lineage_or_its_export_selections(tmp_path: Path) -> None:
    result = derived(tmp_path)
    check(result["M1"]["mmd"] == {"measure_id": "AMI", "year": 2020} and "plan_item" not in result["M1"], "api unit")
    check(result["M2"]["mmd"] == {"measure_id": "AMI", "year": 2019}, "browser export moved to the API")
    with pytest.raises(ValueError, match="M2.*exactly one"):
        specs.derive(collector_units(tmp_path), tmp_path, "f" * 64, [])


def test_a_file_unit_keeps_the_plan_fields_of_its_job_and_one_without_a_job_takes_them_from_its_receipt(tmp_path: Path) -> None:
    result = derived(tmp_path)
    check(result["F1"]["receipt_template"] == TEMPLATE, f"template: {result['F1']}")
    check(result["F1"]["expected_format"] == "csv" and "route_id" not in result["F1"]["receipt_template"], "format stays beside, route and file name out")
    check(result["F2"]["receipt_template"] == TEMPLATE, f"template from the receipt: {result['F2']}")
    check("receipt_template" not in result["M2"] and "receipt_template" not in result["H2"], "an MMD unit moved to the API and a manual unit keep none")


@pytest.mark.parametrize("missing", ["governance", "release", "measurement_periods", "source", "lineage"])
def test_a_file_unit_without_a_job_whose_receipt_lacks_a_plan_field_is_refused_with_its_unit(tmp_path: Path, missing: str) -> None:
    units = collector_units(tmp_path)
    receipt = full_receipt()
    del receipt[missing]
    units[5]["receipt"] = stored(tmp_path, "F3", receipt)
    units[5]["snapshot_id"] = "F3"
    with pytest.raises(ValueError, match=f"F3.*{missing}"):
        specs.derive(units, tmp_path, "f" * 64, CONDITIONS)


def test_a_template_taken_from_a_receipt_keeps_the_role_of_a_reference_document(tmp_path: Path) -> None:
    stored(tmp_path, "F7", full_receipt(artifacts=[{"role": "methodology", "stored_file_name": "m.pdf"}]))
    unit = {"snapshot_id": "F7", "mode": "file", "receipt": "data/datasets/snapshots/F7/F7__1/receipt.json"}
    template = json.loads(specs.derive([unit], tmp_path, "f" * 64))["specs"]["F7"]["receipt_template"]
    check(template == TEMPLATE | {"role": "methodology"}, f"{template}")


def test_a_template_taken_from_a_receipt_loses_agent_home_pointers_like_one_from_a_job(tmp_path: Path) -> None:
    stored(tmp_path, "F4", full_receipt(release={"observed_history": f"{POINTER_FROM}a.csv"}))
    unit = {"snapshot_id": "F4", "mode": "file", "receipt": "data/datasets/snapshots/F4/F4__1/receipt.json"}
    document = json.loads(specs.derive([unit], tmp_path, "f" * 64))
    check(document["specs"]["F4"]["receipt_template"]["release"] == {"observed_history": "/workspace/provenance/a.csv"}, "pointer rewritten")
    check(document["template_rewrites"]["pointers"] == 1, "counted in the header")


@pytest.mark.parametrize(("key", "binding"), [("access_release_sha256", "access_release"), ("terms_sha256", "terms")])
def test_a_held_source_template_names_its_release_binding_and_carries_no_hash(tmp_path: Path, key: str, binding: str) -> None:
    frozen = "b" * 64
    stored(tmp_path, "F5", {}, job={"plan": {**TEMPLATE, "lineage_bindings": {key: frozen}}})
    unit = {"snapshot_id": "F5", "mode": "file", "receipt": "data/datasets/snapshots/F5/F5__1/receipt.json"}
    text = specs.derive([unit], tmp_path, "f" * 64).decode()
    spec = json.loads(text)["specs"]["F5"]
    check(spec["release_binding"] == binding, f"binding: {spec}")
    check(spec["receipt_template"] == TEMPLATE, "the template keeps every other field and no lineage bindings")
    check(frozen not in text, "the stored hash is not written")


@pytest.mark.parametrize("bindings", [{"other_sha256": "b" * 64}, {"access_release_sha256": "b" * 64, "terms_sha256": "c" * 64}])
def test_a_template_with_an_unknown_or_double_lineage_binding_is_refused_with_its_unit(tmp_path: Path, bindings: dict) -> None:
    stored(tmp_path, "F6", {}, job={"plan": {**TEMPLATE, "lineage_bindings": bindings}})
    unit = {"snapshot_id": "F6", "mode": "file", "receipt": "data/datasets/snapshots/F6/F6__1/receipt.json"}
    with pytest.raises(ValueError, match="F6.*no tracked release record"):
        specs.derive([unit], tmp_path, "f" * 64)


def test_a_manual_unit_names_its_newest_stored_capture_and_one_without_records_has_no_field(tmp_path: Path) -> None:
    result = derived(tmp_path)
    expected = {
        "read_root": "",
        "artifacts": [
            {"role": "data", "key": "hud/x/h.xlsx", "version_id": "v1", "sha256": "1" * 64, "byte_count": 7, "retrieved_at_utc": "2026-09-28T21:36:18Z"},
            {
                "role": "export_receipt",
                "key": "hud/x/p.json",
                "version_id": "v2",
                "sha256": "2" * 64,
                "byte_count": 3,
                "retrieved_at_utc": "2026-09-28T21:36:18Z",
            },
        ],
    }
    check(result["H1"]["last_capture"] == expected, f"last capture: {result['H1'].get('last_capture')}")
    check("last_capture" not in result["H4"], "no reconciliation, no field")
    check(
        "last_capture" not in result["H2"] and "receipt_template" not in result["H2"], "an ACS file unit moves to the Census API: no last capture, no template"
    )
    check(result["H3"]["last_capture"]["read_root"] == "raw/", "a capture under raw/")
    check(BUCKET not in json.dumps(result), "no bucket name")


def pointer(key: str, digest: str, role: str = "layout") -> dict[str, Any]:
    return {"role": role, "key": key, "version_id": f"v_{key}", "sha256": digest * 64, "byte_count": 7, "retrieved_at_utc": f"2026-09-28T21:36:{len(key):02d}Z"}


def captured(*artifacts: dict[str, Any], read_root: str = "") -> dict[str, Any]:
    return {"mode": "hud_xlsx", "stored_data_files": ["h.xlsx"], "last_capture": {"read_root": read_root, "artifacts": list(artifacts)}}


def test_a_pointer_to_a_removed_duplicate_names_the_kept_copy_of_the_same_bytes() -> None:
    gone, kept, own = pointer("hud/a/scope.json", "a"), pointer("hud/bb/scope.json", "a"), pointer("hud/a/h.xlsx", "b", "data")
    before = {"U1": captured(own, gone), "U2": captured(kept), "U3": {"mode": "file"}}
    after = specs.with_kept_copies(before, [gone])
    moved = {**gone, "key": kept["key"], "version_id": kept["version_id"]}
    check(after["U1"]["last_capture"]["artifacts"] == [own, moved], f"only key and version change: {after['U1']}")
    check(after["U2"] == before["U2"] and after["U3"] == before["U3"], "the other specifications stay")
    check(before["U1"]["last_capture"]["artifacts"] == [own, gone], "the input is not changed")
    check(specs.with_kept_copies(after, [gone]) == after, "a second pass changes nothing")


@pytest.mark.parametrize("other", ["other bytes", "another size", "another root", "none"])
def test_a_removed_pointer_without_a_kept_copy_is_refused_with_its_unit(other: str) -> None:
    gone = pointer("hud/a/scope.json", "a")
    second = {
        "other bytes": captured(pointer("hud/bb/scope.json", "b")),
        "another size": captured({**pointer("hud/bb/scope.json", "a"), "byte_count": 8}),
        "another root": captured(pointer("raw/hud/bb/scope.json", "a"), read_root="raw/"),
        "none": {"mode": "file"},
    }[other]
    with pytest.raises(ValueError, match="U1.*no kept copy"):
        specs.with_kept_copies({"U1": captured(gone), "U2": second}, [gone])


def test_a_template_loses_agent_home_pointers_and_phone_examples_and_the_header_counts_them(tmp_path: Path) -> None:
    phone = f"({'1' * 3}) {'2' * 3}-{'3' * 4}"
    history = f'[{{"file": "{POINTER_FROM}a/b.csv", "other": "{POINTER_FROM}c.csv", "examples": ["{phone}", "keep"]}}]'
    template = {**TEMPLATE, "release": {"observed_history": history}}
    stored(tmp_path, "F1", {}, job={"plan": {**template, "route_id": "r", "file_name": "f.csv"}})
    unit = {"snapshot_id": "F1", "mode": "file", "receipt": "data/datasets/snapshots/F1/F1__1/receipt.json"}
    document = json.loads(specs.derive([unit], tmp_path, "f" * 64))
    cleaned = document["specs"]["F1"]["receipt_template"]["release"]["observed_history"]
    check(cleaned == '[{"file": "/workspace/provenance/a/b.csv", "other": "/workspace/provenance/c.csv", "examples": ["(redacted)", "keep"]}]', cleaned)
    check(document["template_rewrites"] == {"pointers": 2, "phone_examples": 1}, f"{document['template_rewrites']}")


def corrected_unit(root: Path, role: str = "dictionary") -> tuple[list[dict], list[dict]]:
    """A file unit whose first capture stored its data file under ROLE, and the reviewed correction of that capture's manifest."""
    receipt = "data/datasets/snapshots/H/H__1/receipt.json"
    write(root / receipt, {"artifacts": [{"role": role, "stored_file_name": "areas.csv", "sha256": "0" * 64}]})
    write(root / Path(receipt).parent.parent / "job.json", {"plan": TEMPLATE | {"expected_format": "csv", "role": role}})
    unit = {"snapshot_id": "H__1", "mode": "file", "receipt": receipt, "disposition": "direct_download"}
    change = {"key": f"c/references/capture_id=H__1/{'0' * 64}/areas.csv", "version_id": "v", "from_role": "dictionary", "to_role": "data"}
    return [unit], [{"changes": [change], "manifest": {"key": "c/manifests/capture_id=H__1/H__1/m/manifest.json"}, "reason": "the records themselves"}]


def test_a_corrected_capture_gives_its_unit_the_data_role_and_the_file_name_so_a_new_capture_needs_no_correction(tmp_path: Path) -> None:
    units, corrections = corrected_unit(tmp_path)
    before = json.loads(specs.derive(units, tmp_path, "f" * 64))["specs"]["H__1"]
    check(before["receipt_template"]["role"] == "dictionary" and before["stored_data_files"] == [], "the stored capture alone gives the first role")
    body = specs.derive(units, tmp_path, "f" * 64, corrections=corrections)
    after = json.loads(body)["specs"]["H__1"]
    check(after["receipt_template"]["role"] == "data" and after["stored_data_files"] == ["areas.csv"], f"the corrected role: {after}")
    again = specs.derive(units, tmp_path, "f" * 64, previous=json.loads(body), corrections=corrections)
    check(again == body, "a rebuild from the corrected specification gives the same bytes")
    other = [{**units[0], "snapshot_id": "H__2"}]
    check(json.loads(specs.derive(other, tmp_path, "f" * 64, corrections=corrections))["specs"]["H__2"] == before, "another unit keeps its role")


def test_a_correction_of_a_role_the_unit_does_not_have_is_refused_with_its_unit(tmp_path: Path) -> None:
    units, corrections = corrected_unit(tmp_path, role="methodology")
    with pytest.raises(ValueError, match="H__1"):
        specs.derive(units, tmp_path, "f" * 64, corrections=corrections)
