"""Decision 115: a task unit records success only after its capture is stored and read back under raw/."""

from __future__ import annotations

import base64
import copy
import dataclasses
import hashlib
import io
import json
import logging
import urllib.parse
import zipfile
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import (
    collect_bls_api,
    collect_census_acs_api,
    collect_census_acs_detailed,
    collect_hud_api,
    collection_layout,
    s3_store,
    task_role,
    transport,
)
from scripts.acquisition import redownload as harness
from scripts.acquisition.capture import capture, receipt_validator
from scripts.acquisition.run_redownload_e2e import Fixture
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import REPO_ROOT, load_registry, read_json
from scripts.acquisition.tests.leak_check import channel_leaks, tree_leaks
from scripts.acquisition.tests.task_fixture import task_run
from scripts.acquisition.tests.test_task_owners import TaskS3, Web, opener, storage
from scripts.acquisition.transport import Limits
from tests.support import check

PLANTED = "plantedVALUE" + "0123456789" * 2
STORED = b"a,b\n1,2\n"


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")


def real_plan(name: str) -> dict:
    """A real reviewed job plan, so the stored receipt, its route and its source are the ones storage checks."""
    batch = read_json(REPO_ROOT / read_json(REPO_ROOT / "config/acquisition/e2e_scenario.json")["batch_plan"])
    plan = dict(next(job for job in batch["jobs"] if job["job_id"] == "CMS_HCRIS_PUF_file_001")["plan"])
    plan.pop("expected_sha256", None)
    if name.endswith(".zip"):
        plan |= {"expected_format": "zip", "file_name": name}
    return plan


def stored_unit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: bytes, name: str) -> tuple[Fixture, dict]:
    """A stored capture made by the real capture path, on the bucket root as before this route."""
    registry, validator = load_registry(), receipt_validator()
    plan = real_plan(name)
    url = next(
        route["url"]
        for source in registry["sources"]
        if source["source_id"] == plan["source_id"]
        for route in source["file_routes"]
        if route["route_id"] == plan["route_id"]
    )
    with monkeypatch.context() as earlier:
        earlier.delenv("HAI_CAPTURE_ROOT", raising=False)
        receipt = capture(plan, tmp_path / "stored", registry, validator, Limits(attempts=1, timeout_seconds=5, max_seconds=30), opener(Web({url: body})))
    fixture = Fixture(tmp_path)
    record = read_json(receipt)
    unit = {
        "snapshot_id": record["snapshot_id"],
        "source_id": plan["source_id"],
        "receipt": str(receipt.relative_to(tmp_path)),
        "receipt_sha256": harness.digest(receipt.read_bytes()),
        "url": url,
        "mode": "file",
        "bytes": len(body),
        "pages": 1,
        "disposition": "direct_download",
        "route": "publisher_url",
        "flags": [],
    }
    fixture.entries.append(unit)
    return fixture, unit


def file_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bucket: TaskS3, fresh: bytes, name: str = "a.csv", stored: bytes = STORED
) -> tuple[harness.Run, dict]:
    fixture, unit = stored_unit(monkeypatch, tmp_path, fresh if name.endswith(".zip") else stored, name)
    return task_run(tmp_path, fixture, opener=opener(Web({unit["url"]: fresh})), task_storage=storage(bucket)), unit


def stored_bodies(bucket: TaskS3) -> dict[str, bytes]:
    return {key: data for key, (_, data, _) in bucket.objects.items()}


def test_an_exact_file_unit_is_stored_under_raw_before_it_counts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    summary = harness.execute(run)
    check(summary["outcomes"] == {"exact_match": 1}, f"the unit matched: {summary}")
    check(bool(bucket.objects) and all(key.startswith("raw/") for key in bucket.objects), f"keys: {sorted(bucket.objects)}")
    check(any(data == STORED for data in stored_bodies(bucket).values()), "the fresh bytes are stored")
    check(any(key.endswith("/manifest.json") for key in bucket.objects), "a manifest lets bronze find the capture")
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(record["stored"]["receipt"]["key"] in bucket.objects, "the outcome names the stored receipt")
    check(all(item["key"] in bucket.objects for item in record["stored"]["manifests"]), "the outcome names the stored manifest")


def test_a_changed_file_unit_is_stored_too(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, b"a,b\n3,4\n")
    summary = harness.execute(run)
    check(summary["outcomes"] == {"changed_needs_review": 1}, f"the unit changed: {summary}")
    check(any(data == b"a,b\n3,4\n" for data in stored_bodies(bucket).values()), "the changed bytes are stored")
    check("stored" in (harness.outcome(run, unit["snapshot_id"]) or {}), "the outcome names them")


def test_a_refused_store_blocks_the_unit_and_records_no_success(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3(refuse_puts=True)
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    summary = harness.execute(run)
    check(summary["outcomes"] == {"blocked": 1}, f"a store failure blocks the unit: {summary}")
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(record["reason"] == "raw_store_failed" and "stored" not in record, str(record))


def test_a_read_back_that_differs_blocks_the_unit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    original = bucket.put_object

    def corrupt(**arguments: Any) -> dict:
        answer = original(**arguments)
        version, data, fields = bucket.objects[arguments["Key"]]
        bucket.objects[arguments["Key"]] = (version, data + b"x", fields)
        return answer

    monkeypatch.setattr(bucket, "put_object", corrupt)
    check(harness.execute(run)["outcomes"] == {"blocked": 1}, "a wrong read back is no success")


def test_a_failed_download_stores_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    fixture, unit = stored_unit(monkeypatch, tmp_path, STORED, "a.csv")
    web = Web({unit["url"]: STORED})
    web.override[unit["url"]] = OSError("reset")
    run = task_run(tmp_path, fixture, opener=opener(web), task_storage=storage(bucket))
    summary = harness.execute(run)
    check("exact_match" not in summary["outcomes"] and not bucket.objects, f"nothing is stored: {summary}")


def archive(members: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as output:
        for name, body in members.items():
            output.writestr(name, body)
    return buffer.getvalue()


def test_a_single_table_archive_stores_its_extracted_member_and_never_the_container(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    body = archive({"data.csv": STORED})
    run, _unit = file_run(monkeypatch, tmp_path, bucket, body, "a.zip")
    summary = harness.execute(run)
    check(summary["outcomes"] == {"exact_match": 1}, f"the archive matched: {summary}")
    check(not any(key.endswith(".zip") for key in bucket.objects) and body not in stored_bodies(bucket).values(), "the container is not stored")
    check(STORED in stored_bodies(bucket).values(), "its member is")


def test_an_archive_with_no_reviewed_mapping_blocks_by_name_and_counts_for_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    body = archive({"one.csv": STORED, "two.csv": b"c\n1\n"})
    run, unit = file_run(monkeypatch, tmp_path, bucket, body, "a.zip")
    summary = harness.execute(run)
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(summary["outcomes"] == {"blocked": 1} and record["reason"] == "raw_store_failed", f"{summary} {record}")


def test_no_planted_value_reaches_a_stored_name_or_body_from_a_store_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capfd: pytest.CaptureFixture, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    bucket = TaskS3()
    run, _unit = file_run(monkeypatch, tmp_path, bucket, STORED)

    def explode(*_args: Any, **_kwargs: Any) -> dict:
        raise ValueError(f"stored with {PLANTED}")

    monkeypatch.setattr(harness, "upload_snapshot", explode)
    harness.execute(run)
    captured = capfd.readouterr()
    check(tree_leaks(PLANTED, run.state_root) == [], "nothing in the state holds it")
    check(
        channel_leaks(
            PLANTED, {"stdout": captured.out, "stderr": captured.err, "log": caplog.text} | stored_bodies(bucket) | {"keys": json.dumps(sorted(bucket.objects))}
        )
        == [],
        "no channel holds it",
    )


def reviewed_archive_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bucket: TaskS3, fresh: bytes) -> tuple[harness.Run, dict]:
    """A stored archive whose earlier storage names each member's dataset and role, in the reconciliation beside its receipt."""
    earlier = archive({"one.csv": STORED, "two.csv": b"c\n1\n", "notes.txt": b"notes\n"})
    fixture, unit = stored_unit(monkeypatch, tmp_path, earlier, "a.zip")
    rows = []
    for name, role, dataset, body in (
        ("one.csv", "data", "first_table", STORED),
        ("two.csv", "data", "second_table", b"c\n1\n"),
        ("notes.txt", "reference", "first_table", b"notes\n"),
    ):
        key = f"cms/stored/datasets/{name}"
        checksum = base64.b64encode(hashlib.sha256(body).digest()).decode()
        bucket.objects[key] = ("v0", body, {"ChecksumSHA256": checksum, "ServerSideEncryption": "AES256"})
        record = {"key": key, "version_id": "v0", "sha256": harness.digest(body), "byte_count": len(body)}
        rows.append(
            {
                "role": role,
                "dataset_id": dataset,
                "mapped_dataset_id": dataset if role == "data" else None,
                "archive_member": json.dumps([name]),
                "object": record,
            }
        )
    (tmp_path / unit["receipt"]).parent.joinpath("s3_collections_reconciliation.json").write_text(json.dumps({"objects": rows, "manifests": []}))
    return task_run(tmp_path, fixture, opener=opener(Web({unit["url"]: fresh})), task_storage=storage(bucket)), unit


def test_a_reviewed_archive_stores_each_member_in_its_reviewed_dataset(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    body = archive({"one.csv": STORED, "two.csv": b"c\n1\n", "notes.txt": b"notes\n"})
    run, unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, body)
    summary = harness.execute(run)
    check(summary["outcomes"] == {"exact_match": 1}, f"the archive matched: {summary} {harness.outcome(run, unit['snapshot_id'])}")
    check(
        any("/datasets/first_table/" in key for key in bucket.objects) and any("/datasets/second_table/" in key for key in bucket.objects),
        f"keys: {sorted(bucket.objects)}",
    )
    check(not any(key.endswith(".zip") for key in bucket.objects), "the container is not stored")
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(len(record["stored"]["manifests"]) == 2, "each dataset has its manifest in the evidence")


def test_a_changed_member_keeps_its_reviewed_dataset_and_is_marked_changed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    body = archive({"one.csv": b"a,b\n9,9\n", "two.csv": b"c\n1\n", "notes.txt": b"notes\n"})
    run, _unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, body)
    check(harness.execute(run)["outcomes"] == {"changed_needs_review": 1}, "the archive changed")
    check(b"a,b\n9,9\n" in stored_bodies(bucket).values(), "the changed member is stored")


@pytest.mark.parametrize(
    "members",
    [{"one.csv": STORED, "two.csv": b"c\n1\n", "notes.txt": b"notes\n", "new.csv": b"d\n"}, {"one.csv": STORED, "notes.txt": b"notes\n"}],
    ids=["new member", "lost member"],
)
def test_an_archive_whose_members_differ_from_the_review_blocks_and_stores_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, members: dict) -> None:
    bucket = TaskS3()
    run, unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, archive(members))
    check(harness.execute(run)["outcomes"] == {"blocked": 1}, "a member the review never saw is blocked")
    stored_now = [key for key in bucket.objects if key.startswith("raw/")]
    check((harness.outcome(run, unit["snapshot_id"]) or {})["reason"] == "raw_store_failed" and not stored_now, "nothing was stored")


@pytest.mark.parametrize("reviewed", [True, False], ids=["reviewed_map", "single_table"])
def test_an_archive_whose_data_member_is_a_page_is_blocked_with_the_reason_and_the_name_of_the_member(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reviewed: bool
) -> None:
    bucket = TaskS3()
    page = b"<!-- maintenance --><html><body>Unavailable</body></html>"
    if reviewed:
        run, unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, archive({"one.csv": STORED, "two.csv": page, "notes.txt": b"notes\n"}))
    else:
        run, unit = file_run(monkeypatch, tmp_path, bucket, archive({"two.csv": page}), "a.zip")
    check(harness.execute(run)["outcomes"] == {"blocked": 1}, "a page is no table")
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(record["reason"] == "html_instead_of_data", f"the reason is the page, not the store: {record}")
    check(record["detail"] == "html_instead_of_data: two.csv", f"the record names the member: {record}")
    check(not [key for key in bucket.objects if key.startswith("raw/")], "nothing was stored")


KEYED = ["bls_api_v2", "census_acs_api", "census_acs_detailed", "hud_api"]


@pytest.mark.parametrize("mode", KEYED)
def test_a_keyed_adapter_asks_its_collector_to_store_with_the_task_storage_client(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: str) -> None:
    calls: list[tuple] = []

    def execute(*arguments: Any, **_options: Any) -> dict:
        calls.append(arguments)
        return {"receipt_path": str(tmp_path / "receipt.json")}

    modules = {
        "bls_api_v2": collect_bls_api,
        "census_acs_api": collect_census_acs_api,
        "census_acs_detailed": collect_census_acs_detailed,
        "hud_api": collect_hud_api,
    }
    monkeypatch.setattr(modules[mode], "execute", execute)
    monkeypatch.setattr(harness, "planned", lambda unit, run: ({"id": "p"}, {"id": "b"}))
    monkeypatch.setattr(harness, "require_bls_budget", lambda *_args: None)
    monkeypatch.setattr(harness, "collection_root", lambda path: tmp_path)
    monkeypatch.setattr(harness, "receipt_file", lambda unit, run: tmp_path / "stored.json")
    chosen = storage(TaskS3())
    run = harness.Run(
        tmp_path / "q.json",
        tmp_path / "state",
        base=tmp_path,
        stored_root=tmp_path,
        task_keys=partial(task_role.TaskKeys, environment={"AWS_REGION": "us-west-2"}),
        task_storage=chosen,
    )
    harness.ADAPTERS[mode]({"mode": mode}, run)
    upload, client = calls[0][4], calls[0][5]
    check(upload is True and client.storage is chosen, "the capture is stored through the one task storage client")
    check(client.configuration == chosen.configuration and client.storage_policy == chosen.storage_policy, "the key reader stores through that client")


def test_a_key_reader_without_a_storage_client_cannot_store() -> None:
    client = task_role.TaskKeys("hud_api", {"AWS_REGION": "us-west-2"})
    with pytest.raises(s3_store.StorageError):
        client.call("s3api", "head-object", ["--key", "raw/a"])


def restart(run: harness.Run) -> harness.Run:
    """A new task over the same state: nothing is cached."""
    return dataclasses.replace(run, cache={})


def forge(bucket: TaskS3, item: dict, body: bytes) -> dict:
    """Replace an object as a writer could, with a checksum that fits, and return the matching evidence."""
    version, _old, fields = bucket.objects[item["key"]]
    bucket.objects[item["key"]] = (version, body, fields | {"ChecksumSHA256": base64.b64encode(hashlib.sha256(body).digest()).decode()})
    return item | {"sha256": harness.digest(body), "byte_count": len(body)}


def rewrite_outcome(run: harness.Run, unit: dict, **fields: Any) -> None:
    path = run.state_root / "outcomes" / f"{unit['snapshot_id']}.json"
    path.write_bytes(encoded_json(read_json(path) | fields))


def test_a_real_outcome_survives_the_recomputation_and_its_unit_is_not_attempted_again(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, _unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "first task")
    check(harness.execute(restart(run))["attempted"] == 0, "a real outcome is not attempted again")


def test_a_real_changed_outcome_survives_too(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, _unit = file_run(monkeypatch, tmp_path, bucket, b"a,b\n3,4\n")
    check(harness.execute(run)["outcomes"] == {"changed_needs_review": 1}, "first task")
    check(harness.execute(restart(run))["attempted"] == 0, "a changed capture stays recorded")


def test_a_changed_capture_labelled_exact_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, b"a,b\n3,4\n")
    harness.execute(run)
    rewrite_outcome(run, unit, outcome="exact_match")
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_evidence_of_another_unit_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    document = json.loads(bucket.objects[stored["receipt"]["key"]][1])
    lineage = json.loads(document["lineage"]["extraction_or_query"]) | {"fresh_of": "another_unit"}
    forged = encoded_json(document | {"lineage": document["lineage"] | {"extraction_or_query": json.dumps(lineage)}})
    rewrite_outcome(run, unit, stored={"receipt": forge(bucket, stored["receipt"], forged), "manifests": stored["manifests"]})
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_a_manifest_without_the_data_object_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    item = stored["manifests"][0]
    document = json.loads(bucket.objects[item["key"]][1])
    forged = encoded_json(document | {"objects": [entry for entry in document["objects"] if entry["role"] != "data"]})
    rewrite_outcome(run, unit, stored={"receipt": stored["receipt"], "manifests": [forge(bucket, item, forged)]})
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_data_bytes_that_differ_from_the_manifest_stop_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    name = next(key for key, (_, data, _) in bucket.objects.items() if data == STORED)
    forge(bucket, {"key": name}, b"other")
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_a_changed_archive_member_labelled_exact_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    fresh = archive({"one.csv": b"a,b\n9,9\n", "two.csv": b"c\n1\n", "notes.txt": b"notes\n"})
    run, unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, fresh)
    harness.execute(run)
    rewrite_outcome(run, unit, outcome="exact_match")
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_a_real_reviewed_archive_outcome_survives_the_recomputation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, _unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, archive({"one.csv": STORED, "two.csv": b"c\n1\n", "notes.txt": b"notes\n"}))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "first task")
    check(harness.execute(restart(run))["attempted"] == 0, "the archive outcome verifies")


def denying_registry(unit: dict, **route: Any) -> dict:
    registry = copy.deepcopy(load_registry())
    source = next(item for item in registry["sources"] if item["source_id"] == unit["source_id"])
    source["file_routes"] = [{"route_id": "named_route", "url": unit["url"], **route}]
    return registry


@pytest.mark.parametrize(
    "route",
    [{"status": "access_failed"}, {"status": "HTTP_403_file_route_unverified"}, {"route_type": "file_index"}],
    ids=["access failed", "http 403", "file index"],
)
def test_a_route_the_registry_denies_stays_denied_and_stores_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, route: dict) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    monkeypatch.setattr(harness, "load_registry", lambda **_options: denying_registry(unit, **route))
    summary = harness.execute(run)
    record = harness.outcome(run, unit["snapshot_id"]) or {}
    check(summary["outcomes"] == {"blocked": 1} and record["reason"] == "raw_store_failed", f"{summary} {record}")
    check(not bucket.objects, "nothing was stored")


def naming_registry(unit: dict, *routes: dict) -> dict:
    registry = copy.deepcopy(load_registry())
    source = next(item for item in registry["sources"] if item["source_id"] == unit["source_id"])
    source["file_routes"] = [{"url": unit["url"], **route} for route in routes]
    return registry


@pytest.mark.parametrize("denied_first", [True, False], ids=["denied route listed first", "allowed route listed first"])
def test_an_address_that_an_allowed_route_names_is_approved_by_that_route_although_a_denied_route_names_it_too(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, denied_first: bool
) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    routes = [{"route_id": "index_route", "route_type": "file_index"}, {"route_id": "named_route"}]
    monkeypatch.setattr(harness, "load_registry", lambda **_options: naming_registry(unit, *(routes if denied_first else routes[::-1])))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "the allowed route approves the address")
    receipt = json.loads(bucket.objects[(harness.outcome(run, unit["snapshot_id"]) or {})["stored"]["receipt"]["key"]][1])
    check(json.loads(receipt["lineage"]["extraction_or_query"])["route_id"] == "named_route", "the capture names the allowed route, not the index")


@pytest.mark.parametrize("failed", ["access_failed", "HTTP_403_file_route_unverified"])
@pytest.mark.parametrize("same_source", [True, False], ids=["same source", "another source"])
@pytest.mark.parametrize("failed_first", [True, False], ids=["failed route listed first", "allowed route listed first"])
def test_an_explicit_failed_route_status_denies_the_address_although_an_allowed_route_names_it_too(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, failed: str, same_source: bool, failed_first: bool
) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)

    def registry(**_options: Any) -> dict:
        document = naming_registry(unit, *[{"route_id": "named_route"}])
        if same_source:
            source = next(item for item in document["sources"] if item["source_id"] == unit["source_id"])
            failing = {"route_id": "failed_route", "url": unit["url"], "status": failed}
            source["file_routes"] = [failing, *source["file_routes"]] if failed_first else [*source["file_routes"], failing]
        else:
            other = next(item for item in document["sources"] if item["source_id"] != unit["source_id"])
            other["file_routes"] = [*other.get("file_routes", []), {"route_id": "elsewhere", "url": unit["url"], "status": failed}]
        return document

    monkeypatch.setattr(harness, "load_registry", registry)
    check(harness.execute(run)["outcomes"] == {"blocked": 1} and not bucket.objects, "a failed route status denies the address and nothing is stored")


def test_an_address_that_only_denied_routes_name_stays_denied(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    routes = [{"route_id": "index_route", "route_type": "file_index"}, {"route_id": "failed_route", "status": "access_failed"}]
    monkeypatch.setattr(harness, "load_registry", lambda **_options: naming_registry(unit, *routes))
    check(harness.execute(run)["outcomes"] == {"blocked": 1} and not bucket.objects, "every naming route is denied, so nothing is stored")


def test_a_denied_route_under_another_spelling_of_the_address_stays_denied(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    respelled = unit["url"].replace("https://", "HTTPS://").replace(".gov", ".GOV") + "#fragment"
    monkeypatch.setattr(harness, "load_registry", lambda **_options: denying_registry(unit | {"url": respelled}, status="access_failed"))
    check(harness.execute(run)["outcomes"] == {"blocked": 1} and not bucket.objects, "the denial follows the address")


def test_a_route_denied_under_another_source_stays_denied(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)

    def registry(**_options: Any) -> dict:
        document = copy.deepcopy(load_registry())
        other = next(item for item in document["sources"] if item["source_id"] != unit["source_id"])
        other["file_routes"] = [*other.get("file_routes", []), {"route_id": "elsewhere", "url": unit["url"], "status": "access_failed"}]
        return document

    monkeypatch.setattr(harness, "load_registry", registry)
    check(harness.execute(run)["outcomes"] == {"blocked": 1} and not bucket.objects, "the denial follows the address across sources")


def test_a_route_the_registry_names_and_allows_is_used_with_its_own_identity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    monkeypatch.setattr(harness, "load_registry", lambda **_options: denying_registry(unit))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "an allowed named route stores")
    receipt = json.loads(bucket.objects[(harness.outcome(run, unit["snapshot_id"]) or {})["stored"]["receipt"]["key"]][1])
    check(json.loads(receipt["lineage"]["extraction_or_query"])["route_id"] == "named_route", "no alias replaces a named route")


def test_only_a_route_the_registry_does_not_name_takes_the_frozen_queue_approval(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    registry = copy.deepcopy(load_registry())
    for source in registry["sources"]:
        source["file_routes"] = [route for route in source.get("file_routes", []) if route["url"] != unit["url"]]
    monkeypatch.setattr(harness, "load_registry", lambda **_options: copy.deepcopy(registry))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "an unnamed route stores")
    receipt = json.loads(bucket.objects[(harness.outcome(run, unit["snapshot_id"]) or {})["stored"]["receipt"]["key"]][1])
    check(json.loads(receipt["lineage"]["extraction_or_query"])["route_id"].startswith("frozen_queue_"), "the unnamed route carries the queue approval")


def drop_data(bucket: TaskS3, run: harness.Run, unit: dict) -> None:
    """The reviewer's forgery: the manifest loses its data entry and the data object is gone."""
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    item = stored["manifests"][0]
    document = json.loads(bucket.objects[item["key"]][1])
    for entry in document["objects"]:
        if entry["role"] == "data":
            del bucket.objects[entry["object"]["key"]]
    forged = encoded_json(document | {"objects": [entry for entry in document["objects"] if entry["role"] != "data"]})
    rewrite_outcome(run, unit, outcome="changed_needs_review", stored={"receipt": stored["receipt"], "manifests": [forge(bucket, item, forged)]})


def test_an_unchanged_file_relabelled_changed_with_its_data_removed_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    drop_data(bucket, run, unit)
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_an_unchanged_file_relabelled_changed_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    rewrite_outcome(run, unit, outcome="changed_needs_review")
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_a_receipt_that_no_longer_lists_its_data_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, b"a,b\n3,4\n")
    harness.execute(run)
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    document = json.loads(bucket.objects[stored["receipt"]["key"]][1])
    forged = encoded_json(document | {"artifacts": []})
    new = forge(bucket, stored["receipt"], forged)
    manifest = json.loads(bucket.objects[stored["manifests"][0]["key"]][1])
    for entry in manifest["objects"]:
        if entry["storage_path"] == "receipt.json":
            entry["object"] = entry["object"] | {"sha256": new["sha256"], "byte_count": new["byte_count"]}
    rewrite_outcome(run, unit, stored={"receipt": new, "manifests": [forge(bucket, stored["manifests"][0], encoded_json(manifest))]})
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def test_an_archive_that_lost_a_reviewed_member_stops_the_run_under_either_label(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    fresh = archive({"one.csv": b"a,b\n9,9\n", "two.csv": b"c\n1\n", "notes.txt": b"notes\n"})
    run, unit = reviewed_archive_run(monkeypatch, tmp_path, bucket, fresh)
    harness.execute(run)
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    forged_items = []
    for item in stored["manifests"]:
        document = json.loads(bucket.objects[item["key"]][1])
        kept = [entry for entry in document["objects"] if "one.csv" not in entry.get("archive_member", "")]
        forged_items.append(forge(bucket, item, encoded_json(document | {"objects": kept})))
    rewrite_outcome(run, unit, stored={"receipt": stored["receipt"], "manifests": forged_items})
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def respell(url: str, kind: str) -> str:
    parts = urllib.parse.urlsplit(url)
    first = parts.path[1]
    changes = {
        "percent": parts._replace(path=f"/%{ord(first):02x}{parts.path[2:]}"),
        "percent upper": parts._replace(path=f"/%{ord(first):02X}{parts.path[2:]}"),
        "host case": parts._replace(scheme="HTTPS", netloc=parts.netloc.upper()),
        "default port": parts._replace(netloc=f"{parts.netloc}:443"),
        "dot segment": parts._replace(path=f"/./x/..{parts.path}"),
        "encoded dots": parts._replace(path=f"/%2e/x/%2E%2E{parts.path}"),
        "trailing dot": parts._replace(netloc=f"{parts.netloc}."),
        "fragment": parts._replace(fragment="part"),
        "repeated slash": parts._replace(path=f"/{parts.path}"),
    }
    return urllib.parse.urlunsplit(changes[kind])


SPELLINGS = ["percent", "percent upper", "host case", "default port", "dot segment", "encoded dots", "trailing dot", "fragment", "repeated slash"]


@pytest.mark.parametrize("kind", SPELLINGS)
def test_a_denied_route_under_any_spelling_stays_denied(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    monkeypatch.setattr(harness, "load_registry", lambda **_options: denying_registry(unit | {"url": respell(unit["url"], kind)}, status="access_failed"))
    check(harness.execute(run)["outcomes"] == {"blocked": 1} and not bucket.objects, f"{kind} erased the denial")


@pytest.mark.parametrize("kind", SPELLINGS)
def test_an_allowed_route_under_any_spelling_keeps_its_own_identity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    monkeypatch.setattr(harness, "load_registry", lambda **_options: denying_registry(unit | {"url": respell(unit["url"], kind)}))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, f"{kind}: an allowed named route stores")
    receipt = json.loads(bucket.objects[(harness.outcome(run, unit["snapshot_id"]) or {})["stored"]["receipt"]["key"]][1])
    check(json.loads(receipt["lineage"]["extraction_or_query"])["route_id"] == "named_route", "no alias replaces a named route")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("https://a.gov/%73ites/x", "https://a.gov/sites/x"),
        ("HTTPS://A.GOV/x", "https://a.gov/x"),
        ("https://a.gov:443/x", "https://a.gov/x"),
        ("http://a.gov:80/x", "http://a.gov/x"),
        ("https://a.gov/a/../x", "https://a.gov/x"),
        ("https://a.gov/%2E%2e/x", "https://a.gov/x"),
        ("https://a.gov/%7Eme", "https://a.gov/~me"),
        ("https://a.gov/a%2fb", "https://a.gov/a%2Fb"),
        ("https://a.gov/x?a=%62", "https://a.gov/x?a=b"),
        ("https://a.gov", "https://a.gov/"),
        ("https://a.gov/x#y", "https://a.gov/x"),
        ("https://a.gov/caf\u00e9", "https://a.gov/caf%C3%A9"),
        ("https://a.gov./x", "https://a.gov/x"),
    ],
)
def test_equivalent_spellings_share_one_canonical_form(left: str, right: str) -> None:
    check(transport.canonical_url(left) == transport.canonical_url(right), f"{left} and {right} differ")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("https://a.gov/a%2Fb", "https://a.gov/a/b"),
        ("https://a.gov/x", "https://b.gov/x"),
        ("https://a.gov:8443/x", "https://a.gov/x"),
        ("http://a.gov/x", "https://a.gov/x"),
        ("https://a.gov/x?a=1", "https://a.gov/x?a=2"),
        ("https://a.gov/X", "https://a.gov/x"),
    ],
)
def test_different_addresses_keep_different_canonical_forms(left: str, right: str) -> None:
    check(transport.canonical_url(left) != transport.canonical_url(right), f"{left} and {right} were merged")


def test_a_manifest_cannot_mark_an_object_outside_raw_as_allowed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    stored = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    item = stored["manifests"][0]
    document = json.loads(bucket.objects[item["key"]][1])
    for entry in document["objects"]:
        if entry["role"] == "data":
            old = entry["object"]
            moved = "cms/stored/datasets/old.csv"
            bucket.objects[moved] = bucket.objects[old["key"]]
            entry["object"] = old | {"key": moved, "stored_capture": True}
    rewrite_outcome(run, unit, stored={"receipt": stored["receipt"], "manifests": [forge(bucket, item, encoded_json(document))]})
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


@pytest.mark.parametrize(("left", "right"), [("https://%61.gov/x", "https://a.gov/x"), ("https://a.gov/%2573", "https://a.gov/%2573")])
def test_a_host_is_decoded_once_and_a_double_encoding_is_not_collapsed(left: str, right: str) -> None:
    check(transport.canonical_url(left) == transport.canonical_url(right), f"{left} and {right} differ")
    check(transport.canonical_url("https://a.gov/%2573") != transport.canonical_url("https://a.gov/s"), "one decoding only")


def test_a_registry_route_with_no_address_decides_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    registry = copy.deepcopy(load_registry())
    next(item for item in registry["sources"] if item["source_id"] == unit["source_id"])["file_routes"].append({"route_id": "blank", "url": None})
    monkeypatch.setattr(harness, "load_registry", lambda **_options: copy.deepcopy(registry))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "a blank route blocks nothing")


def reference_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bucket: TaskS3, fresh: bytes) -> tuple[harness.Run, dict]:
    """A unit whose stored capture holds one reference document and no data, as a dictionary or algorithm download does."""
    fixture, unit = stored_unit(monkeypatch, tmp_path, STORED, "a.csv")
    path = tmp_path / unit["receipt"]
    document = read_json(path)
    for artifact in document["artifacts"]:
        artifact["role"] = "dictionary"
    path.write_bytes(encoded_json(document))
    unit["receipt_sha256"] = harness.digest(path.read_bytes())
    return task_run(tmp_path, fixture, opener=opener(Web({unit["url"]: fresh})), task_storage=storage(bucket)), unit


@pytest.mark.parametrize(("fresh", "label"), [(STORED, "exact_match"), (b"a,b\n3,4\n", "changed_needs_review")], ids=["same document", "changed document"])
def test_a_reference_only_unit_survives_the_restore_recheck(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fresh: bytes, label: str) -> None:
    bucket = TaskS3()
    run, _unit = reference_run(monkeypatch, tmp_path, bucket, fresh)
    check(harness.execute(run)["outcomes"] == {label: 1}, "the capture path accepts a reference-only unit")
    check(harness.execute(restart(run))["attempted"] == 0, "the restored reference outcome verifies and is not attempted again")


def test_a_reference_only_unit_labelled_exact_after_a_change_still_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = TaskS3()
    run, unit = reference_run(monkeypatch, tmp_path, bucket, b"a,b\n3,4\n")
    harness.execute(run)
    rewrite_outcome(run, unit, outcome="exact_match")
    with pytest.raises(ValueError, match="claims a match"):
        harness.execute(restart(run))


def artifact_set(*roles: str) -> dict:
    return {"artifacts": [{"role": role, "stored_file_name": f"{role}.csv", "artifact_id": role, "sha256": "0" * 64} for role in roles]}


@pytest.mark.parametrize(
    ("stored", "fresh", "message"),
    [
        (("dictionary",), ("export_receipt", "layout_proof"), "no data"),
        (("dictionary",), (), "no data"),
        (("data",), ("dictionary",), "no data"),
        (("data",), ("export_receipt",), "no data"),
        (("api_page", "dictionary"), ("dictionary",), "no data"),
    ],
    ids=["neither", "nothing", "data unit left with a reference", "data unit left with no data", "api unit left with a reference"],
)
def test_coverage_refuses_a_capture_without_what_its_stored_capture_holds(stored: tuple, fresh: tuple, message: str) -> None:
    from scripts.acquisition import restored_outcomes
    from scripts.acquisition.source_registry import RegistryError

    unit = {"mode": "file", "source_id": "X"}
    with pytest.raises(RegistryError, match=message):
        restored_outcomes.require_coverage(unit, None, artifact_set(*stored), artifact_set(*fresh), [])


def mixed_data(receipt: dict, role: str) -> None:
    """Add a data or API page artifact that no object or manifest entry backs."""
    extra = copy.deepcopy(receipt["artifacts"][0])
    extra |= {"role": role, "artifact_id": "missing_data", "stored_file_name": "missing.csv", "storage_path": "raw/missing.csv", "sha256": "0" * 64}
    receipt["artifacts"].append(extra)


def swapped_role(receipt: dict, role: str) -> None:
    receipt["artifacts"][0]["role"] = role


REFERENCE_FORGERIES = {
    "extra data without an object": partial(mixed_data, role="data"),
    "extra api page without an object": partial(mixed_data, role="api_page"),
    "dictionary relabelled layout": partial(swapped_role, role="layout"),
    "dictionary relabelled methodology": partial(swapped_role, role="methodology"),
}


def forge_reference_receipt(bucket: TaskS3, run: harness.Run, unit: dict, change: Any) -> None:
    """Change the fresh receipt of a reference-only outcome as a writer could, keeping its digest and its manifest entry consistent."""
    evidence = (harness.outcome(run, unit["snapshot_id"]) or {})["stored"]
    receipt = json.loads(bucket.objects[evidence["receipt"]["key"]][1])
    change(receipt)
    new_receipt = forge(bucket, evidence["receipt"], encoded_json(receipt))
    manifests = []
    for item in evidence["manifests"]:
        manifest = json.loads(bucket.objects[item["key"]][1])
        for entry in manifest["objects"]:
            if entry["storage_path"] == "receipt.json":
                entry["object"] = new_receipt
        manifests.append(forge(bucket, item, encoded_json(manifest)))
    rewrite_outcome(run, unit, stored={"receipt": new_receipt, "manifests": manifests})


@pytest.mark.parametrize("change", REFERENCE_FORGERIES.values(), ids=list(REFERENCE_FORGERIES))
def test_a_reference_receipt_with_data_or_another_reference_role_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, change: Any) -> None:
    bucket = TaskS3()
    run, unit = reference_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    forge_reference_receipt(bucket, run, unit, change)
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


@pytest.mark.parametrize(
    ("stored", "fresh", "message"),
    [
        (("dictionary",), ("dictionary", "data"), "data its unit does not hold"),
        (("dictionary",), ("dictionary", "api_page"), "data its unit does not hold"),
        (("dictionary",), ("methodology",), "other reference roles"),
    ],
    ids=["extra data", "extra api page", "other role"],
)
def test_coverage_refuses_a_reference_capture_that_differs_in_data_or_role(stored: tuple, fresh: tuple, message: str) -> None:
    from scripts.acquisition import restored_outcomes
    from scripts.acquisition.source_registry import RegistryError

    old = artifact_set(*stored)
    new = artifact_set(*fresh)
    new["artifacts"][0]["stored_file_name"] = "dictionary.csv"
    with pytest.raises(RegistryError, match=message):
        restored_outcomes.require_coverage({"mode": "file", "source_id": "X", "flags": []}, None, old, new, [])


def repeated_name(receipt: dict, *, role: str, first: bool) -> None:
    """Add an artifact that repeats the genuine one's file name with its own identity, path and checksum, and no object or manifest entry."""
    source = receipt["artifacts"][0]
    extra = copy.deepcopy(source) | {
        "role": role,
        "artifact_id": "repeated_name",
        "storage_path": f"raw/other/{source['stored_file_name']}",
        "sha256": "1" * 64,
    }
    receipt["artifacts"] = [extra, *receipt["artifacts"]] if first else [*receipt["artifacts"], extra]


def repeated_identity(receipt: dict) -> None:
    extra = copy.deepcopy(receipt["artifacts"][0]) | {"stored_file_name": "other.csv", "storage_path": "raw/other.csv", "sha256": "1" * 64}
    receipt["artifacts"].append(extra)


def repeats(*roles: str) -> dict[str, Any]:
    forgeries = {
        f"{role} name repeated as {as_role}, {where}": partial(repeated_name, role=as_role, first=where == "first")
        for role in roles
        for as_role in dict.fromkeys((role, "layout", "data"))
        for where in ("first", "last")
    }
    return forgeries | {f"{role} identity repeated": repeated_identity for role in roles}


REFERENCE_REPEATS = {name: change for name, change in repeats("dictionary").items() if "repeated as data" not in name}
DATA_REPEATS = {name: change for name, change in repeats("data").items() if "repeated as layout" not in name} | {
    f"data name repeated as api_page, {where}": partial(repeated_name, role="api_page", first=where == "first") for where in ("first", "last")
}


@pytest.mark.parametrize("change", REFERENCE_REPEATS.values(), ids=list(REFERENCE_REPEATS))
def test_a_reference_receipt_that_repeats_a_name_or_identity_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, change: Any) -> None:
    bucket = TaskS3()
    run, unit = reference_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    forge_reference_receipt(bucket, run, unit, change)
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


@pytest.mark.parametrize("change", DATA_REPEATS.values(), ids=list(DATA_REPEATS))
def test_a_data_receipt_that_repeats_a_name_or_identity_stops_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, change: Any) -> None:
    bucket = TaskS3()
    run, unit = file_run(monkeypatch, tmp_path, bucket, STORED)
    harness.execute(run)
    forge_reference_receipt(bucket, run, unit, change)
    with pytest.raises(ValueError, match="outcome"):
        harness.execute(restart(run))


def listed(*items: tuple[str, str, str]) -> dict:
    return {"artifacts": [{"role": role, "stored_file_name": name, "artifact_id": identity, "sha256": "0" * 64} for role, name, identity in items]}


@pytest.mark.parametrize("role", ["data", "api_page", "dictionary", "methodology", "layout"])
@pytest.mark.parametrize("side", ["stored", "fresh"])
@pytest.mark.parametrize("kind", ["name", "identity"])
def test_coverage_refuses_a_repeated_name_or_identity_in_either_receipt(role: str, side: str, kind: str) -> None:
    from scripts.acquisition import restored_outcomes
    from scripts.acquisition.source_registry import RegistryError

    plain = listed((role, "one.csv", "a1"), ("export_receipt", "proof.json", "a2"))
    repeat = listed(
        (role, "one.csv", "a1"), ("export_receipt", "proof.json", "a2"), (role, "one.csv" if kind == "name" else "two.csv", "a3" if kind == "name" else "a1")
    )
    stored, fresh = (repeat, plain) if side == "stored" else (plain, repeat)
    with pytest.raises(RegistryError, match="repeated"):
        restored_outcomes.require_coverage({"mode": "file", "source_id": "X", "flags": []}, None, stored, fresh, [])


def test_a_stored_receipt_with_no_artifact_identities_still_has_distinct_names() -> None:
    from scripts.acquisition import restored_outcomes

    restored_outcomes.require_distinct({"artifacts": [{"role": "data", "stored_file_name": "a.csv"}, {"role": "layout", "stored_file_name": "b.json"}]})
