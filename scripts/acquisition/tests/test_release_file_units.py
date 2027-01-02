"""A file whose publisher retired its address, kept as an asset of its own release of this repository.

The cases run ``publisher_run.main`` over the synthetic host of ``test_manual_host_run``: a stand-in for the release, a bucket and a publisher. A new set
downloads the file once and stores it with a receipt that names the release. A set that holds the file already asks for nothing and changes nothing. No
request leaves the machine and the real file is never downloaded.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tracemalloc
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import add_release_files as step
from scripts.acquisition import build_release_manifest, capture_mode, host_inputs, manual_content, publisher_run, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.source_registry import REPO_ROOT, read_json
from scripts.acquisition.tests import test_manual_host_run
from scripts.acquisition.tests.test_capture_mode import Crash, World
from scripts.acquisition.tests.test_manual_host_run import TAG, ManualHost, evidence_problems, free_space
from scripts.ingestion import registry
from tests.support import check

isolated_environment = test_manual_host_run.isolated_environment
FILE_TAG = "seed-hhs-hospital-capacity-20261230"
NAME = "rows.csv"
ADDRESS = f"{transport.RELEASE_DOWNLOAD_PREFIX}{FILE_TAG}/{NAME}"
BODY = b"hospital_pk,collection_week,ccn\n010001,2020/08/02,010001\n"
PAGE = b"<!DOCTYPE html><html><body>Page not found</body></html>"
COLLECTION = "hhs/hospital_capacity"
FIRST_SNAPSHOT = "HHS__20260924T183908Z__75a81524d9344b1f9b93d4d9cf3fe5a5"
FIRST_ADDRESS = "https://healthdata.gov/api/v3/views/anag-cw7u/export.csv"
PUBLISHED_AT = "https://healthdata.gov/api/views/anag-cw7u/rows.csv?accessType=DOWNLOAD"
SNAPSHOT = "HHS__20260924T183908Z__b3ef37e7e8d9888ff241caab83ec43be"
MONTHLY = {"RUN_ID": "ingestion_0a1b2c3e", "PUBLISHER_RUN_KIND": "monthly"}


HOSTS = ["api.example.invalid", "files.example.invalid", "unused.example.invalid"]


def two_host_queue() -> bytes:
    return step.encode({"queue": [{"disposition": "api", "mode": "file", "snapshot_id": host, "url": f"https://{host}/x"} for host in HOSTS[:2]]})


def test_hosts_file_keeps_the_approved_list_and_binds_the_new_queue() -> None:
    queue = two_host_queue()
    approved = {"hosts": HOSTS, "hosts_sha256": transport.hosts_digest(HOSTS), "queue_sha256": "0" * 64}
    document = json.loads(step.rewrite_hosts(approved, queue))
    check(document["hosts"] == HOSTS and document["hosts_sha256"] == transport.hosts_digest(HOSTS), "host list kept")
    check(document["queue_sha256"] == hashlib.sha256(queue).hexdigest(), "binds the new queue")


def test_hosts_file_that_misses_a_queue_host_is_refused() -> None:
    short = [HOSTS[0]]
    with pytest.raises(ValueError, match="hosts the queue needs"):
        step.rewrite_hosts({"hosts": short, "hosts_sha256": transport.hosts_digest(short), "queue_sha256": "0" * 64}, two_host_queue())


def first_unit() -> tuple[dict, dict]:
    """The retired unit that captured the file from the publisher, whose completion records the set may hold."""
    unit = {
        "bytes": len(BODY),
        "disposition": "direct_download",
        "flags": [],
        "mode": "file",
        "pages": 1,
        "route": "publisher_url",
        "snapshot_id": FIRST_SNAPSHOT,
        "source_id": "HHS",
        "url": FIRST_ADDRESS,
    }
    return unit, {"mode": "file"}


def file_unit(body: bytes = BODY) -> tuple[dict, dict]:
    unit = {
        "bytes": len(body),
        "disposition": "approved_manual",
        "flags": [],
        "mode": "release_file",
        "pages": 1,
        "route": "project_release",
        "snapshot_id": SNAPSHOT,
        "source_id": "HHS",
        "url": ADDRESS,
    }
    template = {
        "expected_sha256": hashlib.sha256(body).hexdigest(),
        "export_selections": {},
        "governance": {
            "access_class": "public",
            "contains_phi": False,
            "contains_pii": False,
            "credential_reference": None,
            "credentials_required": False,
            "license_or_terms_url": "https://www.usa.gov/government-works",
            "use_restrictions": ["U.S. government work."],
        },
        "measurement_periods": [
            {"label": None, "start_date": None, "end_date": None, "period_type": "unknown", "source_basis": "unknown", "target_alignment": "unknown"}
        ],
        "publisher": "U.S. Department of Health and Human Services",
        "release": {
            "advertised_history": None,
            "dataset_version": None,
            "observed_history": None,
            "publisher_release_label": None,
            "publisher_updated_at": None,
            "release_date": None,
            "revision_status": "unknown",
        },
        "scope": committed()[2]["receipt_template"]["scope"],
    }
    spec = {
        "expected_format": "csv",
        "first_capture": {"snapshot_id": FIRST_SNAPSHOT, "unit_sha256": capture_mode.unit_key_of(*first_unit())},
        "mode": "release_file",
        "receipt_template": template,
        "source_id": "HHS",
        "stored_data_files": [NAME],
    }
    return unit, spec


class FileHost(ManualHost):
    """The manual host with one retired file in a release of its own, and the CMS archives NUMBERS in the seed release."""

    def __init__(self, tmp_path: Path, numbers: tuple[int, ...] = (), body: bytes = BODY, size: int | None = None) -> None:
        super().__init__(tmp_path, list(numbers))
        self.file, self.file_spec = file_unit(body)
        self.file["bytes"] = size or len(body)
        self.units.append((self.file, self.file_spec, NAME, body))
        self.world.units.append(self.file)
        self.release.assets[NAME] = body
        specs = json.loads((self.bundle / "capture_specs.json").read_text(encoding="utf-8"))["specs"]
        self.world.write_inputs(specs | {SNAPSHOT: self.file_spec})
        (self.bundle / "hosts.json").replace(self.bundle / "publisher_hosts_scope.json")
        self.write_manifest()
        self.write_release()
        self.relock()

    def write_release(self, **changes: Any) -> None:
        """The release manifest that the project's own builder writes for the synthetic queue."""
        if not hasattr(self, "file"):
            return super().write_release(**changes)
        specs = json.loads((self.bundle / "capture_specs.json").read_text(encoding="utf-8"))
        document = json.loads(build_release_manifest.build((self.bundle / "queue.json").read_bytes(), specs, TAG)) | changes
        (self.seed / host_inputs.RELEASE_MANIFEST).write_text(json.dumps(document))
        return None

    def fresh_checkout(self) -> None:
        """The next run starts from the code archive again, so nothing that an earlier run downloaded is in the seed folder."""
        shutil.rmtree(self.seed / "manual_units")

    def asked_for_file(self) -> list[str]:
        return [url for url in self.release.asked if url.endswith(NAME)]

    def file_key(self) -> str:
        return capture_mode.unit_key_of(self.file, self.file_spec)

    def completions(self) -> list[dict[str, Any]]:
        names = sorted(self.world.bucket.names(f"raw/ingestion_units/{self.file_key()}/"))
        return [json.loads(self.world.bucket.objects[name][1]) for name in names]

    def hold_first_capture(self, name: str = "manifest.json") -> str:
        """Put the storage manifest of the publisher's first capture at the bucket root, where the present set has it, or another record of that folder."""
        key = f"{COLLECTION}/manifests/capture_id={FIRST_SNAPSHOT}/{FIRST_SNAPSHOT}/{'a' * 64}/{name}"
        self.world.bucket.objects[key] = ("root-first", b"{}", {})
        self.world.bucket.versions.append({"Key": key, "VersionId": "root-first", "LastModified": datetime(2026, 9, 28, tzinfo=UTC)})
        return key

    def written_beside_the_run(self, written: int, run_id: str) -> set[str]:
        """The objects written after the first WRITTEN versions that are no object of the run itself."""
        return {item["Key"] for item in self.world.bucket.versions[written:] if not item["Key"].startswith(f"raw/{record.RUNS_FOLDER}{run_id}/")}


@pytest.fixture
def host(tmp_path: Path) -> FileHost:
    return FileHost(tmp_path)


def byte_shares(lines: list[dict[str, Any]]) -> int:
    """The bytes that the run's lanes, which all start at once here, may read together."""
    return sum(line["byte_share"] for line in lines if "byte_share" in line)


def receipt_of(host: FileHost) -> dict[str, Any]:
    [done] = host.completions()
    return dict(json.loads(host.world.bucket.objects[done["receipt"]["key"]][1]))


def test_a_new_set_takes_the_file_from_its_own_release_and_stores_it_under_raw(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    host = FileHost(tmp_path, (1,))
    host.run(monkeypatch)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    check([line["evidence_problems"] for line in lines if "evidence_problems" in line] == [0], "the evidence check passed")
    check(host.asked_for_file()[0] == ADDRESS and len(host.asked_for_file()) == 2, f"one download of the file: {host.asked_for_file()}")
    check(any(f"/{TAG}/" in url for url in host.release.asked), "the CMS archive keeps the address of its own tag")
    [done] = host.completions()
    [stored] = done["data_objects"]
    check(stored["key"].startswith(f"raw/{COLLECTION}/datasets/") and stored["stored_file_name"] == NAME, f"the file is stored under raw: {stored['key']}")
    check(host.world.bucket.objects[stored["key"]][1] == BODY, "the stored bytes are the bytes of the release")
    downloads = sum(len(body) for *_, body in host.units)
    check(byte_shares(lines) == capture_mode.BYTE_CAP - downloads, "the lanes get the run's byte cap less the bytes of both downloads")


def test_the_receipt_names_the_release_and_claims_no_download_from_the_publisher(host: FileHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    receipt = receipt_of(host)
    acquisition = receipt["acquisition"]
    check(acquisition["requested_url"] == ADDRESS, f"the receipt names the release address: {acquisition['requested_url']}")
    check(acquisition["resolved_url"] is None and acquisition["http_status"] is None, "it claims no answer of a server")
    check('"text/csv"' in json.dumps(receipt), "the receipt names the media type")
    stored = json.loads(receipt["lineage"]["extraction_or_query"])["scope"]
    for words in (ADDRESS, PUBLISHED_AT, "Sep 24 2026", "Dec 10 2026", "not from the publisher"):
        check(words in stored, f"the stored lineage says {words}: {stored}")
    check(not any("healthdata.gov" in str(value) for value in acquisition.values()), "the publisher's address is in no field of the acquisition")
    check(host.world.site.asked and not any("healthdata.gov" in url for url in host.world.site.asked), "the publisher was not asked for the file")


@pytest.mark.parametrize("change,words", [(BODY[:-1] + b"X", "digest"), (BODY + b"X", "size")])
def test_a_file_of_another_size_or_digest_is_refused_before_any_capture(host: FileHost, monkeypatch: pytest.MonkeyPatch, change: bytes, words: str) -> None:
    host.release.assets[NAME] = change
    with pytest.raises(publisher_run.PublisherError, match=f"{NAME} differs from the release manifest {words}"):
        host.run(monkeypatch)
    check(not host.world.bucket.versions and not host.world.site.asked, "nothing was stored and no publisher was asked")
    check(not list(host.seed.glob(f"manual_units/*/{NAME}")), "the refused file is not in the seed folder")


def test_a_web_page_in_place_of_the_file_is_refused_before_any_capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The release serves the bytes that the manifest names, but they are a web page."""
    host = FileHost(tmp_path, body=PAGE)
    with pytest.raises(publisher_run.PublisherError, match="html_instead_of_data"):
        host.run(monkeypatch)
    check(not host.world.bucket.versions and not host.world.site.asked, "nothing was stored and no publisher was asked")


@pytest.mark.parametrize(
    "change,words",
    [
        ({"tag": "seed/other"}, "has an unusable release tag"),
        ({"tag": TAG}, "has an address other than its release download address"),
        ({"url": f"https://example.org/{FILE_TAG}/{NAME}"}, "has an address other than its release download address"),
    ],
    ids=["unusable_tag", "tag_of_another_release", "other_host"],
)
def test_an_asset_whose_address_is_not_that_of_its_own_tag_is_refused_before_any_request(
    host: FileHost, monkeypatch: pytest.MonkeyPatch, change: dict[str, str], words: str
) -> None:
    path = host.seed / host_inputs.RELEASE_MANIFEST
    document = json.loads(path.read_text(encoding="utf-8"))
    [asset] = document["assets"]
    asset |= change
    path.write_text(json.dumps(document))
    with pytest.raises(publisher_run.PublisherError, match=words):
        host.run(monkeypatch)
    check(host.release.asked == [] and not host.world.bucket.versions, "nothing was requested or stored")


@pytest.mark.parametrize("change", [{"sha256": "0" * 64}, {"bytes": len(BODY) + 1}], ids=["digest", "size"])
def test_the_content_check_refuses_a_file_that_its_unit_does_not_describe(tmp_path: Path, change: dict[str, Any]) -> None:
    (tmp_path / NAME).write_bytes(BODY)
    binding = manual_content.seed_binding(*file_unit()) or {}
    check(manual_content.accept("release_file", tmp_path / NAME, NAME, manual_content.Scopes(), binding) == {}, "the file of the unit is accepted")
    with pytest.raises(manual_content.ContentRefusal, match="contract_failed"):
        manual_content.accept("release_file", tmp_path / NAME, NAME, manual_content.Scopes(), binding | change)


@pytest.mark.parametrize("case", ["web_page", "no_binding"])
def test_the_content_check_refuses_a_page_and_a_file_without_a_record_of_its_digest(tmp_path: Path, case: str) -> None:
    body = PAGE if case == "web_page" else BODY
    (tmp_path / NAME).write_bytes(body)
    binding = manual_content.seed_binding(*file_unit(body)) if case == "web_page" else None
    with pytest.raises(manual_content.ContentRefusal, match="contract_failed"):
        manual_content.accept("release_file", tmp_path / NAME, NAME, manual_content.Scopes(), binding)


def test_a_specification_without_a_digest_is_refused() -> None:
    unit, spec = file_unit()
    del spec["receipt_template"]["expected_sha256"]
    with pytest.raises(manual_content.ManualUnitError, match="records no digest of its file"):
        manual_content.seed_binding(unit, spec)


def test_an_absent_release_names_its_address_and_the_next_step(host: FileHost, monkeypatch: pytest.MonkeyPatch) -> None:
    del host.release.assets[NAME]
    with pytest.raises(publisher_run.PublisherError, match="http_404") as caught:
        host.run(monkeypatch)
    check(ADDRESS in str(caught.value), f"the address: {caught.value}")
    check("publish the release" in str(caught.value) and "start the run again" in str(caught.value), f"the next step: {caught.value}")
    check(not host.world.bucket.versions and not host.world.site.asked, "nothing was stored and no publisher was asked")


@pytest.mark.parametrize("changes", [{"RUN_ID": "ingestion_0a1b2c3e"}, MONTHLY], ids=["bootstrap", "monthly"])
def test_a_later_run_of_a_new_set_neither_asks_for_the_file_nor_marks_it_stale(
    host: FileHost, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], changes: dict[str, str]
) -> None:
    host.run(monkeypatch)
    host.fresh_checkout()
    del host.release.assets[NAME]
    capsys.readouterr()
    asked, written = len(host.asked_for_file()), len(host.world.bucket.versions)
    host.run(monkeypatch, **changes)
    run = host.run_record(changes["RUN_ID"])
    check(evidence_problems(capsys) == 0 and len(host.asked_for_file()) == asked, "the run passes and does not ask for the file")
    check(host.file_key() in run["units"]["skipped_complete"], f"the unit is complete: {run['units']}")
    check(not run.get("stale_units") and not run.get("missing_units"), f"nothing is stale or missing: {run}")
    extra = host.written_beside_the_run(written, changes["RUN_ID"])
    check(extra == set() and len(host.completions()) == 1, f"no second copy and no changed record: {extra}")


@pytest.mark.parametrize("changes", [{"RUN_ID": "ingestion_0a1b2c3d"}, MONTHLY], ids=["bootstrap", "monthly"])
@pytest.mark.parametrize("held", ["bucket_root", "raw"])
def test_a_set_that_holds_the_publishers_copy_asks_for_nothing_and_changes_nothing(
    host: FileHost, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], held: str, changes: dict[str, str]
) -> None:
    """The present set: its bucket root or its raw folder has the copy that the publisher served. The release is not there."""
    del host.release.assets[NAME]
    if held == "bucket_root":
        host.hold_first_capture()
    else:
        store_first_unit(host, monkeypatch)
    if changes is MONTHLY:
        host.world.bucket.objects[publisher_run.bootstrap_key("raw/", "ingestion_0a1b2c30")] = ("v-bootstrap", b"{}", {})
        host.world.bucket.versions.append(
            {"Key": publisher_run.bootstrap_key("raw/", "ingestion_0a1b2c30"), "VersionId": "v-bootstrap", "LastModified": datetime(2026, 9, 28, tzinfo=UTC)}
        )
    before = dict(host.world.bucket.objects)
    capsys.readouterr()
    host.run(monkeypatch, **changes)
    run = host.run_record(changes["RUN_ID"])
    check(evidence_problems(capsys) == 0 and host.asked_for_file() == [], "the run passes and does not ask for the file")
    check(host.completions() == [] and run["stale_units"] == [] and run["missing_units"] == [], f"no record of the unit: {run['stale_units']}")
    check(run["manual_counts"]["kept"] == 1, f"the run record says that the unit keeps its first capture: {run['manual_counts']}")
    added = {key for key in host.world.bucket.objects.keys() - before.keys() if COLLECTION in key or host.file_key() in key}
    check(added == set() and all(host.world.bucket.objects[key] == value for key, value in before.items()), f"no copy, no changed object: {added}")


@pytest.mark.parametrize("name", ["redaction_manifest.json", "retired_versions.json"])
def test_a_first_capture_whose_manifest_is_gone_does_not_count_when_another_record_stays(host: FileHost, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    host.hold_first_capture(name)
    host.run(monkeypatch)
    check(host.asked_for_file() != [] and len(host.completions()) == 1, "the run takes the file from its release and completes the unit")


def test_a_set_that_holds_the_file_needs_no_disk_space_for_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The share of each process has room for the small unit and not for the copies of a file of the real size."""
    host = FileHost(tmp_path, size=481_497_539)
    del host.release.assets[NAME]
    host.hold_first_capture()
    free_space(monkeypatch, 3 * 2**30)
    host.run(monkeypatch)
    check(host.run_record()["manual_counts"]["kept"] == 1, "the run keeps the capture of the set")


def store_first_unit(host: FileHost, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the retired unit against the publisher as it was, in the host's own bucket, so its completion record stands under ``raw/``."""
    unit, _ = first_unit()
    folder = host.code.parent / "first"
    folder.mkdir()
    world = World(folder, ["a.csv"])
    world.units, world.bucket = [unit], host.world.bucket
    world.bodies.clear()
    world.bodies[FIRST_ADDRESS] = BODY
    template = {name: value for name, value in host.file_spec["receipt_template"].items() if name != "expected_sha256"}
    world.write_inputs(
        {
            FIRST_SNAPSHOT: {
                "expected_format": "csv",
                "mode": "file",
                "stored_data_files": [NAME],
                "receipt_template": template | {"mode": "file", "role": "data", "source_id": "HHS"},
            }
        }
    )
    result = world.run()
    check(len(result["units"]["completed"]) == 1, f"the publisher's copy is stored: {result['units']}")


def test_an_interrupted_capture_does_not_count_as_a_copy_the_set_holds(host: FileHost, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first run stores the file and stops before its completion record. The next run captures the file again and completes it."""
    host.world.bucket.crash_on_prefix = f"raw/ingestion_units/{host.file_key()}/"
    with pytest.raises(Crash):
        host.run(monkeypatch)
    check(host.completions() == [] and any(COLLECTION in key for key in host.world.bucket.names("raw/")), "objects without a completion record")
    host.fresh_checkout()
    host.run(monkeypatch, RUN_ID="ingestion_0a1b2c3e")
    check(len(host.completions()) == 1, "the next run completes the unit")


def test_a_host_without_room_for_the_file_is_refused_before_the_download(host: FileHost, monkeypatch: pytest.MonkeyPatch) -> None:
    free_space(monkeypatch, len(BODY))
    with pytest.raises(publisher_run.PublisherError, match="free disk"):
        host.run(monkeypatch)
    check(host.asked_for_file() == [], "the file was not asked for")


BASELINE = REPO_ROOT / "config/acquisition/baseline_run"
SEED = REPO_ROOT / "config/acquisition/bootstrap_seed"
DIGEST = "b3ef37e7e8d9888ff241caab83ec43be7e26be3c592a5a4e120acbf541edea7f"


def committed() -> tuple[dict, dict, dict]:
    """The tracked queue, and its one release file unit with the specification of that unit."""
    queue, specs = read_json(BASELINE / "queue.json"), read_json(BASELINE / "capture_specs.json")["specs"]
    [unit] = [unit for unit in queue["queue"] if unit["mode"] == "release_file"]
    return queue, unit, specs[unit["snapshot_id"]]


def test_the_tracked_queue_holds_the_hospital_capacity_file_as_one_release_file_unit() -> None:
    queue, unit, spec = committed()
    check(unit == file_unit()[0] | {"bytes": 481_497_539}, f"the unit names the release address and its size: {unit}")
    check(spec["receipt_template"]["expected_sha256"] == DIGEST and spec["stored_data_files"] == [NAME], "the specification binds the digest and the name")
    [first] = [item["unit"] for item in queue["derived_from"]["retired_units"]["units"] if item["unit"]["snapshot_id"] == FIRST_SNAPSHOT]
    wanted = {"snapshot_id": FIRST_SNAPSHOT, "unit_sha256": capture_mode.unit_key_of(first, {"mode": "file"})}
    check(spec["first_capture"] == wanted, f"it names the publisher's capture that a set may hold: {spec['first_capture']}")


def test_the_receipt_text_of_the_tracked_unit_says_where_the_file_comes_from() -> None:
    _, unit, spec = committed()
    template = spec["receipt_template"]
    for words in (unit["url"], PUBLISHED_AT, "Sep 24 2026", "Dec 10 2026", "not from the publisher"):
        check(words in template["scope"], f"the scope says {words}: {template['scope']}")
    check(template["publisher"] == "U.S. Department of Health and Human Services", f"the first publisher is named: {template['publisher']}")
    check(template["governance"]["license_or_terms_url"] == "https://www.usa.gov/government-works", "the licence statement has its address")


def test_the_tracked_release_manifest_gives_the_file_a_release_of_its_own_and_leaves_the_archives_as_they_are() -> None:
    _, unit, _ = committed()
    document = read_json(SEED / host_inputs.RELEASE_MANIFEST)
    own = [item for item in document["assets"] if "tag" in item]
    check(document["tag"] == "seed-main-hai-pdc-20261120" and len(document["assets"]) == 35 and len(own) == 1, "34 archives and one release file")
    path = f"manual_units/{unit['snapshot_id']}/{NAME}"
    check(own[0] == {"bytes": 481_497_539, "name": NAME, "path": path, "sha256": DIGEST, "tag": FILE_TAG, "url": ADDRESS}, f"{own}")


def test_a_step_without_release_files_takes_exactly_the_unit_and_its_route_out_of_the_budgets() -> None:
    """The expected budgets are counted from the units that stay, not with the code of the step."""
    before, unit, _ = committed()
    queue_bytes, specs_bytes = step.add((BASELINE / "queue.json").read_bytes(), (BASELINE / "capture_specs.json").read_bytes(), files=())
    after = json.loads(queue_bytes)
    units = [item for item in before["queue"] if item != unit]
    check(after["queue"] == units and unit["snapshot_id"] not in json.loads(specs_bytes)["specs"], "only the release file unit left")
    attempts = before["budgets"]["max_primary_attempts"] * len(units) // len(before["queue"])
    counted = {
        "acquisition_units": len(units),
        "pages_recorded": sum(item["pages"] for item in units),
        "recorded_bytes": sum(item["bytes"] for item in units),
        "max_primary_attempts": attempts,
        "units_by_route": dict(sorted(Counter(item["route"] for item in units).items())),
    }
    check(unit["route"] not in counted["units_by_route"], "the route had one unit, so it leaves the budgets")
    check(after["budgets"] == before["budgets"] | counted, f"the budgets follow and the others stay: {after['budgets']}")


def test_a_second_run_of_the_step_that_adds_release_files_changes_nothing() -> None:
    files = (BASELINE / "queue.json").read_bytes(), (BASELINE / "capture_specs.json").read_bytes()
    check(step.add(*files) == files, "the tracked queue and specifications are what the step gives")


@pytest.mark.parametrize("stop_at", ["queue.json", "capture_specs.json", "queue.lock.json", "publisher_hosts_scope.json"])
def test_a_stop_during_any_write_leaves_whole_files_and_the_rerun_gives_the_tracked_bundle(
    stop_at: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step starts on the bundle without the release file and stops while it writes STOP_AT: a direct write leaves half the new bytes on disk, and a write
    through a temporary file stops before that file replaces STOP_AT. Every file must still parse afterwards, and a rerun must give the tracked bundle."""
    names = ["queue.json", "capture_specs.json", "queue.lock.json", "publisher_hosts_scope.json"]
    for name in names:
        shutil.copyfile(BASELINE / name, tmp_path / name)
    queue, unit, _ = committed()
    specs = read_json(BASELINE / "capture_specs.json")
    queue["queue"] = [item for item in queue["queue"] if item != unit]
    queue["budgets"] = step.budgets_without(queue["budgets"], [unit])
    del queue["derived_from"][step.KEY], specs["specs"][unit["snapshot_id"]]
    (tmp_path / "queue.json").write_bytes(step.encode(queue))
    (tmp_path / "capture_specs.json").write_bytes(step.encode(specs))

    class Stopped(BaseException):
        """The process dies here."""

    real_write_bytes, real_replace = Path.write_bytes, os.replace

    def write_bytes(self: Path, data: bytes) -> int:
        if self.name == stop_at:
            real_write_bytes(self, data[: len(data) // 2])
            raise Stopped
        return real_write_bytes(self, data)

    def replace(source: str | Path, target: str | Path) -> None:
        if Path(target).name == stop_at:
            raise Stopped
        real_replace(source, target)

    monkeypatch.setattr(sys, "argv", ["add_release_files", "--root", str(tmp_path)])
    with monkeypatch.context() as patch:
        patch.setattr(Path, "write_bytes", write_bytes)
        patch.setattr(os, "replace", replace)
        with pytest.raises(Stopped):
            step.main()
    for name in names:
        json.loads((tmp_path / name).read_bytes())
    check(sorted(path.name for path in tmp_path.iterdir()) == sorted(names), f"no temporary file stays: {sorted(tmp_path.iterdir())}")
    step.main()
    for name in names:
        check((tmp_path / name).read_bytes() == (BASELINE / name).read_bytes(), f"the rerun gives the tracked {name}")


def test_the_step_refuses_a_file_whose_first_unit_the_queue_does_not_record_as_retired() -> None:
    queue = read_json(BASELINE / "queue.json")
    retired = queue["derived_from"]["retired_units"]
    retired["units"] = [item for item in retired["units"] if item["unit"]["snapshot_id"] != FIRST_SNAPSHOT]
    with pytest.raises(ValueError, match="does not record HHS__20260924T183908Z__\\w+ as a retired unit"):
        step.add(json.dumps(queue).encode(), (BASELINE / "capture_specs.json").read_bytes())


def test_the_registry_has_a_unit_for_the_capacity_table_and_no_gap() -> None:
    check("hhs_capacity_csv" not in read_json(REPO_ROOT / "config/ingestion/collections.json")["gaps"], "the gap entry is gone")
    found = {item["unit"] for item in read_json(REPO_ROOT / registry.AUTHORED["unit_golden"])["units"]}
    check(SNAPSHOT in found, "the registry's own unit list names the unit")


def test_checking_the_file_reads_it_in_blocks(tmp_path: Path) -> None:
    """The three checks of the file on the host and in the builder hold far less than the file in memory."""
    size = 64 * 2**20
    body = b"hospital_pk\n" + b"1" * (size - 12)
    folder = tmp_path / "manual_units" / SNAPSHOT
    folder.mkdir(parents=True)
    (folder / NAME).write_bytes(body)
    digest = hashlib.sha256(body).hexdigest()
    del body
    item = {"name": NAME, "path": f"manual_units/{SNAPSHOT}/{NAME}", "bytes": size, "sha256": digest}
    tracemalloc.start()
    try:
        check(host_inputs.asset_problem(tmp_path, item) is None, "the seed check accepts the file")
        check(manual_content.accept("release_file", folder / NAME, NAME, manual_content.Scopes(), {"sha256": digest, "bytes": size}) == {}, "accepted")
        check(build_release_manifest.file_problems({"assets": [item]}, folder) == [], "the builder's comparison accepts the file")
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    check(peak < size // 8, f"the peak is far below the size of the file: {peak}")
