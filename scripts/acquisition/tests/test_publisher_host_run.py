"""The publisher job's entry point on the host: it builds its workspace from the tracked inputs in the code archive, checks them and runs capture mode.

Every case runs ``publisher_run.main`` over a code root that holds a synthetic ``config/acquisition/baseline_run/`` bundle with its lock and a synthetic
bootstrap seed folder, with the bucket, the identity call and the publisher replaced by the stand-ins of the capture mode cases. Those stand-ins live in
memory, so each lane runs in this process (``inline_lanes``); ``test_publisher_lanes`` starts real lane processes. No AWS call and no request leaves the
machine.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import threading
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts.acquisition import capture_mode, check_baseline_run, collection_layout, manual_stale, publisher_lanes, publisher_run, s3_store, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.tests.test_capture_mode import BASE_TIME, Bucket, World, csv_body
from scripts.acquisition.tests.test_manual_stale import plant_manifest
from scripts.acquisition.tests.test_task_keys import ACCOUNT, ROLE, TASK_IDENTITY
from scripts.acquisition.tests.test_task_owners import BUCKET, TASK_DATA_KEY, opener
from tests.support import check

RUN_ID = "ingestion_0a1b2c3d"
CODE_SHA = "c" * 64
TRACKED_INPUT = "data/acquisition_planning/tracked_plan_input.json"
SEED_FILES = {
    "mmd_browser_history/mmd_data.csv": ("data/datasets/historical_acquisition/mmd_browser_history/d1/captures/MMD/c1/raw/mmd_data.csv", b"id,value\n1,2\n"),
    "mmd_references/countynames.tsv": ("data/e2e/mmd_api_comparison/20260925/references/countynames.tsv", b"fips\tname\n01001\tAutauga\n"),
    "structure_history/county_adjacency2010.txt": (
        "data/datasets/historical_acquisition/structure_history/jobs/a/captures/ADJ/b/raw/county_adjacency2010.txt",
        b"\xe9\n",
    ),
}


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The capture mode cases' isolation: the real collection routes, no approved hosts file left in the environment and the raw root."""
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")


POINTER = b"version https://git-lfs.github.com/spec/v1\noid sha256:" + b"a" * 64 + b"\nsize 14\n"


class Cloud:
    """The identity call and the bucket behind one client factory. ``calls`` names every service a client was made for."""

    def __init__(self, bucket: Bucket) -> None:
        self.bucket = bucket
        self.calls: list[str] = []

    def factory(self, service: str, _region: str) -> Any:
        self.calls.append(service)
        return self if service == "sts" else self.bucket

    def get_caller_identity(self) -> dict:
        return TASK_IDENTITY


def inline_lanes(factory: Any, stand_in: transport.ReviewedTransport) -> publisher_lanes.LaneRunner:
    """Run each lane in this process, one at a time, because one capture run owns its process."""
    one_at_a_time = threading.Lock()

    def run(spec: Path, environment: Mapping[str, str], _cutoff: float) -> int:
        with one_at_a_time:
            publisher_lanes.run_lane(spec, environment, factory, stand_in, publisher_lanes.log_line)
        return 0

    return run


class Host:
    """A code root with the tracked bundle, its lock and the seed folder, a bucket, a publisher stand-in and the task environment."""

    def __init__(self, tmp_path: Path, names: list[str]) -> None:
        self.code = tmp_path / "code"
        self.bundle = self.code / "config/acquisition/baseline_run"
        self.seed = self.code / "config/acquisition/bootstrap_seed"
        self.bundle.mkdir(parents=True)
        self.seed.mkdir(parents=True)
        self.workspace = tmp_path / "workspace"
        self.world = World(self.bundle, names)
        (self.bundle / "hosts.json").rename(self.bundle / "publisher_hosts_scope.json")
        tracked = self.bundle / "plan_inputs" / TRACKED_INPUT
        tracked.parent.mkdir(parents=True)
        tracked.write_bytes(b'{"tracked": true}\n')
        expected = sorted([TRACKED_INPUT, *(plan for plan, _ in SEED_FILES.values())])
        (self.bundle / "expected_plan_inputs.json").write_text(json.dumps({"expected_plan_inputs": expected}))
        for path, (_, body) in SEED_FILES.items():
            (self.seed / path).parent.mkdir(parents=True, exist_ok=True)
            (self.seed / path).write_bytes(body)
        self.write_manifest()
        self.relock()
        self.cloud = Cloud(self.world.bucket)
        self.links_of: Any = None

    def write_manifest(self, **changes: Any) -> None:
        queue = hashlib.sha256((self.bundle / "queue.json").read_bytes()).hexdigest()
        files = [{"path": path, "plan_input": plan, "sha256": hashlib.sha256(body).hexdigest()} for path, (plan, body) in SEED_FILES.items()] + [
            {"path": "manual_units/HUD_XLSX__x/crosswalk.csv", "unit": "HUD_XLSX__x", "sha256": None}
        ]
        document = {"kind": "bootstrap_seed_manifest", "queue_sha256": queue, "files": files} | changes
        (self.seed / "manifest.json").write_text(json.dumps(document))

    def relock(self) -> None:
        (self.bundle / "inputs.lock.json").write_bytes(check_baseline_run.build_lock(self.bundle))

    def environment(self, **changes: str) -> dict[str, str]:
        return {
            "RUN_ID": RUN_ID,
            "CODE_SHA256": CODE_SHA,
            "PUBLISHER_RUN_KIND": "bootstrap",
            "HAI_CAPTURE_ROOT": "raw/",
            "AWS_REGION": "us-west-2",
            "EXPECTED_ACCOUNT_ID": ACCOUNT,
            "TASK_ROLE_NAME": ROLE,
            "DATA_BUCKET_NAME": BUCKET,
            "DATA_KEY_ARN": TASK_DATA_KEY,
            "PUBLISHER_WORKSPACE": str(self.workspace),
        } | changes

    def run(self, monkeypatch: pytest.MonkeyPatch, **changes: str) -> None:
        monkeypatch.chdir(self.code)
        self.world.site.scratch = self.workspace / "scratch" / "lane_other"
        stand_in = opener(self.world.site)
        lanes = inline_lanes(self.cloud.factory, stand_in)
        publisher_run.main(self.environment(**changes), self.cloud.factory, stand_in, links_of=self.links_of, lane_runner=lanes)

    def untouched(self) -> bool:
        return self.cloud.calls == [] and not self.world.bucket.versions and not self.world.site.asked


@pytest.fixture
def host(tmp_path: Path) -> Host:
    return Host(tmp_path, ["a.csv", "b.csv"])


def refused(monkeypatch: pytest.MonkeyPatch, host: Host, match: str, **changes: str) -> str:
    with pytest.raises(publisher_run.PublisherError, match=match) as caught:
        host.run(monkeypatch, **changes)
    check(host.untouched(), "the refusal came before any cloud call, any write and any request")
    return str(caught.value)


def test_the_host_run_captures_from_the_tracked_bundle_and_a_second_run_sends_nothing(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    asked = len(host.world.site.asked)
    check(asked == 2, f"each of the two units is requested once: {asked}")
    first = json.loads(host.world.bucket.objects[record.run_record_key("raw/", RUN_ID)][1])
    check(first["code_sha256"] == CODE_SHA and first["recheck"] is False and first["root"] == "raw/", f"the run record names the code and the kind: {first}")
    check(first["bundle_sha256"] == json.loads((host.bundle / "inputs.lock.json").read_text())["bundle_sha256"], "the run record names the inputs bundle")
    check(len(first["units"]["completed"]) == 2, "both units completed")
    host.run(monkeypatch, RUN_ID="ingestion_0a1b2c3e")
    check(len(host.world.site.asked) == asked, "a second bootstrap run skips every unit with a completion record and sends no request")


def test_a_run_under_a_test_folder_writes_only_there_and_a_second_run_sends_nothing(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    root = "ingestion_test/ingestion_0a1b2c3d/"
    monkeypatch.setenv("HAI_CAPTURE_ROOT", root)
    host.run(monkeypatch, HAI_CAPTURE_ROOT=root)
    keys = host.world.bucket.names()
    check(keys and all(key.startswith(root) for key in keys), f"every object sits under the test folder: {sorted(keys)[:5]}")
    first = json.loads(host.world.bucket.objects[record.run_record_key(root, RUN_ID)][1])
    check(first["root"] == root and len(first["units"]["completed"]) == 2, f"the run record sits under the test folder and names its root: {first['root']}")
    asked = len(host.world.site.asked)
    host.run(monkeypatch, HAI_CAPTURE_ROOT=root, RUN_ID="ingestion_0a1b2c3e")
    check(len(host.world.site.asked) == asked, "a second run under the same test folder skips every unit")


def test_a_launch_root_that_differs_from_the_storage_path_root_is_refused_before_any_request(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    root = "ingestion_test/ingestion_0a1b2c3d/"
    with pytest.raises(Exception, match="differs from the capture root"):
        host.run(monkeypatch, HAI_CAPTURE_ROOT=root)
    check(not host.world.site.asked and not host.world.bucket.versions, "no request and no write happened")


def test_a_monthly_run_compares_every_unit_again(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    asked = len(host.world.site.asked)
    host.run(monkeypatch, RUN_ID="ingestion_0a1b2c3e", PUBLISHER_RUN_KIND="monthly")
    check(len(host.world.site.asked) == asked + 2, "a monthly run requests each unit again")
    second = json.loads(host.world.bucket.objects[record.run_record_key("raw/", "ingestion_0a1b2c3e")][1])
    check(second["recheck"] is True and len(second["units"]["unchanged"]) == 2, f"it finds both payloads unchanged: {second['units']}")


BOOTSTRAP_RUN = "ingestion_00000001"
RERUN_ID = "ingestion_0a1b2c3e"
MONTHLY_RUN = "ingestion_0a0a0a0a"
HTML = b"<html><body>Unavailable</body></html>"


def retry_changes(day: int, original: str = MONTHLY_RUN) -> dict[str, str]:
    """The environment of the retry of ``original`` on ``day``: its own run id, its kind, its original run and its day."""
    return {
        "RUN_ID": publisher_run.retry_run_id(original, day),
        "PUBLISHER_RUN_KIND": "retry",
        "PUBLISHER_ORIGINAL_RUN": original,
        "PUBLISHER_RETRY_DAY": str(day),
    }


def run_record_of(host: Host, run_id: str) -> dict[str, Any]:
    return dict(json.loads(host.world.bucket.objects[record.run_record_key("raw/", run_id)][1]))


def failed_month(host: Host, monkeypatch: pytest.MonkeyPatch, which: int = 1) -> str:
    """A bootstrap that captured every unit, then a monthly refresh in which one unit's publisher returns a page instead of data. Both units belong to one
    source, so a failure of the first pauses the second. Returns the URL of the failing unit."""
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    url = str(host.world.units[which]["url"])
    host.world.bodies[url] = HTML
    with pytest.raises(publisher_run.PublisherError):
        host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    return url


def test_a_retry_recaptures_a_unit_whose_monthly_refresh_failed_over_an_older_capture(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    url = failed_month(host, monkeypatch)
    failed = run_record_of(host, MONTHLY_RUN)["units"]["failed"]
    check(len(failed) == 1 and failed[0]["reason"] == "html_instead_of_data", f"the monthly refresh of the second unit failed: {failed}")
    asked = len(host.world.site.asked)
    host.world.bodies[url] = csv_body(999)
    host.run(monkeypatch, **retry_changes(2))
    check(len(host.world.site.asked) == asked + 1, "the retry asked for the failed unit only")
    units = run_record_of(host, retry_changes(2)["RUN_ID"])["units"]
    check([item["snapshot_id"] for item in units["changed"]] == [failed[0]["snapshot_id"]], f"the retry recaptured the failed unit: {units}")
    check(len(units["skipped_complete"]) == 1 and not units["failed"], f"the retry skipped the unit the monthly run completed: {units}")


def test_a_retry_also_takes_the_units_a_failure_paused_in_the_monthly_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    url = failed_month(host, monkeypatch, which=0)
    paused = run_record_of(host, MONTHLY_RUN)["units"]["paused_not_attempted"]
    check(len(paused) == 1, f"the failure of the first unit paused the second: {paused}")
    asked = len(host.world.site.asked)
    host.world.bodies[url] = csv_body(999)
    host.run(monkeypatch, **retry_changes(2))
    check(len(host.world.site.asked) == asked + 2, "the retry did not ask for both the failed unit and the paused one")
    units = run_record_of(host, retry_changes(2)["RUN_ID"])["units"]
    check(len(units["changed"]) + len(units["unchanged"]) == 2 and not units["skipped_complete"], f"the retry took both units: {units}")


def test_the_next_retry_day_skips_the_unit_the_earlier_day_recovered(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    url = failed_month(host, monkeypatch)
    host.world.bodies[url] = csv_body(999)
    host.run(monkeypatch, **retry_changes(2))
    asked = len(host.world.site.asked)
    host.run(monkeypatch, **retry_changes(3))
    check(len(host.world.site.asked) == asked, "day 2 asked for a unit that day 1 recovered")
    check(len(run_record_of(host, retry_changes(3)["RUN_ID"])["units"]["skipped_complete"]) == 2, "day 2 skipped both units")


def test_a_retry_that_fails_again_leaves_the_unit_for_the_next_day(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    url = failed_month(host, monkeypatch)
    with pytest.raises(publisher_run.PublisherError):
        host.run(monkeypatch, **retry_changes(2))
    asked = len(host.world.site.asked)
    host.world.bodies[url] = csv_body(999)
    host.run(monkeypatch, **retry_changes(3))
    check(len(host.world.site.asked) == asked + 1, "day 2 did not ask again for the unit that failed on day 1")


def test_a_retry_after_a_clean_month_skips_every_unit_and_compares_nothing(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    asked = len(host.world.site.asked)
    host.run(monkeypatch, **retry_changes(2))
    check(len(host.world.site.asked) == asked, "a retry requested a unit that the monthly run refreshed")
    second = run_record_of(host, retry_changes(2)["RUN_ID"])
    check(second["recheck"] is False and len(second["units"]["skipped_complete"]) == 2, f"it skips both units: {second['units']}")


def test_a_retry_whose_original_run_has_no_record_is_refused_before_any_request(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    asked = len(host.world.site.asked)
    with pytest.raises(publisher_run.PublisherError, match="original run"):
        host.run(monkeypatch, **retry_changes(2))
    check(len(host.world.site.asked) == asked, "a retry with no original run record asked for a unit")


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"PUBLISHER_ORIGINAL_RUN": ""}, "PUBLISHER_ORIGINAL_RUN"),
        ({"PUBLISHER_RETRY_DAY": ""}, "PUBLISHER_RETRY_DAY"),
        ({"PUBLISHER_RETRY_DAY": "0"}, "retry day"),
        ({"PUBLISHER_RETRY_DAY": "4"}, "retry day"),
        ({"PUBLISHER_RETRY_DAY": "1"}, "retry day"),
        ({"PUBLISHER_RETRY_DAY": "2.5"}, "retry day"),
        ({"PUBLISHER_RETRY_DAY": "2\n"}, "retry day"),
        ({"PUBLISHER_ORIGINAL_RUN": "latest"}, "original run"),
        ({"RUN_ID": "ingestion_0a1b2c3e"}, "run ID of that day"),
    ],
)
def test_a_retry_that_does_not_name_a_valid_original_run_and_day_is_refused_before_any_call(
    host: Host, monkeypatch: pytest.MonkeyPatch, changes: dict[str, str], match: str
) -> None:
    refused(monkeypatch, host, match, **(retry_changes(2) | changes))


@pytest.mark.parametrize("kind", ["bootstrap", "monthly"])
@pytest.mark.parametrize("name", ["PUBLISHER_ORIGINAL_RUN", "PUBLISHER_RETRY_DAY"])
def test_a_run_that_is_not_a_retry_refuses_the_retry_variables_before_any_call(host: Host, monkeypatch: pytest.MonkeyPatch, kind: str, name: str) -> None:
    value = MONTHLY_RUN if name == "PUBLISHER_ORIGINAL_RUN" else "1"
    refused(monkeypatch, host, name, PUBLISHER_RUN_KIND=kind, **{name: value})


def listing_host(host: Host, pages: dict[str, Any]) -> str:
    """Give the code root a reviewed listing source on the host of the first unit, and the job a stand-in reader of its index pages. Returns the host name."""
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname or ""
    row = {
        "source_id": "NEWSRC",
        "index_urls": [f"https://{name}/index/"],
        "file_pattern": r"new_\d{4}\.csv",
        "role": "data",
        "mode": "file",
        "path_prefixes": ["/index/"],
    }
    (host.code / "config/acquisition/listing_sources.json").write_text(json.dumps({"sources": [row]}))

    def links_of(url: str) -> list[dict[str, str]]:
        found = pages[url]
        if isinstance(found, Exception):
            raise found
        return list(found)

    host.links_of = links_of
    return name


def report_of(host: Host, run_id: str = MONTHLY_RUN) -> dict[str, Any]:
    key = f"raw/ingestion_runs/{run_id}/plan_rebuild/report.json"
    return dict(json.loads(host.world.bucket.objects[key][1]))


def test_a_monthly_run_writes_a_hold_report_of_the_new_files_and_adds_nothing(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname
    new = f"https://{name}/index/new_2026.csv"
    listing_host(host, {f"https://{name}/index/": [{"url": new, "label": "new"}]})
    queue = (host.bundle / "queue.json").read_bytes()
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    found = report_of(host)
    check([item["url"] for item in found["held"]] == [new] and found["known"] == 0, f"the report names the new file: {found}")
    check(f"raw/ingestion_runs/{MONTHLY_RUN}/plan_rebuild/report.txt" in host.world.bucket.objects, "the report is also stored as text for the owner")
    check(new not in [str(item) for item in host.world.site.asked], "the new file was requested")
    check((host.bundle / "queue.json").read_bytes() == queue, "the tracked queue changed")
    check(len(run_record_of(host, MONTHLY_RUN)["units"]["unchanged"]) == 2, "the monthly run refreshed only the units of the queue")


def test_only_a_monthly_run_writes_the_hold_report(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname
    listing_host(host, {f"https://{name}/index/": [{"url": f"https://{name}/index/new_2026.csv", "label": "new"}]})
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    check(not [key for key in host.world.bucket.objects if "plan_rebuild" in key], "a bootstrap run wrote a hold report")
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    host.run(monkeypatch, **retry_changes(2))
    reports = sorted(key for key in host.world.bucket.objects if "plan_rebuild" in key)
    check(all(f"/{MONTHLY_RUN}/" in key for key in reports) and len(reports) == 2, f"only the monthly run wrote its report: {reports}")


def test_an_index_page_that_cannot_be_read_is_named_in_the_report_and_never_fails_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname
    listing_host(host, {f"https://{name}/index/": OSError("down")})
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check(report_of(host)["unreached"] == [{"source_id": "NEWSRC", "url": f"https://{name}/index/", "reason": "index_unreadable"}], f"{report_of(host)}")


def calendar_host(host: Host) -> None:
    """Give the code root a release calendar whose one source has a last planned period of long ago, with the source of the queue as one with no calendar."""
    row = {"source_id": "OLDSRC", "title": "An old source", "period": "quarter", "interval_months": 3, "delay_days": 40}
    row["publisher_page"] = "https://data.example.gov/old"
    row["last_period"] = {"plans": ["old_plan.json"], "list": "batches", "year": "year", "quarter": "quarter"}
    undated = {"source_id": host.world.units[0]["source_id"], "title": "An ended source", "no_calendar": "The series ended."}
    (host.code / "config/acquisition/publisher_calendar.json").write_text(json.dumps({"sources": [row, undated]}))
    (host.code / "config/acquisition/old_plan.json").write_text(json.dumps({"source_id": "OLDSRC", "batches": [{"year": 2020, "quarter": 4}]}))


OLD_LINE = "An old source (OLDSRC): last planned 2020 Q4, now expected "


def test_the_report_names_the_sources_behind_their_calendar_and_its_log_line_counts_them(
    host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname
    listing_host(host, {f"https://{name}/index/": [{"url": f"https://{name}/index/new_2026.csv", "label": "new"}]})
    calendar_host(host)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    found = report_of(host)
    behind = found["behind"]
    check([(item["source_id"], item["last_planned"], item["due_since"]) for item in behind] == [("OLDSRC", "2020 Q4", "2021-05-10")], f"{found}")
    ended = host.world.units[0]["source_id"]
    check([item["source_id"] for item in found["no_calendar"]] == [ended] and len(found["held"]) == 1 and "not_read" not in found, f"{found}")
    text = host.world.bucket.objects[f"raw/ingestion_runs/{MONTHLY_RUN}/plan_rebuild/report.txt"][1].decode()
    check("Sources behind their calendar: 1." in text and OLD_LINE in text and "due since May 10 2021, https://data.example.gov/old" in text, text)
    check(f"An ended source ({ended}): no calendar. The series ended." in text, text)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if '"plan_rebuild"' in line]
    check(lines == [{"plan_rebuild": "written", "held": 1, "known": 0, "unreached": 0, "behind": 1}], f"{lines}")


@pytest.mark.parametrize(("broken", "body"), [("listing", "{"), ("calendar", "{"), ("calendar", '{"sources": []}'), ("page", "")])
def test_one_part_of_the_report_that_cannot_be_read_does_not_hide_the_other(host: Host, monkeypatch: pytest.MonkeyPatch, broken: str, body: str) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    name = urllib.parse.urlsplit(str(host.world.units[0]["url"])).hostname
    index = f"https://{name}/index/"
    listing_host(host, {index: OSError("down") if broken == "page" else [{"url": f"{index}new_2026.csv", "label": "new"}]})
    calendar_host(host)
    if broken != "page":
        (host.code / f"config/acquisition/{'listing_sources' if broken == 'listing' else 'publisher_calendar'}.json").write_text(body)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    found = report_of(host)
    text = host.world.bucket.objects[f"raw/ingestion_runs/{MONTHLY_RUN}/plan_rebuild/report.txt"][1].decode()
    check(found.get("not_read", []) == ([] if broken == "page" else [broken]), f"{found}")
    if broken == "calendar":
        check(len(found["held"]) == 1 and "behind" not in found and "The release calendar could not be read" in text, f"{found} {text}")
    else:
        check([item["source_id"] for item in found["behind"]] == ["OLDSRC"] and OLD_LINE in text, f"{found} {text}")
        check(len(found["unreached"]) == 1 if broken == "page" else "held" not in found and "The index pages could not be compared" in text, f"{found} {text}")


def test_a_code_root_without_the_reviewed_sources_still_runs_and_says_no_report_was_written(
    host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check('"plan_rebuild": "not_written"' in capsys.readouterr().out, "the run did not say that no report was written")
    check(not [key for key in host.world.bucket.objects if "plan_rebuild" in key], "a report was written without sources")


def bootstrap_marker(root: str = "raw/", run_id: str = RUN_ID) -> str:
    return f"{root}ingestion_runs/{run_id}/bootstrap.json"


def test_a_bootstrap_run_that_passes_leaves_its_bootstrap_record(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    body = json.loads(host.world.bucket.objects[bootstrap_marker()][1])
    check(body == {"kind": "bootstrap_run", "run_id": RUN_ID, "code_sha256": CODE_SHA}, f"the bootstrap record names its run and code: {body}")


@pytest.mark.parametrize("kind", ["monthly", "retry"])
def test_a_monthly_or_retry_run_on_a_root_with_no_bootstrap_record_is_refused_before_any_request(
    host: Host, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    changes = retry_changes(2) if kind == "retry" else {"PUBLISHER_RUN_KIND": kind}
    with pytest.raises(publisher_run.PublisherError, match="no bootstrap run record"):
        host.run(monkeypatch, **changes)
    check(not host.world.site.asked and not host.world.bucket.versions, f"a {kind} run asked for a unit or wrote an object")


def test_a_bootstrap_record_of_another_root_does_not_open_a_test_root(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    root = "ingestion_test/ingestion_0a1b2c3d/"
    asked = len(host.world.site.asked)
    with pytest.raises(publisher_run.PublisherError, match="no bootstrap run record"):
        host.run(monkeypatch, HAI_CAPTURE_ROOT=root, RUN_ID="ingestion_0a1b2c3e", PUBLISHER_RUN_KIND="monthly")
    check(len(host.world.site.asked) == asked, "a monthly run under a root with no bootstrap record asked for a unit")


def test_the_tracked_plan_inputs_and_the_seed_files_are_installed_as_real_files_in_the_code_root(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    check((host.code / TRACKED_INPUT).read_bytes() == b'{"tracked": true}\n', "a tracked plan input is copied to its path")
    for path, (plan, body) in SEED_FILES.items():
        target = host.code / plan
        check(target.is_file() and not target.is_symlink() and target.read_bytes() == body, f"{path} sits at its plan input path")
    check(
        (host.seed / "mmd_data.csv").exists() is False and (host.seed / "mmd_browser_history/mmd_data.csv").is_file(), "the seed folder itself is not changed"
    )


@pytest.mark.parametrize(
    "name", ["PUBLISHER_INPUTS_SHA256", "PUBLISHER_QUEUE_SHA256", "PUBLISHER_PRIOR_STATE", "PUBLISHER_RESUME_SOURCES", "PUBLISHER_REQUEST_SHA256"]
)
def test_a_launch_that_names_an_inputs_archive_or_a_prior_state_is_refused(host: Host, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    text = refused(monkeypatch, host, "inputs archive or a prior state", **{name: "a" * 64})
    check(name not in text and "a" * 64 not in text, f"the refusal names neither the variable's value nor a path: {text}")


@pytest.mark.parametrize("missing", ["RUN_ID", "CODE_SHA256", "PUBLISHER_RUN_KIND", "HAI_CAPTURE_ROOT", "DATA_BUCKET_NAME", "TASK_ROLE_NAME"])
def test_a_missing_variable_stops_the_job_before_any_call(host: Host, monkeypatch: pytest.MonkeyPatch, missing: str) -> None:
    monkeypatch.chdir(host.code)
    environment = host.environment()
    del environment[missing]
    with pytest.raises(publisher_run.PublisherError, match=missing):
        publisher_run.main(environment, host.cloud.factory, opener(host.world.site))
    check(host.untouched(), "nothing was called")


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"PUBLISHER_RUN_KIND": "weekly"}, "run kind"),
        ({"PUBLISHER_RUN_KIND": ""}, "PUBLISHER_RUN_KIND"),
        ({"HAI_CAPTURE_ROOT": "raw"}, "capture root"),
        ({"HAI_CAPTURE_ROOT": "lakehouse/"}, "capture root"),
        ({"HAI_CAPTURE_ROOT": "ingestion_test/t1/"}, "capture root"),
        ({"HAI_CAPTURE_ROOT": "raw/\n"}, "capture root"),
    ],
)
def test_a_run_kind_or_capture_root_the_launch_does_not_list_is_refused(
    host: Host, monkeypatch: pytest.MonkeyPatch, changes: dict[str, str], match: str
) -> None:
    refused(monkeypatch, host, match, **changes)


def test_a_changed_tracked_file_stops_the_run_before_any_request(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.bundle / "plan_inputs" / TRACKED_INPUT).write_bytes(b'{"tracked": false}\n')
    text = refused(monkeypatch, host, "tracked inputs differ from their lock")
    check("plan_inputs/" + TRACKED_INPUT in text, f"the changed file is named: {text}")


def test_a_file_the_lock_does_not_list_or_that_is_gone_stops_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.bundle / "extra.json").write_text("{}")
    refused(monkeypatch, host, "extra.json is not in the lock")
    (host.bundle / "extra.json").unlink()
    (host.bundle / "required_secrets.json").write_text("{}")
    host.relock()
    (host.bundle / "required_secrets.json").unlink()
    refused(monkeypatch, host, "required_secrets.json is missing")


def test_a_missing_or_unreadable_lock_stops_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.bundle / "inputs.lock.json").write_text("{not json")
    refused(monkeypatch, host, "tracked inputs differ from their lock")
    (host.bundle / "inputs.lock.json").unlink()
    refused(monkeypatch, host, "tracked inputs differ from their lock")


def test_a_lock_that_agrees_with_changed_files_but_not_with_its_own_digest_stops_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    lock = json.loads((host.bundle / "inputs.lock.json").read_text())
    lock["bundle_sha256"] = "0" * 64
    (host.bundle / "inputs.lock.json").write_text(json.dumps(lock))
    refused(monkeypatch, host, "bundle digest differs")


def test_a_missing_seed_file_stops_the_run_and_names_it(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "mmd_references/countynames.tsv").unlink()
    text = refused(monkeypatch, host, "mmd_references/countynames.tsv is missing")
    check("mmd_data.csv" not in text, f"only the missing file is named: {text}")


def test_a_refused_run_writes_nothing_into_the_code_root(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "mmd_references/countynames.tsv").unlink()
    refused(monkeypatch, host, "countynames.tsv is missing")
    check(not (host.code / "data").exists(), "neither a tracked plan input nor a seed file was copied before the check passed")
    document = json.loads((host.bundle / "expected_plan_inputs.json").read_text())
    document["expected_plan_inputs"].append("data/nowhere/missing.json")
    (host.bundle / "expected_plan_inputs.json").write_text(json.dumps(document))
    host.relock()
    (host.seed / "mmd_references/countynames.tsv").write_bytes(SEED_FILES["mmd_references/countynames.tsv"][1])
    refused(monkeypatch, host, "missing.json is not in the code root")
    check(not (host.code / "data").exists(), "an expected input without a home also stops the run before any copy")


def test_an_unresolved_lfs_pointer_stops_the_run_and_names_the_file(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "mmd_browser_history/mmd_data.csv").write_bytes(POINTER)
    refused(monkeypatch, host, "mmd_browser_history/mmd_data.csv is an unresolved LFS pointer")


def test_a_seed_file_that_differs_from_its_manifest_digest_stops_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "structure_history/county_adjacency2010.txt").write_bytes(b"\xe9 changed\n")
    refused(monkeypatch, host, "structure_history/county_adjacency2010.txt differs from the manifest digest")


def test_a_seed_entry_without_a_digest_or_with_another_size_stops_the_run(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    document = json.loads((host.seed / "manifest.json").read_text())
    document["files"][2]["sha256"] = None
    (host.seed / "manifest.json").write_text(json.dumps(document))
    refused(monkeypatch, host, "county_adjacency2010.txt has no recorded digest")
    host.write_manifest()
    document = json.loads((host.seed / "manifest.json").read_text())
    document["files"][0]["bytes"] = 5
    (host.seed / "manifest.json").write_text(json.dumps(document))
    refused(monkeypatch, host, "mmd_data.csv differs from the manifest size")
    document["files"][0]["bytes"] = len(SEED_FILES["mmd_browser_history/mmd_data.csv"][1])
    (host.seed / "manifest.json").write_text(json.dumps(document))
    host.run(monkeypatch)


def test_every_problem_of_the_seed_is_named_at_once(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "mmd_references/countynames.tsv").unlink()
    (host.seed / "mmd_browser_history/mmd_data.csv").write_bytes(POINTER)
    (host.seed / "structure_history/county_adjacency2010.txt").write_bytes(b"other")
    text = refused(monkeypatch, host, "countynames.tsv is missing")
    check("mmd_data.csv is an unresolved LFS pointer" in text and "county_adjacency2010.txt differs" in text, f"all three files are named: {text}")


def test_every_one_of_sixteen_unusable_seed_files_is_named(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    document = json.loads((host.seed / "manifest.json").read_text())
    paths = [f"mmd_browser_history/seed{number:02d}.csv" for number in range(16)]
    document["files"] = [{"path": path, "plan_input": f"data/seeds/{number}.csv", "sha256": "a" * 64} for number, path in enumerate(paths)]
    (host.seed / "manifest.json").write_text(json.dumps(document))
    text = refused(monkeypatch, host, "seed00.csv is missing")
    check(all(f"{path} is missing" in text for path in paths), f"each of the sixteen files is named: {text}")
    check("more" not in text, f"the message does not cut the list: {text}")


def test_every_missing_expected_plan_input_is_named(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    document = json.loads((host.bundle / "expected_plan_inputs.json").read_text())
    names = [f"data/nowhere/missing{number:02d}.json" for number in range(16)]
    document["expected_plan_inputs"] += names
    (host.bundle / "expected_plan_inputs.json").write_text(json.dumps(document))
    host.relock()
    text = refused(monkeypatch, host, "missing00.json is not in the code root")
    check(all(f"{name} is not in the code root" in text for name in names), f"each expected input is named: {text}")


def test_a_seed_manifest_of_another_queue_or_another_kind_is_refused(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.write_manifest(queue_sha256="0" * 64)
    refused(monkeypatch, host, "seed manifest belongs to another queue")
    host.write_manifest(kind="other")
    refused(monkeypatch, host, "not a bootstrap seed manifest")
    (host.seed / "manifest.json").write_text("{not json")
    refused(monkeypatch, host, "seed manifest is not usable")
    (host.seed / "manifest.json").unlink()
    refused(monkeypatch, host, "seed manifest is not usable")


@pytest.mark.parametrize("path", ["../escape.csv", "/absolute.csv", "a/../../b.csv", ""])
def test_a_seed_path_that_leaves_the_seed_folder_is_refused(host: Host, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    document = json.loads((host.seed / "manifest.json").read_text())
    document["files"][0]["path"] = path
    (host.seed / "manifest.json").write_text(json.dumps(document))
    refused(monkeypatch, host, "not a relative path inside the seed folder")


@pytest.mark.parametrize("plan_input", ["../outside.csv", "/etc/x", "notdata/x.csv", "data/../x.csv"])
def test_a_plan_input_path_that_leaves_the_data_folder_is_refused(host: Host, monkeypatch: pytest.MonkeyPatch, plan_input: str) -> None:
    document = json.loads((host.seed / "manifest.json").read_text())
    document["files"][0]["plan_input"] = plan_input
    (host.seed / "manifest.json").write_text(json.dumps(document))
    refused(monkeypatch, host, "plan input path")


def test_a_file_already_at_a_plan_input_path_with_other_bytes_is_refused(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    plan = SEED_FILES["mmd_references/countynames.tsv"][0]
    (host.code / plan).parent.mkdir(parents=True)
    (host.code / plan).write_bytes(b"other")
    refused(monkeypatch, host, "already in the code root differs")


def test_an_expected_plan_input_with_no_home_stops_the_run_and_names_it(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    document = json.loads((host.bundle / "expected_plan_inputs.json").read_text())
    document["expected_plan_inputs"].append("data/nowhere/missing.json")
    (host.bundle / "expected_plan_inputs.json").write_text(json.dumps(document))
    host.relock()
    refused(monkeypatch, host, "data/nowhere/missing.json is not in the code root")


def test_a_run_that_fails_the_evidence_check_stops_with_its_problems_counted(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(capture_mode, "check_run", lambda *_arguments: ["a stand-in problem", "another"])
    with pytest.raises(publisher_run.PublisherError, match="evidence check found 2 problems"):
        host.run(monkeypatch)
    check(
        record.run_record_key("raw/", RUN_ID) in host.world.bucket.objects, "the run record is stored before the evidence check, so the failure stays on record"
    )


def problem_line(out: str) -> dict[str, Any]:
    """The one log line that holds the evidence problems of the run."""
    found = [json.loads(line) for line in out.splitlines() if line.startswith("{") and "evidence_problem_kinds" in line]
    check(len(found) == 1, f"one evidence problems line: {out}")
    return found[0]


def test_the_log_shows_a_count_per_problem_kind_and_the_first_fifty_problems_before_the_failure(
    host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    problems = [f"unit a__{number}__x did not complete: value_error" for number in range(60)] + ["unit a__9__y was not attempted (paused_not_attempted)"] * 3
    monkeypatch.setattr(capture_mode, "check_run", lambda *_arguments: problems)
    with pytest.raises(publisher_run.PublisherError):
        host.run(monkeypatch)
    out = capsys.readouterr().out
    line = problem_line(out)
    check(
        line["evidence_problem_kinds"] == {"unit * did not complete: value_error": 60, "unit * was not attempted (paused_not_attempted)": 3},
        f"one count per kind: {line['evidence_problem_kinds']}",
    )
    check(line["evidence_problems_first"] == problems[:50], "the first fifty problem texts, in order")
    check(out.index('"counters"') < out.index("evidence_problem_kinds"), "the counters line stays and comes first")


@pytest.mark.parametrize("count", [3, 7, 12])
def test_the_kinds_of_the_real_counter_problems_do_not_change_with_the_counts(
    host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], count: int
) -> None:
    """The counters message of ``check_run`` holds two dicts of numbers: its kind is the same for every count and holds no digit."""
    real = capture_mode.check_run

    def wrong_counters(storage: Any, run_record: dict, before: list) -> list[str]:
        counters = run_record["counters"] | {"objects_created": count, "intents_created": count + 1}
        return real(storage, run_record | {"counters": counters}, before)

    monkeypatch.setattr(capture_mode, "check_run", wrong_counters)
    with pytest.raises(publisher_run.PublisherError):
        host.run(monkeypatch)
    kinds = problem_line(capsys.readouterr().out)["evidence_problem_kinds"]
    check(len(kinds) == 2 and set(kinds.values()) == {1}, f"two problems of two kinds: {kinds}")
    check(not any(re.search(r"[0-9]", kind) for kind in kinds), f"no number stays in a kind: {kinds}")
    (counters_kind,) = [kind for kind in kinds if kind.startswith("the recorded writes hold")]
    check(counters_kind.count("*") == 6 and counters_kind.endswith("}"), f"every counter of both dicts is a star: {counters_kind}")


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        ("version of raw/ingestion_units/a/1.json was removed or replaced", "version of * was removed or replaced"),
        ("new delete marker on raw/x.json", "new delete marker on *"),
        ("unexpected new version of raw/x.json", "unexpected new version of *"),
        ("3 new versions of raw/x.json; the run may add 1", "* new versions of *; the run may add *"),
        ("unit a__b__1 has 2 completion records", "unit * has * completion records"),
        ("unit a__b__1 did not complete: value_error", "unit * did not complete: value_error"),
        ("unit a__b__1 was not attempted (paused_not_attempted)", "unit * was not attempted (paused_not_attempted)"),
        ("the listing holds 3 new intents; the counters say 4", "the listing holds * new intents; the counters say *"),
        ("raw/x/1.json: Completion record is not JSON", "*: Completion record is not JSON"),
        ("the run record is not new", "the run record is not new"),
    ],
)
def test_a_problem_kind_cuts_keys_and_numbers_and_keeps_the_words(text: str, kind: str) -> None:
    check(publisher_run.problem_kind(text) == kind, f"{publisher_run.problem_kind(text)!r}")


def test_a_run_with_no_problems_logs_no_problems_line(host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    host.run(monkeypatch)
    check("evidence_problem_kinds" not in capsys.readouterr().out, "no problems line for a clean run")


def test_the_evidence_failure_names_the_check_phase_and_code_not_unknown(
    host: Host, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The failure line that the launcher keeps is the closed record of ``scripts.phase_failure``: the check phase and its error code, written once."""
    from scripts import phase_failure, resource_peaks

    monkeypatch.setattr(capture_mode, "check_run", lambda *_arguments: ["a stand-in problem"])
    monkeypatch.setattr("sys.argv", ["publisher_run.py"])
    with pytest.raises(publisher_run.PublisherError):
        resource_peaks.recorded(lambda: host.run(monkeypatch), scratch=(tmp_path / "peaks",), interval=0.02)
    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith(phase_failure.MARKER)]
    check(len(lines) == 1, f"one failure line: {lines}")
    found = json.loads(lines[0].removeprefix(phase_failure.MARKER))
    check(
        found["phase"] == "check" and found["codes"] == ["check_error", "evidence_other"],
        f"the check phase, its code and the one for a problem of no sort: {found}",
    )


@pytest.mark.parametrize(
    ("which", "codes"),
    [
        (1, ["check_error", "evidence_html_instead_of_data"]),
        (0, ["check_error", "evidence_html_instead_of_data", "evidence_paused_not_attempted"]),
    ],
    ids=["a_unit_fails", "a_unit_fails_and_pauses_the_next"],
)
def test_a_failed_unit_names_its_reason_in_the_failure_record(
    host: Host, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], which: int, codes: list[str]
) -> None:
    """The publisher's own log said only 'check error' for a unit that ended with a page instead of data. The record now names the unit's reason, with no
    unit key, snapshot ID or number of the run. ``tests/test_launch_failure_summary`` renders such a record as the Airflow task error."""
    from scripts import phase_failure, resource_peaks

    host.world.bodies[str(host.world.units[which]["url"])] = HTML
    monkeypatch.setattr("sys.argv", ["publisher_run.py"])
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        resource_peaks.recorded(lambda: host.run(monkeypatch), scratch=(tmp_path / "peaks",), interval=0.02)
    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith(phase_failure.MARKER)]
    check(len(lines) == 1, f"one failure line: {lines}")
    found = json.loads(lines[0].removeprefix(phase_failure.MARKER))
    check(found == {"v": 1, "phase": "check", "codes": codes, "facts": {}}, f"the closed record names the reason: {found}")
    check(not any(str(unit["snapshot_id"]) in lines[0] or str(unit["url"]) in lines[0] for unit in host.world.units), "no unit of the run is in the line")


def test_a_failure_record_of_the_evidence_check_keeps_no_text_of_a_problem(host: Host, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from scripts import phase_failure

    text = "unit " + "d" * 64 + " did not complete: " + "pass" + "word=" + "hunter2"
    monkeypatch.setattr(capture_mode, "check_run", lambda *_arguments: [capture_mode.Problem(text, "pass" + "word=" + "hunter2")])
    with pytest.raises(publisher_run.PublisherError) as caught:
        host.run(monkeypatch)
    found = phase_failure.record_for("check", caught.value)
    check(found["codes"] == ["check_error", "evidence_other"] and "hunter2" not in json.dumps(found) and "d" * 64 not in json.dumps(found), f"{found}")


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        ({"PUBLISHER_RUN_KIND": "weekly"}, "publisher_launch_refused"),
        ({"PUBLISHER_INPUTS_SHA256": "a" * 64}, "publisher_launch_refused"),
        ({"PUBLISHER_RUN_KIND": "monthly"}, "publisher_bootstrap_missing"),
        ({"HAI_CAPTURE_ROOT": "lakehouse/"}, "publisher_launch_refused"),
        (retry_changes(2) | {"PUBLISHER_RETRY_DAY": "4"}, "publisher_launch_refused"),
        (retry_changes(2), "publisher_bootstrap_missing"),
    ],
    ids=["run_kind", "retired_variable", "monthly_without_bootstrap", "capture_root", "retry_day", "retry_without_bootstrap"],
)
def test_a_refused_launch_of_the_job_names_its_reason_in_the_failure_record(
    host: Host, monkeypatch: pytest.MonkeyPatch, changes: dict[str, str], code: str
) -> None:
    from scripts import phase_failure

    with pytest.raises(publisher_run.PublisherError) as caught:
        host.run(monkeypatch, **changes)
    check(phase_failure.record_for("run", caught.value)["codes"] == [code], f"{phase_failure.record_for('run', caught.value)}")


def test_a_retry_whose_original_run_has_no_record_names_that_in_the_failure_record(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import phase_failure

    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    with pytest.raises(publisher_run.PublisherError) as caught:
        host.run(monkeypatch, **retry_changes(2))
    check(phase_failure.record_for("run", caught.value)["codes"] == ["publisher_original_run_missing"], f"{phase_failure.record_for('run', caught.value)}")


def test_inputs_the_job_refuses_name_that_in_the_failure_record(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import phase_failure

    host.write_manifest(kind="another_kind")
    with pytest.raises(publisher_run.PublisherError) as caught:
        host.run(monkeypatch)
    check(phase_failure.record_for("run", caught.value)["codes"] == ["publisher_inputs_refused"], f"{phase_failure.record_for('run', caught.value)}")


def test_a_run_with_a_failed_unit_ends_the_job_with_a_failure_through_the_evidence_check_and_keeps_its_record(
    host: Host, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    host.world.site.bodies.pop(host.world.units[1]["url"])
    with pytest.raises(publisher_run.PublisherError, match="evidence check found 1 problem "):
        host.run(monkeypatch)
    kinds = problem_line(capsys.readouterr().out)["evidence_problem_kinds"]
    check(
        len(kinds) == 1 and next(iter(kinds)).startswith("unit * did not complete: ") and sum(kinds.values()) == 1,
        f"the failed unit is counted by kind: {kinds}",
    )
    run = json.loads(host.world.bucket.objects[record.run_record_key("raw/", RUN_ID)][1])
    check(len(run["units"]["completed"]) == 1 and len(run["units"]["failed"]) == 1, f"one unit completed and one failed: {run['units']}")


def test_the_job_reads_no_staged_archive_and_saves_no_state(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    keys = host.world.bucket.names()
    check(
        not any("run3_state" in key or "run3_runs" in key or "run_stage" in key for key in keys),
        f"no state, no earlier run record and no staged key: {sorted(keys)}",
    )
    check(not (host.workspace / "inputs").exists(), "no inputs archive is unpacked under the workspace")


def test_the_publisher_entry_point_runs_through_the_resource_peaks_recorder() -> None:
    """Like every job entry point, the publisher's ``__main__`` runs its job, ``main`` with fixed failure text, through ``resource_peaks.recorded``, so its
    first host run logs its peaks."""
    import ast

    tree = ast.parse(Path(publisher_run.__file__).read_text(encoding="utf-8"))
    guards = [node for node in tree.body if isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'"]
    check(len(guards) == 1, "one __main__ block")
    check([ast.unparse(statement) for statement in guards[0].body] == ["resource_peaks.recorded(job)"], "the __main__ block runs the job through the recorder")


def test_a_failed_publisher_start_still_logs_one_resource_peaks_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from scripts import resource_peaks

    for name in publisher_run.REQUIRED:
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(publisher_run.PublisherError):
        resource_peaks.recorded(publisher_run.main, scratch=(tmp_path,), interval=0.02)
    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith("event=resource_peaks ")]
    check(len(lines) == 1, f"one resource_peaks line: {lines}")
    check(json.loads(lines[0].removeprefix("event=resource_peaks "))["exit_code"] == 1, "the failed start is recorded with exit code 1")


def test_no_message_of_the_job_holds_a_digest_a_key_or_a_value(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    (host.seed / "mmd_browser_history/mmd_data.csv").write_bytes(b"changed")
    with pytest.raises(publisher_run.PublisherError) as caught:
        host.run(monkeypatch)
    check(re.search(r"[0-9a-f]{40,}", str(caught.value)) is None, f"no digest in the message: {caught.value}")


def stale_calls(monkeypatch: pytest.MonkeyPatch, host: Host, *, fail: bool = False) -> list[bool]:
    """Replace the manual stale writer with a recorder that notes whether the run record or the bootstrap record already stood when it ran."""
    calls: list[bool] = []

    def recorded(run: capture_mode.CaptureRun, units: list[dict], specs: dict[str, dict]) -> list:
        calls.append(bootstrap_marker() in host.world.bucket.objects or record.run_record_key("raw/", RUN_ID) in host.world.bucket.objects)
        if fail:
            raise manual_stale.ManualStaleError("synthetic failure")
        return []

    monkeypatch.setattr(manual_stale, "for_run", recorded)
    return calls


def test_a_bootstrap_run_writes_the_manual_units_stale_records_inside_the_run_before_its_run_record_and_bootstrap_record(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = stale_calls(monkeypatch, host)
    host.run(monkeypatch)
    check(calls == [False], f"the writer ran once, before the run record and the bootstrap record: {calls}")
    check(bootstrap_marker() in host.world.bucket.objects, "the bootstrap record was written after it")


def test_a_bootstrap_run_whose_stale_records_fail_leaves_no_bootstrap_record(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    stale_calls(monkeypatch, host, fail=True)
    with pytest.raises(publisher_lanes.LanesEnded):
        host.run(monkeypatch)
    check(bootstrap_marker() not in host.world.bucket.objects, "no later run may start on a root whose manual units have no record")


def test_a_monthly_run_writes_no_manual_stale_records(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    calls = stale_calls(monkeypatch, host)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check(calls == [], "only a bootstrap run writes them")


MANUAL_URL = "https://www.huduser.gov/apps/public/uspscrosswalk/home"


def with_manual_units(host: Host, count: int = 2, *, listed: bool = True) -> list[dict[str, Any]]:
    """Add manual HUD units to the host's queue, each with the last capture its specification names stored at the bucket root of the host's bucket."""
    specs = json.loads((host.bundle / "capture_specs.json").read_text())["specs"]
    added = []
    for index in range(1, count + 1):
        snapshot = f"HUD_XLSX__{index}"
        name = f"ZIP-COUNTY_{index}.xlsx"
        key = f"hud/usps_crosswalk/datasets/hud/capture_id={snapshot}/{name}"
        body = f"workbook {index}".encode()
        host.world.bucket.objects[key] = (
            f"root-version-{index}",
            body,
            {"ChecksumSHA256": base64.b64encode(hashlib.sha256(body).digest()).decode(), "ServerSideEncryption": "AES256"},
        )
        artifact = {"role": "data", "key": key, "version_id": f"root-version-{index}", "sha256": hashlib.sha256(body).hexdigest(), "byte_count": len(body)}
        if listed:
            plant_manifest(host.world.bucket, artifact, snapshot)
        specs[snapshot] = {
            "mode": "hud_xlsx",
            "stored_data_files": [name, "crosswalk.csv"],
            "last_capture": {"read_root": "", "artifacts": [{**artifact, "retrieved_at_utc": "2026-09-28T21:36:18Z"}]},
        }
        added.append(
            {
                "snapshot_id": snapshot,
                "source_id": "HUD",
                "url": MANUAL_URL,
                "mode": "hud_xlsx",
                "bytes": 100,
                "pages": 1,
                "flags": [],
                "disposition": "approved_manual",
                "route": "manual",
            }
        )
    host.world.units.extend(added)
    host.world.write_inputs(specs)
    (host.bundle / "hosts.json").replace(host.bundle / "publisher_hosts_scope.json")
    host.write_manifest()
    host.relock()
    return added


def stale_keys(host: Host) -> list[str]:
    return sorted(key for key in host.world.bucket.names() if key.startswith("raw/ingestion_stale/"))


def test_the_real_manual_writer_leaves_its_records_in_the_runs_journal_and_the_run_record_and_the_evidence_check_covers_them(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    with_manual_units(host)
    host.run(monkeypatch)
    check(len(stale_keys(host)) == 2, f"one stale record for each manual unit: {stale_keys(host)}")
    run_record = run_record_of(host, RUN_ID)
    check(all(key in run_record["writes"] for key in stale_keys(host)), "every stale record is in the run's recorded writes")
    outcomes = run_record["units"]["manual_stale"]
    check(
        sorted(item["key"] for item in outcomes) == stale_keys(host) and {item["status"] for item in outcomes} == {"written"},
        f"the run record names them: {outcomes}",
    )
    check(all(item["version_id"] for item in outcomes), "each outcome carries the exact version")
    check(run_record["counters"]["objects_created"] >= 2 + len(stale_keys(host)), "the counters count the manual writes")


def test_a_lost_reply_on_a_manual_write_fails_the_run_and_a_rerun_under_a_new_run_id_writes_its_own_record(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with_manual_units(host, count=1)
    lose = {"armed": True}
    original = host.world.bucket.put_object

    def lost(**arguments: Any) -> Any:
        reply = original(**arguments)
        if lose["armed"] and arguments["Key"].startswith("raw/ingestion_stale/"):
            lose["armed"] = False
            raise ClientError({"Error": {"Code": "RequestTimeout", "Message": "reply lost"}}, "PutObject")
        return reply

    monkeypatch.setattr(host.world.bucket, "put_object", lost)
    with pytest.raises(publisher_lanes.LanesEnded):
        host.run(monkeypatch)
    check(len(stale_keys(host)) == 1 and bootstrap_marker() not in host.world.bucket.objects, "the record exists, the bootstrap record does not")
    host.run(monkeypatch, RUN_ID=RERUN_ID)
    check(bootstrap_marker(run_id=RERUN_ID) in host.world.bucket.objects, "the rerun passes its evidence check and writes the bootstrap record")
    outcomes = run_record_of(host, RERUN_ID)["units"]["manual_stale"]
    check([item["status"] for item in outcomes] == ["written"], f"the rerun, a new run, writes its own record: {outcomes}")


def test_a_partial_manual_write_failure_leaves_the_written_records_and_the_rerun_writes_its_own(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with_manual_units(host, count=2)
    original = host.world.bucket.put_object
    seen = {"stale": 0}

    def failing(**arguments: Any) -> Any:
        if arguments["Key"].startswith("raw/ingestion_stale/"):
            seen["stale"] += 1
            if seen["stale"] == 2:
                raise ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "PutObject")
        return original(**arguments)

    monkeypatch.setattr(host.world.bucket, "put_object", failing)
    with pytest.raises(publisher_lanes.LanesEnded):
        host.run(monkeypatch)
    check(len(stale_keys(host)) == 1 and bootstrap_marker() not in host.world.bucket.objects, "one record was written and the run has no bootstrap record")
    monkeypatch.setattr(host.world.bucket, "put_object", original)
    host.run(monkeypatch, RUN_ID=RERUN_ID)
    outcomes = {item["status"] for item in run_record_of(host, RERUN_ID)["units"]["manual_stale"]}
    check(outcomes == {"written"} and len(stale_keys(host)) == 3, f"the first run's record stands and the rerun writes one for each unit: {outcomes}")


def test_the_publisher_refuses_the_bootstrap_record_when_a_real_manual_outcome_is_missing_from_the_run_record(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    with_manual_units(host)
    execute = publisher_lanes.execute

    def without_one_outcome(*arguments: Any) -> dict[str, Any]:
        record_ = execute(*arguments)
        record_["units"]["manual_stale"] = record_["units"]["manual_stale"][:1]
        return record_

    monkeypatch.setattr(publisher_lanes, "execute", without_one_outcome)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check(bootstrap_marker() not in host.world.bucket.objects, "the publisher's evidence check covers the manual records before the marker")


def spoil_capture(host: Host, index: int, *, gone: bool) -> None:
    """Remove the stored version that the manual unit INDEX points at, or change its bytes."""
    key = next(key for key in host.world.bucket.objects if key.startswith(f"hud/usps_crosswalk/datasets/hud/capture_id=HUD_XLSX__{index}/"))
    version, _, fields = host.world.bucket.objects.pop(key)
    if not gone:
        host.world.bucket.objects[key] = (version, b"corrupt workbook", fields)


@pytest.mark.parametrize("gone", [True, False], ids=["version_gone", "bytes_changed"])
def test_a_bootstrap_whose_manual_unit_lost_its_earlier_capture_stops_before_the_first_publisher_request(
    host: Host, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], gone: bool
) -> None:
    with_manual_units(host, count=3)
    spoil_capture(host, 2, gone=gone)
    before = host.world.bucket.names()
    with pytest.raises(publisher_run.EvidenceCheckFailed, match="1 manual unit has no verified earlier capture") as caught:
        host.run(monkeypatch)
    check(host.world.site.asked == [], f"no publisher was asked: {host.world.site.asked}")
    check(host.world.bucket.names() == before, "the run wrote nothing")
    check(caught.value.failure_codes == ("check_error", "evidence_manual_unproven"), f"{caught.value.failure_codes}")
    logged = capfd.readouterr().out
    check("HUD_XLSX__2" in logged and "HUD_XLSX__1" not in logged and "HUD_XLSX__3" not in logged, f"the log names the one unit: {logged}")


def test_a_monthly_run_starts_without_the_earlier_captures_of_the_manual_units(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with_manual_units(host, count=1)
    host.run(monkeypatch, RUN_ID=BOOTSTRAP_RUN)
    spoil_capture(host, 1, gone=True)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check(len(run_record_of(host, MONTHLY_RUN)["units"]["unchanged"]) == 2, "only a bootstrap run needs them")


class Started(Exception):
    """The run passed its checks at the start and would start its lanes."""


def test_a_manual_unit_with_a_completion_record_needs_no_earlier_capture_at_the_start(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    unit = with_manual_units(host, count=1)[0]
    spoil_capture(host, 1, gone=True)
    spec = json.loads((host.bundle / "capture_specs.json").read_text())["specs"][unit["snapshot_id"]]
    key = record.record_key("raw/", manual_stale.unit_key(unit, spec), "d" * 64)
    host.world.bucket.versions.append({"Key": key, "VersionId": "completed-version", "LastModified": BASE_TIME})

    def started(*_arguments: Any) -> dict[str, Any]:
        raise Started

    monkeypatch.setattr(publisher_lanes, "execute", started)
    with pytest.raises(Started):
        host.run(monkeypatch)


def test_the_publisher_refuses_the_bootstrap_record_when_a_manual_unit_has_no_verified_capture(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with_manual_units(host, count=1)
    execute = publisher_lanes.execute

    def lost_after_the_start(*arguments: Any) -> dict[str, Any]:
        spoil_capture(host, 1, gone=False)
        return execute(*arguments)

    monkeypatch.setattr(publisher_lanes, "execute", lost_after_the_start)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check(len(stale_keys(host)) == 1, "the record stays for diagnosis")
    check(bootstrap_marker() not in host.world.bucket.objects, "no bootstrap record opens the gate for a table bronze would refuse")


def test_the_publisher_refuses_the_bootstrap_record_when_no_manifest_lists_a_manual_units_verified_capture(host: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with_manual_units(host, count=1, listed=False)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check(len(stale_keys(host)) == 1, "the record stays for diagnosis")
    check(bootstrap_marker() not in host.world.bucket.objects, "no bootstrap record opens the gate for a table bronze would refuse")
