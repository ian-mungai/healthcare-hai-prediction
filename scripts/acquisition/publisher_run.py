"""The publisher job of the host: build the run's workspace from the tracked inputs in the code archive, check them and run capture mode in parallel processes.

Nothing is staged for the run but its code archive. The job takes its inputs from ``config/acquisition/baseline_run/`` (checked against ``inputs.lock.json``)
and from the bootstrap seed folder (checked against its manifest). ``host_inputs.prepare`` stops the run before any request when a file is missing, is an
unresolved Git LFS pointer or differs. The launch names the run kind and the capture root only, and a launch that names an inputs archive or a prior state is
refused. Capture mode decides each unit by its completion record, so a retry of a run skips what was captured and no state travels between tasks. The queue's
units are captured in child processes (``publisher_lanes``: sub-lanes of MMD and ACS, one process for each other source) and their records become the run's one
record. A process that does not finish fails the job with the process named, after the job stored the run record with the status failed, which a retry of the
run reads. A bootstrap first reads back the earlier captures that its manual units need and stops when one is gone. At the end the job runs capture mode's
evidence step over the run and fails when it finds a problem, which includes a unit that failed, was refused or was not attempted. A monthly run that fails with
no run record, before its lanes start for one, stores a failed record that lists every unit as not attempted, so its retry starts. The job's process (``job``)
logs a failure it did not write itself as its closed codes alone.

The helpers below ``main`` that save, restore and verify a state, and the one that installs plan inputs from a mirror, belong to the earlier flow, which a later
lane removes with the mirror build.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import sys
import tarfile
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path, PurePosixPath
from typing import Any

from botocore.exceptions import ClientError

from scripts import data_key, phase_failure, resource_peaks, s3_listing
from scripts.acquisition import (
    capture_mode,
    host_inputs,
    listing_fetch,
    listing_readers,
    manual_stale,
    plan_rebuild,
    publisher_calendar,
    publisher_lanes,
    publisher_metrics,
    stored_mirror,
    task_role,
)
from scripts.acquisition.collection_layout import run_state_root
from scripts.acquisition.completion_record import run_record_key as record_key
from scripts.acquisition.s3_store import StorageError
from scripts.acquisition.transport import CaptureError
from scripts.infrastructure import startup_check

REQUIRED = ("RUN_ID", "CODE_SHA256", "PUBLISHER_RUN_KIND", "HAI_CAPTURE_ROOT", "AWS_REGION", "EXPECTED_ACCOUNT_ID", "TASK_ROLE_NAME", "DATA_BUCKET_NAME")
# What the launch may not name any more: the staged inputs archive, the queue whose state a task restores, the resumed sources and the prior state.
RETIRED = ("PUBLISHER_INPUTS_SHA256", "PUBLISHER_QUEUE_SHA256", "PUBLISHER_RESUME_SOURCES", "PUBLISHER_PRIOR_STATE", "PUBLISHER_REQUEST_SHA256")
# The run kinds the launch lists (orchestration/ecs_preflight.py; a test keeps both lists equal). The capture root is checked by ``state_root``, which accepts
# raw/ and one ingestion_test/<run ID>/ folder as the launch does.
KINDS = frozenset({"bootstrap", "monthly", "retry"})
# The attempt and byte ledgers travel too, settlements and unsettled charges alike, so a new task cannot spend a limit again.
SAVED = re.compile(
    r"(run\.json|(outcomes|pauses|resumes)/[^/]+\.json|collectors/bls_api_v2/requests/[^/]+\.json"
    r"|\.budgets/[0-9]{9}(\.settled)?\.json|\.attempts/[^/]+/[a-f0-9]{64}/[0-9]{3}\.json)"
)
INPUTS_NAME = "publisher_inputs.tar.gz"
PRIOR_KEYS = {"key", "version_id", "sha256"}
WORKSPACE = "/workspace"
ClientFactory = Callable[[str, str], Any]


class PublisherError(ValueError):
    """The job cannot start or finish. The message holds only fixed text and variable names. ``code`` is the closed code of the reason in the job's failure
    record (``scripts.phase_failure.PUBLISHER_CODES``); an error with none has the category of its class."""

    failure_codes: tuple[str, ...]

    def __init__(self, message: str, code: str = "") -> None:
        super().__init__(message)
        if code:
            self.failure_codes = (code,)


class JobFailed(PublisherError):
    """A failure the job did not write itself, told by its closed codes alone."""

    def __init__(self, codes: Sequence[str]) -> None:
        super().__init__(f"The publisher job failed ({', '.join(codes)}). The text of the failure is withheld, because it can hold what a provider sent.")
        self.failure_codes = tuple(codes)


# The failures whose text holds fixed words and names only: the job's own and those of the startup check, from its fixed lists.
OWN_FAILURES = (PublisherError, publisher_lanes.LaneError, startup_check.StartupCheckError)


def failure_codes_of(error: BaseException | None) -> list[str]:
    """The closed codes that the failure record of the job gives an exception. Its text is never read."""
    return list(phase_failure.record_for(phase_failure.phase_of(sys.argv), error)["codes"])


class EvidenceCheckFailed(PublisherError):
    """The evidence check found problems in the run. ``failure_codes`` are the closed codes of the job's failure record (``scripts.phase_failure``): the code of
    the check, then the code of the reason or sort of each problem, which ``capture_mode.Problem`` carries. A problem with no reason has ``evidence_other``."""

    def __init__(self, message: str, problems: Sequence[str]) -> None:
        super().__init__(message)
        self.failure_codes = ("check_error", *phase_failure.evidence_codes(getattr(problem, "reason", "") for problem in problems))


PROBLEM_SAMPLE = 50


UNIT_KEY = re.compile(r"\bunit \S+")
OBJECT_KEY = re.compile(r"[^\s;:,()'\"{}]*/[^\s;:,()'\"{}]*")
NUMBER = re.compile(r"(?<!\w)[0-9]+(?!\w)")


def problem_kind(text: str) -> str:
    """A problem text with each unit key, object key and number cut to ``*``, whatever punctuation stands next to it, so the problems of one sort count."""
    return NUMBER.sub("*", OBJECT_KEY.sub("*", UNIT_KEY.sub("unit *", text)))


def problem_summary(problems: Sequence[str]) -> dict[str, Any]:
    """The log line of the evidence problems: a count for each kind and the first texts. The texts come from the evidence check and hold unit keys, snapshot
    IDs, object keys, the fixed reasons of the checks and the code of a storage failure, each cut to the unit detail limit. No response body, request detail or
    credential is among them."""
    kinds = Counter(problem_kind(text) for text in problems)
    return {
        "evidence_problem_kinds": dict(kinds.most_common(PROBLEM_SAMPLE)),
        "evidence_problems_first": [text[: capture_mode.DETAIL_LIMIT] for text in problems[:PROBLEM_SAMPLE]],
    }


def workspace_of(environment: Mapping[str, str]) -> Path:
    return Path(environment.get("PUBLISHER_WORKSPACE", WORKSPACE))


def fetch_inputs(s3: Any, environment: Mapping[str, str]) -> Path:
    """Read the staged archive, compare its digest and unpack it under the workspace. An archive that leaves its folder is refused."""
    key = f"lakehouse/run_stage/{environment['RUN_ID']}/inputs/{INPUTS_NAME}"
    body = s3.get_object(Bucket=environment["DATA_BUCKET_NAME"], Key=key, ExpectedBucketOwner=environment["EXPECTED_ACCOUNT_ID"])["Body"].read()
    if hashlib.sha256(body).hexdigest() != environment["PUBLISHER_INPUTS_SHA256"]:
        raise PublisherError("The staged inputs differ from the digest the launch bound.")
    inputs = workspace_of(environment) / "inputs"
    inputs.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(fileobj=io.BytesIO(body), mode="r:gz") as archive:
            archive.extractall(inputs, filter="data")
    except tarfile.FilterError:
        raise PublisherError("The staged inputs hold an unsafe path.") from None
    return inputs


def install_plan_inputs(mirror: Path, code_root: Path) -> None:
    """Copy the files the locked plans read into the code root's data folder, as real files, because the registry check refuses a link."""
    listing = mirror / stored_mirror.PLAN_INPUTS_NAME
    if not listing.is_file():
        return
    listed = json.loads(listing.read_text(encoding="utf-8"))
    for name, expected in listed.items():
        relative = PurePosixPath(name)
        if relative.is_absolute() or ".." in relative.parts or relative.parts[0] != "data":
            raise PublisherError("A carried plan input names an unsafe path.")
        source = mirror / name
        if hashlib.sha256(source.read_bytes()).hexdigest() != expected:
            raise PublisherError("A carried plan input differs from its digest.")
    for name in listed:
        target = code_root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if target.is_symlink() or hashlib.sha256(target.read_bytes()).hexdigest() != listed[name]:
                raise PublisherError("A plan input already in the code root differs from its digest.")
            continue
        target.write_bytes((mirror / name).read_bytes())


def state_root(environment: Mapping[str, str]) -> str:
    try:
        return run_state_root(environment)
    except CaptureError:
        raise PublisherError("The capture root is neither raw/ nor one test folder.", LAUNCH_REFUSED) from None


def state_prefix(environment: Mapping[str, str]) -> str:
    return f"{state_root(environment)}run3_state/{environment['PUBLISHER_QUEUE_SHA256']}/"


def save_state(s3: Any, state_root: Path, environment: Mapping[str, str]) -> dict[str, str]:
    """Create a new state object from the records of the state root and name it for the owner's approval. Only the names the pattern allows enter it."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for path in sorted(state_root.rglob("*")):
            relative = path.relative_to(state_root).as_posix()
            if path.is_file() and not path.is_symlink() and SAVED.fullmatch(relative):
                archive.add(path, arcname=relative, recursive=False)
    body = buffer.getvalue()
    digest = hashlib.sha256(body).hexdigest()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    key = f"{state_prefix(environment)}{stamp}_{digest}.tar.gz"
    reply = s3.put_object(
        Bucket=environment["DATA_BUCKET_NAME"],
        ExpectedBucketOwner=environment["EXPECTED_ACCOUNT_ID"],
        Key=key,
        Body=body,
        IfNoneMatch="*",
        **data_key.put_arguments(environment),
    )
    return {"key": key, "version_id": str(reply.get("VersionId", "")), "sha256": digest}


def run_record_key(environment: Mapping[str, str]) -> str:
    return f"{state_root(environment)}run3_runs/{environment['PUBLISHER_QUEUE_SHA256']}/publisher/{environment['RUN_ID']}.json"


def save_run_record(s3: Any, state: Mapping[str, str], environment: Mapping[str, str]) -> str:
    """Create the run's one record of its final state. The same record again creates nothing; a different one stops the job and is never replaced."""
    body = json.dumps(
        {"run_id": environment["RUN_ID"], "queue_sha256": environment["PUBLISHER_QUEUE_SHA256"], "state": dict(state)}, sort_keys=True, separators=(",", ":")
    ).encode()
    key = run_record_key(environment)
    named = {"Bucket": environment["DATA_BUCKET_NAME"], "ExpectedBucketOwner": environment["EXPECTED_ACCOUNT_ID"], "Key": key}
    try:
        s3.put_object(**named, Body=body, IfNoneMatch="*", **data_key.put_arguments(environment))
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") not in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}:
            raise
        if s3.get_object(**named)["Body"].read() != body:
            raise PublisherError("This run already has a run record that names another state.") from None
    return key


def approved_prior(environment: Mapping[str, str]) -> dict[str, str] | None:
    """The one prior state the launch bound from the request, or None for a first task. The task never lists the prefix, because any task can write there."""
    text = environment.get("PUBLISHER_PRIOR_STATE", "")
    if not text:
        return None
    try:
        reference = json.loads(text)
    except ValueError:
        raise PublisherError("The prior state reference is not usable.") from None
    if (
        not isinstance(reference, dict)
        or set(reference) != PRIOR_KEYS
        or not all(isinstance(value, str) and value for value in reference.values())
        or not str(reference["key"]).startswith(state_prefix(environment))
        or not re.fullmatch(r"[a-f0-9]{64}", reference["sha256"])
    ):
        raise PublisherError("The prior state reference is not usable.")
    return reference


def require_latest(s3: Any, reference: dict[str, str] | None, environment: Mapping[str, str]) -> None:
    """The ledgers only grow, so an older state or none would hand spent limits back. A writer's extra object can only stop the job, never choose a state."""
    named = {"Bucket": environment["DATA_BUCKET_NAME"], "ExpectedBucketOwner": environment["EXPECTED_ACCOUNT_ID"], "Prefix": state_prefix(environment)}
    keys: list[str] = []
    options: dict[str, str] | None = {}
    seen: list[dict[str, str]] = []
    while options is not None:
        page = s3.list_objects_v2(**named, **options)
        options = s3_listing.following(page, s3_listing.OBJECTS, lambda reason: PublisherError(f"The saved state listing is refused: {reason}."), seen)
        keys.extend(item["Key"] for item in page.get("Contents", []))
    if max(keys, default=None) != (None if reference is None else reference["key"]):
        raise PublisherError("The request does not name the latest saved state of this queue.")


def records_only(archive: tarfile.TarFile) -> bool:
    """A saved state holds plain record files, each once. The task and the owner's verifier both refuse anything else."""
    members = archive.getmembers()
    return all(member.isfile() and SAVED.fullmatch(member.name) for member in members) and len({member.name for member in members}) == len(members)


def restore_state(s3: Any, state_root: Path, environment: Mapping[str, str]) -> str | None:
    """Unpack exactly the approved prior state into an empty state root, or nothing. A digest that differs or a member that is not a record stops the job."""
    reference = approved_prior(environment)
    require_latest(s3, reference, environment)
    if reference is None:
        return None
    reply = s3.get_object(
        Bucket=environment["DATA_BUCKET_NAME"], ExpectedBucketOwner=environment["EXPECTED_ACCOUNT_ID"], Key=reference["key"], VersionId=reference["version_id"]
    )
    body = reply["Body"].read()
    if hashlib.sha256(body).hexdigest() != reference["sha256"]:
        raise PublisherError("The prior state differs from its approved digest.")
    with tarfile.open(fileobj=io.BytesIO(body), mode="r:gz") as archive:
        if not records_only(archive):
            raise PublisherError("The saved state holds a file that is not a record.")
        state_root.mkdir(parents=True, mode=0o700, exist_ok=True)
        archive.extractall(state_root, filter="data")
    return reference["key"]


def require_bound_queue(queue: Path, environment: Mapping[str, str]) -> None:
    """The unpacked queue must be the one the launch bound, because that digest names the state the job restores and saves."""
    if hashlib.sha256(queue.read_bytes()).hexdigest() != environment["PUBLISHER_QUEUE_SHA256"]:
        raise PublisherError("The staged queue differs from the digest the launch bound.")


RUN_ID_FORM = re.compile(r"ingestion_([a-f0-9]{8})(?:_([2-9]|[1-9][0-9]))?")
RETRY_FIRST_DAY, RETRY_LAST_DAY = 2, 3  # the retry period: days 2 and 3 of the month, the day a retry run ID ends in


def retry_run_id(original_run: str, day: int) -> str:
    """The run ID of the retry of ``original_run`` on ``day``: ``ingestion_retry_<hex>_<day>`` with the original's hex, and its attempt suffix before the day.
    The launch derives it by the same rule, and a test keeps both equal."""
    found = RUN_ID_FORM.fullmatch(original_run)
    if found is None or isinstance(day, bool) or not RETRY_FIRST_DAY <= day <= RETRY_LAST_DAY:
        raise PublisherError(
            f"The retry names an original run that is not an ingestion run ID or a retry day that is not day {RETRY_FIRST_DAY} or {RETRY_LAST_DAY}.",
            LAUNCH_REFUSED,
        )
    attempt = "" if found[2] is None else f"_{found[2]}"
    return f"ingestion_retry_{found[1]}{attempt}_{day}"


RETRY_VARIABLES = ("PUBLISHER_ORIGINAL_RUN", "PUBLISHER_RETRY_DAY")
LAUNCH_REFUSED = "publisher_launch_refused"


def check_retry(env: Mapping[str, str]) -> tuple[str, int] | None:
    """The original run and the day of a retry, or None. Only a retry names them, and a retry names both and runs under the run ID of that day."""
    named = {name: env.get(name, "") for name in RETRY_VARIABLES}
    if env["PUBLISHER_RUN_KIND"] != "retry":
        for name, value in named.items():
            if value:
                raise PublisherError(f"Only a retry takes {name}.", LAUNCH_REFUSED)
        return None
    for name, value in named.items():
        if not value:
            raise PublisherError(f"A retry needs {name}.", LAUNCH_REFUSED)
    original, day_text = named["PUBLISHER_ORIGINAL_RUN"], named["PUBLISHER_RETRY_DAY"]
    if not RUN_ID_FORM.fullmatch(original):
        raise PublisherError("The retry names an original run that is not a run ID.", LAUNCH_REFUSED)
    if not re.fullmatch(f"[{RETRY_FIRST_DAY}-{RETRY_LAST_DAY}]", day_text):
        raise PublisherError(f"The retry day is not day {RETRY_FIRST_DAY} or {RETRY_LAST_DAY}.", LAUNCH_REFUSED)
    if env["RUN_ID"] != retry_run_id(original, int(day_text)):
        raise PublisherError("The retry does not run under the run ID of that day.", LAUNCH_REFUSED)
    return original, int(day_text)


def read_run_record(storage: Any, root: str, run_id: str) -> dict[str, Any] | None:
    key = record_key(root, run_id)
    return json.loads(capture_mode.read_stored(storage, key)) if capture_mode.list_objects(storage, key) else None


def outstanding_units(storage: Any, root: str, original: str, day: int) -> frozenset[str]:
    """The snapshots a retry on ``day`` downloads again: those the original monthly run failed or did not attempt because its source paused, less those an
    earlier retry day of the chain recovered. Every other unit keeps the capture it has, so a retry spends no request on a unit that is complete."""
    first = read_run_record(storage, root, original)
    if first is None:
        raise PublisherError("The original run of the retry has no run record on this capture root.", "publisher_original_run_missing")
    outstanding = {item["snapshot_id"] for item in first["units"]["failed"]} | set(first["units"]["paused_not_attempted"])
    for earlier in range(RETRY_FIRST_DAY, day):
        found = read_run_record(storage, root, retry_run_id(original, earlier))
        if found is not None:
            outstanding -= {item["snapshot_id"] for name in ("completed", "changed", "unchanged") for item in found["units"][name]}
    return frozenset(outstanding)


def bootstrap_key(root: str, run_id: str) -> str:
    return f"{root}ingestion_runs/{run_id}/bootstrap.json"


def require_bootstrap(storage: Any, root: str) -> None:
    """A monthly or retry run starts only on a capture root where a bootstrap run passed: the root holds a ``bootstrap.json`` under one run folder."""
    pattern = re.compile(re.escape(f"{root}ingestion_runs/") + RUN_ID_FORM.pattern + r"/bootstrap\.json")
    if not any(item["kind"] == "version" and pattern.fullmatch(item["key"]) for item in capture_mode.list_versions(storage, [f"{root}ingestion_runs/"])):
        raise PublisherError("The capture root has no bootstrap run record, so no monthly or retry run starts on it.", "publisher_bootstrap_missing")


SOURCES_FILE = "config/acquisition/listing_sources.json"


def read_pages(bundle: Path, links_of: listing_fetch.LinksOf) -> plan_rebuild.Pages | None:
    """What the reviewed index pages show that the tracked queue does not hold, or None when that comparison cannot be made."""
    try:
        sources = listing_fetch.read_sources(json.loads(Path(SOURCES_FILE).read_text(encoding="utf-8")))
        hosts = json.loads((bundle / "publisher_hosts_scope.json").read_text(encoding="utf-8"))
        queue = json.loads((bundle / "queue.json").read_text(encoding="utf-8"))
        listing = listing_fetch.build_listing(sources, frozenset(hosts["hosts"]), links_of)
        decision = plan_rebuild.decide(plan_rebuild.read_entries(listing.entries), plan_rebuild.reference_from(queue, hosts))
    except (CaptureError, OSError, ValueError, KeyError, TypeError):
        return None
    return plan_rebuild.Pages(decision, listing.unreached, listing.outside)


def read_standing(today: date) -> publisher_calendar.Standing | None:
    """The sources behind their release calendar on a day, or None when the tracked calendar cannot be read."""
    try:
        return publisher_calendar.read(Path.cwd(), today)
    except publisher_calendar.CalendarError:
        return None


def write_plan_report(run: capture_mode.CaptureRun, bundle: Path, links_of: listing_fetch.LinksOf, emit: Callable[[dict], None], today: date) -> None:
    """Store the month's hold report for the owner: every file the reviewed index pages show that the tracked queue does not hold, and every source behind
    its release calendar on ``today``. The two parts are read apart, so one that fails does not hide the other. It adds nothing to a queue and never fails the
    run: a report that has no part or cannot be stored is said so in one fixed line."""
    pages, standing = read_pages(bundle, links_of), read_standing(today)
    if pages is None and standing is None:
        emit({"plan_rebuild": "not_written"})
        return
    try:
        machine, human = plan_rebuild.report_keys(run.root, run.run_id)
        document = plan_rebuild.report(pages, standing, run.run_id)
        capture_mode.put_once(run, machine, json.dumps(document, sort_keys=True, separators=(",", ":")).encode())
        capture_mode.put_once(run, human, plan_rebuild.report_text(pages, standing, run.run_id).encode())
    except (CaptureError, StorageError, OSError, ValueError, KeyError, TypeError, ClientError):
        emit({"plan_rebuild": "not_written"})
        return
    counted = {name: len(document[name]) for name in ("held", "unreached", "behind") if name in document}
    emit({"plan_rebuild": "written"} | counted | {name: document[name] for name in ("known", "not_read") if name in document})


def main(
    environment: Mapping[str, str] | None = None,
    factory: ClientFactory = stored_mirror.default_client,
    opener: Any = None,
    links_of: listing_fetch.LinksOf | None = None,
    lane_runner: publisher_lanes.LaneRunner = publisher_lanes.run_lane_process,
) -> None:
    """Run one publisher task. The job writes one line per process, with its peak memory and byte share, and its processes write one line per unit: its
    snapshot ID, source and status, and for a failed or refused unit its reason and bounded detail. When the evidence check finds problems it also writes one
    line that counts their kinds and shows the first texts, which hold unit keys, snapshot IDs and object keys. No line holds a credential or a body."""
    env = os.environ if environment is None else environment
    missing = [name for name in REQUIRED if not env.get(name)]
    if missing:
        raise PublisherError(f"The publisher job needs {', '.join(missing)}.", LAUNCH_REFUSED)
    if any(env.get(name) for name in RETIRED):
        raise PublisherError("The launch names an inputs archive or a prior state, which the host job never takes.", LAUNCH_REFUSED)
    if env["PUBLISHER_RUN_KIND"] not in KINDS:
        raise PublisherError("The run kind is not one the launch lists.", LAUNCH_REFUSED)
    retry = check_retry(env)
    root = state_root(env)
    emit = publisher_lanes.log_line
    try:
        publish(env, root, retry, factory, opener, links_of, lane_runner, emit)
    except Exception as error:
        # Once the lanes' outcomes are merged, the run keeps them: a record of unattempted units would only make the retry repeat finished units.
        if env["PUBLISHER_RUN_KIND"] == "monthly" and not isinstance(error, publisher_lanes.LanesEnded):
            keep_failed_monthly_record(env, root, factory, emit)
        raise


def keep_failed_monthly_record(env: Mapping[str, str], root: str, factory: ClientFactory, emit: Callable[[dict], None]) -> None:
    """After a monthly run failed, give it the run record its retry reads. A run that stored one keeps it. Otherwise the job stores a failed record that lists
    every unit as not attempted. It stores only as the run itself would: with the task's verified identity, on a root where a bootstrap run passed. Whatever
    stops it is logged as its closed codes, and the failure of the run stands."""
    try:
        storage = task_role.storage_from_environment(env, factory)
        require_bootstrap(storage, root)
        if read_run_record(storage, root, env["RUN_ID"]) is not None:
            return
        bundle = Path.cwd() / host_inputs.BUNDLE
        run = capture_mode.CaptureRun(
            queue_path=bundle / "queue.json",
            specs_path=bundle / "capture_specs.json",
            root=root,
            run_id=env["RUN_ID"],
            storage=storage,
            scratch=workspace_of(env) / "scratch",
            code_sha256=env["CODE_SHA256"],
            bundle_sha256=json.loads((bundle / "inputs.lock.json").read_text(encoding="utf-8"))["bundle_sha256"],
            recheck=True,
        )
        publisher_lanes.store_unstarted(run)
    except Exception as error:
        emit({"failed_run_record": "not_stored", "error_codes": failure_codes_of(error)})
        return
    emit({"failed_run_record": "stored"})


def publish(
    env: Mapping[str, str],
    root: str,
    retry: tuple[str, int] | None,
    factory: ClientFactory,
    opener: Any,
    links_of: listing_fetch.LinksOf | None,
    lane_runner: publisher_lanes.LaneRunner,
    emit: Callable[[dict], None],
) -> None:
    """The run of a launch that was accepted: build the workspace, check it, capture the queue in lanes and check the run. The seed downloads of the workspace
    end at the cutoff of the lanes, and the lanes share what those downloads left of the byte cap."""
    seed_downloads = capture_mode.Observer(capture_mode.BYTE_CAP)
    cutoff = publisher_lanes.lane_cutoff(env, time.time(), time.monotonic())
    try:
        bundle = host_inputs.prepare(Path.cwd(), opener, emit, seed_downloads, cutoff)
    except host_inputs.InputsError as error:
        raise PublisherError(str(error), "publisher_inputs_refused") from None
    startup_check.check_environment("publisher")
    switched = env.get(task_role.KEYS_VARIABLE) == "1"
    startup_check.check_queue_files("publisher", bundle / "queue.json", controls=None, keys=switched, roots={"code": Path.cwd()}, listing=False)
    storage = task_role.storage_from_environment(env, factory)
    if env["PUBLISHER_RUN_KIND"] != "bootstrap":
        require_bootstrap(storage, root)
    recheck_units = outstanding_units(storage, root, *retry) if retry is not None else frozenset()
    before = capture_mode.list_versions(storage, capture_mode.evidence_prefixes(root))
    run = capture_mode.CaptureRun(
        queue_path=bundle / "queue.json",
        specs_path=bundle / "capture_specs.json",
        root=root,
        run_id=env["RUN_ID"],
        storage=storage,
        scratch=workspace_of(env) / "scratch",
        code_sha256=env["CODE_SHA256"],
        bundle_sha256=json.loads((bundle / "inputs.lock.json").read_text(encoding="utf-8"))["bundle_sha256"],
        hosts=bundle / "publisher_hosts_scope.json",
        hosts_approval=bundle / "hosts_approval.json",
        seed=Path.cwd() / host_inputs.SEED,
        task_keys=partial(task_role.TaskKeys, environment=env) if switched else None,
        recheck=env["PUBLISHER_RUN_KIND"] == "monthly",
        manual_stale=manual_stale.for_run if env["PUBLISHER_RUN_KIND"] == "bootstrap" else None,
        recheck_units=recheck_units,
        byte_cap=seed_downloads.byte_cap - seed_downloads.charged,
    )
    if env["PUBLISHER_RUN_KIND"] == "bootstrap" and (lost := manual_stale.start_problems(run, workspace_of(env) / "manual_stale_start")):
        emit(problem_summary(lost))
        raise EvidenceCheckFailed(
            f"{len(lost)} manual unit{'s have' if len(lost) != 1 else ' has'} no verified earlier capture, so the run did not start.", lost
        )
    record = publisher_lanes.execute(run, env, emit, lane_runner)
    problems = capture_mode.check_run(storage, record, before) + manual_stale.evidence_problems(storage, record, workspace_of(env) / "manual_stale_evidence")
    publisher_metrics.run_record(record, env["PUBLISHER_RUN_KIND"], len(problems))
    emit({"counters": record["counters"], "evidence_problems": len(problems)})
    if problems:
        emit(problem_summary(problems))
    if env["PUBLISHER_RUN_KIND"] == "monthly":
        write_plan_report(run, bundle, links_of or listing_readers.links_reader(workspace_of(env) / "listing"), emit, run.clock().date())
    if problems:
        failure = EvidenceCheckFailed(f"The evidence check found {len(problems)} problem{'s' if len(problems) != 1 else ''} in the run.", problems)
        phase_failure.emit_error("check", failure)
        raise failure
    if env["PUBLISHER_RUN_KIND"] == "bootstrap":
        emit({"manual_stale": Counter(item["status"] for item in record["units"].get("manual_stale", []))})
        body = json.dumps({"kind": "bootstrap_run", "run_id": env["RUN_ID"], "code_sha256": env["CODE_SHA256"]}, sort_keys=True).encode()
        capture_mode.put_once(run, bootstrap_key(root, env["RUN_ID"]), body)


def background_failed(args: threading.ExceptHookArgs) -> None:
    publisher_lanes.log_line({"thread_error": failure_codes_of(args.exc_value)})


def dropped(unraisable: sys.UnraisableHookArgs) -> None:
    publisher_lanes.log_line({"unraisable_error": failure_codes_of(unraisable.exc_value)})


def job() -> None:
    """The entry point of the job's process: ``main``, with each failure logged as fixed text. The text of any other exception, of a library's log record, of
    a warning and of an error in a background thread or a finalizer can hold what a provider sent, so none of it reaches the job log. The failure keeps the
    closed codes of its failure record."""
    # A handler on the root logger stops the standard library from printing a library's log record on standard error by itself, and the warnings module then
    # sends its warnings to that logging. The interpreter's hooks for a background thread and a finalizer would print their exceptions.
    logging.captureWarnings(True)
    logging.getLogger().addHandler(logging.NullHandler())
    threading.excepthook = background_failed
    vars(sys)["unraisablehook"] = dropped
    try:
        main()
    except OWN_FAILURES as error:
        raise error from None
    except Exception as error:
        raise JobFailed(failure_codes_of(error)) from None


if __name__ == "__main__":
    resource_peaks.recorded(job)
