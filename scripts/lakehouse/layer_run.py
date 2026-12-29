"""Phase driver of the silver, gold and features ECS jobs that the direct launch starts.

    python -m scripts.lakehouse.layer_run <phase> --layer silver|gold|features --run <run ID> [--input-run <run ID>] [--work /workspace] [--dry-run]

Each ECS container of a job runs one phase on the shared ``/workspace`` (the container names of ``config/orchestration/ecs_broker_jobs.json``):

- silver: ``pin``, ``build``, ``validate``, ``verify``, ``export``, ``publish``, ``upload``
- gold: ``pin``, ``build``, ``validate``, ``export``, ``publish``, ``upload``, ``maintain``
- features: ``pin``, ``build``, ``validate``, ``export``, ``publish``, ``upload``, ``feast``

The release of a held online load is a phase of the features job and no container of its own (ECS allows 10 containers in a
task definition): the last container, ``feast``, runs it. It releases the held online load of a model set after its model was promoted
(``scripts.features.online_release``, which reads the hold record of the features run itself). The launch names the phase in ``LAYER_PHASE``. A features
build leaves it empty: every build phase runs and ``feast`` applies Feast. A release launch sets it to ``release``: every build phase before ``feast`` ends at
once, because they have nothing to do for a run that is already published, and ``feast`` releases, for the model in ``RELEASE_MODEL`` and the features run
in ``FEATURES_RUN``. The release has no pin and no run folder of its own: the run of the launch only names its launch record.

The same container runs the reload of the online store when the launch names ``reload`` in ``LAYER_PHASE``: ``host_session
start`` launches it once per online model set after the services are stable. It needs only ``RELEASE_MODEL`` (the set) and runs
``scripts.features.online_reload``, which picks the run of the set itself, so ``FEATURES_RUN`` stays empty. Every build phase ends at once in a reload launch.
Its result line (loaded, already loaded or skipped, a skip naming a held newer run and the reason) is what ``host_session start`` reads from the task's log.

A features job takes ``FEATURE_SET`` (``--feature-set``): empty is the single path that builds every table, ``base`` the same tables as the base of the model
sets, ``m1`` to ``m6`` one model table each. A model set pins the newest committed base run (``INPUT_RUN_ID`` names it; an older base run is refused) and
builds ``feature_matrix_<set>`` from the domain matrices of that run. Every phase after the pin checks that it names the set the pin recorded.

The first container of the task (``fetch``) has already downloaded and unpacked ``code.tar.gz``. ``pin`` checks its SHA-256 again, records the code
identity and pins the input layer: bronze for silver, the silver run ``--input-run`` for gold, the gold run for features (only the newest committed gold
run: the chain reads what its gold job just published, ``features_input --newest-only``). Every later digest comes
from run folder files, so a phase runs only on the exact output of the phase before. The code is the unpacked archive in ``<work>/code``, the working
folder of every module, and the run folder is ``<work>/code/data/analytics/dbt/runs/<run ID>``.

``publish`` runs the publish steps of the layer and the acceptance checks of the first publish (rows and content fingerprints of every table against
its candidate snapshot before the commit, the commit record against the candidates, the backup and the reconcile record after it). Before any catalog
write it also checks the input. The version listing of the layer's input prefix must be the one taken at the pin (a model set lists only the folder of each
table of its base run, never the whole features prefix, so sibling sets that publish beside it change nothing it checks), and the pin must name exactly the
configured bronze tables (silver) or, as a contract check, the tables of the silver publish contract (gold) or the gold publish contract (features). Two extra
checks run beside them: the staged code objects keep their recorded versions and the backup stored in the bucket equals its record. ``upload``, ``maintain``
and ``feast`` run only for a run that passed them. Any failed check exits 1 and names the phase. Features uploads its run records before ``feast``, because the
commit is already done and a Feast failure must not lose its evidence. ``feast`` then adds the records of its own two steps. ``upload`` also copies the run's
dbt files once to ``metadata/dbt/<layer>/<run>/`` for the catalog, and the run's Glue mirror record on every upload (both best effort).

One publish of a target runs at a time. ``publish`` holds the target's lease from before its input checks until after the record step, and ``maintain``
holds the gold lease while it runs (``publish_lease``). The target is the namespace that the layer's contract gives the run's mode, so an E2E namespace never
blocks the real one. A task with an S3 client keeps the lease in the object ``lakehouse/publish_locks/<namespace>.json`` of its bucket, which expires at the
task deadline plus the time the driver needs to stop the phase. A local warehouse holds an exclusive file lock in the warehouse folder instead. A run that
has neither (a publish fixture on a remote catalog) is refused before any step. A held lease is waited for until shortly before the task deadline, because
the model sets of one features run share the features target and take turns; then the phase fails naming the holder's run and expiry. Before each step the
run checks that it still holds the lease.

``maintain`` is the last gold phase, on every gold run: Iceberg snapshot expiry and orphan-file removal on gold (``scripts.lakehouse.gold_maintenance``)
under the chain rule, so it reads no reader record. It keeps the newest ``retain_sets`` committed sets, branch and tag heads, snapshots newer than the
cutoff and orphans younger than a day.

A run ID is used once. The first real pin writes ``lakehouse/layer_runs/<layer>/<run>/state/pinned.json`` only if it does not exist. A second pin of the
same run ID fails with a named error before it writes anything shared. An interrupted run is not resumed: it restarts under a new run ID after the owner has
checked the abandoned catalog branch. A dry run takes no run ID and leaves no state, so it never blocks the real run. A later phase may be repeated in
the workspace of the same task.

The whole task has a deadline, the one the job catalog gives the job, counted from the start time the init container writes to
``<work>/task_started`` and, when the launch library set ``HAI_DEADLINE_UTC`` (its own absolute deadline, in epoch seconds), no later than that. An init
container that starts late then cannot give the driver a limit that ends after the launcher's. A hand-started task has no launch library to stop it, so every
phase runs under what is left of that deadline and fails by name when it passes. The driver then stops the phase module and every process that module started,
so nothing goes on writing while the task shuts down.

With ``--dry-run`` or ``LAYER_DRY_RUN=1`` the phases up to ``export`` run as usual, because they write only the task's own working folder. ``publish``
then reads the catalog without writing, prints and saves the plan of the real publish, ``upload`` uploads nothing and ``maintain`` and ``feast`` do nothing. The
first dry phase marks the run folder, so a later phase without the flag stays dry. A new ``pin`` clears the mark."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration import archive_reader, run_manifest
from orchestration.pipeline_protocol import PipelineError, digest_file, read_record, seal_copy
from orchestration.training_contract import CODE_RUN
from scripts import data_key, phase_failure, resource_peaks, s3_listing
from scripts.command_flags import Once
from scripts.features import feature_metrics, feature_sets
from scripts.infrastructure import startup_check
from scripts.lakehouse import code_archive, duckdb_bounds, layer_metrics, object_lease, provenance, silver_carry, task_capacity, version_listing
from scripts.lakehouse.gold_publish_record import RUN_ID, SHA256, PublishError, accept_consumer
from scripts.process import TimeoutExpired, run_command

PHASES = {
    "silver": ("pin", "build", "validate", "verify", "export", "publish", "upload"),
    "gold": ("pin", "build", "validate", "export", "publish", "upload", "maintain"),
    "features": ("pin", "build", "validate", "export", "publish", "upload", "feast"),
}
RELEASE_PHASE = "release"  # the launch name that makes the last container (feast) release a held online load instead of applying Feast
RELOAD_PHASE = "reload"  # the launch name that makes the last container (feast) reload the online store of a model set instead
RELEASE_RUNNER = "feast"  # the container of the features task that runs a release or reload launch
PHASE_VARIABLE, MODEL_VARIABLE, FEATURES_RUN_VARIABLE = "LAYER_PHASE", "RELEASE_MODEL", "FEATURES_RUN"
LINEAGE_VARIABLE = "LINEAGE_INVOCATION"  # filled by the launch in the pin and upload containers only (orchestration/job_lineage.py)
LINEAGE_NAMED_ERRORS = ("LineageRefused", "EvidenceUnavailable", "EvidenceDenied")  # lineage errors whose texts name a record and a rule, never a credential
LINEAGE_PHASES = (
    "pin",
    "upload",
)  # the phases that send lineage events: a START after the pin, the per-table events after the upload and a FAIL after either failed
STEP_SECONDS = 4 * 3600
STEP_GRACE_SECONDS = 60  # the process runner stops a module this long after the timer of run_module should have
LEASE_PREFIX = "lakehouse/publish_locks"  # one publish lease object per publish target: <prefix>/<namespace>.json in the run's bucket
LEASE_POLL_SECONDS = 5.0  # how often a waiting run reads a held lease again
LEASE_RETRY_PAUSE_SECONDS = 0.5  # the pause after another run's conditional write beat this run's takeover of an expired lease and the lease was read again
# A held lease is waited for until this long before the task deadline (21600 s for each layer task), so the phase fails naming the holder before the
# deadline stops it. The wait has no shorter bound: the model sets of the features layer share its lease and publish one after another, and a set may
# wait for the publishes of every set launched with it.
LEASE_WAIT_RESERVE_SECONDS = 30.0
# The acquisition deadline is the end of the wait, or this long (within the task deadline) when the wait is zero, so a run that starts late still
# reads the lease once and names its holder. Every S3 call and every pause of the acquisition ends by it.
LEASE_ATTEMPT_SECONDS = 10.0
# Past the task deadline (plus STEP_GRACE_SECONDS for the process runner's backstop), the driver stops every process of the phase. The listing of those
# processes takes at most 10 s (descendants), and a request that a stopped child had already sent can still be applied by the service while the client
# waits for its reply, which botocore gives up after 60 s (its default read timeout). 120 s holds both with 50 s to spare, so a lease that has expired
# belongs to a run that writes nothing more. Every layer task runs on the one ECS host and reads its clock, so the run that writes an expiry and the run that
# compares it share one clock and the margin needs no allowance for skew.
LEASE_STOP_MARGIN_SECONDS = 120.0
LOCAL_LEASE_FILE = ".publish_lock_{name}"  # in a local warehouse: the file whose exclusive flock is the lease of one publish target
HELD_LOCKS: list[int] = []  # the descriptors of the local leases this driver holds; every module it starts inherits them (local_lease)
BUCKET_FILE = Path("/workspace/infra/deployment.auto.tfvars.json")  # the path gold_publish.build_store reads for the backup bucket
UPLOAD_PREFIX = "lakehouse/layer_runs"
JOBS_FILE = Path(__file__).resolve().parents[2] / "config/orchestration/ecs_broker_jobs.json"  # the deadline of each job
STARTED_FILE = "task_started"  # in the work folder: the init container writes the start time of the whole task
LAUNCH_DEADLINE = "HAI_DEADLINE_UTC"  # the absolute deadline of the launch in epoch seconds, set by the launch library (empty in a hand-started task)
EPOCH_SECONDS = re.compile(r"[0-9]{1,12}")  # the form of the launch deadline
PHASE_DEADLINE = "HAI_PHASE_DEADLINE_EPOCH"  # read by scripts.features.features_build: the time by which the phase must end
FINGERPRINT = re.compile(r"-?[0-9]{1,38}")  # what the publisher emits: the decimal string of a sum cast to DECIMAL(38, 0)
INPUT_LAYER = {"silver": "bronze", "gold": "silver", "features": "gold"}  # the layer whose data each layer reads
LIST_PAGES = 2000  # pages of the input version listing, 1000 versions each: a larger prefix is refused instead of listed in part
STAGE_PREFIX = "lakehouse/run_stage"
STAGED_INPUTS = ("code.tar.gz", "code.sha256")  # the objects the fetch container read; the pin phase records their versions
DBT_ARTIFACTS = ("manifest.json", "catalog.json", "run_results.json")
DBT_ARTIFACT_PREFIX = "metadata/dbt/"
INPUTS_RECORD = "table_inputs.json"  # beside the dbt copy of a run: each published table with the tables its model reads
MIRROR_RECORD = "mirror.json"  # in the publish folder, copied beside the dbt copy of a run: how the Glue registration of each published table ended
DBT_RUN_PREFIX = "metadata/dbt/{layer}/{run}/"  # each layer run's own write-once copy for the catalog, one dbt workflow per layer run
# The code copy, the bulk input extracts, the build file the sealed copy repeats and the working databases of the features build, which hold a copy of gold.
NOT_UPLOADED = ("snapshot", "silver_input", "gold_input", "staging.duckdb", "features_work")
FEAST_RECORDS = ("feast_apply.json", "feast_materialize.json")
APPLY_RECORD, MATERIALIZE_RECORD = FEAST_RECORDS  # put once by the feast phase, never by the run folder upload: a later upload must not replace them
APPLY_IDENTITY = ("run_id", "mode", "feature_set", "publication", "base_publication")  # the publication an apply record names, and the set's base
MATERIALIZE_IDENTITY = ("run_id", "mode", "publication", "feature_schema_sha256")  # what a single path materialize record says of the publication it loaded
HOLD_RECORD = "online_hold.json"  # a model set whose online load is held leaves it in the run folder; the release reads it from the run prefix
DBT_TARGET = {"features": Path("features_work/build/target")}  # where each layer build writes its dbt artifacts, beside the default <run>/target
DRY_ENV = "LAYER_DRY_RUN"
DRY_MARKER = "dry_run"  # in the run folder: once a task has a dry phase, every later phase of it is dry
PLAN_FILE = "publish/dry_run_plan.json"
PLAN_PREFIX = "DRY_RUN_PLAN "  # the printed plan line, so the owner can find it in the task log
SUITES = "data_contracts/great_expectations"
FEATURE_FILES = [
    "--schema",
    "data_contracts/features/feature_schema.json",
    "--contract",
    "data_contracts/lakehouse/features_publish.json",
]  # in the code folder
MEMORY_RECORD = "validate_memory.json"  # in the run folder: the process memory and page cache the task held during validate (uploaded with the folder)
CGROUP_ROOT = Path("/")  # where the cgroup files of the task are read from
MEMORY_SAMPLE_SECONDS = 5.0
MEMORY_SAMPLE_JOIN_SECONDS = 10.0
QUALITY = {"silver": ("silver",), "gold": ("cross",), "features": ("features",)}  # gold's cross pass runs the gold suites too, so gold has no pass of its own
PIN_FILE = {"silver": "pins.json", "gold": "silver_pins.json", "features": "gold_pins.json"}
INPUT_FOLDER = {"gold": "silver_input", "features": "gold_input"}
RECORD_FILE = {"silver": "silver_snapshot.json", "features": "features_snapshot.json"}  # gold records nothing: its snapshot set is the commit record
FULL_VARIABLE = "SILVER_FULL_BUILD"  # 1, true or yes: the silver run is Built whatever its predecessor recorded (``--full``)
SKIPPING_PHASES = ("build", "validate", "verify", "export")  # a carried silver run ends each of them at once


class StepError(RuntimeError):
    """A phase cannot prove its input or a module it ran failed."""


class RefusedTogether(StepError):
    """The startup check and the capacity derivation of a build both refused. ``failure_codes`` and ``failure_facts`` hold both causes in closed form."""

    def __init__(self, message: str, codes: tuple[str, ...], facts: dict[str, int]) -> None:
        super().__init__(message)
        self.failure_codes = codes
        self.failure_facts = facts


@dataclass(frozen=True)
class Job:
    layer: str
    run: str
    mode: str
    code: Path
    local: Path | None = None
    dry_run: bool = False
    input_run: str = ""
    feature_set: str = ""  # features only: empty is the single path, else base or a model set
    code_run: str = ""  # the run whose staged code the task fetched: a chain layer fetches the bronze run's code, not code staged under its own run ID

    @property
    def staged_run(self) -> str:
        return self.code_run

    @property
    def folder(self) -> Path:
        return self.code / "data/analytics/dbt/runs" / self.run

    @property
    def publish_folder(self) -> Path:
        return self.folder / "publish"

    @property
    def model_set(self) -> bool:
        return self.layer == "features" and self.feature_set in feature_sets.MODEL_SETS

    @property
    def set_flags(self) -> list[str]:
        """The set argument of the modules that scope their work to a set."""
        return ["--feature-set", self.feature_set] if self.feature_set else []

    @property
    def pin_name(self) -> str:
        """The pin record of the layer's input: a model set pins a base run, which sits in the features layer."""
        return "base_pins.json" if self.model_set else PIN_FILE[self.layer]

    @property
    def input_name(self) -> str:
        return "base_input" if self.model_set else INPUT_FOLDER[self.layer]

    @property
    def local_flags(self) -> list[str]:
        return ["--local-warehouse", str(self.local)] if self.local else []


def descendants(root: int) -> list[int]:
    """Every process started, directly or not, by ``root``. A killed module leaves its own children behind, such as the Spark JVM of a publish step."""
    parents: dict[int, int] = {}
    proc = Path("/proc")
    if proc.is_dir():
        for entry in proc.iterdir():
            if entry.name.isdigit():
                try:
                    parents[int(entry.name)] = int((entry / "stat").read_text().rsplit(")", 1)[1].split()[1])
                except (OSError, ValueError, IndexError):
                    continue
    else:
        listing = run_command("ps", ["-A", "-o", "pid=,ppid="], timeout=10).stdout
        parents = {int(pid): int(parent) for pid, parent in (line.split() for line in listing.splitlines() if line.strip())}
    found, frontier = [], [root]
    while frontier:
        parent = frontier.pop()
        for pid, owner in parents.items():
            if owner == parent and pid not in found:
                found.append(pid)
                frontier.append(pid)
    return found


def kill_descendants() -> None:
    """Stop everything the driver started: after a deadline nothing of the phase may go on writing while the container shuts down."""
    for pid in descendants(os.getpid()):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, signal.SIGKILL)


def run_module(job: Job, module: str, arguments: Sequence[str | Path], environment: dict[str, str] | None = None) -> str:
    """Run ``python -m module`` in the code folder and return its standard output; a nonzero exit or a step limit names the module.

    The limit is enforced here and not by the process runner, because the runner kills only the module: its children would then belong to no process the
    driver can find. A timer stops the whole tree at the limit, while the module still links it. The runner's own limit is a later backstop.
    """
    expired = threading.Event()

    def stop_tree() -> None:
        expired.set()
        kill_descendants()

    child = {**os.environ, **(environment or {})}
    if job.layer == "features":
        child[feature_sets.VARIABLE] = job.feature_set  # the set main checked: the task's all becomes the single path's empty value
    watchdog = threading.Timer(STEP_SECONDS, stop_tree)
    watchdog.daemon = True
    watchdog.start()
    try:
        done = run_command(
            sys.executable,
            ["-m", module, *map(str, arguments)],
            cwd=job.code,
            env=child,
            timeout=STEP_SECONDS + STEP_GRACE_SECONDS,
            pass_fds=HELD_LOCKS,
        )
    except TimeoutExpired:
        expired.set()
        raise StepError(f"{module} ran longer than {STEP_SECONDS} seconds") from None
    finally:
        watchdog.cancel()
        kill_descendants()
    if expired.is_set():
        raise StepError(f"{module} ran longer than {STEP_SECONDS} seconds")
    sys.stdout.write(done.stdout)
    sys.stderr.write(done.stderr)
    if done.returncode and duckdb_bounds.cap_reached(done.stdout + done.stderr):
        raise StepError(
            f"{module} stopped at the temporary storage cap of DuckDB: it needed more than HAI_DUCKDB_MAX_TEMP_BYTES = {child['HAI_DUCKDB_MAX_TEMP_BYTES']} "
            f"bytes in HAI_DUCKDB_TEMP_DIRECTORY = {child['HAI_DUCKDB_TEMP_DIRECTORY']}, the share of the scratch space that was free when the phase started. "
            "Raise the scratch size of the layer task only after a measured need, or reduce what the phase holds on disk."
        )
    if done.returncode:
        raise StepError(f"{module} exited {done.returncode}")
    return done.stdout


def capacity_profile(layer: str, phase: str) -> str:
    """The thread profile of a phase for ``task_capacity``: the features build holds more memory for each thread than any other phase."""
    return "features_build" if (layer, phase) == ("features", "build") else "default"


def phase_deadline_environment(job: Job) -> dict[str, str]:
    """The absolute time (epoch seconds) by which the phase module must end: what is left of the task deadline, and no more than one step of this driver."""
    left = min(task_seconds_left(job), STEP_SECONDS)
    if left <= 0:
        raise StepError("the task deadline has passed")
    return {PHASE_DEADLINE: f"{time.time() + left:.0f}"}


def task_seconds_left(job: Job) -> float:
    """Seconds left of the whole task: the job's deadline in the job catalog, counted from the start time that the init container wrote, and no more than what
    is left of the launch's own absolute deadline (``HAI_DEADLINE_UTC``), so a late init container cannot make the driver outlast the launcher. A hand-started
    task has no launch library to stop it, so the driver enforces the deadline itself."""
    limit = float(json.loads(JOBS_FILE.read_text())["jobs"][job.layer]["deadline_seconds"])
    started = job.code.parent / STARTED_FILE
    if not started.is_file():
        started.parent.mkdir(parents=True, exist_ok=True)
        started.write_text(f"{time.time():.0f}\n")
    left = limit - (time.time() - float(started.read_text()))
    text = os.environ.get(LAUNCH_DEADLINE, "")
    if not text:
        return left
    if not EPOCH_SECONDS.fullmatch(text):
        raise StepError(f"{LAUNCH_DEADLINE} is {text!r}, not a time in epoch seconds")
    return min(left, int(text) - time.time())


@contextmanager
def task_deadline(job: Job) -> Iterator[None]:
    """Run one phase under what is left of the task deadline: a phase that starts late or runs too long fails by name."""
    left = task_seconds_left(job)
    if left <= 0:
        raise StepError("the task deadline has passed")

    def expire(signum: int, frame: Any) -> None:
        kill_descendants()
        raise StepError("the task deadline passed during the phase")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, left)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def s3_client() -> Any:
    import boto3

    return boto3.client("s3")


def identity(job: Job) -> dict[str, Any]:
    return read_record(job.folder, "layer_run.json")[0]


def source_digest(job: Job) -> str:
    """The digest of the code the pin phase unpacked, computed again; it must still be the one the pin recorded."""
    digest = provenance.tree_digest(job.folder / "snapshot")
    if digest != identity(job)["source_sha256"]:
        raise StepError("the code snapshot changed after the pin phase")
    return digest


def input_digests(job: Job) -> tuple[str, str | None]:
    """The digest of the layer's input pin and of its input extract (silver has none)."""
    pin = digest_file(job.folder / job.pin_name)
    return (pin, None) if job.layer == "silver" else (pin, digest_file(job.folder / job.input_name / "manifest.json"))


def staged_objects(client: Any, bucket: str, run: str) -> dict[str, dict[str, Any]]:
    """The version, entity tag and size of each staged input object, as the bucket reports them now."""
    found = {}
    for name in STAGED_INPUTS:
        head = client.head_object(Bucket=bucket, Key=f"{STAGE_PREFIX}/{run}/inputs/{name}")
        found[name] = {"version_id": head.get("VersionId", ""), "etag": head["ETag"], "bytes": head["ContentLength"]}
    return found


def input_prefix(job: Job) -> str:
    """The prefix of the layer's input. A model set reads the domain matrices of its base run, which share the features prefix with the tables that its sibling
    sets write, so ``input_prefixes`` narrows it."""
    return f"lakehouse/{'features' if job.model_set else INPUT_LAYER[job.layer]}/"


def input_prefixes(job: Job) -> list[str]:
    """The prefixes whose versions the run read: the input layer's prefix, or for a model set the folder of each table of its base run.

    The build reads the domain matrices, and the Feast step verifies the head of every table that the base run published (the spine, the support and label
    tables, the build inputs) and reads the label schema. The base run publishes every table of the features contract. The tables of the model sets are not in
    it, so the tables that sibling sets publish stay outside, as do the publish ledger and the catalog backups."""
    if not job.model_set:
        return [input_prefix(job)]
    from scripts.features import features_publish

    return [f"{input_prefix(job)}{table}/" for table in sorted(features_publish.publish_plan(job.mode).tables)]


def input_listing(client: Any, bucket: str, prefix: str) -> dict[str, Any]:
    """The version listing of the layer's input prefix as one digest and a count: every version and delete marker with its ID, entity tag and size. The rule
    is ``version_listing.canonical_digest``, which the owner's acceptance report uses too. The listing is read page by page and never held whole. It is bounded
    by ``LIST_PAGES`` and by the task deadline, and a prefix that does not fit is refused."""

    def entries() -> Iterator[version_listing.Entry]:
        markers: dict[str, str] | None = {}
        seen: list[dict[str, str]] = []
        for _ in range(LIST_PAGES):
            page = client.list_object_versions(Bucket=bucket, Prefix=prefix, **(markers or {}))
            markers = s3_listing.following(page, s3_listing.VERSIONS, lambda reason: StepError(f"the version listing of {prefix}: {reason}"), seen)
            found = [("V", item) for item in page.get("Versions", [])] + [("D", item) for item in page.get("DeleteMarkers", [])]
            for kind, item in sorted(found, key=lambda entry: entry[1]["Key"]):
                yield kind, item["Key"], item["VersionId"], item.get("ETag", ""), item.get("Size", 0)
            if markers is None:
                return
        raise StepError(f"the version listing of {prefix} is larger than {LIST_PAGES} pages: refusing to compare a partial listing")

    return version_listing.canonical_digest(prefix, entries())


def input_record(job: Job, client: Any, bucket: str) -> dict[str, Any]:
    """The listing the pin records and publish compares. A layer has one listing of its input prefix. A model set has one listing per table folder of its
    base run, and a folder without an object is refused: the pin would then guard nothing there."""
    prefixes = input_prefixes(job)
    if not job.model_set:
        return input_listing(client, bucket, prefixes[0])
    listings = {prefix: input_listing(client, bucket, prefix) for prefix in prefixes}
    empty = [prefix for prefix, listing in listings.items() if not listing["versions"]]
    if empty:
        raise StepError(f"the input folders {empty} hold no object: the input listing would guard nothing there")
    return {"prefixes": listings}


def claim_run(job: Job, bucket: str, client: Any) -> None:
    """Take the run ID, once. The first pin of a real run writes ``state/pinned.json`` under the run's prefix only if no such object exists, so a second
    task for the same run ID is refused here, before it unpacks, pins or writes anything shared. An interrupted run is not resumed: it restarts under a new
    run ID after the owner has checked the abandoned catalog branch."""
    key = f"{UPLOAD_PREFIX}/{job.layer}/{job.run}/state/pinned.json"
    body = json.dumps({"run_id": job.run, "layer": job.layer, "mode": job.mode}, sort_keys=True) + "\n"
    try:
        client.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*", **data_key.put_arguments())
    except client.exceptions.ClientError as error:
        if error.response["Error"]["Code"] not in ("PreconditionFailed", "ConditionalRequestConflict"):
            raise
        raise StepError(
            f"run {job.run} already has state in the bucket ({key}). A used run ID is never resumed: "
            "check the abandoned catalog branch, then start a new run ID"
        ) from None


def check_input_versions(job: Job, bucket: str, client: Any) -> None:
    """The input prefixes hold the same versions as when the pin phase listed them: nothing added, replaced or deleted during the run."""
    recorded = identity(job).get("input_listing")
    if not recorded:
        raise StepError("the pin phase recorded no listing of the input versions")
    current = input_record(job, client, bucket)
    if current == recorded:
        return
    if job.model_set:
        before = recorded.get("prefixes", {})
        moved = sorted(prefix for prefix, listing in current["prefixes"].items() if before.get(prefix) != listing)
        raise StepError(f"an input version changed during the run: the listing of {', '.join(moved)} differs from the one taken at the pin")
    raise StepError(f"an input version changed during the run: the listing of {recorded['prefix']} differs from the one taken at the pin")


def staged_manifest(job: Job) -> run_manifest.RunManifest:
    """The run manifest of the staged code archive, as unpacked in the code folder: the one input that names the run's pin tables."""
    try:
        return run_manifest.read_file(job.code / run_manifest.MANIFEST_NAME)
    except run_manifest.ManifestError as error:
        raise StepError(str(error)) from None


def staged_declared(job: Job) -> dict[str, Any] | None:
    """The declared lineage of a silver job from the run manifest of its staged code, never a checkout; None for the other jobs."""
    if job.layer != "silver" or job.model_set:
        return None
    from orchestration import ecs_lineage

    return ecs_lineage.declared_from_manifest("silver", staged_manifest(job))


def check_pin_tables(job: Job) -> None:
    """Silver: the pin names exactly the configured bronze tables. Gold and features: the pin step has already read the publish_runs row of the input run and
    pinned its snapshot set, so this compares the pin's table list with the tables of the input layer's publish contract. The publish container holds the
    writer pair, which has no grant on the input namespace, so it cannot read the row again. scripts.lakehouse.layer_acceptance compares the pin with the
    saved records of the input run."""
    if job.layer == "silver":
        pinned = set(json.loads((job.folder / PIN_FILE["silver"]).read_text()))
        wanted, source = set(staged_manifest(job).pin_tables), run_manifest.MANIFEST_NAME
    elif job.layer == "gold":
        pinned = set(read_record(job.folder, PIN_FILE["gold"])[0].get("snapshot_set", {}))
        wanted, source = set(publish_contract(replace(job, layer="silver")).tables), "the silver publish contract"
    elif job.model_set:
        from scripts.features import features_input

        pinned = set(read_record(job.folder, job.pin_name)[0].get("snapshot_set", {}))
        wanted, source = set(features_input.base_tables()), "the domain matrices of the features contract"
    else:
        pinned = set(read_record(job.folder, PIN_FILE["features"])[0].get("snapshot_set", {}))
        wanted, source = set(publish_contract(replace(job, layer="gold")).tables), "the gold publish contract"
    if pinned != wanted:
        kind = " (a contract check, not a publish_runs row comparison)" if job.layer != "silver" else ""
        raise StepError(f"the {job.layer} pin's table list differs from {source}{kind}: missing {sorted(wanted - pinned)}, extra {sorted(pinned - wanted)}")


def check_input_objects(job: Job, bucket: str, client: Any) -> None:
    """The staged input objects are the ones the pin phase recorded, version by version."""
    recorded = identity(job).get("input_objects")
    if not recorded:
        raise StepError("the pin phase recorded no versions of the staged input objects")
    if staged_objects(client, bucket, job.staged_run) != recorded:
        raise StepError("a staged input object changed after the pin phase")


def check_stored_backup(job: Job, bucket: str, client: Any) -> None:
    """The catalog backup in the bucket is the one the backup record names, byte for byte, and belongs to this run."""
    prefix = publish_contract(job).backup_prefix
    backup = read_record(job.publish_folder, "backup.json")[0]
    if not prefix:
        raise StepError("the layer's publish contract names no backup prefix")
    stored = client.get_object(Bucket=bucket, Key=f"{prefix}{backup['name']}")["Body"].read()
    if hashlib.sha256(stored).hexdigest() != backup.get("backup_sha256") or json.loads(stored).get("run_id") != job.run:
        raise StepError("the stored backup differs from the backup record or belongs to another run")


def check_stored_committed_snapshot(job: Job, bucket: str, client: Any) -> None:
    """After the commit and before the upload: the post-commit recovery snapshot of this run is in the bucket and names the committed snapshot set and the main
    snapshot of each table."""
    from scripts.lakehouse.gold_publish import committed_name

    prefix = publish_contract(job).backup_prefix
    commit = read_record(job.publish_folder, "commit.json")[0]
    if not prefix:
        raise StepError("the layer's publish contract names no backup prefix, so there is no recovery snapshot")
    try:
        stored = client.get_object(Bucket=bucket, Key=f"{prefix}{committed_name(job.run)}")["Body"].read()
        document = json.loads(stored)
    except StepError:  # the task deadline's alarm may land here: it ends the phase, as anywhere else in it
        raise
    except Exception:
        raise StepError("the recovery snapshot of this run cannot be read from the bucket or is not JSON") from None
    wanted = commit.get("snapshot_set")
    tables = document.get("tables") if isinstance(document, dict) else None
    problems = []
    if not isinstance(document, dict) or (document.get("schema"), document.get("kind"), document.get("run_id")) != (2, "committed", job.run):
        problems.append("it is not a committed schema 2 snapshot of this run")
    elif document.get("snapshot_set") != wanted:
        problems.append("its snapshot set differs from the commit record")
    elif not isinstance(tables, dict) or any(
        not isinstance(tables.get(name), dict) or tables[name].get("main_snapshot_id") != value for name, value in dict(wanted or {}).items()
    ):
        problems.append("the main snapshot of a table differs from the snapshot set")
    if problems:
        raise StepError("publish acceptance failed: the recovery snapshot " + "; ".join(problems))


def bundle(job: Job, archive: Path, code_sha256: str, evidence: dict[str, Any] | None = None) -> None:
    """Check the archive digest, unpack it, copy the dbt project and packages into the snapshot layout and record the code identity. The archive is read by
    the one bounded reader (``orchestration/archive_reader.py``) with the checks of the fetch container: its file type and size cap before it is opened
    (without blocking) and before any byte is read, its deadline, its digest, its commit ID, its run manifest and every expanded byte."""
    if not SHA256.fullmatch(code_sha256):
        raise StepError("code.tar.gz does not match the expected SHA-256")
    job.code.mkdir(parents=True, exist_ok=True)
    try:
        revision = archive_reader.unpack_file(archive, job.code, digest=code_sha256)
    except archive_reader.ArchiveRefused as error:
        if "does not hash" in str(error):
            raise StepError("code.tar.gz does not match the expected SHA-256") from None
        raise StepError(f"code.tar.gz is refused: {error}") from None
    if staged_manifest(job).git_revision != revision:
        raise StepError(f"the run manifest of code.tar.gz does not name the archive's revision {revision}")
    snapshot = job.folder / "snapshot"
    shutil.rmtree(snapshot, ignore_errors=True)
    for name, source in (("project", "dbt"), ("packages", "dbt_packages")):
        shutil.copytree(job.code / source, snapshot / name)
    record: dict[str, Any] = {
        "run_id": job.run,
        "layer": job.layer,
        "mode": job.mode,
        "code_run": job.staged_run,
        "code_sha256": code_sha256,
        "git_revision": revision,
    }
    record["source_sha256"] = provenance.tree_digest(snapshot)
    if job.feature_set:
        record["feature_set"] = job.feature_set
    record |= evidence or {}
    (job.folder / "layer_run.json").write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")


def check_input_run(job: Job) -> None:
    """Gold and features pin a committed run of the layer below, which the caller must name. Checked before the run ID is claimed."""
    if job.layer != "silver" and not RUN_ID.fullmatch(job.input_run):
        raise StepError(f"the {job.layer} pin needs the input run ID (INPUT_RUN_ID or --input-run)")


def check_code_run(job: Job) -> None:
    """Every phase after the pin must name the code run that the pin recorded: a container that dropped the variable or got another one is refused."""
    recorded = identity(job).get("code_run")
    if recorded != job.code_run:
        raise StepError(f"CODE_RUN_ID {job.code_run!r} differs from the code run {recorded!r} that the pin recorded")


def check_feature_set(job: Job) -> None:
    """Every phase after the pin must name the feature set that the pin recorded: a container that dropped the variable or got another one is refused."""
    recorded = identity(job).get("feature_set", "")
    if recorded != job.feature_set:
        raise StepError(f"FEATURE_SET {job.feature_set!r} differs from the feature set {recorded!r} that the pin recorded")


def check_archive(archive: Path, code_sha256: str) -> None:
    """Refuse an archive the pin cannot use before the run ID is claimed, so a bad artifact does not consume the approved ID."""
    try:
        code_archive.check(archive, expected=code_sha256)
    except (code_archive.ArchiveError, OSError) as error:
        raise StepError(f"code_archive: {error}") from None


def pin(job: Job) -> None:
    if job.layer == "silver":
        run_module(job, "scripts.lakehouse.pins", ["pin", "--run", job.run, "--manifest", job.code / run_manifest.MANIFEST_NAME])
        return
    record = job.folder / job.pin_name
    common = ["--run", job.run, "--mode", job.mode, "--source-run", job.input_run]
    if job.layer == "gold":
        run_module(job, "scripts.lakehouse.silver_publish", ["pin", *common, "--record", record, *job.local_flags])
        arguments: list[str | Path] = [
            "--run",
            job.run,
            "--mode",
            job.mode,
            "--expected-pin-sha256",
            digest_file(record),
            "--folder",
            job.folder,
            *job.local_flags,
        ]
        run_module(job, "scripts.lakehouse.silver_input", arguments)
        return
    run_module(
        job, "scripts.features.features_input", ["pin", *common, "--newest-only", "--folder", job.folder, "--record", record, *job.set_flags, *job.local_flags]
    )
    run_module(
        job,
        "scripts.features.features_input",
        ["read", "--run", job.run, "--mode", job.mode, "--expected-pin-sha256", digest_file(record), "--folder", job.folder, *job.set_flags, *job.local_flags],
    )
    if read_record(job.folder, job.pin_name)[0].get("source_run_id") != job.input_run:
        raise StepError(f"the features pin names another {'base' if job.model_set else 'gold'} run than INPUT_RUN_ID")


def read_object(client: Any, bucket: str, key: str) -> bytes | None:
    """One small object of the bucket, or None when it cannot be read: a record that cannot be read makes the silver run Built."""
    try:
        return bytes(client.get_object(Bucket=bucket, Key=key)["Body"].read())
    except StepError:  # the task deadline's alarm may land here: it ends the phase, as anywhere else in it
        raise
    except Exception:  # any failure of the read is a record that cannot be read
        return None


def previous_head(job: Job) -> Any:
    """The newest committed silver set of the run's namespace and the tables whose main head is not its snapshot, read-only (``silver_publish head``), or
    the reason it cannot be read. ``silver_carry.decide`` checks the record."""
    path = job.folder / silver_carry.HEAD_RECORD
    path.unlink(missing_ok=True)
    try:
        run_module(job, "scripts.lakehouse.silver_publish", ["head", "--run", job.run, "--mode", job.mode, "--record", path, *job.local_flags])
        return json.loads(path.read_text())
    except (StepError, OSError, ValueError) as error:
        if task_seconds_left(job) <= 0:
            raise
        return f"the last committed silver run cannot be read ({type(error).__name__})"


def silver_namespace(job: Job) -> str:
    return str(publish_contract(job).namespaces[job.mode])


def record_shape(job: Job, bucket: str, client: Any, full: bool) -> silver_carry.Carried | silver_carry.Built:
    """Silver, after the pin: decide the run's shape (``silver_carry.decide``) and write ``silver_carry.json`` once. Only a run with a bucket client reads
    the last committed run's uploaded records; any other run is Built."""
    namespace = silver_namespace(job)
    try:
        inputs = silver_carry.inputs_of(job.folder, namespace)
    except silver_carry.CarryError as error:
        raise StepError(f"the silver carry inputs of this run cannot be computed: {error}") from None
    head: Any = "this run reads no earlier silver records (no bucket client: a local or fixture run)"
    record = snapshot = None
    if client is not None and bucket and not full:
        head = previous_head(job)
        source = head.get("run_id") if isinstance(head, dict) else None
        if source == job.run:  # a repeat of a committed run ID (a dry run; a real one is refused at the claim) carries nothing from itself
            head = f"this run {job.run} is already the newest committed silver run"
        elif isinstance(source, str) and RUN_ID.fullmatch(source):
            prefix = f"{UPLOAD_PREFIX}/silver/{source}/"
            record = read_object(client, bucket, prefix + silver_carry.RECORD)
            snapshot = read_object(client, bucket, prefix + silver_carry.SNAPSHOT_RECORD)
    decision = silver_carry.decide(full=full, head=head, record=record, snapshot=snapshot, inputs=inputs, tables=publish_contract(job).tables)
    document = silver_carry.carry_record(job.run, decision, inputs)
    path = job.folder / silver_carry.RECORD
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)
    shown = f"carried from {decision.source_run}" if isinstance(decision, silver_carry.Carried) else f"built: {decision.reason}"
    sys.stdout.write(f"silver carry: run {job.run} is {shown}\n")
    return decision


def carried(job: Job) -> silver_carry.Carried | None:
    """The carried shape of a silver run, derived again from the run folder (``silver_carry.shape``), or None for a built run or another layer."""
    if job.layer != "silver":
        return None
    found = silver_carry.shape(job.folder, job.run, silver_namespace(job))
    return found if isinstance(found, silver_carry.Carried) else None


def verify(job: Job) -> None:
    """Silver only: no bronze table moved since the pin."""
    run_module(job, "scripts.lakehouse.pins", ["verify", "--run", job.run, "--manifest", job.code / run_manifest.MANIFEST_NAME])


def link_profile_folder(job: Job) -> None:
    """The tracked dbt profiles keep their database at /workspace/out/staging.duckdb. Make that folder a link to the run folder, so the build writes the
    file that validation and the sealed copy read."""
    out = job.code.parent / "out"
    if out.is_symlink():
        out.unlink()
    elif out.exists():
        raise StepError(f"{out} exists and is not a link to a run folder")
    out.symlink_to(job.folder)


def build(job: Job) -> None:
    link_profile_folder(job)
    source = source_digest(job)
    input_sha, extract = input_digests(job)
    snapshot = job.folder / "snapshot"
    environment = {
        "DBT_PACKAGES_INSTALL_PATH": str(snapshot / "packages"),
        "DBT_TARGET_PATH": str(job.folder / "target"),
        "DBT_LOG_PATH": str(job.folder / "logs"),
        "STAGING_E2E_CASE": str(job.folder),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    if job.layer == "silver" and job.mode == "real":
        environment |= {
            provenance.VARIABLE_RUN_ID: job.run,
            provenance.VARIABLE_TREE: source,
            provenance.VARIABLE_PINS_SHA: input_sha,
            provenance.VARIABLE_PINS_JSON: (job.folder / "pins.json").read_text(),
            provenance.VARIABLE_REVISION: identity(job)["git_revision"],
            provenance.VARIABLE_REQUIRED: "1",
        }
    # The features builder takes the parent of --project as the repository root and reads the contracts and seeds there, so it gets the code folder.
    project = job.code / "dbt" if job.layer == "features" else snapshot / "project"
    arguments: list[str | Path] = ["--mode", job.mode, "--run", job.run, "--folder", job.folder, "--project", project]
    arguments += ["--source-sha256", source, "--input-sha256", input_sha, *(["--extract-sha256", extract] if extract else [])]
    if job.layer == "gold":
        arguments += [
            "--suites",
            Path(SUITES),
        ]  # the quality suites and, beside them, the gold contract: the build checks that gold reads no silver table the pin left out
    try:
        if job.layer == "features":
            run_module(job, "scripts.features.features_build", [*arguments, *job.set_flags], environment | phase_deadline_environment(job))
        else:
            run_module(job, "scripts.lakehouse.pipeline_build", ["--layer", job.layer, *arguments], environment)
    finally:
        push_dbt_results(job)


def push_dbt_results(job: Job) -> None:
    """Hand the dbt run of the build to the exit push; a missing file adds nothing and nothing here can fail the job."""
    layer_metrics.dbt_file(job.folder / DBT_TARGET.get(job.layer, Path("target")) / "run_results.json")


def push_quality_results(job: Job) -> None:
    """Hand the quality gates of the layer to the exit push, with the same rule."""
    for kind in QUALITY.get(job.layer, ()):
        layer_metrics.quality_file(kind, job.folder / f"quality_{kind}" / "result.json")


class MemorySampler:
    """Read the task's ``memory.stat`` every ``interval`` seconds while a phase runs, keep the highest process memory and page cache, and write the record.

    The cgroup peak counts page cache, so a record of both shows whether a high peak was process memory or cache. The record is evidence only and never
    changes the phase: every read runs in the sampler's own thread, the phase waits at most ``MEMORY_SAMPLE_JOIN_SECONDS`` for it to stop, and the phase's
    own exception always goes on unchanged. A thread that cannot start, a read that fails (an OSError, or a ValueError such as undecodable bytes) and a
    sampler that does not stop in time mark the telemetry unavailable in the record (``unavailable``), which keeps the last sample that completed. A missing
    file is no failure: it gives ``readable`` false. A record that cannot be written is only reported."""

    def __init__(self, root: Path, interval: float, path: Path, phase: str) -> None:
        self.root, self.interval, self.path, self.phase = root, interval, path, phase
        # The last sample, the highest figures and the count, replaced together so a sampler still running past the join leaves a whole state.
        self.state: tuple[dict[str, Any] | None, dict[str, int], int] = (None, {"anon_bytes": 0, "file_bytes": 0}, 0)
        self.problem: str | None = None
        self.stop = threading.Event()
        self.thread: threading.Thread | None = None

    def sample(self) -> None:
        found = task_capacity.read_memory_use(self.root)
        if found is None:
            return
        _, highest, samples = self.state
        self.state = (found, {name: max(value, found[name]) for name, value in highest.items()}, samples + 1)

    def watch(self) -> None:
        """The first read, one read per interval and a last read once the phase ends; the first failed read ends the sampling."""
        try:
            self.sample()
            while not self.stop.wait(self.interval):
                self.sample()
            self.sample()
        except (OSError, ValueError) as error:
            self.problem = f"a cgroup memory read failed: {type(error).__name__}"

    def __enter__(self) -> MemorySampler:
        try:
            thread = threading.Thread(target=self.watch, daemon=True)
            thread.start()
        except (RuntimeError, OSError) as error:
            self.problem = f"the sampler thread did not start: {type(error).__name__}"
        else:
            self.thread = thread
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        if self.thread is not None:
            self.thread.join(MEMORY_SAMPLE_JOIN_SECONDS)
            if self.thread.is_alive():
                self.problem = f"the sampler did not stop within {MEMORY_SAMPLE_JOIN_SECONDS} s"
        last, highest, samples = self.state
        record: dict[str, Any] = {"phase": self.phase, "readable": last is not None}
        if last is not None:
            record |= {
                "source": last["source"],
                "end_anon_bytes": last["anon_bytes"],
                "end_file_bytes": last["file_bytes"],
                "cgroup_peak_bytes": last["peak_bytes"],
                "max_anon_bytes": highest["anon_bytes"],
                "max_file_bytes": highest["file_bytes"],
                "samples": samples,
            }
        if self.problem is not None:
            record["unavailable"] = self.problem
        try:
            self.path.write_text(json.dumps(record, indent=2) + "\n")
        except (OSError, ValueError, TypeError) as error:
            with contextlib.suppress(OSError, ValueError):
                sys.stderr.write(f"layer_run: the memory record of {self.phase} was not written: {type(error).__name__}\n")


def run_quality(job: Job) -> None:
    """Run each quality module of the layer on the build file and leave its result in the run folder."""
    baselines = "fixture_baselines.json" if job.mode == "publish_fixture" else "baselines.json"
    for kind in QUALITY[job.layer]:
        output = job.folder / f"quality_{kind}"
        output.mkdir(exist_ok=True)
        suites = {"silver": ["suites"], "cross": ["suites", "gold"], "features": ["features"]}[kind]
        arguments: list[str | Path] = [
            "--database",
            job.folder / "staging.duckdb",
            "--suites",
            *(Path(SUITES) / name for name in suites),
            "--output",
            output / "result.json",
        ]
        if kind == "features":
            run_module(job, "scripts.features.feature_validation", [*arguments, *FEATURE_FILES, *job.set_flags])
        elif kind == "cross":
            run_module(job, "scripts.lakehouse.gold_reconcile", [*arguments, "--baselines", Path(SUITES) / baselines])
        else:
            run_module(job, "scripts.lakehouse.silver_quality", [*arguments, "--baselines", Path(SUITES) / baselines])


def validate(job: Job) -> None:
    """Run the layer's quality gates and require every expectation to pass on the same build bytes. The memory the task held is recorded beside them."""
    try:
        with MemorySampler(CGROUP_ROOT, MEMORY_SAMPLE_SECONDS, job.folder / MEMORY_RECORD, "validate"):
            run_quality(job)
    finally:
        push_quality_results(job)
    validated_sha(job)
    if job.layer == "silver" and job.mode == "real":
        check_build_marker(job)


def check_build_marker(job: Job) -> None:
    """The marker row that the quality gate read must name this run, its code snapshot and its bronze pins."""
    marker = read_record(job.folder, "quality_silver/result.json")[0].get("marker", {})
    expected = {"run_id": job.run, "dbt_tree_sha256": source_digest(job), "bronze_pins_sha256": input_digests(job)[0]}
    verdict = provenance.marker_verdict(marker, expected)
    if not verdict["matched"]:
        raise StepError(f"the build marker does not match this run: {', '.join(verdict['different'])}")


def validated_sha(job: Job) -> str:
    """The digest of the build file that every quality result of the layer passed; they must agree."""
    results = {kind: read_record(job.folder, f"quality_{kind}/result.json")[0] for kind in QUALITY[job.layer]}
    for kind, result in results.items():
        counts = result.get("counts", {})
        if counts.get("fail") != 0 or counts.get("warn") != 0:
            raise StepError(f"the {kind} quality result does not pass every expectation")
    shas = {str(result.get("build_file_sha256")) for result in results.values()}
    if len(shas) != 1 or not SHA256.fullmatch(next(iter(shas))):
        raise StepError("the quality results name different build bytes")
    if "cross" in results:
        found = results["cross"].get("reconciliation", {})
        if not found.get("facts") or found.get("facts") != found.get("facts_in_contract") or any(found.get("problems", {}).values()):
            raise StepError("the cross-layer reconciliation is incomplete or has problems")
    return shas.pop()


def sealed(job: Job) -> tuple[str, Path]:
    sha = validated_sha(job)
    path = job.folder / "layer_sealed" / job.layer / f"{sha}.duckdb"
    if digest_file(path) != sha:
        raise StepError("the sealed copy differs from the validated build")
    return sha, path


def seal(job: Job) -> None:
    """Accept the validated bytes and make the write-once sealed copy; the build receipt must belong to this run, code and input."""
    sha = validated_sha(job)
    receipt = read_record(job.folder, "build_receipt.json")[0]
    if (receipt.get("run_id"), receipt.get("layer"), receipt.get("mode")) != (job.run, job.layer, job.mode):
        raise StepError("the build receipt belongs to another run, layer or mode")
    if receipt.get("source_sha256") != source_digest(job) or receipt.get("input_sha256") != input_digests(job)[0]:
        raise StepError("the build receipt differs from the code and input digests")
    seal_copy(job.folder, job.layer, sha)


def publish_contract(job: Job) -> Any:
    """The publish contract of the layer, read the way the publish modules read it."""
    from scripts.features import features_publish
    from scripts.lakehouse import gold_publish, silver_publish

    if job.layer == "silver":
        return silver_publish.publish_plan(job.mode)
    return gold_publish.load_plan() if job.layer == "gold" else features_publish.publish_plan(job.mode, feature_set=job.feature_set)


def accepted_result(job: Job, sha: str) -> str:
    """The digest of the consumer result after the one acceptance rule: the run, the sealed digest and a completed export."""
    result, digest = read_record(job.publish_folder, "consumer_result.json")
    accept_consumer(result, {"sha256": sha}, job.run)
    return digest


def export(job: Job) -> None:
    seal(job)
    sha, path = sealed(job)
    job.publish_folder.mkdir(exist_ok=True)
    arguments: list[str | Path] = ["--run", job.run, "--sealed-sha256", sha, "--publish-dir", job.publish_folder, "--sealed", path]
    if job.layer == "silver":
        run_module(job, "scripts.lakehouse.silver_export", arguments)
    elif job.layer == "gold":
        run_module(job, "scripts.lakehouse.gold_export", arguments)
    else:
        run_module(job, "scripts.features.features_export", [*arguments, *job.set_flags])
    accepted_result(job, sha)
    manifest = read_record(job.publish_folder, "export/manifest.json")[0]
    if set(manifest.get("tables", {})) != set(publish_contract(job).tables):
        raise StepError("the export does not hold exactly the contract's tables: a table outside the layer's namespace is refused")


def write_bucket_file(bucket: str) -> None:
    """The one-key file the backup reads for the bucket name."""
    BUCKET_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary = BUCKET_FILE.with_name(f".{BUCKET_FILE.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps({"data_bucket_name": bucket}) + "\n")
    os.replace(temporary, BUCKET_FILE)


def accept_reconcile(job: Job) -> None:
    """Before any commit: rows and content fingerprints of exactly the candidate snapshots equal the export, table by table."""
    folder = job.publish_folder
    manifest = read_record(folder, "export/manifest.json")[0]
    candidates, candidates_sha = read_record(folder, "candidates.json")
    reconcile = read_record(folder, "reconcile.json")[0]
    tables = set(publish_contract(job).tables)
    problems = []
    if reconcile.get("pass") is not True or reconcile.get("run_id") != job.run or reconcile.get("candidates_sha256") != candidates_sha:
        problems.append("the reconcile record is not a pass for these candidates")
    if candidates.get("complete") is not True or set(candidates.get("tables", {})) != tables or set(reconcile.get("tables", {})) != tables:
        problems.append("the candidates or the reconcile record do not name exactly the contract's tables")
    for name in sorted(tables & set(reconcile.get("tables", {})) & set(candidates.get("tables", {}))):
        entry = reconcile["tables"][name]
        if entry.get("candidate_snapshot_id") != candidates["tables"][name]["candidate_snapshot_id"]:
            problems.append(f"{name}: reconciled another snapshot than the candidate")
        if not entry.get("rows") == entry.get("export_rows") == entry.get("manifest_rows") == manifest["tables"][name]["rows"]:
            problems.append(f"{name}: the candidate's rows differ from the export")
        if entry.get("fingerprint") != entry.get("export_fingerprint") or not FINGERPRINT.fullmatch(str(entry.get("fingerprint"))):
            problems.append(f"{name}: the candidate's fingerprint differs from the export")
    if problems:
        raise StepError("publish acceptance failed: " + "; ".join(problems[:5]))


def accept_commit(job: Job) -> None:
    """After the commit: the commit record is committed, follows the backup that followed the reconcile, and names every candidate snapshot ID."""
    folder = job.publish_folder
    candidates = read_record(folder, "candidates.json")[0]
    reconcile, reconcile_sha = read_record(folder, "reconcile.json")
    backup, backup_sha = read_record(folder, "backup.json")
    commit = read_record(folder, "commit.json")[0]
    wanted = {name: item["candidate_snapshot_id"] for name, item in candidates["tables"].items()}
    problems = []
    if commit.get("state") != "committed" or commit.get("run_id") != job.run:
        problems.append("the commit record does not show this run committed")
    if backup.get("read_back") is not True or backup.get("reconcile_sha256") != reconcile_sha or commit.get("backup_sha256") != backup_sha:
        problems.append("the backup was not read back after this reconcile, or the commit does not follow it")
    if commit.get("snapshot_set") != wanted:
        problems.append("the commit's snapshot set differs from the candidate snapshot IDs")
    if problems:
        raise StepError("publish acceptance failed: " + "; ".join(problems))


def lease_name(job: Job) -> str:
    """The publish target of the run, which names its lease: the namespace that the layer's contract gives the run's mode (an E2E namespace has its own)."""
    return str(publish_contract(job).namespaces[job.mode])


@contextmanager
def local_lease(warehouse: Path, name: str, run: str, *, wait: float) -> Iterator[None]:
    """Hold the lease of one publish target of a local warehouse: an exclusive ``flock`` of one file in the warehouse folder. The kernel ends it when the
    last descriptor of the locked file closes, so it needs no expiry. Every module that ``run_module`` starts inherits the descriptor (``HELD_LOCKS``): a
    driver that is killed while a module runs leaves the lock held until that module has ended too. The driver never unlocks the file explicitly, because
    that would end the lock for its modules as well; it closes its own descriptor. A module's own children (the Spark JVM of a publish step) do not inherit
    it: when both the driver and its module are killed, such a writer can outlive the lock and still write. That limit is accepted for local warehouses
    only; an ECS task uses the S3 lease, whose expiry covers the task deadline plus the grace, and a stopped task stops all its processes. A held lock is
    waited for at most ``wait`` seconds; the failure names the run that the holder wrote into the file."""
    import fcntl

    warehouse.mkdir(parents=True, exist_ok=True)
    end = time.monotonic() + wait
    with (warehouse / LOCAL_LEASE_FILE.format(name=name)).open("a+") as handle:
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= end:
                    handle.seek(0)
                    holder = handle.read().strip()[:80] or "unknown"
                    raise StepError(
                        f"the {name} publish lock of the local warehouse is held by run {holder}; this run waited {wait:g} s and starts no publish step"
                    ) from None
                time.sleep(min(LEASE_POLL_SECONDS, max(end - time.monotonic(), 0.01)))
        handle.seek(0)
        handle.truncate()
        handle.write(run)
        handle.flush()
        HELD_LOCKS.append(handle.fileno())
        try:
            yield
        finally:
            HELD_LOCKS.remove(handle.fileno())


def utc_text(seconds: float) -> str:
    return object_lease.utc(seconds)


def holder_text(document: dict[str, Any] | None) -> str:
    if document is None:
        return "no lease object"
    return f"run {document.get('run_id', 'unknown')} until {document.get('expires_utc', 'an unknown time')}"


@contextmanager
def publish_lease(job: Job, bucket: str, client: Any) -> Iterator[Callable[[str], None]]:
    """Hold the single-writer lease of the run's publish target for the whole block, and yield the check that the run still holds it.

    With an S3 client the lease is the object ``lakehouse/publish_locks/<namespace>.json`` in the run's bucket (``object_lease``). It expires at the task's
    absolute deadline plus ``STEP_GRACE_SECONDS`` and ``LEASE_STOP_MARGIN_SECONDS``: the driver has stopped every process of the phase by then, so an expired
    holder writes nothing more and is taken over at the exact version read. A local warehouse uses ``local_lease``. A publish fixture on a remote catalog has
    no S3 client (only a real run gets one), so it could hold no lease: it is refused by name. A held lease is waited for until ``LEASE_WAIT_RESERVE_SECONDS``
    before the task deadline; the failure names the holder's run and its expiry.

    The check is called right before each write step, so once it has passed a write may be under way. The lease is released when the block passes, and
    when it fails before any write step started (a refusal of its inputs, or a lease lost before the first step). A block that fails after a write step
    started (the task deadline, a failed step or check) keeps the lease until its expiry, which covers the stop of every process of the phase and a request
    one of them had already sent; standard error names the lease and its expiry. A release that fails is reported on standard error and leaves the block's
    own result: the lease then ends at its expiry."""
    name = lease_name(job)
    left = task_seconds_left(job)
    if left <= 0:
        raise StepError("the task deadline has passed")
    wait = max(left - LEASE_WAIT_RESERVE_SECONDS, 0.0)
    if job.local is not None:
        with local_lease(job.local, name, job.run, wait=wait):
            yield lambda before: None
        return
    if client is None:
        raise StepError(f"the {name} publish lease needs an S3 client or a local warehouse: a {job.mode} run on a remote catalog starts no step without it")
    from scripts.lakehouse.catalog_setup_state import CatalogState, Deadline, StateError

    store = CatalogState(lambda service, seconds: client, bucket, deadline=Deadline.after(left))
    expires = time.time() + left + STEP_GRACE_SECONDS + LEASE_STOP_MARGIN_SECONDS
    seen: list[dict[str, Any] | None] = []  # the lease documents read; None after a lost takeover until the winner is read
    try:
        held = object_lease.acquire(
            store.bounded(Deadline.after(wait if wait > 0 else min(left, LEASE_ATTEMPT_SECONDS))),
            f"{LEASE_PREFIX}/{name}.json",
            {"run_id": job.run, "layer": job.layer, "namespace": name},
            expiry=lambda: expires,
            wait=wait,
            clock=time.time,
            sleep=time.sleep,
            poll=LEASE_POLL_SECONDS,
            pause=LEASE_RETRY_PAUSE_SECONDS,
            seen=seen,
        )
    except object_lease.LeaseBusy as busy:
        holder = "an unknown run (it won the takeover of the expired lease)" if busy.holder is None and seen and seen[-1] is None else holder_text(busy.holder)
        raise StepError(f"the {name} publish lease is held by {holder}; this run waited {wait:g} s and starts no publish step") from None
    except StateError as error:
        mine = f"; a lease write of this run may have landed and ends by itself at {utc_text(expires)}" if error.unconfirmed else ""
        if error.code == "deadline" and seen:
            holder = "an unknown run (it won the takeover of the expired lease)" if seen[-1] is None else holder_text(seen[-1])
            raise StepError(
                f"the {name} publish lease is held by {holder}; this run waited {wait:g} s, its last S3 call ended at the acquisition "
                f"deadline ({error}), and it starts no publish step{mine}"
            ) from None
        raise StepError(f"the {name} publish lease could not be taken: {error}{mine}") from None

    writing: list[str] = []  # the write step the run started last, once a check has passed

    def check(before: str) -> None:
        try:
            mine, found = object_lease.holds(store, held)
        except StateError as error:
            raise StepError(f"the {name} publish lease could not be read before {before}: {error}") from None
        if not mine:
            raise StepError(f"this run no longer holds the {name} publish lease (now {holder_text(found)}); it stops before {before}")
        writing[:] = [before]

    def release() -> None:
        try:
            released = object_lease.release(store, held, window=store.own_window())
        except StateError:
            released = False
        if not released:
            sys.stderr.write(f"layer_run: the {name} publish lease was not released; it ends by itself at {held.document['expires_utc']}\n")

    try:
        yield check
    except BaseException as failure:
        if writing:
            sys.stderr.write(
                f"layer_run: the {name} publish lease stays held until it ends by itself at {held.document['expires_utc']}: the phase failed during "
                f"{writing[0]} ({type(failure).__name__}), so a catalog write that step sent may still land\n"
            )
        else:
            release()
        raise
    release()


def run_publish(job: Job, arguments: Sequence[str | Path]) -> None:
    if job.layer == "silver":
        run_module(job, "scripts.lakehouse.silver_publish", arguments)
    elif job.layer == "gold":
        run_module(job, "scripts.lakehouse.gold_publish", arguments)
    else:
        run_module(job, "scripts.features.features_publish", [*arguments, *job.set_flags])


def publish(job: Job, bucket: str, client: Any = None) -> None:
    sha, _ = sealed(job)
    accepted = accepted_result(job, sha)
    if job.mode == "real":
        write_bucket_file(bucket)
    common = ["--run", job.run, "--mode", job.mode]
    check_pin_tables(job)
    pin_flags: list[str | Path] = ["--base-pin", job.folder / job.pin_name] if job.model_set else []
    with publish_lease(job, bucket, client) as still_held:
        if client is not None:  # under the lease: a run that waited for another publish checks its inputs as that publish left them
            check_input_versions(job, bucket, client)
            check_input_objects(job, bucket, client)
        for step in ("candidates", "reconcile", "backup", "commit"):
            still_held(f"the {step} step")
            step_flags = pin_flags if step in ("candidates", "commit") else []
            run_publish(
                job,
                [
                    step,
                    *common,
                    "--sealed-sha256",
                    sha,
                    "--accepted-result-sha256",
                    accepted,
                    "--publish-dir",
                    job.publish_folder,
                    *step_flags,
                    *job.local_flags,
                ],
            )
            if step == "reconcile":
                accept_reconcile(job)
            if step == "backup" and client is not None:
                check_stored_backup(job, bucket, client)
            if step == "commit":
                accept_commit(job)
                layer_metrics.publish_folder(job.publish_folder)
                if client is not None:
                    check_stored_committed_snapshot(job, bucket, client)
        if job.layer in RECORD_FILE:
            still_held("the record step")
            run_publish(
                job, ["record", *common, "--publish-dir", job.publish_folder, "--record", job.folder / RECORD_FILE[job.layer], *pin_flags, *job.local_flags]
            )
    sys.stdout.write(f"publish acceptance passed for {job.layer} run {job.run}\n")


def accept_carry(job: Job, found: silver_carry.Carried) -> None:
    """After the carry step: the folder holds only the paths a carried run writes, the commit record shows this run committed the carried set after its own
    backup, the backup follows this run's carry record and ``silver_snapshot.json`` names the carried set with its five keys."""
    folder = job.publish_folder
    stray = silver_carry.stray_paths(job.folder, provenance.tree_digest)
    problems = [silver_carry.refused_paths(stray)] if stray else []
    backup, backup_sha = read_record(folder, "backup.json")
    commit = read_record(folder, "commit.json")[0]
    produced = read_record(job.folder, RECORD_FILE["silver"])[0]
    if commit.get("state") != "committed" or commit.get("run_id") != job.run:
        problems.append("the commit record does not show this run committed")
    if backup.get("read_back") is not True or backup.get("carry_sha256") != digest_file(job.folder / silver_carry.RECORD):
        problems.append("the backup was not read back after this run's carry record")
    if commit.get("backup_sha256") != backup_sha:
        problems.append("the commit does not follow the backup")
    if commit.get("snapshot_set") != dict(found.snapshot_set):
        problems.append("the commit's snapshot set differs from the carried set")
    if set(produced) != silver_carry.SNAPSHOT_KEYS or produced.get("run_id") != job.run or produced.get("snapshot_set") != dict(found.snapshot_set):
        problems.append("silver_snapshot.json does not name this run's carried set with its five keys")
    if problems:
        raise StepError("publish acceptance failed: " + "; ".join(problems[:5]))


def publish_carried(job: Job, bucket: str, client: Any, found: silver_carry.Carried) -> None:
    """The publish of a carried silver run: under the same lease and after the same input checks, the carry step commits one runs row that names the source
    run's set (``silver_publish carry``), which reads the live head row and main heads again before it writes anything. A folder that holds any path a
    carried run does not write (``silver_carry.CARRIED_PATHS``) is refused first, before the lease and the carry step."""
    stray = silver_carry.stray_paths(job.folder, provenance.tree_digest)
    if stray:
        raise StepError(silver_carry.refused_paths(stray) + "; it is refused before the carry step")
    if job.mode == "real":
        write_bucket_file(bucket)
    check_pin_tables(job)
    with publish_lease(job, bucket, client) as still_held:
        if client is not None:  # under the lease: a run that waited for another publish checks its inputs as that publish left them
            check_input_versions(job, bucket, client)
            check_input_objects(job, bucket, client)
        still_held("the carry step")
        job.publish_folder.mkdir(exist_ok=True)
        arguments: list[str | Path] = ["carry", "--run", job.run, "--mode", job.mode, "--publish-dir", job.publish_folder]
        run_publish(job, [*arguments, "--carry", job.folder / silver_carry.RECORD, "--record", job.folder / RECORD_FILE["silver"], *job.local_flags])
        accept_carry(job, found)
        if client is not None:
            check_stored_backup(job, bucket, client)
            check_stored_committed_snapshot(job, bucket, client)
    sys.stdout.write(f"publish acceptance passed for carried silver run {job.run} (the set of {found.source_run})\n")


def accepted_publish(job: Job) -> None:
    """The run's records must still show an accepted publish before anything leaves the task: a carried silver run by its own checks."""
    found = carried(job)
    if found is not None:
        accept_carry(job, found)
        return
    accept_reconcile(job)
    accept_commit(job)


def put_once_records(job: Job) -> tuple[str, ...]:
    """The records of the feast phase that it puts once: the apply record and, on the single path, the materialize record."""
    return (APPLY_RECORD,) if job.feature_set else (APPLY_RECORD, MATERIALIZE_RECORD)


def uploadable(job: Job) -> list[Path]:
    files = (path for path in sorted(job.folder.rglob("*")) if path.is_file() and not path.is_symlink())
    return [
        path
        for path in files
        if path.relative_to(job.folder).parts[0] not in NOT_UPLOADED and path.relative_to(job.folder).as_posix() not in put_once_records(job)
    ]


def upload(job: Job, bucket: str, client: Any) -> int:
    """Copy the run folder to ``lakehouse/layer_runs/<layer>/<run>/``; a repeat writes the same keys."""
    accepted_publish(job)
    check_stored_committed_snapshot(job, bucket, client)
    prefix = f"{UPLOAD_PREFIX}/{job.layer}/{job.run}/"
    files = uploadable(job)
    for path in files:
        client.upload_file(str(path), bucket, prefix + path.relative_to(job.folder).as_posix(), ExtraArgs=data_key.upload_extra_args())
    return len(files)


def catalog_copy(name: str, path: Path, tables: Mapping[str, str] | None) -> bytes | None:
    """The dbt file as the catalog reads it: each model at its published table (``scripts/lakehouse/dbt_catalog_artifacts.py``), or None with the cause
    on standard error when the build names a model or relation that has no published table. The file as built is never sent."""
    from scripts.lakehouse import dbt_catalog_artifacts as artifacts

    try:
        found = artifacts.layer_tables() if tables is None else tables
        document = json.loads(path.read_bytes())
        left = artifacts.unpublished(document, found) if name == "manifest.json" else []
        if left:
            sys.stderr.write(f"layer_run: {len(left)} models of the manifest have no published table and stay as built (for example {left[0]})\n")
        return artifacts.encoded(artifacts.REWRITERS[name](document, found))
    except (artifacts.ArtifactError, ValueError, KeyError) as error:
        sys.stderr.write(f"layer_run: the dbt file {name} was not copied for the catalog: {error}\n")
        return None


def upload_dbt_artifacts(job: Job, bucket: str, client: Any, tables: Mapping[str, str] | None = None) -> list[str]:
    """Copy the gold run's dbt manifest, catalog and run results, rewritten to the published tables, to ``metadata/dbt/`` for the catalog.

    This is best effort: a refused or failed copy is reported on standard error and never fails the upload, because the publish is already committed.
    Only the gold layer uploads them, and a file the run did not write is skipped.
    """
    if job.layer != "gold":
        return []
    sent = []
    for name in DBT_ARTIFACTS:
        path = job.folder / "target" / name
        if not path.is_file():
            continue
        body = catalog_copy(name, path, tables)
        if body is None:
            continue
        try:
            with tempfile.TemporaryDirectory() as folder:
                rewritten = Path(folder) / name
                rewritten.write_bytes(body)
                client.upload_file(str(rewritten), bucket, DBT_ARTIFACT_PREFIX + name, ExtraArgs=data_key.upload_extra_args())
        except StepError:  # the task deadline's alarm may land here: it ends the phase, as anywhere else in it
            raise
        except Exception as error:
            sys.stderr.write(f"layer_run: the dbt file {name} was not uploaded for the catalog: {type(error).__name__}\n")
        else:
            sent.append(name)
    return sent


def upload_dbt_run_artifacts(job: Job, bucket: str, client: Any, tables: Mapping[str, str] | None = None) -> list[str]:
    """Copy the run's dbt manifest, catalog and run results, rewritten to the published tables, once to ``metadata/dbt/<layer>/<run>/`` for the catalog,
    and return the names that are there.

    Each copy is a write-once put. A repeat of the phase finds the same bytes and counts them; a stored copy that differs is reported on standard error and
    never replaced. This is best effort like the fixed-key copy of gold: a refused or failed copy never fails the phase, because the publish is committed.
    """
    sent = []
    prefix = DBT_RUN_PREFIX.format(layer=job.layer, run=job.run)
    for name in DBT_ARTIFACTS:
        path = job.folder / DBT_TARGET.get(job.layer, Path("target")) / name
        if not path.is_file():
            continue
        body = catalog_copy(name, path, tables)
        if body is not None and put_once(client, bucket, prefix + name, body, name):
            sent.append(name)
    manifest = job.folder / DBT_TARGET.get(job.layer, Path("target")) / "manifest.json"
    if manifest.is_file():
        record = inputs_record(job, manifest, tables)
        if record is not None and put_once(client, bucket, prefix + INPUTS_RECORD, record, INPUTS_RECORD):
            sent.append(INPUTS_RECORD)
    return sent


def upload_mirror_record(job: Job, bucket: str, client: Any) -> bool:
    """Copy the run's Glue mirror record beside its dbt copy, where the catalog job's read-back (``openmetadata_lineage_check``) may read it, and return whether
    it was sent. A repeat replaces the copy, because a repeated publish step can repair the mirror. Best effort like the dbt copies: a failed copy is one line
    on standard error, and the read-back then fails for want of the record."""
    path = job.publish_folder / MIRROR_RECORD
    if not path.is_file():
        return False
    key = DBT_RUN_PREFIX.format(layer=job.layer, run=job.run) + MIRROR_RECORD
    try:
        client.upload_file(str(path), bucket, key, ExtraArgs=data_key.upload_extra_args())
    except StepError:  # the task deadline's alarm may land here: it ends the phase, as anywhere else in it
        raise
    except Exception as error:
        sys.stderr.write(f"layer_run: the mirror record was not copied to {key}: {type(error).__name__}\n")
        return False
    return True


def carried_inputs(job: Job) -> bytes:
    """The per-table inputs record of a carried run: schema 1, this layer and run, and no table. A carried run ran no model and wrote no snapshot, so it
    claims no table edge; the events of the snapshots it names are the built run's that wrote them."""
    from scripts.lakehouse import dbt_catalog_artifacts as artifacts

    return artifacts.encoded(artifacts.table_inputs({}, {}, job.layer, job.run))


def upload_carried_dbt_copies(job: Job, bucket: str, client: Any, found: silver_carry.Carried) -> list[str]:
    """The per-run dbt copy of a carried run under ``metadata/dbt/<layer>/<run>/``, and the names that are there: the source run's dbt files byte for byte
    (the same code and the same snapshots, so the dbt description of exactly the tables this run names) and this run's own record of no table
    (``carried_inputs``), never the source's record. A carried source holds a forwarded copy, so the copy is always one hop old.

    Each is a write-once put (``put_once``). A source file that is absent or cannot be read is one line on standard error and is not forwarded. This is best
    effort like the built copy: nothing here fails the phase, because the publish is committed."""
    sent = []
    prefix, source = (DBT_RUN_PREFIX.format(layer=job.layer, run=run) for run in (job.run, found.source_run))
    for name in DBT_ARTIFACTS:
        body = read_object(client, bucket, source + name)
        if body is None:
            sys.stderr.write(f"layer_run: the source run's dbt file {source + name} is absent or cannot be read; it is not forwarded\n")
        elif put_once(client, bucket, prefix + name, body, name):
            sent.append(name)
    if put_once(client, bucket, prefix + INPUTS_RECORD, carried_inputs(job), INPUTS_RECORD):
        sent.append(INPUTS_RECORD)
    return sent


def inputs_record(job: Job, manifest: Path, tables: Mapping[str, str] | None) -> bytes | None:
    """The per-table inputs of the run from its manifest as built (``dbt_catalog_artifacts.table_inputs``), or None with the cause on standard error."""
    from scripts.lakehouse import dbt_catalog_artifacts as artifacts

    try:
        found = artifacts.layer_tables() if tables is None else tables
        return artifacts.encoded(artifacts.table_inputs(json.loads(manifest.read_bytes()), found, job.layer, job.run))
    except (artifacts.ArtifactError, ValueError, KeyError) as error:
        sys.stderr.write(f"layer_run: the per-table inputs of the run were not copied for the catalog: {error}\n")
        return None


def put_once(client: Any, bucket: str, key: str, body: bytes, name: str) -> bool:
    """A write-once put of one catalog copy. True when the object holds exactly these bytes after the call; a failure or a different stored copy is reported on
    standard error, never replaced and never raised."""
    from botocore.exceptions import BotoCoreError, ClientError

    try:
        client.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*", **data_key.put_arguments())
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") not in ("PreconditionFailed", "ConditionalRequestConflict"):
            sys.stderr.write(f"layer_run: the dbt file {name} was not copied to {key}: {error.response.get('Error', {}).get('Code', 'ClientError')}\n")
            return False
        try:
            stored = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except (ClientError, BotoCoreError) as read_error:
            sys.stderr.write(f"layer_run: {key} exists and cannot be read back: {type(read_error).__name__}\n")
            return False
        if stored != body:
            sys.stderr.write(f"layer_run: {key} already holds a copy that differs from this run's {name}; it is kept\n")
            return False
    except BotoCoreError as error:
        sys.stderr.write(f"layer_run: the dbt file {name} was not copied to {key}: {type(error).__name__}\n")
        return False
    return True


def maintain(job: Job, bucket: str = "", client: Any = None) -> None:
    """Gold only, after the upload: expire and remove orphans under the chain rule, bound to this gold run, under the gold publish lease, so no gold publish
    runs beside it."""
    accepted_publish(job)
    arguments: list[str | Path] = ["--run", job.run, "--mode", job.mode, "--protection", "chain", "--publish-dir", job.publish_folder, *job.local_flags]
    with publish_lease(job, bucket, client) as still_held:
        still_held("maintenance")
        run_module(job, "scripts.lakehouse.gold_maintenance", arguments)


def feast(job: Job, bucket: str, client: Any) -> None:
    """Apply and materialize the committed publication, then add the records of the two steps to the run's upload, which ran before this phase. The apply
    record is the evidence of the publication the run committed (the lineage of a model set reads its commit time), so it is put once and never replaced. The
    single path's materialize record names the publication it loaded, so it is put once too."""
    accepted_publish(job)
    for step in ("apply", "materialize"):
        feature_metrics.materialized(run_module(job, "scripts.features.feast_job", [step, "--run", job.run, "--mode", job.mode, *job.set_flags]))
    for name in [*FEAST_RECORDS, *([HOLD_RECORD] if (job.folder / HOLD_RECORD).is_file() else [])]:
        key = f"{UPLOAD_PREFIX}/{job.layer}/{job.run}/{name}"
        if name == APPLY_RECORD:
            put_apply_record(client, bucket, key, job.folder / name, job.run)
        elif name == MATERIALIZE_RECORD and not job.feature_set:
            put_record_once(client, bucket, key, job.folder / name, job.run, MATERIALIZE_IDENTITY)
        else:
            client.upload_file(str(job.folder / name), bucket, key, ExtraArgs=data_key.upload_extra_args())


def reload(job: Job) -> None:
    """Reload the online store of the model set that the launch names (``scripts.features.online_reload``): the newest run of the set with load evidence is
    loaded again, or the set is skipped when it has none or when a held newer run sits over runs loaded on an older schema.
    The module ends loaded, already loaded or skipped (exit 0), or refuses by name (exit 1)."""
    model = os.environ.get(MODEL_VARIABLE, "")
    if not model:
        raise StepError(f"{MODEL_VARIABLE} is not set: a reload names the model set whose online store it loads")
    started = time.monotonic()
    try:
        text = run_module(job, "scripts.features.online_reload", ["--model", model, "--run", job.run, "--mode", job.mode])
    except BaseException:
        feature_metrics.push_reload(model, None, time.monotonic() - started)
        raise
    feature_metrics.reloaded(text)
    feature_metrics.push_reload(model, text, time.monotonic() - started)


def release(job: Job) -> None:
    """Release the held online load of the model set that the launch names, for the features run it names (``scripts.features.online_release``). The module
    reads the hold itself and ends released, already released or not held (exit 0), or refuses by name (exit 1)."""
    model, run = os.environ.get(MODEL_VARIABLE, ""), os.environ.get(FEATURES_RUN_VARIABLE, "")
    if not model:
        raise StepError(f"{MODEL_VARIABLE} is not set: a release names the model set whose held online load it releases")
    if not RUN_ID.fullmatch(run):
        raise StepError(f"{FEATURES_RUN_VARIABLE} {run!r} is not a features run ID: a release names the run it releases")
    feature_metrics.released(run_module(job, "scripts.features.online_release", ["--model", model, "--features-run", run, "--mode", job.mode]))


def put_apply_record(client: Any, bucket: str, key: str, path: Path, run: str) -> None:
    """Put the apply record of the run once; see ``put_record_once``."""
    put_record_once(client, bucket, key, path, run, APPLY_IDENTITY)


def put_record_once(client: Any, bucket: str, key: str, path: Path, run: str, identity_names: Sequence[str]) -> None:
    """Put a record of the run once (``If-None-Match: *``). A record that does not name the run's own publication is refused before anything is written.
    When the key already holds a record, the same identity (``identity_names``) succeeds without a change, and another identity or a record that cannot be
    read back is refused: the stored record is kept in every case."""
    from botocore.exceptions import BotoCoreError

    def identity(value: Mapping[str, Any]) -> dict[str, Any]:
        return {name: value.get(name) for name in identity_names}

    body = path.read_bytes()
    record = json.loads(body)
    publication = record.get("publication") if isinstance(record, dict) else None
    if record.get("run_id") != run or not isinstance(publication, dict) or publication.get("run_id") != run:
        raise StepError(f"{path.name} does not name the publication of run {run}, so it is not uploaded: {identity(record)}")
    try:
        client.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*", **data_key.put_arguments())
        return
    except client.exceptions.ClientError as error:
        if error.response["Error"]["Code"] not in ("PreconditionFailed", "ConditionalRequestConflict"):
            raise
    try:
        stored = json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
    except (client.exceptions.ClientError, BotoCoreError, ValueError) as error:
        raise StepError(
            f"{key} exists and cannot be read back ({type(error).__name__}), so a repeat cannot be told from another publication; it is kept"
        ) from None
    if not isinstance(stored, dict) or identity(stored) != identity(record):
        raise StepError(f"{key} already names another publication than {path.name} ({identity(record)}); the stored record is kept")


def count(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def table_entry(namespace: str, name: str, rows: int, state: object) -> dict[str, Any]:
    """One table of the plan from the export row count and the read-only catalog state; whatever the state does not prove is unknown."""
    entry: dict[str, Any] = {"table": f"{namespace}.{name}", "rows": rows}
    state = state if isinstance(state, dict) else {}
    unknown = {"exists": "unknown", "action": "unknown", "rows_now": None, "rows_added": None, "rows_removed": None}
    if "error" in state or state.get("exists") not in (True, False):
        return entry | unknown | {"reason": str(state.get("error") or "the catalog state does not name this table")}
    if state["exists"] is False:
        return entry | {"exists": False, "action": "create", "rows_now": 0, "rows_added": rows, "rows_removed": 0}
    now, same = count(state.get("rows_now")), state.get("same")
    if same is True:
        return entry | {"exists": True, "action": "unchanged", "rows_now": now, "rows_added": 0, "rows_removed": 0}
    if same is False:
        return entry | {
            "exists": True,
            "action": "change",
            "rows_now": now,
            "rows_added": count(state.get("added")),
            "rows_removed": count(state.get("removed")),
        }
    return entry | unknown | {"exists": True, "rows_now": now, "reason": "the catalog did not say whether the rows differ"}


def build_plan(job: Job, contract: Any, manifest: dict[str, Any], state: dict[str, Any], catalog_error: str) -> dict[str, Any]:
    """The plan of the real publish: what ``candidates`` and ``commit`` would write, from the export and the catalog state read before it."""
    from scripts.lakehouse.gold_publish import backup_name, branch_name, committed_name

    namespace = contract.namespaces[job.mode]
    tables = [table_entry(namespace, name, int(manifest["tables"][name]["rows"]), state.get("tables", {}).get(name)) for name in sorted(contract.tables)]
    runs_state = state.get("runs_table")
    runs: dict[str, Any] = runs_state if isinstance(runs_state, dict) else {}
    committed = runs.get("run_committed")
    runs_entry = {"table": f"{namespace}.{contract.runs_table}", "rows_now": count(runs.get("rows_now")), "rows_added": 0 if committed is True else 1}
    runs_entry["action"] = "refused" if committed is True else "append_row"
    blocked = ["this run is already committed: the real publish refuses it"] if committed is True else []
    if state and state.get("namespace_exists") is False and job.mode == "real":
        blocked.append(f"namespace {namespace} does not exist: the real publish refuses it")
    deletes = [{"table": entry["table"], "rows_removed": entry["rows_removed"]} for entry in tables if entry["rows_removed"]]
    unknown = [entry["table"] for entry in tables if entry["action"] == "unknown" or None in (entry["rows_now"], entry["rows_added"], entry["rows_removed"])]
    if runs_entry["rows_now"] is None:
        unknown.append(runs_entry["table"])
    prefix = contract.backup_prefix or ""
    where = f"{prefix}{backup_name(job.run)}" if job.local is None else f"{job.local.parent}/catalog_backup/{backup_name(job.run)}"
    committed_where = f"{prefix}{committed_name(job.run)}" if job.local is None else f"{job.local.parent}/catalog_backup/{committed_name(job.run)}"
    others = [
        {"kind": "catalog_backup", "where": where, "overwrites": "only on a repeat of this run ID, with the same name"},
        {
            "kind": "catalog_committed_snapshot",
            "where": committed_where,
            "overwrites": "never: created once after the commit; a rerun leaves an identical object and refuses a different one",
        },
        {"kind": "run_branch", "branch": branch_name(contract.branch_prefix, job.run), "tables": len(tables), "dropped_after_commit": True},
        {
            "kind": "layer_run_upload",
            "prefix": f"{UPLOAD_PREFIX}/{job.layer}/{job.run}/",
            "files": "unknown until the upload phase",
            "skipped_in_dry_run": True,
        },
    ]
    summary = {action: sum(entry["action"] == action for entry in tables) for action in ("create", "change", "unchanged", "unknown")}
    summary |= {"tables": len(tables), "rows_to_write": sum(entry["rows"] for entry in tables), "rows_added": sum(entry["rows_added"] or 0 for entry in tables)}
    summary |= {"rows_removed": sum(item["rows_removed"] for item in deletes), "unknown_counts": len(unknown)}
    plan: dict[str, Any] = {"dry_run": True, "layer": job.layer, "run": job.run, "mode": job.mode, "namespace": namespace, "summary": summary}
    return plan | {
        "tables": tables,
        "runs_table": runs_entry,
        "deletes": deletes,
        "other_writes": others,
        "blocked": blocked,
        "unknown": unknown,
        "catalog_error": catalog_error,
    }


def render_plan(plan: dict[str, Any]) -> list[str]:
    """The plan as lines for the task log: a summary, one line per table, the extra writes, then the whole plan as one JSON line."""
    summary = plan["summary"]
    lines = [f"dry run plan for {plan['layer']} run {plan['run']} (mode {plan['mode']}, namespace {plan['namespace']}): nothing was written"]
    lines.append(
        f"tables {summary['tables']}: create {summary['create']}, change {summary['change']}, unchanged {summary['unchanged']}, unknown {summary['unknown']}"
    )
    totals = f"rows to write {summary['rows_to_write']}, rows added {summary['rows_added']}, rows deleted {summary['rows_removed']}"
    lines.append(f"{totals}, unknown counts {summary['unknown_counts']}")
    for entry in plan["tables"]:
        detail = f"exists {entry['exists']}, rows now {entry['rows_now']}, rows added {entry['rows_added']}, rows deleted {entry['rows_removed']}"
        lines.append(
            f"{entry['action'].upper():9} {entry['table']}: write {entry['rows']} rows; {detail}" + (f"; {entry['reason']}" if "reason" in entry else "")
        )
    runs = plan["runs_table"]
    lines.append(f"{runs['action'].upper():9} {runs['table']}: add {runs['rows_added']} row; rows now {runs['rows_now']}")
    lines += [f"DELETE    {item['table']}: {item['rows_removed']} rows" for item in plan["deletes"]]
    lines += [f"BLOCKED   {item}" for item in plan["blocked"]]
    lines += [f"UNKNOWN   {item}" for item in plan["unknown"]]
    lines += [f"OTHER     {item['kind']}: " + ", ".join(f"{key} {value}" for key, value in item.items() if key != "kind") for item in plan["other_writes"]]
    if plan["catalog_error"]:
        lines.append(f"CATALOG   the catalog could not be read: {plan['catalog_error']}")
    return [*lines, PLAN_PREFIX + json.dumps(plan, sort_keys=True, separators=(",", ":"))]


def plan_publish(job: Job) -> dict[str, Any]:
    """Dry-run ``publish``: check the export as the real steps do, read the catalog without writing, then print and save the plan."""
    sha, _ = sealed(job)
    accepted = accepted_result(job, sha)
    contract = publish_contract(job)
    manifest, manifest_sha = read_record(job.publish_folder, "export/manifest.json")
    result = read_record(job.publish_folder, "consumer_result.json")[0]
    if manifest.get("run_id") != job.run or manifest.get("sealed_sha256") != sha or result.get("manifest_sha256") != manifest_sha:
        raise StepError("the export is not the export of this run's sealed copy")
    if set(manifest.get("tables", {})) != set(contract.tables):
        raise StepError("the export does not hold exactly the contract's tables: the real publish would refuse it")
    state_file = job.folder / "publish/catalog_state.json"
    state_file.unlink(missing_ok=True)
    arguments: list[str | Path] = ["--layer", job.layer, "--run", job.run, "--mode", job.mode, "--sealed-sha256", sha, "--accepted-result-sha256", accepted]
    arguments += ["--publish-dir", job.publish_folder, "--output", state_file, *job.local_flags]
    state: dict[str, Any] = {}
    error = ""
    try:
        run_module(job, "scripts.lakehouse.publish_plan", arguments)
        state = read_record(job.publish_folder, "catalog_state.json")[0]
    except (StepError, PipelineError, OSError, ValueError) as failure:
        error = f"{type(failure).__name__}: {failure}"
    plan = build_plan(job, contract, manifest, state, error)
    (job.folder / PLAN_FILE).write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n")
    sys.stdout.write("\n".join(render_plan(plan)) + "\n")
    return plan


def mark_dry(job: Job) -> None:
    job.folder.mkdir(parents=True, exist_ok=True)
    (job.folder / DRY_MARKER).write_text("this task is a dry run: no phase may write to the catalog or the bucket\n")


def launch_phase() -> str:
    """``release`` or ``reload`` when the launch names one of them in ``LAYER_PHASE`` (the feast container then runs it), else empty."""
    selected = os.environ.get(PHASE_VARIABLE, "")
    return selected if selected in (RELEASE_PHASE, RELOAD_PHASE) else ""


def lineage_time(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat()


def lineage_wanted(job: Job, phase: str, dry: bool) -> bool:
    """Whether this phase of a real, launched run has the lineage settings from the launch (a dry run, a local run and a release or reload launch have none)."""
    return phase in LINEAGE_PHASES and not dry and job.mode == "real" and job.local is None and not launch_phase() and bool(os.environ.get(LINEAGE_VARIABLE))


def stamp_upload_time(job: Job, phase: str, dry: bool) -> None:
    """Write the time the upload began into the run's lineage times, before the upload copies the run folder to S3 (``job_lineage.stamp_times``): the evidence
    step reads the same two times that the job sends its events with. A failure is one line on standard error and never fails the phase."""
    try:
        if phase == "upload" and lineage_wanted(job, phase, dry):
            from orchestration import job_lineage

            job_lineage.stamp_times(job.folder, job.run, completed_at=lineage_time(time.time()))
    except StepError:  # the task deadline's alarm may land here: it ends the phase, as anywhere else in it
        raise
    except Exception as error:  # the lineage record is not the job's work
        sys.stderr.write(f"layer_run: the lineage times of the upload were not recorded: {type(error).__name__}\n")


def send_lineage(job: Job, phase: str, *, failed: bool, dry: bool) -> None:
    """Send the lineage events of a finished ``pin`` or ``upload`` phase (``orchestration/job_lineage.py``): the task's START after a pin, a START and a
    COMPLETE per published table after an upload, the task's FAIL after either failed. Nothing happens unless the launch gave the phase its lineage
    settings, and nothing here can fail the phase, change its exit code or make a succeeding job late: the send is bounded by ``job_lineage.emit`` and
    runs only inside what is left of the earlier of the launch's absolute deadline (``LINEAGE_INVOCATION``, which the launcher also counts and which starts
    before the init container) and the task's own, after a reserve (``job_lineage.delivery_budget``). A skip names its reason on standard error; any error of
    this function is one line there too. The module is imported only when the settings are there, because the other images do not hold what it imports."""
    try:
        if not lineage_wanted(job, phase, dry):
            return
        from orchestration import job_lineage

        init = lineage_time(float((job.code.parent / STARTED_FILE).read_text().strip()))
        record = (
            None if failed else job_lineage.stamp_times(job.folder, job.run, started_at=init)
        )  # the pin writes the task start once; a failed phase writes nothing
        run = job_lineage.job_run(os.environ[LINEAGE_VARIABLE], job.layer, job.run, job.feature_set, job.folder, record["started_at"] if record else init)
        what, cap = (
            ("failure", job_lineage.START_SECONDS)
            if failed
            else ("start", job_lineage.START_SECONDS)
            if phase == "pin"
            else ("table events", job_lineage.TABLE_SECONDS)
        )
        seconds, why = job_lineage.delivery_budget(cap, min(run.deadline - time.time(), task_seconds_left(job)), failed=failed)
        if not seconds:
            job_lineage.note(what, f"not sent: {why}")
            return
        ended = lineage_time(time.time())
        if failed:
            job_lineage.emit(what, lambda: job_lineage.failure_lines(run, phase, ended), os.environ, seconds)
        elif phase == "pin":
            job_lineage.emit(what, lambda: job_lineage.start_lines(run), os.environ, seconds)
        else:
            manifest = job.folder / DBT_TARGET.get(job.layer, Path("target")) / "manifest.json"

            def build() -> list[str]:  # inside the send's budget: reading the manifest is part of it
                try:
                    inputs = carried_inputs(job) if carried(job) is not None else inputs_record(job, manifest, None)
                except FileNotFoundError:  # the only absence: no manifest was built. Any other failure of the read ends the send with its kind named
                    inputs = None
                return job_lineage.table_lines(run, ended, inputs, declared=staged_declared(job))

            job_lineage.emit(what, build, os.environ, seconds)
    except Exception as error:  # the job's work is done or has already failed: no lineage may change its exit code
        shown = f"{type(error).__name__}: {error}" if type(error).__name__ in LINEAGE_NAMED_ERRORS else type(error).__name__
        sys.stderr.write(f"layer_run: lineage of the {phase} phase was not sent: {' '.join(shown.split())[:300]}\n")


def dispatch(job: Job, phase: str, args: argparse.Namespace) -> None:
    if phase == "pin":
        check_input_run(job)
        check_archive(args.archive or args.work / "code.tar.gz", args.code_sha256)
        evidence, client = None, None
        if args.bucket and job.mode == "real" and job.local is None:
            client = s3_client()
            if not job.dry_run:
                claim_run(job, args.bucket, client)
            evidence = {
                "input_objects": staged_objects(client, args.bucket, job.staged_run),
                "input_listing": input_record(job, client, args.bucket),
            }
        bundle(job, args.archive or args.work / "code.tar.gz", args.code_sha256, evidence)
        pin(job)
        if job.layer == "silver":
            record_shape(job, args.bucket, client, args.full)
    elif phase == "upload" and job.dry_run:
        sys.stdout.write(json.dumps({"dry_run": True, "uploaded": 0, "would_upload": len(uploadable(job))}) + "\n")
    elif phase == "maintain" and job.dry_run:
        sys.stdout.write(json.dumps({"dry_run": True, "maintenance": "not run"}) + "\n")
    elif phase == RELEASE_RUNNER and job.dry_run:
        sys.stdout.write(json.dumps({"dry_run": True, "release": "not run"} if launch_phase() else {"dry_run": True, "feast": "not applied"}) + "\n")
    elif phase == "publish" and job.dry_run and (found := carried(job)) is not None:
        shown = {"dry_run": True, "layer": job.layer, "run": job.run, "shape": silver_carry.CARRIED, "source_run": found.source_run}
        sys.stdout.write(json.dumps(shown | {"snapshot_set": dict(found.snapshot_set), "runs_rows_added": 1}) + "\n")
    elif phase == "publish" and job.dry_run:
        plan = plan_publish(job)
        if plan["unknown"] or plan["catalog_error"]:
            # The plan is printed and saved first, so the owner sees which state is unknown. A dry run that could not read it proves nothing.
            error = plan["catalog_error"] or "none"
            raise StepError(f"the dry run has unknown catalog state ({len(plan['unknown'])} tables, catalog error: {error}): the plan above is incomplete")
    elif phase == "upload":
        client = s3_client()
        uploaded = upload(job, args.bucket, client)
        dbt_files = upload_dbt_artifacts(job, args.bucket, client)  # the fixed-key copy the catalog reads today; the per-run copy below replaces it later
        # The mirror record goes first: the catalog's read-back reads a run folder without one as a failed mirror, never as an upload that is still running.
        mirror = upload_mirror_record(job, args.bucket, client)
        found = carried(job)  # a carried run built no dbt files: it forwards its source's and states that it built no table
        run_files = upload_dbt_run_artifacts(job, args.bucket, client) if found is None else upload_carried_dbt_copies(job, args.bucket, client, found)
        sys.stdout.write(json.dumps({"uploaded": uploaded, "dbt_files": dbt_files, "dbt_run_files": run_files, "mirror_record": mirror}) + "\n")
    elif phase == RELEASE_RUNNER and launch_phase() == RELEASE_PHASE:
        release(job)
    elif phase == RELEASE_RUNNER and launch_phase() == RELOAD_PHASE:
        reload(job)
    elif phase == "feast":
        feast(job, args.bucket, s3_client())
    elif phase == "publish":
        client = s3_client() if job.mode == "real" and job.local is None else None
        found = carried(job)
        if found is not None:
            publish_carried(job, args.bucket, client, found)
        else:
            publish(job, args.bucket, client)
    elif phase in SKIPPING_PHASES and (found := carried(job)) is not None:
        sys.stdout.write(json.dumps({"phase": phase, "skipped": True, "shape": silver_carry.CARRIED, "source_run": found.source_run}) + "\n")
    elif phase == "maintain":
        maintain(job, args.bucket, s3_client() if job.mode == "real" and job.local is None else None)
    else:
        {"build": build, "validate": validate, "verify": verify, "export": export}[phase](job)


def startup(job: Job, phase: str, derived: bool = True) -> None:
    """The host job startup check at the first code step (pin), at the start of the build (whose image holds the DuckDB extensions) and before Feast.

    ``derived`` is False when the task capacity could not be derived: the build check then runs what does not depend on it and marks the rest not executed."""
    if phase in ("pin", "feast"):
        startup_check.check_phase(job.layer, phase)
    elif phase == "build":
        startup_check.check_build(job.layer, job.mode, job.folder / "snapshot/project/profiles.yml", derived)


def begin(job: Job, phase: str, profile: str) -> None:
    """The startup check and the capacity derivation of one phase, in the order the phase needs.

    Every phase checks first and derives second, because its check reads no derived limit. The build check selects the dbt target, and that reads the spill
    cap which only ``task_capacity`` derives (the task definition does not name it), so the build derives first. A refused derivation does not hide the
    findings that do not depend on it: the check still runs (the dependent target check is marked not executed), and a refusal of both names both causes."""
    if phase != "build":
        startup(job, phase)
        task_capacity.apply(profile)
        return
    refused: task_capacity.CapacityError | None = None
    try:
        task_capacity.apply(profile)
    except task_capacity.CapacityError as error:
        refused = error
    try:
        startup(job, phase, derived=refused is None)
    except startup_check.StartupCheckError as failed:
        if refused is not None:
            raise RefusedTogether(
                f"{failed}; the task capacity was also refused: {refused}", (*failed.failure_codes, *refused.failure_codes), refused.failure_facts
            ) from None
        raise
    if refused is not None:
        raise refused


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("phase", choices=sorted({phase for phases in PHASES.values() for phase in phases}))
    parser.add_argument("--layer", action=Once, required=True, choices=sorted(PHASES))
    parser.add_argument("--run", required=True)
    parser.add_argument("--input-run", default=os.environ.get("INPUT_RUN_ID", ""), help="gold and features: the committed silver or gold run to pin")
    parser.add_argument(
        "--feature-set",
        action=Once,
        default=os.environ.get(feature_sets.VARIABLE, ""),
        help="features only: empty is the single path, base or m1 to m6 is a set (FEATURE_SET)",
    )
    parser.add_argument("--mode", action=Once, default="real", choices=("real", "publish_fixture"))
    parser.add_argument("--work", type=Path, default=Path("/workspace"))
    parser.add_argument("--local-warehouse", type=Path)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--code-sha256", default=os.environ.get("CODE_SHA256", ""))
    parser.add_argument(
        "--code-run-id",
        default=os.environ.get("CODE_RUN_ID", ""),
        help="the run whose staged code the task fetched; required, the run itself for a standalone run",
    )
    parser.add_argument("--bucket", default=os.environ.get("DATA_BUCKET_NAME", ""))
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=f"publish: print and save the plan and write nothing; upload, maintain and feast do nothing (also set by {DRY_ENV}=1)",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        default=os.environ.get(FULL_VARIABLE, "") in ("1", "true", "yes"),
        help=f"silver pin: build the whole layer whatever the last committed run recorded (also set by {FULL_VARIABLE}=1)",
    )
    args = parser.parse_args(argv)
    if args.full and args.layer != "silver":
        parser.error(f"--full ({FULL_VARIABLE}) applies to the silver layer only")
    if args.phase not in PHASES[args.layer]:
        parser.error(f"{args.phase} is not a phase of {args.layer}")
    if not RUN_ID.fullmatch(args.run):
        parser.error("the run ID must look like silver_0a1b2c3d")
    selected = os.environ.get(PHASE_VARIABLE, "")
    if selected and (args.layer != "features" or selected not in (*PHASES["features"], RELEASE_PHASE, RELOAD_PHASE)):
        parser.error(f"{PHASE_VARIABLE} {selected!r} is not a phase of the features task: it applies to the features layer only")
    runs = args.phase == (RELEASE_RUNNER if selected in (RELEASE_PHASE, RELOAD_PHASE) else selected)
    if selected and not runs:
        # A launch that names one phase leaves every other idle (a release or reload launch runs the feast container); a build runs every phase.
        sys.stdout.write(json.dumps({"phase": args.phase, "skipped": True, "launch_phase": selected or "build"}) + "\n")
        return 0
    try:
        chosen = feature_sets.checked(args.feature_set)
    except PublishError as error:
        parser.error(str(error))
    if chosen and args.layer != "features":
        parser.error(f"{feature_sets.VARIABLE} applies to the features layer only")
    job = Job(
        args.layer, args.run, args.mode, args.work / "code", args.local_warehouse, input_run=args.input_run, feature_set=chosen, code_run=args.code_run_id
    )
    dry = args.dry_run or os.environ.get(DRY_ENV, "") in ("1", "true", "yes")
    try:
        if args.phase == "pin":  # a new pin starts a new task
            (job.folder / DRY_MARKER).unlink(missing_ok=True)
        elif (job.folder / DRY_MARKER).exists():
            dry = True
        if dry:
            mark_dry(job)
            job = replace(job, dry_run=True)
        if args.phase in ("publish", "upload", "feast", "maintain") and not args.bucket and args.mode == "real" and not dry:
            raise StepError("DATA_BUCKET_NAME (or --bucket) is not set")
        if not args.code_run_id or not re.fullmatch(CODE_RUN, args.code_run_id):
            raise StepError(
                "CODE_RUN_ID is not set to a code run ID: it names the run whose staged code the task fetches (the run itself for a standalone run)"
            )
        begin(job, args.phase, capacity_profile(args.layer, args.phase))
        with task_deadline(job):
            if args.phase != "pin" and not launch_phase():
                check_code_run(job)
                check_feature_set(job)
            stamp_upload_time(job, args.phase, dry)
            dispatch(job, args.phase, args)
    except (
        StepError,
        PipelineError,
        PublishError,
        provenance.ProvenanceError,
        task_capacity.CapacityError,
        startup_check.StartupCheckError,
        OSError,
        ValueError,
        KeyError,
    ) as error:
        sys.stderr.write(f"layer_run: step {args.phase} ({args.layer}, run {args.run}) failed: {error}\n")
        send_lineage(job, args.phase, failed=True, dry=dry)
        phase_failure.emit_error(args.phase, error)  # the closed record, as the last line of the phase: the launcher keeps it in the end record of the launch
        return 1
    except (
        Exception
    ) as error:  # any other ordinary failure (an SDK error, a bug) still gets its FAIL, and then fails the job as it would have: the exception goes on
        send_lineage(job, args.phase, failed=True, dry=dry)
        phase_failure.emit_error(args.phase, error)
        raise
    send_lineage(job, args.phase, failed=False, dry=dry)
    return 0


if __name__ == "__main__":
    resource_peaks.recorded(main)
