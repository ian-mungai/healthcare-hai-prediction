"""The automatic acceptance report of a layer publish: the task result, the evidence checks and the local report. No approval record and no signature.

The DAG evidence step writes the report itself (``orchestration.airflow_steps.evidence_step``) from AWS reads. The same checks run from the command line on
files that were saved from AWS read calls. Nothing here calls AWS.

    python -m scripts.lakehouse.layer_acceptance task --layer silver --describe <FILE>
    python -m scripts.lakehouse.layer_acceptance report --layer silver --run <RUN_ID> --code-digest <FILE> --describe <FILE> --evidence <DIR>
        --launch-records <DIR> --before <FILE> --after <FILE> --running-tasks <FILE> --host-status <FILE>
        [--code-archive <FILE>] [--input-evidence <DIR> --input-report <FILE>] --out <FILE>

``task`` requires one stopped task whose every container ran to a zero exit.

``report`` binds the run to the staged code digest (the ``code.sha256`` of ``lakehouse/run_stage/<run>/inputs/``) and to the launch records of the run
(``lakehouse/launch_records/<run>/<job>/``: the claim, then the started and end records of its attempt). It checks the evidence of the run against the frozen
publish contract of the code revision the run unpacked (read from the run's staged ``code.tar.gz`` after it matched ``code.sha256``, so a later edit and the
checkout change nothing). It repeats the acceptance rules of the layer driver on the uploaded files, so a driver defect cannot vouch for itself. Every table
set and namespace equals the contract. The task is this run's real task: its definition, its overrides and the staged code digest. The launch claim binds the
same digest and the input run, the started record names the described task and the end record is ``succeeded``. The export is this run's: the run ID, the
sealed identity and the consumer result, manifest and candidate hashes agree. The rows and content fingerprints, the commit record that follows the backup and
the reconcile and names every snapshot ID, the pinned table set (H3) and the input listing before and after (H2) are checked. The listing digest is computed
again in the way the driver computes it and compared with the pin. Every object version the task added lies under a prefix the layer writer role may write, is
the publish lease object of the layer's real namespace, or lies under the run-owned prefixes of another run that holds a claim record (listed as
``other_runs_writes``, not as ``out_of_scope``). A gold report also needs the passed silver report and its records, and a features report the passed gold
report and its records: a producer is accepted when its report passed and covers the records read here. The features pin must be complete and equal the
commit of the gold run (H3). The input check of features cannot read the gold ``publish_runs`` row, because this command reads saved files, so it reads the
commit record that the gold report covers. A features report also requires the two Feast records to name this run's publication: the snapshot set that Feast
applied and the one it loaded into the online store.

The report runs on the host, so the host check holds what is true while the host runs: the group desired capacity is at most 1, no task of the job family is
left running and the group's one instance is the only active container instance. The host stop is proven by ``host_session stop`` (``host_off_verified``).

Inputs are regular files that are not links, within a size limit, and every record is a JSON object. Errors are fixed texts that echo nothing from an input.
The report names the SHA-256 of every file it read, computed from the bytes it parsed. The command writes it only to a Git-ignored path."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration import archive_reader, run_manifest
from orchestration.training_contract import RUN_ID as RUN_ID_PATTERN
from orchestration.training_contract import STORED_RUN as STORED_RUN_PATTERN
from scripts.lakehouse import silver_carry, version_listing
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
JOBS_FILE = ROOT / "config/orchestration/ecs_broker_jobs.json"
LAYERS = ("silver", "gold", "features")
CONTRACT = {
    "silver": "data_contracts/lakehouse/silver_publish.json",
    "gold": "data_contracts/lakehouse/gold_contract.json",
    "features": "data_contracts/lakehouse/features_publish.json",
}
OUT_OF_SCOPE_KEYS = 100
INPUT_PREFIX = {"silver": "lakehouse/bronze/", "gold": "lakehouse/silver/", "features": "lakehouse/gold/"}
PRODUCER = {"gold": "silver", "features": "gold"}  # the layer whose passed run this layer reads
# The prefixes of the layer writer role (infra/iam/job_writer.tf) beside the run's own upload prefix.
FEATURE_SCHEMA = "data_contracts/features/feature_schema.json"
CONTRACT_FILES = (*CONTRACT.values(), FEATURE_SCHEMA, run_manifest.MANIFEST_NAME)  # the publish contracts, feature schema and run manifest
WRITE_PREFIXES = {
    "silver": ("lakehouse/silver/", "lakehouse/silver_dictionary/"),
    "gold": ("lakehouse/gold/", "lakehouse/gold_dictionary/", "lakehouse/catalog_backups/", "metadata/dbt/"),
    "features": ("lakehouse/features/", "lakehouse/feast/registry.pb"),
}
# The folder of the publish lease objects, as scripts/lakehouse/layer_run.py LEASE_PREFIX states it; Airflow mounts this module without layer_run.
LEASE_PREFIX = "lakehouse/publish_locks"
PIN_FILE = {"silver": "pins.json", "gold": "silver_pins.json", "features": "gold_pins.json"}
BASE_PIN_FILE = "base_pins.json"
ONLINE_HOLD = "online_hold.json"
COMMIT_RECORD = "publish/commit.json"
FEATURES_RECORD, FEAST_APPLY, FEAST_LOAD = "features_snapshot.json", "feast_apply.json", "feast_materialize.json"
BASE_SET, SINGLE_PATH = "base", "all"
SET_APPLY_FIELDS = frozenset({"feature_set", "base_run", "base_publication", "set_schema_sha256"})  # feast_sets.set_apply adds them to feast_job.apply's record
FEATURE_SET_VARIABLE = "FEATURE_SET"
ROW_FIELDS = ("run_id", "committed_at", "snapshot_set", "base_run")  # feature_sets.ROW_FIELDS and ecs_lineage.ROW_FIELDS
LOAD_ID = re.compile(r"[A-Za-z0-9:_.-]{1,64}")  # online_protocol.SAFE_TEXT
RUN_ID = re.compile(RUN_ID_PATTERN)
# The runs that stored records and listings name, the stamp form of before the run ID redesign too. The run of a report takes ``RUN_ID``.
STORED_RUN = re.compile(STORED_RUN_PATTERN)
JOB_NAME = re.compile(r"[a-z][a-z0-9_]{1,40}")  # the job grammar of orchestration/ecs_launch.py
SHA256 = re.compile(r"[a-f0-9]{64}")
REVISION = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
FINGERPRINT = re.compile(r"-?[0-9]{1,38}")
TASK_ARN = re.compile(r"arn:aws:ecs:[a-z0-9-]+:[0-9]{12}:task/[A-Za-z0-9_-]+/[a-f0-9]{32}")
RELEASE_VARIABLES = ("LAYER_PHASE", "RELEASE_MODEL", "FEATURES_RUN")  # a build task of the features job holds them empty: only a release launch sets them
DEADLINE_VARIABLE = "HAI_DEADLINE_UTC"  # the launch fills it with the absolute deadline of the launch in epoch seconds; a hand-started task leaves it empty
EPOCH_SECONDS = re.compile(r"[0-9]{1,12}")
LINEAGE_VARIABLE = "LINEAGE_INVOCATION"  # the launch fills it with the DAG step's lineage identity; a hand-started task leaves it empty
GUARD_NAME = "guard"  # ECS stops the guard of a layer task when the last phase ends, so its exit code is never a result of the job
LIMIT = 1 << 28  # the largest input: a version listing of the lakehouse prefix
EXPORT = "publish/export/manifest.json"
EVIDENCE_FILES = (
    "layer_run.json",
    "publish/candidates.json",
    "publish/reconcile.json",
    "publish/backup.json",
    "publish/commit.json",
    EXPORT,
    "publish/consumer_result.json",
)
CARRY_RECORD = "silver_carry.json"  # silver_carry.RECORD, restated for the IAM preflight: the shape of a silver run; a run without one predates it and is built
CARRY_EVIDENCE_FILES = ("layer_run.json", CARRY_RECORD, "publish/backup.json", "publish/commit.json")  # a carried silver run builds and exports nothing


def evidence_names(layer: str, carry: bytes | None) -> list[str]:
    """The run records that the acceptance of ``layer`` reads by name, by the run's shape. ``carry`` is the bytes of the run's ``silver_carry.json``, or None
    when the run has none. A carried silver run: its carried list, the pin file and ``silver_snapshot.json``. A built silver run with its record: the built
    list, the record, the pin file and ``silver_snapshot.json``. Any other run, a silver run without a record and a record that does not parse as carried
    included: the built list, the pin file and, for silver, ``silver_snapshot.json``. Every doubt is the built list."""
    produced = ["silver_snapshot.json"] if layer == "silver" else []
    if layer != "silver" or carry is None:
        return [*EVIDENCE_FILES, PIN_FILE[layer], *produced]
    try:
        shape = silver_carry.parse_record(carry)[0]["shape"]
    except (silver_carry.CarryError, ValueError, TypeError, KeyError, AttributeError):
        shape = None
    if shape == silver_carry.CARRIED:
        return [*CARRY_EVIDENCE_FILES, PIN_FILE[layer], *produced]
    return [*EVIDENCE_FILES, CARRY_RECORD, PIN_FILE[layer], *produced]


class AcceptanceError(RuntimeError):
    """An input is missing, linked, too large or malformed, or the owner's confirmation is wrong. The text is fixed and echoes no input."""


def read_bytes(path: Path) -> bytes:
    """A regular file that is not a link, read within the size limit."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        raise AcceptanceError("an input file is missing or is a link") from None
    with os.fdopen(descriptor, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise AcceptanceError("an input is not a regular file")
        data = handle.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise AcceptanceError("an input file is larger than the limit")
    return data


def folder_file(folder: Path, relative: str) -> Path:
    """A file below an evidence folder when no part of the path is a link."""
    current = folder
    for part in ("", *Path(relative).parts[:-1]):
        current = current / part
        if current.is_symlink() or not current.is_dir():
            raise AcceptanceError("an evidence folder is missing or is a link")
    return folder / relative


class Records:
    """The JSON objects a report reads, with the SHA-256 of the bytes that were parsed."""

    def __init__(self) -> None:
        self.sha256: dict[str, str] = {}

    def load(self, path: Path, name: str) -> dict[str, Any]:
        raw = read_bytes(path)
        self.sha256[name] = hashlib.sha256(raw).hexdigest()
        try:
            value = json.loads(raw, object_pairs_hook=run_manifest.unique)
        except run_manifest.ManifestError:
            raise AcceptanceError(f"{name} repeats a key") from None
        except ValueError:
            raise AcceptanceError(f"{name} is not JSON") from None
        if not isinstance(value, dict):
            raise AcceptanceError(f"{name} is not a JSON object")
        return value

    def load_in(self, folder: Path, relative: str, prefix: str = "") -> dict[str, Any]:
        return self.load(folder_file(folder, relative), prefix + relative)


def read_json(path: Path) -> dict[str, Any]:
    return Records().load(path, "input")


def mapping(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def count(value: Any) -> bool:
    return type(value) is int and value >= 0


def same_count(value: Any, expected: Any) -> bool:
    """Both are counts and equal: a truth value or a decimal is no count, although Python calls ``True`` and ``1.0`` equal to 1."""
    return count(value) and count(expected) and bool(value == expected)


def same_json(value: Any, expected: Any) -> bool:
    """Both are the same JSON document, with every number of the same type (see ``same_count``)."""
    return json.dumps(value, sort_keys=True) == json.dumps(expected, sort_keys=True)


def expected_containers(layer: str) -> list[str]:
    """The init container and every container of the layer's job catalog entry: each must exit 0."""
    return ["init", *read_json(JOBS_FILE)["jobs"][layer]["containers"]]


def task_problems(layer: str, described: Any) -> list[str]:
    """What is wrong with the output of ``aws ecs describe-tasks`` for the run's one task. The texts are fixed.

    Every container of the job must exit 0. The guard may be absent (a task definition from before it) and may have any exit code, because ECS stops it with
    SIGTERM or SIGKILL when the last phase ends."""
    if not isinstance(described, dict):
        return ["the describe output is not an object"]
    problems = ["the describe call reported failures"] if described.get("failures") else []
    tasks = described.get("tasks")
    if not isinstance(tasks, list) or len(tasks) != 1 or not isinstance(tasks[0], dict):
        return [*problems, "the describe output must hold exactly one task"]
    task = tasks[0]
    if task.get("lastStatus") != "STOPPED":
        problems.append("the task is not STOPPED")
    listed = [item for item in task.get("containers") or [] if isinstance(item, dict)]
    containers = {item.get("name"): item for item in listed}
    if len(containers) != len(listed):
        problems.append("the task lists a container twice")
    for name in expected_containers(layer):
        if name not in containers:
            problems.append(f"container {name} has no result")
        elif type(containers[name].get("exitCode")) is not int or containers[name]["exitCode"] != 0:
            problems.append(f"container {name} did not exit 0")
    if set(containers) - {*expected_containers(layer), GUARD_NAME}:
        problems.append("the task holds a container that is not part of the job")
    return problems


def definition_pattern(layer: str) -> re.Pattern[str]:
    """The job's task definition: the host family ``<project>_job_<layer>_host_<environment>`` that the direct ECS launch starts from a DAG step. No
    other suffix is accepted, and the retired family name without the host suffix is not."""
    return re.compile(rf"arn:aws:ecs:[a-z0-9-]+:[0-9]{{12}}:task-definition/[a-z][a-z0-9_]*_job_{layer}_host_(?:dev|prod):[0-9]+")


def job_name(layer: str, feature_set: str | None) -> str:
    """The launch job and task definition family of a run: ``features_<set>`` for a model set, else the layer name."""
    return f"features_{feature_set}" if layer == "features" and feature_set not in (None, BASE_SET) else layer


def task_is_this_runs(layer: str, run: str, task: Mapping[str, Any], approved_sha: str, code_run: str, input_run: str, feature_set: str | None = None) -> bool:
    """The task ARN, its definition, its overrides and the approved code digest belong to this real run. A dry run has an extra variable and fails. A container
    or a variable that the overrides name twice fails too."""
    job = job_name(layer, feature_set)
    if not TASK_ARN.fullmatch(str(task.get("taskArn"))) or not definition_pattern(job).fullmatch(str(task.get("taskDefinitionArn"))):
        return False
    wanted = read_json(JOBS_FILE)["jobs"][layer]["containers"]
    given = {}
    overrides = mapping(task.get("overrides")).get("containerOverrides") or []
    names = [item.get("name") for item in overrides if isinstance(item, dict)]
    if len(set(names)) != len(names):
        return False
    for item in overrides:
        if item in ({"name": "init"}, {"name": GUARD_NAME}):  # describe-tasks lists a container that has no override by its name alone
            continue
        environment = item.get("environment") if isinstance(item, dict) else None
        if not isinstance(environment, list) or not all(isinstance(entry, dict) for entry in environment):
            return False
        given[item.get("name")] = {entry.get("name"): entry.get("value") for entry in environment}
        if len(given[item.get("name")]) != len(environment):
            return False
    values = {"RUN_ID": run, "CODE_RUN_ID": code_run, "CODE_SHA256": approved_sha, "INPUT_RUN_ID": input_run, **dict.fromkeys(RELEASE_VARIABLES, "")}
    if layer == "features":
        values[FEATURE_SET_VARIABLE] = feature_set or SINGLE_PATH
    # the lineage identity is the launch's (an Airflow-launched task) or empty (a hand-started one, which sends no lineage): either is this run's
    return set(given) == set(wanted) and all(
        set(given[name]) == set(variables)
        and all(given[name][key] == values[key] for key in variables if key in values)
        and all(given[name][key] for key in variables if key not in (*RELEASE_VARIABLES, LINEAGE_VARIABLE, DEADLINE_VARIABLE))
        and all(given[name][key] == "" or EPOCH_SECONDS.fullmatch(str(given[name][key])) for key in variables if key == DEADLINE_VARIABLE)
        for name, variables in wanted.items()
    )


def read_listing(records: Records, path: Path, name: str) -> tuple[list[tuple[str, str, str, int]], list[tuple[str, str]]]:
    """The versions in listing order and the delete markers of an ``aws s3api list-object-versions`` result."""
    document = records.load(path, name)
    try:
        versions = [(str(i["key"]), str(i["version"]), str(i.get("etag") or ""), i["bytes"]) for i in document.get("versions") or []]
        deleted = [(str(i["key"]), str(i["version"])) for i in document.get("deleted") or []]
    except (KeyError, TypeError, ValueError):
        raise AcceptanceError(f"{name} is not a version listing") from None
    if not all(count(size) for *_, size in versions):
        raise AcceptanceError(f"{name} is not a version listing: an object size is not a whole number")
    return versions, deleted


def other_runs_claims(listings: Sequence[Sequence[tuple[str, str, str, int]]]) -> dict[str, set[str]]:
    """The runs whose claim record (``lakehouse/launch_records/<run>/<job>/claim.json``) one of the listings holds, with the jobs of those claims. The run ID
    and the job must match their grammars: any other key names no run."""
    claimed: dict[str, set[str]] = {}
    for versions in listings:
        for key, _, _, _ in versions:
            parts = key.split("/")
            named = len(parts) == 5 and parts[:2] == ["lakehouse", "launch_records"] and parts[4] == "claim.json"
            if named and STORED_RUN.fullmatch(parts[2]) and JOB_NAME.fullmatch(parts[3]):
                claimed.setdefault(parts[2], set()).add(parts[3])
    return claimed


def other_runs_key(key: str, claimed: Mapping[str, set[str]], sibling_jobs: frozenset[str] = frozenset()) -> bool:
    """The key lies in the run-owned part of a run that holds a claim record: ``lakehouse/run_stage/<run>/<file>``, ``lakehouse/launch_records/<run>/<file>``,
    its family index key ``lakehouse/launch_records/families/<job>/<run>.json`` of a job that the claim names, or for a model set report a sibling model set's
    upload under ``lakehouse/layer_runs/features/<run>/<file>`` when that run holds a claim for a job in ``sibling_jobs``."""
    parts = key.split("/")
    if len(parts) < 4 or parts[0] != "lakehouse" or not all(parts[1:]):
        return False
    if parts[1] in ("run_stage", "launch_records") and parts[2] != "families":
        return parts[2] in claimed
    if len(parts) == 5 and parts[1:3] == ["launch_records", "families"] and parts[4].endswith(".json"):
        return parts[4].removesuffix(".json") in claimed and parts[3] in claimed[parts[4].removesuffix(".json")]
    if sibling_jobs and len(parts) >= 5 and parts[1:3] == ["layer_runs", "features"]:
        return bool(claimed.get(parts[3], set()) & sibling_jobs)
    return False


def model_set_folders(layer: str, identity: Mapping[str, Any], tables: Iterable[str]) -> list[str]:
    """The input folders of a model set run, and none for any other run. A model set reads its base run, which publishes every table of the features contract
    (``tables``), so its pin lists one folder for each of them (``layer_run.input_prefixes``)."""
    if layer != "features" or identity.get("feature_set") in (None, "base"):
        return []
    return [f"lakehouse/features/{table}/" for table in sorted(tables)]


def listing_checks(
    layer: str,
    run: str,
    namespace: str,
    records: Records,
    arguments: argparse.Namespace,
    recorded: Any,
    folders: Sequence[str] = (),
    job: str | None = None,
    sibling_jobs: frozenset[str] = frozenset(),
) -> tuple[dict[str, bool], dict[str, Any], dict[str, Any]]:
    """H2 and the write scope from two listings of ``lakehouse/`` (and ``metadata/dbt/`` for gold): one before the task and one after. Returns the checks, the
    keys added outside the run's scope and the keys that another run wrote to its own prefixes (each ``OUT_OF_SCOPE_KEYS`` at most, with their count).

    The input is the prefix of the layer below, or the ``folders`` of a model set run (``model_set_folders``). The pin of a model set records one listing for
    each folder, and a folder without an object fails, because the listing would guard nothing there.

    The scope holds the one publish lease object of the layer's real ``namespace`` (``layer_run.publish_lease``), which the layer writer role may write. Any
    other key under the lease folder, another layer's lease too, is outside it.

    Another run's write is a key under the run's own ``lakehouse/run_stage/<run>/`` or ``lakehouse/launch_records/<run>/`` prefix or its family index key, and
    only while one of the two listings holds that run's claim record. It is named and does not fail the check. Every other key outside the scope fails it."""
    before, before_deleted = read_listing(records, arguments.before, "before")
    after, after_deleted = read_listing(records, arguments.after, "after")
    prefixes = tuple(folders) or (INPUT_PREFIX[layer],)
    held_before = [item for item in before if item[0].startswith(prefixes)]
    held_after = [item for item in after if item[0].startswith(prefixes)]
    markers = [item for item in before_deleted if item[0].startswith(prefixes)]
    same = held_before == held_after and markers == [item for item in after_deleted if item[0].startswith(prefixes)]
    entries = sorted([("V", *item) for item in held_before] + [("D", key, version, "", 0) for key, version in markers], key=lambda entry: entry[1])
    listed = {prefix: version_listing.canonical_digest(prefix, [entry for entry in entries if entry[1].startswith(prefix)]) for prefix in prefixes}
    pinned = same_json(recorded, {"prefixes": listed} if folders else listed[prefixes[0]]) and (
        not folders or all(item["versions"] for item in listed.values())
    )
    # The run's own uploads, and the launch records and family index key that the direct ECS launch writes for it (config/orchestration/ecs_launch.json).
    allowed = (*WRITE_PREFIXES[layer], f"lakehouse/layer_runs/{layer}/{run}/", f"lakehouse/launch_records/{run}/")
    family = f"lakehouse/launch_records/families/{job or layer}/{run}.json"  # the write-once family index key of the run's claim
    lease = f"{LEASE_PREFIX}/{namespace}.json"
    seen_before = {(key, version) for key, version, _, _ in before} | set(before_deleted)
    seen_after = {(key, version) for key, version, _, _ in after} | set(after_deleted)
    added = [key for key, _ in seen_after - seen_before]
    claimed = other_runs_claims((before, after))
    claimed.pop(run, None)
    unscoped = sorted({key for key in added if not (key.startswith(allowed) or key in (family, lease))})
    others = [key for key in unscoped if other_runs_key(key, claimed, sibling_jobs)]
    outside = [key for key in unscoped if not other_runs_key(key, claimed, sibling_jobs)]
    checks = {
        "H2: the input object versions are the same before and after the task": same,
        "H2: the pin recorded the digest and count of the listing taken before the task": pinned,
        "the task added versions only under the layer's prefixes and its own run prefix": bool(added) and not outside,
        "the task removed no version": not seen_before - seen_after,
    }
    return checks, {"count": len(outside), "keys": outside[:OUT_OF_SCOPE_KEYS]}, {"count": len(others), "keys": others[:OUT_OF_SCOPE_KEYS]}


Reader = Callable[[str, str], str]  # (code revision, repository path) -> the file's text at that revision
ARCHIVE_LIMIT = 512 * 1024 * 1024
UNPACKED_LIMIT = 8 * 1024 * 1024 * 1024
MEMBER_LIMIT = 8 * 1024 * 1024
ARCHIVE_DEADLINE_SECONDS = 720.0


def git_file(revision: str, path: str, read: Reader) -> Any:
    """A JSON file as it is at the code revision the run unpacked."""
    try:
        return json.loads(read(revision, path))
    except ValueError:
        raise AcceptanceError("a frozen file of the run's revision is not JSON") from None


class StagedContract:
    """The files of the publish contract as the staged ``code.tar.gz`` holds them: read in one pass from regular members, never unpacked."""

    def __init__(self, commit: str, files: Mapping[str, str]) -> None:
        self.commit = commit
        self.files = dict(files)

    def read(self, revision: str, path: str) -> str:
        """The reader that the checks take: a file of the run's revision, from the archive of that revision."""
        if revision != self.commit:
            raise AcceptanceError("the staged code archive is not the code revision of the run")
        if path == run_manifest.MANIFEST_NAME and path not in self.files:
            raise AcceptanceError(str(run_manifest.missing("the staged code archive of the run")))
        if path not in self.files:
            raise AcceptanceError("a frozen file of the run's revision is not in the staged code archive")
        return self.files[path]


def contract_from_source(source: Any, digest: str, deadline: float, archive_limit: int = ARCHIVE_LIMIT) -> StagedContract:
    """The contract files and the run manifest of the archive that ``source`` streams, read by the one bounded reader (``orchestration/archive_reader.py``)
    with the limits of this module: the compressed bytes must hash to ``digest`` and stay within ``archive_limit``, a wanted member must be a regular file
    within the member limit and appear once, and no member, read or skip reaches past ``UNPACKED_LIMIT`` of decompressed bytes. ``source`` is closed on
    every exit."""
    limits = archive_reader.ArchiveLimits(archive_limit, UNPACKED_LIMIT, MEMBER_LIMIT, seconds=max(deadline - time.monotonic(), 0.0))
    try:
        found = archive_reader.read_archive(source, set(CONTRACT_FILES), digest=digest, limits=limits)
        return StagedContract(found.commit, {name: body.decode("utf-8") for name, body in found.files.items()})
    except archive_reader.ArchiveRefused as error:
        if "does not hash" in str(error):
            raise AcceptanceError("the staged code archive does not match its code.sha256") from None
        raise AcceptanceError(str(error)) from None
    except UnicodeDecodeError:
        raise AcceptanceError("a contract file of the staged code archive is not text") from None


def staged_contract(archive: Path, staged: str, records: Records) -> StagedContract:
    """The contract of the run's staged ``code.tar.gz``, which must be a regular file (no link followed) within its size limit before it is opened
    (``archive_reader.open_file``) and hash to the staged ``code.sha256``."""
    if not SHA256.fullmatch(staged):
        raise AcceptanceError("the staged code.sha256 is not a SHA-256")
    try:
        handle = archive_reader.open_file(archive, ARCHIVE_LIMIT)
    except archive_reader.ArchiveRefused as error:
        raise AcceptanceError(str(error)) from None
    found = contract_from_source(handle, staged, time.monotonic() + ARCHIVE_DEADLINE_SECONDS)
    records.sha256["code_archive"] = staged
    return found


def contract(layer: str, revision: str, read: Reader) -> tuple[set[str], str]:
    """The tables and the real namespace of the layer's publish contract at the run's revision."""
    try:
        publish = git_file(revision, CONTRACT[layer], read)["publish"]
        return set(publish["tables"]), str(publish["namespaces"]["real"])
    except (KeyError, TypeError):
        raise AcceptanceError("the publish contract of the run's revision has an unexpected shape") from None


def bronze_tables(revision: str, read: Reader) -> set[str]:
    """The pinned bronze tables of the run: the pin tables of the run manifest of its staged code, so a run is held to the tables its own manifest named."""
    try:
        manifest = run_manifest.parse(read(revision, run_manifest.MANIFEST_NAME).encode())
    except run_manifest.ManifestError as error:
        raise AcceptanceError(f"the run manifest of the run's staged code is refused: {error}") from None
    if manifest.git_revision != revision:
        raise AcceptanceError("the run manifest of the staged code names another revision than the run's")
    return set(manifest.pin_tables)


def producer_records(records: Records, layer: str, folder: Path, source: Any, namespace: str, snapshots: Mapping[str, Any]) -> tuple[bool, list[str]]:
    """Whether the passed producer's records name the pinned run and snapshot set, and the records whose digests its report must cover. Silver writes a snapshot
    record. Gold writes none: its set is the commit record, and its candidates record names the mode and namespace of that commit."""
    if layer == "gold":
        producer = records.load_in(folder, "silver_snapshot.json", "input/")
        named = (producer.get("run_id"), producer.get("mode"), producer.get("namespace")) == (source, "real", namespace)
        return named and same_json(producer.get("snapshot_set"), snapshots), ["silver_snapshot.json"]
    commit = records.load_in(folder, "publish/commit.json", "input/")
    candidates = records.load_in(folder, "publish/candidates.json", "input/")
    named = (commit.get("run_id"), commit.get("state")) == (source, "committed")
    named = named and (candidates.get("run_id"), candidates.get("mode"), candidates.get("namespace")) == (source, "real", namespace)
    return named and same_json(commit.get("snapshot_set"), snapshots), ["publish/commit.json", "publish/candidates.json"]


def report_passed(document: Mapping[str, Any]) -> bool:
    checks = mapping(document.get("checks"))
    return document.get("passed") is True and bool(checks) and all(value is True for value in checks.values())


def producer_checks(
    records: Records, layer: str, run: str, revision: str, pinned: Mapping[str, Any], folder: Path | None, report_path: Path | None, read: Reader
) -> dict[str, bool]:
    """The pin is complete and names the run of the layer below, and that run passed: its report passed and covers its record."""
    below = PRODUCER[layer]
    if folder is None or report_path is None:
        raise AcceptanceError(f"a {layer} report needs the {below} records and the {below} report")
    tables, namespace = contract(below, revision, read)
    source = pinned.get("source_run_id")
    snapshots = mapping(pinned.get("snapshot_set"))
    named, covered = producer_records(records, layer, folder, source, namespace, snapshots)
    report = records.load(report_path, "input/report")
    return {
        f"H3: the {layer} pin is complete: its run, mode, namespace and the {below} contract's tables": (
            pinned.get("run_id"),
            pinned.get("mode"),
            pinned.get("namespace"),
        )
        == (run, "real", namespace)
        and bool(STORED_RUN.fullmatch(str(source)))
        and set(snapshots) == tables
        and all(count(value) and value > 0 for value in snapshots.values()),
        f"H3: the pin names the {below} run and its complete snapshot set": named,
        f"the {below} producer passed: its report passed and covers its record": report_passed(report)
        and (report.get("layer"), report.get("run_id")) == (below, source)
        and all(mapping(report.get("file_sha256")).get(name) == records.sha256[f"input/{name}"] for name in covered),
    }


def feature_schema(revision: str, read: Reader) -> dict[str, Any]:
    """The frozen ``feature_schema.json`` of the run's revision, validated for the fields model set acceptance reads."""
    document = git_file(revision, FEATURE_SCHEMA, read)
    if not isinstance(document, dict):
        raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    model_sets, tables = document.get("model_sets"), document.get("tables")
    if not isinstance(model_sets, dict) or not model_sets or not isinstance(tables, dict) or not tables:
        raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    for entry in model_sets.values():
        columns = entry.get("columns") if isinstance(entry, dict) else None
        valid_columns = (
            isinstance(columns, list)
            and bool(columns)
            and all(isinstance(col, dict) and isinstance(col.get("name"), str) and isinstance(col.get("type"), str) for col in columns)
        )
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("table"), str)
            or not entry["table"]
            or type(entry.get("online")) is not bool
            or not valid_columns
        ):
            raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    domain_tables(document)
    return document


def domain_tables(schema: Mapping[str, Any]) -> set[str]:
    """The domain matrices of ``schema``, restated from ``feature_sets.domain_tables`` (Airflow mounts this module without ``scripts/features``)."""
    tables = schema.get("tables")
    if not isinstance(tables, dict):
        raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    found = {name for name, entry in tables.items() if isinstance(entry, dict) and entry.get("role") == "predictor"}
    if not found:
        raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    return found


def set_schema_sha256(schema: Mapping[str, Any], feature_set: str) -> str:
    """The schema hash of one model set, restated from ``feature_schema.set_schema_sha256``."""
    entry = schema["model_sets"][feature_set]
    body = {"set": feature_set, "table": entry["table"], "columns": [[column["name"], column["type"]] for column in entry["columns"]]}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def feature_schema_sha256(revision: str, read: Reader) -> str:
    """The SHA-256 of the schema file of the run's revision, which the Feast jobs record (``publication_reads.read_schema``)."""
    return hashlib.sha256(read(revision, FEATURE_SCHEMA).encode()).hexdigest()


def base_row_digest(row: Mapping[str, Any]) -> str:
    """The SHA-256 of a base run's ``publish_runs`` row (``feature_sets.base_row_digest`` and ``ecs_lineage.base_row_digest``)."""
    document = {name: row.get(name) for name in ROW_FIELDS}
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def utc_timestamp(value: Any) -> str | None:
    """A bounded ISO 8601 UTC timestamp text as given (``ecs_lineage.timestamp_text``), or None when it is not one."""
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    offset = parsed.utcoffset()
    return value if offset is not None and offset.total_seconds() == 0 else None


def feature_set_shape(identity: Mapping[str, Any], model_sets: Mapping[str, Any]) -> str | None:
    """The feature set shape recorded in ``layer_run.json``: absent (None), ``base`` or a key of ``model_sets``. Any other value is refused."""
    if "feature_set" not in identity:
        return None
    value = identity["feature_set"]
    if isinstance(value, str) and (value == BASE_SET or value in model_sets):
        return value
    raise AcceptanceError("layer_run.json names an unsupported feature set")


def base_producer_checks(
    records: Records,
    run: str,
    namespace: str,
    pinned: Mapping[str, Any],
    schema: Mapping[str, Any],
    folder: Path | None,
    report_path: Path | None,
) -> tuple[dict[str, bool], dict[str, Any]]:
    """The base pin is complete and matches the passed base run's commit, ledger row digest and report. The base run is of the ``base`` set or of the single
    path, which records no set: its snapshot record and its report must say the same. Its apply record holds no field that only a model set writes."""
    if folder is None or report_path is None:
        raise AcceptanceError("a features model set report needs the base records and the base report")
    matrices = domain_tables(schema)
    source = pinned.get("source_run_id")
    snapshots = mapping(pinned.get("snapshot_set"))
    row_digest = pinned.get("base_row_sha256")
    base_snapshot = records.load_in(folder, FEATURES_RECORD, "input/")
    base_commit = records.load_in(folder, COMMIT_RECORD, "input/")
    base_apply = records.load_in(folder, FEAST_APPLY, "input/")
    base_report = records.load(report_path, "input/report")
    commit_set = mapping(base_commit.get("snapshot_set"))
    base_pub = mapping(base_apply.get("publication"))
    committed_at = utc_timestamp(base_pub.get("committed_at"))
    commit_ok = (
        (base_commit.get("run_id"), base_commit.get("state")) == (source, "committed")
        and bool(commit_set)
        and all(count(value) and value > 0 for value in commit_set.values())
    )
    snapshot_ok = (
        (base_snapshot.get("run_id"), base_snapshot.get("mode"), base_snapshot.get("namespace")) == (source, "real", namespace)
        and base_snapshot.get("feature_set", BASE_SET) == BASE_SET
        and "base_run" not in base_snapshot
        and same_json(base_snapshot.get("snapshot_set"), commit_set)
    )
    pinned_match = commit_ok and snapshot_ok and matrices <= set(commit_set) and same_json(snapshots, {name: commit_set[name] for name in matrices})
    apply_ok = (
        (base_apply.get("step"), base_apply.get("run_id"), base_apply.get("mode"), base_apply.get("namespace")) == ("apply", source, "real", namespace)
        and not SET_APPLY_FIELDS & set(base_apply)
        and base_pub.get("run_id") == source
        and same_count(base_pub.get("tables"), len(commit_set))
        and base_pub.get("snapshot_set_sha256") == snapshot_set_digest(commit_set)
        and committed_at is not None
    )
    row_ok = (
        commit_ok
        and snapshot_ok
        and apply_ok
        and isinstance(row_digest, str)
        and bool(SHA256.fullmatch(row_digest))
        and base_row_digest({"run_id": source, "committed_at": committed_at, "snapshot_set": commit_set, "base_run": None}) == row_digest
    )
    covered = (FEATURES_RECORD, COMMIT_RECORD, FEAST_APPLY)
    report_ok = (
        report_passed(base_report)
        and (base_report.get("layer"), base_report.get("run_id")) == ("features", source)
        and base_report.get("feature_set") == base_snapshot.get("feature_set")
        and all(mapping(base_report.get("file_sha256")).get(name) == records.sha256[f"input/{name}"] for name in covered)
    )
    checks = {
        "H3: the base pin is complete: its run, mode, namespace, base row digest and domain matrices": (
            pinned.get("run_id"),
            pinned.get("mode"),
            pinned.get("namespace"),
        )
        == (run, "real", namespace)
        and bool(STORED_RUN.fullmatch(str(source)))
        and isinstance(row_digest, str)
        and bool(SHA256.fullmatch(row_digest))
        and set(snapshots) == matrices
        and all(count(value) and value > 0 for value in snapshots.values()),
        "H3: the pin names the base run and its pinned domain matrix snapshots": pinned_match,
        "H3: the base pin row digest equals the base run's committed row": row_ok,
        "the base producer passed: its report passed and covers its records": report_ok,
    }
    return checks, commit_set


def snapshot_set_digest(snapshot_set: Mapping[str, Any]) -> str:
    """The digest that the Feast jobs record for a publication: ``publication_reads.Publication.snapshot_set_sha256``."""
    return hashlib.sha256(json.dumps(dict(sorted(snapshot_set.items())), separators=(",", ":")).encode()).hexdigest()


def hold_matches(records: Records, folder: Path, feature_set: str, run: str, base_run: str, set_hash: str) -> bool:
    """Whether ``online_hold.json`` matches this model set run's held online load."""
    hold = records.load_in(folder, ONLINE_HOLD)
    production = hold.get("production_set_schema_sha256")
    return (
        same_count(hold.get("schema"), 1)
        and (hold.get("feature_set"), hold.get("run_id"), hold.get("base_run"), hold.get("set_schema_sha256")) == (feature_set, run, base_run, set_hash)
        and isinstance(production, list)
        and bool(production)
        and all(item is None or (isinstance(item, str) and bool(SHA256.fullmatch(item))) for item in production)
        and any(item != set_hash for item in production)
    )


def features_checks(
    records: Records,
    run: str,
    namespace: str,
    folder: Path,
    snapshot_set: Mapping[str, Any],
    feature_set: str | None = None,
    base_run: str = "",
    base_snapshot_set: Mapping[str, Any] | None = None,
    schema: Mapping[str, Any] | None = None,
    schema_sha256: str = "",
) -> dict[str, bool]:
    """The features record equals the commit and names the run's shape, and Feast applied and handled the online state for that shape.

    Only a held load of a model set has a hold record. A later release adds its own record and leaves the hold and the materialize record as they are, so a
    record of another online state beside a hold is no run of the writers."""
    record, applied, loaded = (records.load_in(folder, name) for name in (FEATURES_RECORD, FEAST_APPLY, FEAST_LOAD))
    digest = snapshot_set_digest(snapshot_set)
    publication, load = mapping(applied.get("publication")), mapping(loaded.get("publication"))
    objects = mapping(applied.get("objects"))
    objects_ok = all(count(objects.get(kind)) and objects[kind] > 0 for kind in ("entity", "feature_view", "data_source"))
    record_ok = (record.get("run_id"), record.get("mode"), record.get("namespace")) == (run, "real", namespace) and same_json(
        record.get("snapshot_set"), snapshot_set
    )
    if feature_set is None:
        record_ok = record_ok and "feature_set" not in record and "base_run" not in record
        return {
            "the features record equals the commit": record_ok,
            "Feast applied this run's publication: its run, namespace, table count and snapshot set": (
                applied.get("step"),
                applied.get("run_id"),
                applied.get("mode"),
                applied.get("namespace"),
            )
            == ("apply", run, "real", namespace)
            and "feature_set" not in applied
            and publication.get("run_id") == run
            and same_count(publication.get("tables"), len(snapshot_set))
            and publication.get("snapshot_set_sha256") == digest
            and objects_ok,
            "Feast loaded this run's publication into the online store: its run, snapshot set and a positive entity count": (
                loaded.get("step"),
                loaded.get("run_id"),
                loaded.get("mode"),
            )
            == ("materialize", run, "real")
            and "feature_set" not in loaded
            and load.get("run_id") == run
            and load.get("snapshot_set_sha256") == digest
            and count(loaded.get("entities"))
            and loaded["entities"] > 0,
        }
    held = os.path.lexists(folder / ONLINE_HOLD)
    if feature_set == BASE_SET:
        record_ok = record_ok and record.get("feature_set") == BASE_SET and "base_run" not in record
        return {
            "the features record equals the commit": record_ok,
            "Feast applied this run's publication: its run, namespace, table count and snapshot set": (
                applied.get("step"),
                applied.get("run_id"),
                applied.get("mode"),
                applied.get("namespace"),
            )
            == ("apply", run, "real", namespace)
            and not SET_APPLY_FIELDS & set(applied)
            and applied.get("feature_schema_sha256") == schema_sha256
            and publication.get("run_id") == run
            and same_count(publication.get("tables"), len(snapshot_set))
            and publication.get("snapshot_set_sha256") == digest
            and objects_ok,
            "Feast recorded no online load for the base run (online: none)": (
                loaded.get("step"),
                loaded.get("run_id"),
                loaded.get("mode"),
                loaded.get("feature_set"),
                loaded.get("online"),
                loaded.get("base_run"),
                loaded.get("feature_schema_sha256"),
                loaded.get("set_schema_sha256"),
            )
            == ("materialize", run, "real", BASE_SET, "none", "", schema_sha256, "")
            and "load_id" not in loaded
            and not held,
        }
    if schema is None:
        raise AcceptanceError("the feature schema of the run's revision has an unexpected shape")
    record_ok = record_ok and record.get("feature_set") == feature_set and bool(base_run) and record.get("base_run") == base_run
    base_pub = mapping(applied.get("base_publication"))
    base_snapshots = base_snapshot_set or {}
    set_hash = set_schema_sha256(schema, feature_set)
    apply_ok = (
        (
            applied.get("step"),
            applied.get("run_id"),
            applied.get("mode"),
            applied.get("namespace"),
            applied.get("feature_set"),
            applied.get("base_run"),
        )
        == ("apply", run, "real", namespace, feature_set, base_run)
        and bool(base_run)
        and bool(base_snapshots)
        and publication.get("run_id") == run
        and same_count(publication.get("tables"), len(snapshot_set))
        and publication.get("snapshot_set_sha256") == digest
        and base_pub.get("run_id") == base_run
        and same_count(base_pub.get("tables"), len(base_snapshots))
        and base_pub.get("snapshot_set_sha256") == snapshot_set_digest(base_snapshots)
        and applied.get("feature_schema_sha256") == schema_sha256
        and applied.get("set_schema_sha256") == set_hash
        and objects_ok
    )
    load_header_ok = (
        loaded.get("step"),
        loaded.get("run_id"),
        loaded.get("mode"),
        loaded.get("feature_set"),
        loaded.get("base_run"),
        loaded.get("feature_schema_sha256"),
        loaded.get("set_schema_sha256"),
    ) == ("materialize", run, "real", feature_set, base_run, schema_sha256, set_hash) and bool(base_run)
    action = loaded.get("online")
    if not schema["model_sets"][feature_set]["online"]:
        load_state_ok = action == "offline" and "load_id" not in loaded and not held
    elif action == "load":
        load_state_ok = isinstance(loaded.get("load_id"), str) and bool(LOAD_ID.fullmatch(loaded["load_id"])) and not held
    elif action == "hold":
        load_state_ok = "load_id" not in loaded and held and hold_matches(records, folder, feature_set, run, base_run, set_hash)
    else:
        load_state_ok = False
    return {
        "the features record equals the commit": record_ok,
        "Feast applied this model set's publication: its set, base run and both publications": apply_ok,
        "Feast recorded the model set's online state (offline, load or held with its record)": load_header_ok and load_state_ok,
    }


def carried(records: Records, layer: str, folder: Path) -> bool:
    """Whether the uploaded records are of a carried silver run: its ``silver_carry.json`` says so. Any other run is held to the built checks."""
    if layer != "silver" or not os.path.lexists(folder / CARRY_RECORD):
        return False
    return records.load_in(folder, CARRY_RECORD).get("shape") == silver_carry.CARRIED


def carried_checks(
    records: Records, run: str, folder: Path, staged: str, identity: Mapping[str, Any], tables: set[str], namespace: str, read: Reader
) -> tuple[dict[str, bool], dict[str, dict[str, Any]], dict[str, Any]]:
    """The acceptance of a carried silver run: it holds only the paths a carried run writes, its inputs are the run's own, it committed the carried set of
    exactly the frozen contract's tables after a backup that follows its carry record, and its silver record names that set with its five keys."""
    revision = str(identity.get("git_revision"))
    record, backup, commit = (records.load_in(folder, name) for name in CARRY_EVIDENCE_FILES[1:])
    produced = records.load_in(folder, "silver_snapshot.json")
    pins = read_bytes(folder_file(folder, PIN_FILE["silver"]))
    records.sha256[PIN_FILE["silver"]] = hashlib.sha256(pins).hexdigest()
    sha = records.sha256
    try:
        parsed, inputs = silver_carry.parse_record(json.dumps(record).encode())
        own = inputs == silver_carry.Inputs(revision, str(identity.get("source_sha256")), silver_carry.pins_digest(pins), "real", namespace)
        carried_set = silver_carry.checked_set(parsed.get("snapshot_set"), tables)
    except silver_carry.CarryError:
        own, carried_set = False, {}
    snapshot_set = mapping(commit.get("snapshot_set"))
    stray = silver_carry.stray_paths(folder)
    checks = {
        "the run records belong to this run and layer in real mode, with the staged code": (identity.get("run_id"), identity.get("layer"), identity.get("mode"))
        == (run, "silver", "real")
        and bool(SHA256.fullmatch(staged))
        and identity.get("code_sha256") == staged,
        "the carried run folder holds only the paths a carried run writes (silver_carry.CARRIED_PATHS)": not stray,
        "the carry record is this run's and its inputs are the run's own code, pins, mode and namespace": (record.get("run_id"), record.get("shape"))
        == (run, silver_carry.CARRIED)
        and own,
        "every table set equals the frozen publish contract": bool(tables) and set(carried_set) == set(snapshot_set) == tables,
        "the backup was read back after the carry record": backup.get("read_back") is True
        and backup.get("run_id") == run
        and backup.get("name") == f"catalog_backup_{run}.json"
        and bool(SHA256.fullmatch(str(backup.get("backup_sha256"))))
        and backup.get("carry_sha256") == sha[CARRY_RECORD],
        "publish_runs was written last: the commit record follows the backup and is committed": commit.get("state") == "committed"
        and commit.get("run_id") == run
        and commit.get("backup_sha256") == sha["publish/backup.json"],
        "the commit names the carried snapshot set": bool(carried_set) and same_json(snapshot_set, carried_set),
        "the silver record equals the commit": set(produced) == silver_carry.SNAPSHOT_KEYS
        and (produced.get("run_id"), produced.get("mode"), produced.get("namespace")) == (run, "real", namespace)
        and same_json(produced.get("snapshot_set"), snapshot_set),
        "H3: the pinned table set is the silver-declared bronze tables of the run's revision": set(json.loads(pins)) == bronze_tables(revision, read),
    }
    summary = {
        name: {"rows": None, "fingerprint": None, "snapshot_id": snapshot_set.get(name) if count(snapshot_set.get(name)) else None} for name in sorted(tables)
    }
    found = {"identity": dict(identity), "input_run": "", "namespace": namespace}
    return checks, summary, found | ({"refused_paths": silver_carry.refused_paths(stray)} if stray else {})


def evidence_checks(
    records: Records, layer: str, run: str, folder: Path, staged: str, arguments: argparse.Namespace
) -> tuple[dict[str, bool], dict[str, dict[str, Any]], dict[str, Any]]:
    """The acceptance rules of the layer driver on the uploaded run records, with the frozen publish contract as the reference for every set. A carried
    silver run is held to its own checks (``carried_checks``)."""
    identity = records.load_in(folder, "layer_run.json")
    revision = str(identity.get("git_revision"))
    if not REVISION.fullmatch(revision):
        raise AcceptanceError("the run records no code revision")
    read: Reader = arguments.frozen
    contract_tables, namespace = contract(layer, revision, read)
    if carried(records, layer, folder):
        return carried_checks(records, run, folder, staged, identity, contract_tables, namespace, read)
    schema = feature_schema(revision, read) if layer == "features" else None
    feature_set = feature_set_shape(identity, schema["model_sets"]) if schema is not None else None
    is_model_set = feature_set is not None and feature_set != BASE_SET
    tables = {schema["model_sets"][feature_set]["table"]} if is_model_set and schema is not None else contract_tables
    pin_name = BASE_PIN_FILE if is_model_set else PIN_FILE[layer]
    candidates, reconcile, backup, commit, manifest, consumer = (records.load_in(folder, name) for name in EVIDENCE_FILES[1:])
    pinned = records.load_in(folder, pin_name)
    sha = records.sha256
    cand, rec, man = (mapping(candidates.get("tables")), mapping(reconcile.get("tables")), mapping(manifest.get("tables")))
    snapshot_set = mapping(commit.get("snapshot_set"))
    wanted: dict[str, Any] = {name: mapping(cand.get(name)).get("candidate_snapshot_id") for name in tables}
    sealed = consumer.get("expected_sha256")
    summary: dict[str, dict[str, Any]] = {}
    rows_ok = fingerprints_ok = True
    for name in sorted(tables):
        entry, rows = mapping(rec.get(name)), mapping(rec.get(name)).get("rows")
        fingerprint = entry.get("fingerprint")
        valid = isinstance(fingerprint, str) and bool(FINGERPRINT.fullmatch(fingerprint))
        others = (entry.get("export_rows"), entry.get("manifest_rows"), mapping(man.get(name)).get("rows"), mapping(cand.get(name)).get("rows"))
        rows_ok = rows_ok and all(same_count(rows, other) for other in others)
        rows_ok = rows_ok and same_count(entry.get("candidate_snapshot_id"), wanted[name]) and entry.get("equal") is True
        fingerprints_ok = fingerprints_ok and valid and fingerprint == entry.get("export_fingerprint")
        summary[name] = {
            "rows": rows if count(rows) else None,
            "fingerprint": fingerprint if valid else None,
            "snapshot_id": snapshot_set.get(name) if count(snapshot_set.get(name)) else None,
        }
    sets = [set(cand), set(rec), set(man), set(snapshot_set)]
    checks = {
        "the run records belong to this run and layer in real mode, with the staged code": (
            identity.get("run_id"),
            identity.get("layer"),
            identity.get("mode"),
        )
        == (run, layer, "real")
        and bool(SHA256.fullmatch(staged))
        and identity.get("code_sha256") == staged,
        "every table set equals the frozen publish contract": all(item == tables for item in sets) and bool(tables),
        "the records name the layer's own namespace in real mode": (candidates.get("mode"), candidates.get("namespace")) == ("real", namespace),
        "the export is this run's: run, sealed identity, consumer result and manifest hashes agree": bool(SHA256.fullmatch(str(sealed)))
        and (manifest.get("run_id"), consumer.get("run_id"), candidates.get("run_id")) == (run, run, run)
        and sealed
        == consumer.get("in_container_sha256")
        == manifest.get("sealed_sha256")
        == manifest.get("in_container_sha256")
        == candidates.get("sealed_sha256")
        and consumer.get("exported") is True
        and consumer.get("manifest_sha256") == sha[EXPORT] == candidates.get("export_manifest_sha256"),
        "the candidates are complete and the reconcile record is a pass for them": candidates.get("complete") is True
        and reconcile.get("pass") is True
        and reconcile.get("run_id") == run
        and reconcile.get("candidates_sha256") == sha["publish/candidates.json"],
        "the row count of every table equals its candidate and its export": rows_ok,
        "the content fingerprint of every table is valid and equals its export": fingerprints_ok,
        "the backup was read back after the reconcile": backup.get("read_back") is True
        and backup.get("run_id") == run
        and backup.get("name") == f"catalog_backup_{run}.json"
        and bool(SHA256.fullmatch(str(backup.get("backup_sha256"))))
        and backup.get("reconcile_sha256") == sha["publish/reconcile.json"],
        "publish_runs was written last: the commit record follows the backup and is committed": commit.get("state") == "committed"
        and commit.get("run_id") == run
        and commit.get("backup_sha256") == sha["publish/backup.json"],
        "the commit names every candidate snapshot ID": same_json(snapshot_set, wanted) and all(count(value) and value > 0 for value in wanted.values()),
    }
    input_run = ""
    base_snapshot_set: dict[str, Any] | None = None
    if layer == "silver":
        record = records.load_in(folder, "silver_snapshot.json")
        checks["the silver record equals the commit"] = (record.get("run_id"), record.get("mode"), record.get("namespace")) == (
            run,
            "real",
            namespace,
        ) and same_json(record.get("snapshot_set"), snapshot_set)
        checks["the records name the layer's own namespace in real mode"] &= record.get("mode") == "real" and record.get("namespace") == namespace
        checks["H3: the pinned table set is the silver-declared bronze tables of the run's revision"] = set(pinned) == bronze_tables(revision, read) and all(
            pinned.values()
        )
    elif is_model_set and schema is not None:
        base_checks, base_snapshot_set = base_producer_checks(records, run, namespace, pinned, schema, arguments.input_evidence, arguments.input_report)
        checks |= base_checks
        input_run = str(pinned.get("source_run_id"))
    else:
        checks |= producer_checks(records, layer, run, revision, pinned, arguments.input_evidence, arguments.input_report, read)
        input_run = str(pinned.get("source_run_id"))
    if layer == "features":
        base_run, schema_sha256 = input_run if is_model_set else "", feature_schema_sha256(revision, read)
        checks |= features_checks(records, run, namespace, folder, snapshot_set, feature_set, base_run, base_snapshot_set, schema, schema_sha256)
    found: dict[str, Any] = {"identity": identity, "input_run": input_run, "namespace": namespace, "contract_tables": contract_tables}
    if layer == "features" and schema is not None:
        found["feature_set"] = feature_set
        found["job"] = job_name(layer, feature_set)
        found["sibling_jobs"] = frozenset(f"features_{name}" for name in schema["model_sets"] if name != feature_set) if is_model_set else frozenset()
    return checks, summary, found


def host_problems(status: Any) -> list[str]:
    """What is wrong with the host facts of the running host. The texts are fixed.

    The report runs on the host, so the host is on: the group's desired capacity is at most 1, the group holds its one instance and that instance is the only
    active container instance of the cluster. The host stop is proven by ``host_session stop`` (``host_off_verified``), not by this report."""
    keys = ("desired_capacity", "group_instances", "container_instances")
    if not isinstance(status, dict) or any(key not in status for key in keys):
        return ["the host status lacks its capacity facts"]
    desired, group, containers = (status[key] for key in keys)
    lists = (group, containers)
    if not all(isinstance(item, list) and all(isinstance(entry, str) and entry for entry in item) for item in lists):
        return ["the host status lists its instances in the wrong form"]
    problems = [] if type(desired) is int and 0 <= desired <= 1 else ["the group desired capacity is not at most 1"]
    problems += [] if len(group) == 1 else ["the group does not hold exactly its one host instance"]
    return [*problems, *([] if sorted(containers) == sorted(group) else ["the only active container instance is not the host itself"])]


def ignored(path: Path) -> bool:
    """Whether Git ignores the path: reports stay out of Git."""
    return run_command("git", ["check-ignore", "-q", str(path.resolve())], cwd=ROOT, timeout=30).returncode == 0


def write_json(path: Path, document: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("x", encoding="utf-8") as handle:
            handle.write(json.dumps(document, indent=2, sort_keys=True) + "\n")
    except FileExistsError:
        raise AcceptanceError("an output record exists: a record is written once") from None


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def staged_digest(records: Records, path: Path) -> str:
    """The text of the staged ``code.sha256``: one SHA-256 and an optional line end. Another text is no digest and fails the checks that name it."""
    raw = read_bytes(path)
    records.sha256["code_digest"] = hashlib.sha256(raw).hexdigest()
    return raw.decode("utf-8", "replace").strip()


def launch_checks(records: Records, layer: str, run: str, folder: Path, staged: str, task: Mapping[str, Any], input_run: str) -> dict[str, bool]:
    """The launch records of the run and job bind the run to the staged code digest, the input run and the described task."""
    claim = records.load(folder_file(folder, "claim.json"), "launch/claim.json")
    attempt = claim.get("attempt")
    attempt_folder = f"{attempt:02d}" if type(attempt) is int and 0 < attempt < 100 else "00"
    started, ended = (
        records.load(folder_file(folder, f"{attempt_folder}/{event}.json"), f"launch/{attempt_folder}/{event}.json") for event in ("started", "end")
    )
    bound = mapping(claim.get("bound"))
    named = all((item.get("run_id"), item.get("job")) == (run, layer) and same_count(item.get("attempt"), attempt) for item in (claim, started, ended))
    return {
        "the staged code digest is the run's: its run records, its launch claim and its task carry it": bool(SHA256.fullmatch(staged))
        and bound.get("code_digest") == staged,
        "the launch records are this run's one launch: the claim binds the input run, the started record names the described task and the end succeeded": named
        and claim.get("event") == "claim"
        and bound.get("input_run") == (input_run or "latest")
        and started.get("event") == "started"
        and started.get("task_arn") == task.get("taskArn")
        and ended.get("event") == "end"
        and ended.get("outcome") == "succeeded",
    }


def report(arguments: argparse.Namespace) -> dict[str, Any]:
    layer, run = arguments.layer, arguments.run
    records = Records()
    staged = staged_digest(records, arguments.code_digest)
    if getattr(arguments, "frozen", None) is None:
        archive = getattr(arguments, "code_archive", None) or arguments.code_digest.parent / "code.tar.gz"
        arguments = argparse.Namespace(**{**vars(arguments), "frozen": staged_contract(archive, staged, records).read})
    described = records.load(arguments.describe, "describe")
    evidence, summary, found = evidence_checks(records, layer, run, arguments.evidence, staged, arguments)
    tasks = described.get("tasks")
    task = tasks[0] if isinstance(tasks, list) and len(tasks) == 1 and isinstance(tasks[0], dict) else {}
    job = found.get("job", layer)
    checks = launch_checks(records, job, run, arguments.launch_records, staged, task, found["input_run"])
    checks |= {
        "the task is this run's: its definition, its overrides and the staged code digest": task_is_this_runs(
            layer, run, task, staged, str(found["identity"].get("code_run")), found["input_run"], found.get("feature_set")
        ),
        "every container of the task exited 0 and the task stopped": not task_problems(layer, described),
    }
    checks |= evidence
    folders = model_set_folders(layer, found["identity"], found.get("contract_tables", summary))
    listed, out_of_scope, other_runs = listing_checks(
        layer,
        run,
        found["namespace"],
        records,
        arguments,
        found["identity"].get("input_listing"),
        folders,
        job=job,
        sibling_jobs=found.get("sibling_jobs", frozenset()),
    )
    checks |= listed
    running = records.load(arguments.running_tasks, "running_tasks")
    checks["no task of the job is left running"] = running.get("taskArns") == []
    checks["the host runs alone: its group desired capacity is at most 1 and its one instance is the only active container instance"] = not host_problems(
        records.load(arguments.host_status, "host_status")
    )
    return {
        "schema": 1,
        "layer": layer,
        "run_id": run,
        "created_at": now(),
        "passed": all(checks.values()),
        "checks": checks,
        "tables": summary,
        "out_of_scope": out_of_scope,
        "other_runs_writes": other_runs,
        "file_sha256": dict(sorted(records.sha256.items())),
        "limits": "Staged records and read-only AWS results only. The report does not prove the catalog state it did not read.",
        **({"feature_set": found["feature_set"]} if "feature_set" in found else {}),
        **({"refused_paths": found["refused_paths"]} if "refused_paths" in found else {}),
    }


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else "")
    steps = cli.add_subparsers(dest="step", required=True)
    for name in ("task", "report"):
        step = steps.add_parser(name)
        step.add_argument("--layer", action="append", required=True, choices=LAYERS, help="one layer; a second one is refused")
        if name != "task":
            step.add_argument("--run", required=True)
    steps.choices["task"].add_argument("--describe", required=True, type=Path)
    for flag in ("code-digest", "describe", "evidence", "launch-records", "before", "after", "running-tasks", "host-status", "out"):
        steps.choices["report"].add_argument(f"--{flag}", required=True, type=Path)
    steps.choices["report"].add_argument("--code-archive", type=Path, help="the staged code.tar.gz of the run; default: code.tar.gz beside --code-digest")
    steps.choices["report"].add_argument("--input-evidence", type=Path)
    steps.choices["report"].add_argument("--input-report", type=Path)
    return cli


def main(argv: Sequence[str] | None = None) -> int:
    cli = parser()
    arguments = cli.parse_args(argv)
    if len(arguments.layer) != 1:  # Checked here: the Airflow containers import this module and hold no scripts/command_flags.py.
        cli.error("argument --layer: given more than once")
    arguments.layer = arguments.layer[0]
    result: dict[str, Any]
    try:
        if arguments.step == "task":
            result = {"problems": task_problems(arguments.layer, read_json(arguments.describe))}
            result["passed"] = not result["problems"]
        else:
            if not ignored(arguments.out):
                raise AcceptanceError("the report path must be ignored by Git: reports stay local")
            result = report(arguments)
            write_json(arguments.out, result)
    except AcceptanceError as error:
        sys.stderr.write(f"layer acceptance {arguments.step}: {error}\n")
        return 1
    except (AttributeError, KeyError, TypeError, ValueError):
        sys.stderr.write(f"layer acceptance {arguments.step}: an input has an unexpected shape\n")
        return 1
    sys.stdout.write(json.dumps(result, indent=2, sort_keys=True) + "\n")
    if "refused_paths" in result:  # a carried folder that holds a stray path names it, as the driver and the carry step do
        sys.stderr.write(f"layer acceptance {arguments.step}: {result['refused_paths']}\n")
    return 0 if result.get("passed", True) else 1


if __name__ == "__main__":
    sys.exit(main())
