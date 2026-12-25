"""Upload step of the Postgres backup service: send each finished dump set to S3 once, then write the completion marker last.

It is the command of the ``postgres_backup_upload`` container (training image, ``python -I -c``). The dump step (``pg_backup_dump.sh``) leaves
``<run>.ready`` folders in BACKUP_DIR, each with one ``<database>.dump`` and a ``manifest.tsv`` of ``database<TAB>tables<TAB>bytes``. This step checks
every dump again (the custom-format header, the size in the manifest and at least one table), uploads it to ``pg_backups/<database>/<run>.dump`` with
``IfNoneMatch="*"`` so a key is created once and never replaced, and only then writes ``pg_backups/complete/<run>.json`` the same way. A restore reads
only sets that have a marker, so a set that stopped half way is never used. The role may not read, so a try can never tell whose object holds a key: an
earlier try's (its answer may be lost, or the process may have ended) or another set's. No try asks. Every try after the first one adds its number to the
run ID (``<run>-2``, ``<run>-3``) and sends the whole set under new keys, so a marker names only objects that its own try wrote. A restore sorts these IDs
beside ``<run>`` and before every later set, so a late try of an older set never becomes the restore point over a later dump.
A set whose manifest does not list exactly the databases of PG_DATABASES is refused before anything is uploaded, so a marker never stands for a set that
omits a database. The marker records that membership (``members``), so the restore can tell a set that was whole when it was written from one that is
not, after a database is enabled later. A set whose third try did not end well, crashes included, is set aside as ``<run>.failed``. A dump that is empty
or truncated is set aside at once as ``<run>.refused`` and nothing of it is uploaded. Every set has a deadline and every S3 call has timeouts.
With PG_BACKUP_ONCE=1 (the final backup one-shot) it uploads only the set that the dump step of the same task has just written, named by ``last_result.json``,
and its exit code is that of this one set: an older set that stays in the folder is the service's to upload and neither changes the exit code nor is read.
The pointer must carry the task ID that the launch passed in PG_BACKUP_TASK_ID to both containers, so a pointer left by an earlier dump is refused.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PREFIX = "pg_backups"
RUN = re.compile(r"[0-9]{8}T[0-9]{6}Z")
TASK_ID = re.compile(r"[0-9a-f]{32}")
DATABASE = re.compile(r"[a-z][a-z0-9_]{0,62}")
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
MAGIC = b"PGDMP"
MAX_BYTES = 4 * 1024**3
RUN_SECONDS = 1800
POLL_SECONDS = 60
ATTEMPTS = 3
EXISTS = ("PreconditionFailed", "412")
ERROR_CODE = re.compile(r"[A-Za-z0-9]+")


DATA_KEY = re.compile(r"arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def key_arguments() -> dict[str, Any]:
    """The arguments that make a put name the data key (``DATA_KEY_ARN``), as ``scripts/data_key.py`` builds them. This file is the container command and
    imports nothing from the repository, so it keeps its own copy, and ``tests/test_data_key_writes.py`` holds the two equal. With no key the write is refused.
    """
    key = os.environ.get("DATA_KEY_ARN", "")
    if not DATA_KEY.fullmatch(key):
        raise Refused("DATA_KEY_ARN is not set to the ARN of the data key: the write is refused")
    return {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": key, "BucketKeyEnabled": True}


class Refused(Exception):
    """The set can never be uploaded: a dump is empty, truncated or not a dump."""


class Failed(Exception):
    """The upload failed and a later try may succeed."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def read_manifest(folder: Path) -> dict[str, tuple[int, int]]:
    """The tables and bytes of each database of a set, from ``manifest.tsv``."""
    try:
        lines = (folder / "manifest.tsv").read_text(encoding="utf-8").splitlines()
        found = {}
        for line in lines:
            name, tables, size = line.split("\t")
            if not DATABASE.fullmatch(name):
                raise ValueError(name)
            found[name] = (int(tables), int(size))
    except (OSError, ValueError):
        raise Refused("the manifest is missing or unreadable") from None
    if not found:
        raise Refused("the manifest lists no database")
    return found


def check_dump(folder: Path, name: str, tables: int, size: int) -> None:
    """Refuse a dump that is empty, truncated or not a custom-format dump."""
    path = folder / f"{name}.dump"
    try:
        actual = path.stat().st_size
        with path.open("rb") as source:
            header = source.read(len(MAGIC))
    except OSError:
        raise Refused(f"database {name}: the dump file is missing") from None
    if header != MAGIC:
        raise Refused(f"database {name}: the file is not a dump")
    if tables < 1:
        raise Refused(f"database {name}: the dump is empty (no table)")
    if actual != size or actual < len(MAGIC) + 2:
        raise Refused(f"database {name}: the dump is truncated ({actual} bytes, manifest {size})")
    if actual > MAX_BYTES:
        raise Refused(f"database {name}: the dump is larger than {MAX_BYTES} bytes")


def put_once(client: Any, bucket: str, key: str, path: Path, digest: str) -> None:
    """Create ``key`` from ``path``. Every other outcome than the service's own yes fails the try, a key that exists too: the role may not read it, and a
    repeat inside the SDK can meet the object of its own first request."""
    from botocore.exceptions import ClientError

    try:
        source = path.open("rb")
    except OSError as error:
        raise Failed(f"upload of {key} failed ({type(error).__name__})") from None
    try:
        with source as body:
            reply = client.put_object(
                Bucket=bucket, Key=key, Body=body, IfNoneMatch="*", ChecksumAlgorithm="SHA256", Metadata={"sha256": digest}, **key_arguments()
            )
    except ClientError as error:
        found = error.response.get("Error", {}).get("Code")
        code = found if isinstance(found, str) and ERROR_CODE.fullmatch(found) else type(error).__name__
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 400)
        if type(status) is not int or not 300 <= status < 500:  # only such an answer shows that nothing was stored
            raise Failed(f"upload of {key} is unconfirmed ({code})") from None
        raise Failed(f"the key {key} already exists" if code in EXISTS else f"upload of {key} failed ({code})") from None
    except Refused:
        raise
    except Exception as error:
        raise Failed(f"upload of {key} is unconfirmed ({type(error).__name__})") from None
    if not isinstance(reply, dict):
        raise Failed(f"upload of {key} is unconfirmed (the answer is not a mapping)")


def upload_set(folder: Path, run: str, bucket: str, client: Any, clock: Callable[[], float], expected: tuple[str, ...]) -> str:
    """Check and upload one ready set as ``run``, then write its marker; returns the run ID. The manifest must list exactly the ``expected`` databases."""
    deadline = clock() + RUN_SECONDS
    manifest = read_manifest(folder)
    if set(manifest) != set(expected):
        raise Refused(f"the manifest lists {sorted(manifest)}, not the expected databases {sorted(expected)}")
    for name, (tables, size) in manifest.items():
        check_dump(folder, name, tables, size)
    entries = {}
    for name, (tables, size) in manifest.items():
        if clock() > deadline:
            raise Failed(f"the deadline of {RUN_SECONDS} seconds passed before database {name}")
        key = f"{PREFIX}/{name}/{run}.dump"
        digest = sha256_of(folder / f"{name}.dump")
        put_once(client, bucket, key, folder / f"{name}.dump", digest)
        entries[name] = {"key": key, "bytes": size, "sha256": digest, "tables": tables}
    if clock() > deadline:
        raise Failed(f"the deadline of {RUN_SECONDS} seconds passed before the marker")
    marker = folder / "marker.json"
    marker.write_text(
        json.dumps(
            {"schema": 1, "run": run, "uploaded_utc": datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"), "members": sorted(expected), "databases": entries},
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    put_once(client, bucket, f"{PREFIX}/complete/{run}.json", marker, sha256_of(marker))
    return run


def note(backups: Path, result: str, run: str, reason: str = "") -> None:
    text = json.dumps({"result": result, "run": run, "reason": reason, "at_utc": datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")}, sort_keys=True)
    (backups / "upload_result.json").write_text(text + "\n", encoding="utf-8")
    sys.stdout.write(f"pg_backup_upload: {result} {run} {reason}".rstrip() + "\n")


def next_try(folder: Path) -> int:
    """The number of the next try of a set. It is kept in ``tries`` before the first request, so a try whose process ended counts too, and the file is
    replaced as a whole, so no crash starts the count again. A set that the version before this one had started (``attempts``, ``uploaded.tsv``,
    ``marker.json``) has no try left, because its folder does not show every try."""
    path, partial = folder / "tries", folder / "tries.partial"
    if path.exists():
        count = int(path.read_text(encoding="utf-8")) + 1
    else:
        count = ATTEMPTS + 1 if any((folder / name).exists() for name in ("attempts", "uploaded.tsv", "marker.json")) else 1
    partial.write_text(f"{count}\n", encoding="utf-8")
    partial.replace(path)
    return count


def dumped_run(backups: Path, task: str) -> str:
    """The run ID of the set that the dump step of task ``task`` has just written, from its ``last_result.json``; raises Refused when the step did not leave
    a dumped set, or when the pointer names another task (an earlier dump's pointer that this task's dump did not replace)."""
    if not TASK_ID.fullmatch(task):
        raise Refused("PG_BACKUP_TASK_ID is not set or has another form, so the pointer of this dump cannot be told from an older one")
    try:
        document = json.loads((backups / "last_result.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise Refused("last_result.json is missing or unreadable, so the set of this dump is not known") from None
    if not isinstance(document, dict) or document.get("task") != task:
        raise Refused("last_result.json belongs to another task, so this dump left no pointer")
    found = document.get("run") if document.get("result") == "dumped" else None
    if not isinstance(found, str) or not RUN.fullmatch(found):
        raise Refused("last_result.json does not name a dumped set")
    return found


def run(backups: Path, bucket: str, client: Any, expected: tuple[str, ...], clock: Callable[[], float] = time.monotonic, only: str | None = None) -> int:
    """Upload every ready set, oldest first, once; returns 1 when any set failed or was refused. With ``only`` it takes just the set of that run ID and
    returns 1 when that set is not there."""
    status = 0
    for done in sorted(backups.glob("*.uploaded")):  # a set whose removal stopped half way
        shutil.rmtree(done)
    folders = sorted(item for item in backups.glob("*.ready") if item.is_dir() and RUN.fullmatch(item.name.removesuffix(".ready")))
    if only is not None:
        folders = [item for item in folders if item.name == f"{only}.ready"]
        if not folders:
            note(backups, "failed", only, "the set of this dump is not in the backup folder")
            return 1
    for folder in folders:
        name, count = folder.name.removesuffix(".ready"), next_try(folder)
        try:
            if count > ATTEMPTS:
                raise Failed(f"none of the {ATTEMPTS} tries is left")
            note(backups, "uploaded", upload_set(folder, name if count == 1 else f"{name}-{count}", bucket, client, clock, expected))
            shutil.rmtree(folder.rename(backups / f"{name}.uploaded"))
        except Refused as refusal:
            status = 1
            folder.rename(backups / f"{name}.refused")
            note(backups, "refused", name, str(refusal))
        except Failed as failure:
            status = 1
            if count >= ATTEMPTS:
                folder.rename(backups / f"{name}.failed")
            note(backups, "failed", name, str(failure))
    return status


def main() -> int:
    """Upload ready sets in a loop, or once when PG_BACKUP_ONCE is 1."""
    import boto3
    from botocore.config import Config

    bucket = os.environ.get("DATA_BUCKET_NAME", "")
    if not BUCKET.fullmatch(bucket):
        sys.stderr.write("pg_backup_upload refused: DATA_BUCKET_NAME is not set or has another form\n")
        return 1
    try:
        key_arguments()
    except Refused as refusal:
        sys.stderr.write(f"pg_backup_upload refused: {refusal}\n")
        return 1
    expected = tuple(os.environ.get("PG_DATABASES", "").split())
    if not expected or not all(DATABASE.fullmatch(name) for name in expected):
        sys.stderr.write("pg_backup_upload refused: PG_DATABASES is not set or names a database in another form\n")
        return 1
    backups = Path(os.environ.get("BACKUP_DIR", "/backup"))
    client = boto3.client("s3", config=Config(connect_timeout=10, read_timeout=120, retries={"max_attempts": 3, "mode": "standard"}))
    while True:
        if os.environ.get("PG_BACKUP_ONCE") == "1":
            try:
                only = dumped_run(backups, os.environ.get("PG_BACKUP_TASK_ID", ""))
            except Refused as refusal:
                sys.stderr.write(f"pg_backup_upload refused: {refusal}\n")
                return 1
            return run(backups, bucket, client, expected, only=only)
        run(backups, bucket, client, expected)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    sys.exit(main())
