"""Stand-ins for the Postgres backup and restore cases: an S3 client with write-once keys and fake ``pg_dump``, ``pg_restore`` and ``psql`` programs.

The fake programs are small Python files that read and write one JSON "server" file. They answer only the statements the reviewed scripts in
``infra/services/scripts`` send, so a changed statement fails a case by name. A dump of the fake server is the five bytes ``PGDMP`` followed by JSON.
"""

from __future__ import annotations

import io
import json
import os
import stat
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError, ReadTimeoutError

BUCKET = "example-project-data-dev"
# The task definition names the data key beside the bucket. This one is synthetic: no account and no key has these numbers.
STAND_IN_DATA_KEY = "arn:aws:kms:us-west-2:" + "1" * 12 + ":key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
MAGIC = b"PGDMP"

PG_DUMP = """#!/usr/bin/env python3
import json, os, sys, time
state = json.load(open(os.environ["FAKE_SERVER"]))
args = sys.argv[1:]
database = next(a.split("=", 1)[1] for a in args if a.startswith("--dbname="))
target = next(a.split("=", 1)[1] for a in args if a.startswith("--file="))
if "--format=custom" not in args:
    sys.exit("pg_dump: the fake serves only the custom format")
if os.environ.get("FAKE_DUMP_SLEEP"):
    time.sleep(float(os.environ["FAKE_DUMP_SLEEP"]))
if database in os.environ.get("FAKE_FAIL_DUMP", "").split():
    sys.exit(f'pg_dump: error: connection to database "{database}" failed')
if database not in state["databases"]:
    sys.exit(f'pg_dump: error: database "{database}" does not exist')
held = state["databases"][database]
body = json.dumps({key: held[key] for key in ("tables", "public_tables") if key in held}).encode()
if database in os.environ.get("FAKE_TRUNCATE_DUMP", "").split():
    body = body[: len(body) // 2]
open(target, "wb").write(b"PGDMP" + body)
manifest = os.path.join(os.path.dirname(target), "manifest.tsv")
if database in os.environ.get("FAKE_BLOCK_MANIFEST", "").split():
    os.makedirs(manifest, exist_ok=True)
elif os.path.isdir(manifest):
    os.rmdir(manifest)
"""

PG_RESTORE = """#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
path = args[-1]
raw = open(path, "rb").read()
def archive():
    if not raw.startswith(b"PGDMP"):
        sys.exit("pg_restore: error: input file does not appear to be a valid archive")
    try:
        return json.loads(raw[5:])
    except ValueError:
        sys.exit("pg_restore: error: unexpected end of file")
if "--list" in args:
    held = archive()
    own = "polaris_schema" if os.path.basename(path) == "polaris.dump" else "public"
    for index, schema in enumerate([own] * held["tables"] + ["public"] * held.get("public_tables", 0)):
        print(f"{200 + index}; 1259 {16400 + index} TABLE {schema} t{index} owner")
        print(f"{300 + index}; 0 {16400 + index} TABLE DATA {schema} t{index} owner")
    print("; Archive created at fake")
    sys.exit(0)
if any(a.startswith("--file=") for a in args):
    archive()
    sys.exit(0)
database = next(a.split("=", 1)[1] for a in args if a.startswith("--dbname="))
for flag in ("--single-transaction", "--exit-on-error", "--no-password"):
    if flag not in args:
        sys.exit(f"pg_restore: the fake needs {flag}")
state = json.load(open(os.environ["FAKE_SERVER"]))
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(f"pg_restore {database}\\n")
if database.removesuffix("__restore") in os.environ.get("FAKE_FAIL_RESTORE", "").split():
    sys.exit(f'pg_restore: error: could not execute query in "{database}"')
if database not in state["databases"]:
    sys.exit(f'pg_restore: error: database "{database}" does not exist')
held = archive()
count = held["tables"]
if database.removesuffix("__restore") in os.environ.get("FAKE_SHORT_RESTORE", "").split():
    count -= 1
state["databases"][database].update(held, tables=count)
json.dump(state, open(os.environ["FAKE_SERVER"], "w"))
"""

PSQL = """#!/usr/bin/env python3
import json, os, re, signal, sys, uuid
args = sys.argv[1:]
state = json.load(open(os.environ["FAKE_SERVER"]))
faults = state.get("faults", {})
log = open(os.environ["FAKE_LOG"], "a")
def save():
    json.dump(state, open(os.environ["FAKE_SERVER"], "w"))
database = os.environ.get("PGDATABASE", "polaris")
statement = None
index = 0
while index < len(args):
    if args[index] == "-d":
        database = args[index + 1]
        index += 1
    elif args[index] == "-c":
        statement = args[index + 1]
        index += 1
    index += 1
if statement is None:
    script = sys.stdin.read()
    if "\\\\getenv" in script and "PASSWORD" in script:
        log.write("psql roles\\n")
        if "roles_exit" in faults:
            sys.stderr.write(faults["roles_text"] + "\\n")
            sys.exit(faults["roles_exit"])
        open(os.environ["FAKE_LOG"] + ".roles", "w").write(script)
        for role in re.findall(r"CREATE ROLE (\\w+) LOGIN", script):
            if role not in state["roles"]:
                state["roles"].append(role)
        save()
        sys.exit(0)
    if "\\\\" in script or len(script.strip().splitlines()) != 1:
        sys.exit("psql: the fake read an unknown script")
    statement = script.strip()
log.write(f"psql {database}: {' '.join(statement.split())}\\n")
if faults.get("cut_off_at") and faults["cut_off_at"] in statement:
    os.kill(os.getppid(), signal.SIGKILL)
    sys.exit("psql: the task was stopped")
def name_of(text, pattern):
    return re.search(pattern, text).group(1)
if statement.startswith("SELECT 1 FROM pg_database"):
    print(1 if name_of(statement, r"datname = '([^']+)'") in state["databases"] else "")
elif statement.startswith("SELECT count(*) FROM pg_database"):
    print(int(name_of(statement, r"datname = '([^']+)'") in state["databases"]))
elif statement.startswith("SELECT count(*) FROM pg_stat_activity") and "application_name = 'pg_restore'" in statement:
    print(faults.get("restore_sessions", 0))
elif statement.startswith("REVOKE ALL ON DATABASE postgres FROM PUBLIC"):
    if database != "postgres" or faults.get("fail_revoke"):
        sys.exit("psql: error: permission denied")
    state["databases"]["postgres"]["closed"] = True
    save()
elif statement.lstrip().startswith("BEGIN;") and "OWNER TO polaris_service" in statement:
    if database != "polaris" or not statement.rstrip().endswith("COMMIT;"):
        sys.exit("psql: error: the owner change is not one transaction on polaris")
    if "polaris_service" not in state["roles"]:
        sys.exit('psql: error: role "polaris_service" does not exist')
    if faults.get("fail_owner"):
        sys.exit("psql: error: canceling statement due to lock timeout")
    state["databases"]["polaris"]["owner"] = "polaris_service"
    save()
elif "relowner" in statement:
    print(faults.get("other_owners", 0) if state["databases"]["polaris"].get("owner") == "polaris_service" else 99)
elif "rolsuper" in statement:
    print(faults.get("limited", "t") if state["databases"]["postgres"].get("closed") else "f")
elif "FROM pg_class" in statement:
    if "unreadable_after" in faults and faults["unreadable_after"] in open(os.environ["FAKE_LOG"]).read():
        sys.exit(f'psql: error: connection to database "{database}" failed')
    if database not in state["databases"]:
        sys.exit(f'psql: error: database "{database}" does not exist')
    held = state["databases"][database]
    others = 0 if "n.nspname = 'polaris_schema'" in statement else held.get("public_tables", 0) + held.get("other", 0)
    print(held["tables"] + others)
elif statement.startswith("DROP DATABASE IF EXISTS"):
    state["databases"].pop(name_of(statement, r'"([^"]+)"'), None)
    save()
elif statement.startswith("CREATE DATABASE"):
    new = name_of(statement, r'CREATE DATABASE "([^"]+)"')
    if new in state["databases"]:
        sys.exit(f'psql: error: database "{new}" already exists')
    state["databases"][new] = {"tables": 0}
    save()
elif statement.startswith("ALTER DATABASE"):
    old, new = re.findall(r'"([^"]+)"', statement)
    if new == faults.get("fail_rename"):
        sys.exit(f'psql: error: database "{old}" is being accessed by other users')
    if new in state["databases"] or old not in state["databases"]:
        sys.exit("psql: error: cannot rename")
    state["databases"][new] = state["databases"].pop(old)
    save()
elif "catalog_recovery_owed" in statement:
    if database != "postgres" or ("postgres" in os.environ.get("FAKE_FAIL_RESTORE", "").split() and not statement.startswith("SELECT to_regclass")):
        sys.exit(f'psql: error: the owed recovery cannot be kept in "{database}"')
    server = state["databases"]["postgres"]
    if statement.startswith("SELECT to_regclass("):
        print("catalog_recovery_owed" if "owed" in server else "")
    elif "owed" not in server and not statement.startswith("CREATE TABLE IF NOT EXISTS"):
        sys.exit('psql: error: relation "catalog_recovery_owed" does not exist')
    elif statement.startswith("CREATE TABLE IF NOT EXISTS"):
        server.setdefault("owed", None)
    elif statement.startswith("INSERT INTO") and "gen_random_uuid()" in statement and "ON CONFLICT (only_row) DO UPDATE SET id = excluded.id" in statement:
        server["owed"] = str(uuid.uuid4())
    elif re.fullmatch(r"UPDATE public.catalog_recovery_owed SET id = '[0-9a-f-]{36}'", statement):
        server["owed"] = statement.split("'")[1]
    elif statement == "DELETE FROM public.catalog_recovery_owed":
        server["owed"] = None
    elif statement == "SELECT id FROM public.catalog_recovery_owed":
        print(server["owed"] or "")
    else:
        sys.exit(f"psql: the fake does not know: {statement}")
    save()
elif statement.startswith("DROP SCHEMA IF EXISTS"):
    pass
else:
    sys.exit(f"psql: the fake does not know: {statement}")
"""


PG_ISREADY = """#!/bin/sh
echo "pg_isready $PGHOST $PGUSER $3" >> "$FAKE_LOG"
[ -z "${FAKE_NOT_READY:-}" ]
"""


# The entry point of the postgres image: it logs the process ID of its parent and each argument on a line of its own.
ENTRY_POINT = """#!/bin/sh
echo "entry point of $PPID" >> "$FAKE_LOG"
printf 'argument %s\\n' "$@" >> "$FAKE_LOG"
"""


class TrackedBody:
    """A response body that records the size of every read, so a case can prove that a dump is read in bounded chunks."""

    def __init__(self, data: bytes, reads: list[int | None]) -> None:
        self.stream, self.reads = io.BytesIO(data), reads

    def read(self, size: int | None = None) -> bytes:
        self.reads.append(size)
        return self.stream.read() if size is None or size < 0 else self.stream.read(size)


class StandInS3:
    """An S3 client with the calls of the backup scripts: a key may be created once under ``IfNoneMatch="*"``, and a call can be made to fail."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.metadata: dict[str, dict[str, str]] = {}
        self.puts: list[dict[str, Any]] = []
        self.gets: list[str] = []
        self.reads: list[int | None] = []
        self.heads = 0
        self.fail_put_after: int | None = None
        self.put_error: Exception | None = None
        self.lost_replies: set[str] = set()  # keys whose next create is stored while its answer is lost
        self.crash_after = ""  # the key whose create is stored and followed by the end of the process
        self.fail_get = False
        self.fail_list = False

    @staticmethod
    def error(code: str, operation: str) -> ClientError:
        return ClientError({"Error": {"Code": code, "Message": "stand-in"}}, operation)

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        if self.put_error is not None:
            raise self.put_error
        if self.fail_put_after is not None and len(self.puts) >= self.fail_put_after:
            raise ConnectionError("stand-in connection lost")
        key, body = arguments["Key"], arguments["Body"]
        data = body.read() if hasattr(body, "read") else bytes(body)
        self.puts.append({"key": key, "if_none_match": arguments.get("IfNoneMatch"), "bucket": arguments["Bucket"], "key_id": arguments.get("SSEKMSKeyId")})
        if arguments.get("IfNoneMatch") == "*" and key in self.objects:
            raise self.error("PreconditionFailed", "PutObject")
        self.objects[key] = data
        self.metadata[key] = dict(arguments.get("Metadata", {}))
        if key in self.lost_replies:
            self.lost_replies.remove(key)
            raise ReadTimeoutError(endpoint_url="stand-in")
        if key == self.crash_after:
            raise SystemExit("stand-in end of the process")
        return {}

    def head_object(self, **arguments: Any) -> dict[str, Any]:
        self.heads += 1
        key = arguments["Key"]
        if key not in self.objects:
            raise self.error("404", "HeadObject")
        return {"ContentLength": len(self.objects[key]), "Metadata": self.metadata[key]}

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        key = arguments["Key"]
        self.gets.append(key)
        if self.fail_get:
            raise ConnectionError("stand-in connection lost")
        if key not in self.objects:
            raise self.error("NoSuchKey", "GetObject")
        return {"Body": TrackedBody(self.objects[key], self.reads), "ContentLength": len(self.objects[key])}

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        if self.fail_list:
            raise ConnectionError("stand-in connection lost")
        prefix = arguments["Prefix"]
        return {"Contents": [{"Key": key, "Size": len(data)} for key, data in sorted(self.objects.items()) if key.startswith(prefix)], "IsTruncated": False}


def upload(
    script: Any,
    backups: Path,
    client: StandInS3,
    expected: tuple[str, ...],
    clock: Callable[[], float] = lambda: 0.0,
    *,
    only: str | None = None,
    key: str | None = STAND_IN_DATA_KEY,
) -> int:
    """One pass of the upload script over ``backups`` with the bucket and the data key of its task definition (``key`` None leaves the key out)."""
    with mock.patch.dict(os.environ):
        os.environ.pop("DATA_KEY_ARN", None)
        if key is not None:
            os.environ["DATA_KEY_ARN"] = key
        return int(script.run(backups, BUCKET, client, expected, clock, only=only))


def fake_dump(tables: int, public_tables: int = 0) -> bytes:
    """The bytes the fake ``pg_dump`` writes for a database of ``tables`` tables in its own schema (``polaris_schema`` for polaris, else ``public``). A
    database with ``public_tables`` holds that many more in ``public``."""
    return MAGIC + json.dumps({"tables": tables, **({"public_tables": public_tables} if public_tables else {})}).encode()


def install_fakes(folder: Path) -> Path:
    """Write the five fake programs into ``folder/bin`` and return that folder."""
    bin_folder = folder / "bin"
    bin_folder.mkdir(parents=True, exist_ok=True)
    for name, text in (("pg_dump", PG_DUMP), ("pg_restore", PG_RESTORE), ("psql", PSQL), ("pg_isready", PG_ISREADY), ("docker-entrypoint.sh", ENTRY_POINT)):
        path = bin_folder / name
        path.write_text(text, encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return bin_folder


def server(folder: Path, databases: dict[str, int]) -> Path:
    """The fake server file: each name in ``databases`` exists with that many tables."""
    path = folder / "server.json"
    path.write_text(json.dumps({"databases": {name: {"tables": count} for name, count in databases.items()}, "roles": []}), encoding="utf-8")
    return path


def server_state(path: Path) -> dict[str, Any]:
    """The fake server as saved."""
    return json.loads(path.read_text(encoding="utf-8"))


def log_lines(path: Path) -> list[str]:
    """The statements the fake programs logged, in order."""
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []
