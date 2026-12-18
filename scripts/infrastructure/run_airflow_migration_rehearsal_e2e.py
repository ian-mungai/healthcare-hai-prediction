"""Prove the Airflow metadata migration rehearsal of docs/airflow_metadata_migration.md on a synthetic Airflow 3.4.0 shaped database.

Run from the repository root, outside a sandbox that refuses Unix sockets: ``.venv/bin/python -m scripts.infrastructure.run_airflow_migration_rehearsal_e2e``.
It needs ``postgres``, ``initdb``, ``psql``, ``createdb``, ``pg_isready``, ``pg_dump`` and ``pg_restore`` of one version on PATH (``PG_BIN`` names a folder that
holds them first). It makes its own cluster in a temporary folder, listens on a Unix socket in that folder only, and stops the server and removes the folder at
the end. Connection settings of the caller's shell (PGSERVICE, PGHOSTADDR and the like) are dropped, and the suite stops before its first change when another
server answers. No container starts and no AWS service is contacted.

The backup under test is made by ``pg_backup_dump.sh`` and ``pg_backup_upload.py`` and the named set is read by ``airflow_migration_rehearsal`` through
``pg_restore_fetch.py``. The rehearsal itself is the Bash block of the document, taken from the document and run as written.

This is an E2E with fakes. S3 is the stand-in client of ``postgres_backup_fakes`` and the fetch command inside the block is a stand-in. ``docker`` is a stand-in
that records every call, runs the Postgres commands of a container on the disposable server and answers the Airflow commands as the two images do: 3.4.1 adds
the column and moves the FAB revision, 3.4.0 refuses that revision. What the real images do is the real-image rehearsal of the document.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infrastructure.postgres_backup_fakes import BUCKET, StandInS3
from scripts.infrastructure.run_postgres_backup_e2e import SCRIPTS, load
from scripts.process import run_command, start, stop_launch

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "data" / "e2e" / "airflow_migration_rehearsal"
CORE_HEAD = "b4f1a7d2c903"  # the core revision of Airflow 3.4.0 and 3.4.1
BEFORE = "02ca36b0235b"  # alembic_version_fab of apache-airflow-providers-fab 3.10.2
AFTER = "20f2f9e27083"  # alembic_version_fab of apache-airflow-providers-fab 3.12.0
SEED = """CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
INSERT INTO alembic_version VALUES ('b4f1a7d2c903');
CREATE TABLE alembic_version_fab (version_num varchar(32) PRIMARY KEY);
INSERT INTO alembic_version_fab VALUES ('02ca36b0235b');
CREATE TABLE ab_user (id serial PRIMARY KEY, username varchar(512) NOT NULL UNIQUE);
INSERT INTO ab_user (username) VALUES ('synthetic_one'), ('synthetic_two');
"""
COLUMN = "ALTER TABLE ab_user ADD COLUMN token_generation INTEGER NOT NULL DEFAULT 0;"
REVISION = "UPDATE alembic_version_fab SET version_num = '20f2f9e27083';"
OLD_RUN = "20261216T120000Z"
NEW_RUN = "20261216T180000Z"
NEW = "airflow_new"
UNTOUCHED = "airflow_untouched"
START_SECONDS = 30
# Opens and closes a psql session that changes the disposable server: the statement runs only when the server that answers keeps its data in the folder
# that the psql variable disposable_data names, checked in that same session.
GUARD = "SELECT current_setting('data_directory') = :'disposable_data' AS on_the_disposable_server \\gset\n\\if :on_the_disposable_server\n"
GUARD_END = (
    "\n\\else\nDO $$BEGIN RAISE EXCEPTION 'the server that answered is not the disposable server of this run; the statement did not run'; END$$;\n\\endif\n"
)
DOCKER_STAND_IN = r"""#!/bin/sh
state=$STAND_IN_STATE
printf '%s\n' "$*" >> "$state/calls"
absent() {
  echo "Error response from daemon: No such container: $1" >&2
  exit 1
}
daemon() {
  if [ -n "${STAND_IN_DAEMON_DOWN:-}" ]; then echo "Cannot connect to the Docker daemon. Is the docker daemon running?" >&2; exit 1; fi
}
quiet_sql() {
  database=$1
  shift
  psql -X -q -v ON_ERROR_STOP=1 -At -U polaris -d "$database" "$@"
}
airflow_command() {
  image=$(cat "$state/images/$id")
  case $image in
    *818f94af*) release=old; head=02ca36b0235b ;;
    *b988b8de*) release=new; head=20f2f9e27083 ;;
    *) echo "unknown image $image" >&2; exit 2 ;;
  esac
  case "$2 $3" in
    "db migrate")
      if [ "$database" = seed ] && [ "$release" = old ]; then quiet_sql seed -c "SET ROLE airflow" -c "$STAND_IN_SEED"; exit; fi
      fab=$(quiet_sql "$database" -c "SELECT version_num FROM alembic_version_fab") || exit 1
      if [ "$release" = old ]; then
        if [ "${STAND_IN_OLD_MIGRATE:-}" = accepts ]; then exit 0; fi
        echo "alembic.util.exc.CommandError: Can't locate revision identified by '$fab'"
        exit 1
      fi
      case ${STAND_IN_NEW_MIGRATE:-} in
        fails) echo "sqlalchemy.exc.OperationalError: the stand-in fails the migration"; exit 1 ;;
        revision_only) quiet_sql "$database" -c "$STAND_IN_REVISION" ;;
        nothing) ;;
        *) quiet_sql "$database" -c "$STAND_IN_COLUMN" -c "$STAND_IN_REVISION" ;;
      esac ;;
    "db check-migrations")
      fab=$(quiet_sql "$database" -c "SELECT version_num FROM alembic_version_fab") || exit 1
      if [ "$release" = old ]; then
        if [ "$fab" = "$head" ] && [ "${STAND_IN_OLD_CHECK:-}" = broken ]; then echo "the stand-in cannot start 3.4.0"; exit 1; fi
        if [ "$fab" != "$head" ] && [ "${STAND_IN_OLD_CHECK:-}" = accepts ]; then exit 0; fi
        if [ "$fab" != "$head" ] && [ "${STAND_IN_OLD_CHECK:-}" = other ]; then echo "connection to server was lost"; exit 1; fi
      fi
      if [ "$fab" != "$head" ]; then echo "TimeoutError: There are still unapplied migrations after $5 seconds."; exit 1; fi ;;
    *) echo "unexpected Airflow command: $*" >&2; exit 2 ;;
  esac
}
verb=$1
shift
case $verb in
  pull) ;;
  run)
    name=""
    image=""
    previous=""
    for argument in "$@"; do
      if [ "$previous" = --name ]; then name=$argument; fi
      case $argument in postgres:*@sha256:* | apache/airflow@sha256:*) image=$argument ;; esac
      previous=$argument
    done
    if [ -n "${STAND_IN_COLLIDE:-}" ]; then echo "docker: Error response from daemon: Conflict. The name $name is already in use." >&2; exit 125; fi
    count=$(($(cat "$state/count") + 1))
    echo "$count" > "$state/count"
    id=$(printf '%064x' "$count")
    echo "$name" > "$state/containers/$id"
    echo "$image" > "$state/images/$id"
    mkdir "$state/files/$id"
    case $image in
      postgres:*)
        for database in airflow_new airflow_untouched seed; do quiet_sql postgres -c "DROP DATABASE IF EXISTS $database"; done
        quiet_sql postgres -c "DROP ROLE IF EXISTS airflow" ;;
    esac
    echo "$id" ;;
  cp)
    id=${2%%:*}
    [ -e "$state/containers/$id" ] || absent "$id"
    ls -ld "$(dirname "$1")" >> "$state/copied_from"
    printf '%s\n' "$1" >> "$state/copied"
    cp "$1" "$state/files/$id/$(basename "${2#*:}")" ;;
  exec)
    database=""
    while :; do
      case $1 in
        --env)
          case $2 in AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=*) database=${2##*/}; printf '%s\n' "${2#*=}" >> "$state/connections" ;; esac
          shift 2 ;;
        *) break ;;
      esac
    done
    id=$1
    shift
    [ -e "$state/containers/$id" ] || absent "$id"
    files="$state/files/$id"
    count=$#
    while [ "$count" -gt 0 ]; do
      case $1 in /tmp/*) set -- "$@" "$files/${1#/tmp/}" ;; *) set -- "$@" "$1" ;; esac
      shift
      count=$((count - 1))
    done
    case $1 in
      /entrypoint) airflow_command "$@" ;;
      sh)
        case $2 in
          -c) ;;
          *) shift; PGUSER=polaris PGDATABASE=polaris sh "$@" ;;
        esac ;;
      pg_restore)
        if [ -n "${STAND_IN_FAIL_RESTORE:-}" ]; then echo "pg_restore: error: the stand-in fails the restore" >&2; exit 1; fi
        PGUSER=polaris PGDATABASE=polaris "$@" ;;
      psql | createdb | pg_dump) PGUSER=polaris PGDATABASE=polaris "$@" ;;
      *) echo "unexpected command in the container: $*" >&2; exit 2 ;;
    esac ;;
  rm)
    [ "$1" = -f ] && [ $# = 2 ] || { echo "unexpected rm: $*" >&2; exit 2; }
    daemon
    id=$2
    [ -e "$state/containers/$id" ] || absent "$id"
    name=$(cat "$state/containers/$id")
    case "${STAND_IN_FAIL_RM:-none}" in
      "${name##*_}") echo "Error response from daemon: the stand-in refuses to remove $id" >&2; exit 1 ;;
    esac
    case "${STAND_IN_SILENT_RM:-none}" in
      "${name##*_}") echo "$id"; exit 0 ;;
    esac
    rm "$state/containers/$id"
    echo "$id" ;;
  container)
    [ "$1" = inspect ] && [ $# = 2 ] || { echo "unexpected container command: $*" >&2; exit 2; }
    daemon
    [ -e "$state/containers/$2" ] || absent "$2"
    echo "[{}]" ;;
  *)
    echo "unexpected docker command: $verb $*" >&2
    exit 2 ;;
esac
"""
FETCH_STAND_IN = r"""#!/bin/sh
printf '%s\n' "$*" >> "$STAND_IN_STATE/fetches"
if [ -z "${STAND_IN_DUMP:-}" ]; then echo "airflow_migration_rehearsal: no completed backup set 20261216T120000Z" >&2; exit 1; fi
for last in "$@"; do :; done
cp "$STAND_IN_DUMP" "$last/airflow.dump"
"""
PSQL_OF_ANOTHER_SERVER = r"""#!/bin/sh
printf '%s\n' "$*" >> "$STAND_IN_STATE"
case "$*" in *"SHOW "*) echo /of/another/server/data ;; esac
"""
# Every variable of the section "Environment Variables" of the libpq chapter in the PostgreSQL 15.20 documentation.
DOCUMENTED_LIBPQ_VARIABLES = (
    "PGAPPNAME PGCHANNELBINDING PGCLIENTENCODING PGCONNECT_TIMEOUT PGDATABASE PGDATESTYLE PGGEQO PGGSSENCMODE PGGSSLIB PGHOST PGHOSTADDR "
    "PGKRBSRVNAME PGLOCALEDIR PGOPTIONS PGPASSFILE PGPASSWORD PGPORT PGREQUIREPEER PGREQUIRESSL PGSERVICE PGSERVICEFILE PGSSLCERT "
    "PGSSLCOMPRESSION PGSSLCRL PGSSLCRLDIR PGSSLKEY PGSSLMAXPROTOCOLVERSION PGSSLMINPROTOCOLVERSION PGSSLMODE PGSSLROOTCERT PGSSLSNI PGSYSCONFDIR "
    "PGTARGETSESSIONATTRS PGTZ PGUSER"
)

Checks = dict[str, bool]


def rehearsal_block() -> str:
    """The one Bash block of the rehearsal section of the document, without its list indentation."""
    text = (REPO_ROOT / "docs" / "airflow_metadata_migration.md").read_text(encoding="utf-8")
    section = text.split("## Rehearse on the real images", 1)[1].split("## Rollout order", 1)[0]
    blocks = re.findall(r"```bash\n(.*?)\n```", section, re.S)
    if len(blocks) != 1:
        raise AssertionError(f"the rehearsal section holds {len(blocks)} unindented Bash blocks, expected the rehearsal as one block")
    return str(blocks[0])


class Documented:
    """One run of the document's rehearsal block in a scratch folder, with the docker and fetch stand-ins and a temporary folder of its own."""

    def __init__(self, work: Path, label: str) -> None:
        self.folder = work / f"documented_{label}"
        self.state = self.folder / "state"
        for name in ("containers", "images", "files"):
            (self.state / name).mkdir(parents=True)
        (self.state / "count").write_text("0\n", encoding="utf-8")
        for name in ("calls", "fetches", "copied", "copied_from", "connections"):
            (self.state / name).touch()
        self.temporary = self.folder / "tmp"
        (self.temporary / "of_someone_else").mkdir(parents=True)
        (self.temporary / "of_someone_else" / "sentinel").write_text("kept\n", encoding="utf-8")
        (self.folder / "scripts").symlink_to(REPO_ROOT / "scripts")
        (self.folder / ".venv" / "bin").mkdir(parents=True)
        (self.folder / "bin").mkdir()
        for path, body in ((self.folder / "bin" / "docker", DOCKER_STAND_IN), (self.folder / ".venv" / "bin" / "python", FETCH_STAND_IN)):
            path.write_text(body, encoding="utf-8")
            path.chmod(0o700)
        self.code = -1
        self.output = ""

    def run(self, source: str, **settings: str) -> Documented:
        script = rehearsal_block().replace("<RUN>", source).replace("<DATA_BUCKET>", BUCKET)
        (self.folder / "rehearsal.sh").write_text(script + "\n", encoding="utf-8")
        environment = {
            **os.environ,
            "PATH": f"{self.folder / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "TMPDIR": str(self.temporary),
            "STAND_IN_STATE": str(self.state),
            "STAND_IN_SEED": SEED,
            "STAND_IN_COLUMN": COLUMN,
            "STAND_IN_REVISION": REVISION,
            **settings,
        }
        result = run_command("bash", ["rehearsal.sh"], cwd=self.folder, env=environment, timeout=180)
        self.code = result.returncode
        self.output = result.stdout + result.stderr
        return self

    def lines(self, name: str) -> list[str]:
        return (self.state / name).read_text(encoding="utf-8").splitlines()

    def calls(self, start_of_call: str = "") -> list[str]:
        return [call for call in self.lines("calls") if call.startswith(start_of_call)]

    def left(self) -> list[str]:
        """The names of the containers that are still there."""
        return sorted(path.read_text(encoding="utf-8").strip() for path in (self.state / "containers").iterdir())

    def id_of(self, suffix: str) -> str:
        """The ID the stand-in gave to the container whose name ends with ``suffix``, or a value that matches nothing."""
        for path in (self.state / "containers").iterdir():
            if path.read_text(encoding="utf-8").strip().endswith(suffix):
                return path.name
        return "no such ID"

    def failed_with(self, reason: str) -> bool:
        """True when the rehearsal exited nonzero, named this reason and did not report a pass."""
        return self.code != 0 and reason in self.output and "REHEARSAL PASSED" not in self.output

    def clean(self) -> Checks:
        return {
            "no container of the rehearsal is left": not self.left(),
            "its private folder is gone and nothing else in the temporary folder is": [path.name for path in self.temporary.iterdir()] == ["of_someone_else"]
            and (self.temporary / "of_someone_else" / "sentinel").is_file(),
        }


def psql(statement: str, database: str = "postgres") -> str:
    """Run fixed SQL text on the disposable server and return what it printed; a failure ends the case."""
    result = run_command("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-At", "-d", database, "-c", statement], timeout=60)
    if result.returncode != 0:
        raise AssertionError(f"psql failed on {database}: {result.stderr.strip()[:300]}")
    return result.stdout.strip()


def guarded(folder: Path, statement: str, database: str = "postgres") -> str:
    """Run fixed SQL text on the disposable server in one session that first checks that the server keeps its data in ``folder``; a failure or another
    server ends the case."""
    arguments = ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-v", f"disposable_data={folder / 'data'}", "-At", "-d", database]
    result = run_command("psql", arguments, input_text=GUARD + statement + GUARD_END, timeout=60)
    if result.returncode != 0:
        raise AssertionError(f"psql failed on {database}: {result.stderr.strip()[:300]}")
    return result.stdout.strip()


def check(*arguments: str) -> tuple[int, str]:
    """Run the check script on the disposable server; returns the exit code and everything it printed."""
    result = run_command("scripts/infrastructure/airflow_migration_rehearsal.sh", ["check", *arguments], timeout=60)
    return result.returncode, result.stdout + result.stderr


def refused(output: tuple[int, str], reason: str) -> bool:
    """True when the script exited 1 and named this reason, so the case fails for its own cause and not for any error."""
    return output[0] == 1 and reason in output[1]


def fetch_named(run: str, target: Path, client: StandInS3) -> tuple[int, str]:
    """Run the named fetch in this process; returns the exit code and what it printed."""
    module = importlib.import_module("scripts.infrastructure.airflow_migration_rehearsal")
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
        code = int(module.run(run, BUCKET, target, client))
    return code, printed.getvalue()


def drop_the_connection_settings_of_the_caller() -> None:
    """Remove every libpq variable from the environment, so that no command of this process can reach a server that the caller's shell names."""
    # Every name in DOCUMENTED_LIBPQ_VARIABLES is PG and then a letter; the names of the project (PG_BIN, PG_DATABASES and others) have an underscore there.
    for name in [name for name in os.environ if re.match(r"PG[A-Za-z]", name)]:
        del os.environ[name]


def require_the_disposable_server(folder: Path) -> None:
    """Stop the suite unless the server that answers keeps its data in ``folder``."""
    reached = psql("SHOW data_directory")
    if reached != str(folder / "data"):
        raise SystemExit(f"the server that answered is not the disposable server: its data folder is {reached}, not {folder / 'data'}; nothing was changed")


@contextlib.contextmanager
def server(folder: Path) -> Iterator[None]:
    """A new PostgreSQL cluster in ``folder``, on a Unix socket in ``folder`` only, with the superuser and database ``polaris`` of the services stack."""
    drop_the_connection_settings_of_the_caller()
    os.environ.update({"PGHOST": str(folder), "PGUSER": "polaris", "PGDATABASE": "polaris", "PGPORT": "5432", "LC_ALL": "C"})
    created = run_command("initdb", ["-D", str(folder / "data"), "-A", "trust", "-U", "polaris", "-E", "UTF8", "--no-sync"], timeout=120)
    if created.returncode != 0:
        raise SystemExit(f"initdb failed: {created.stderr.strip()[:300]}")
    program = shutil.which("postgres")
    if program is None:
        raise SystemExit("postgres is not on PATH; set PG_BIN")
    quiet = ["-c", "listen_addresses=", "-c", "log_min_messages=panic", "-c", "log_min_error_statement=panic", "-c", "fsync=off"]
    process = start([program, "-D", str(folder / "data"), "-k", str(folder), *quiet], cwd=folder, env=None, new_session=True)
    try:
        deadline = time.monotonic() + START_SECONDS
        while run_command("pg_isready", ["-d", "postgres"], timeout=15).returncode != 0:
            if process.poll() is not None or time.monotonic() > deadline:
                raise SystemExit(f"the disposable server did not accept a connection within {START_SECONDS} seconds")
            time.sleep(0.2)
        require_the_disposable_server(folder)
        guarded(folder, "CREATE DATABASE polaris;")
        yield
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
        with contextlib.suppress(TimeoutError, OSError):
            process.communicate(timeout=START_SECONDS)
        if stop_launch(process.pid, process, session=True):
            raise SystemExit(f"the disposable server {process.pid} could not be stopped")


def take_backup(client: StandInS3, run: str, work: Path) -> bytes:
    """One set of the database ``airflow``, made by the dump script and uploaded by the upload script under the run ID ``run``; returns the dump's bytes."""
    backups = work / f"backup_{run}"
    backups.mkdir()
    environment = {
        **os.environ,
        "PG_DATABASES": "airflow",
        "BACKUP_DIR": str(backups),
        "PG_BACKUP_ONCE": "1",
        "BACKUP_FIRST_DELAY_SECONDS": "0",
        "DUMP_SECONDS": "60",
    }
    result = run_command("sh", ["pg_backup_dump.sh"], cwd=SCRIPTS, env=environment, timeout=120)
    if result.returncode != 0:
        raise AssertionError(f"the dump script failed: {(result.stdout + result.stderr)[:300]}")
    ready = next(backups.glob("*.ready")).rename(backups / f"{run}.ready")
    data = (ready / "airflow.dump").read_bytes()
    with contextlib.redirect_stdout(io.StringIO()):
        if load("pg_backup_upload").run(backups, BUCKET, client, ("airflow",), lambda: 0.0) != 0:
            raise AssertionError("the upload script failed")
    return data


class Rehearsal:
    """The state the cases share, in rehearsal order: two completed sets in the bucket (before and after the migration) and the two dumps as files."""

    def __init__(self, work: Path) -> None:
        self.work = work
        self.client = StandInS3()
        self.backup = b""
        self.dump = work / "before.dump"
        self.migrated_dump = work / "migrated.dump"

    def documented(self, label: str, dump: Path | None = None, **settings: str) -> Documented:
        return Documented(self.work, label).run(OLD_RUN, STAND_IN_DUMP=str(dump or self.dump), **settings)

    def folder(self, label: str) -> Path:
        path = self.work / label
        path.mkdir()
        return path

    def case_the_backup_scripts_make_one_set_before_and_one_after_the_migration(self) -> Checks:
        psql("CREATE ROLE airflow LOGIN")
        psql("CREATE DATABASE airflow OWNER airflow")
        psql(f"SET ROLE airflow;\n{SEED}", "airflow")
        self.backup = take_backup(self.client, OLD_RUN, self.work)
        self.dump.write_bytes(self.backup)
        psql(f"SET ROLE airflow;\n{COLUMN}\n{REVISION}", "airflow")
        newer = take_backup(self.client, NEW_RUN, self.work)
        self.migrated_dump.write_bytes(newer)
        markers = sorted(key for key in self.client.objects if "/complete/" in key)
        psql("DROP DATABASE airflow")
        psql("DROP ROLE airflow")
        return {
            "both sets have a completion marker": markers == [f"pg_backups/complete/{OLD_RUN}.json", f"pg_backups/complete/{NEW_RUN}.json"],
            "the two dumps differ": bool(self.backup) and self.backup != newer,
        }

    def case_the_named_set_is_fetched_although_a_newer_set_exists(self) -> Checks:
        target = self.folder("named")
        code, printed = fetch_named(OLD_RUN, target, self.client)
        dump = target / "airflow.dump"
        return {
            "the fetch exits 0": code == 0,
            "the dump is byte for byte the one of the named set": dump.is_file() and dump.read_bytes() == self.backup,
            "no object of the newer set was read": not any(NEW_RUN in key for key in self.client.gets),
            "the output names the set": OLD_RUN in printed,
            "only the dump is left in the folder": [path.name for path in target.iterdir()] == ["airflow.dump"],
        }

    def case_a_named_set_with_no_completion_marker_is_refused(self) -> Checks:
        target = self.folder("absent")
        code, printed = fetch_named("20261216T130000Z", target, self.client)
        return {
            "the fetch exits 1 and names the missing marker": code == 1 and "no completed backup set 20261216T130000Z" in printed,
            "no dump is written": not list(target.rglob("*.dump")),
        }

    def case_a_damaged_named_set_is_refused_without_a_fallback(self) -> Checks:
        damaged = StandInS3()
        damaged.objects = dict(self.client.objects)
        key = f"pg_backups/airflow/{NEW_RUN}.dump"
        damaged.objects[key] = damaged.objects[key][:-1]
        target = self.folder("damaged")
        code, printed = fetch_named(NEW_RUN, target, damaged)
        return {
            "the fetch exits 1 and says that the dump differs from its marker": code == 1 and "differs from its marker" in printed,
            "no dump is written": not list(target.rglob("*.dump")),
            "the older whole set was not read instead": not any(OLD_RUN in item for item in damaged.gets),
        }

    def case_a_folder_that_is_not_empty_is_refused_before_anything_is_read(self) -> Checks:
        target = self.folder("occupied")
        (target / f"{OLD_RUN}.partial").mkdir()
        client = StandInS3()
        client.objects = dict(self.client.objects)
        code, printed = fetch_named(OLD_RUN, target, client)
        return {
            "the fetch exits 1 and says the folder is not empty": code == 1 and "is not an empty folder" in printed,
            "nothing was read": not client.gets,
            "the folder is unchanged": [path.name for path in target.iterdir()] == [f"{OLD_RUN}.partial"],
        }

    def case_a_folder_that_does_not_exist_is_refused(self) -> Checks:
        target = self.work / "never_made"
        code, printed = fetch_named(OLD_RUN, target, self.client)
        return {
            "the fetch exits 1 and says the folder is not there": code == 1 and "is not an empty folder" in printed,
            "it was not created": not target.exists(),
        }

    def case_a_run_id_in_another_form_is_refused(self) -> Checks:
        client = StandInS3()
        code, printed = fetch_named("../complete/newest", self.folder("form"), client)
        return {"the fetch exits 1 and names the form": code == 1 and "UTC run ID" in printed, "nothing was read": not client.gets}

    def databases_for_the_checks(self) -> None:
        psql("DROP ROLE IF EXISTS airflow")
        psql("CREATE ROLE airflow LOGIN")
        for database in (NEW, UNTOUCHED):
            psql(f"DROP DATABASE IF EXISTS {database}")
            psql(f"CREATE DATABASE {database} OWNER airflow")
            restored = run_command("pg_restore", ["--exit-on-error", "-d", database, str(self.dump)], timeout=60)
            if restored.returncode != 0:
                raise AssertionError(f"pg_restore failed: {restored.stderr.strip()[:300]}")

    def case_the_restored_backup_passes_the_before_check(self) -> Checks:
        self.databases_for_the_checks()
        code, output = check("before", NEW)
        return {"check before passes and names both revisions": code == 0 and BEFORE in output and CORE_HEAD in output}

    def case_a_database_that_was_not_migrated_fails_the_migrated_check(self) -> Checks:
        return {"the check fails on the old revision": refused(check("migrated", NEW, UNTOUCHED), f"alembic_version_fab is {BEFORE}, expected {AFTER}")}

    def case_a_revision_without_its_column_fails(self) -> Checks:
        psql(REVISION, NEW)
        return {"the check fails on the missing column": refused(check("migrated", NEW, UNTOUCHED), "ab_user.token_generation is absent")}

    def case_a_column_of_another_shape_fails(self) -> Checks:
        psql("ALTER TABLE ab_user ADD COLUMN token_generation INTEGER;", NEW)
        output = check("migrated", NEW, UNTOUCHED)
        psql("ALTER TABLE ab_user DROP COLUMN token_generation;", NEW)
        return {"the check fails on a nullable column without a default": refused(output, "expected integer|NO|0")}

    def case_the_migrated_database_passes_against_the_untouched_one(self) -> Checks:
        psql(COLUMN, NEW)
        code, output = check("migrated", NEW, UNTOUCHED)
        return {"check migrated exits 0 and names the new revision and the column": code == 0 and AFTER in output and "token_generation" in output}

    def case_a_migrated_database_fails_the_before_check(self) -> Checks:
        return {"check before fails on the new revision": refused(check("before", NEW), f"alembic_version_fab is {AFTER}, expected {BEFORE}")}

    def case_the_old_revision_with_the_new_column_fails_the_before_check(self) -> Checks:
        psql(COLUMN, UNTOUCHED)
        output = check("before", UNTOUCHED)
        psql("ALTER TABLE ab_user DROP COLUMN token_generation;", UNTOUCHED)
        return {"check before fails on the column": refused(output, "ab_user.token_generation exists")}

    def case_a_reference_that_is_not_untouched_fails(self) -> Checks:
        return {
            "the check fails when the reference is the migrated database": refused(
                check("migrated", NEW, NEW), f"alembic_version_fab is {AFTER}, expected {BEFORE}"
            )
        }

    def case_a_changed_core_revision_fails(self) -> Checks:
        psql("UPDATE alembic_version SET version_num = 'ffffffffffff';", NEW)
        output = check("migrated", NEW, UNTOUCHED)
        psql("UPDATE alembic_version SET version_num = 'b4f1a7d2c903';", NEW)
        return {"the check fails on the core revision": refused(output, f"the core revision is ffffffffffff, the untouched database has {CORE_HEAD}")}

    def case_a_lost_user_row_fails(self) -> Checks:
        psql("DELETE FROM ab_user WHERE username = 'synthetic_two';", NEW)
        output = check("migrated", NEW, UNTOUCHED)
        return {"the check fails on the row count": refused(output, "ab_user has 1 rows, the untouched database has 2")}

    def case_a_database_that_does_not_exist_fails_the_check(self) -> Checks:
        return {"the check fails and names the database": refused(check("before", "airflow_gone"), "airflow_gone cannot be read")}

    def case_a_rehearsal_on_the_named_backup_passes_and_leaves_nothing(self) -> Checks:
        run = self.documented("live")
        fetches = run.lines("fetches")
        prefix = f"-m scripts.infrastructure.airflow_migration_rehearsal --run {OLD_RUN} --bucket {BUCKET} --output {run.temporary}/hai_airflow_rehearsal."
        return {
            "the rehearsal exits 0 and reports the pass": run.code == 0 and "REHEARSAL PASSED" in run.output,
            "the named set is fetched once, into a new folder under the temporary folder": len(fetches) == 1 and fetches[0].startswith(prefix),
            "the FAB revision and the new column are checked after the migration": (
                f"{NEW} is migrated: alembic_version_fab {AFTER}, ab_user.token_generation integer|NO|0" in run.output
            ),
            "3.4.0 refuses to wait on the migrated database": "PASS refused with: still unapplied migrations" in run.output,
            "3.4.0 refuses to migrate the migrated database": "PASS refused with: Can't locate revision" in run.output,
            **run.clean(),
        }

    def case_a_rehearsal_on_a_database_of_the_prior_image_passes_without_a_fetch(self) -> Checks:
        run = Documented(self.work, "seed").run("seed")
        return {
            "the rehearsal exits 0 and reports the pass": run.code == 0 and "REHEARSAL PASSED" in run.output,
            "nothing was fetched and nothing was copied from the host but the check script": not run.lines("fetches")
            and [Path(path).name for path in run.lines("copied")] == ["airflow_migration_rehearsal.sh"],
            **run.clean(),
        }

    def case_the_dump_is_copied_from_a_private_folder(self) -> Checks:
        run = self.documented("private")
        sources = [(listing, path) for listing, path in zip(run.lines("copied_from"), run.lines("copied"), strict=True) if path.endswith("/airflow.dump")]
        return {
            "the rehearsal exits 0": run.code == 0,
            "the dump was copied once, from a folder under the temporary folder": len(sources) == 1 and Path(sources[0][1]).parent.parent == run.temporary,
            "only its owner could read that folder": len(sources) == 1 and sources[0][0].startswith("drwx------"),
            **run.clean(),
        }

    def case_every_container_is_disposable_and_has_no_network_of_its_own(self) -> Checks:
        run = self.documented("disposable")
        runs = run.calls("run ")
        postgres_id = f"{1:064x}"
        return {
            "the rehearsal exits 0": run.code == 0,
            "one Postgres container and then one Airflow container per image were run": len(runs) == 3
            and "postgres:17@sha256:" in runs[0]
            and "@sha256:b988b8de" in runs[1]
            and "@sha256:818f94af" in runs[2],
            "every container is run with --rm": bool(runs) and all(" --rm " in f" {call} " for call in runs),
            "the Postgres container has no network and keeps its data in memory": bool(runs)
            and " --network none " in runs[0]
            and " --tmpfs /var/lib/postgresql/data " in runs[0],
            "each Airflow container has only the network namespace of the Postgres container's ID": len(runs) == 3
            and all(f" --network container:{postgres_id} " in call for call in runs[1:]),
            "no container mounts anything of the host or a named volume": not any(
                re.search(r"(^| )(-v|--volume|--mount|--volumes-from)( |=)", call) for call in runs
            ),
            "no network and no volume is created": not run.calls("network") and not run.calls("volume"),
            "no port is published": not any(re.search(r"(^| )(-p|--publish|-P|--publish-all)( |=)", call) for call in runs),
            "every Airflow command connects to the loopback address": set(run.lines("connections"))
            == {"postgresql+psycopg2://airflow@127.0.0.1:5432/airflow_new", "postgresql+psycopg2://airflow@127.0.0.1:5432/airflow_untouched"},
        }

    def case_every_command_targets_an_id_that_docker_run_returned(self) -> Checks:
        run = self.documented("targets")
        ids = {f"{number:064x}" for number in (1, 2, 3)}
        executed = [next(word for word in call.split() if re.fullmatch(r"[0-9a-f]{64}", word) or word.startswith("hai_")) for call in run.calls("exec ")]
        copied = [call.split()[-1].split(":")[0] for call in run.calls("cp ")]
        removed = [call.split()[-1] for call in run.calls("rm ")]
        inspected = [call.split()[-1] for call in run.calls("container inspect ")]
        return {
            "the rehearsal exits 0": run.code == 0,
            "every exec names a captured ID": bool(executed) and set(executed) == ids,
            "every copy goes to the captured Postgres ID": bool(copied) and set(copied) == {f"{1:064x}"},
            "each captured ID is removed once, by ID": sorted(removed) == sorted(ids),
            "each removal is confirmed with an inspect of that ID": set(inspected) == ids,
            "no call but the three runs holds a generated name": all(
                call.startswith("run ")
                for call in run.calls()
                if "hai_airflow_rehearsal_" in call and "airflow_migration_rehearsal.sh" not in call and "/hai_airflow_rehearsal." not in call
            ),
        }

    def case_every_rehearsal_generates_its_own_names(self) -> Checks:
        def names(run: Documented) -> list[str]:
            return [re.findall(r"--name (\S+)", call)[0] for call in run.calls("run ")]

        first = names(self.documented("first"))
        second = names(self.documented("second"))
        tokens = [
            {match[1] for name in found if (match := re.fullmatch(r"hai_airflow_rehearsal_([0-9a-f]{12})_(postgres|airflow)", name))}
            for found in (first, second)
        ]
        return {
            "every container of one rehearsal carries one generated run token": len(first) == 3 and len(tokens[0]) == 1,
            "another rehearsal carries another token": len(second) == 3 and len(tokens[1]) == 1 and tokens[0] != tokens[1],
        }

    def case_a_fetch_that_fails_starts_no_container(self) -> Checks:
        run = Documented(self.work, "no_fetch").run(OLD_RUN)
        return {
            "the rehearsal fails with the reason of the fetch": run.failed_with("no completed backup set"),
            "no container was run": not run.calls("run "),
            **run.clean(),
        }

    def case_a_backup_that_is_already_migrated_is_refused_before_any_airflow_command(self) -> Checks:
        run = self.documented("already", dump=self.migrated_dump)
        return {
            "the rehearsal fails on the revision of the backup": run.failed_with(f"alembic_version_fab is {AFTER}, expected {BEFORE}"),
            "no Airflow command ran": not run.lines("connections"),
            **run.clean(),
        }

    def case_a_restore_that_fails_removes_the_container_and_the_folder(self) -> Checks:
        run = self.documented("restore", STAND_IN_FAIL_RESTORE="1")
        return {"the rehearsal fails with the reason of pg_restore": run.failed_with("the stand-in fails the restore"), **run.clean()}

    def case_a_migration_that_fails_removes_both_containers(self) -> Checks:
        run = self.documented("migrate_fails", STAND_IN_NEW_MIGRATE="fails")
        return {
            "the rehearsal fails with the output of the migration": run.failed_with("the stand-in fails the migration"),
            "both containers were removed by ID": sorted(call.split()[-1] for call in run.calls("rm ")) == [f"{1:064x}", f"{2:064x}"],
            **run.clean(),
        }

    def case_a_migration_that_moves_the_revision_without_the_column_is_refused(self) -> Checks:
        run = self.documented("revision_only", STAND_IN_NEW_MIGRATE="revision_only")
        return {"the rehearsal fails on the missing column": run.failed_with("ab_user.token_generation is absent"), **run.clean()}

    def case_a_migration_that_does_nothing_is_refused(self) -> Checks:
        run = self.documented("nothing", STAND_IN_NEW_MIGRATE="nothing")
        return {"the rehearsal fails on the FAB revision": run.failed_with(f"alembic_version_fab is {BEFORE}, expected {AFTER}"), **run.clean()}

    def case_a_prior_image_that_cannot_run_on_the_backup_fails_the_rehearsal(self) -> Checks:
        run = self.documented("old_broken", STAND_IN_OLD_CHECK="broken")
        return {"the rehearsal fails with the output of 3.4.0 on the untouched database": run.failed_with("the stand-in cannot start 3.4.0"), **run.clean()}

    def case_a_prior_image_that_accepts_the_migrated_database_fails_the_rehearsal(self) -> Checks:
        run = self.documented("old_accepts", STAND_IN_OLD_CHECK="accepts")
        return {"the rehearsal fails because nothing was refused": run.failed_with("FAIL the command was not refused"), **run.clean()}

    def case_a_refusal_for_another_reason_fails_the_rehearsal(self) -> Checks:
        run = self.documented("old_other", STAND_IN_OLD_CHECK="other")
        return {
            "the rehearsal fails on the reason": run.failed_with("FAIL the command failed for another reason than: still unapplied migrations"),
            **run.clean(),
        }

    def case_a_prior_image_that_migrates_the_migrated_database_fails_the_rehearsal(self) -> Checks:
        run = self.documented("old_migrates", STAND_IN_OLD_MIGRATE="accepts")
        return {
            "the rehearsal fails because db migrate was not refused": run.failed_with("FAIL the command was not refused")
            and "PASS refused with: still unapplied migrations" in run.output,
            **run.clean(),
        }

    def case_a_docker_run_that_returns_no_id_names_the_container_and_touches_none(self) -> Checks:
        run = self.documented("collide", STAND_IN_COLLIDE="1")
        return {
            "the rehearsal fails and names the generated name": run.code != 0
            and re.search(r"FAIL docker run returned no container ID for hai_airflow_rehearsal_[0-9a-f]{12}_postgres", run.output) is not None,
            "nothing was executed, copied, inspected or removed": not (run.calls("exec ") or run.calls("cp ") or run.calls("rm ") or run.calls("container ")),
            **run.clean(),
        }

    def case_a_removal_that_fails_ends_nonzero_and_names_the_id(self) -> Checks:
        run = self.documented("rm_fails", STAND_IN_FAIL_RM="postgres")
        left = run.id_of("_postgres")
        return {
            "the commands passed but the rehearsal exits nonzero": "PASS refused with: Can't locate revision" in run.output
            and run.failed_with(f"FAIL the container {left} is not confirmed removed"),
            "only that container is left": [name.rsplit("_", 1)[-1] for name in run.left()] == ["postgres"],
            "the private folder is removed all the same": [path.name for path in run.temporary.iterdir()] == ["of_someone_else"],
        }

    def case_a_removal_that_only_reports_success_is_caught_by_the_inspect(self) -> Checks:
        run = self.documented("rm_silent", STAND_IN_SILENT_RM="postgres")
        left = run.id_of("_postgres")
        return {
            "the rehearsal exits nonzero and names the ID": run.failed_with(f"FAIL the container {left} is not confirmed removed"),
            "the container was inspected by ID": bool(run.calls(f"container inspect {left}")),
        }

    def case_a_docker_that_cannot_answer_is_not_taken_as_absence(self) -> Checks:
        run = self.documented("daemon", STAND_IN_DAEMON_DOWN="1")
        first_airflow = f"{2:064x}"
        return {
            "the rehearsal exits nonzero and names the Airflow container's ID": run.failed_with(f"FAIL the container {first_airflow} is not confirmed removed"),
            "it names the Postgres container's ID as well": f"FAIL the container {1:064x} is not confirmed removed" in run.output,
            "no further container was run": len(run.calls("run ")) == 2,
        }

    def case_an_airflow_container_that_cannot_be_removed_stops_the_rehearsal(self) -> Checks:
        run = self.documented("rm_airflow", STAND_IN_FAIL_RM="airflow")
        left = run.id_of("_airflow")
        return {
            "the rehearsal exits nonzero and names the Airflow container's ID": run.failed_with(f"FAIL the container {left} is not confirmed removed"),
            "3.4.0 was not started beside it": not any("818f94af" in call for call in run.calls("run ")),
            "the Postgres container is removed all the same": [name.rsplit("_", 1)[-1] for name in run.left()] == ["airflow"],
        }

    def run_with_the_settings_of_a_caller(self, label: str, settings: dict[str, str]) -> Checks:
        """Start a second server, back it up and rehearse on it while the environment holds ``settings``; the server of the suite is the other server then."""
        everything = "SELECT string_agg(name, ',' ORDER BY name) FROM (SELECT datname AS name FROM pg_database UNION ALL SELECT rolname FROM pg_roles) found"
        folder = self.folder(label)
        before = psql(everything)
        try:
            with mock.patch.dict(os.environ, {**settings, "PG_DATABASES": "of_the_caller"}), server(folder):
                reached = psql("SHOW data_directory")
                connection = {name: value for name, value in os.environ.items() if re.match(r"PG[A-Za-z]", name)}
                project = os.environ.get("PG_DATABASES")
                inner = Rehearsal(folder)
                made = inner.case_the_backup_scripts_make_one_set_before_and_one_after_the_migration()
                rehearsed = inner.documented("inner")
        except (AssertionError, SystemExit) as error:
            return {f"the suite uses its own server, but it ended with {type(error).__name__}: {error}": False}
        return {
            "the SQL reached the server that the suite started": reached == str(folder / "data"),
            "only the four settings of the suite are left": connection
            == {"PGHOST": str(folder), "PGUSER": "polaris", "PGDATABASE": "polaris", "PGPORT": "5432"},
            "a PG_ setting of the project stays": project == "of_the_caller",
            "both backups are made": all(made.values()),
            "the rehearsal passes": rehearsed.code == 0 and "REHEARSAL PASSED" in rehearsed.output,
            "the other server has the databases and roles it had": psql(everything) == before,
        }

    def case_connection_settings_of_the_caller_do_not_reach_any_command(self) -> Checks:
        passwords = self.work / "passwords_of_the_caller"
        passwords.write_text("*:*:*:*:synthetic\n", encoding="utf-8")
        passwords.chmod(0o600)
        settings = {
            **dict.fromkeys(DOCUMENTED_LIBPQ_VARIABLES.split(), "of_the_caller"),
            **{"PGCLIENTENCODING": "LATIN1", "PGDATESTYLE": "German", "PGGEQO": "off", "PGTZ": "UTC"},
            "PGHOSTADDR": "127.0.0.1",
            "PGPORT": "1",
            "PGSERVICE": "no_such_service",
            "PGOPTIONS": "-c default_transaction_read_only=on",
            "PGPASSFILE": str(passwords),
        }
        return self.run_with_the_settings_of_a_caller("caller", settings)

    def case_a_service_of_the_caller_does_not_send_sql_to_another_server(self) -> Checks:
        services = self.work / "services_of_the_caller"
        services.write_text(f"[other]\nhost={self.work}\nport=5432\nuser=polaris\n", encoding="utf-8")
        return self.run_with_the_settings_of_a_caller("other", {"PGSERVICEFILE": str(services), "PGSERVICE": "other"})

    def case_a_server_that_is_not_the_disposable_one_stops_the_suite_before_any_change(self) -> Checks:
        folder = self.folder("wrong")
        (folder / "bin").mkdir()
        program = folder / "bin" / "psql"
        program.write_text(PSQL_OF_ANOTHER_SERVER, encoding="utf-8")
        program.chmod(0o700)
        sent = folder / "sent"
        stopped = ""
        with mock.patch.dict(os.environ, {"PATH": f"{folder / 'bin'}{os.pathsep}{os.environ['PATH']}", "STAND_IN_STATE": str(sent)}):
            try:
                with server(folder):
                    stopped = "not stopped"
            except SystemExit as error:
                stopped = str(error)
        statements = [line.split(" -c ", 1)[-1] for line in sent.read_text(encoding="utf-8").splitlines()]
        return {
            "the suite stops and names the folder that answered": "not the disposable server" in stopped and "/of/another/server/data" in stopped,
            "nothing but the question was sent": statements == ["SHOW data_directory"],
        }


def cases(state: Rehearsal) -> dict[str, Callable[[], Checks]]:
    """Every case in rehearsal order: a later case uses what an earlier one made."""
    ordered = [
        state.case_the_backup_scripts_make_one_set_before_and_one_after_the_migration,
        state.case_the_named_set_is_fetched_although_a_newer_set_exists,
        state.case_a_named_set_with_no_completion_marker_is_refused,
        state.case_a_damaged_named_set_is_refused_without_a_fallback,
        state.case_a_folder_that_is_not_empty_is_refused_before_anything_is_read,
        state.case_a_folder_that_does_not_exist_is_refused,
        state.case_a_run_id_in_another_form_is_refused,
        state.case_the_restored_backup_passes_the_before_check,
        state.case_a_database_that_was_not_migrated_fails_the_migrated_check,
        state.case_a_revision_without_its_column_fails,
        state.case_a_column_of_another_shape_fails,
        state.case_the_migrated_database_passes_against_the_untouched_one,
        state.case_a_migrated_database_fails_the_before_check,
        state.case_the_old_revision_with_the_new_column_fails_the_before_check,
        state.case_a_reference_that_is_not_untouched_fails,
        state.case_a_changed_core_revision_fails,
        state.case_a_lost_user_row_fails,
        state.case_a_database_that_does_not_exist_fails_the_check,
        state.case_a_rehearsal_on_the_named_backup_passes_and_leaves_nothing,
        state.case_a_rehearsal_on_a_database_of_the_prior_image_passes_without_a_fetch,
        state.case_the_dump_is_copied_from_a_private_folder,
        state.case_every_container_is_disposable_and_has_no_network_of_its_own,
        state.case_every_command_targets_an_id_that_docker_run_returned,
        state.case_every_rehearsal_generates_its_own_names,
        state.case_a_fetch_that_fails_starts_no_container,
        state.case_a_backup_that_is_already_migrated_is_refused_before_any_airflow_command,
        state.case_a_restore_that_fails_removes_the_container_and_the_folder,
        state.case_a_migration_that_fails_removes_both_containers,
        state.case_a_migration_that_moves_the_revision_without_the_column_is_refused,
        state.case_a_migration_that_does_nothing_is_refused,
        state.case_a_prior_image_that_cannot_run_on_the_backup_fails_the_rehearsal,
        state.case_a_prior_image_that_accepts_the_migrated_database_fails_the_rehearsal,
        state.case_a_refusal_for_another_reason_fails_the_rehearsal,
        state.case_a_prior_image_that_migrates_the_migrated_database_fails_the_rehearsal,
        state.case_a_docker_run_that_returns_no_id_names_the_container_and_touches_none,
        state.case_a_removal_that_fails_ends_nonzero_and_names_the_id,
        state.case_a_removal_that_only_reports_success_is_caught_by_the_inspect,
        state.case_a_docker_that_cannot_answer_is_not_taken_as_absence,
        state.case_an_airflow_container_that_cannot_be_removed_stops_the_rehearsal,
        state.case_connection_settings_of_the_caller_do_not_reach_any_command,
        state.case_a_service_of_the_caller_does_not_send_sql_to_another_server,
        state.case_a_server_that_is_not_the_disposable_one_stops_the_suite_before_any_change,
    ]
    if len(ordered) != sum(name.startswith("case_") for name in vars(Rehearsal)):
        raise SystemExit("a case_ method is missing from cases")
    return {case.__name__.removeprefix("case_"): case for case in ordered}


def main() -> int:
    """Run every case on one disposable server, save the outcomes and return 1 when any check failed."""
    if os.environ.get("PG_BIN"):
        os.environ["PATH"] = os.environ["PG_BIN"] + os.pathsep + os.environ["PATH"]
    results: dict[str, Any] = {}
    work = Path(tempfile.mkdtemp(prefix="hai_amr_"))
    try:
        with server(work):
            for name, case in cases(Rehearsal(work)).items():
                try:
                    results[name] = case()
                except (AssertionError, LookupError, OSError, ValueError, ImportError, StopIteration) as error:
                    results[name] = {f"the case ended with {type(error).__name__}: {error}": False}
    finally:
        shutil.rmtree(work)
    passed = bool(results) and all(all(checks.values()) for checks in results.values())
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"report_{stamp}.json").write_text(json.dumps({"run_at_utc": stamp, "results": results, "passed": passed}, indent=2) + "\n", encoding="utf-8")
    for name, checks in results.items():
        failed = [check_name for check_name, ok in checks.items() if not ok]
        sys.stdout.write(f"{'PASS' if not failed else 'FAIL'} {name}{': ' + '; '.join(failed) if failed else ''}\n")
    sys.stdout.write(f"{sum(all(checks.values()) for checks in results.values())} of {len(results)} cases passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
