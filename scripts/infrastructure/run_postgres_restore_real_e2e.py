"""Prove the dump, upload, fetch and restore scripts against a real scratch PostgreSQL server: dump it, wipe it, restore it and compare.

This is a heavy run for the lead, outside a sandbox that refuses Unix sockets. It needs the PostgreSQL 17 programs ``postgres``, ``initdb``,
``pg_isready``, ``psql``, ``pg_dump``, ``pg_restore`` and ``pgbench`` on PATH (``PG_BIN`` names a folder that holds them first). It starts no container and
calls no Docker.

The runner changes only a disposable server that it starts itself (``server``): a new cluster in a private temporary folder, with the superuser and
database ``polaris``, listening on a Unix socket in that folder only. Every command of the run gets an allowed list of connection settings and nothing
else: the socket folder, its port, the superuser and the database (``connection``). Every libpq setting of the caller's shell (``PGHOSTADDR``,
``PGSERVICE``, ``PGSERVICEFILE``, ``PGOPTIONS`` and the others) is dropped, so none can send a command to another server. The data folder of that
cluster is the marker of the run: the runner made the folder. What each session checks:

- ``server`` asks for the data folder in one session before the first change and creates the database ``polaris`` in a session that checks it first.
- Every ``psql`` session of the runner checks its server in that session before its statement and runs nothing else when another server answers. A session of
  ``psql`` checks the data folder (``GUARD``), and so does the session that holds a lock while it runs a script (``databases_script_under_a_lock``). The
  sessions of ``service_session`` check the identifier of the cluster (``CLUSTER_GUARD``), because the limited account may not read the data folder and may
  read the identifier with no right of its own. ``initdb`` gives every cluster another identifier. A session that checks the data folder reads it just before.
- Before each reviewed script, one session of the runner checks it. The scripts run with ``sh -e``, as the task definitions run them, and with the allowed
  list only. Every ``psql`` session of ``pg_databases.sh`` (the roles session and each statement) checks the data folder in that session first
  (``PG_REQUIRE_DATA_DIRECTORY``), so the first refusal stops the script.
- The ``pg_restore`` sessions of ``pg_databases.sh``, the ``pg_dump`` sessions of ``pg_backup_dump.sh`` and of ``prove_the_limited_account``, the
  ``pg_isready`` probe and the sessions of ``pgbench`` cannot run either check: they reach only the private socket through the allowed list. ``pg_restore``
  writes only into a database that a checked session created or found empty, and the sessions of ``pgbench`` send no statement before one is refused.

What the run made goes with the server: the runner stops it and removes the folder at the end. ``postgres_restore_real_cases`` proves that settings of the
caller, another server that answers and a later session that reaches another server change nothing, and that no case touches the caller's restore or backup
folder.

Steps: the reviewed ``pg_databases.sh`` creates the roles and empty databases. The runner seeds its table in each database under the intended owner
(``airflow``, ``mlflow``, ``mlflow`` and ``polaris_service``, whose table is in ``polaris_schema``) and asserts the owners. ``pg_backup_dump.sh`` dumps each
database once and ``pg_backup_upload.py`` uploads the set to a stand-in S3 bucket. The runner hashes the column definitions and the content of every row,
drops the databases and the polaris table, and ``pg_restore_fetch.py`` with ``pg_databases.sh`` restore them. The runner compares every hash and the owners. A
second run of ``pg_databases.sh`` must leave everything as it is. The first setup owes no catalog recovery, the restore owes one under a new ID, the second
run prints the same ID, a later restore of one lost database owes another one and no dump holds the table of that ID. A setup with restore off leaves the
databases as they are and creates a missing one empty. A refused restore that shows no restored data puts the former ID back, or none when none was owed.
A second part proves the limited account ``polaris_service`` on a new disposable server (``prove_the_limited_account``): the fresh server, tables that the
administrator owns, a dump from before and after the owner change, a second run, a blocked lock, a role with more rights and every access that the account
must not have.
Only S3 is a stand-in (``postgres_backup_fakes.StandInS3``): PostgreSQL and its client programs are real. SQL text is fixed; the table name reaches it as a
psql variable.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

from scripts.infrastructure.case_cleanup import cleaned_up, exit_code, launched, refused, work_folder
from scripts.infrastructure.postgres_backup_fakes import BUCKET, StandInS3, upload
from scripts.infrastructure.run_postgres_backup_e2e import SCRIPTS, load
from scripts.process import run_command, start

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "data" / "e2e" / "postgres_restore_real"
DATABASES = ("polaris", "airflow", "mlflow", "mlflow_auth")
SUPERUSER = "polaris"
OWNERS = {"polaris": None, "airflow": "airflow", "mlflow": "mlflow", "mlflow_auth": "mlflow"}
TABLE = f"restore_proof_{uuid.uuid4().hex[:8]}"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")
ROWS = 50
START_SECONDS = 30
SEED = (
    'CREATE TABLE :"space".:"tbl" (id int PRIMARY KEY, label text NOT NULL, amount numeric(10, 2), note text, seen_at timestamptz);\n'
    "INSERT INTO :\"space\".:\"tbl\" SELECT g, current_database() || '-' || g, g * 1.25, CASE WHEN g % 7 = 0 THEN NULL ELSE 'ünï-' || g || E'\\ttab' END, "
    "timestamptz '2026-01-01 00:00:00+00' + g * interval '1 hour' FROM generate_series(1, 50) g;\n"
)
CONTENT_SQL = "SELECT md5(coalesce(string_agg(t::text, E'\\n' ORDER BY t::text), '')) || ':' || count(*) FROM :\"space\".:\"tbl\" t;"
COLUMNS_SQL = (
    "SELECT md5(string_agg(column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(numeric_precision::text, '') || ',' || "
    "coalesce(numeric_scale::text, ''), ';' ORDER BY ordinal_position)) FROM information_schema.columns WHERE table_schema = :'space' AND table_name = :'tbl';"
)
MONITOR_SQL = (
    "SELECT pg_has_role('postgres_exporter', 'pg_monitor', 'member')::text::char(1) || ':' || rolconnlimit || ':' || rolcanlogin::text::char(1) "
    "FROM pg_roles WHERE rolname = 'postgres_exporter';"
)
OWNER_SQL = "SELECT tableowner FROM pg_tables WHERE schemaname = :'space' AND tablename = :'tbl';"
RECORD_SQL = "SELECT id FROM public.catalog_recovery_owed;"
SERVICE = "polaris_service"
TABLE_OWNERS = {name: owner or SERVICE for name, owner in OWNERS.items()}
POLARIS_SCHEMA = "polaris_schema"
SESSION_LIMIT = 50
# What the bootstrap of Polaris does with its schema: tables, an index and comments that repeat safely, then rows.
BOOTSTRAP_SQL = (
    "CREATE TABLE IF NOT EXISTS entities (id bigserial PRIMARY KEY, name text NOT NULL); CREATE TABLE IF NOT EXISTS grant_records (id bigint PRIMARY KEY); "
    "CREATE INDEX IF NOT EXISTS entities_by_name ON entities (name); COMMENT ON TABLE entities IS 'the entities'; "
    "INSERT INTO entities (name) VALUES ('kept');"
)
UPGRADE_SQL = " ALTER TABLE entities ADD COLUMN note text; DELETE FROM grant_records;"
SCHEMA_OWNERS_SQL = (
    "SELECT string_agg(DISTINCT owner, ',') FROM (SELECT relowner::regrole::text AS owner FROM pg_class WHERE relnamespace = 'polaris_schema'::regnamespace "
    "UNION ALL SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = 'polaris_schema') found;"
)
# Every row version of the schema: a setup that changes nothing leaves the same list.
SCHEMA_ROWS_SQL = (
    "SELECT md5(string_agg(found, ',' ORDER BY found)) FROM (SELECT oid || ':' || xmin AS found FROM pg_class "
    "WHERE relnamespace = 'polaris_schema'::regnamespace UNION ALL SELECT oid || ':' || xmin FROM pg_namespace WHERE nspname = 'polaris_schema') rows;"
)
ROLE_SQL = (
    "SELECT concat_ws(',', rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolconnlimit) FROM pg_roles "
    "WHERE rolname = 'polaris_service';"
)
LIMITED_ROLE = f"t,f,f,f,f,f,{SESSION_LIMIT}"
OWED = re.compile(r"postgres_databases: setup complete, catalog recovery owed (none|[0-9a-f-]{36})")
# Every libpq setting is PG and then a letter; the settings of the project (PG_BIN, PG_DATABASES and others) have an underscore there.
LIBPQ_SETTING = re.compile(r"PG[A-Za-z]")


# Opens and closes a psql session that changes the disposable server: the statement runs only when the server that answers keeps its data in the folder
# that the psql variable disposable_data names, checked in that same session.
GUARD = "SELECT current_setting('data_directory') = :'disposable_data' AS on_the_disposable_server \\gset\n\\if :on_the_disposable_server\n"
GUARD_END = (
    "\n\\else\nDO $$BEGIN RAISE EXCEPTION 'the server that answered is not the disposable server of this run; the statement did not run'; END$$;\n\\endif\n"
)
# As GUARD, for a session of any account: the server that answers must be the cluster that the psql variable disposable_cluster names.
CLUSTER_GUARD = "SELECT system_identifier = :'disposable_cluster' AS on_the_disposable_server FROM pg_control_system() \\gset\n\\if :on_the_disposable_server\n"


class Refused(Exception):
    """A command failed, or the server that answered is not the disposable server of the run."""


class Disposable(NamedTuple):
    """The disposable server of the run: the folder of its Unix socket and its data folder, the marker that every psql session checks."""

    socket: Path
    data: Path


def connection(server_of_run: Disposable) -> dict[str, str]:
    """The allowed list of connection settings: the only ones that any command of the run gets."""
    return {"PGHOST": str(server_of_run.socket), "PGPORT": "5432", "PGUSER": SUPERUSER, "PGDATABASE": "polaris"}


def command_environment(server_of_run: Disposable, settings: dict[str, str] | None = None) -> dict[str, str]:
    """The environment of a command: the caller's and the command's own settings without any libpq setting, then the allowed connection settings."""
    merged = {**os.environ, **(settings or {})}
    return {**{name: value for name, value in merged.items() if not LIBPQ_SETTING.match(name)}, **connection(server_of_run)}


def psql(server_of_run: Disposable, database: str, statement: str, **variables: str) -> str:
    """Run fixed SQL text on a database of the disposable server, after the guard; ``tbl`` is always the proof table and ``space`` its schema, other
    variables are named by the caller and reach the text as psql variables."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as handle:
        handle.write(GUARD + statement + GUARD_END)
    named = {"tbl": TABLE, "space": POLARIS_SCHEMA if database == "polaris" else "public", **variables, "disposable_data": str(server_of_run.data)}
    arguments = ["-X", "-q", "-v", "ON_ERROR_STOP=1", *[item for key, value in named.items() for item in ("-v", f"{key}={value}")]]
    result = run_command("psql", [*arguments, "-At", "-d", database, "-f", handle.name], env=command_environment(server_of_run), timeout=60)
    Path(handle.name).unlink(missing_ok=True)
    if result.returncode != 0:
        raise Refused(f"psql failed on {database}: {result.stderr.strip()[:200]}")
    return result.stdout.strip()


def require_the_disposable_server(server_of_run: Disposable) -> str:
    """Refuse unless the server that answers keeps its data in the run's own folder; returns the identifier of its cluster. Runs before each reviewed script
    and before each session that checks the identifier."""
    identifier = psql(server_of_run, "postgres", "SELECT system_identifier FROM pg_control_system();")
    if not identifier.isdigit():
        raise Refused("the disposable server did not answer the check")
    return identifier


@contextlib.contextmanager
def server(folder: Path) -> Iterator[None]:
    """A new PostgreSQL cluster in ``folder``, on a Unix socket in ``folder`` only, with the superuser and database ``polaris`` of the services stack. Every
    libpq setting of the caller leaves the environment first, so that no command can reach a server that the caller's shell names."""
    own = Disposable(socket=folder, data=folder / "data")
    for name in [name for name in os.environ if LIBPQ_SETTING.match(name)]:
        del os.environ[name]
    os.environ.update({**connection(own), "LC_ALL": "C"})
    created = run_command("initdb", ["-D", str(own.data), "-A", "trust", "-U", SUPERUSER, "-E", "UTF8", "--no-sync"], timeout=120)
    if created.returncode != 0:
        raise SystemExit(f"initdb failed: {created.stderr.strip()[:300]}")
    program = shutil.which("postgres")
    if program is None:
        raise SystemExit("postgres is not on PATH; set PG_BIN")
    quiet = ["-c", "listen_addresses=", "-c", "log_min_messages=panic", "-c", "log_min_error_statement=panic", "-c", "fsync=off"]
    with cleaned_up() as at_end:
        command = [program, "-D", str(own.data), "-k", str(folder), *quiet]
        process = launched(at_end, "the disposable server", lambda: start(command, cwd=folder, env=None, new_session=True), START_SECONDS, signal.SIGINT)
        deadline = time.monotonic() + START_SECONDS
        while run_command("pg_isready", ["-d", "postgres"], timeout=15).returncode != 0:
            if process.poll() is not None or time.monotonic() > deadline:
                raise SystemExit(f"the disposable server did not accept a connection within {START_SECONDS} seconds")
            time.sleep(0.2)
        asked = run_command("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-At", "-d", "postgres", "-c", "SHOW data_directory"], timeout=60)
        reached = asked.stdout.strip()
        if asked.returncode != 0:
            raise SystemExit(f"the disposable server did not name its data folder: {asked.stderr.strip()[:300]}")
        if reached != str(own.data):
            raise SystemExit(f"the server that answered is not the disposable server: its data folder is {reached}, not {own.data}; nothing was changed")
        psql(own, "postgres", "CREATE DATABASE polaris;")
        yield


def databases_script(server_of_run: Disposable, environment: dict[str, str]) -> tuple[int, str]:
    """Run ``pg_databases.sh`` against the disposable server; every psql session of the script checks the data folder itself (``PG_REQUIRE_DATA_DIRECTORY``)."""
    require_the_disposable_server(server_of_run)
    settings = {**environment, "PG_REQUIRE_DATA_DIRECTORY": str(server_of_run.data)}
    result = run_command("sh", ["-e", "pg_databases.sh"], cwd=SCRIPTS, env=command_environment(server_of_run, settings), timeout=300)
    return result.returncode, result.stdout + result.stderr


def dump_script(server_of_run: Disposable, environment: dict[str, str]) -> tuple[int, str]:
    """Run one pass of ``pg_backup_dump.sh`` against the disposable server."""
    require_the_disposable_server(server_of_run)
    result = run_command("sh", ["-e", "pg_backup_dump.sh"], cwd=SCRIPTS, env=command_environment(server_of_run, environment), timeout=300)
    return result.returncode, result.stdout + result.stderr


def owed(output: str) -> str:
    """The owed recovery ID, or ``none``, of the closing line of a setup; an empty text when it printed no such line."""
    found = [match.group(1) for match in map(OWED.fullmatch, output.splitlines()) if match]
    return found[-1] if found else ""


def seed(server_of_run: Disposable, name: str) -> None:
    """Create the proof table in a database under its intended owner and fill it."""
    psql(server_of_run, name, 'SET ROLE :"owner";\n' + SEED, owner=TABLE_OWNERS[name])


def snapshot(server_of_run: Disposable) -> dict[str, dict[str, str]]:
    """Per database: the owner of the table, the hash of its column definitions and the hash and count of its rows."""
    return {
        name: {
            "owner": psql(server_of_run, name, OWNER_SQL),
            "columns": psql(server_of_run, name, COLUMNS_SQL),
            "content": psql(server_of_run, name, CONTENT_SQL),
        }
        for name in DATABASES
    }


def main() -> int:
    if os.environ.get("PG_BIN"):
        os.environ["PATH"] = os.environ["PG_BIN"] + os.pathsep + os.environ["PATH"]
    if not IDENTIFIER.fullmatch(TABLE):
        raise Refused("the proof table name is not a plain identifier")
    results: dict[str, bool] = {}
    for part in (prove, prove_the_limited_account):
        with work_folder("pg_real_e2e_") as work, server(work):
            results |= part(Disposable(socket=work, data=work / "data"), work)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"report_{stamp}.json").write_text(
        json.dumps({"run_at_utc": stamp, "results": results, "passed": all(results.values())}, indent=2, sort_keys=True) + "\n"
    )
    for name, ok in results.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}\n")
    return 0 if all(results.values()) else 1


def setup_environment(restore: Path) -> dict[str, str]:
    """The settings of ``pg_databases.sh`` with restore on and synthetic passwords."""
    return {
        "PG_DATABASES": " ".join(f"{name}:{OWNERS[name] or SUPERUSER}" for name in DATABASES),
        "PG_ROLES": "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD mlflow:MLFLOW_DB_PASSWORD postgres_exporter:POSTGRES_EXPORTER_PASSWORD",
        "AIRFLOW_DB_PASSWORD": "synthetic-airflow-value",
        "MLFLOW_DB_PASSWORD": "synthetic-mlflow-value",
        "POLARIS_DB_PASSWORD": "synthetic-polaris-value",
        "POSTGRES_EXPORTER_PASSWORD": "synthetic-exporter-value",
        "RESET_SCHEMAS": "polaris_schema",
        "RESTORE_DIR": str(restore),
        "RESTORE_SECONDS": "300",
    }


def prove(server_of_run: Disposable, work: Path) -> dict[str, bool]:
    """The proof on the disposable server: set up, seed, dump, upload, wipe, fetch, restore, compare and set up again; returns each named result."""
    restore, backup = work / "restore", work / "backup"
    restore.mkdir()
    backup.mkdir()
    environment = setup_environment(restore)
    results: dict[str, bool] = {}
    off = {**environment, "RESTORE_DIR": ""}  # restore is off

    def names() -> list[str]:
        """The names of the databases of the server."""
        return psql(server_of_run, "postgres", "SELECT datname FROM pg_database ORDER BY 1;").splitlines()

    code, output = databases_script(server_of_run, off)
    results["the first setup, with restore off, creates the roles and empty databases"] = (
        code == 0 and "restore is off" in output and set(DATABASES) <= set(names())
    )
    results["a setup without a restore owes no catalog recovery"] = owed(output) == "none"
    for name in DATABASES:
        seed(server_of_run, name)
    before = snapshot(server_of_run)
    results["every table is owned by its intended owner before the dump"] = {name: row["owner"] for name, row in before.items()} == {
        "polaris": "polaris_service",
        "airflow": "airflow",
        "mlflow": "mlflow",
        "mlflow_auth": "mlflow",
    }
    results["every table holds its rows"] = all(row["content"].endswith(f":{ROWS}") for row in before.values())
    dump_env = {
        "PG_DATABASES": " ".join(DATABASES),
        "BACKUP_DIR": str(backup),
        "PG_BACKUP_ONCE": "1",
        "BACKUP_FIRST_DELAY_SECONDS": "0",
        "DUMP_SECONDS": "300",
    }
    code, output = dump_script(server_of_run, dump_env)
    results["the dump step leaves one ready set"] = code == 0 and len(list(backup.glob("*.ready"))) == 1
    client = StandInS3()
    results["the upload step writes the set and the marker"] = upload(load("pg_backup_upload"), backup, client, tuple(DATABASES)) == 0 and any(
        "/complete/" in key for key in client.objects
    )
    for name in ("airflow", "mlflow", "mlflow_auth"):
        psql(server_of_run, "postgres", 'DROP DATABASE :"db";', db=name)
    psql(server_of_run, "polaris", 'DROP TABLE :"space".:"tbl";')
    fetched = load("pg_restore_fetch").run(BUCKET, list(DATABASES), restore, client, lambda: 0.0)
    whole = (restore / "polaris.dump").read_bytes()
    (restore / "polaris.dump").write_bytes(whole[: len(whole) * 3 // 4])
    code, output = databases_script(server_of_run, environment)
    results["a refused restore of polaris shows no restored data"] = code == 1 and "restore refused: database polaris" in output and "airflow" not in names()
    results["a refused restore that shows nothing leaves the record empty"] = psql(server_of_run, "postgres", RECORD_SQL) == ""
    (restore / "polaris.dump").write_bytes(whole)
    code, output = databases_script(server_of_run, environment)
    results["the fetch and the restore succeed"] = fetched == 0 and code == 0 and "restored database" in output
    first = owed(output)
    results["the restore owes a catalog recovery"] = first not in ("", "none")
    after = snapshot(server_of_run)
    results["every table has its column definitions back"] = {name: row["columns"] for name, row in after.items()} == {
        name: row["columns"] for name, row in before.items()
    }
    results["every table has its row contents back"] = {name: row["content"] for name, row in after.items()} == {
        name: row["content"] for name, row in before.items()
    }
    results["every table has its owner back"] = {name: row["owner"] for name, row in after.items()} == {name: row["owner"] for name, row in before.items()}
    results["the monitoring role has pg_monitor, its connection limit and a login"] = psql(server_of_run, "postgres", MONITOR_SQL) == "t:3:t"
    results["no temporary database stays"] = psql(server_of_run, "postgres", "SELECT count(*) FROM pg_database WHERE datname LIKE '%\\_\\_restore'") == "0"
    for name in DATABASES:
        psql(server_of_run, name, 'INSERT INTO :"space".:"tbl" (id, label) VALUES (1000, \'kept\');')
    code, output = databases_script(server_of_run, environment)
    results["a second setup leaves databases with data as they are"] = (
        code == 0
        and output.count("left as it is") == len(DATABASES)
        and all(psql(server_of_run, name, 'SELECT count(*) FROM :"space".:"tbl" WHERE id = 1000;') == "1" for name in DATABASES)
    )
    results["a setup without a restore prints the same owed ID"] = owed(output) == first
    code, output = dump_script(server_of_run, dump_env)
    dumps = [path for folder in backup.glob("*.ready") for path in folder.glob("*.dump")]
    listed = [run_command("pg_restore", ["--list", str(path)], timeout=60) for path in dumps]
    results["no dump holds the table of the owed ID"] = (
        code == 0 and bool(dumps) and all(item.returncode == 0 and "catalog_recovery_owed" not in item.stdout for item in listed)
    )
    code, output = databases_script(server_of_run, off)
    results["a setup with restore off prints the same owed ID"] = code == 0 and owed(output) == first
    psql(server_of_run, "polaris", 'DROP TABLE :"space".:"tbl";')
    load("pg_restore_fetch").run(BUCKET, list(DATABASES), restore, client, lambda: 0.0)
    (restore / "polaris.dump").write_bytes(whole[: len(whole) * 3 // 4])
    code, output = databases_script(server_of_run, environment)
    results["a later refused restore that shows nothing puts the former ID back"] = (
        code == 1 and "restore refused: database polaris" in output and psql(server_of_run, "postgres", RECORD_SQL) == first
    )
    psql(server_of_run, "postgres", 'DROP DATABASE :"db";', db="mlflow")
    fetched = load("pg_restore_fetch").run(BUCKET, list(DATABASES), restore, client, lambda: 0.0)
    code, output = databases_script(server_of_run, environment)
    results["a later restore owes another catalog recovery"] = fetched == 0 and code == 0 and owed(output) not in ("", "none", first)
    return results


def service_session(server_of_run: Disposable, database: str, statement: str) -> tuple[bool, str]:
    """Run fixed SQL text as ``polaris_service`` after the check of the cluster in that session; returns whether it passed and what the server said."""
    cluster = require_the_disposable_server(server_of_run)
    environment = {**command_environment(server_of_run), "PGUSER": SERVICE, "PGOPTIONS": "-c search_path=polaris_schema"}
    arguments = ["-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-v", f"disposable_cluster={cluster}", "-d", database]
    result = run_command("psql", arguments, env=environment, input_text=CLUSTER_GUARD + statement + GUARD_END, timeout=60)
    return result.returncode == 0, (result.stdout + result.stderr).strip()


def sessions_past_the_limit(server_of_run: Disposable, work: Path) -> tuple[int, str]:
    """Open one session more than the limit of ``polaris_service`` at the same time, in one ``pgbench``: it makes all its connections one after the other
    before its first statement and ends at the first one that is refused. Returns its exit code and what it printed."""
    require_the_disposable_server(server_of_run)
    script = work / "no_statement_runs.sql"
    script.write_text("SELECT 1;\n", encoding="utf-8")
    arguments = ["-n", "-c", str(SESSION_LIMIT + 1), "-t", "1", "-f", str(script), "polaris"]
    result = run_command("pgbench", arguments, env={**command_environment(server_of_run), "PGUSER": SERVICE}, timeout=120)
    return result.returncode, result.stdout + result.stderr


def databases_script_under_a_lock(server_of_run: Disposable, environment: dict[str, str]) -> tuple[int, str]:
    """Run ``pg_databases.sh`` while the administrator holds a lock on a table of the schema. One ``psql`` session checks the data folder, takes the lock in
    a transaction, runs the script itself and then ends the transaction: the lock is held from before the script until after it, and the session and the
    script are one command. Returns the exit code of the script and everything it printed; refuses when the session did not reach its end."""
    settings = {**environment, "PG_REQUIRE_DATA_DIRECTORY": str(server_of_run.data)}
    text = server_of_run.socket / "under_a_lock.sql"
    lock = "BEGIN;\nLOCK TABLE polaris_schema.grant_records IN ACCESS SHARE MODE;\n\\! sh -e pg_databases.sh\n\\echo :SHELL_EXIT_CODE\nROLLBACK;"
    text.write_text(GUARD + lock + GUARD_END, encoding="utf-8")
    arguments = ["-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-v", f"disposable_data={server_of_run.data}", "-d", "polaris", "-f", str(text)]
    result = run_command("psql", arguments, cwd=SCRIPTS, env=command_environment(server_of_run, settings), timeout=360)
    *printed, code = result.stdout.splitlines() or [""]
    if result.returncode != 0 or not code.isdigit():
        raise Refused(f"the session that holds the lock ended with exit code {result.returncode}: {result.stderr.strip()[-300:]}")
    return int(code), "\n".join([*printed, result.stderr])


def refused_accesses(server_of_run: Disposable) -> dict[str, bool]:
    """Every access that ``polaris_service`` must not have, each refused for its own reason."""
    refused: dict[str, bool] = {}

    def check(label: str, database: str, statement: str, reason: str) -> None:
        passed, said = service_session(server_of_run, database, statement)
        refused[f"as polaris_service, refused: {label}"] = not passed and reason in said

    check("a connection to the database postgres", "postgres", "SELECT 1;", 'permission denied for database "postgres"')
    psql(server_of_run, "postgres", "GRANT CONNECT ON DATABASE postgres TO polaris_service;")
    for label, statement, reason in (
        ("a read of the owed ID", "SELECT id FROM public.catalog_recovery_owed;", "permission denied for table"),
        ("a new owed ID", "INSERT INTO public.catalog_recovery_owed (id) VALUES (gen_random_uuid());", "permission denied for table"),
        ("a change of the owed ID", "UPDATE public.catalog_recovery_owed SET id = gen_random_uuid();", "permission denied for table"),
        ("a removal of the owed ID", "DELETE FROM public.catalog_recovery_owed;", "permission denied for table"),
        ("an emptied record table", "TRUNCATE public.catalog_recovery_owed;", "permission denied for table"),
        ("a dropped record table", "DROP TABLE public.catalog_recovery_owed;", "must be owner of table"),
        ("a new table beside the record", "CREATE TABLE public.mine (id int);", "permission denied for schema public"),
    ):
        check(label, "postgres", statement, reason)
    psql(server_of_run, "postgres", "REVOKE CONNECT ON DATABASE postgres FROM polaris_service;")
    check("the superuser attribute", "polaris", "ALTER ROLE polaris_service SUPERUSER;", "permission denied to alter role")
    check("a new role", "polaris", "CREATE ROLE mine;", "permission denied to create role")
    check("a new database", "polaris", "CREATE DATABASE mine;", "permission denied to create database")
    check("the role of the administrator", "polaris", "SET ROLE polaris;", "permission denied to set role")
    check("a program on the server", "polaris", "COPY (SELECT 1) TO PROGRAM 'cat';", "permission denied to COPY")
    check("a read of an airflow table", "airflow", "SELECT count(*) FROM public.airflow_rows;", "permission denied for table")
    return refused


def prove_the_limited_account(server_of_run: Disposable, work: Path) -> dict[str, bool]:
    """The proof of the account ``polaris_service`` on a new disposable server; returns each named result."""
    restore = work / "restore"
    restore.mkdir()
    environment = setup_environment(restore)
    off = {**environment, "RESTORE_DIR": ""}
    results: dict[str, bool] = {}

    def schema_owners() -> str:
        """Every owner of the schema and of the relations in it."""
        return psql(server_of_run, "polaris", SCHEMA_OWNERS_SQL)

    def dump(name: str) -> bytes:
        """A dump of the database ``polaris`` as the backup writes it."""
        require_the_disposable_server(server_of_run)
        path = work / name
        done = run_command("pg_dump", ["--format=custom", f"--file={path}", "--dbname=polaris"], env=command_environment(server_of_run), timeout=60)
        if done.returncode != 0:
            raise Refused(f"pg_dump failed: {done.stderr.strip()[:200]}")
        return path.read_bytes()

    code, output = databases_script(server_of_run, off)
    results["a fresh server gives the account its empty schema and its limited attributes"] = (
        code == 0 and owed(output) == "none" and schema_owners() == SERVICE and psql(server_of_run, "postgres", ROLE_SQL) == LIMITED_ROLE
    )
    passed, said = service_session(server_of_run, "polaris", BOOTSTRAP_SQL * 2 + UPGRADE_SQL)
    results[f"the account can bootstrap and use its schema{'' if passed else ': ' + said[:200]}"] = passed
    if not passed:
        return results  # every later step reads the tables of the bootstrap
    psql(server_of_run, "airflow", "CREATE TABLE public.airflow_rows (id int);")

    psql(server_of_run, "polaris", "REASSIGN OWNED BY polaris_service TO polaris;")
    psql(server_of_run, "postgres", "ALTER ROLE polaris_service SUPERUSER CREATEDB CREATEROLE REPLICATION BYPASSRLS CONNECTION LIMIT -1;")
    psql(server_of_run, "postgres", "GRANT CONNECT, TEMPORARY ON DATABASE postgres TO PUBLIC;")
    old = dump("old.dump")
    before = schema_owners()
    code, output = databases_script(server_of_run, off)
    results["a volume whose tables belong to the administrator changes them all"] = before == SUPERUSER and code == 0 and schema_owners() == SERVICE
    results["a role that got more attributes loses them on the next start"] = psql(server_of_run, "postgres", ROLE_SQL) == LIMITED_ROLE
    results["no password reaches the output"] = "synthetic-" not in output
    rows = psql(server_of_run, "polaris", SCHEMA_ROWS_SQL)
    code, output = databases_script(server_of_run, off)
    results["a second setup changes nothing in the schema"] = code == 0 and psql(server_of_run, "polaris", SCHEMA_ROWS_SQL) == rows
    results["the administrator still reads the tables, so an older version can run"] = (
        psql(server_of_run, "polaris", "SELECT count(*) FROM polaris_schema.entities;") == "2"
    )

    new = dump("new.dump")
    last = ""
    for label, content in (("from before the change", old), ("from after the change", new)):
        psql(server_of_run, "polaris", "DROP SCHEMA polaris_schema CASCADE;")
        (restore / "polaris.dump").write_bytes(content)
        code, output = databases_script(server_of_run, environment)
        kept = service_session(server_of_run, "polaris", "SELECT count(*) FROM entities WHERE name = 'kept';")
        results[f"a restored dump {label} belongs to the account and owes a recovery"] = (
            code == 0
            and "restored database polaris in place" in output
            and schema_owners() == SERVICE
            and kept == (True, "2")
            and owed(output) not in ("", "none", last)
        )
        last = owed(output)

    results |= refused_accesses(server_of_run)
    code, output = sessions_past_the_limit(server_of_run, work)
    results[f"as polaris_service, refused: session {SESSION_LIMIT + 1}"] = (
        refused(code, output, 1, f"pgbench: error: could not create connection for client {SESSION_LIMIT}")
        and 'too many connections for role "polaris_service"' in output
    )

    for label, change, undo, words in (
        ("the account is a member of another role", "GRANT airflow TO polaris_service;", "REVOKE airflow FROM polaris_service;", "has more rights"),
        (
            "the account may connect to postgres",
            "GRANT CONNECT ON DATABASE postgres TO polaris_service;",
            "REVOKE CONNECT ON DATABASE postgres FROM polaris_service;",
            "has more rights",
        ),
        (
            "the schema holds a view of the administrator",
            "CREATE VIEW polaris_schema.look AS SELECT 1 AS one;",
            "DROP VIEW polaris_schema.look;",
            "1 object(s) of polaris_schema",
        ),
    ):
        psql(server_of_run, "polaris", change)
        code, output = databases_script(server_of_run, off)
        results[f"{label}: the setup is refused by name"] = code != 0 and words in output and owed(output) == ""
        psql(server_of_run, "polaris", undo)

    psql(server_of_run, "polaris", "REASSIGN OWNED BY polaris_service TO polaris;")
    rows = psql(server_of_run, "polaris", SCHEMA_ROWS_SQL)
    code, output = databases_script_under_a_lock(server_of_run, off)
    results["a lock that stays stops the setup by name after its deadline"] = (
        refused(code, output, 1, "postgres_databases: setup refused: polaris_schema and its tables cannot be given to polaris_service")
        and "lock timeout" in output
    )
    results["then no owner changed and no closing line is printed"] = psql(server_of_run, "polaris", SCHEMA_ROWS_SQL) == rows and owed(output) == ""
    code, output = databases_script(server_of_run, off)
    results["the next setup changes the owners and prints the owed ID"] = code == 0 and schema_owners() == SERVICE and owed(output) == last
    return results


if __name__ == "__main__":
    raise SystemExit(exit_code(main))
