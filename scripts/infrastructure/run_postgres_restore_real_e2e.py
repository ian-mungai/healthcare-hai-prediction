"""Prove the dump, upload, fetch and restore scripts against a real scratch PostgreSQL server: dump it, wipe it, restore it and compare.

This is a heavy run for the lead, outside a sandbox that refuses Unix sockets. It needs the PostgreSQL 17 programs ``postgres``, ``initdb``,
``pg_isready``, ``psql``, ``pg_dump`` and ``pg_restore`` on PATH (``PG_BIN`` names a folder that holds them first). It starts no container and calls no
Docker.

The runner changes only a disposable server that it starts itself (``server`` of ``run_airflow_migration_rehearsal_e2e``): a new cluster in a private
temporary folder, with the superuser and database ``polaris``, listening on a Unix socket in that folder only. Every command of the run gets an allowed list
of connection settings and nothing else: the socket folder, its port, the superuser and the database (``connection``). Every libpq setting of the caller's
shell (``PGHOSTADDR``, ``PGSERVICE``, ``PGSERVICEFILE``, ``PGOPTIONS`` and the others) is dropped, so none can send a command to another server. The data
folder of that cluster is the marker of the run: the runner made the folder. What each session checks:

- ``server`` asks for the data folder in one session before the first change and creates the database ``polaris`` in a session that checks it first.
- Every ``psql`` session of the runner checks the data folder in that session before its statement (``GUARD``) and runs nothing else when another server
  answers.
- Before each reviewed script, one session of the runner checks it. The scripts run with ``sh -e``, as the task definitions run them, and with the allowed
  list only. Every ``psql`` session of ``pg_databases.sh`` (the roles session and each statement) checks the data folder in that session first
  (``PG_REQUIRE_DATA_DIRECTORY``), so the first refusal stops the script.
- The ``pg_restore`` sessions of ``pg_databases.sh``, the ``pg_dump`` sessions of ``pg_backup_dump.sh`` and the ``pg_isready`` probe cannot run that
  check: they reach only the private socket through the allowed list, and ``pg_restore`` writes only into a database that a checked session created or found
  empty.

What the run made goes with the server: the runner stops it and removes the folder at the end. ``postgres_restore_real_cases`` proves that settings of the
caller, another server that answers and a later session that reaches another server change nothing, and that no case touches the caller's restore or backup
folder.

Steps: the reviewed ``pg_databases.sh`` creates the roles and empty databases. The runner seeds its table in each database under the intended owner
(``airflow``, ``mlflow``, ``mlflow`` and the superuser for ``polaris``) and asserts the owners. ``pg_backup_dump.sh`` dumps each database once and
``pg_backup_upload.py`` uploads the set to a stand-in S3 bucket. The runner hashes the column definitions and the content of every row, drops the
databases and the polaris table, and ``pg_restore_fetch.py`` with ``pg_databases.sh`` restore them. The runner compares every hash and the owners. A second
run of ``pg_databases.sh`` must leave everything as it is. The first setup owes no catalog recovery, the restore owes one under a new ID, the second run
prints the same ID, a later restore of one lost database owes another one and no dump holds the table of that ID. A setup with restore off leaves the
databases as they are and creates a missing one empty. A refused restore that shows no restored data puts the former ID back, or none when none was owed.
Only S3 is a stand-in (``postgres_backup_fakes.StandInS3``): PostgreSQL and its client programs are real. SQL text is fixed; the table name reaches it as a
psql variable.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
import tempfile
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

from scripts.infrastructure.postgres_backup_fakes import BUCKET, StandInS3, upload
from scripts.infrastructure.run_airflow_migration_rehearsal_e2e import GUARD, GUARD_END, server
from scripts.infrastructure.run_postgres_backup_e2e import SCRIPTS, load
from scripts.process import run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "data" / "e2e" / "postgres_restore_real"
DATABASES = ("polaris", "airflow", "mlflow", "mlflow_auth")
SUPERUSER = "polaris"
OWNERS = {"polaris": None, "airflow": "airflow", "mlflow": "mlflow", "mlflow_auth": "mlflow"}
TABLE = f"restore_proof_{uuid.uuid4().hex[:8]}"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")
ROWS = 50
SEED = (
    'CREATE TABLE public.:"tbl" (id int PRIMARY KEY, label text NOT NULL, amount numeric(10, 2), note text, seen_at timestamptz);\n'
    "INSERT INTO public.:\"tbl\" SELECT g, current_database() || '-' || g, g * 1.25, CASE WHEN g % 7 = 0 THEN NULL ELSE 'ünï-' || g || E'\\ttab' END, "
    "timestamptz '2026-01-01 00:00:00+00' + g * interval '1 hour' FROM generate_series(1, 50) g;\n"
)
CONTENT_SQL = "SELECT md5(coalesce(string_agg(t::text, E'\\n' ORDER BY t::text), '')) || ':' || count(*) FROM public.:\"tbl\" t;"
COLUMNS_SQL = (
    "SELECT md5(string_agg(column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(numeric_precision::text, '') || ',' || "
    "coalesce(numeric_scale::text, ''), ';' ORDER BY ordinal_position)) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = :'tbl';"
)
MONITOR_SQL = (
    "SELECT pg_has_role('postgres_exporter', 'pg_monitor', 'member')::text::char(1) || ':' || rolconnlimit || ':' || rolcanlogin::text::char(1) "
    "FROM pg_roles WHERE rolname = 'postgres_exporter';"
)
OWNER_SQL = "SELECT tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = :'tbl';"
RECORD_SQL = "SELECT id FROM public.catalog_recovery_owed;"
OWED = re.compile(r"postgres_databases: setup complete, catalog recovery owed (none|[0-9a-f-]{36})")
# Every libpq setting is PG and then a letter; the settings of the project (PG_BIN, PG_DATABASES and others) have an underscore there.
LIBPQ_SETTING = re.compile(r"PG[A-Za-z]")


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
    """Run fixed SQL text on a database of the disposable server, after the guard; ``tbl`` is always the proof table, other variables are named by the
    caller and reach the text as psql variables."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as handle:
        handle.write(GUARD + statement + GUARD_END)
    named = {"tbl": TABLE, **variables, "disposable_data": str(server_of_run.data)}
    arguments = ["-X", "-q", "-v", "ON_ERROR_STOP=1", *[item for key, value in named.items() for item in ("-v", f"{key}={value}")]]
    result = run_command("psql", [*arguments, "-At", "-d", database, "-f", handle.name], env=command_environment(server_of_run), timeout=60)
    Path(handle.name).unlink(missing_ok=True)
    if result.returncode != 0:
        raise Refused(f"psql failed on {database}: {result.stderr.strip()[:200]}")
    return result.stdout.strip()


def require_the_disposable_server(server_of_run: Disposable) -> None:
    """Refuse unless the server that answers keeps its data in the run's own folder; runs before each reviewed script."""
    if psql(server_of_run, "postgres", "SELECT 'disposable';") != "disposable":
        raise Refused("the disposable server did not answer the check")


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
    owner = OWNERS[name]
    psql(server_of_run, name, ('SET ROLE :"owner";\n' if owner else "") + SEED, owner=owner or "")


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
    work = Path(tempfile.mkdtemp(prefix="pg_real_e2e_"))
    try:
        with server(work):
            results = prove(Disposable(socket=work, data=work / "data"), work)
    finally:
        shutil.rmtree(work)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"report_{stamp}.json").write_text(
        json.dumps({"run_at_utc": stamp, "results": results, "passed": all(results.values())}, indent=2, sort_keys=True) + "\n"
    )
    for name, ok in results.items():
        sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}\n")
    return 0 if all(results.values()) else 1


def prove(server_of_run: Disposable, work: Path) -> dict[str, bool]:
    """The proof on the disposable server: set up, seed, dump, upload, wipe, fetch, restore, compare and set up again; returns each named result."""
    restore, backup = work / "restore", work / "backup"
    restore.mkdir()
    backup.mkdir()
    environment = {
        "PG_DATABASES": " ".join(f"{name}:{OWNERS[name] or SUPERUSER}" for name in DATABASES),
        "PG_ROLES": "airflow:AIRFLOW_DB_PASSWORD mlflow:MLFLOW_DB_PASSWORD postgres_exporter:POSTGRES_EXPORTER_PASSWORD",
        "AIRFLOW_DB_PASSWORD": "synthetic-airflow-value",
        "MLFLOW_DB_PASSWORD": "synthetic-mlflow-value",
        "POSTGRES_EXPORTER_PASSWORD": "synthetic-exporter-value",
        "RESET_SCHEMAS": "polaris_schema",
        "RESTORE_DIR": str(restore),
        "RESTORE_SECONDS": "300",
    }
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
        "polaris": SUPERUSER,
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
    psql(server_of_run, "polaris", 'DROP TABLE public.:"tbl";')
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
        psql(server_of_run, name, "INSERT INTO public.:\"tbl\" (id, label) VALUES (1000, 'kept');")
    code, output = databases_script(server_of_run, environment)
    results["a second setup leaves databases with data as they are"] = (
        code == 0
        and output.count("left as it is") == len(DATABASES)
        and all(psql(server_of_run, name, 'SELECT count(*) FROM public.:"tbl" WHERE id = 1000;') == "1" for name in DATABASES)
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
    psql(server_of_run, "polaris", 'DROP TABLE public.:"tbl";')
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


if __name__ == "__main__":
    raise SystemExit(main())
