"""Cases for what the Postgres monitoring role can see of the bootstrap session (review of 84b3722..7fc9030, finding 2).

The monitoring role holds ``pg_monitor``, which includes ``pg_read_all_stats``: it shows the text of other sessions' running statements. The bootstrap session
of ``infra/services/scripts/pg_databases.sh`` sends the role passwords as statements (``ALTER ROLE ... PASSWORD``), so from the second start on, when the
monitoring role exists, a statement that waits for a lock shows its password text to that role. The fix is ``SET track_activities = off`` as the first
statement of the session.

The session sets the password of every role in the same way, so both cases cover ``airflow`` and ``polaris_service``, the sign-in of the Polaris service.

The first case runs the script against a stand-in ``psql`` that records the session's SQL and requires that statement before the first password. The second
case starts a native PostgreSQL cluster on loopback with synthetic text in place of passwords, holds a row lock on one role, runs the session's SQL so that
the ``ALTER ROLE`` of that role waits, and reads ``pg_stat_activity`` as the monitoring role. A planted copy without the statement must show the text, so the
case can fail. The second case skips with a named reason when PostgreSQL is not installed.
"""

from __future__ import annotations

import shutil
import socket
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from scripts.infrastructure.postgres_backup_fakes import server
from scripts.infrastructure.run_postgres_backup_e2e import shell_environment
from scripts.process import run_command

OFF = "SET track_activities = off;"
PROBE_TEXT = "synthetic-password-probe-text"
ROLES = ("airflow", "polaris_service")
LIMIT_SECONDS = 60.0
SEARCH = (
    "/opt/homebrew/opt/postgresql@17/bin",
    "/opt/homebrew/opt/postgresql@16/bin",
    "/opt/homebrew/opt/postgresql@15/bin",
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
)
SCRIPT = r"""
set -u
dir=$(mktemp -d)
data="$dir/data"
cleanup() {
  pg_ctl -D "$data" -m immediate stop >/dev/null 2>&1
  wait 2>/dev/null
  cd /
  rm -rf "$dir"
}
trap cleanup EXIT
initdb -D "$data" -U polaris --auth=trust -E UTF8 >/dev/null 2>&1 || { echo "setup=initdb failed"; exit 0; }
pg_ctl -D "$data" -o "-p $HAI_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=$dir" -w -t 20 -l "$dir/server.log" start >/dev/null 2>&1 \
  || { echo "setup=start failed $(tail -c 300 "$dir/server.log" | tr "\n" " ")"; exit 0; }
export PGHOST=127.0.0.1 PGPORT=$HAI_PORT PGUSER=polaris
psql -X -d postgres -q -c "CREATE DATABASE polaris" -c "CREATE ROLE airflow LOGIN" -c "CREATE ROLE polaris_service LOGIN" \
  -c "CREATE ROLE postgres_exporter LOGIN" -c "GRANT pg_monitor TO postgres_exporter" >/dev/null 2>&1 || { echo "setup=roles failed"; exit 0; }
export PGDATABASE=polaris
psql -X -q -c "BEGIN; SELECT 1 FROM pg_authid WHERE rolname = '$HAI_ROLE' FOR UPDATE; SELECT pg_sleep(8); COMMIT;" >/dev/null 2>&1 &
locker=$!
sleep 1.5
AIRFLOW_DB_PASSWORD="$HAI_PROBE" POLARIS_DB_PASSWORD="$HAI_PROBE" psql -X -q -f "$HAI_SQL" >/dev/null 2>&1 &
session=$!
sleep 2
query="SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%${HAI_PROBE}%' AND pid <> pg_backend_pid()"
seen=$(PGUSER=postgres_exporter psql -X -d postgres -At -c "$query" 2>&1 | head -1)
waiting=$(psql -X -d postgres -At -c "SELECT count(*) FROM pg_locks WHERE NOT granted" 2>&1 | head -1)
echo "seen=$seen"
echo "waiting=$waiting"
wait "$session"
echo "session=$?"
wait "$locker"
echo "locker=$?"
"""


def session_sql(root: Path) -> str:
    """The SQL that the bootstrap session sends for the two roles: what the databases script gives to the stand-in ``psql`` that records it."""
    with tempfile.TemporaryDirectory(prefix="hai_pg_roles_") as scratch:
        folder = Path(scratch)
        settings = {
            "FAKE_SERVER": str(server(folder, {"postgres": 0, "polaris": 0})),
            "PG_DATABASES": "polaris:polaris",
            "PG_ROLES": "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD",
        }
        run_command("sh", ["pg_databases.sh"], cwd=root / "infra" / "services" / "scripts", env=shell_environment(settings, folder), timeout=60)
        recorded = folder / "fake.log.roles"
        return recorded.read_text(encoding="utf-8") if recorded.is_file() else ""


def free_port() -> int:
    with socket.socket() as found:
        found.bind(("127.0.0.1", 0))
        return int(found.getsockname()[1])


def probe(sql: str, role: str) -> dict[str, str]:
    """What the monitoring role sees while the session's password statement for ``role`` waits for a lock."""
    with tempfile.TemporaryDirectory(prefix="hai_pg_sql_") as scratch:
        path = Path(scratch) / "session.sql"
        path.write_text(sql, encoding="utf-8")
        env = {
            "PATH": ":".join(SEARCH),
            "LC_ALL": "C",
            "HAI_PORT": str(free_port()),
            "HAI_SQL": str(path),
            "HAI_PROBE": PROBE_TEXT,
            "HAI_ROLE": role,
        }
        done = run_command("bash", ["-c", SCRIPT], env=env, timeout=LIMIT_SECONDS)
    return {name: value for name, _, value in (line.partition("=") for line in done.stdout.splitlines()) if name}


def the_session_stops_reporting_its_activity_before_any_password(root: Path) -> dict[str, bool]:
    sql = session_sql(root)
    first_password = sql.find("PASSWORD")
    return {
        "the session SQL is in the databases script": all(f"ALTER ROLE {role} PASSWORD" in sql for role in ROLES),
        "activity tracking is turned off": OFF in sql,
        "it is turned off before the first \\getenv": 0 <= sql.find(OFF) < sql.find("\\getenv"),
        "it is turned off before the first password statement": 0 <= sql.find(OFF) < first_password,
    }


def the_monitoring_role_cannot_read_a_waiting_password_statement(root: Path) -> dict[str, bool]:
    if any(shutil.which(name, path=":".join(SEARCH)) is None for name in ("initdb", "pg_ctl", "postgres", "psql")):
        return {"PostgreSQL 15 or later is not installed here, so the native check is skipped (the session SQL case above still ran)": True}
    sql = session_sql(root)
    runs = [(text, role) for text in (sql, sql.replace(OFF + "\n", "", 1)) for role in ROLES] + [(sql + "\nSELECT 1 / 0;\n", ROLES[0])]
    with ThreadPoolExecutor(max_workers=len(runs)) as pool:
        found = list(pool.map(lambda run: probe(*run), runs))
    shown, planted, failing = found[: len(ROLES)], found[len(ROLES) : -1], found[-1]
    return {
        "the native cluster started": not any("setup" in item for item in found),
        "the password statement of each role waited for the lock": all(item.get("waiting", "0") == "1" for item in found),
        "the monitoring role sees no password text of the session": all(item.get("seen") == "0" for item in shown),
        "the session still finished without an error": all(item.get("session") == "0" for item in shown),
        "the session that held the lock ended without an error": all(item.get("locker") == "0" for item in found),
        "a session whose last statement fails is not called finished": failing.get("session") not in (None, "0"),
        "the planted copy without the statement shows each password, so this case can fail": all(item.get("seen") == "1" for item in planted),
    }


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "postgres_the_session_stops_reporting_its_activity_before_any_password": the_session_stops_reporting_its_activity_before_any_password,
    "postgres_the_monitoring_role_cannot_read_a_waiting_password_statement": the_monitoring_role_cannot_read_a_waiting_password_statement,
}
