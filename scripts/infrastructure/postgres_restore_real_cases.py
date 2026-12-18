"""Cases for the real-server restore proof (``run_postgres_restore_real_e2e``): it changes only the disposable server that it started, whatever the caller's
shell names.

Run from the repository root, outside a sandbox that refuses Unix sockets: ``.venv/bin/python -m scripts.infrastructure.postgres_restore_real_cases``. It
needs the PostgreSQL 17 programs that the proof needs (``PG_BIN`` names a folder that holds them first) and keeps the report under
data/e2e/postgres_restore_real_cases/. No container starts and no AWS service is contacted.

Each case runs the proof through its command line, as a person runs it, while the environment names another server:

- ``inherited_address``: a second real PostgreSQL server, the stand-in for any other server, listens on 127.0.0.1. ``PGHOST``, ``PGHOSTADDR`` and
  ``PGPORT`` name it, with other libpq settings of a caller's shell.
- ``inherited_service``: ``PGSERVICE`` names a service of a ``PGSERVICEFILE`` that points at that server.
- ``another_server_answers``: a stand-in ``psql`` first on PATH answers for another server and records what it is sent.

The second server logs every connection and statement with the application name. The case's own questions use the name ``hai_restore_case``; any other
connection or statement there came from the proof. ``every_command_is_bound`` starts the disposable server the way the proof does and sends a statement and
both reviewed scripts through the proof's paths with the data folder of another server: none may run. ``every_session_checks_its_own_server`` puts a ``psql``
first on PATH that sends chosen sessions to the second server after the first check passed on the disposable one (``PSQL_THAT_SWITCHES``): the session of the
setup script that changes roles, one that creates a database and the database creation of ``server`` itself. Each session must check its server itself and
change nothing on the second server. The same ``psql`` sends a command that names no socket folder to the second server, as a server on the default socket
would answer it, so a command that is not bound to the private socket is caught whether or not a server listens on the default socket of the machine.

Every case runs while the caller's ``RESTORE_DIR`` and ``BACKUP_DIR`` name a folder of the case that holds dumps and a ``RUN`` file (``caller_folders``),
gives each script it runs a restore and backup folder inside its own work folder and synthetic role passwords, and checks that the caller's folder keeps
its files, so no case can touch a folder outside its work folder even when a check of the proof is missing.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import signal
import socket
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from scripts.process import run_command, start, stop_launch

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "data" / "e2e" / "postgres_restore_real_cases"
CASE_NAME = "hai_restore_case"
START_SECONDS = 30
PROOF_SECONDS = 600
LIBPQ_SETTING = re.compile(r"PG[A-Za-z]")
# A statement that changes a server: the words it starts with.
CHANGING = r"(CREATE|DROP|ALTER|INSERT|UPDATE|DELETE|TRUNCATE|GRANT|REVOKE|COPY|SET ROLE|DO)\b"
CHANGES = re.compile(rf"statement:\s*{CHANGING}", re.IGNORECASE)
CHANGE_IN_TEXT = re.compile(rf"(?<![\w.]){CHANGING}", re.IGNORECASE)
EVERYTHING = "SELECT string_agg(name, ',' ORDER BY name) FROM (SELECT datname AS name FROM pg_database UNION ALL SELECT rolname FROM pg_roles) found"
PSQL_OF_ANOTHER_SERVER = r"""#!/bin/sh
printf '%s\n' "$*" >> "$STAND_IN_STATE"
for argument in "$@"; do [ -f "$argument" ] && cat "$argument" >> "$STAND_IN_STATE"; done
cat >> "$STAND_IN_STATE"
case "$*" in
  *"SHOW data_directory"*) echo /of/another/server/data ;;
  *) for argument in "$@"; do if [ -f "$argument" ] && grep -q 'count(\*)' "$argument"; then echo 0; fi; done ;;
esac
"""

# A psql first on PATH. A session whose text (arguments or standard input) holds STAND_IN_SWITCH goes to the second server. A command with no PGHOST goes
# there too, as a server on the default socket would answer it, under the application name NO_SOCKET.
NO_SOCKET = "no_socket_folder"
PSQL_THAT_SWITCHES = r"""#!/bin/sh
case " $* " in *" -c "*|*" -f "*) text="$*" ;; *) text=$(cat) ;; esac
if [ -z "${PGHOST:-}" ]; then
  export PGAPPNAME=no_socket_folder PGHOST="$STAND_IN_OTHER_HOST" PGPORT="$STAND_IN_OTHER_PORT" PGUSER=polaris PGDATABASE=polaris
elif [ -n "$STAND_IN_SWITCH" ] && printf '%s\n' "$text" | grep -qF -- "$STAND_IN_SWITCH"; then
  export PGAPPNAME=switched_session PGHOST="$STAND_IN_OTHER_HOST" PGPORT="$STAND_IN_OTHER_PORT"
fi
case " $* " in *" -c "*|*" -f "*) exec "$STAND_IN_REAL_PSQL" "$@" ;; *) printf '%s\n' "$text" | exec "$STAND_IN_REAL_PSQL" "$@" ;; esac
"""
# The statements of a session's own check: its question and its refusal. They change nothing.
OWN_CHECK = ("current_setting('data_directory')", "RAISE EXCEPTION 'the server that answered")
SETUP = {"PG_DATABASES": "airflow:airflow", "PG_ROLES": "airflow:AIRFLOW_DB_PASSWORD", "AIRFLOW_DB_PASSWORD": "synthetic-airflow-value"}
# A dump of a database that no case restores, so a script that reached this folder would remove it at its end (``rm -f RESTORE_DIR/*.dump RUN``).
CALLER_FILES = {"of_the_caller.dump": "a dump of the caller\n", "RUN": "a run of the caller\n"}

Checks = dict[str, bool]


@contextlib.contextmanager
def caller_folders() -> Iterator[Callable[[], bool]]:
    """The caller's ``RESTORE_DIR`` and ``BACKUP_DIR`` name a folder of the case with dumps and a ``RUN`` file; yields a check that they are unchanged."""
    folder = Path(tempfile.mkdtemp(prefix="hai_rc_caller_"))
    try:
        for name, text in CALLER_FILES.items():
            (folder / name).write_text(text, encoding="utf-8")
        with mock.patch.dict(os.environ, {"RESTORE_DIR": str(folder), "BACKUP_DIR": str(folder)}):
            yield lambda: {path.name: path.read_text(encoding="utf-8") for path in folder.iterdir()} == CALLER_FILES
    finally:
        shutil.rmtree(folder)


def answer(call: Callable[[], object]) -> str:
    """What a command of the proof printed, or the refusal it raised; a refusal is an answer here, so the check that reads it fails by name."""
    try:
        return str(call())
    except Exception as error:
        return f"refused: {type(error).__name__}: {error}"


def free_port() -> int:
    """A TCP port on 127.0.0.1 that nothing listens on now."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def case_environment(folder: Path, port: int) -> dict[str, str]:
    """The environment of the case's own questions to the second server: its socket, no setting of the caller."""
    base = {name: value for name, value in os.environ.items() if not LIBPQ_SETTING.match(name)}
    return {**base, "PGHOST": str(folder), "PGPORT": str(port), "PGUSER": "polaris", "PGDATABASE": "polaris", "PGAPPNAME": CASE_NAME}


def ask(folder: Path, port: int, statement: str, database: str = "polaris") -> str:
    """Run fixed SQL text on the second server as the case and return what it printed; a failure ends the case."""
    result = run_command("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-At", "-d", database, "-c", statement], env=case_environment(folder, port), timeout=60)
    if result.returncode != 0:
        raise AssertionError(f"psql failed on the second server: {result.stderr.strip()[:300]}")
    return result.stdout.strip()


@contextlib.contextmanager
def other_server(folder: Path) -> Iterator[int]:
    """A second PostgreSQL cluster in ``folder`` on 127.0.0.1 and a socket in ``folder``, with superuser and database ``polaris``, that logs every
    connection and statement with the application name; yields its port."""
    port = free_port()
    created = run_command(
        "initdb", ["-D", str(folder / "data"), "-A", "trust", "-U", "polaris", "-E", "UTF8", "--no-sync"], env=case_environment(folder, port), timeout=120
    )
    if created.returncode != 0:
        raise AssertionError(f"initdb failed: {created.stderr.strip()[:300]}")
    program = shutil.which("postgres")
    if program is None:
        raise AssertionError("postgres is not on PATH; set PG_BIN")
    settings = {
        "listen_addresses": "127.0.0.1",
        "fsync": "off",
        "logging_collector": "on",
        "log_directory": str(folder),
        "log_filename": "statements.log",
        "log_statement": "all",
        "log_connections": "on",
        "log_line_prefix": "[%a] ",
    }
    arguments = [item for key, value in settings.items() for item in ("-c", f"{key}={value}")]
    process = start([program, "-D", str(folder / "data"), "-k", str(folder), "-p", str(port), *arguments], cwd=folder, env=None, new_session=True)
    try:
        deadline = time.monotonic() + START_SECONDS
        while run_command("pg_isready", ["-d", "postgres"], env=case_environment(folder, port), timeout=15).returncode != 0:
            if process.poll() is not None or time.monotonic() > deadline:
                raise AssertionError(f"the second server did not accept a connection within {START_SECONDS} seconds")
            time.sleep(0.2)
        ask(folder, port, "CREATE DATABASE polaris", "postgres")
        yield port
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
        with contextlib.suppress(TimeoutError, OSError):
            process.communicate(timeout=START_SECONDS)
        if stop_launch(process.pid, process, session=True):
            raise AssertionError(f"the second server {process.pid} could not be stopped")


def proof(settings: dict[str, str], path_first: Path | None = None) -> tuple[int, str]:
    """Run the proof's command line with the caller's environment and ``settings`` on top; returns its exit code and what it printed."""
    environment = {**os.environ, **settings}
    if path_first is not None:
        environment["PATH"] = f"{path_first}{os.pathsep}{environment['PATH']}"
    result = run_command(sys.executable, ["-m", "scripts.infrastructure.run_postgres_restore_real_e2e"], cwd=REPO_ROOT, env=environment, timeout=PROOF_SECONDS)
    return result.returncode, result.stdout + result.stderr


def reached(folder: Path) -> tuple[list[str], list[str], list[str]]:
    """The statements of the case in the second server's log, and the connections and statements there that did not come from the case."""
    log = folder / "statements.log"
    lines = log.read_text(encoding="utf-8", errors="replace").splitlines() if log.exists() else []
    foreign = [line for line in lines if not line.startswith(f"[{CASE_NAME}] ")]
    connections = [line for line in foreign if "connection authorized" in line and f"application_name={CASE_NAME}" not in line]
    statements = [line for line in foreign if "statement:" in line]
    return [line for line in lines if line.startswith(f"[{CASE_NAME}] ") and "statement:" in line], connections, statements


def against_the_second_server(label: str, settings: Callable[[Path, int], dict[str, str]]) -> Checks:
    """Run the proof while ``settings`` name the second server; the proof passes on its own server and the second server gets nothing from it."""
    with tempfile.TemporaryDirectory(prefix=f"hai_rc_{label}_") as directory, caller_folders() as kept:
        folder = Path(directory)
        with other_server(folder) as port:
            before = ask(folder, port, EVERYTHING)
            relations = ask(folder, port, "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace")
            code, output = proof(settings(folder, port))
            after = ask(folder, port, EVERYTHING)
            relations_after = ask(folder, port, "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace")
        own, connections, statements = reached(folder)
        untouched = kept()
    return {
        "the caller's restore and backup folder keeps its files": untouched,
        "the second server logged the case's own questions, so its log is read": any(EVERYTHING in line for line in own),
        "the proof passes": code == 0 and "FAIL" not in output,
        "the second server got no connection from the proof": connections == [],
        "the second server got no statement from the proof": statements == [],
        "no changing statement reached the second server": not any(CHANGES.search(line) for line in statements),
        "the second server has the databases, roles and tables it had": before == after and relations == relations_after,
    }


def inherited_address() -> Checks:
    """``PGHOST``, ``PGHOSTADDR`` and ``PGPORT`` of the caller name the second server, with other libpq settings of a caller's shell."""
    passwords = Path(tempfile.mkdtemp(prefix="hai_rc_pass_")) / "passwords"
    passwords.write_text("*:*:*:*:synthetic\n", encoding="utf-8")
    passwords.chmod(0o600)
    try:
        return against_the_second_server(
            "address",
            lambda folder, port: {
                "PGHOST": "127.0.0.1",
                "PGHOSTADDR": "127.0.0.1",
                "PGPORT": str(port),
                "PGUSER": "polaris",
                "PGDATABASE": "polaris",
                "PGPASSWORD": "synthetic",
                "PGPASSFILE": str(passwords),
                "PGSSLMODE": "disable",
                "PGCONNECT_TIMEOUT": "5",
                "PGAPPNAME": "of_the_caller",
                "PGOPTIONS": "-c statement_timeout=0",
                "PGTARGETSESSIONATTRS": "any",
            },
        )
    finally:
        shutil.rmtree(passwords.parent)


def inherited_service() -> Checks:
    """``PGSERVICE`` of the caller names a service of ``PGSERVICEFILE`` that points at the second server."""

    def settings(folder: Path, port: int) -> dict[str, str]:
        services = folder / "services"
        services.write_text(f"[other]\nhost=127.0.0.1\nport={port}\nuser=polaris\ndbname=polaris\n", encoding="utf-8")
        return {"PGSERVICEFILE": str(services), "PGSERVICE": "other", "PGHOST": "localhost", "PGDATABASE": "polaris", "PGUSER": "polaris"}

    return against_the_second_server("service", settings)


def another_server_answers() -> Checks:
    """A ``psql`` first on PATH answers for another server: the proof stops before any change and sends that server nothing but the question."""
    with tempfile.TemporaryDirectory(prefix="hai_rc_wrong_") as directory, caller_folders() as kept:
        folder = Path(directory)
        (folder / "bin").mkdir()
        program = folder / "bin" / "psql"
        program.write_text(PSQL_OF_ANOTHER_SERVER, encoding="utf-8")
        program.chmod(0o700)
        sent = folder / "sent"
        sent.touch()
        settings = {"STAND_IN_STATE": str(sent), "PG_BIN": str(folder / "bin"), "PGHOST": "127.0.0.1", "PGDATABASE": "polaris", "PGUSER": "polaris"}
        code, output = proof(settings, folder / "bin")
        text = sent.read_text(encoding="utf-8")
        untouched = kept()
    return {
        "the caller's restore and backup folder keeps its files": untouched,
        "the proof exits nonzero and names the folder that answered": code != 0 and "/of/another/server/data" in output,
        "it reports no pass": "PASS" not in output,
        "nothing but the question reached that server": "SHOW data_directory" in text and not CHANGE_IN_TEXT.search(text),
    }


def every_command_is_bound() -> Checks:
    """A statement sent through the proof's ``psql`` with the data folder of another server does not run on the disposable server, and neither do the
    reviewed scripts. Connection settings that enter the environment after the start reach no command of the proof."""
    from scripts.infrastructure import run_airflow_migration_rehearsal_e2e as rehearsal
    from scripts.infrastructure import run_postgres_restore_real_e2e as restore

    work = Path(tempfile.mkdtemp(prefix="hai_rc_bound_"))
    try:
        with caller_folders() as kept, mock.patch.dict(os.environ), rehearsal.server(work):
            own = restore.Disposable(socket=work, data=work / "data")
            other = restore.Disposable(socket=work, data=Path("/of/another/server/data"))
            refusals = {}
            backup, restored = work / "backup", work / "restore"
            backup.mkdir()
            restored.mkdir()
            dump_once = {"PG_DATABASES": "polaris", "PG_BACKUP_ONCE": "1", "BACKUP_FIRST_DELAY_SECONDS": "0", "DUMP_SECONDS": "60", "BACKUP_DIR": str(backup)}
            setup = {**SETUP, "RESTORE_DIR": str(restored)}
            for label, call in {
                "psql": lambda: restore.psql(other, "polaris", "CREATE TABLE public.bound_check (id int);"),
                "setup": lambda: restore.databases_script(other, setup),
                "dump": lambda: restore.dump_script(other, dump_once),
            }.items():
                try:
                    call()
                    refusals[label] = "ran"
                except restore.Refused as error:
                    refusals[label] = str(error)
            os.environ.update({"PGHOSTADDR": "127.0.0.1", "PGPORT": "1", "PGHOST": "127.0.0.1", "PGSERVICE": "no_such_service"})
            made = answer(lambda: restore.psql(own, "polaris", "SELECT count(*) FROM pg_class WHERE relname = 'bound_check';"))
            roles = answer(lambda: restore.psql(own, "postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'airflow';"))
            answered = answer(lambda: restore.psql(own, "polaris", "SELECT current_setting('data_directory');"))
            dumped = list(backup.iterdir())
            untouched = kept()
    finally:
        shutil.rmtree(work)
    return {
        "the statement and both scripts are refused and each refusal names the cause": all("not the disposable server" in text for text in refusals.values())
        and len(refusals) == 3,
        "the statement did not run and the setup script made no role": made == "0" and roles == "0",
        "the dump script wrote nothing": dumped == [],
        "the same path reaches the disposable server, with settings of another server set after the start": answered == str(work / "data"),
        "the caller's restore and backup folder keeps its files": untouched,
    }


def every_session_checks_its_own_server() -> Checks:
    """After the first check passed on the disposable server, a later session that changes the server goes to the second server: it must refuse in that
    session and change nothing there. Covered: the session of the setup script that changes roles, a session of the setup script that creates a database
    and the database creation of ``server``. A last run switches no session: the setup passes on the disposable server and no command reaches the second
    server for want of a socket folder, whether or not a server listens on the default socket of the machine."""
    from scripts.infrastructure import run_airflow_migration_rehearsal_e2e as rehearsal
    from scripts.infrastructure import run_postgres_restore_real_e2e as restore

    real = shutil.which("psql")
    if real is None:
        raise AssertionError("psql is not on PATH; set PG_BIN")

    def setup(work: Path) -> dict[str, object]:
        with rehearsal.server(work):
            own = restore.Disposable(socket=work, data=work / "data")
            (work / "restore").mkdir()
            code, output = restore.databases_script(own, {**SETUP, "RESTORE_DIR": str(work / "restore")})
            roles = answer(lambda: restore.psql(own, "postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'airflow';"))
        return {"code": code, "output": output, "roles": roles}

    def server_only(work: Path) -> dict[str, object]:
        with rehearsal.server(work):
            return {"code": 0, "output": "the server started and made its database"}

    runs: dict[str, dict[str, object]] = {}
    with tempfile.TemporaryDirectory(prefix="hai_rc_session_") as directory, caller_folders() as kept:
        folder = Path(directory)
        for name in ("bin", "other"):
            (folder / name).mkdir()
        (folder / "bin" / "psql").write_text(PSQL_THAT_SWITCHES, encoding="utf-8")
        (folder / "bin" / "psql").chmod(0o700)
        with other_server(folder / "other") as port:
            before = ask(folder / "other", port, EVERYTHING)
            switching = {"STAND_IN_REAL_PSQL": real, "STAND_IN_OTHER_HOST": str(folder / "other"), "STAND_IN_OTHER_PORT": str(port)}
            for label, switch, run in (
                ("roles", "CREATE ROLE", setup),
                ("database", 'CREATE DATABASE "airflow"', setup),
                ("server", "CREATE DATABASE polaris", server_only),
                ("none", "", setup),
            ):
                (folder / label).mkdir()
                path = f"{folder / 'bin'}{os.pathsep}{os.environ['PATH']}"
                with mock.patch.dict(os.environ, {**switching, "PATH": path, "STAND_IN_SWITCH": switch}):
                    try:
                        runs[label] = run(folder / label)
                    except Exception as error:
                        runs[label] = {"code": -1, "output": f"{type(error).__name__}: {error}"}
            after = ask(folder / "other", port, EVERYTHING)
        _, connections, statements = reached(folder / "other")
        untouched = kept()
    switched = [line for line in statements if line.startswith("[switched_session] ") and "current_setting('data_directory') =" in line]
    changes = [line for line in statements if CHANGES.search(line) and not any(text in line for text in OWN_CHECK)]
    script, helper = "does not keep its data in PG_REQUIRE_DATA_DIRECTORY", "is not the disposable server of this run"
    return {
        "a roles session that reaches the second server refuses there and the setup script fails": runs["roles"]["code"] != 0
        and script in str(runs["roles"]["output"]),
        "a database session that reaches the second server refuses there and the setup script fails": runs["database"]["code"] != 0
        and script in str(runs["database"]["output"]),
        "the database creation of server refuses on the second server": runs["server"]["code"] != 0 and helper in str(runs["server"]["output"]),
        "no changing statement reached the second server": changes == [],
        "the second server has the databases and roles it had": before == after,
        "with no session switched the setup passes and makes its role on the disposable server": runs["none"]["code"] == 0 and runs["none"].get("roles") == "1",
        "each switched session reached the second server and asked there first": [line.split(" AS ", 1)[-1].strip() for line in switched]
        == ["on_the_required_server", "on_the_required_server", "on_the_disposable_server"],
        "no command reached the second server for want of a socket folder": not any(
            f"application_name={NO_SOCKET}" in line or line.startswith(f"[{NO_SOCKET}] ") for line in connections + statements
        ),
        "the caller's restore and backup folder keeps its files": untouched,
    }


CASES: dict[str, Callable[[], Checks]] = {
    "inherited_address": inherited_address,
    "inherited_service": inherited_service,
    "another_server_answers": another_server_answers,
    "every_command_is_bound": every_command_is_bound,
    "every_session_checks_its_own_server": every_session_checks_its_own_server,
}


def main() -> int:
    """Run every case, save the outcomes and return 1 when any check failed."""
    if os.environ.get("PG_BIN"):
        os.environ["PATH"] = os.environ["PG_BIN"] + os.pathsep + os.environ["PATH"]
    results: dict[str, Checks] = {}
    for name, case in CASES.items():
        try:
            results[name] = case()
        except (AssertionError, LookupError, OSError, ValueError, ImportError, AttributeError, TypeError, SystemExit) as error:
            results[name] = {f"the case ended with {type(error).__name__}: {error}": False}
    passed = bool(results) and all(all(checks.values()) for checks in results.values())
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / f"report_{stamp}.json").write_text(json.dumps({"run_at_utc": stamp, "results": results, "passed": passed}, indent=2) + "\n", encoding="utf-8")
    for name, checks in results.items():
        for check, ok in checks.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
    sys.stdout.write(f"{sum(all(checks.values()) for checks in results.values())} of {len(results)} cases passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
