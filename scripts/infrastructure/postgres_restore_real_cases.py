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
setup script that changes roles, one that creates a database, the database creation of ``server`` itself, a session of the limited account
(``service_session``) and the session of the administrator that holds a lock while it runs the setup script (``databases_script_under_a_lock``). The second
server has the limited account and its schema too, so it would run their statements. Each session must check its server itself and change nothing on the
second server. The same ``psql`` sends a command that names no socket folder to the second server, as a server on the default socket would answer it, so a
command that is not bound to the private socket is caught whether or not a server listens on the default socket of the machine.
``a_failed_cleanup_fails_its_case`` checks the cleanup that every case and the proof share (``case_cleanup``): every step runs, a step that failed fails its
case with an entry of its own, a refusal with a failed step beside it is not the refusal that a case expects, and an interrupt ends the run after the last
step.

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
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from unittest import mock

from scripts.infrastructure.case_cleanup import CleanupFailed, cleaned_up, entries, exit_code, failed_checks, launched, refused, work_folder
from scripts.process import StopOutcome, run_command, start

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

# A psql first on PATH. A session whose text (arguments, the files they name or standard input) holds STAND_IN_SWITCH goes to the second server. A
# command with no PGHOST goes there too, as a server on the default socket would answer it, under the application name NO_SOCKET.
NO_SOCKET = "no_socket_folder"
PSQL_THAT_SWITCHES = r"""#!/bin/sh
case " $* " in
  *" -c "*|*" -f "*) text="$*"; for argument in "$@"; do if [ -f "$argument" ]; then text="$text $(cat "$argument")"; fi; done ;;
  *) text=$(cat) ;;
esac
if [ -z "${PGHOST:-}" ]; then
  export PGAPPNAME=no_socket_folder PGHOST="$STAND_IN_OTHER_HOST" PGPORT="$STAND_IN_OTHER_PORT" PGUSER=polaris PGDATABASE=polaris
elif [ -n "$STAND_IN_SWITCH" ] && printf '%s\n' "$text" | grep -qF -- "$STAND_IN_SWITCH"; then
  export PGAPPNAME=switched_session PGHOST="$STAND_IN_OTHER_HOST" PGPORT="$STAND_IN_OTHER_PORT"
fi
case " $* " in *" -c "*|*" -f "*) exec "$STAND_IN_REAL_PSQL" "$@" ;; *) printf '%s\n' "$text" | exec "$STAND_IN_REAL_PSQL" "$@" ;; esac
"""
# The statements of a session's own check: its question (the data folder or the identifier of the cluster) and its refusal. They change nothing.
OWN_QUESTION = ("SELECT current_setting('data_directory') =", "SELECT system_identifier =")
OWN_CHECK = (*OWN_QUESTION, "RAISE EXCEPTION 'the server that answered")
LIMITED_ACCOUNT = "CREATE ROLE polaris_service LOGIN"
SETUP = {
    "PG_DATABASES": "airflow:airflow",
    "PG_ROLES": "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD": "synthetic-airflow-value",
    "POLARIS_DB_PASSWORD": "synthetic-polaris-value",
}
# The last line of a proof that stops because another server answered: its exit code is 1.
ANOTHER_SERVER_ANSWERED = (
    r"the server that answered is not the disposable server: its data folder is /of/another/server/data, not \S+/data; nothing was changed"
)
# A dump of a database that no case restores, so a script that reached this folder would remove it at its end (``rm -f RESTORE_DIR/*.dump RUN``).
CALLER_FILES = {"of_the_caller.dump": "a dump of the caller\n", "RUN": "a run of the caller\n"}

Checks = dict[str, bool]


@contextlib.contextmanager
def caller_folders() -> Iterator[Callable[[], bool]]:
    """The caller's ``RESTORE_DIR`` and ``BACKUP_DIR`` name a folder of the case with dumps and a ``RUN`` file; yields a check that they are unchanged."""
    with work_folder("hai_rc_caller_") as folder:
        for name, text in CALLER_FILES.items():
            (folder / name).write_text(text, encoding="utf-8")
        with mock.patch.dict(os.environ, {"RESTORE_DIR": str(folder), "BACKUP_DIR": str(folder)}):
            yield lambda: {path.name: path.read_text(encoding="utf-8") for path in folder.iterdir()} == CALLER_FILES


def answer(call: Callable[[], object]) -> str:
    """What a command of the proof printed, or the refusal it raised; a refusal is an answer here, so the check that reads it fails by name. A failed
    cleanup is no refusal: it passes through to the runner of the cases."""
    try:
        return str(call())
    except Exception as error:
        return f"refused: {entries(error)[0]}"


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
    with cleaned_up() as at_end:
        command = [program, "-D", str(folder / "data"), "-k", str(folder), "-p", str(port), *arguments]
        process = launched(at_end, "the second server", lambda: start(command, cwd=folder, env=None, new_session=True), START_SECONDS, signal.SIGINT)
        deadline = time.monotonic() + START_SECONDS
        while run_command("pg_isready", ["-d", "postgres"], env=case_environment(folder, port), timeout=15).returncode != 0:
            if process.poll() is not None or time.monotonic() > deadline:
                raise AssertionError(f"the second server did not accept a connection within {START_SECONDS} seconds")
            time.sleep(0.2)
        ask(folder, port, "CREATE DATABASE polaris", "postgres")
        yield port


def proof(settings: dict[str, str], path_first: Path | None = None) -> tuple[int, str]:
    """Run the proof's command line with the caller's environment and ``settings`` on top; returns its exit code and what it printed."""
    environment = {**os.environ, **settings}
    if path_first is not None:
        environment["PATH"] = f"{path_first}{os.pathsep}{environment['PATH']}"
    result = run_command(sys.executable, ["-m", "scripts.infrastructure.run_postgres_restore_real_e2e"], cwd=REPO_ROOT, env=environment, timeout=PROOF_SECONDS)
    return result.returncode, result.stdout + result.stderr


def failed_steps(output: str) -> Checks:
    """One failed check for each cleanup step that the proof reports as failed, with its text, so that a process it may have left is named."""
    return {f"the proof reports: {line}": False for line in output.splitlines() if line.startswith("cleanup step failed, ")}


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
    with work_folder(f"hai_rc_{label}_") as folder, caller_folders() as kept:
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
        **failed_steps(output),
    }


def inherited_address() -> Checks:
    """``PGHOST``, ``PGHOSTADDR`` and ``PGPORT`` of the caller name the second server, with other libpq settings of a caller's shell."""
    with work_folder("hai_rc_pass_") as own:
        passwords = own / "passwords"
        passwords.write_text("*:*:*:*:synthetic\n", encoding="utf-8")
        passwords.chmod(0o600)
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


def inherited_service() -> Checks:
    """``PGSERVICE`` of the caller names a service of ``PGSERVICEFILE`` that points at the second server."""

    def settings(folder: Path, port: int) -> dict[str, str]:
        services = folder / "services"
        services.write_text(f"[other]\nhost=127.0.0.1\nport={port}\nuser=polaris\ndbname=polaris\n", encoding="utf-8")
        return {"PGSERVICEFILE": str(services), "PGSERVICE": "other", "PGHOST": "localhost", "PGDATABASE": "polaris", "PGUSER": "polaris"}

    return against_the_second_server("service", settings)


def another_server_answers() -> Checks:
    """A ``psql`` first on PATH answers for another server: the proof stops before any change and sends that server nothing but the question."""
    with work_folder("hai_rc_wrong_") as folder, caller_folders() as kept:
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
        "the proof refuses with exit code 1 and its last line names the folder that answered": refused(code, output, 1, ANOTHER_SERVER_ANSWERED),
        "it reports no pass": "PASS" not in output,
        "nothing but the question reached that server": "SHOW data_directory" in text and not CHANGE_IN_TEXT.search(text),
        **failed_steps(output),
    }


# Every variable of the section "Environment Variables" of the libpq chapter in the PostgreSQL 15.20 documentation.
DOCUMENTED_LIBPQ_VARIABLES = (
    "PGAPPNAME PGCHANNELBINDING PGCLIENTENCODING PGCONNECT_TIMEOUT PGDATABASE PGDATESTYLE PGGEQO PGGSSENCMODE PGGSSLIB PGHOST PGHOSTADDR "
    "PGKRBSRVNAME PGLOCALEDIR PGOPTIONS PGPASSFILE PGPASSWORD PGPORT PGREQUIREPEER PGREQUIRESSL PGSERVICE PGSERVICEFILE PGSSLCERT "
    "PGSSLCOMPRESSION PGSSLCRL PGSSLCRLDIR PGSSLKEY PGSSLMAXPROTOCOLVERSION PGSSLMINPROTOCOLVERSION PGSSLMODE PGSSLROOTCERT PGSSLSNI PGSYSCONFDIR "
    "PGTARGETSESSIONATTRS PGTZ PGUSER"
)


def every_command_is_bound() -> Checks:
    """A statement sent through the proof's ``psql`` with the data folder of another server does not run on the disposable server, and neither do the
    reviewed scripts. Of every documented libpq variable of the caller only the four settings of the server are left once it runs, with its own values, and a
    ``PG_`` setting of the project stays. Connection settings that enter the environment after the start reach no command of the proof."""
    from scripts.infrastructure import run_postgres_restore_real_e2e as restore

    caller = {**dict.fromkeys(DOCUMENTED_LIBPQ_VARIABLES.split(), "of_the_caller"), "PG_DATABASES": "of_the_caller"}
    with work_folder("hai_rc_bound_") as work, caller_folders() as kept, mock.patch.dict(os.environ, caller), restore.server(work):
        left = {name: value for name, value in os.environ.items() if re.match(r"PG[A-Za-z]", name)}
        project = os.environ.get("PG_DATABASES")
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
    return {
        "the statement and both scripts are refused and each refusal names the cause": all("not the disposable server" in text for text in refusals.values())
        and len(refusals) == 3,
        "the statement did not run and the setup script made no role": made == "0" and roles == "0",
        "the dump script wrote nothing": dumped == [],
        "the same path reaches the disposable server, with settings of another server set after the start": answered == str(work / "data"),
        "only the four settings of the server are left of the caller's": left
        == {"PGHOST": str(work), "PGPORT": "5432", "PGUSER": "polaris", "PGDATABASE": "polaris"},
        "a PG_ setting of the project stays": project == "of_the_caller",
        "the caller's restore and backup folder keeps its files": untouched,
    }


def every_session_checks_its_own_server() -> Checks:
    """After the first check passed on the disposable server, a later session that changes the server goes to the second server: it must refuse in that
    session and change nothing there. Covered: the session of the setup script that changes roles, a session of the setup script that creates a database,
    the database creation of ``server``, a session of the limited account and the session of the administrator that holds a lock while it runs the setup
    script. A last run switches no session: the setup passes on the disposable server and no command reaches the second server for want of a socket folder,
    whether or not a server listens on the default socket of the machine."""
    from scripts.infrastructure import run_postgres_restore_real_e2e as restore

    real = shutil.which("psql")
    if real is None:
        raise AssertionError("psql is not on PATH; set PG_BIN")

    def setup(work: Path) -> dict[str, object]:
        with restore.server(work):
            own = restore.Disposable(socket=work, data=work / "data")
            (work / "restore").mkdir()
            code, output = restore.databases_script(own, {**SETUP, "RESTORE_DIR": str(work / "restore")})
            roles = answer(lambda: restore.psql(own, "postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'airflow';"))
        return {"code": code, "output": output, "roles": roles}

    def server_only(work: Path) -> dict[str, object]:
        with restore.server(work):
            return {"code": 0, "output": "the server started and made its database"}

    def as_the_limited_account(work: Path) -> dict[str, object]:
        with restore.server(work):
            own = restore.Disposable(socket=work, data=work / "data")
            restore.psql(own, "postgres", LIMITED_ACCOUNT)
            passed, said = restore.service_session(own, "polaris", "CREATE TABLE limited_mark (id int);")
        return {"code": 0 if passed else 1, "output": said}

    def under_a_lock(work: Path) -> dict[str, object]:
        with restore.server(work):
            code, output = restore.databases_script_under_a_lock(restore.Disposable(socket=work, data=work / "data"), {**SETUP, "RESTORE_DIR": ""})
        return {"code": code, "output": output}

    runs: dict[str, dict[str, object]] = {}
    with work_folder("hai_rc_session_") as folder, caller_folders() as kept:
        for name in ("bin", "other"):
            (folder / name).mkdir()
        (folder / "bin" / "psql").write_text(PSQL_THAT_SWITCHES, encoding="utf-8")
        (folder / "bin" / "psql").chmod(0o700)
        with other_server(folder / "other") as port:
            ask(folder / "other", port, LIMITED_ACCOUNT)
            ask(folder / "other", port, "CREATE SCHEMA polaris_schema AUTHORIZATION polaris_service")
            before = ask(folder / "other", port, EVERYTHING)
            relations = ask(folder / "other", port, "SELECT count(*) FROM pg_class")
            switching = {"STAND_IN_REAL_PSQL": real, "STAND_IN_OTHER_HOST": str(folder / "other"), "STAND_IN_OTHER_PORT": str(port)}
            for label, switch, run in (
                ("roles", "CREATE ROLE", setup),
                ("database", 'CREATE DATABASE "airflow"', setup),
                ("server", "CREATE DATABASE polaris", server_only),
                ("limited", "CREATE TABLE limited_mark", as_the_limited_account),
                ("lock", "LOCK TABLE", under_a_lock),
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
            relations_after = ask(folder / "other", port, "SELECT count(*) FROM pg_class")
        _, connections, statements = reached(folder / "other")
        untouched = kept()
    sent = [line for line in statements if line.startswith("[switched_session] ")]
    switched = [line for line in sent if any(text in line for text in OWN_QUESTION)]
    changes = [line for line in statements if CHANGES.search(line) and not any(text in line for text in OWN_CHECK)]
    script, helper = "does not keep its data in PG_REQUIRE_DATA_DIRECTORY", "is not the disposable server of this run"
    return {
        "a roles session that reaches the second server refuses there and the setup script fails": runs["roles"]["code"] != 0
        and script in str(runs["roles"]["output"]),
        "a database session that reaches the second server refuses there and the setup script fails": runs["database"]["code"] != 0
        and script in str(runs["database"]["output"]),
        "the database creation of server refuses on the second server": runs["server"]["code"] != 0 and helper in str(runs["server"]["output"]),
        "a session of the limited account that reaches the second server refuses there": runs["limited"]["code"] != 0
        and helper in str(runs["limited"]["output"]),
        "the session that holds a lock for the setup script refuses on the second server": runs["lock"]["code"] != 0 and helper in str(runs["lock"]["output"]),
        "no changing statement reached the second server": changes == [],
        "a switched session sent the second server nothing but its question and its refusal": bool(sent)
        and all(any(text in line for text in OWN_CHECK) for line in sent),
        "the second server has the databases, roles and tables it had": before == after and relations == relations_after,
        "with no session switched the setup passes and makes its role on the disposable server": runs["none"]["code"] == 0 and runs["none"].get("roles") == "1",
        "each switched session reached the second server and asked there first": [line.split(" AS ", 1)[-1].split()[0] for line in switched]
        == ["on_the_required_server"] * 2 + ["on_the_disposable_server"] * 3,
        "no command reached the second server for want of a socket folder": not any(
            f"application_name={NO_SOCKET}" in line or line.startswith(f"[{NO_SOCKET}] ") for line in connections + statements
        ),
        "the caller's restore and backup folder keeps its files": untouched,
    }


# A run of its own, started as a command, that ends as its first argument says. ``refusal`` is a run that refuses, with a cleanup step that passes, and
# ``failed`` is that run with a step that fails. ``case`` and ``interrupted`` are runs of ``main``: their first case passes with a step that fails, or raises
# with a step that fails and a step that gets an interrupt signal. ``early`` is a run of ``main`` whose case passes with a step that fails, and the
# interrupt signal comes as its cleanup starts. ``launch`` is a block that starts a process while an interrupt signal comes, and ``folder`` is a
# work folder that is made, under the folder of the reports, while one comes. ``exit_code`` ends each run and takes the planted value out of what it prints.
PLANTED_RUN = """
import signal, sys
from pathlib import Path
from types import SimpleNamespace
from scripts.infrastructure import case_cleanup
from scripts.infrastructure import postgres_restore_real_cases as cases
from scripts.infrastructure.case_cleanup import cleaned_up, exit_code, launched, work_folder

hold, signals = case_cleanup.interrupts_deferred, iter([signal.SIGINT])

def hold_after_a_signal():
    for number in signals:
        signal.raise_signal(number)
    return hold()

def fail():
    raise OSError("the step failed near VALUE-1")

def interrupt():
    signal.raise_signal(signal.SIGINT)
    print("the interrupted step went on")

def launch():
    signal.raise_signal(signal.SIGINT)
    return SimpleNamespace(pid=41)

def made_as_a_signal_comes(prefix):
    made = Path(sys.argv[2]) / prefix
    made.mkdir()
    signal.raise_signal(signal.SIGINT)
    return made

def folder():
    with work_folder("hai_rc_signal_"):
        print("the block of the folder ran")

def block(kind):
    with cleaned_up() as at_end:
        if kind == "launch":
            launched(at_end, "the process", launch)
        if kind != "refusal":
            at_end("the failed step", fail)
        if kind == "interrupted":
            at_end("the interrupted step", interrupt)
        at_end("the later step", lambda: print("the later step ran"))
        if kind in ("refusal", "failed"):
            raise SystemExit("the refusal")
        if kind == "interrupted":
            raise ValueError("the error of the block")
    return {"the block passed": True}

kind = sys.argv[1]
signal.signal(signal.SIGINT, signal.default_int_handler)
if kind == "early":
    case_cleanup.interrupts_deferred = hold_after_a_signal
if kind == "folder":
    case_cleanup.tempfile.mkdtemp = made_as_a_signal_comes
case_cleanup.stop_launch = lambda pid, process, session: print("the stop of the process ran")
cases.OUTPUT = Path(sys.argv[2])
cases.CASES = {"planted": lambda: block(kind), "next": lambda: {"the next case ran": True}}
run = cases.main if kind in ("case", "interrupted", "early") else folder if kind == "folder" else lambda: block(kind)
raise SystemExit(exit_code(run, lambda entry: entry.replace("VALUE-1", "<value>")))
"""


def raising(error: BaseException) -> Callable[[], None]:
    def fail() -> None:
        raise error

    return fail


def a_failed_cleanup_fails_its_case() -> Checks:
    """The cleanup that the cases and the proof share. In this process, with a stand-in for a started process: every step runs once and in its order
    whatever the block and the steps before it raised, and the block ends with a failed cleanup that a case cannot take for a refusal. Its entries are the
    error of the block and one entry for each failed step, each whole, and no other. As commands (``PLANTED_RUN``): a case with a failed step fails and the
    next case runs, a refusal with a failed step beside it is not the refusal that a case expects, and an interrupt signal in a cleanup step, or one that
    comes as the cleanup starts, lets every step end and then ends the run, with its entries and no other text. An interrupt signal that comes while a
    process starts leaves the stop of that process as a step, and one that comes while a work folder is made leaves its removal as a step."""
    from scripts.infrastructure import case_cleanup

    ran: list[str] = []
    folders: list[Path] = []
    refusal = ValueError("the refusal that the case expects")

    class Process:
        """In place of a started process: its signal and the wait for its end fail, and each one records that it ran."""

        pid = 41

        def send_signal(self, number: int) -> None:
            ran.append(f"signal {number}")
            raise OSError("the signal could not be sent")

        def communicate(self, timeout: float) -> None:
            ran.append(f"wait {timeout}")
            raise TimeoutError("the process did not end")

    def stop(pid: int, process: object, session: bool) -> StopOutcome:
        ran.append(f"stop {pid} {session}")
        return StopOutcome(True, frozenset({7}), "a member was still alive after KILL")

    def raises() -> None:
        with cleaned_up() as at_end:
            at_end("the first step", partial(ran.append, "first"))
            launched(at_end, "the process", Process, 30, signal.SIGINT)
            at_end("the last step", partial(ran.append, "last"))
            raise refusal

    def passes() -> None:
        with cleaned_up() as at_end:
            for number in (1, 2, 3):
                at_end(f"step {number}", raising(OSError(f"{number} of 3 " + "x" * 183)))
            at_end("a long step", raising(OSError("z" * 400)))

    def a_folder() -> None:
        with work_folder("hai_rc_kept_") as folder:
            folders.append(folder)
            (folder / "file").write_text("text\n", encoding="utf-8")

    def a_folder_that_is_gone() -> None:
        with work_folder("hai_rc_gone_") as folder:
            folders.append(folder)
            folder.rmdir()
            raise refusal

    def failed_cleanup(block: Callable[[], None]) -> CleanupFailed | None:
        """The failed cleanup that a block ends with; none when ``answer`` could take its end, as a case takes a refusal."""
        try:
            answer(block)
        except CleanupFailed as error:
            return error
        return None

    def planted(kind: str) -> tuple[int, str, str]:
        result = run_command(sys.executable, ["-c", PLANTED_RUN, kind, str(reports)], cwd=REPO_ROOT, timeout=120)
        return result.returncode, result.stdout, result.stderr

    with mock.patch.object(case_cleanup, "stop_launch", stop):
        raised = failed_cleanup(raises)
    passed, kept, gone = failed_cleanup(passes), failed_cleanup(a_folder), failed_cleanup(a_folder_that_is_gone)
    long = [f"cleanup step failed, step {number}: OSError: {number} of 3 " + "x" * 183 for number in (1, 2, 3)]
    long.append("cleanup step failed, a long step: OSError: " + "z" * 291)
    failed_step = "cleanup step failed, the failed step: OSError: the step failed near"
    with work_folder("hai_rc_planted_") as reports:
        as_commands = {kind: planted(kind) for kind in ("case", "refusal", "failed", "interrupted", "early", "launch", "folder")}
        left = (reports / "hai_rc_signal_").exists()
    return {
        "a block that raises, with steps that fail: every step runs once, in the order of its registration": ran
        == ["first", "signal 2", "wait 30", "stop 41 True", "last"],
        "a block that raises, with steps that fail: its entries are its error and each failed step, and no other": raised is not None
        and entries(raised)
        == [
            "ValueError: the refusal that the case expects",
            "cleanup step failed, the signal to the process: OSError: the signal could not be sent",
            "cleanup step failed, the own end of the process: TimeoutError: the process did not end",
            "cleanup step failed, the stop of the process: LaunchesNotStopped: the process (41) could not be stopped: "
            "a member was still alive after KILL; alive: 7",
        ],
        "a block that passes, with steps that fail: each failed step is whole on an entry of its own, up to 300 characters of its error": passed is not None
        and passed.first is None
        and entries(passed) == long,
        "a failed cleanup is one failed check for each of its entries, each with its number": passed is not None
        and failed_checks(passed) == {f"the case ended with {entry} ({number} of 4)": False for number, entry in enumerate(long, 1)},
        "a folder of a block is removed at its end": kept is None and len(folders) == 2 and not folders[0].exists(),
        "a folder that cannot be removed: the error of the block stays and the removal is the one failed step": gone is not None
        and gone.first is refusal
        and [(name, type(error)) for name, error in gone.failed] == [(f"the removal of {folders[1]}", FileNotFoundError)],
        "a refusal is read by its exact exit code and its whole last line": refused(1, "a line\nthe refusal\n", 1, "the refusal")
        and not refused(2, "the refusal\n", 1, "the refusal")
        and not refused(1, "the refusal of another kind\n", 1, "the refusal")
        and not refused(1, "the refusal\n\n", 1, "the refusal")
        and not refused(1, "the refusal\na line after it\n", 1, "the refusal"),
        "as a command, a case with a failed step: the case fails with its entry, the next case runs and the run fails": as_commands["case"]
        == (1, f"the later step ran\nFAIL planted: the case ended with {failed_step} VALUE-1\nPASS next: the next case ran\n1 of 2 cases passed\n", ""),
        "as a command, a refusal: it is the refusal that a case expects": as_commands["refusal"] == (1, "the later step ran\n", "the refusal\n")
        and refused(1, "the later step ran\nthe refusal\n", 1, "the refusal"),
        "as a command, a refusal with a failed step: the failed step is printed after it, so it is not the refusal that a case expects": as_commands["failed"]
        == (1, "the later step ran\n", f"SystemExit: the refusal\n{failed_step} <value>\n")
        and not refused(1, f"the later step ran\nSystemExit: the refusal\n{failed_step} <value>\n", 1, "the refusal"),
        "as a command, an interrupt signal in a cleanup step: that step and the later step end, no later case runs, "
        "and the run ends as an interrupt with its entries and no other text": as_commands["interrupted"]
        == (130, "the interrupted step went on\nthe later step ran\n", f"ValueError: the error of the block\n{failed_step} <value>\n"),
        "as a command, an interrupt signal that comes as the cleanup starts: every step still runs, no later case runs, "
        "and the run ends as an interrupt with the failed step": as_commands["early"] == (130, "the later step ran\n", f"{failed_step} <value>\n"),
        "as a command, an interrupt signal that comes while a process starts: the stop of the process is a step and runs, "
        "and the run ends as an interrupt": as_commands["launch"] == (130, "the stop of the process ran\n", "KeyboardInterrupt:\n"),
        "as a command, an interrupt signal that comes while a work folder is made: the folder is removed and the run ends as an interrupt": as_commands[
            "folder"
        ]
        == (130, "", "KeyboardInterrupt:\n")
        and not left,
    }


CASES: dict[str, Callable[[], Checks]] = {
    "inherited_address": inherited_address,
    "inherited_service": inherited_service,
    "another_server_answers": another_server_answers,
    "every_command_is_bound": every_command_is_bound,
    "every_session_checks_its_own_server": every_session_checks_its_own_server,
    "a_failed_cleanup_fails_its_case": a_failed_cleanup_fails_its_case,
}


def main() -> int:
    """Run every case, save the outcomes and return 1 when any check failed."""
    if os.environ.get("PG_BIN"):
        os.environ["PATH"] = os.environ["PG_BIN"] + os.pathsep + os.environ["PATH"]
    results: dict[str, Checks] = {}
    for name, case in CASES.items():
        try:
            results[name] = case()
        except (CleanupFailed, AssertionError, LookupError, OSError, ValueError, ImportError, AttributeError, TypeError, SystemExit) as error:
            results[name] = failed_checks(error)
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
    raise SystemExit(exit_code(main))
