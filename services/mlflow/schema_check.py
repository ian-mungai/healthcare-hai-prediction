"""Check, before the MLflow server starts, that its databases are at the revision this MLflow expects. The check only reads.

    python -I /opt/mlflow/schema_check.py <mlflow server options>      (the local compose path: check, then ``mlflow server``)

``start_server.py`` (the ECS path) loads this file and calls ``check`` before it writes its settings.

The SQL tracking store of MLflow 3.18.0 creates its missing tables and runs every pending Alembic migration in its constructor, before it verifies the
schema revision. Starting the new server over a 3.17.2 database therefore migrates the database with no backup. The planned upgrade is a backup, a run
of ``mlflow db upgrade`` on a staging clone, then a run on the database, with the server stopped. This check refuses the start whenever a database holds
another revision than the head of the installed MLflow, names both revisions and writes nothing: it opens one read-only connection, lists the table names
and reads the version table.

The check covers the databases that the environment names. The server options must not name another one: ``--backend-store-uri`` and
``--registry-store-uri`` are refused, and so is a registry address in the environment that is not the checked tracking address.

Only PostgreSQL addresses (``postgresql`` and ``postgresql+<driver>``) are checked, the ones every launch path uses. Any other scheme, SQLite included,
is refused by name before any connection, so the check never opens or creates a file database. PostgreSQL is read through SQLAlchemy.

An address can carry the database password, so no message repeats it: a scheme is named only when the address starts with one, a malformed address gets
a message that repeats nothing of it, and a read error is reported by its type, because a driver error can repeat the address.

An empty database has no tables and no version row. The server creates the head schema there, which migrates no data, so the check lets that start pass.
A database with tables and no version row is refused.
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import re
import sys
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from pathlib import Path

TRACKING = ("tracking", "MLFLOW_BACKEND_STORE_URI", "alembic_version")
AUTH = ("auth", "MLFLOW_AUTH_DATABASE_URI", "alembic_version_auth")
REGISTRY = "MLFLOW_REGISTRY_STORE_URI"
OWN_OPTIONS = ("--backend-store-uri", "--registry-store-uri")
SCHEME = re.compile(r"^([a-z][a-z0-9+.-]*)://")
POSTGRESQL = re.compile(r"postgresql(\+[a-z0-9_]+)?")
UPGRADE_STEP = (
    "Upgrade it first with the planned step: back the database up, run mlflow db upgrade on a staging clone, then on the database, with the server stopped."
)
MESSAGE = (
    "the {name} database is at revision {found}, but MLflow {version} expects {expected}. "
    "The server does not start, because starting it would migrate the database. {step}"
)

Reader = Callable[[str, str], tuple[str | None, frozenset[str]]]
Head = Callable[[str], str]


class SchemaRefused(Exception):
    """A database is not at the revision this MLflow expects, or its address is missing."""


def refuse_scheme(name: str, url: str) -> None:
    """Raise ``SchemaRefused`` unless the address is PostgreSQL. Nothing is opened, and only a scheme at the start of the address is ever repeated."""
    found = SCHEME.match(url)
    if found is None:
        raise SchemaRefused(
            f"the {name} database address has no scheme at its start and is not repeated. The check reads only postgresql and postgresql+<driver> addresses"
        )
    scheme = found.group(1)
    if not POSTGRESQL.fullmatch(scheme):
        raise SchemaRefused(f"the {name} database address has the scheme {scheme}. The check reads only postgresql and postgresql+<driver> addresses")


def read_database(url: str, version_table: str) -> tuple[str | None, frozenset[str]]:
    """Read the version rows and the table names of one database over a read-only connection. The rows are joined with a comma, ``None`` when there are none."""
    sqlalchemy = importlib.import_module("sqlalchemy")
    engine = sqlalchemy.create_engine(url)
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(postgresql_readonly=True)
            tables = frozenset(sqlalchemy.inspect(connection).get_table_names())
            versions: list[str] = []
            if version_table in tables:
                column = sqlalchemy.column("version_num")
                versions = sorted(str(row[0]) for row in connection.execute(sqlalchemy.select(column).select_from(sqlalchemy.table(version_table))))
            return (",".join(versions) or None), tables
    finally:
        engine.dispose()


def head_revision(kind: str) -> str:
    """The head revision of the installed MLflow's migrations for ``tracking`` or ``auth``."""
    if kind == "tracking":
        return str(importlib.import_module("mlflow.store.db.utils")._get_latest_schema_revision())
    # The migrations folder is read from the package path: importing mlflow.server.auth would also import Flask and Flask-WTF.
    spec = importlib.util.find_spec("mlflow")
    if spec is None or not spec.submodule_search_locations:
        raise SchemaRefused("the mlflow package is not installed, so the auth head revision cannot be read")
    folder = Path(next(iter(spec.submodule_search_locations))) / "server" / "auth" / "db" / "migrations"
    config = importlib.import_module("alembic.config").Config()
    config.set_main_option("script_location", str(folder))
    return str(importlib.import_module("alembic.script").ScriptDirectory.from_config(config).get_current_head())


def installed_version() -> str:
    """The version of the installed MLflow, for the message; ``unknown`` when no distribution of that name is installed."""
    metadata = importlib.import_module("importlib.metadata")
    try:
        return str(metadata.version("mlflow"))
    except metadata.PackageNotFoundError:
        return "unknown"


def check(environ: Mapping[str, str], read: Reader = read_database, head: Head = head_revision) -> None:
    """Raise ``SchemaRefused`` unless every database that the environment names is at the head revision (or has no table). Write nothing."""
    if not environ.get(TRACKING[1]):
        raise SchemaRefused(f"{TRACKING[1]} is not set, so the tracking database cannot be checked")
    if environ.get(REGISTRY) and environ[REGISTRY] != environ[TRACKING[1]]:
        raise SchemaRefused(f"{REGISTRY} names another database than {TRACKING[1]}, which is the one that is checked. Unset it or make them equal")
    for name, variable, _ in (TRACKING, AUTH):
        if environ.get(variable):
            refuse_scheme(name, environ[variable])
    for name, variable, table in (TRACKING, AUTH):
        url = environ.get(variable, "")
        if not url:
            continue
        try:
            revision, tables = read(url, table)
        except SchemaRefused:
            raise
        except Exception as error:
            # The error text is left out: a driver or URL error can repeat the address and its password.
            raise SchemaRefused(f"the {name} database could not be read ({type(error).__name__}). The address and the error text are not repeated") from None
        if not tables:
            continue
        expected = head(name)
        if revision != expected:
            found = revision if revision is not None else "none"
            raise SchemaRefused(MESSAGE.format(name=name, found=found, version=installed_version(), expected=expected, step=UPGRADE_STEP))


def refuse_options(argv: Sequence[str]) -> None:
    """Raise ``SchemaRefused`` when the server options name a database address: the check reads the environment, so an option would start another database."""
    for argument in argv:
        for option in OWN_OPTIONS:
            if argument == option or argument.startswith(f"{option}="):
                raise SchemaRefused(f"the server options must not contain {option}: the checked address is set in the environment variable {TRACKING[1]}")


def launch(arguments: Sequence[str]) -> None:
    """Run the MLflow command line in this process, so the container's init process signals the server directly."""
    importlib.import_module("mlflow.cli").cli.main(args=list(arguments), standalone_mode=False)


def main(
    argv: Sequence[str],
    environ: MutableMapping[str, str] | None = None,
    run: Callable[[Sequence[str]], object] = launch,
    read: Reader = read_database,
    head: Head = head_revision,
) -> int:
    """Check the databases, then start ``mlflow server`` with the options, or refuse and report the cause."""
    environ = os.environ if environ is None else environ
    try:
        refuse_options(argv)
        check(environ, read, head)
    except SchemaRefused as refusal:
        sys.stderr.write(f"mlflow start refused: {refusal}\n")
        return 1
    run(["server", *argv])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
