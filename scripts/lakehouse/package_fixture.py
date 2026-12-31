"""The synthetic fixture cases that the silver, gold and launcher test runs share.

Every container is an attempt of a launcher template (``fixture_dbt``, ``fixture_init`` or ``duckdb_helper``) on the pinned analytics image with
no network: no AWS profile, catalog or secret is used, so a fresh worktree needs only the image and the pinned dbt package archive.
The kit is a launcher client and makes no Docker call; its launches run under one allocation, which admits one heavy job
at a time across worktrees (a caller's ``HAI_ALLOCATION`` is reused). Every fixture enforces the physical release-copy invariant.
"""

from __future__ import annotations

import csv
import io
import json
import os
import re
import shutil
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestration import launcher
from scripts.lakehouse import dbt_package_archive

ROOT = Path(__file__).resolve().parents[2]
IMAGE = "hai-analytics:duckdb1.5.6-dbt1.11.15"
OUT = ROOT / "data" / "package_fixture"
CASE_NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*")
CONTAINER_OUT = "/workspace/out"
TIMEOUT = 3600
# The test registry a test of the kit passes; the real run never sets it.
TEST_REGISTRY: str | None = None
# One query per relation; the attach is added for views that read the fixture bronze database.
FINGERPRINT_SQL = (
    "SELECT '{name}', '{kind}', count(*), coalesce(sum(md5_number_lower(CAST(t AS VARCHAR))::HUGEINT), 0)::VARCHAR, "
    'coalesce(bit_xor(md5_number(CAST(t AS VARCHAR))), 0)::VARCHAR FROM main."{name}" AS t;'
)


class FixtureError(RuntimeError):
    """A container failed, an input is missing or a check did not hold."""


@dataclass(frozen=True)
class Session:
    """The launcher client and the allocation that every launch of one test run uses."""

    client: launcher.LauncherClient
    allocation: str

    @property
    def principal(self) -> dict[str, Any]:
        """The allocation principal: this process or one of its descendants."""
        return self.client.principal_alloc(self.allocation)

    def run(self, template: str, launch: str, args: list[str], params: dict[str, Any]) -> launcher.AttemptResult:
        """One attempt of a template, to its end."""
        try:
            return self.client.run_attempt(self.principal, template, launch, args, params, checkout=ROOT, seconds=TIMEOUT)
        except launcher.ClientError as error:
            raise FixtureError(error.describe(template)) from error


def image_id() -> str:
    """The local analytics image's ID, read by the launcher; the pinned tag must exist (it is built by the lakehouse setup)."""
    try:
        return str(launcher.load_client(TEST_REGISTRY).call("image", {"service": "analytics-dbt", "checkout": str(ROOT)})["id"])
    except launcher.ClientError as error:
        raise FixtureError(f"the analytics image cannot be read: {error}") from error


# The sessions open in this process, innermost last: callers that hold an allocation through ``reservation`` need not pass it to ``dbt``.
ACTIVE: list[Session] = []


@contextmanager
def reservation() -> Iterator[Session]:
    """Take one allocation for a test run, or reuse the caller's (``HAI_ALLOCATION``), and release the one this process took [759] [886]."""
    client = launcher.load_client(TEST_REGISTRY)
    inherited = os.environ.get("HAI_ALLOCATION")
    if inherited:
        session = Session(client, inherited)
        ACTIVE.append(session)
        try:
            yield session
        finally:
            ACTIVE.remove(session)
        return
    try:
        allocation = client.allocate()
    except launcher.ClientError as error:
        raise FixtureError(f"no allocation: {error}") from error
    session = Session(client, allocation)
    ACTIVE.append(session)
    try:
        yield session
    finally:
        ACTIVE.remove(session)
        client.release_allocation(allocation)


def duckdb_query(database: Path, sql: str, session: Session, attach: Path | None = None) -> list[list[str]]:
    """Run SQL against a database file opened read-only in the pinned image, with one more file attached read-only."""
    mounts = [{"host": str(database.parent.resolve()), "container": "/workspace/in"}]
    prefix = ""
    if attach is not None:
        mounts.append({"host": str(attach.parent.resolve()), "container": "/workspace/attach"})
        prefix = f"ATTACH '/workspace/attach/{attach.name}' AS lakehouse (READ_ONLY);\n"
    params = {"mounts": mounts, "database": f"/workspace/in/{database.name}", "sql": prefix + sql, "flags": ["-csv", "-noheader"]}
    result = session.run("duckdb_helper", f"query-{uuid.uuid4().hex[:10]}", [], params)
    if not result.ok:
        raise FixtureError(f"duckdb query on {database.name} failed: {result.stderr.strip()[-500:]}")
    return [row for row in csv.reader(io.StringIO(result.stdout)) if row]


def fingerprint_with(build_file: Path, fixture_lakehouse: Path | None, session: Session) -> dict[str, Any]:
    """Fingerprint under an allocation."""
    columns = duckdb_query(
        build_file,
        "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = 'main' ORDER BY table_name, ordinal_position;",
        session,
    )
    kinds = {
        name: kind
        for name, kind in duckdb_query(build_file, "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'main';", session)
    }
    relations = sorted(name for name, kind in kinds.items() if kind == "BASE TABLE" or fixture_lakehouse is not None)
    sql = "\n".join(FINGERPRINT_SQL.format(name=name, kind="view" if kinds[name] == "VIEW" else "table") for name in relations)
    result: dict[str, Any] = {}
    for name, kind, rows, lower_sum, xor in duckdb_query(build_file, sql, session, fixture_lakehouse):
        result[name] = {"kind": kind, "rows": int(rows), "content": f"{lower_sum}:{xor}", "columns": []}
    for name, column, data_type in columns:
        if name in result:
            result[name]["columns"].append([column, data_type])
    skipped = sorted(set(kinds) - set(result))
    return {"relations": result, "views_skipped": skipped, "reservation": session.allocation}


@dataclass(frozen=True)
class Case:
    """One fixture case folder under data/package_fixture/ and the container paths the launcher mounts it at."""

    name: str
    folder: Path

    @property
    def packages(self) -> Path:
        """The set of the packages that the case's project pins, for offline builds [888]."""
        try:
            return dbt_package_archive.project_packages(self.folder / "project")
        except (dbt_package_archive.ArchiveError, OSError) as error:
            raise FixtureError(f"the case {self.name} has no dbt packages: {error}") from error

    @property
    def params(self) -> dict[str, Any]:
        """Return fixture paths and an empty variable map for the launcher template. Every dbt command of the case reads them, so each one gets packages that
        were compared just before it."""
        return {
            "case_host": str(self.folder.resolve()),
            "case_container": f"{CONTAINER_OUT}/{self.name}",
            "packages_host": str(self.packages),
            "dbt_vars": {},
        }


def plain_word(name: str) -> str:
    """The name of a case, or a part of one. A path or a pattern in it could name folders outside ``OUT``, so only one plain word is accepted."""
    if not CASE_NAME.fullmatch(name):
        raise FixtureError(f"{name!r} is not one plain word: use only letters, digits, '_', '-' and '.', and do not start with '.'")
    return name


def make_case(name: str, session: Session) -> Case:
    """Write a fixture case with generated seeds and synthetic bronze database."""
    plain_word(name)
    from scripts.lakehouse import run_staging_e2e as staging

    # A new folder per run: Docker Desktop's file sharing can show a folder deleted and recreated at the same path as
    # missing inside the container, so earlier runs of the case are removed and this one gets its own name.
    for earlier in OUT.glob(f"{name}--*"):
        if re.fullmatch(re.escape(name) + "--[0-9a-f]{8}", earlier.name) and earlier.is_dir() and not earlier.is_symlink():
            shutil.rmtree(earlier)
    name = f"{name}--{uuid.uuid4().hex[:8]}"
    folder = OUT / name
    folder.mkdir(parents=True)
    case = Case(name, folder)
    staging.fixture_project(ROOT / "dbt", folder, staging.BASE, frozenset())
    # A package problem stops the case here, before its bronze database is built.
    _ = case.packages
    objects = staging.BASE
    (folder / "bronze.csv").write_text(staging.fixture_csv(objects))
    (folder / "copies.csv").write_text(staging.copies_csv(objects))
    (folder / "metadata.json").write_text(json.dumps(staging.fixture_metadata(objects)))
    variables = f"SET VARIABLE fixture_csv = '{CONTAINER_OUT}/{name}/bronze.csv';\nSET VARIABLE copies_csv = '{CONTAINER_OUT}/{name}/copies.csv';\n"
    variables += f"SET VARIABLE metadata_json = '{CONTAINER_OUT}/{name}/metadata.json';\n"
    for table in staging.WIDE_COLUMNS:
        (folder / f"{table}.csv").write_text(staging.wide_csv(objects, table))
        variables += f"SET VARIABLE {table}_csv = '{CONTAINER_OUT}/{name}/{table}.csv';\n"
    (folder / "column_map.csv").write_text(staging.column_map_csv(objects))
    (folder / "file_periods.csv").write_text(staging.file_periods_csv(objects, frozenset()))
    variables += f"SET VARIABLE file_periods_csv = '{CONTAINER_OUT}/{name}/file_periods.csv';\n"
    (folder / "file_preambles.csv").write_text(staging.file_preambles_csv(objects))
    variables += f"SET VARIABLE file_preambles_csv = '{CONTAINER_OUT}/{name}/file_preambles.csv';\n"
    variables += f"SET VARIABLE column_map_csv = '{CONTAINER_OUT}/{name}/column_map.csv';\n"
    (folder / "bronze.sql").write_text(staging.fixture_bronze_sql(variables))
    params = {
        "case_host": str(folder.resolve()),
        "case_container": f"{CONTAINER_OUT}/{name}",
        "database": f"{CONTAINER_OUT}/{name}/fixture_lakehouse.duckdb",
        "sql_file": f"{CONTAINER_OUT}/{name}/bronze.sql",
    }
    result = session.run("fixture_init", f"init-{name}", [], params)
    if not result.ok:
        raise FixtureError(f"fixture bronze database failed: {result.stderr.strip()[-500:]}")
    return case


def dbt(case: Case, args: list[str], session: Session | None = None) -> tuple[int, str, dict[str, str]]:
    """Run dbt in the case and return the exit code, the output tail and each node's status from this invocation; without a session, the innermost
    allocation of ``reservation`` is used."""
    session = session or ACTIVE[-1]
    results = case.folder / "target" / "run_results.json"
    results.unlink(missing_ok=True)
    result = session.run("fixture_dbt", f"dbt-{uuid.uuid4().hex[:10]}", args, case.params)
    statuses: dict[str, str] = {}
    if results.exists():
        for item in json.loads(results.read_text())["results"]:
            unique_id = item["unique_id"]
            if unique_id in statuses:
                raise FixtureError(f"duplicate dbt result for {unique_id}")
            statuses[unique_id] = item["status"]
    return (result.exit_code if result.exit_code is not None else 1), (result.stdout + result.stderr).strip()[-800:], statuses


def selection(case: Case, arguments: list[str], session: Session) -> list[str]:
    """The node IDs dbt selects for the selection arguments (with any --exclude) and cautious indirect selection, sorted."""
    args = ["ls", "--select", *arguments, "--indirect-selection", "cautious", "--output", "json", "--output-keys", "unique_id", "--quiet"]
    result = session.run("fixture_dbt", f"ls-{uuid.uuid4().hex[:10]}", args, case.params)
    if not result.ok:
        raise FixtureError(f"dbt ls failed: {(result.stdout + result.stderr).strip()[-500:]}")
    return sorted(json.loads(line)["unique_id"] for line in result.stdout.splitlines() if line.startswith("{"))
