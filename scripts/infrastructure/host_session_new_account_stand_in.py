"""The AWS stand-in of a new account: a host whose databases, backup folder, catalog and tasks stay from one command to the next.

Every command of ``host_session`` runs in a process of its own, so ``NewAccountHost`` keeps its state in a folder: it reads the folder when a command starts
and ``save`` writes it when the command ends. The databases are the fake server of ``postgres_backup_fakes``. The setup of a database task is the real
``pg_databases.sh`` and the dump of a final backup is the real ``pg_backup_dump.sh``, both run against that server with restore on and no backup. The upload of
a finished dump is not run. The catalog steps and the reload refuse what the services refuse: Polaris without its bootstrap refuses the root credentials,
a principal needs the catalog and an approval for its namespaces, and the reload needs its principal and the namespace of the features. It is skipped while
no features run has published.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infrastructure.host_session_stand_in import BACKUP_SERVICE, SERVICES, StandInError, StandInHost
from scripts.infrastructure.postgres_backup_fakes import server, server_state
from scripts.infrastructure.run_postgres_backup_e2e import databases_shell, dump_environment, dump_shell, restore_environment

KEPT: tuple[str, ...] = (
    "desired",
    "instance_up_at",
    "terminate_at",
    "now",
    "prepared",
    "bootstrap_runs",
    "tasks",
    "services",
    "forced",
    "database_tasks",
    "setup_logs",
)
KEPT += ("objects", "checkout", "code_run", "tokens", "added", "catalog", "dumps")
PUBLISHED = "published"  # a file of this name in the folder says that a features run has published
FRESH = {"postgres": 0, "polaris": 0}  # what the first start of the postgres image leaves
FILLED = {"airflow": 40, "mlflow": 30, "mlflow_auth": 9}  # the tables that the services make in their own databases when they start
POLARIS_TABLES = 12
RELOAD_PRINCIPAL = "principal reader"
FEATURES_PRINCIPAL = "principal features"  # the step that makes the namespace of the features
FEATURE_SETS = ("m1", "m2", "m4")
DATABASES = ("polaris", "airflow", "mlflow", "mlflow_auth")  # the databases of a stack with MLflow and without the metadata catalog
REAL_CLOCK = (time.monotonic, time.sleep)


class NewAccountHost(StandInHost):
    """``StandInHost`` with a state that lasts (see the module)."""

    def __init__(self, faults: set[str], folder: Path) -> None:
        super().__init__(faults, code_fetch=True, catalog_setup=True, backup=True)
        self.folder, self.file = folder, folder / "host.json"
        self.service_tasks_for = {BACKUP_SERVICE}
        self.catalog: list[str] = []  # the catalog steps that ended well, in order
        self.dumps: list[int] = []  # the exit code of the dump of every final backup
        self.restore_counts = {}
        self.known = self.file.exists()
        if self.known:
            for name, value in json.loads(self.file.read_text(encoding="utf-8")).items():
                setattr(self, name, value)
        else:
            folder.mkdir(parents=True, exist_ok=True)
            server(folder, FRESH)

    def save(self) -> None:
        self.file.write_text(json.dumps({name: getattr(self, name) for name in KEPT}), encoding="utf-8")

    def tables(self) -> dict[str, int]:
        """The number of tables of every database of the server."""
        return {name: item["tables"] for name, item in server_state(self.folder / "server.json")["databases"].items()}

    def fill(self, tables: dict[str, int]) -> None:
        """The services make their tables in the databases that exist and have none."""
        state = server_state(self.folder / "server.json")
        for name, count in tables.items():
            if state["databases"].get(name, {"tables": count})["tables"] == 0:
                state["databases"][name]["tables"] = count
        (self.folder / "server.json").write_text(json.dumps(state), encoding="utf-8")

    def shell(self, run: Callable[[dict[str, str], Path], tuple[int, str]], environment: Callable[[Path, dict[str, int]], dict[str, str]]) -> tuple[int, str]:
        """Run a script of the services stack against the kept server, on the real clock and without the stand-in of this process."""
        kept = (self.folder / "server.json").read_text(encoding="utf-8")
        prepared = environment(self.folder, self.tables()) | {"PYTHONPATH": ""}
        (self.folder / "server.json").write_text(kept, encoding="utf-8")
        with mock.patch.object(time, "monotonic", REAL_CLOCK[0]), mock.patch.object(time, "sleep", REAL_CLOCK[1]):
            return run(prepared, self.folder)

    def setup_lines(self) -> list[str]:
        """The log of the databases container of the current database task. Its script runs once for each task."""
        task = self.database_task()
        if task not in self.setup_logs:
            code, output = self.shell(databases_shell, lambda folder, tables: restore_environment(folder, tables, {}))
            if code != 0:
                raise StandInError(f"SetupFailed: {output}")
            self.setup_logs[task] = output.splitlines()
        return self.setup_logs[task]

    def keep_setup_log(self) -> None:
        """``setup_lines`` keeps the log of every task whose setup ran."""

    def advance(self, seconds: float) -> None:
        """The tasks of a host end with its instance, and a service that runs has made its tables."""
        was_on = self.instance_up_at is not None
        super().advance(seconds)
        if was_on and self.instance_up_at is None:
            for service in self.services.values():
                service.update(running=0, forced_at=None, stop_at=None, state="IN_PROGRESS")
            for task in self.tasks.values():
                task.update(status="STOPPED", desired="STOPPED")
        if self.services[SERVICES["airflow_scheduler"]]["running"] == 1:
            self.fill(FILLED)

    def ecs_run_task(self, options: dict[str, list[str]]) -> dict[str, Any]:
        before = set(self.tasks)
        reply = super().ecs_run_task(options)
        for arn in set(self.tasks) - before:
            task = self.tasks[arn]
            if task["key"] == "postgres_final_backup":
                task["exit"], task["output"] = self.shell(dump_shell, lambda folder, _tables: dump_environment(folder, dict.fromkeys(DATABASES, 0)))
                self.dumps.append(task["exit"])
            if task["key"] == "polaris_bootstrap" and task["exit"] == 0:
                self.fill({"polaris": POLARIS_TABLES})
        return reply

    def reported_containers(self, task: dict[str, Any], container: dict[str, Any]) -> list[dict[str, Any]]:
        """The upload container of a final backup starts only after a dump that ended with 0, so without one it has no exit code."""
        dump, *others = super().reported_containers(task, container)
        if task["key"] == "postgres_final_backup" and task["exit"] != 0:
            others = [{name: value for name, value in item.items() if name != "exitCode"} for item in others]
        return [dump, *others]

    def catalog_setup_exit(self, options: dict[str, list[str]], code: int) -> int:
        command = json.loads(options["--overrides"][0])["containerOverrides"][0]["command"]
        step, given = command[2], dict(zip(command[3::2], command[4::2], strict=False))
        identity = given.get("--identity", "")
        refusal = ""
        if self.tables()["polaris"] == 0:
            refusal = "(authentication): Polaris refused the root credentials (HTTP 401)"
        elif step == "principal" and "catalog" not in self.catalog:
            refusal = "(catalog): catalog hai does not exist; run the catalog step first"
        elif step == "principal" and identity != "reader" and "--namespace-approval" not in given:
            refusal = "(approval): namespaces are absent; creating them needs --namespace-approval"
        if refusal:
            self.pending_output = f"aws catalog setup {step} {refusal}"
            return 1
        self.catalog.append(f"{step} {identity}".strip())
        return super().catalog_setup_exit(options, code)

    def reload_exit(self, options: dict[str, list[str]], code: int) -> int:
        refusal = ""
        if RELOAD_PRINCIPAL not in self.catalog:
            refusal = "the token exchange failed"
        elif FEATURES_PRINCIPAL not in self.catalog:
            refusal = "features.publish_runs cannot be loaded from the catalog (NoSuchTableError)"
        elif not (self.folder / PUBLISHED).exists():
            self.faults |= {f"reload_tables_absent:{model}" for model in FEATURE_SETS}
        ended = super().reload_exit(options, 1 if refusal else code)
        if refusal:
            self.pending_output = f"online_reload failed: {refusal}"
        return ended
