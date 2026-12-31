"""Check that every real DAG imports in the Airflow container as the services stack deploys it.

The scheduler and the DAG processor see only what ``infra/services/airflow.tf`` mounts: the dags folder and a list of single files of the ``orchestration``
package under ``/opt/hai/orchestration``. A module that a DAG needs and the list lacks makes the DAG fail to import, and no launch is ever made. This
suite copies exactly the mounted files into a scratch package, replaces only the Airflow SDK by a permissive stand-in and imports every file of ``dags/``
in a fresh interpreter (``airflow_import_probe``).
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

from scripts.orchestration.ecs_adapter_cases import require
from scripts.process import run_command
from scripts.quality.container_imports import Container, Entry, ImportGraph, locations, modules_at
from scripts.quality.container_mounts import Bind, Declarations, inventory

ROOT = Path(__file__).resolve().parents[2]
CHECK_COMPOSE = "services/orchestration/docker-compose.orchestration.yaml"
CHECK_SERVICE = "airflow-check"
CHECK_CHECKOUT = "/opt/hai/repo"  # where the check container's checkout folders sit; real_image_dags puts it first on the module search path
# The graph follows every definition of a module that the run imports. This one is an offline case of the rig that the in-image run never calls.
NOT_RUN = frozenset(
    {
        "scripts/orchestration/airflow_mode_cases.py scripts.infrastructure.services_apply",
        # The lineage cases (imported by airflow_mode_cases) read the publish plans from the code; the in-image run never calls them either.
        "scripts/orchestration/ecs_lineage_cases.py scripts.features",
        "scripts/orchestration/ecs_lineage_cases.py scripts.features.features_publish",
        "scripts/orchestration/ecs_lineage_cases.py scripts.lakehouse.bronze",
        "scripts/orchestration/ecs_lineage_cases.py scripts.lakehouse.gold_publish",
        "scripts/orchestration/ecs_lineage_cases.py scripts.lakehouse.silver_publish",
        # The event time case imports the project transport over a stand-in of the OpenLineage client; the in-image run never calls it either.
        "scripts/orchestration/ecs_lineage_cases.py services.lineage.http_transport",
        # The lineage stand-in helpers that ecs_lineage_cases shares with the bronze run cases; the in-image run never calls them either.
        "scripts/orchestration/ecs_lineage_cases.py scripts.lineage_standin",
        # The model set evidence case of airflow_mode_cases builds its pins with the writer's own functions; the in-image run never calls it either.
        "scripts/orchestration/airflow_mode_cases.py scripts.features",
        "scripts/orchestration/airflow_mode_cases.py scripts.features.feature_sets",
        "scripts/orchestration/airflow_mode_cases.py scripts.features.features_input",
        "scripts/orchestration/airflow_mode_cases.py scripts.features.features_publish",
        # The engine floor case of airflow_mode_cases reads the layer phases' task capacity against each family's reservation; the in-image run never calls it.
        "scripts/orchestration/airflow_mode_cases.py scripts.lakehouse.task_capacity",
    }
)
MOUNT = re.compile(r'containerPath\s*=\s*"/opt/hai/orchestration/([A-Za-z0-9_]+\.py)"')
# The files the launch library needs are listed once in ``airflow_launch_files`` and the stack generates one mount per entry under /opt/hai/<path>.
GENERATED_MOUNT = re.compile(r'^\s+code_[a-z0-9_]+\s*=\s*"orchestration/([A-Za-z0-9_]+\.py)"', re.MULTILINE)
# The same list also mounts the config and contract files that the modules read when a DAG imports (the host table names the training slots).
MOUNTED_DATA = re.compile(r'^\s+code_[a-z0-9_]+\s*=\s*"((?:config|data_contracts)/[A-Za-z0-9_./-]+\.json)"', re.MULTILINE)


# Every file and folder of the checkout that the stack mounts in an Airflow container: the generated list and the volumes that a task definition names itself.
LAUNCH_FILE = re.compile(r'^\s+code_[a-z0-9_]+\s*=\s*"([a-z_]+/[A-Za-z0-9_./-]+)"', re.MULTILINE)


def mounted_modules() -> list[str]:
    """The ``orchestration`` files that the Airflow containers receive, as the services stack lists them."""
    text = (ROOT / "infra/services/airflow.tf").read_text()
    names = [*MOUNT.findall(text), *GENERATED_MOUNT.findall(text)]
    require(bool(names) and "__init__.py" in names, "the Airflow mount lists no orchestration package")
    return names


def mounted_data() -> list[str]:
    """The config and contract files that the Airflow containers receive beside the orchestration modules, as the services stack lists them."""
    names = MOUNTED_DATA.findall((ROOT / "infra/services/airflow.tf").read_text())
    require("config/orchestration/host_jobs.json" in names, "the Airflow mount lists no host table")
    return names


def import_dags(modules: list[str]) -> dict[str, str]:
    """Import every DAG file against a package holding only ``modules`` and the mounted data files; return the errors by file name."""
    with tempfile.TemporaryDirectory(prefix="airflow_mount_") as scratch:
        package = Path(scratch) / "orchestration"
        package.mkdir()
        for name in modules:
            shutil.copyfile(ROOT / "orchestration" / name, package / name)
        for name in mounted_data():
            (Path(scratch) / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, Path(scratch) / name)
        dags = sorted(str(path) for path in (ROOT / "dags").glob("*.py"))
        require(bool(dags), "no DAG file found")
        done = run_command(sys.executable, ["-m", "scripts.orchestration.airflow_import_probe", scratch, json.dumps(dags)], cwd=ROOT, timeout=120)
        require(done.returncode == 0, "the import probe failed to run")
        found: dict[str, str] = json.loads(done.stdout.strip().splitlines()[-1])
        return found


def every_dag_imports_against_the_mounted_modules() -> None:
    failed = import_dags(mounted_modules())
    require(not failed, "a DAG cannot import in the Airflow container with only the mounted files")


def a_missing_module_is_found() -> None:
    """The check fails for the planted defect it exists for: a mount list without the training contract."""
    modules = [name for name in mounted_modules() if name != "training_contract.py"]
    failed = import_dags(modules)
    require(bool(failed) and all("training_contract" in message for message in failed.values()), "the planted omission was not named")


def the_real_image_run_imports_only_mounted_files() -> None:
    """The in-image DAG run (``real_image_dags``, started from ``in_image_checks``) imports first-party modules only from files that the
    ``airflow-check`` service mounts, including the ones that its production modules import (``layer_report`` needs ``scripts.lakehouse``)."""
    files = inventory(ROOT)
    declarations = Declarations(ROOT, files)
    binds = declarations.compose_binds(CHECK_COMPOSE, CHECK_SERVICE)
    roots = ("/opt/hai", CHECK_CHECKOUT)
    first_party = {name.split(".")[0] for name in modules_at(locations(declarations.python, binds), roots)}
    container = Container(f"{CHECK_COMPOSE}:{CHECK_SERVICE}", binds, roots, Entry("scripts.orchestration.real_image_dags"), CHECK_COMPOSE)
    found = sorted({f"{item.path} {item.name}" for item in ImportGraph(ROOT, declarations.python, container, first_party, {}).check()} - NOT_RUN)
    require(not found, "the in-image DAG run imports a file that the airflow-check service does not mount")


def library_imports(leave_out: str = "") -> list[str]:
    """The first-party imports of the launch library that no file mounted by the services stack holds, with ``leave_out`` taken off the mount list."""
    text = (ROOT / "infra/services/airflow.tf").read_text()
    files = sorted({*LAUNCH_FILE.findall(text), *(f"orchestration/{name}" for name in mounted_modules())} - {leave_out})
    binds = tuple(Bind(name, f"/opt/hai/{name}") for name in files)
    python = Declarations(ROOT, inventory(ROOT)).python
    container = Container("infra/services/airflow.tf", binds, ("/opt/hai",), Entry("orchestration.airflow_steps"), "infra/services/airflow.tf")
    return sorted({f"{item.path} {item.name}" for item in ImportGraph(ROOT, python, container, {"orchestration", "scripts"}, {}).check()})


def the_launch_library_imports_only_mounted_files() -> None:
    """A step imports the launch library when it runs, not when its DAG is read, so the import of the DAGs does not show a file that is not mounted."""
    found = library_imports()
    require(not found, f"the launch library imports a file that the services stack does not mount: {found}")
    require("orchestration/ecs_launch.py scripts.data_key" in library_imports("scripts/data_key.py"), "a file taken off the mount list is not named")


CASES: dict[str, Callable[[], None]] = {
    "every_dag_imports_against_the_mounted_modules": every_dag_imports_against_the_mounted_modules,
    "a_missing_module_is_found": a_missing_module_is_found,
    "the_real_image_run_imports_only_mounted_files": the_real_image_run_imports_only_mounted_files,
    "the_launch_library_imports_only_mounted_files": the_launch_library_imports_only_mounted_files,
}
