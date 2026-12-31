"""Put the AWS stand-in under the real entry point ``python -m scripts.infrastructure.host_session``, for ``host_session_entry_cases``.

The case starts the real command in a child process with a ``sitecustomize.py`` on its path that calls ``install``. ``install`` runs before the command's
module loads. It replaces what the command reads from outside (the project configuration, the Terraform outputs, the ``aws`` program and the clock) and
nothing of ``host_session`` or ``aws_tasks``, so the command runs as ``__main__`` and ``aws_tasks`` loads its own copy of the module, exactly as in
production. The scenario comes from the environment: ``HOST_SESSION_ENTRY_SCENARIO`` (JSON: ``faults``, ``tasks`` as ``{"family": ..., "ends_at": seconds
or null}``, ``host_on``, ``group``, ``group_reply`` (the host group as AWS answers it), ``code_task`` (what the services output holds for the code
one-shot), ``first_start``, ``folder`` (where a new account keeps its state, see ``host_session_new_account_stand_in``), ``absent`` and ``environment``,
``dev`` unless given), ``HOST_SESSION_ENTRY_RESULT`` (the file that receives the end state) and, for the plants,
``HOST_SESSION_ENTRY_SOURCE`` (a file that loads in place of ``scripts/infrastructure/host_session.py``). Time is virtual: a sleep advances the stand-in.
"""

from __future__ import annotations

import atexit
import importlib.abc
import importlib.machinery
import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from typing import Any
from unittest import mock

SCENARIO = "HOST_SESSION_ENTRY_SCENARIO"
RESULT = "HOST_SESSION_ENTRY_RESULT"
SOURCE = "HOST_SESSION_ENTRY_SOURCE"
MODULE = "scripts.infrastructure.host_session"
WRITES = {"set-desired-capacity", "run-task", "update-service", "stop-task"}


class SessionLoader(importlib.machinery.SourceFileLoader):
    """Load ``MODULE`` so that its sessions keep the marker of the Polaris bootstrap in ``marker``, not in the checkout."""

    def __init__(self, name: str, source: str, marker: Path) -> None:
        super().__init__(name, source)
        self.marker = marker

    def exec_module(self, module: Any) -> None:
        super().exec_module(module)
        opened = module.open_session

        def open_session(*arguments: Any, **keywords: Any) -> Any:
            session = opened(*arguments, **keywords)
            session.marker = self.marker
            return session

        module.open_session = open_session


class SourceFinder(importlib.abc.MetaPathFinder):
    """Load ``MODULE`` from ``source`` for every import of it, including the one that ``python -m`` makes."""

    def __init__(self, source: str, marker: Path) -> None:
        self.source, self.marker = source, marker

    def find_spec(self, name: str, path: object = None, target: object = None) -> importlib.machinery.ModuleSpec | None:
        return importlib.util.spec_from_file_location(name, self.source, loader=SessionLoader(name, self.source, self.marker)) if name == MODULE else None


def outputs(stand_in: Any) -> dict[str, dict[str, Any]]:
    """The Terraform outputs by stack that name the stand-in's cluster, group, provider, host address, services, one-shot tasks and features task."""
    platform = {
        "cluster_name": {"value": stand_in.CLUSTER},
        "host_autoscaling_group_name": {"value": stand_in.GROUP},
        "ec2_capacity_provider_name": {"value": stand_in.PROVIDER},
        "project_tag": {"value": stand_in.PROJECT},
        "host_private_ip": {"value": stand_in.HOST_ADDRESS},
    }
    services = {
        "service_names": {"value": dict(stand_in.SERVICES)},
        "one_shot_run_task": {"value": {key: {"task_definition": family} for key, family in stand_in.FAMILIES.items()}},
    }
    features = {"task_definition": stand_in.RELOAD_FAMILY, "container_environment": {"feast": ["RELEASE_MODEL"]}}
    return {"platform": platform, "services": services, "jobs": {"host_run_tasks": {"value": {"features": features}}}}


def install() -> None:
    """Set the stand-in up for this process; called from ``sitecustomize``."""
    from scripts import data_key
    from scripts.acquisition import cli_tools
    from scripts.infrastructure import host_session_stand_in as stand_in
    from scripts.infrastructure import render_platform_config, render_project_config

    scenario = json.loads(os.environ[SCENARIO])
    first_start = bool(scenario.get("first_start"))
    faults = set(scenario.get("faults", []))
    new_account: Any = None
    if first_start:
        from scripts.infrastructure.host_session_new_account_stand_in import NewAccountHost

        new_account = NewAccountHost(faults, Path(scenario["folder"]))
    host = new_account or stand_in.StandInHost(faults)
    if scenario.get("host_on") and not (new_account and new_account.known):
        host.desired, host.instance_up_at = 1, 0.0
    if scenario.get("group"):
        host.desired, host.instance_up_at = scenario["group"][0], 0.0 if scenario["group"][1] else None
    for task in scenario.get("tasks", []):
        arn = host.add_task(task["family"])
        if task.get("ends_at") is not None:
            host.tasks[arn]["stops_at"] = float(task["ends_at"])
    stacks = outputs(stand_in)
    if first_start:  # the stacks of a new account: every one-shot of a first start is registered and the backup is on
        for key in ("code_fetch", "catalog_setup", "postgres_final_backup"):
            stacks["services"]["one_shot_run_task"]["value"][key] = {"task_definition": host.families[key]}
        stacks["services"]["service_names"]["value"]["postgres_backup"] = stand_in.BACKUP_SERVICE
        stacks["platform"]["log_group_names"] = {"value": {"airflow": stand_in.LOG_GROUP, "postgres": stand_in.POSTGRES_LOG_GROUP}}
    if "code_task" in scenario:
        stacks["services"]["one_shot_run_task"]["value"]["code_fetch"] = scenario["code_task"]
    if "group_reply" in scenario:
        host.handlers[("autoscaling", "describe-auto-scaling-groups")] = lambda options: {"AutoScalingGroups": [scenario["group_reply"]]}
    for name in scenario.get("absent", []):
        for stack in (*stacks.values(), stacks["services"].get("one_shot_run_task", {}).get("value", {})):
            stack.pop(name, None)
    settings = {"aws_profile": stand_in.PROFILE, "aws_region": stand_in.REGION, "project_name": "stand_in", "environment": scenario.get("environment", "dev")}
    stand_in.JOBS_LOG_GROUP = f"{settings['project_name']}_jobs_{settings['environment']}"
    settings |= {"expected_account_id": "1" * 12} | ({"data_bucket_name": stand_in.RECORD_BUCKET} if first_start else {})
    os.environ[data_key.VARIABLE] = stand_in.STAND_IN_DATA_KEY.replace("us-west-2", stand_in.REGION)  # the stand-in key in the stand-in's region

    def terraform_outputs(directory: Path, *_arguments: object, **_keywords: object) -> dict[str, Any]:
        return stacks[Path(directory).name]

    # Under the real ``tolerant_runner``: only what the command reads from outside is replaced.
    mock.patch.object(render_project_config, "load_configuration", lambda *_: (settings, None)).start()
    mock.patch.object(render_platform_config, "terraform_document", terraform_outputs).start()
    mock.patch.object(cli_tools, "run_argv", lambda argv, **kwargs: host.runner(argv, **kwargs)).start()
    mock.patch.object(time, "monotonic", lambda: host.now).start()
    mock.patch.object(time, "sleep", host.advance).start()
    mock.patch.object(time, "time", lambda: stand_in.EPOCH.timestamp() + host.now).start()

    def record() -> None:
        state = {
            "desired": host.desired,
            "instance_up": host.instance_up_at is not None,
            "writes": [e["operation"] for e in host.log if e["operation"] in WRITES],
        }
        if new_account:
            new_account.save()
            state |= {
                "tables": new_account.tables(),
                "dumps": new_account.dumps,
                "catalog": new_account.catalog,
                "online": sorted(host.online),
                "reloads": len(host.reloads),
                "running": sorted(task["key"] for task in host.tasks.values() if task["status"] != "STOPPED"),
            }
        Path(os.environ[RESULT]).write_text(json.dumps(state), encoding="utf-8")

    atexit.register(record)
    source = os.environ.get(SOURCE) or str(Path(__file__).with_name("host_session.py"))
    sys.meta_path.insert(0, SourceFinder(source, Path(os.environ[RESULT]).with_name("polaris_bootstrap.launched")))
