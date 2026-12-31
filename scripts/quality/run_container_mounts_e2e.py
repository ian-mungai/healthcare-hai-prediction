"""Exercise the container import hook on source-only copies, including reconstructed missing mounts.

Run ``.venv/bin/python -m scripts.quality.run_container_mounts_e2e``. Each case invokes the actual pre-commit hook.
No application import, container, install or network operation runs. Evidence stays under ``data/e2e/container_mounts``.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from scripts.process import CompletedProcess, LaunchesNotStopped, ProcessGroupSurvived, SessionListingFailed, TimeoutExpired, run_command
from scripts.quality import container_mounts, dockerfile_layouts

ROOT = Path(__file__).resolve().parents[2]
CHECKER = "scripts/quality/container_mounts.py"
LAUNCHER = "orchestration/launcher.py"
COMPOSE = "docker-compose.yaml"
QUALITY = "scripts/lakehouse/silver_quality.py"
RUNTIME = "orchestration/dag_runtime.py"
ORCHESTRATION = "services/orchestration/docker-compose.orchestration.yaml"
CONTRACT_BIND = "orchestration/training_contract.py:/opt/hai/orchestration/training_contract.py:ro"
PIPELINE = "orchestration/pipeline_render.py"
TRAINING = "orchestration/training_render.py"
JOB = "scripts/training/job.py"
EXTRACT = "scripts/features/training_extract.py"
TERRAFORM_GROUPS = ("scripts/ci/groups/terraform_checks.sh", "scripts/ci/groups/terraform_services_checks.sh")
# Where the Terraform stacks read repository files from above their own folder. Each form starts somewhere else: ${path.module} at the folder of the file that
# declares the read (a child module's own folder, or the stack folder for a test), ${path.root}, ${path.cwd} and a path with no prefix at the stack folder
# where terraform runs. A read counts when its target is a file of the repository outside the stack folder. The jobs root's repository path is a prefix.
MODULE_FILE_READS = (r"\$\{path\.module\}/([A-Za-z0-9_./-]+)",)
STACK_FILE_READS = (r"\$\{path\.(?:root|cwd)\}/([A-Za-z0-9_./-]+)", r'"((?:\.\./)+[A-Za-z0-9_./-]*)')
REPOSITORY_FILE_READS = (r"\$\{local\.om_repo\}/([A-Za-z0-9_./-]+)",)
# The run deadline is a hang guard for the whole run, not part of what a case proves: every case has its own hook deadline. A fixed 720 s ran out before the
# last of the 52 cases on hosted runners (11 to 16 s a case with every group running at once, 3.5 s on an idle machine), and the run then printed
# "46/52 passed" with no failed case. The limit grows with the number of cases instead.
# A slow hosted runner on Nov 23 2026 (run 45143139244: the rebind E2E took 7 s against 4 s on the earlier run) held every case to its 30 s hook limit, so the
# run ended at 1,122 s with three cases never run. The hook limit of a case and the allowance of each case are now twice that pace (60 s), the owner rule of at
# least twice the measured hosted time.
RUN_BASE_SECONDS = 120
CASE_ALLOWANCE_SECONDS = 60
# Runs of a case whose hook the deadline stopped before the checker began: each repeat gets twice the seconds of the run before.
DEADLINE_ATTEMPTS = 3
STOP_UNCONFIRMED = (ChildProcessError, TimeoutExpired, LaunchesNotStopped, SessionListingFailed)
# Written into the Python start-up of the fixture's checker process only, so the case can tell a hook stopped before the checker began from one stopped after.
CHECKER_START_HOOK = (
    "import os, sys\n"
    "if 'scripts.quality.container_mounts' in getattr(sys, 'orig_argv', ()):\n"
    "    open(os.path.join(os.getcwd(), '.checker_started'), 'w').close()\n"
)
PYTHON = ROOT / ".venv/bin/python"


@dataclass(frozen=True)
class Case:
    """Source replacements and the independently specified hook result for one synthetic defect."""

    name: str
    files: dict[str, str]
    exit_code: int = 1
    messages: tuple[str, ...] = ()
    seconds: float = 60
    counts: tuple[tuple[str, int], ...] = ()


def injected(source: str, statement: str) -> str:
    anchor = "from __future__ import annotations\n"
    if source.count(anchor) != 1:
        raise ValueError("The synthetic import requires one future-import anchor")
    return source.replace(anchor, anchor + "\n" + statement + "\n", 1)


def replaced(source: str, old: str, new: str) -> str:
    if source.count(old) != 1:
        raise ValueError(f"The fixture replacement requires one occurrence: {old!r}")
    return source.replace(old, new, 1)


def scenarios(source: dict[str, str]) -> list[Case]:
    """Define observable import and mount failures before the checker implementation."""
    engine = "scripts/lakehouse/ecs_engine.py"
    engine_code = "from orchestration.pipeline_protocol import PipelineError\n"
    # Every Spark container mounts scripts and orchestration, and none mounts the feature store.
    outside_spark = "feature_store.definitions"
    helper = "scripts/lakehouse/mount_helper.py"
    runtime_import = injected(source[RUNTIME], "import orchestration.training_contract")
    if source[ORCHESTRATION].count(CONTRACT_BIND) != 4:
        raise ValueError("The orchestration stack no longer mounts the training contract in four places")
    unbound_contract = "".join(line for line in source[ORCHESTRATION].splitlines(keepends=True) if CONTRACT_BIND not in line)
    quality_import = injected(source[QUALITY], "from scripts.lakehouse import ecs_engine")
    session = "scripts/lakehouse/session.py"
    cases = [
        Case("current_main", {}, 0),
        Case(
            "past_training_contract",
            {RUNTIME: runtime_import, ORCHESTRATION: unbound_contract, "orchestration/training_contract.py": "VALUE = 'synthetic'\n"},
            messages=(RUNTIME, "orchestration.training_contract", "container services/orchestration/docker-compose.orchestration.yaml:airflow-scheduler"),
        ),
        Case(
            "training_job_import_outside_mounts",
            {"scripts/training/job.py": "import dags.training_dag\n"},
            messages=("scripts/training/job.py:1:", "dags.training_dag", "container launcher:training", "Entry points: scripts.training.job"),
        ),
        Case(
            "training_job_branch_unresolved",
            {
                TRAINING: replaced(source[TRAINING], '"scripts.training.job"', 'str("scripts.training.job")'),
                JOB: source[JOB] + "\nimport dags.training_dag\n",
            },
            messages=(TRAINING, "JobSpec module cannot be resolved statically"),
        ),
        Case(
            "training_extract_branch_unresolved",
            {
                TRAINING: replaced(source[TRAINING], '"scripts.features.training_extract"', 'str("scripts.features.training_extract")'),
                EXTRACT: source[EXTRACT] + "\nimport dags.training_dag\n",
            },
            messages=(TRAINING, "JobSpec module cannot be resolved statically"),
        ),
        Case(
            "training_snapshot_parent_name",
            {TRAINING: replaced(source[TRAINING], "{path.name}", "{path.parent.name}")},
            messages=(TRAINING, "unsupported snapshot mount form", "path.parent.name"),
        ),
        Case(
            "training_snapshot_outputs_iterator",
            {TRAINING: replaced(source[TRAINING], '(folder / "code").iterdir()', '(folder / "outputs").iterdir()')},
            messages=(TRAINING, "unsupported snapshot mount form", "'outputs'"),
        ),
        Case(
            "training_snapshot_unverified_folder",
            {TRAINING: replaced(source[TRAINING], '(folder / "code").iterdir()', '(output / "code").iterdir()')},
            messages=(TRAINING, "unsupported snapshot mount form", "'output' is not the snapshot folder"),
        ),
        Case(
            "training_snapshot_lookalike_name",
            {TRAINING: replaced(source[TRAINING], "code_digest.verify_snapshot(", "code_digest.fake_verify_snapshot(")},
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_other_module_function",
            {
                TRAINING: replaced(
                    replaced(source[TRAINING], "code_digest.verify_snapshot(", "verify_snapshot("),
                    "from orchestration import code_digest, training_contract",
                    "from orchestration import code_digest, training_contract\nfrom scripts.training.step_records import verify_snapshot",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_other_module_alias",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "from orchestration import code_digest, training_contract",
                    "from orchestration import training_contract\nfrom scripts.training import step_records as code_digest",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_reassigned",
            {TRAINING: source[TRAINING] + "\ncode_digest = object()\n"},
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_parameter",
            {TRAINING: replaced(source[TRAINING], "session: RoleSession | None) -> JobSpec:", "session: RoleSession | None, code_digest=None) -> JobSpec:")},
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_wildcard",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "from orchestration import code_digest, training_contract",
                    "from orchestration import code_digest, training_contract\nfrom scripts.training.step_records import *",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_verifier_overwritten",
            {TRAINING: source[TRAINING] + "\ncode_digest.verify_snapshot = lambda *args, **kwargs: {}\n"},
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_unrelated_local_alias",
            {TRAINING: source[TRAINING] + "\n\ndef unrelated():\n    from scripts.training import step_records as code_digest\n\n    return code_digest\n"},
            exit_code=0,
        ),
        Case(
            "training_snapshot_digest_type_checking",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "from orchestration import code_digest, training_contract",
                    "from typing import TYPE_CHECKING\nfrom orchestration import training_contract\n\n"
                    "if TYPE_CHECKING:\n    from orchestration import code_digest",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_in_try",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "from orchestration import code_digest, training_contract",
                    "from orchestration import training_contract\n\ntry:\n    from orchestration import code_digest\nexcept ImportError:\n    pass",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_match_capture",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "    record = code_digest.verify_snapshot(",
                    '    match {}:\n        case {"code_digest": code_digest}:\n            pass\n' + "    record = code_digest.verify_snapshot(",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_match_star",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "    record = code_digest.verify_snapshot(",
                    "    match []:\n        case [*code_digest]:\n            pass\n" + "    record = code_digest.verify_snapshot(",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_match_rest",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "    record = code_digest.verify_snapshot(",
                    "    match {}:\n        case {**code_digest}:\n            pass\n" + "    record = code_digest.verify_snapshot(",
                )
            },
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_module_match",
            {TRAINING: source[TRAINING] + "\nmatch 1:\n    case code_digest:\n        pass\n"},
            messages=(TRAINING, "unsupported snapshot mount form", "'folder' is not the snapshot folder the builder verifies"),
        ),
        Case(
            "training_snapshot_digest_ok_comprehension_target",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "    record = code_digest.verify_snapshot(",
                    "    unused = [code_digest for code_digest in ()]\n" + "    record = code_digest.verify_snapshot(",
                )
            },
            exit_code=0,
        ),
        Case(
            "training_snapshot_digest_ok_nested_helper_parameter",
            {
                TRAINING: replaced(
                    source[TRAINING],
                    "    record = code_digest.verify_snapshot(",
                    "    def helper(code_digest):\n        return code_digest\n\n    helper(1)\n" + "    record = code_digest.verify_snapshot(",
                )
            },
            exit_code=0,
        ),
        Case(
            "past_quality_engine",
            {QUALITY: quality_import, engine: engine_code},
            messages=(engine, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "past_spark_engine",
            {session: injected(source[session], "from scripts.lakehouse import ecs_engine"), engine: f"import {outside_spark}\n"},
            messages=(engine, outside_spark, "container launcher:spark/"),
        ),
        Case(
            "transitive_relative_import",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper as helper"),
                helper: "from .mount_bridge import VALUE\n",
                "scripts/lakehouse/mount_bridge.py": "from orchestration.pipeline_protocol import PipelineError\nVALUE = 1\n",
            },
            messages=("scripts/lakehouse/mount_bridge.py", "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "package_initializer",
            {
                QUALITY: injected(source[QUALITY], "import scripts.lakehouse.mount_fixture.leaf"),
                "scripts/lakehouse/mount_fixture/__init__.py": "import orchestration.pipeline_protocol\n",
                "scripts/lakehouse/mount_fixture/leaf.py": "VALUE = 1\n",
            },
            messages=("scripts/lakehouse/mount_fixture/__init__.py", "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "individual_airflow_mount",
            {RUNTIME: injected(source[RUNTIME], "from orchestration import graph")},
            messages=(RUNTIME, "orchestration.graph", "container services/orchestration/docker-compose.orchestration.yaml:airflow-scheduler"),
        ),
        Case(
            "literal_dynamic_import_alias",
            {
                QUALITY: injected(source[QUALITY], "from importlib import import_module as load\nhelper = load('scripts.lakehouse.mount_helper')"),
                helper: "import orchestration.pipeline_protocol\n",
            },
            messages=(helper, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "referenced_function_import",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse.mount_helper import invoke\ninvoke()"),
                helper: "def invoke():\n    import orchestration.pipeline_protocol\n",
            },
            messages=(helper, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "module_value_alias",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper\nother = mount_helper\nother.invoke()"),
                helper: "def invoke():\n    import orchestration.pipeline_protocol\n",
            },
            messages=(helper, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "module_passed_to_callback",
            {
                QUALITY: injected(
                    source[QUALITY], "from scripts.lakehouse import mount_helper\ndef callback(module):\n    module.invoke()\ncallback(mount_helper)"
                ),
                helper: "def invoke():\n    import orchestration.pipeline_protocol\n",
            },
            messages=(helper, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "relative_dynamic_import",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper"),
                helper: "import importlib\nimportlib.import_module('.mount_bridge', __package__)\n",
                "scripts/lakehouse/mount_bridge.py": "import orchestration.pipeline_protocol\n",
            },
            messages=("scripts/lakehouse/mount_bridge.py", "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "unused_host_command",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse.mount_helper import value\nvalue()"),
                helper: "def value():\n    return 1\n\ndef main():\n    import orchestration.pipeline_protocol\n\nif __name__ == '__main__':\n    main()\n",
            },
            0,
        ),
        Case(
            "third_party_is_not_executed",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper"),
                helper: "import synthetic_uninstalled_package\nraise RuntimeError('Source must never execute')\n",
            },
            0,
        ),
        Case(
            "cycle_still_checks_missing_import",
            {
                QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper"),
                helper: "from . import mount_bridge\n",
                "scripts/lakehouse/mount_bridge.py": "from . import mount_helper\nimport orchestration.pipeline_protocol\n",
            },
            messages=("scripts/lakehouse/mount_bridge.py", "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
        ),
        Case(
            "mount_target_is_not_python_path",
            {
                COMPOSE: replaced(
                    source[COMPOSE],
                    "- ./scripts:/workspace/scripts:ro\n      - ./data/analytics/dbt:/workspace/build:ro",
                    "- ./scripts:/workspace/elsewhere:ro\n      - ./data/analytics/dbt:/workspace/build:ro",
                )
            },
            messages=("scripts.lakehouse.silver_quality", "container docker-compose.yaml:quality"),
        ),
        Case(
            "missing_mount",
            {
                COMPOSE: replaced(
                    source[COMPOSE],
                    "- ./scripts:/workspace/scripts:ro\n      - ./data/analytics/dbt:/workspace/build:ro",
                    "- ./data/analytics/dbt:/workspace/build:ro",
                )
            },
            messages=("scripts.lakehouse.silver_quality", "container docker-compose.yaml:quality"),
        ),
        Case(
            "new_launcher_job",
            {
                LAUNCHER: replaced(
                    source[LAUNCHER],
                    '    "pins": {',
                    '    "synthetic_job": {"template": "spark_e2e", "module": "feature_store.synthetic_job", '
                    '"writes": (), "aws": False, "grammar": {}},\n    "pins": {',
                ),
                # The Spark containers mount scripts, orchestration and config, so a module under another source root is out of reach.
                "feature_store/synthetic_job.py": "VALUE = 1\n",
            },
            messages=("feature_store.synthetic_job", "container launcher:spark/synthetic_job"),
        ),
        Case(
            "renamed_lineage_package",
            {"services/lineage/http_transport.py": injected(source["services/lineage/http_transport.py"], "import orchestration.graph")},
            messages=(
                "services/lineage/http_transport.py",
                "orchestration.graph",
                "container services/orchestration/docker-compose.orchestration.yaml:airflow-scheduler",
            ),
        ),
        Case(
            "baked_ui_entry_point",
            {"services/analytics/ui_relay.py": injected(source["services/analytics/ui_relay.py"], "import orchestration.pipeline_protocol")},
            messages=("services/analytics/ui_relay.py", "orchestration.pipeline_protocol", "container docker-compose.yaml:analytics-ui"),
        ),
        Case(
            "baked_script_missing_sibling",
            {
                "services/analytics/ui_relay.py": injected(source["services/analytics/ui_relay.py"], "import mount_helper"),
                "services/analytics/mount_helper.py": "VALUE = 1\n",
            },
            messages=("services/analytics/ui_relay.py", "mount_helper", "container docker-compose.yaml:analytics-ui"),
        ),
        Case(
            "unparseable_imported_source",
            {QUALITY: injected(source[QUALITY], "from scripts.lakehouse import mount_helper"), helper: "def broken(:\n"},
            messages=(helper, "syntax"),
        ),
        Case(
            "harness_hook_deadline_stops_its_process_group",
            {
                CHECKER: replaced(
                    source[CHECKER],
                    "findings, count = check(args.root)",
                    "import time\n        Path('deadline_started').write_text('started')\n        time.sleep(60)\n        findings, count = check(args.root)",
                )
            },
            124,
            ("deadline exceeded",),
            5,
        ),
    ]

    def service(spec: str) -> str:
        return replaced(source[COMPOSE], "services:\n", "services:\n  synthetic_python:\n" + spec)

    declaration = "container docker-compose.yaml:synthetic_python"
    launch_quality = "container launcher:quality_validate"
    module_service = "    image: synthetic:1\n    command: [python, -m, scripts.lakehouse.silver_quality]\n    volumes: [./scripts:/workspace/scripts:ro]\n"
    cases.extend(
        [
            Case(
                "shell_wrapped_python_command",
                {COMPOSE: service("    image: synthetic:1\n    entrypoint: [sh, -c, 'python -m scripts.lakehouse.silver_quality']\n")},
                messages=("docker-compose.yaml:1:", declaration, "Python entry point cannot be resolved"),
            ),
            Case(
                "compose_working_folder_unresolved",
                {COMPOSE: service(module_service)},
                messages=("docker-compose.yaml:1:", declaration, "working folder cannot be resolved"),
            ),
            Case(
                "explicit_pythonpath_without_working_folder",
                {COMPOSE: service(module_service + "    environment: {PYTHONPATH: /workspace}\n")},
                0,
            ),
            Case(
                "script_does_not_gain_working_folder",
                {
                    COMPOSE: service(
                        "    image: synthetic:1\n    working_dir: /workspace\n    command: [python, scripts/mount_fixture.py]\n"
                        "    volumes: [./scripts:/workspace/scripts:ro, ./orchestration:/workspace/orchestration:ro]\n"
                    ),
                    "scripts/mount_fixture.py": "import orchestration.pipeline_protocol\n",
                },
                messages=("scripts/mount_fixture.py:1:", "orchestration.pipeline_protocol", declaration),
            ),
            Case(
                "script_explicit_pythonpath",
                {
                    COMPOSE: service(
                        "    image: synthetic:1\n    working_dir: /workspace\n    command: [python, scripts/mount_fixture.py]\n"
                        "    environment: {PYTHONPATH: /workspace}\n"
                        "    volumes: [./scripts:/workspace/scripts:ro, ./orchestration:/workspace/orchestration:ro]\n"
                    ),
                    "scripts/mount_fixture.py": "import orchestration.pipeline_protocol\n",
                },
                0,
            ),
            Case(
                "relative_script_working_folder_unresolved",
                {
                    COMPOSE: service(
                        "    image: synthetic:1\n    command: [python, scripts/mount_fixture.py]\n"
                        "    environment: {PYTHONPATH: /workspace}\n    volumes: [./scripts:/workspace/scripts:ro]\n"
                    ),
                    "scripts/mount_fixture.py": "VALUE = 1\n",
                },
                messages=("docker-compose.yaml:1:", declaration, "working folder cannot be resolved"),
            ),
            Case(
                "launcher_changed_working_folder",
                {
                    LAUNCHER: replaced(
                        source[LAUNCHER],
                        '[*mounts, *extra], int(inp.values["JOB_MEMORY_LIMIT"]), "none", workdir="/workspace"\n',
                        '[*mounts, *extra], int(inp.values["JOB_MEMORY_LIMIT"]), "none", workdir="/unmounted"\n',
                    )
                },
                messages=("scripts.lakehouse.silver_quality", launch_quality),
            ),
            Case(
                "launcher_working_folder_unresolved",
                {
                    LAUNCHER: replaced(
                        source[LAUNCHER],
                        '[*mounts, *extra], int(inp.values["JOB_MEMORY_LIMIT"]), "none", workdir="/workspace"\n',
                        '[*mounts, *extra], int(inp.values["JOB_MEMORY_LIMIT"]), "none", workdir=inp.params["folder"]\n',
                    )
                },
                messages=(LAUNCHER + ":", "working folder cannot be resolved"),
            ),
            Case(
                "unclassified_compose_python_mount",
                {
                    COMPOSE: service("    image: synthetic:1\n    volumes: [./plugins:/opt/airflow/plugins:ro]\n"),
                    "plugins/synthetic_plugin.py": "import orchestration.pipeline_protocol\n",
                },
                messages=("docker-compose.yaml:1:", declaration, "unclassified Python mount", "plugins"),
            ),
            Case(
                "unclassified_launcher_python_mount",
                {
                    LAUNCHER: replaced(
                        source[LAUNCHER],
                        '        entrypoint = ["python", "-m", module]\n',
                        '        mounts.append(Mount(str(self.checkout / "plugins"), "/workspace/plugins", True))\n'
                        '        entrypoint = ["python", "-m", module]\n',
                    ),
                    "plugins/synthetic_plugin.py": "VALUE = 1\n",
                },
                messages=(LAUNCHER + ":", launch_quality, "unclassified Python mount", "plugins"),
            ),
            Case(
                "renamed_mount_helper",
                {LAUNCHER: source[LAUNCHER].replace("spark_mounts", "python_source_mounts")},
                0,
            ),
            Case(
                "pipeline_mount_edit",
                {
                    PIPELINE: replaced(
                        source[PIPELINE],
                        '        (str(checkout / "orchestration"), "/workspace/orchestration", True),\n'
                        '        (str(checkout / "data_contracts/lakehouse"), "/workspace/data_contracts/lakehouse", True),\n',
                        '        (str(checkout / "data_contracts/lakehouse"), "/workspace/data_contracts/lakehouse", True),\n',
                    )
                },
                messages=("orchestration.pipeline_protocol", "container launcher:pipeline/probe_spec"),
            ),
            Case(
                "new_gold_job",
                {
                    LAUNCHER: replaced(
                        source[LAUNCHER],
                        "GOLD_JOBS: dict[str, dict[str, Any]] = {\n",
                        "GOLD_JOBS: dict[str, dict[str, Any]] = {\n"
                        f'    "synthetic_gold": {{"module": "{outside_spark}", "step": None, "principal": "writer", "sealed": False}},\n',
                    )
                },
                messages=(outside_spark, "container launcher:spark/synthetic_gold"),
            ),
            Case(
                "unreferenced_entry_function",
                {QUALITY: source[QUALITY] + "\ndef synthetic_unused():\n    import orchestration.pipeline_protocol\n"},
                messages=(QUALITY, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
            ),
            Case(
                "class_method_import",
                {
                    QUALITY: injected(source[QUALITY], "from scripts.lakehouse.mount_helper import Runner\nRunner().invoke()"),
                    helper: "class Runner:\n    def invoke(self):\n        import orchestration.pipeline_protocol\n",
                },
                messages=(helper, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
            ),
            Case(
                "type_checking_imports",
                {
                    QUALITY: injected(
                        source[QUALITY],
                        "from typing import TYPE_CHECKING\nimport typing as t\n"
                        "if TYPE_CHECKING:\n    import orchestration.pipeline_protocol\n"
                        "def synthetic_types():\n    if t.TYPE_CHECKING:\n        import orchestration.pipeline_protocol\n",
                    )
                },
                0,
            ),
            Case(
                "type_checking_else_still_runs",
                {
                    QUALITY: injected(
                        source[QUALITY], "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    pass\nelse:\n    import orchestration.pipeline_protocol"
                    )
                },
                messages=(QUALITY, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
            ),
            Case(
                "guarded_import_still_fails",
                {QUALITY: injected(source[QUALITY], "try:\n    import orchestration.pipeline_protocol\nexcept ImportError:\n    pass")},
                messages=(QUALITY, "orchestration.pipeline_protocol", "container docker-compose.yaml:quality"),
            ),
            Case(
                "grouped_import_diagnostic",
                {RUNTIME: injected(source[RUNTIME], "import orchestration.pipeline_protocol")},
                messages=(RUNTIME, "orchestration.pipeline_protocol", "airflow-scheduler", "airflow-apiserver"),
                counts=((RUNTIME + ":", 1),),
            ),
            Case(
                "removed_warn_option",
                {
                    ".pre-commit-config.yaml": replaced(
                        source[".pre-commit-config.yaml"],
                        "entry: .venv/bin/python -m scripts.quality.container_mounts\n",
                        "entry: .venv/bin/python -m scripts.quality.container_mounts --warn\n",
                    )
                },
                messages=("unrecognized arguments: --warn",),
            ),
            Case(
                "bronze_writer_missing_acquisition_import",
                {
                    COMPOSE: service(
                        "    image: synthetic:1\n    working_dir: /workspace\n"
                        "    command: [python, -m, scripts.lakehouse.mount_writer]\n"
                        "    volumes: [./scripts/lakehouse:/workspace/scripts/lakehouse:ro]\n"
                    ),
                    "scripts/lakehouse/mount_writer.py": "from scripts.acquisition import synthetic_source\n",
                    "scripts/acquisition/synthetic_source.py": "VALUE = 1\n",
                },
                messages=("scripts/lakehouse/mount_writer.py:1:", "scripts.acquisition", declaration),
            ),
            Case(
                "long_checkout_variable_bind",
                {
                    COMPOSE: replaced(
                        source[COMPOSE],
                        "- ./scripts:/workspace/scripts:ro\n      - ./data/analytics/dbt:/workspace/build:ro",
                        "- type: bind\n        source: ${SYNTHETIC_REPO}/scripts\n        target: /workspace/scripts\n        read_only: true\n"
                        "      - ./data/analytics/dbt:/workspace/build:ro",
                    )
                },
                0,
            ),
        ]
    )
    return cases


def group_stack_files() -> list[str]:
    """The repository files the two Terraform stack groups (terraform_checks and terraform_services_checks) copy beside every stack, from both lists."""
    names: list[str] = []
    for group in TERRAFORM_GROUPS:
        found = re.search(r"for config_read_by_stacks in ([^;]+); do", (ROOT / group).read_text(encoding="utf-8"))
        names += [name for name in (found.group(1).split() if found else []) if name not in names]
    return names


def stack_folder(root: Path, path: Path) -> Path:
    """The folder terraform runs in for a file below infra: its stack, or infra itself for the storage stack and its tests."""
    first = path.relative_to(root / "infra").parts[0]
    stack = root / "infra" / first
    return stack if stack != path and stack.is_dir() and any(stack.glob("*.tf")) else root / "infra"


def copied_with_stack(root: Path, stack: Path, target: Path) -> bool:
    """Whether the CI tree of the stack holds the file anyway: it is below the stack folder, and for the storage stack not below a nested stack's folder."""
    if not target.is_relative_to(stack):
        return False
    nested = target.relative_to(stack).parts[0] if stack == root / "infra" and target.parent != stack else None
    return nested is None or not any((stack / nested).glob("*.tf"))


def stack_read_files(root: Path = ROOT) -> set[str]:
    """Every repository file below the repository root that a stack, a child module or a stack test reads outside its stack folder."""
    root = root.resolve()
    names: set[str] = set()
    for pattern in ("*.tf", "*.tftest.hcl"):
        for path in (root / "infra").rglob(pattern):
            if ".terraform" in path.parts:
                continue
            text = path.read_text(encoding="utf-8")
            stack = stack_folder(root, path)
            module = stack if path.name.endswith(".tftest.hcl") else path.parent
            starts = [(module, expression) for expression in MODULE_FILE_READS] + [(stack, expression) for expression in STACK_FILE_READS]
            for start, expression in starts:
                for reach in re.findall(expression, text):
                    target = Path(os.path.normpath(start / reach))
                    if target.is_file() and target.is_relative_to(root) and not copied_with_stack(root, stack, target):
                        names.add(target.relative_to(root).as_posix())
            for expression in REPOSITORY_FILE_READS:
                names.update(name for name in re.findall(expression, text) if (root / name).is_file())
    return names


def stack_file_read_guard_case() -> dict[str, object]:
    """Plant each form of read above a stack folder in a synthetic tree and require the guard to list exactly the files read outside the stack."""
    files = {
        "infra/platform/main.tf": (
            'locals {\n  images = jsondecode(file("${path.module}/../services/images.json")).images\n  own = file("${path.module}/policies/own.json")\n}\n'
        ),
        "infra/platform/policies/own.json": "{}\n",
        "infra/services/images.json": "{}\n",
        "infra/services/variables.tf": "\n",
        "infra/iam/tests/bare.tftest.hcl": 'locals {\n  a = jsondecode(file("../../config/bare.json"))\n}\n',
        "infra/iam/main.tf": (
            'locals {\n  b = jsondecode(file("${path.module}/../../config/two_levels.json"))\n  c = file("${path.module}/../../config/absent.json")\n}\n'
        ),
        "infra/jobs/host.tf": 'module "flow" {\n  source = "../services/tests/flow"\n}\n',
        "infra/services/tests/flow/main.tf": "\n",
        # A child module resolves ${path.module} from its own folder: this read stays inside the platform stack, whatever the sibling stack holds.
        "infra/platform/modules/reader/main.tf": 'locals {\n  inside = file("${path.module}/../services/variables.tf")\n}\n',
        "infra/platform/modules/services/variables.tf": "\n",
        # The same module reaching the repository root is a dependency the isolated CI tree needs.
        "infra/platform/modules/reader/external.tf": 'locals {\n  outside = file("${path.module}/../../../../config/external.json")\n}\n',
        # A path with no module prefix and a path.root path both start at the stack folder, even in a child module.
        "infra/platform/modules/reader/bare.tf": (
            'locals {\n  bare = file("../../config/child_bare.json")\n  rooted = file("${path.root}/../services/root_read.json")\n}\n'
        ),
        # The storage stack is the infra folder itself: its tests and files start there.
        "infra/tests/storage.tftest.hcl": 'locals {\n  a = file("../config/storage.json")\n  b = file("${path.module}/../config/storage_module.json")\n}\n',
        "infra/main.tf": 'locals {\n  c = file("${path.module}/../config/storage_main.json")\n}\n',
        "infra/iam/policies/nested.json": "{}\n",
        "infra/storage_note.tf": 'locals {\n  d = file("${path.module}/iam/policies/nested.json")\n  e = file("${path.module}/tests/inside.json")\n}\n',
        "infra/tests/inside.json": "{}\n",
        "config/bare.json": "{}\n",
        "config/two_levels.json": "{}\n",
        "config/external.json": "{}\n",
        "config/child_bare.json": "{}\n",
        "infra/services/root_read.json": "{}\n",
        "config/storage.json": "{}\n",
        "config/storage_module.json": "{}\n",
        "config/storage_main.json": "{}\n",
    }
    expected = {
        "infra/services/images.json",
        "config/bare.json",
        "config/two_levels.json",
        "config/external.json",
        "config/child_bare.json",
        "infra/services/root_read.json",
        "infra/iam/policies/nested.json",
        "config/storage.json",
        "config/storage_module.json",
        "config/storage_main.json",
    }
    with tempfile.TemporaryDirectory(prefix="stack_reads.") as folder:
        for name, text in files.items():
            target = Path(folder) / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        found = stack_read_files(Path(folder))
    checks = {
        "a one-level relative read is listed": "infra/services/images.json" in found,
        "a read with no module prefix is listed": "config/bare.json" in found,
        "a two-level read is listed": "config/two_levels.json" in found,
        "a read from a child module that stays inside its stack is not listed as the sibling stack's file": "infra/services/variables.tf" not in found,
        "a read from a child module that leaves its stack is listed": "config/external.json" in found,
        "a child module path without the module prefix starts at the stack folder": "config/child_bare.json" in found,
        "a path.root path starts at the stack folder": "infra/services/root_read.json" in found,
        "the storage stack reads start at the infra folder": {"config/storage.json", "config/storage_module.json", "config/storage_main.json"} <= found,
        "the storage stack lists a file of a nested stack but not one of its own folders": "infra/iam/policies/nested.json" in found
        and "infra/tests/inside.json" not in found,
        "nothing but the files read outside a stack is listed": found == expected,
    }
    return {"name": "stack_file_read_guard", "passed": all(checks.values()), "guard_checks": checks, "found": sorted(found)}


def image_bind_parsing_case() -> dict[str, object]:
    """The files an image copies into its final stage are the same however Docker lets the FROM and COPY instructions be written: every layout of
    ``dockerfile_layouts``, a line that ends in an escaped backslash and a file with another escape character."""
    plain = "\n".join(("FROM base AS build", "COPY builder_only.py /app/", "FROM base", "COPY kept.py /app/", "COPY --from=build /app/builder_only.py /app/"))
    texts = {layout: dockerfile_layouts.written(plain, layout) for layout in dockerfile_layouts.LAYOUTS}
    texts["a comment line that names a copy"] = plain + "\n# COPY comment.py /app/"
    texts["a copy after a line that ends in an escaped backslash"] = plain.replace("COPY kept.py", dockerfile_layouts.ESCAPED_BACKSLASH + "COPY kept.py")
    texts["an escape directive"] = "# escape=`\n" + plain.replace("COPY kept.py /app/", "COPY `\n  kept.py /app/")
    expected = [("image/kept.py", "/app/kept.py")]
    wrong = {}
    with tempfile.TemporaryDirectory(prefix="image_binds.") as folder:
        (Path(folder) / "image").mkdir()
        checker: Any = SimpleNamespace(root=Path(folder), files={"image/Dockerfile"})
        for name, text in texts.items():
            (Path(folder) / "image/Dockerfile").write_text(text + "\n", encoding="utf-8")
            try:
                found: object = [(bind.source, bind.target) for bind in container_mounts.Declarations.image_binds(checker, "image")]
            except ValueError as error:
                found = f"refused: {error}"
            if found != expected:
                wrong[name] = found
        for name, start in dockerfile_layouts.REFUSED_STARTS.items():
            (Path(folder) / "image/Dockerfile").write_text(start + plain + "\n", encoding="utf-8")
            with contextlib.suppress(ValueError):
                wrong[name] = [(bind.source, bind.target) for bind in container_mounts.Declarations.image_binds(checker, "image")]
    output = (
        "".join(f"{name}: read {found}, expected {expected} or a refusal\n" for name, found in wrong.items())
        or f"{len(texts)} layouts read alike and {len(dockerfile_layouts.REFUSED_STARTS)} starts refused"
    )
    return {"name": "image_bind_parsing", "passed": not wrong, "output": output}


def remaining(deadline: float, cap: float) -> float:
    seconds = min(cap, deadline - time.monotonic())
    if seconds <= 0:
        raise TimeoutError("The container import run exceeded its run deadline")
    return seconds


def snapshot(deadline: float) -> dict[str, str]:
    listed = run_command("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT, timeout=remaining(deadline, 30), check=True).stdout
    files = {}
    for name in sorted(set(listed.split("\0")) - {""}):
        path = Path(name)
        if path.parts[0] in {"data", "plans", ".venv", ".tools", ".git", ".aws", ".codex", ".agents"}:
            continue
        if path.suffix in {".py", ".sh"} or path.name == "Dockerfile" or "compose" in path.name and path.suffix in {".yaml", ".yml"}:
            if (ROOT / path).is_symlink():
                raise ValueError(f"{name}: source symlinks are not supported")
            files[name] = (ROOT / path).read_text(encoding="utf-8")
    files[".pre-commit-config.yaml"] = (ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
    # The CI group selector reads the launcher input list; the terraform_checks body copies the other files into every stack it checks.
    for name in ("config/quality/ci_groups.json", "config/quality/job_durations.json", "config/quality/launcher_inputs.json", *group_stack_files()):
        files[name] = (ROOT / name).read_text(encoding="utf-8")
    files[".gitignore"] = ".venv/\n.cache/\n"
    return files


def fixture(files: dict[str, str], folder: Path, workspace: Path, deadline: float) -> dict[str, str]:
    folder.mkdir()
    for name, content in files.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    (folder / ".venv").symlink_to(ROOT / ".venv", target_is_directory=True)
    environment = {key: value for key, value in os.environ.items() if not key.startswith(("GIT_", "AWS_", "PRE_COMMIT_")) and key != "PYTHONPATH"}
    environment.update(PYTHONDONTWRITEBYTECODE="1", PRE_COMMIT_HOME=str(workspace / "pre_commit_cache"))
    run_command("git", ["init", "--quiet", str(folder)], env=environment, timeout=remaining(deadline, 15), check=True)
    run_command("git", ["add", "--", *sorted(files)], cwd=folder, env=environment, timeout=remaining(deadline, 15), check=True)
    return environment


def bounded(program: str, arguments: list[str], folder: Path, environment: dict[str, str], deadline: float, seconds: float = 60) -> CompletedProcess[str]:
    """Run a fixture command under the repository's process-group deadline entry point."""
    seconds = min(seconds, deadline - time.monotonic() - 70)
    if seconds < 4:
        raise TimeoutError("The container import cases exhausted their run deadline, including process-group cleanup")
    child_environment = environment | {"HAI_DEADLINE_UTC": str(time.time() + seconds + 2)}
    result = run_command(
        str(PYTHON),
        [str(ROOT / "services/hai/deadline_run.py"), program, *arguments],
        cwd=folder,
        env=child_environment,
        timeout=seconds + 70,
    )
    if result.returncode == 123:
        raise ChildProcessError("The fixture command's process group did not stop: " + result.stderr)
    return result


def stopped_before_checker(case: Case, row: dict[str, object]) -> bool:
    """Return True when the deadline stopped the hook before the checker began, which says nothing about the checker.

    A stop after the checker began is a result and is never repeated: the checker is slower than its limit, or a defect keeps it from ending.
    """
    return row["observed_exit"] == 124 and not row["checker_started"]


def run_case(case: Case, source: dict[str, str], workspace: Path, deadline: float) -> dict[str, object]:
    """Run a case. A hook that a busy machine delayed past its seconds before the checker began is repeated with twice the seconds."""
    row = run_case_once(case, source, workspace, deadline, case.name)
    attempts = 1
    while stopped_before_checker(case, row) and attempts < DEADLINE_ATTEMPTS:
        attempts += 1
        case = replace(case, seconds=case.seconds * 2)
        row = run_case_once(case, source, workspace, deadline, f"{case.name}_attempt_{attempts}")
    return {**row, "attempts": attempts, "seconds": case.seconds}


def run_case_once(case: Case, source: dict[str, str], workspace: Path, deadline: float, folder_name: str) -> dict[str, object]:
    folder = workspace / folder_name
    environment = fixture(source | case.files, folder, workspace, deadline)
    start_folder = workspace / "checker_start"
    start_folder.mkdir(exist_ok=True)
    (start_folder / "sitecustomize.py").write_text(CHECKER_START_HOOK, encoding="utf-8")
    marker = folder / ".checker_started"
    environment = environment | {"PYTHONPATH": str(start_folder)}
    arguments = ["-m", "pre_commit", "run", "container-mounts", "--all-files", "--verbose"]
    result = bounded(str(PYTHON), arguments, folder, environment, deadline, case.seconds)
    output = result.stdout + result.stderr
    deadline_started = (folder / "deadline_started").is_file()
    if result.returncode == 124:
        output += "hook deadline exceeded; the deadline wrapper confirmed process-group cleanup\n"
    return {
        "name": case.name,
        "expected_exit": case.exit_code,
        "observed_exit": result.returncode,
        "expected_messages": case.messages,
        "expected_counts": case.counts,
        "kind": "harness" if case.name.startswith("harness_") else "checker",
        "passed": result.returncode == case.exit_code
        and all(message in output for message in case.messages)
        and all(output.count(fragment) == count for fragment, count in case.counts)
        and (case.exit_code != 124 or deadline_started),
        "command": ".venv/bin/python " + " ".join(arguments),
        "output": output,
        "fixture_changes": case.files,
        "process_group_cleanup": "confirmed by the deadline entry point",
        "deadline_command_started": deadline_started,
        "checker_started": marker.is_file(),
    }


def ci_case(source: dict[str, str], workspace: Path, deadline: float, name: str = "ci_selection_and_dispatch") -> dict[str, object]:
    folder = workspace / name
    files = dict(source)
    files["scripts/quality/timing.sh"] = (
        'timed() { label="$1"; shift; printf "COMMAND %s: %s\\n" "$label" "$*"; case "$1" in run_item|run_group) "$@" ;; esac; }\ntiming_table() { :; }\n'
    )
    environment = fixture(files, folder, workspace, deadline)
    selected = {}
    paths = [COMPOSE, ORCHESTRATION, "services/lakehouse/spark/Dockerfile", "config/example.compose.yaml"]
    for path in paths:
        result = run_command(
            str(PYTHON),
            ["-m", "scripts.quality.ci_groups", "plan", "--scope", "paths", "--part", "core", "--path", path],
            cwd=folder,
            env=environment,
            timeout=remaining(deadline, 15),
        )
        selected[path] = result.returncode == 0 and "repository_code_checks" in json.loads(result.stdout)["run"]
    # As on hosted CI: a local run first fills the Terraform provider cache from the lock files, which this fixture does not hold.
    environment.update(CI_PART="core", CI_SCOPE="full", PYTHON_BIN=str(PYTHON), GITHUB_ACTIONS="true")
    result = bounded("/bin/bash", ["scripts/run_ci.sh"], folder, environment, deadline)
    output = result.stdout + result.stderr
    commands = ("-m scripts.quality.container_mounts", "-m scripts.quality.run_container_mounts_e2e")
    dispatched = {command: output.count(command) == 1 for command in commands}
    unlisted = sorted(stack_read_files() - set(group_stack_files()))
    return {
        "name": name,
        "passed": result.returncode == 0 and all(selected.values()) and all(dispatched.values()) and not unlisted,
        "observed_exit": result.returncode,
        "path_selection": selected,
        "dispatched_once": dispatched,
        "stack_files_not_copied_by_the_group": unlisted,
        "output": output,
        "limits": "Real dispatcher and group bodies, with a timing wrapper that records leaf commands instead of running them.",
    }


def checker_mutations() -> list[tuple[str, str, str, str, str]]:
    """Pair each weakened checker with the fixture that must expose its false pass."""
    imports = "scripts/quality/container_imports.py"
    return [
        (
            "pipeline_entries_ignored",
            CHECKER,
            "for method, function in self.functions[PIPELINE].items():",
            "for method, function in ():",
            "pipeline_mount_edit",
        ),
        (
            "gold_jobs_ignored",
            CHECKER,
            '(("SPARK_JOBS", "render_spark", "spark"), ("GOLD_JOBS", "render_gold_publish", "spark"))',
            '(("SPARK_JOBS", "render_spark", "spark"),)',
            "new_gold_job",
        ),
        (
            "no_function_scan_on_entry",
            imports,
            "if entry:\n                self.pending.extend((name, definition, False) for definition in definitions)",
            "if entry:\n                pass",
            "unreferenced_entry_function",
        ),
        ("no_class_scan", imports, "ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)", "ast.FunctionDef | ast.AsyncFunctionDef)", "class_method_import"),
        ("no_container_identity", CHECKER, "{container.name}", "unrelated", "past_quality_engine"),
        (
            "conditional_one_branch",
            CHECKER,
            "return body | other if body and other else set()",
            "return body | other",
            "training_job_branch_unresolved",
        ),
        (
            "snapshot_comprehension_unchecked",
            CHECKER,
            "if problem := self.snapshot_comprehension_problem(comprehensions.get(id(node)), node, verified):",
            "if problem := None:",
            "training_snapshot_parent_name",
        ),
        (
            "training_invocations_skipped",
            CHECKER,
            'if function.name == "render_pipeline" and dotted(target) == "spec.module":',
            'if function.name in {"render_pipeline", "render_training"} and dotted(target) == "spec.module":',
            "training_job_import_outside_mounts",
        ),
    ]


def mutant_cases(source: dict[str, str], workspace: Path, deadline: float, cases: list[Case]) -> list[dict[str, object]]:
    by_name = {case.name: case for case in cases}
    imports = "scripts/quality/container_imports.py"
    changes = [
        ("checker_does_nothing", CHECKER, "findings, count = check(args.root)", "findings, count = [], 0", "past_training_contract"),
        ("no_transitive_imports", imports, "self.scan(*task)", "pass", "past_quality_engine"),
        ("no_package_initializers", imports, "self.pending.append((package, None, False))", "pass", "package_initializer"),
        ("no_referenced_functions", imports, "self.pending.append((module, parts[length], False))", "pass", "referenced_function_import"),
    ]
    results = []
    for name, path, old, new, case_name in changes + checker_mutations():
        baseline = by_name[case_name]
        planted = source | {path: replaced(source[path], old, new)}
        row = run_case(Case(name, baseline.files, baseline.exit_code, baseline.messages), planted, workspace, deadline)
        rejected = not row["passed"] and (
            row["observed_exit"] == 0 or name == "no_container_identity" and row["observed_exit"] == 1 and "container unrelated" in str(row["output"])
        )
        row.update(protected_case=case_name, scenario_rejected_mutant=rejected)
        row["passed"] = row["scenario_rejected_mutant"]
        results.append(row)
    group = "scripts/ci/groups/repository_code_checks.sh"
    old = '  timed "repository_code_checks: container imports" "$python_bin" -m scripts.quality.container_mounts\n'
    row = ci_case(source | {group: replaced(source[group], old, "")}, workspace, deadline, "missing_ci_command")
    row["scenario_rejected_mutant"] = not row["passed"] and row["observed_exit"] == 0
    row["passed"] = row["scenario_rejected_mutant"]
    results.append(row)
    return results


def case_reason(row: dict[str, Any]) -> str:
    """Return one line that says why a case failed, from its recorded exit codes and fixed expectations, never from the output of its hook."""
    if row.get("scenario_rejected_mutant") is False:
        return "the planted defect was not rejected"
    if row.get("observed_exit") == 124 and row.get("expected_exit") != 124:
        started = "yes" if row.get("checker_started") else "no"
        return f"stopped by the hook deadline ({row.get('attempts', 1)} runs, last limit {row.get('seconds', '?'):g} s), checker started: {started}"
    broken = [str(name) for key in ("path_selection", "dispatched_once", "guard_checks") for name, ok in dict(row.get(key, {})).items() if not ok]
    if broken:
        return "failed: " + ", ".join(broken[:4])
    parts = []
    if row.get("observed_exit") != row.get("expected_exit"):
        parts.append(f"exit {row.get('observed_exit')} instead of {row.get('expected_exit')}")
    output = str(row.get("output", ""))
    missing = [str(message)[:80] for message in tuple(row.get("expected_messages", ())) if str(message) not in output]
    if missing:
        parts.append(f"{len(missing)} expected message{'s' if len(missing) > 1 else ''} missing: " + ", ".join(missing[:3]))
    return "; ".join(parts) or "a count or marker check failed"


def default_run_limit(cases: int) -> float:
    """Return the hang guard for a run of this many cases: a base for the setup plus an allowance for each case."""
    return RUN_BASE_SECONDS + CASE_ALLOWANCE_SECONDS * cases


def failure_lines(report: dict[str, Any], expected: list[str]) -> list[str]:
    """Return the lines that name every failed case, every case that never ran and the error that stopped the run."""
    rows = [row for row in list(report.get("cases", [])) if isinstance(row, dict)]
    ran = {str(row.get("name")) for row in rows}
    never = [name for name in expected if name not in ran]
    lines = [f"{report.get('passed')} of {report.get('total')} passed in {float(report.get('run_seconds', 0)):.0f} s"]
    lines.extend(f"FAILED {row.get('name')}: {case_reason(row)}" for row in rows if not row.get("passed"))
    if never:
        lines.append(f"NOT RUN ({len(never)}): " + ", ".join(never[:20]) + (f" and {len(never) - 20} more" if len(never) > 20 else ""))
    if report.get("error"):
        lines.append("STOPPED: " + str(report["error"])[:200])
    if report.get("cleanup", "done") != "done":
        lines.append("The temporary workspace was kept because a process group did not stop")
    if report.get("source_unchanged") is False:
        lines.append("The source snapshot changed during the run")
    return lines


def run_in_workspace(work: Callable[[Path], None], report: dict[str, Any]) -> str:
    """Run the cases in a new temporary workspace and return its cleanup state: "done" (removed) or "unconfirmed".

    An error that stops the cases goes into the report. The workspace stays, named in the report, when a program may still run in it.
    """
    workspace = Path(tempfile.mkdtemp(prefix="container_mounts."))
    cleanup = "done"
    try:
        work(workspace)
    except STOP_UNCONFIRMED as error:
        cleanup = "unconfirmed"
        report.update(error=f"{type(error).__name__}: {error}", retained_workspace=str(workspace))
    except (OSError, ValueError, TimeoutError) as error:
        report["error"] = f"{type(error).__name__}: {error}"
    finally:
        if cleanup == "done":
            shutil.rmtree(workspace)
    return cleanup


def workspace_check() -> None:
    """Prove that the workspace stays after each error that leaves a stop unconfirmed and goes after every other end."""
    kept: list[BaseException] = [
        ChildProcessError("planted"),
        TimeoutExpired(["planted"], 1),
        ProcessGroupSurvived(["planted"], 1, 1),
        LaunchesNotStopped("planted"),
        SessionListingFailed("planted"),
    ]
    removed: list[BaseException | None] = [None, OSError("planted"), ValueError("planted"), TimeoutError("planted"), KeyboardInterrupt("planted")]
    wrong: list[str] = []
    for planted in [*kept, *removed]:
        seen: list[Path] = []
        report: dict[str, Any] = {}

        def work(workspace: Path, planted: BaseException | None = planted, seen: list[Path] = seen) -> None:
            seen.append(workspace)
            if planted is not None:
                raise planted

        cleanup = "raised"
        with contextlib.suppress(KeyboardInterrupt, LaunchesNotStopped):
            cleanup = run_in_workspace(work, report)
        stays = seen[0].is_dir()
        shutil.rmtree(seen[0], ignore_errors=True)
        expected = planted in kept
        if stays != expected or (cleanup == "unconfirmed") != expected or (report.get("retained_workspace") == str(seen[0])) != expected:
            wrong.append(type(planted).__name__)
    if wrong:
        raise SystemExit("The temporary workspace is kept or removed wrongly after: " + ", ".join(wrong))


def self_check() -> None:
    """Prove with a synthetic report that the failure summary names the failed cases, the cases never run and the stop, and none of the passing rows."""
    rows: list[dict[str, Any]] = [
        {"name": "case_ok", "passed": True, "observed_exit": 1, "expected_exit": 1, "output": "fine"},
        {
            "name": "case_wrong_exit",
            "passed": False,
            "observed_exit": 0,
            "expected_exit": 1,
            "expected_messages": ("expected sentence one",),
            "output": "secret sample output that must not be printed",
            "attempts": 1,
            "seconds": 30,
            "checker_started": True,
        },
        {
            "name": "case_slow",
            "passed": False,
            "observed_exit": 124,
            "expected_exit": 1,
            "output": "x",
            "attempts": 3,
            "seconds": 120,
            "checker_started": False,
        },
        {"name": "mutant_alive", "passed": False, "scenario_rejected_mutant": False, "output": "x"},
    ]
    report: dict[str, Any] = {
        "cases": rows,
        "passed": 1,
        "total": 6,
        "error": "TimeoutError: The container import cases exhausted their run deadline, including process-group cleanup",
        "run_seconds": 42.5,
    }
    text = "\n".join(failure_lines(report, ["case_ok", "case_wrong_exit", "case_slow", "mutant_alive", "never_a", "never_b"]))
    needed = (
        "FAILED case_wrong_exit: exit 0 instead of 1; 1 expected message missing: expected sentence one",
        "FAILED case_slow: stopped by the hook deadline (3 runs, last limit 120 s), checker started: no",
        "FAILED mutant_alive: the planted defect was not rejected",
        "NOT RUN (2): never_a, never_b",
        "STOPPED: TimeoutError: The container import cases exhausted their run deadline",
        "1 of 6 passed in 42 s",
    )
    slowest_hosted_case = 30.0
    if default_run_limit(53) - 70 < 53 * slowest_hosted_case * 2:
        raise SystemExit(
            "The default run limit for 53 cases does not cover twice the slowest hosted pace seen (30 s a case on a slow runner on Nov 23 2026) after the 70 s "
            "reserve"
        )
    if Case.seconds < slowest_hosted_case * 2:
        raise SystemExit("The default hook limit of a case is under twice the slowest hosted pace seen (30 s a case on a slow runner)")
    missing = [line for line in needed if line not in text]
    if missing or "secret sample output" in text or "case_ok" in text:
        raise SystemExit(
            "The failure summary is wrong. Missing: " + "; ".join(missing) + ("; it leaks a case output or names a passing case" if not missing else "")
        )


def main() -> int:
    """Run the source-only hook cases and save repeatable pass and failure evidence."""
    clock_start = time.monotonic()
    deadline = clock_start + RUN_BASE_SECONDS
    for variable in tuple(os.environ):
        if variable.startswith("GIT_") or variable in {"PRE_COMMIT_FROM_REF", "PRE_COMMIT_TO_REF"}:
            os.environ.pop(variable, None)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", action="append", help="run only a named case")
    parser.add_argument("--output", type=Path, help="write the run record to this ignored folder")
    parser.add_argument("--mutants", action="store_true", help="also prove the cases reject weakened checker and CI wiring copies")
    parser.add_argument(
        "--run-seconds", type=float, help=f"hang guard for the whole run; default {RUN_BASE_SECONDS} s plus {CASE_ALLOWANCE_SECONDS} s for each case"
    )
    parser.add_argument("--self-check", action="store_true", help="check the failure summary and the workspace cleanup with synthetic errors and stop")
    args = parser.parse_args()
    self_check()
    workspace_check()
    if args.self_check:
        sys.stdout.write("failure summary self-check passed\n")
        return 0
    started = datetime.now(UTC)
    out = args.output or ROOT / "data/e2e/container_mounts" / started.strftime("%Y%m%dT%H%M%S_%fZ")
    out.mkdir(parents=True, exist_ok=False)
    source = snapshot(deadline)
    selected = scenarios(source)
    all_cases = list(selected)
    if args.case:
        if unknown := set(args.case) - {case.name for case in selected}:
            parser.error("Unknown case: " + ", ".join(sorted(unknown)))
        selected = [case for case in selected if case.name in args.case]
    total = len(selected) + 3 * int(not args.case) + (5 + len(checker_mutations()) if args.mutants else 0)
    run_limit = args.run_seconds or default_run_limit(total)
    deadline = clock_start + run_limit
    expected = [case.name for case in selected] + ([] if args.case else ["ci_selection_and_dispatch", "stack_file_read_guard", "image_bind_parsing"])
    report: dict[str, object] = {
        "started_at_utc": started.isoformat(),
        "run_limit_seconds": run_limit,
        "command": ".venv/bin/python -m scripts.quality.run_container_mounts_e2e",
        "revision": run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, timeout=remaining(deadline, 15), check=True).stdout.strip(),
        "source_sha256": {name: hashlib.sha256(text.encode()).hexdigest() for name, text in source.items()},
        "limits": "Static first-party imports and source declarations only. No application code, Docker, AWS, installs or network operations run.",
    }
    results: list[dict[str, object]] = []

    def run_all(workspace: Path) -> None:
        for case in selected:
            results.append(run_case(case, source, workspace, deadline))
        if not args.case:
            results.append(ci_case(source, workspace, deadline))
            results.append(stack_file_read_guard_case())
            results.append(image_bind_parsing_case())
        if args.mutants:
            results.extend(mutant_cases(source, workspace, deadline, all_cases))

    cleanup = run_in_workspace(run_all, report)
    passed = sum(bool(case["passed"]) for case in results)
    try:
        unchanged = snapshot(deadline) == source
    except (OSError, ValueError, TimeoutError, TimeoutExpired) as error:
        unchanged = False
        report.setdefault("error", f"{type(error).__name__}: {error}")
    success = passed == total and unchanged and "error" not in report
    report.update(
        cases=results,
        passed=passed,
        total=total,
        source_unchanged=unchanged,
        cleanup=cleanup,
        run_seconds=round(time.monotonic() - clock_start, 1),
        status="passed" if success else "failed",
    )
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    (out / "retention.json").write_text(
        json.dumps(
            {
                "class": 5,
                "purpose": "Container import hook regression baseline",
                "created": started.isoformat(),
                "end_condition": "A newer passing run replaces this baseline",
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    sys.stdout.write(f"{passed}/{total} passed. Report: {out / 'report.json'}\n")
    if not success:
        lines = failure_lines(report, expected)
        extra = total - len(results) - len([name for name in expected if name not in {str(row["name"]) for row in results}])
        if extra > 0:
            lines.append(f"NOT RUN: {extra} more mutant cases")
        sys.stdout.write("\n".join(lines) + "\n")
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
