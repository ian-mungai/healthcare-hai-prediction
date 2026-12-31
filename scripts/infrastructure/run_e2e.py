"""Exercise the local configuration lifecycle through real processes; never contact AWS."""

from __future__ import annotations

import argparse
import contextlib
import errno
import hashlib
import json
import logging
import os
import platform
import re
import shutil
import signal
import stat
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.infrastructure import systemd_model
from scripts.infrastructure.github_stand_in import ANSWER, ORIGIN, REPOSITORY, write_gh
from scripts.infrastructure.stack_settings import INFRA, project_parameter_values
from scripts.infrastructure.state_migration_s3_stand_in import STATE_RULES, StateBucket, key_plan, logging_plan_changes, logs_policy, state_policy
from scripts.infrastructure.state_protection import deployment_digest
from scripts.infrastructure.synthetic_workspace import add_repository_files
from scripts.process import LaunchPool, TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
PROFILE = "example_project_dev"
ADMIN = "example_administrator"
# The wrapper's refusal of an administrator profile outside the IAM stack and the data key cutover's key plan, review-key and apply-key.
ADMIN_PROFILE_REFUSED = "Administrator profiles are allowed only with --iam, and with --data-key-cutover for the plan, review-key and apply-key of the key."
# The one argument list of the administrator's key plan after "plan" (docs/terraform_state_migration.md, data key cutover step 1.2): the two targets in this
# order and -out with one absolute path. The wrapper compares the whole list with it.
KEY_PLAN_SAVED = "/example/plans/key.tfplan"
KEY_PLAN_ARGUMENTS = ("-target=aws_kms_key.data", "-target=aws_kms_alias.data", "-out", KEY_PLAN_SAVED)
# Argument lists of the administrator's key plan that the wrapper refuses: every spelling of a target other than the two approved -target= forms in order,
# also beside them (rounds 1 and 2), and every other list (round 3): -out before or between the targets, a relative, empty or second path, -out= and --out,
# no -out, a repeated target and any further option.
_KEY, _ALIAS = KEY_PLAN_ARGUMENTS[:2]
KEY_PLAN_ARGUMENTS_REFUSED: tuple[tuple[str, ...], ...] = (
    ("-target", "aws_kms_key.data", "-target", "aws_kms_alias.data", "-out", KEY_PLAN_SAVED),
    ("--target=aws_kms_key.data", "--target=aws_kms_alias.data", "-out", KEY_PLAN_SAVED),
    ("--target", "aws_kms_key.data", "--target", "aws_kms_alias.data", "-out", KEY_PLAN_SAVED),
    (_KEY, _ALIAS, "-target", "aws_s3_bucket.data", "-out", KEY_PLAN_SAVED),
    (_KEY, _ALIAS, "--target=aws_s3_bucket.data", "-out", KEY_PLAN_SAVED),
    (_ALIAS, _KEY, "-out", KEY_PLAN_SAVED),
    (f"{_KEY} {_ALIAS}", "-out", KEY_PLAN_SAVED),
    ("-target=aws_kms_key.data[0]", "-target=aws_kms_alias.data[0]", "-out", KEY_PLAN_SAVED),
    ("-out", _KEY, "-out", _ALIAS, "-out", "actual.plan"),
    ("-out", _KEY, "-out", _ALIAS, "-out", KEY_PLAN_SAVED),
    ("-out", KEY_PLAN_SAVED, _KEY, _ALIAS),
    (_KEY, "-out", KEY_PLAN_SAVED, _ALIAS),
    (_KEY, _ALIAS),
    (_KEY, _ALIAS, "-out"),
    (_KEY, _ALIAS, "-out", "key.tfplan"),
    (_KEY, _ALIAS, "-out", ""),
    (_KEY, _ALIAS, "-out", "-destroy"),
    (_KEY, _ALIAS, f"-out={KEY_PLAN_SAVED}"),
    (_KEY, _ALIAS, "--out", KEY_PLAN_SAVED),
    (_KEY, _ALIAS, "-out", KEY_PLAN_SAVED, "-out", "/example/plans/other.tfplan"),
    (_KEY, _KEY, _ALIAS, "-out", KEY_PLAN_SAVED),
    (_KEY, _ALIAS, "-out", KEY_PLAN_SAVED, "-destroy"),
    (_KEY, _ALIAS, "-out", KEY_PLAN_SAVED, "-replace=aws_kms_key.data[0]"),
    (_KEY, _ALIAS, "-out", KEY_PLAN_SAVED, "-generate-config-out=/example/generated.tf"),
    (_KEY, _ALIAS, "-out", KEY_PLAN_SAVED, "-no-color"),
    ("-refresh=false", _KEY, _ALIAS, "-out", KEY_PLAN_SAVED),
)
# Public synthetic value that must never appear in diagnostics or generated files.
DISCLOSURE_SENTINEL = "example_e2e_value_do_not_print"
# Production entry points copied unmodified into each synthetic workspace, including the process launcher they import.
SOURCE_PATHS = (
    "scripts/command_flags.py",
    "scripts/process.py",
    "orchestration/__init__.py",
    "orchestration/interface.py",
    "scripts/project_names.py",
    "scripts/data_key.py",
    "scripts/sdk_logs.py",
    "scripts/infrastructure/render_project_config.py",
    "scripts/infrastructure/github_code_staging_bootstrap.py",
    "scripts/infrastructure/aws_answers.py",
    "scripts/infrastructure/state_protection.py",
    "scripts/infrastructure/access_logging.py",
    "scripts/infrastructure/data_key_cutover.py",
    "scripts/infrastructure/policy_form.py",
    "scripts/infrastructure/data_key_policy.py",
    "infra/kms_key_policy.json",
    "infra/kms_key_roles.json",
    "scripts/infrastructure/state_migration.py",
    "scripts/infrastructure/render_platform_config.py",
    "scripts/infrastructure/render_jobs_config.py",
    "scripts/infrastructure/capture_reader.py",
    "scripts/infrastructure/stack_settings.py",
    "scripts/infrastructure/synthetic_workspace.py",
    "scripts/infrastructure/render_project_config.sh",
    "scripts/infrastructure/terraform.sh",
    "infra/iam/variables.tf",
    "config/aws/iam_preparation.json",
    "config/lakehouse/bronze_tables.json",
    "data_contracts/infrastructure/services_preparation.schema.json",
)
PREPARATION_PATH = "config/aws/iam_preparation.json"
# The default inputs in the shape the renderer reads, for cases that need all-off flags; the committed config/aws/iam_preparation.json holds the live flags.
DEFAULT_PREPARATION = "tests/fixtures/iam_preparation_default.json"
PREPARATION_OUTPUT = "infra/iam/preparation.auto.tfvars.json"
BRONZE_TABLES_PATH = "config/lakehouse/bronze_tables.json"
# The IAM stack files that declare the preparation inputs.
PREPARATION_VARIABLE_FILES = (
    "variables.tf",
    "bronze_writer_variables.tf",
    "job_variables.tf",
    "job_writer_variables.tf",
    "training_variables.tf",
    "athena_mirror_variables.tf",
    "github_oidc_variables.tf",
)
# The resource types the platform stack may declare, and the ones the IAM stack must keep. The project profile applies both.
PLATFORM_RESOURCE_TYPES = {
    "aws_cloudwatch_log_group",
    "aws_cloudwatch_metric_alarm",
    "aws_dlm_lifecycle_policy",
    "aws_ebs_volume",
    "aws_ecr_lifecycle_policy",
    "aws_ecr_repository",
    "aws_ecs_capacity_provider",
    "aws_ecs_cluster",
    "aws_ecs_cluster_capacity_providers",
    "aws_eip",
    "aws_sns_topic",
}
OWNER_RESOURCE_TYPES = {
    "aws_autoscaling_group",
    "aws_budgets_budget",
    "aws_iam_instance_profile",
    "aws_iam_role",
    "aws_iam_role_policy",
    "aws_internet_gateway",
    "aws_launch_template",
    "aws_route",
    "aws_route_table",
    "aws_route_table_association",
    "aws_security_group",
    "aws_sns_topic_policy",
    "aws_subnet",
    "aws_vpc",
    "aws_vpc_security_group_egress_rule",
    "aws_vpc_security_group_ingress_rule",
}
OUTPUT_NAMES = ("infra/deployment.auto.tfvars.json", "infra/iam/deployment.auto.tfvars.json")
PLATFORM_OUTPUT = "infra/platform/deployment.auto.tfvars.json"
SERVICES_OUTPUT = "infra/services/deployment.auto.tfvars.json"
SERVICES_FOUNDATION = {
    "project_tag": "example_tag_from_platform",
    "cluster_name": "example_cluster_from_platform",
    "ec2_capacity_provider_name": "example_capacity_from_platform",
    "execution_role_arn": "arn:aws:iam::111111111111:role/example_execution",
    "polaris_task_role_arn": "arn:aws:iam::111111111111:role/example_polaris",
    "control_plane_task_role_arn": "arn:aws:iam::111111111111:role/example_control_plane",
    "log_group_names": {name: f"/example_platform/{name}" for name in ("postgres", "redis", "polaris", "airflow")},
    "ecr_repository_urls": {
        name: f"111111111111.dkr.ecr.eu-west-1.amazonaws.com/example_platform/{name}" for name in ("postgres", "redis", "polaris", "polaris_admin", "airflow")
    },
    "data_mount_path": "/example_platform_data",
    "host_private_ip": "10.40.0.20",
}
SERVICES_DIGESTS = {name: "sha256:" + digit * 64 for name, digit in zip(("postgres", "redis", "polaris", "polaris_admin", "airflow"), "12345", strict=True)}
# The Terraform stand-in records which profile and credentials reach terraform output.
SERVICES_TERRAFORM = r"""
import json, os, sys
from pathlib import Path
root = Path(__file__).resolve().parent.parent
arguments = sys.argv[1:]
with (root / "terraform_calls.jsonl").open("a", encoding="utf-8") as log:
    credentials = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
    log.write(json.dumps({"arguments": arguments, "profile": os.environ.get("AWS_PROFILE"),
                         "static_credentials": any(os.environ.get(name) for name in credentials)}) + "\n")
if arguments == ["-chdir=" + str(root / "infra"), "output", "-json", "data_key_arn"]:
    sys.stdout.write(json.dumps("arn:aws:kms:eu-west-1:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"))
elif arguments[1:] == ["output", "-json"] and arguments[0] == "-chdir=" + str(root / "infra/platform"):
    if (root / "output_error").is_file():
        sys.exit("example_e2e_value_do_not_print")
    sys.stdout.write((root / "platform_outputs.json").read_text(encoding="utf-8"))
elif arguments[1:3] == ["show", "-json"] and arguments[0] == "-chdir=" + str(root / "infra/services"):
    sys.stdout.write(Path(arguments[3]).read_text(encoding="utf-8"))
elif arguments[0] == "-chdir=" + str(root / "infra/services") and arguments[1] in ("plan", "apply", "validate"):
    if arguments[1] == "apply" and (root / "apply_fails").is_file():
        sys.exit(1)
else:
    sys.exit("Unsupported services Terraform stand-in call")
"""
ALERTS_ADDRESS = "owner@example.org"
ALERTS_TOPIC = "arn:aws:sns:eu-west-1:111111111111:example_project_alerts_dev"
ALERTS_OUTPUT = "infra/alerts/deployment.auto.tfvars.json"
# The Terraform stand-in of the alerts root: it records the profile and credentials of each call and answers the platform output and the saved plan.
ALERTS_TERRAFORM = SERVICES_TERRAFORM.replace("infra/services", "infra/alerts").replace(
    "Unsupported services Terraform stand-in call", "Unsupported alerts Terraform stand-in call"
)
SERVICES_AWS = """
import json, sys
from pathlib import Path
arguments = sys.argv[1:]
if arguments != ["sts", "get-caller-identity", "--profile", "example_project_dev", "--region", "eu-west-1", "--output", "json", "--no-cli-pager"]:
    sys.exit("Unsupported services identity stand-in call")
root = Path(__file__).resolve().parent.parent
(root / "identity_called").write_text("verified", encoding="utf-8")
identity_marker = root / "identity"
identity = identity_marker.read_text(encoding="utf-8") if identity_marker.is_file() else "example_project_dev"
sys.stdout.write(json.dumps({"Account": "111111111111", "Arn": "arn:aws:iam::111111111111:user/" + identity}))
"""
PLATFORM_TERRAFORM = """
import json, os, sys
from pathlib import Path
root = Path(__file__).resolve().parent
observed = {name: value for name, value in os.environ.items() if name.startswith("AWS_")}
(root / "environment.json").write_text(json.dumps(observed), encoding="utf-8")
if sys.argv[2:] == ["validate"]:
    calls = root / "validate_calls.json"
    recorded = json.loads(calls.read_text(encoding="utf-8")) if calls.exists() else []
    calls.write_text(json.dumps([*recorded, sys.argv[1:]]), encoding="utf-8")
else:
    sys.stdout.write(Path(sys.argv[4]).read_text(encoding="utf-8"))
"""
# An inert terraform for the owner sheet of access logging: each plan call writes the next planned document of its queue to -out, show prints a saved plan, and
# -detailed-exitcode answers 2 when that plan changes something. Every call is logged. An apply logs the status of the access logging record as it finds it
# (absent when there is none) and exits 9 once when the file fail_apply is beside this script.
LOGGING_TERRAFORM = """
import json, sys
from pathlib import Path
root = Path(__file__).resolve().parent
arguments = sys.argv[1:]
with (root / "calls.log").open("a", encoding="utf-8") as handle:
    handle.write(" ".join(arguments) + "\\n")
command = next(argument for argument in arguments if not argument.startswith("-chdir"))
if command == "apply":
    infra = Path(next(argument for argument in arguments if argument.startswith("-chdir=")).split("=", 1)[1])
    record = infra.parent / "plans" / "access_logging" / "access_logging.json"
    with (root / "apply_record.log").open("a", encoding="utf-8") as handle:
        handle.write((json.loads(record.read_text(encoding="utf-8"))["status"] if record.is_file() else "absent") + "\\n")
    if (root / "fail_apply").exists():
        (root / "fail_apply").unlink()
        sys.exit(9)
if command == "plan":
    made = root / "made"
    count = int(made.read_text(encoding="utf-8")) if made.exists() else 0
    text = sorted((root / "queue").glob("*.json"))[count].read_text(encoding="utf-8")
    made.write_text(str(count + 1), encoding="utf-8")
    if "-out" in arguments:
        Path(arguments[arguments.index("-out") + 1]).write_text(text, encoding="utf-8")
    changes = [item for item in json.loads(text).get("resource_changes", []) if item["change"]["actions"] not in (["no-op"], ["read"])]
    sys.stdout.write(f"Plan: {len(changes)} changes.\\n")
    sys.exit(2 if changes and "-detailed-exitcode" in arguments else 0)
if command == "show":
    sys.stdout.write(Path(arguments[-1]).read_text(encoding="utf-8"))
"""
# The owner sheet that turns access logging on, at the stage key of the data key cutover: every plan and apply keeps the write denies off. It runs in one shell
# from the repository root of the main checkout, in a subshell, so the first failing command stops it and not the owner's shell. The plan path is absolute. The
# saved plan must change exactly the three logging resources of the project bucket before the apply, less those that an earlier run of the sheet for the same
# reader already made. The sheet can be run again until the live bucket reads back.
ACCESS_LOGGING_SHEET = """\
(
set -euo pipefail
READER="role/NAME"
PY="${PYTHON_BIN:-.venv/bin/python}"
mkdir -p plans/access_logging
PLAN="$PWD/plans/access_logging/storage.tfplan"
bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging "$READER" plan -no-color -out "$PLAN"
"$PY" -m scripts.infrastructure.access_logging check-plan --access-logging "$READER" "$PLAN"
bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging "$READER" apply "$PLAN"
bash scripts/infrastructure/terraform.sh --data-key-cutover plan -no-color -detailed-exitcode
)
"""
# The three changes of the plan the sheet accepts where the logs were off, written out here and not read from the code that checks them.
LOGGING_SETTING = "aws_s3_bucket_logging.data[0]"
LOGGING_POLICY = "aws_s3_bucket_policy.tls"
LOGGING_LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
LOGGING_CHANGES: dict[str, list[str]] = {LOGGING_POLICY: ["update"], LOGGING_LIFECYCLE: ["update"], LOGGING_SETTING: ["create"]}
# The input that keeps the write denies of the data key off, as --data-key-cutover renders it.
DENIES_OFF = {"data_key_writes_required": False}
BOOT_TEMPLATE = "infra/iam/host_boot.sh.tftpl"
# The host paths the boot script names in its first lines, moved under a temporary root for each run.
BOOT_PATHS = {
    "log_file": "boot.log",
    "console_device": "console.log",
    "fstab_file": "fstab",
    "ecs_config_file": "ecs.config",
    "device_directory": "devices",
    "systemd_directory": "systemd",
    "sysctl_file": "sysctl.d/90-platform-core-dumps.conf",
    "nft_rules_file": "nftables/platform_imds.nft",
    "nftables_config": "nftables.conf",
    "guard_script": "sbin/platform_imds_guard",
}
# The folders that systemctl reads units from besides the local one (BOOT_PATHS["systemd_directory"]): the runtime and vendor folders, under the temporary root.
BOOT_RUNTIME_UNITS = "run_systemd"
BOOT_VENDOR_UNITS = "vendor_systemd"
# The job bridge: Docker's default bridge subnet, which boot pins in the Docker daemon file, and the rule that sends replies to it through the main table.
BOOT_BRIDGE_ADDRESS = "172.17.0.1/16"
BOOT_BRIDGE_SUBNET = "172.17.0.0/16"
BOOT_BRIDGE_RULE_PRIORITY = 9000
# The lowest priority amazon-ec2-net-utils uses for the rule of a hot-plugged interface; the bridge rule must come before it.
BOOT_NET_UTILS_PRIORITY = 10000
BOOT_VALUES = {
    "region": "eu-west-1",
    "cluster_name": "example_project_cluster_dev",
    "data_volume_name": "example_project_host_data_dev",
    "scratch_volume_name": "example_project_host_scratch_dev",
    "address_name": "example_project_host_dev",
    "interface_name": "example_project_host_address_dev",
    "project_tag": "example_project",
}
# The runner shortens the boot script's waits, so a stalled interface ends a case in seconds. The script's own values are 5, 600 and 120.
BOOT_TIMING = {
    "interface_poll_seconds": "1",
    "interface_attach_seconds": "6",
    "interface_wait_seconds": "6",
    "docker_bridge_poll_seconds": "1",
    "docker_bridge_wait_seconds": "6",
}
# The host's job firewall is a tracked file that Terraform writes into the boot script as it is.
JOB_FIREWALL_FILE = "infra/iam/host_job_firewall.nft"
# The host finds its data volume and Elastic IP by their Name and Project tags; the aws stand-in answers the two describe calls with these IDs.
BOOT_IDS = {
    "volume": "vol-0123456789abcdef0",
    "scratch": "vol-0123456789abcdef1",
    "allocation": "eipalloc-0123456789abcdef0",
    "interface": "eni-0123456789abcdef0",
}
# The host finds its network interface by tag too: the stand-in answers with the interface ID and its address. The metadata stand-in names this instance.
BOOT_INTERFACE_ADDRESS = "10.40.0.20"
BOOT_INSTANCE_ID = "i-0123456789abcdef0"
# The instance's own (primary) network interface, which the metadata stand-in names by the instance's MAC address; the Elastic IP goes to it.
BOOT_PRIMARY_MAC = "0e:00:00:00:00:01"
BOOT_PRIMARY_INTERFACE = "eni-0aaaaaaaaaaaaaaa1"
# The metadata stand-in returns this value for the token request; it must reach neither the log nor the console.
BOOT_METADATA_SENTINEL = "example_metadata_token_do_not_print"
# Each console line starts with this prefix; the console is a file in the temporary root, so the runner can read what the script copied.
CONSOLE_PREFIX = "platform_boot: "
# Stand-in system commands: each succeeds at once unless a case replaces it with one that stalls.
BOOT_STUBS = {
    "dnf": "exit 0",
    "rpm": "exit 0",
    "mkfs.xfs": "exit 0",
    "mount": 'echo "$1" >>"$BOOT_STATE/mounts"',
    "mountpoint": 'grep -qxF "$2" "$BOOT_STATE/mounts" 2>/dev/null',
    "xfs_growfs": 'echo "$1" >>"$BOOT_STATE/grown"',
    "blkid": (
        'case "$1" in -p) exit 2 ;; *) for device; do :; done; '
        'printf "00000000-0000-0000-0000-%012d\\n" "$(printf %s "$device" | cksum | cut -d" " -f1)" ;; esac'
    ),
}
# The longest a boot script may wait for its console copy to end when the console never accepts a write.
CONSOLE_FLUSH_LIMIT = 10
# The seconds that ``boot_slowly`` adds to those steps.
SLOW_BOOT_SECONDS = 7
# How long after the boot script exited its console copy may still be listed: the kernel ends a process after the KILL that was sent to it.
CONSOLE_EXIT_GRACE = 10.0
# The seconds Evidence.run lets a child process take; the boot script and the look at its console copy must fit in them.
BOOT_RUN_LIMIT = 30
# Runs the boot script and then keeps its launch session open until the runner has looked at the console copy: the launcher ends every member of a
# session when its program returns, so a copy that the script left running would be gone before the runner could see it.
BOOT_SESSION_HOLD = """#!/bin/bash
"$BASH" "$1"
status=$?
: >"$2"
held=0
while [ ! -e "$3" ] && [ "$held" -lt 400 ]; do
  sleep 0.05
  held=$((held + 1))
done
exit "$status"
"""
# The stand-in for the mount command in the interrupt cases: it names its process in the case's state folder and then stalls.
BOOT_STALL_WITH_PID = 'echo $$ >"$BOOT_STATE/stalled.pid"; exec /bin/sleep 45'
# The most seconds an interrupted boot run may take to come back to its caller: the stalled step would otherwise run for BOOT_INTERRUPT_STALL_CAP seconds.
BOOT_INTERRUPT_LIMIT = 4.0
BOOT_INTERRUPT_STALL_CAP = 8
# How long the "survivor" runs wait for the interrupted job to end. The job's own unconfirmed stop takes under a second alone but over 3 s under the full
# local CI, and a job still running at the end of the wait raises its own error, which would hide the planted dropped worker error.
BOOT_SURVIVOR_CANCEL_WAIT = 8.0
# Runs boot_host in its own process and interrupts it with SIGINT once the stalled step runs. Arguments: repository root, case folder, mode ("interrupt", or
# "survivor": a session stop that is never confirmed), plant ("" or the name of a planted defect), the real bash, the GNU timeout and the stalled mount
# stand-in (BOOT_STALL_WITH_PID). It writes result.json.
BOOT_INTERRUPT_RUNNER = """
import json, os, signal, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock
repo, folder, mode, plant, bash, gnu_timeout, stall_command = sys.argv[1:8]
repo, folder = Path(repo), Path(folder)
sys.path.insert(0, str(repo))
signal.signal(signal.SIGINT, signal.default_int_handler)
from scripts import process
from scripts.infrastructure import run_e2e
# The launch that started this runner marks its environment; a suite started from a shell has none, so the boot run leads its own session.
os.environ.pop(process.SESSION_VARIABLE, None)
main = threading.get_ident()
temporary = folder / "temporary"
root = temporary / "boot_interrupted"
result = {}
def interrupt_when_stalled():
    deadline = time.monotonic() + 15
    while not (root / "state" / "stalled.pid").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    time.sleep(0.2)
    result["interrupt_sent_at"] = time.time()
    signal.pthread_kill(main, signal.SIGINT)
def survivor_session_left(members):
    return bool(members) or threading.current_thread() is not threading.main_thread()
def gone(pid):
    try:
        state = run_e2e.process_state(pid)
    except run_e2e.ProcessInspectionError:
        return False
    return state is None or state.startswith("Z")
patches = []
if mode == "survivor":
    patches += [mock.patch("scripts.process.session_left", survivor_session_left), mock.patch("scripts.process.CONFIRM_SECONDS", 0.5)]
    patches.append(mock.patch("scripts.process.CANCEL_WAIT_SECONDS", run_e2e.BOOT_SURVIVOR_CANCEL_WAIT))
if plant == "plain_executor":
    patches.append(mock.patch.object(run_e2e, "LaunchPool", ThreadPoolExecutor, create=True))
if plant == "no_cancellation":
    patches.append(mock.patch.object(process.Cancellation, "cancelled", lambda self: False))
if plant == "worker_error_swallowed":
    patches.append(mock.patch.object(process.LaunchPool, "unconfirmed_problems", lambda self: []))
(folder / "evidence").mkdir()
(temporary / "home").mkdir(parents=True)
(temporary / "tools").mkdir()
evidence = run_e2e.Evidence(folder / "evidence", temporary)
template = (run_e2e.REPO_ROOT / run_e2e.BOOT_TEMPLATE).read_text(encoding="utf-8")
for patch in patches:
    patch.start()
threading.Thread(target=interrupt_when_stalled, daemon=True).start()
stall = {"mount": stall_command}
cap = {"BOOT_TIMEOUT_CAP": str(run_e2e.BOOT_INTERRUPT_STALL_CAP)}
try:
    run_e2e.boot_host(evidence, bash, "boot_interrupted", template, stall, cap, gnu_timeout)
    result["raised"] = "nothing"
except BaseException as error:
    result["raised"] = type(error).__name__
    result["message"] = str(error)[:300]
result["returned_at"] = time.time()
stalled = root / "state" / "stalled.pid"
result["stalled_pid"] = int(stalled.read_text()) if stalled.exists() else None
result["copy_pid"] = run_e2e.console_copy_pid("\\n".join(run_e2e.read_lines(root / run_e2e.BOOT_PATHS["log_file"])))
result["stalled_gone_at_return"] = result["stalled_pid"] is not None and gone(result["stalled_pid"])
result["copy_gone_at_return"] = result["copy_pid"] is not None and gone(result["copy_pid"])
(folder / "result.json").write_text(json.dumps(result))
"""
STALL = "exec /bin/sleep 45"
STALL_IGNORING_TERM = "trap '' TERM; exec /bin/sleep 45"
# Stateful stand-ins, in Python, for the commands whose effect later steps read back. They keep their state in
# BOOT_STATE: the nftables table, the kernel settings, each systemctl call and each metadata request with its outcome.
# The metadata stand-in drops a request from a non-root user only while the table holds the root-only rule, which is
# what the kernel does with that rule; the kernel and systemd themselves are not exercised.
BOOT_PYTHON_STUBS = {
    "aws": """
import json, os, sys
from pathlib import Path
state = Path(os.environ["BOOT_STATE"])
arguments = sys.argv[1:]
with (state / "aws_calls.log").open("a", encoding="utf-8") as log:
    log.write(" ".join(arguments) + "\\n")
ids = json.loads(os.environ["BOOT_IDS"])
filters = {argument for argument in arguments if argument.startswith("Name=")}
if os.environ.get("BOOT_AWS_FAIL", "\\0") in " ".join(arguments):
    sys.exit("aws stand-in: simulated failure")
if arguments[:2] == ["ec2", "describe-volumes"]:
    project = "Name=tag:Project,Values=" + os.environ["BOOT_PROJECT_TAG"]
    wanted = {"Name=tag:Name,Values=" + os.environ["BOOT_DATA_VOLUME_NAME"], project}
    scratch = {"Name=tag:Name,Values=" + os.environ["BOOT_SCRATCH_VOLUME_NAME"], project}
    if filters == wanted:
        print(os.environ.get("BOOT_VOLUME_RESULT", ids["volume"]), end="")
    elif filters == scratch:
        print(os.environ.get("BOOT_SCRATCH_RESULT", ids["scratch"]), end="")
elif arguments[:2] == ["ec2", "describe-addresses"]:
    wanted = {"Name=tag:Name,Values=" + os.environ["BOOT_ADDRESS_NAME"], "Name=tag:Project,Values=" + os.environ["BOOT_PROJECT_TAG"]}
    print(os.environ.get("BOOT_ALLOCATION_RESULT", ids["allocation"]) if filters == wanted else "", end="")
elif arguments[:2] == ["ec2", "associate-address"]:
    # EC2 refuses an association by instance once the instance holds a second network interface: the request must then name the interface.
    holder = state / "interface_holder"
    held = holder.read_text(encoding="utf-8") if holder.exists() else os.environ.get("BOOT_INTERFACE_HOLDER", "None")
    if "--instance-id" in arguments and held == arguments[arguments.index("--instance-id") + 1]:
        sys.exit("aws stand-in: An error occurred (InvalidInstanceID) when calling the AssociateAddress operation: multiple interfaces, name one")
    print(json.dumps({"AssociationId": "eipassoc-0123456789abcdef0"}))
elif arguments[:2] == ["ec2", "describe-network-interfaces"]:
    holder = state / "interface_holder"
    if "--network-interface-ids" in arguments:
        print(holder.read_text(encoding="utf-8") if holder.exists() else os.environ.get("BOOT_INTERFACE_HOLDER", "None"))
    else:
        wanted = {"Name=tag:Name,Values=" + os.environ["BOOT_INTERFACE_NAME"], "Name=tag:Project,Values=" + os.environ["BOOT_PROJECT_TAG"]}
        default = ids["interface"] + "\\t" + os.environ["BOOT_INTERFACE_ADDRESS"]
        print(os.environ.get("BOOT_INTERFACE_RESULT", default) if filters == wanted else "", end="")
elif arguments[:2] == ["ec2", "attach-network-interface"]:
    # EC2 refuses to attach an interface that an instance holds, and a transient failure leaves it free; the holder file is the attachment.
    holder = state / "interface_holder"
    counter = state / "interface_attach_calls"
    calls = int(counter.read_text(encoding="utf-8")) if counter.exists() else 0
    counter.write_text(str(calls + 1), encoding="utf-8")
    if (holder.read_text(encoding="utf-8") if holder.exists() else os.environ.get("BOOT_INTERFACE_HOLDER", "None")) != "None":
        sys.exit("aws stand-in: An error occurred (InvalidParameterValue) when calling the AttachNetworkInterface operation: the interface is in use")
    if calls < int(os.environ.get("BOOT_INTERFACE_ATTACH_FAILURES", "0")):
        sys.exit("aws stand-in: An error occurred (IncorrectState) when calling the AttachNetworkInterface operation: try again")
    holder.write_text(arguments[arguments.index("--instance-id") + 1], encoding="utf-8")
    (state / "interface_up").touch()
    print(json.dumps({"AttachmentId": "eni-attach-0123456789abcdef0"}))
elif arguments[:2] == ["ec2", "attach-volume"]:
    volume = arguments[arguments.index("--volume-id") + 1]
    print(json.dumps({"State": "attaching", "VolumeId": volume, "InstanceId": "i-0123456789abcdef0", "Device": arguments[arguments.index("--device") + 1]}))
else:
    sys.exit(f"aws stand-in: unsupported arguments {arguments}")
""",
    "ip": """
import os, subprocess, sys, time
from pathlib import Path
state = Path(os.environ["BOOT_STATE"])
arguments = sys.argv[1:]
rules = state / "ip_rules"
# The operating system shows the address once the interface is attached (or was already attached), unless a case keeps it down.
attached = (state / "interface_up").exists() or os.environ.get("BOOT_INTERFACE_HOLDER") == "i-0123456789abcdef0"
def added():
    return rules.read_text(encoding="utf-8").splitlines() if rules.exists() else []
def listing():
    # The kernel lists the policy rules by priority. amazon-ec2-net-utils adds the rule of a hot-plugged interface when the interface comes up.
    lines = ["0:\tfrom all lookup local", "32766:\tfrom all lookup main", "32767:\tfrom all lookup default"]
    if attached:
        lines.append("10001:\tfrom " + os.environ["BOOT_INTERFACE_ADDRESS"] + " lookup 10001")
    if os.environ.get("BOOT_IP_LOW_TABLE_RULE"):
        lines.append("5000:\tfrom all lookup 10001")
    return sorted([*lines, *added()], key=lambda line: int(line.split(":")[0]))
if arguments[:5] == ["-o", "-4", "addr", "show", "to"] and len(arguments) == 6:
    # Network setup of the new interface drops the rules that it does not manage (systemd-networkd does this to foreign rules), once.
    if attached and os.environ.get("BOOT_IP_FLUSH_ON_ATTACH") and not (state / "ip_flushed").exists():
        (state / "ip_flushed").touch()
        rules.unlink(missing_ok=True)
    if attached and not os.environ.get("BOOT_ADDRESS_NEVER_UP"):
        print(f"3: ens6    inet {arguments[5]}/24 brd 10.40.0.255 scope global ens6")
elif arguments == ["-o", "-4", "addr", "show", "dev", "docker0"]:
    # docker0 holds the address the Docker stand-in gave it when it started, else the address a case planted before the boot.
    # The file holds one address per line, each optionally followed by a flag such as secondary. A case can make the bridge appear late and answer slowly.
    started = state / "docker0"
    text = started.read_text(encoding="utf-8") if started.exists() else os.environ.get("BOOT_DOCKER0_ADDRESS", "")
    if os.environ.get("BOOT_DOCKER0_LATE_READ") and started.exists():
        counter = state / "docker0_reads"
        reads = (int(counter.read_text(encoding="utf-8")) if counter.exists() else 0) + 1
        counter.write_text(str(reads), encoding="utf-8")
        if reads < int(os.environ["BOOT_DOCKER0_LATE_READ"]):
            text = ""
        elif reads == int(os.environ["BOOT_DOCKER0_LATE_READ"]):
            time.sleep(float(os.environ["BOOT_DOCKER0_ANSWER_SECONDS"]))
    if not text.strip():
        # A case can let a correct Docker start finish while this read is on its way: the read still reports the missing bridge.
        if os.environ.get("BOOT_DOCKER_STARTS_DURING_READ"):
            counter = state / "docker0_missing_reads"
            misses = (int(counter.read_text(encoding="utf-8")) if counter.exists() else 0) + 1
            counter.write_text(str(misses), encoding="utf-8")
            if misses == int(os.environ["BOOT_DOCKER_STARTS_DURING_READ"]):
                systemctl = str(Path(__file__).resolve().parent / "systemctl")
                subprocess.run([systemctl, "start", "docker.service"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        sys.exit('Device "docker0" does not exist.')
    for line in text.splitlines():
        address, _, flag = line.partition(" ")
        print(f"5: docker0    inet {address} brd 172.17.255.255 scope global {flag + ' ' if flag else ''}docker0")
elif arguments == ["-4", "rule", "show"]:
    print("\\n".join(listing()))
elif arguments[:3] == ["-4", "rule", "add"] and len(arguments) == 9 and arguments[3] == "to" and arguments[5:8] == ["lookup", "main", "priority"]:
    if os.environ.get("BOOT_IP_RULE_FAIL"):
        sys.exit("RTNETLINK answers: Operation not permitted")
    line = f"{arguments[8]}:\tfrom all to {arguments[4]} lookup main"
    if line in added():
        sys.exit("RTNETLINK answers: File exists")
    rules.write_text("".join(entry + "\\n" for entry in [*added(), line]), encoding="utf-8")
else:
    sys.exit(f"ip stand-in: unsupported arguments {arguments}")
""",
    "nft": """
import json, os, sys
from pathlib import Path
state = Path(os.environ["BOOT_STATE"])
table = state / "nft_table"
arguments = sys.argv[1:]
if os.environ.get("BOOT_NFT_FAIL") == "1":
    sys.exit("Error: Could not process rule: Operation not supported")
if os.environ.get("BOOT_NFT_FAIL") == "after_docker" and "start docker.service" in (state / "events.log").read_text(encoding="utf-8"):
    sys.exit("Error: No such file or directory")
def event(text):
    with (state / "events.log").open("a", encoding="utf-8") as log:
        log.write(text + "\\n")
def remove():
    if table.exists():
        table.unlink()
        active = json.loads((state / "active.json").read_text(encoding="utf-8")) if (state / "active.json").exists() else []
        running = [unit for unit in ("docker.service", "ecs.service") if unit in active]
        event("rule_removed containers_running=" + (",".join(running) or "none"))
def process(path):
    text = Path(path).read_text(encoding="utf-8")
    for line in (line.strip() for line in text.splitlines()):
        if line in ("flush ruleset", "delete table inet platform_imds"):
            table.unlink(missing_ok=True)
        elif line.startswith("include "):
            process(line.split('"')[1])
    if "table inet platform_imds {" in text:
        table.write_text(text[text.index("table inet platform_imds {"):], encoding="utf-8")
def load(path):
    # One nft -f file is one transaction: a table that the file deletes and adds again is never absent in between.
    before = table.read_text(encoding="utf-8") if table.exists() else None
    process(path)
    after = table.read_text(encoding="utf-8") if table.exists() else None
    if before is not None and after is None:
        table.write_text(before, encoding="utf-8")
        remove()
    elif after is not None:
        event("rule_loaded")
if arguments[:1] == ["-f"]:
    load(arguments[1])
elif arguments == ["list", "table", "inet", "platform_imds"]:
    if not table.exists():
        sys.exit("Error: No such file or directory")
    print(table.read_text(encoding="utf-8"), end="")
elif arguments == ["list", "table", "inet", "platform_jobs"]:
    # The job table is the part of the stored text after the metadata table; it exists only while its definition is there.
    text = table.read_text(encoding="utf-8") if table.exists() else ""
    if "table inet platform_jobs {" not in text:
        sys.exit("Error: No such file or directory")
    print(text[text.index("table inet platform_jobs {"):], end="")
elif arguments == ["delete", "table", "inet", "platform_jobs"]:
    # Deletes the job table alone and leaves the metadata table, as nft does with one of two tables.
    text = table.read_text(encoding="utf-8") if table.exists() else ""
    if "table inet platform_jobs {" not in text:
        sys.exit("Error: No such file or directory")
    table.write_text(text[: text.index("table inet platform_jobs")], encoding="utf-8")
elif arguments in (["flush", "ruleset"], ["delete", "table", "inet", "platform_imds"]):
    remove()
else:
    sys.exit(f"nft stand-in: unsupported arguments {arguments}")
""",
    "curl": """
import json, os, sys
from pathlib import Path
state = Path(os.environ["BOOT_STATE"])
url = next((argument for argument in sys.argv[1:] if "169.254.169.254" in argument), "")
if url:
    uid = int(os.environ.get("PROBE_UID", "0"))
    table = state / "nft_table"
    rule = table.exists() and all(text in table.read_text(encoding="utf-8") for text in ("hook output", "ip daddr 169.254.169.254 meta skuid != 0 drop"))
    with (state / "metadata_requests.log").open("a", encoding="utf-8") as log:
        log.write(f"{uid} {'dropped' if uid != 0 and rule else 'reached'}\\n")
    if uid != 0 and rule:
        sys.exit(28)
    if "/tags/instance/" in url:
        sys.exit(22)
    if url.endswith("/latest/api/token"):
        print(os.environ.get("BOOT_TOKEN", ""), end="")
        sys.exit(0)
    if url.endswith("/meta-data/mac"):
        print(os.environ["BOOT_PRIMARY_MAC"], end="")
        sys.exit(0)
    if url.endswith("/meta-data/network/interfaces/macs/" + os.environ["BOOT_PRIMARY_MAC"] + "/interface-id"):
        if os.environ.get("BOOT_PRIMARY_INTERFACE_FAIL"):
            sys.exit(22)
        print(os.environ["BOOT_PRIMARY_INTERFACE"], end="")
        sys.exit(0)
print("i-0123456789abcdef0", end="")
""",
    "setpriv": """
import os, sys
arguments = sys.argv[1:]
uid = next(argument.split("=", 1)[1] for argument in arguments if argument.startswith("--reuid="))
command = arguments[arguments.index("--") + 1:]
os.execvpe(command[0], command, {**os.environ, "PROBE_UID": uid})
""",
    "sysctl": """
import os, sys
from pathlib import Path
settings = Path(os.environ["BOOT_STATE"]) / "sysctl"
arguments = sys.argv[1:]
if arguments[:2] == ["-q", "-p"] and len(arguments) == 3:
    if not os.environ.get("BOOT_SYSCTL_IGNORE"):
        for line in Path(arguments[2]).read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if value:
                (settings / key.strip()).write_text(value.strip(), encoding="utf-8")
elif arguments[:1] == ["-n"] and len(arguments) == 2:
    print((settings / arguments[1]).read_text(encoding="utf-8"))
else:
    sys.exit(f"sysctl stand-in: unsupported arguments {arguments}")
""",
}
# systemctl runs the dependency model in systemd_model.py: the model's source is copied into the stand-in, which adds the units the
# image ships (the firewall service, Docker and the ECS agent) and the stall hook.
SYSTEMCTL_STUB_BODY = """
import json, os, re, subprocess, sys
config = os.environ["BOOT_NFTABLES_CONFIG"]
BUILTIN = {
    "nftables.service": (
        "[Unit]\\nDescription=Netfilter Tables\\n\\n[Service]\\nType=oneshot\\nRemainAfterExit=yes\\n"
        f"ExecStart=nft -f {config}\\nExecReload=nft -f {config}\\nExecStop=nft flush ruleset\\n"
    ),
    "docker.service": "[Unit]\\nDescription=Docker Application Container Engine\\n\\n[Service]\\nType=notify\\nExecStart=/usr/bin/dockerd\\n",
    "ecs.service": (
        "[Unit]\\nDescription=Amazon ECS container agent\\nRequires=docker.service\\nAfter=docker.service\\n\\n"
        "[Service]\\nType=simple\\nExecStart=true\\n"
    ),
}
def execute(command):
    if Path(command[0]).name == "dockerd":
        return dockerd()
    return subprocess.run(command, check=False).returncode
def host_path(text):
    return Path(os.environ["BOOT_HOST_ROOT"]) / text.lstrip("/")
def dockerd():
    # What the Docker daemon does at a start: it takes the command line that systemd builds from the effective unit (the last ExecStart= after every
    # reset, with $VARIABLE words filled from Environment= and EnvironmentFile=), refuses a bridge address given both as a flag and in the daemon
    # file, and creates docker0 with the flag's address, the daemon file's address or Docker's default.
    command, variables = [], {}
    for _, text in shown_units("docker.service"):
        section = None
        for raw in text.splitlines():
            line = raw.strip()
            if not line or line[0] in "#;":
                continue
            if line.startswith("["):
                section = line[1:-1]
                continue
            key, _, value = line.partition("=")
            if section != "Service":
                continue
            if key == "ExecStart":
                command = value.split()
            elif key == "Environment":
                variables.update(pair.partition("=")[::2] for pair in value.split())
            elif key == "EnvironmentFile":
                path = host_path(value.removeprefix("-"))
                for entry in path.read_text(encoding="utf-8").splitlines() if path.is_file() else []:
                    name, _, setting = entry.strip().partition("=")
                    if name and not name.startswith("#"):
                        variables[name] = setting[1:-1] if len(setting) > 1 and setting[0] == setting[-1] and setting[0] in "'\\"" else setting
    arguments = []
    for word in command[1:]:
        braced, plain = re.fullmatch(r"\\$\\{(\\w+)\\}", word), re.fullmatch(r"\\$(\\w+)", word)
        arguments.extend([variables.get(braced.group(1), "")] if braced else variables.get(plain.group(1), "").split() if plain else [word])
    flag = None
    for index, argument in enumerate(arguments):
        if argument.startswith("--bip="):
            flag = argument.partition("=")[2]
        elif argument == "--bip" and index + 1 < len(arguments):
            flag = arguments[index + 1]
    daemon_file = host_path("/etc/docker/daemon.json")
    configured = json.loads(daemon_file.read_text(encoding="utf-8")).get("bip") if daemon_file.is_file() else None
    if flag and configured:
        sys.stderr.write("dockerd: the following directives are specified both as a flag and in the configuration file: bip\\n")
        return 1
    if os.environ.get("BOOT_DOCKERD_FAIL"):
        sys.stderr.write("dockerd: failed to start the daemon\\n")
        return 1
    if not os.environ.get("BOOT_DOCKERD_NO_BRIDGE"):
        (Path(os.environ["BOOT_STATE"]) / "docker0").write_text(flag or configured or "172.17.0.1/16", encoding="utf-8")
    return 0
FOLDERS = [("/etc/systemd/system", "BOOT_SYSTEMD"), ("/run/systemd/system", "BOOT_SYSTEMD_RUNTIME"), ("/usr/lib/systemd/system", "BOOT_SYSTEMD_VENDOR")]
def shown_units(unit):
    # The unit text that systemd loads: the unit file that wins (local, then runtime, then vendor), then every drop-in of the three folders,
    # sorted by file name, where a local or runtime drop-in replaces a vendor drop-in of the same name.
    shown, dropins = [], {}
    for label, variable in FOLDERS:
        directory = Path(os.environ[variable])
        if not shown and (directory / unit).is_file():
            shown.append((f"{label}/{unit}", (directory / unit).read_text(encoding="utf-8")))
    if not shown and unit in BUILTIN:
        shown.append((f"/usr/lib/systemd/system/{unit}", BUILTIN[unit]))
    for label, variable in reversed(FOLDERS):
        for path in (Path(os.environ[variable]) / f"{unit}.d").glob("*.conf"):
            dropins[path.name] = (f"{label}/{unit}.d/{path.name}", path.read_text(encoding="utf-8"))
    shown.extend(dropins[name] for name in sorted(dropins))
    return shown
# Boot no longer calls systemctl cat; this stand-in goes away once the removed-names single-word fix lands.
def cat(unit):
    shown = shown_units(unit)
    for label, text in shown:
        sys.stdout.write(f"# {label}\\n{text}\\n")
    return 0 if shown else 1
arguments = sys.argv[1:]
with (Path(os.environ["BOOT_STATE"]) / "systemctl.log").open("a", encoding="utf-8") as log:
    log.write(" ".join(arguments) + "\\n")
if os.environ.get("BOOT_SYSTEMCTL_STALL", "\\0") in " ".join(arguments):
    os.execv("/bin/sleep", ["sleep", "45"])
if arguments[:1] == ["cat"]:
    sys.exit(cat(arguments[1]))
main(arguments, BUILTIN, execute)
"""
# The ECS-optimized image ships a systemd-coredump pipe handler and set-user-ID dumps on.
BOOT_KERNEL_DEFAULTS = {"kernel.core_pattern": "|/usr/lib/systemd/systemd-coredump %P %u %g %s %t %c %h", "fs.suid_dumpable": "2"}
# Logs each requested deadline, then runs GNU timeout when the runner found one, or else does what GNU timeout does: TERM at
# the deadline, KILL after the grace period, status 124 or 137. Deadlines are capped at BOOT_TIMEOUT_CAP and grace
# periods at BOOT_GRACE_CAP seconds.
TIMEOUT_STUB = """#!/usr/bin/perl
use strict;
my @request = @ARGV;
my $grace = 0;
if ($ARGV[0] =~ /^--kill-after=(\\d+)$/) { $grace = $1; shift @ARGV; }
my $limit = shift @ARGV;
open(my $log, ">>", $ENV{BOOT_TIMEOUT_LOG}) or die;
print $log "@request\\n";
close $log;
$limit = $ENV{BOOT_TIMEOUT_CAP} if $ENV{BOOT_TIMEOUT_CAP} < $limit;
$grace = $ENV{BOOT_GRACE_CAP} if $grace && $ENV{BOOT_GRACE_CAP} < $grace;
if ($ENV{BOOT_GNU_TIMEOUT}) { exec($ENV{BOOT_GNU_TIMEOUT}, ($grace ? ("--kill-after=$grace") : ()), $limit, @ARGV) or exit 125; }
my $pid = fork();
if ($pid == 0) { exec(@ARGV) or exit 127; }
local $SIG{ALRM} = sub { die "deadline\\n" };
my $status;
eval { alarm $limit; waitpid($pid, 0); $status = $?; alarm 0; };
if ($@ eq "deadline\\n") {
  kill "TERM", $pid;
  if ($grace) {
    eval { alarm $grace; waitpid($pid, 0); alarm 0; };
    if ($@ eq "deadline\\n") { kill "KILL", $pid; waitpid($pid, 0); exit 137; }
  } else {
    waitpid($pid, 0);
  }
  exit 124;
}
exit(($status & 127) ? 128 + ($status & 127) : $status >> 8);
"""
FIXTURE = {
    "AWS_ACCOUNT_ID": "111111111111",
    "AWS_PROFILE": PROFILE,
    "AWS_REGION": "eu-west-1",
    "ENVIRONMENT": "dev",
    "PROJECT_NAME": "example_project",
    "S3_BUCKET": "example-project-e2e-bucket",
    "GITHUB_REPOSITORY": REPOSITORY,
}


def sha256(content: bytes) -> str:
    """Hash immutable evidence bytes."""
    return hashlib.sha256(content).hexdigest()


def workspace_files(workspace: Path) -> dict[str, str]:
    """Every file of a workspace, by its path in the workspace, with the SHA-256 of its bytes."""
    return {path.relative_to(workspace).as_posix(): sha256(path.read_bytes()) for path in sorted(workspace.rglob("*")) if path.is_file()}


def workspace_changes(workspace: Path, before: dict[str, str]) -> list[str]:
    """Each file that a run added, changed or removed in the workspace since the snapshot ``before``, named with what happened to it."""
    after = workspace_files(workspace)
    added = [f"added {path}" for path in sorted(after.keys() - before.keys())]
    removed = [f"removed {path}" for path in sorted(before.keys() - after.keys())]
    return added + removed + [f"changed {path}" for path in sorted(before.keys() & after.keys()) if before[path] != after[path]]


def write_json(path: Path, value: Any) -> None:
    """Create owner-only JSON evidence without replacing earlier runs."""
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, indent=2, sort_keys=True)
        handle.write("\n")
    path.chmod(0o600)


class CheckFailed(RuntimeError):
    """Identify a failed synthetic configuration assertion."""


class Evidence:
    """Collect redacted process assertions and reproducible configuration evidence."""

    def __init__(self, output: Path, temporary: Path) -> None:
        self.output = output
        self.temporary = temporary
        self.started = time.perf_counter()
        self.redactions = {
            str(output): "<EVIDENCE>",
            str(temporary): "<TEMP>",
            str(REPO_ROOT): "<REPO>",
            sys.executable: "<PYTHON>",
            str(Path.home()): "<HOME>",
            DISCLOSURE_SENTINEL: "<REDACTED_SENTINEL>",
        }
        self.report: dict[str, Any] = {
            "schema_version": 1,
            "scope": "local_configuration_lifecycle",
            "status": "running",
            "live_aws_tested": False,
            "subprocess_responses_mocked": False,
            "started_at_utc": datetime.now(UTC).isoformat(),
            "runtime": {"python": platform.python_version(), "system": platform.system(), "machine": platform.machine()},
            "repeat_command": [".venv/bin/python", "-m", "scripts.infrastructure.run_e2e", "--output-directory", "<NEW_EVIDENCE_DIRECTORY>"],
            "source_hashes": {},
            "steps": [],
        }
        self.environment = {
            "HOME": str(temporary / "home"),
            "TMPDIR": str(temporary),
            "PATH": str(temporary / "tools"),
            "PYTHON_BIN": sys.executable,
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "PYTHONUTF8": "1",
            "LANG": "C",
            "LC_ALL": "C",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": str(temporary / "absent_aws_config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(temporary / "absent_aws_credentials"),
            "AWS_PROFILE": "example_stale_profile",
            "AWS_ACCOUNT_ID": "2" * 12,
            "AWS_REGION": "us-east-1",
        }

    def redact(self, value: str) -> str:
        """Replace private paths and synthetic secret sentinels in evidence."""
        for raw, replacement in sorted(self.redactions.items(), key=lambda item: len(item[0]), reverse=True):
            value = value.replace(raw, replacement)
        return value

    def run(self, name: str, command: list[str], workspace: Path, extra_environment: dict[str, str] | None = None) -> tuple[dict[str, Any], Any]:
        """Execute a real local process with synthetic inputs and record assertions."""
        step: dict[str, Any] = {
            "name": name,
            "command": [self.redact(item) for item in command],
            "cwd": self.redact(str(workspace)),
            "started_at_utc": datetime.now(UTC).isoformat(),
            "assertions": [],
        }
        self.report["steps"].append(step)
        started = time.perf_counter()
        try:
            result = run_command(command[0], command[1:], cwd=workspace, env={**self.environment, **(extra_environment or {})}, timeout=30)
            step.update(returncode=result.returncode, stdout=self.redact(result.stdout), stderr=self.redact(result.stderr))
            self.check(step, "diagnostics_do_not_disclose_sentinel", DISCLOSURE_SENTINEL not in result.stdout + result.stderr)
            return step, result
        except TimeoutExpired as error:
            step.update(returncode=None, stdout=self.redact(as_text(error.stdout)), stderr=self.redact(as_text(error.stderr)), timed_out=True)
            raise CheckFailed(f"{name}: child process exceeded 30 seconds") from None
        finally:
            step["duration_seconds"] = round(time.perf_counter() - started, 6)

    @staticmethod
    def check(step: dict[str, Any], name: str, condition: bool, changes: list[str] | None = None) -> None:
        """Append an assertion and stop the suite when it fails. The failure names each workspace change in ``changes`` (from ``run_refused``)."""
        step["assertions"].append({"name": name, "passed": condition})
        if not condition:
            raise CheckFailed(f"{step['name']}: {name}" + (f" ({', '.join(changes)})" if changes else ""))

    def run_refused(
        self, name: str, command: list[str], workspace: Path, extra_environment: dict[str, str] | None = None
    ) -> tuple[dict[str, Any], Any, list[str]]:
        """Run a command that must refuse, as ``run`` does, and return the files of the workspace that it added, changed or removed. The snapshot of every
        file (with its SHA-256) is taken just before the run, so the files that the case copied or planted count as the workspace."""
        before = workspace_files(workspace)
        step, result = self.run(name, command, workspace, extra_environment)
        written = workspace_changes(workspace, before)
        if written:
            step["workspace_changes"] = written
        return step, result, written

    @staticmethod
    def check_no_output(step: dict[str, Any], result: Any, written: list[str], name: str = "no_output", condition: bool = True) -> None:
        """A refused run printed nothing on stdout and added, changed or removed no file of its workspace (``written`` from ``run_refused``). The failure
        names each file."""
        Evidence.check(step, name, condition and not result.stdout and not written, written)

    def capture_outputs(self, step: dict[str, Any], workspace: Path, region: str, project: str = "example_project") -> dict[str, str]:
        """Verify exact synthetic outputs, private modes and stable hashes."""
        common = {
            "expected_account_id": "111111111111",
            "aws_region": region,
            "project_name": project,
            "data_bucket_name": "example-project-e2e-bucket",
            "aws_profile": f"{project}_dev",
            "environment": "dev",
            "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
        }
        expected = (common, {**common, **iam_names(project)})
        hashes = {}
        step["outputs"] = []
        for name, values in zip(OUTPUT_NAMES, expected, strict=True):
            path = workspace / name
            self.check(step, f"{name}: exists", path.is_file())
            content = path.read_bytes()
            mode = stat.S_IMODE(path.stat().st_mode)
            self.check(step, f"{name}: owner_only_permissions", mode == 0o600)
            self.check(step, f"{name}: exact_json", json.loads(content) == values)
            self.check(step, f"{name}: no_secret_or_administrator", DISCLOSURE_SENTINEL.encode() not in content and ADMIN.encode() not in content)
            artifact = self.output / step["name"] / name
            artifact.parent.mkdir(parents=True, exist_ok=True)
            with artifact.open("xb") as handle:
                handle.write(content)
            artifact.chmod(0o600)
            hashes[name] = sha256(content)
            step["outputs"].append({"path": artifact.relative_to(self.output).as_posix(), "sha256": hashes[name], "mode": oct(mode)})
        self.check(step, "no_temporary_configuration_files", not list(workspace.rglob(".config_*")))
        return hashes

    def finish(self) -> None:
        """Persist the report and a checksum manifest for successful or failed runs."""
        self.report["finished_at_utc"] = datetime.now(UTC).isoformat()
        self.report["duration_seconds"] = round(time.perf_counter() - self.started, 6)
        self.report["process_count"] = len(self.report["steps"])
        self.report["assertion_count"] = sum(len(step["assertions"]) for step in self.report["steps"])
        self.report["requirements_sha256"] = sha256((REPO_ROOT / "uv.lock").read_bytes())
        self.report["prerequisites"] = "Project Python 3.13 environment with pinned requirements; real bash and dirname. No cloud credentials needed."
        self.report["limits"] = (
            "Configuration processes and pre-deployment guards only. No Terraform deployment or live AWS identity verified. The host boot"
            " script runs in a temporary root against stand-in system commands, not on a host: stateful stand-ins model the"
            " nftables table, kernel settings, systemd starts and metadata requests, so the kernel and systemd are not exercised."
        )
        self.report["cleanup"] = "Temporary synthetic workspace is removed when the runner exits; immutable evidence is retained."
        write_json(self.output / "report.json", self.report)
        hashes = {path.relative_to(self.output).as_posix(): sha256(path.read_bytes()) for path in sorted(self.output.rglob("*")) if path.is_file()}
        write_json(self.output / "evidence_manifest.json", {"algorithm": "sha256", "files": hashes})


def as_text(value: str | bytes | None) -> str:
    """Normalize captured process diagnostics before redaction."""
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value or ""


def fixture_sources(evidence: Evidence) -> dict[str, bytes]:
    """Copy actual implementation bytes and record their hashes without patching."""
    sources = {}
    for name in SOURCE_PATHS:
        original = (REPO_ROOT / (DEFAULT_PREPARATION if name == PREPARATION_PATH else name)).read_bytes()
        sources[name] = original
        evidence.report["source_hashes"][name] = {"original_sha256": sha256(original), "fixture_sha256": sha256(original)}
    evidence.report["source_hashes"]["run_e2e.py"] = {"original_sha256": sha256(Path(__file__).read_bytes())}
    evidence.report["production_sources_unchanged"] = True
    return sources


def write_environment(workspace: Path, values: dict[str, str]) -> None:
    """Create a private dotenv file from generic synthetic fixture values."""
    path = workspace / ".env"
    path.write_text("".join(f'export {key}="{value}" # synthetic fixture\n' for key, value in values.items()), encoding="utf-8")
    path.chmod(0o600)


def copied_workspace(temporary: Path, name: str, sources: dict[str, bytes], values: dict[str, str]) -> Path:
    """Create a disposable workspace containing unmodified production entry points."""
    workspace = temporary / name
    for relative, content in sources.items():
        (workspace / relative).parent.mkdir(parents=True, exist_ok=True)
        (workspace / relative).write_bytes(content)
    write_environment(workspace, values)
    for arguments in (["init", "-q", "--template="], ["remote", "add", "origin", ORIGIN]):
        if run_command("git", ["-C", str(workspace), *arguments], timeout=60).returncode:
            raise CheckFailed("The disposable workspace could not become a Git checkout with an origin")
    return workspace


def copy_variable_files(evidence: Evidence, stack: Path, names: tuple[str, ...]) -> None:
    """Copy real IAM variable files into a synthetic stack and record their hashes."""
    stack.mkdir(parents=True, exist_ok=True)
    for name in names:
        content = (REPO_ROOT / "infra/iam" / name).read_bytes()
        evidence.report["source_hashes"][f"infra/iam/{name}"] = {"original_sha256": sha256(content), "fixture_sha256": sha256(content)}
        (stack / name).write_bytes(content)


def iam_names(project: str = FIXTURE["PROJECT_NAME"]) -> dict[str, str]:
    """The parameter, role and Glue names that the renderer writes for another project than the one that infra/iam/variables.tf names in its defaults."""
    text = (REPO_ROOT / "infra/iam/variables.tf").read_text(encoding="utf-8")
    names = {
        name: f"{slash}{project}{rest}"
        for name, slash, rest in re.findall(r'^variable "(\w+)" \{(?:(?!^\}).)*?^  default\s*= "(/?)healthcare_hai_prediction([/_]\w+)"$', text, re.M | re.S)
    }
    return {**names, "glue_name_format": f"{project}_%s_{FIXTURE['ENVIRONMENT']}"}


def mapped_collections() -> list[str]:
    """The collections the committed bronze table map names."""
    tables = json.loads((REPO_ROOT / BRONZE_TABLES_PATH).read_text(encoding="utf-8"))["tables"]
    return sorted({row["collection"] for row in tables})


def rendered_document(document: dict[str, Any], bucket: str = FIXTURE["S3_BUCKET"]) -> dict[str, Any]:
    """The inputs the renderer writes for a file: the live-locations flag becomes the two namespace locations of the bucket, or an empty map."""
    locations = {"bronze": f"s3://{bucket}/lakehouse/bronze/", "bronze_dictionary": f"s3://{bucket}/lakehouse/bronze_dictionary/"}
    return {**document, "bronze_live_locations": locations if document["bronze_live_locations"] else {}}


def prepared_document(**changes: Any) -> dict[str, Any]:
    """A valid, fully prepared input file, with optional overrides."""
    document = {
        "bronze_writer_prepared": True,
        "job_writer_e2e_prepared": True,
        "bronze_qualification_collection": mapped_collections()[0],
        "bronze_live_locations": True,
    }
    return {**document, **changes}


def default_document() -> dict[str, Any]:
    """The committed safe defaults."""
    document: dict[str, Any] = json.loads((REPO_ROOT / DEFAULT_PREPARATION).read_text(encoding="utf-8"))
    return document


def write_preparation(workspace: Path, document: Any, raw: str | None = None) -> None:
    """Replace the workspace copy of the input file."""
    (workspace / PREPARATION_PATH).write_text(raw if raw is not None else json.dumps(document, indent=2) + "\n", encoding="utf-8")


RENDERER_PATH = "scripts/infrastructure/render_project_config.py"
RENDERER_MODULE = "scripts.infrastructure.render_project_config"
# Each planted defect: the renderer edits and what must notice it (rejection labels, or "@storage", "@stale", "@render", "@plan";
# "@render_off" renders the file with the live-locations flag off).
PREPARATION_PLANTS: dict[str, tuple[list[tuple[str, str]], list[str]]] = {
    "missing_file_check_removed": (
        [
            (
                'if not path.is_file():\n        raise ConfigurationError("The IAM preparation file',
                'if False:\n        raise ConfigurationError("The IAM preparation file',
            )
        ],
        ["missing_file"],
    ),
    "duplicate_key_allowed": ([("if len({key for key, _ in pairs}) != len(pairs):", "if False:")], ["duplicate_key"]),
    "object_check_removed": ([("if not isinstance(document, dict):", "if False:")], ["not_json", "not_object"]),
    "athena_owner_user_unchecked": (
        [("(owner and not OWNER_USER.fullmatch(owner))", "False")],
        ["owner_user_wildcard", "owner_user_with_path", "owner_user_too_long", "owner_user_space"],
    ),
    "closed_schema_removed": (
        [
            (
                "if not document.keys() >= PREPARATION_NAMES or document.keys() - PREPARATION_NAMES - OPTIONAL_PREPARATION_NAMES:",
                "if False:",
            )
        ],
        ["missing_key", "extra_key"],
    ),
    "bool_check_removed": (
        [("if not isinstance(document[name], bool):", "if document[name] is None:")],
        [
            "string_bool",
            "int_bool",
            "endpoints_string_bool",
            "training_string_bool",
            "monitoring_string_bool",
            "monitoring_int_bool",
            "athena_string_bool",
            "athena_int_bool",
        ],
    ),
    "pattern_check_removed": ([("(collection and not COLLECTION_PATTERN.fullmatch(collection))", "False")], ["collection_pattern", "collection_extra_part"]),
    "membership_check_removed": ([("if collection and collection not in mapped_collections(tables):", "if False:")], ["unmapped_collection"]),
    "table_map_errors_uncaught": ([("except (OSError, ValueError, KeyError, TypeError):", "except KeyError:")], ["tables_garbage"]),
    "locations_flag_unchecked": (
        [('PREPARATION_FLAGS = ("bronze_live_locations", ', "PREPARATION_FLAGS = (")],
        ["locations_object", "locations_empty_object", "locations_list", "locations_string", "locations_int", "locations_null"],
    ),
    "locations_built_for_another_bucket": ([('f"s3://{bucket}/lakehouse/bronze/"', 'f"s3://{bucket}-planted/lakehouse/bronze/"')], ["@render"]),
    "locations_always_empty": ([('locations if document["bronze_live_locations"] else {}', "{}")], ["@render"]),
    "locations_always_built": ([('locations if document["bronze_live_locations"] else {}', "locations")], ["@render_off"]),
    "rejected_value_echoed": (
        [
            (
                '"Set bronze_qualification_collection to empty or a publisher/collection name in the IAM preparation file."',
                'f"Set bronze_qualification_collection to empty or a publisher/collection name in the IAM preparation file. Got {collection}."',
            )
        ],
        ["collection_pattern"],
    ),
    "validation_after_write": (
        [
            ('preparation = load_preparation(storage["data_bucket_name"]) if arguments.stack in ("iam", "both") else None', "preparation = None"),
            (
                'if name == "iam" and preparation is not None:\n                    write_or_check(directory / "preparation.auto.tfvars.json", '
                "preparation, arguments.check)",
                'if name == "iam":\n                    write_or_check(directory / "preparation.auto.tfvars.json", '
                'load_preparation(storage["data_bucket_name"]), arguments.check)',
            ),
        ],
        ["extra_key"],
    ),
    "storage_stack_validated": ([('if arguments.stack in ("iam", "both") else None', "if True else None")], ["@storage"]),
    "stale_check_disabled": (
        [
            (
                'write_or_check(directory / "preparation.auto.tfvars.json", preparation, arguments.check)',
                'write_or_check(directory / "preparation.auto.tfvars.json", preparation, False)',
            )
        ],
        ["@stale"],
    ),
    "output_not_written": ([('write_or_check(directory / "preparation.auto.tfvars.json", preparation, arguments.check)', "pass")], ["@render"]),
    "plan_comparison_removed": ([("if {name: value for name, value in actual.items() if name in wanted} != wanted:", "if False:")], ["@plan"]),
    "plan_names_not_exempt": ([("actual.keys() - expected.keys() - wanted.keys()", "actual.keys() - expected.keys()")], ["@plan"]),
    "plan_inputs_not_forwarded": ([("verify_plan_variables(plan, values, preparation)", "verify_plan_variables(plan, values)")], ["@plan"]),
    "plan_missing_names_ignored": (
        [
            (
                "if {name: value for name, value in actual.items() if name in wanted} != wanted:",
                "if any(actual.get(name, value) != value for name, value in wanted.items()):",
            )
        ],
        ["@plan"],
    ),
}


def planted_sources(sources: dict[str, bytes], edits: list[tuple[str, str]]) -> dict[str, bytes]:
    """The synthetic sources with one defect planted in the renderer; an edit that no longer matches stops the suite."""
    text = sources[RENDERER_PATH].decode("utf-8")
    for old, new in edits:
        if old not in text:
            raise CheckFailed(f"A planted defect no longer matches the renderer: {old[:60]}")
        text = text.replace(old, new, 1)
    return {**sources, RENDERER_PATH: text.encode("utf-8")}


def preparation_rejections() -> list[tuple[str, str | None, str, str | None, str | None]]:
    """Each invalid input as (label, file text or None for absent, message fragment, planted value that must never be echoed, bronze table map text or None)."""
    good = prepared_document()
    other = mapped_collections()[0]

    def text(**changes: Any) -> str:
        return json.dumps({**good, **changes})

    without_key = {key: value for key, value in good.items() if key != "job_writer_e2e_prepared"}
    cases: list[tuple[str, str | None, str, str | None]] = [
        ("missing_file", None, "IAM preparation file is missing", None),
        ("not_json", "{not json", "one JSON object with unique keys", None),
        ("not_object", "[]", "one JSON object with unique keys", None),
        ("duplicate_key", json.dumps(default_document())[:-1] + ', "bronze_writer_prepared": true}', "one JSON object with unique keys", None),
        ("missing_key", json.dumps(without_key), "must hold the four inputs", None),
        ("extra_key", text(example_extra_input="example_planted_extra"), "must hold the four inputs", "example_planted_extra"),
        ("string_bool", text(bronze_writer_prepared="true"), "bronze_writer_prepared to true or false", None),
        ("int_bool", text(job_writer_e2e_prepared=1), "job_writer_e2e_prepared to true or false", None),
        ("endpoints_string_bool", text(job_endpoints_enabled="true"), "job_endpoints_enabled to true or false", None),
        ("training_string_bool", text(training_prepared="true"), "training_prepared to true or false", None),
        ("null_bool", text(bronze_writer_prepared=None), "bronze_writer_prepared to true or false", None),
        ("monitoring_string_bool", text(monitoring_enabled="true"), "monitoring_enabled to true or false", None),
        ("monitoring_int_bool", text(monitoring_enabled=1), "monitoring_enabled to true or false", None),
        ("athena_string_bool", text(athena_mirror_prepared="true"), "athena_mirror_prepared to true or false", None),
        ("athena_int_bool", text(athena_mirror_prepared=1), "athena_mirror_prepared to true or false", None),
        ("owner_user_not_string", text(athena_owner_user=5), "athena_owner_user to empty or one IAM user name", None),
        ("owner_user_wildcard", text(athena_owner_user="*"), "athena_owner_user to empty or one IAM user name", None),
        (
            "owner_user_with_path",
            text(athena_owner_user="team/example_owner_planted"),
            "athena_owner_user to empty or one IAM user name",
            "example_owner_planted",
        ),
        ("owner_user_too_long", text(athena_owner_user="u" * 65), "athena_owner_user to empty or one IAM user name", None),
        ("owner_user_space", text(athena_owner_user="example owner"), "athena_owner_user to empty or one IAM user name", None),
        ("collection_type", text(bronze_qualification_collection=5), "empty or a publisher/collection", None),
        ("collection_pattern", text(bronze_qualification_collection="Example/Planted_Bad"), "empty or a publisher/collection", "Example/Planted_Bad"),
        ("collection_extra_part", text(bronze_qualification_collection=other + "/planted"), "empty or a publisher/collection", "/planted"),
        ("collection_space", text(bronze_qualification_collection=other + " "), "empty or a publisher/collection", None),
        ("unmapped_collection", text(bronze_qualification_collection="example_publisher/example_unmapped"), "not a mapped collection", "example_unmapped"),
        ("locations_object", text(bronze_live_locations=rendered_document(good)["bronze_live_locations"]), "bronze_live_locations to true or false", None),
        ("locations_empty_object", text(bronze_live_locations={}), "bronze_live_locations to true or false", None),
        ("locations_list", text(bronze_live_locations=[]), "bronze_live_locations to true or false", None),
        ("locations_string", text(bronze_live_locations="true"), "bronze_live_locations to true or false", None),
        ("locations_int", text(bronze_live_locations=1), "bronze_live_locations to true or false", None),
        ("locations_null", text(bronze_live_locations=None), "bronze_live_locations to true or false", None),
    ]
    unmapped_tables = json.dumps({"tables": [{"collection": "example_publisher/other"}]})
    return [(*case, None) for case in cases] + [
        ("tables_garbage", json.dumps(good), "bronze table map", None, "{not json"),
        ("tables_without_collection", json.dumps(good), "not a mapped collection", None, unmapped_tables),
    ]


def preparation_rejected(
    evidence: Evidence,
    sources: dict[str, bytes],
    case: tuple[str, str | None, str, str | None, str | None],
    prefix: str = "prep_reject",
) -> tuple[dict[str, Any], bool]:
    """Render with one invalid input file; report whether the renderer refused it cleanly, without output and without echoing the planted value."""
    label, text, fragment, planted, tables = case
    workspace = copied_workspace(evidence.temporary, f"{prefix}_{label}", sources, FIXTURE)
    if text is None:
        (workspace / PREPARATION_PATH).unlink()
    else:
        write_preparation(workspace, None, text)
    if tables is not None:
        (workspace / BRONZE_TABLES_PATH).write_text(tables, encoding="utf-8")
    step, result, written = evidence.run_refused(f"{prefix}_{label}", [sys.executable, "-m", RENDERER_MODULE, "--stack", "iam"], workspace)
    clean = result.returncode == 2 and fragment in result.stderr and not result.stdout and not written
    return step, clean and (planted is None or planted not in result.stdout + result.stderr)


def storage_ignores_file(evidence: Evidence, sources: dict[str, bytes], prefix: str) -> tuple[dict[str, Any], bool]:
    """The storage stack must render although the IAM input file is invalid, and must write nothing for the IAM stack."""
    workspace = copied_workspace(evidence.temporary, f"{prefix}_storage", sources, FIXTURE)
    write_preparation(workspace, None, "{not json")
    step, result = evidence.run(f"{prefix}_storage_stack_untouched", [sys.executable, "-m", RENDERER_MODULE, "--stack", "storage"], workspace)
    return step, result.returncode == 0 and (workspace / "infra/deployment.auto.tfvars.json").is_file() and not list((workspace / "infra/iam").glob("*.json"))


def render_written(evidence: Evidence, sources: dict[str, bytes], prefix: str, **changes: Any) -> tuple[dict[str, Any], bool]:
    """A prepared file must render to the exact owner-only output, leave no temporary file and pass the matching check."""
    workspace = copied_workspace(evidence.temporary, f"{prefix}_render", sources, FIXTURE)
    write_preparation(workspace, prepared_document(**changes))
    command = [sys.executable, "-m", RENDERER_MODULE, "--stack", "iam"]
    step, result = evidence.run(f"{prefix}_render_prepared", command, workspace)
    path = workspace / PREPARATION_OUTPUT
    written = result.returncode == 0 and not result.stderr and path.is_file()
    exact = (
        written
        and json.loads(path.read_text(encoding="utf-8")) == rendered_document(prepared_document(**changes))
        and stat.S_IMODE(path.stat().st_mode) == 0o600
    )
    _, checked = evidence.run(f"{prefix}_check_prepared", [*command, "--check"], workspace)
    return step, exact and checked.returncode == 0 and not list(workspace.rglob(".config_*"))


def stale_rejected(evidence: Evidence, sources: dict[str, bytes], prefix: str) -> tuple[dict[str, Any], bool]:
    """Editing the committed file after rendering must make the check refuse the old output."""
    workspace = copied_workspace(evidence.temporary, f"{prefix}_stale", sources, FIXTURE)
    command = [sys.executable, "-m", RENDERER_MODULE, "--stack", "iam"]
    write_preparation(workspace, prepared_document())
    step, result = evidence.run(f"{prefix}_stale_render", command, workspace)
    rendered = result.returncode == 0
    write_preparation(workspace, prepared_document(bronze_writer_prepared=False))
    step, result = evidence.run(f"{prefix}_stale_after_edit", [*command, "--check"], workspace)
    return step, rendered and result.returncode == 2 and "Generated configuration is stale" in result.stderr and not result.stdout


def run_preparation_cases(evidence: Evidence, sources: dict[str, bytes], renderer: list[str], shell_renderer: list[str]) -> None:
    """Check the input file route: strict validation, rendering, staleness and the saved-plan comparison with the real terraform command."""
    cases = preparation_rejections()
    for case in cases:
        step, rejected = preparation_rejected(evidence, sources, case)
        evidence.check(step, "invalid_file_refused_cleanly", rejected, step.get("workspace_changes"))
    workspace = copied_workspace(evidence.temporary, "prep_tables_absent", sources, FIXTURE)
    (workspace / BRONZE_TABLES_PATH).unlink()
    write_preparation(workspace, prepared_document(bronze_qualification_collection=""))
    step, result = evidence.run("prep_tables_not_needed_for_empty_collection", [*renderer, "--stack", "iam"], workspace)
    evidence.check(step, "empty_collection_needs_no_table_map", result.returncode == 0)
    step, ok = storage_ignores_file(evidence, sources, "prep")
    evidence.check(step, "storage_render_ignores_the_file", ok)
    step, ok = render_written(evidence, sources, "prep")
    evidence.check(step, "prepared_file_rendered_exactly", ok)
    step, ok = render_written(evidence, sources, "prep_locations_off", bronze_live_locations=False)
    evidence.check(step, "file_with_the_locations_flag_off_rendered_exactly", ok)
    step, ok = render_written(evidence, sources, "prep_monitoring", monitoring_enabled=True)
    evidence.check(step, "file_with_the_monitoring_flag_rendered_exactly", ok)
    step, ok = render_written(evidence, sources, "prep_athena", athena_mirror_prepared=True)
    evidence.check(step, "file_with_the_athena_flag_rendered_exactly", ok)
    step, ok = render_written(evidence, sources, "prep_athena_owner", athena_mirror_prepared=True, athena_owner_user="example_owner")
    evidence.check(step, "file_with_the_athena_owner_user_rendered_exactly", ok)
    step, ok = stale_rejected(evidence, sources, "prep")
    evidence.check(step, "stale_output_rejected", ok)
    workspace = copied_workspace(evidence.temporary, "prep_defaults", sources, FIXTURE)
    step, result = evidence.run("prep_render_defaults", shell_renderer, workspace)
    path = workspace / PREPARATION_OUTPUT
    evidence.check(step, "defaults_rendered", result.returncode == 0 and not result.stderr and path.is_file())
    evidence.check(step, "defaults_exact", json.loads(path.read_text(encoding="utf-8")) == rendered_document(default_document()))
    evidence.check(step, "storage_has_no_preparation_file", not (workspace / "infra/preparation.auto.tfvars.json").exists())

    detected = run_preparation_plan_cases(evidence, sources, renderer, shell_renderer)
    for name, (edits, targets) in PREPARATION_PLANTS.items():
        planted = planted_sources(sources, edits)
        prefix = f"plant_{name}"
        by_label = {case[0]: case for case in cases}
        outcomes: list[bool] = []
        for target in targets:
            if target == "@plan":
                outcomes.append(detected(prefix, planted[RENDERER_PATH]))
            elif target == "@storage":
                outcomes.append(storage_ignores_file(evidence, planted, prefix)[1])
            elif target == "@stale":
                outcomes.append(stale_rejected(evidence, planted, prefix)[1])
            elif target == "@render":
                outcomes.append(render_written(evidence, planted, prefix)[1])
            elif target == "@render_off":
                outcomes.append(render_written(evidence, planted, prefix, bronze_live_locations=False)[1])
            else:
                outcomes.append(preparation_rejected(evidence, planted, by_label[target], prefix)[1])
        evidence.check(evidence.report["steps"][-1], f"planted_defect_{name}_noticed", not all(outcomes))
        evidence.report.setdefault("planted_defects", {})[name] = "noticed"


def run_preparation_plan_cases(evidence: Evidence, sources: dict[str, bytes], renderer: list[str], shell_renderer: list[str]) -> Callable[[str, bytes], bool]:
    """Plan with the real variable files, then check which input changes between plan and apply the renderer refuses; return the check for planted defects."""
    environment = {"CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1"}

    def stack_for(name: str, names: tuple[str, ...]) -> tuple[Path, Path, list[str]]:
        workspace = copied_workspace(evidence.temporary, name, sources, FIXTURE)
        stack = workspace / "infra" / "iam"
        copy_variable_files(evidence, stack, names)
        terraform = ["terraform", f"-chdir={stack}"]
        step, result = evidence.run(f"{name}_init", [*terraform, "init", "-input=false", "-backend=false"], workspace, environment)
        evidence.check(step, "init_succeeded", result.returncode == 0)
        return workspace, stack, terraform

    def plan(label: str, workspace: Path, stack: Path, terraform: list[str], document: dict[str, Any], *extra: str) -> Path:
        write_preparation(workspace, document)
        step, result = evidence.run(f"{label}_render", shell_renderer, workspace)
        evidence.check(step, "render_succeeded", result.returncode == 0 and not result.stderr)
        arguments = ["plan", "-input=false", "-lock=false", f"-var=admin_profile={ADMIN}", *extra, f"-out={label}.tfplan"]
        step, result = evidence.run(label, [*terraform, *arguments], workspace, environment)
        evidence.check(step, "plan_succeeded", result.returncode == 0)
        return stack / f"{label}.tfplan"

    def check(label: str, workspace: Path, saved: Path) -> tuple[dict[str, Any], Any]:
        command = [*renderer, "--stack", "iam", "--admin-profile", ADMIN, "--check", "--check-plan", str(saved)]
        return evidence.run(label, command, workspace, environment)

    def refused(result: Any, *planted: str) -> bool:
        output = result.stdout + result.stderr
        return bool(
            result.returncode == 2 and "IAM preparation inputs" in result.stderr and not result.stdout and not any(value in output for value in planted)
        )

    workspace, stack, terraform = stack_for("prep_plan", PREPARATION_VARIABLE_FILES)
    prepared = prepared_document()
    collections = mapped_collections()
    bucket = FIXTURE["S3_BUCKET"]
    changes: dict[str, dict[str, Any]] = {
        "reverted_to_defaults": default_document(),
        "bronze_writer_prepared": {**prepared, "bronze_writer_prepared": False},
        "job_writer_e2e_prepared": {**prepared, "job_writer_e2e_prepared": False},
        "job_endpoints_enabled": {**prepared, "job_endpoints_enabled": True},
        "training_prepared": {**prepared, "training_prepared": True},
        "bronze_qualification_collection": {**prepared, "bronze_qualification_collection": collections[1]},
        "bronze_live_locations": {**prepared, "bronze_live_locations": False},
        "monitoring_enabled": {**prepared, "monitoring_enabled": True},
        "athena_mirror_prepared": {**prepared, "athena_mirror_prepared": True},
        "athena_owner_user": {**prepared, "athena_owner_user": "example_owner"},
        "alerts_topic_arn": {**prepared, "alerts_topic_arn": "arn:aws:sns:eu-west-1:111111111111:example_project_alerts_dev"},
    }
    saved_prepared = plan("prep_plan_prepared", workspace, stack, terraform, prepared)
    step, result = check("prep_plan_prepared_accepted", workspace, saved_prepared)
    evidence.check(step, "matching_prepared_plan_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
    for name, document in changes.items():
        write_preparation(workspace, document)
        step, result = check(f"prep_plan_changed_{name}", workspace, saved_prepared)
        evidence.check(step, "changed_file_refused", refused(result, collections[1], bucket))
    saved_defaults = plan("prep_plan_defaults", workspace, stack, terraform, default_document())
    write_preparation(workspace, prepared)
    step, result = check("prep_plan_defaults_then_prepared", workspace, saved_defaults)
    evidence.check(step, "prepared_file_after_default_plan_refused", refused(result, collections[0], bucket))
    write_preparation(workspace, default_document())
    step, result = check("prep_plan_defaults_accepted", workspace, saved_defaults)
    evidence.check(step, "default_plan_with_default_file_accepted", result.returncode == 0)
    saved_override = plan("prep_plan_override", workspace, stack, terraform, default_document(), "-var=bronze_writer_prepared=true")
    step, result = check("prep_plan_command_line_override", workspace, saved_override)
    evidence.check(step, "command_line_override_refused", refused(result))
    lean, lean_stack, lean_terraform = stack_for("prep_plan_lean", ("variables.tf", "github_oidc_variables.tf"))
    saved_lean = plan("prep_plan_lean_plan", lean, lean_stack, lean_terraform, default_document())
    step, result = check("prep_plan_without_variables", lean, saved_lean)
    evidence.check(step, "plan_without_the_inputs_refused", refused(result))

    def matrix(prefix: str, renderer_bytes: bytes) -> bool:
        """Run every plan case against the given renderer; True only when every case gives its expected answer."""
        outcomes: list[bool] = []
        write_preparation(workspace, prepared)
        # Render the matching output with the real renderer first, so only the saved-plan comparison is under test.
        (workspace / RENDERER_PATH).write_bytes(sources[RENDERER_PATH])
        step, result = evidence.run(f"{prefix}_render", [*renderer, "--stack", "iam"], workspace)
        evidence.check(step, "render_succeeded", result.returncode == 0)
        for folder in (workspace, lean):
            (folder / RENDERER_PATH).write_bytes(renderer_bytes)
        outcomes.append(check(f"{prefix}_accept", workspace, saved_prepared)[1].returncode == 0)
        for name, document in changes.items():
            write_preparation(workspace, document)
            outcomes.append(refused(check(f"{prefix}_changed_{name}", workspace, saved_prepared)[1]))
        write_preparation(workspace, prepared)
        outcomes.append(refused(check(f"{prefix}_defaults_then_prepared", workspace, saved_defaults)[1]))
        write_preparation(workspace, default_document())
        outcomes.append(refused(check(f"{prefix}_override", workspace, saved_override)[1]))
        outcomes.append(refused(check(f"{prefix}_without_variables", lean, saved_lean)[1]))
        return all(outcomes)

    original = sources[RENDERER_PATH]
    step = evidence.report["steps"][-1]
    evidence.check(step, "unplanted_renderer_passes_every_plan_case", matrix("prep_plan_matrix", original))
    return matrix


def check_saved_plans(evidence: Evidence, sources: dict[str, bytes], renderer: list[str], shell_renderer: list[str]) -> None:
    """Plan the real IAM variables with the real terraform command, then check which saved plans the renderer accepts."""
    workspace = copied_workspace(evidence.temporary, "saved_plan", sources, FIXTURE)
    stack = workspace / "infra" / "iam"
    copy_variable_files(evidence, stack, PREPARATION_VARIABLE_FILES)
    step, result = evidence.run("render_for_saved_plan", shell_renderer, workspace)
    evidence.check(step, "render_succeeded", result.returncode == 0 and not result.stderr)
    terraform_environment = {"CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1"}
    terraform = ["terraform", f"-chdir={stack}"]
    plan_arguments = ["plan", "-input=false", "-lock=false", f"-var=admin_profile={ADMIN}", "-var=example_extra_input=example_value"]
    check_plan = [*renderer, "--stack", "iam", "--admin-profile", ADMIN, "--check"]
    step, result = evidence.run("terraform_init", [*terraform, "init", "-input=false", "-backend=false"], workspace, terraform_environment)
    evidence.check(step, "init_succeeded", result.returncode == 0)
    step, result = evidence.run("plan_with_defaults", [*terraform, *plan_arguments[:-1], "-out=defaults.tfplan"], workspace, terraform_environment)
    evidence.check(step, "plan_succeeded", result.returncode == 0)
    step, result = evidence.run(
        "accept_saved_plan_with_defaults", [*check_plan, "--check-plan", str(stack / "defaults.tfplan")], workspace, terraform_environment
    )
    evidence.check(step, "committed_defaults_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
    check_committed_default_plans(evidence, workspace, renderer)
    override = "example-overridden-name"
    evidence.redactions[override] = "<REDACTED_OVERRIDE>"
    (stack / "override.auto.tfvars.json").write_text(json.dumps({"bls_secret_name": override}), encoding="utf-8")
    step, result = evidence.run("plan_with_file_override", [*terraform, *plan_arguments[:-1], "-out=file_override.tfplan"], workspace, terraform_environment)
    evidence.check(step, "plan_succeeded", result.returncode == 0)
    step, result = evidence.run("reject_file_override", [*check_plan, "--check-plan", str(stack / "file_override.tfplan")], workspace, terraform_environment)
    evidence.check(step, "override_rejected", result.returncode == 2 and "bls_secret_name" in result.stderr and not result.stdout)
    evidence.check(step, "value_not_echoed", override not in result.stdout + result.stderr)
    (stack / "override.auto.tfvars.json").unlink()
    step, result = evidence.run(
        "plan_with_command_line_override",
        [*terraform, *plan_arguments[:-1], f"-var=hud_secret_name={override}", "-out=line_override.tfplan"],
        workspace,
        terraform_environment,
    )
    evidence.check(step, "plan_succeeded", result.returncode == 0)
    step, result = evidence.run(
        "reject_command_line_override", [*check_plan, "--check-plan", str(stack / "line_override.tfplan")], workspace, terraform_environment
    )
    evidence.check(step, "override_rejected", result.returncode == 2 and "hud_secret_name" in result.stderr and not result.stdout)
    evidence.check(step, "value_not_echoed", override not in result.stdout + result.stderr)
    for label, value in {"empty": "", "wildcard": "example*", "question": "example?"}.items():
        step, result = evidence.run(
            f"reject_terraform_{label}_name", [*terraform, *plan_arguments[:-1], f"-var=jev_secret_name={value}"], workspace, terraform_environment
        )
        evidence.check(step, "variable_rule_rejected", result.returncode != 0 and "var.jev_secret_name" in result.stderr)
    # A parameter name must be a slash path of letters, digits and underscores, so the dashed override above would fail the variable's own rule.
    managed_override = "/example_overridden/name"
    evidence.redactions[managed_override] = "<REDACTED_MANAGED_OVERRIDE>"
    step, result = evidence.run(
        "plan_with_managed_secret_override",
        [*terraform, *plan_arguments[:-1], f"-var=airflow_jwt_secret_name={managed_override}", "-out=managed_override.tfplan"],
        workspace,
        terraform_environment,
    )
    evidence.check(step, "plan_succeeded", result.returncode == 0)
    step, result = evidence.run(
        "reject_managed_secret_override", [*check_plan, "--check-plan", str(stack / "managed_override.tfplan")], workspace, terraform_environment
    )
    evidence.check(step, "override_rejected", result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr and not result.stdout)
    evidence.check(step, "value_not_echoed", managed_override not in result.stdout + result.stderr)
    (stack / "extra.tf").write_text('variable "example_extra_input" {\n  type = string\n}\n', encoding="utf-8")
    step, result = evidence.run("plan_with_extra_input", [*terraform, *plan_arguments, "-out=extra.tfplan"], workspace, terraform_environment)
    evidence.check(step, "plan_succeeded", result.returncode == 0)
    step, result = evidence.run(
        "reject_extra_input_without_default", [*check_plan, "--check-plan", str(stack / "extra.tfplan")], workspace, terraform_environment
    )
    evidence.check(step, "extra_input_rejected", result.returncode == 2 and "example_extra_input" in result.stderr and not result.stdout)
    evidence.check(step, "value_not_echoed", "example_value" not in result.stdout + result.stderr)


def check_committed_default_plans(evidence: Evidence, workspace: Path, renderer: list[str]) -> None:
    """Plan both OIDC fixture defaults through the wrapper and reject contrary saved plans using real providerless Terraform."""
    name = "github_oidc_enabled"
    stack = workspace / "infra/iam"
    variable_file = stack / "github_oidc_variables.tf"
    original = variable_file.read_text(encoding="utf-8")
    default_value = re.search(r'^variable "github_oidc_enabled" \{[^}]*?^\s*default\s*=\s*(false|true)\s*$', original, re.M)
    if default_value is None:
        raise CheckFailed("The committed OIDC variable must declare a boolean default before the fixture changes it")
    start, end = default_value.span(1)
    tools = workspace / "oidc_tools"
    tools.mkdir()
    for tool in ("terraform", "dirname", "git", "gh"):
        (tools / tool).symlink_to(Path(evidence.environment["PATH"]) / tool)
    identity_called = workspace / "oidc_identity_called"
    identity_arguments = ["sts", "get-caller-identity", "--profile", PROFILE, "--region", FIXTURE["AWS_REGION"], "--output", "json", "--no-cli-pager"]
    identity = {"Account": FIXTURE["AWS_ACCOUNT_ID"], "Arn": f"arn:aws:iam::{FIXTURE['AWS_ACCOUNT_ID']}:user/{PROFILE}"}
    (tools / "aws").write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
        f"if sys.argv[1:] != {identity_arguments!r}: sys.exit('Unexpected synthetic identity command')\n"
        f"Path({str(identity_called)!r}).write_text('verified')\n"
        f"sys.stdout.write({json.dumps(identity)!r})\n",
        encoding="utf-8",
    )
    (tools / "aws").chmod(0o700)
    environment = {"CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1", "PATH": str(tools)}
    terraform = ["terraform", f"-chdir={stack}"]
    wrapper = ["/bin/bash", "scripts/infrastructure/terraform.sh", "--iam", "--admin-profile", ADMIN]
    check_plan = [*renderer, "--stack", "iam", "--admin-profile", ADMIN, "--check"]
    try:
        for default in (False, True):
            label = f"oidc_committed_default_{str(default).lower()}"
            variable_file.write_text(original[:start] + str(default).lower() + original[end:], encoding="utf-8")
            identity_called.unlink(missing_ok=True)
            saved = stack / f"{label}.tfplan"
            step, result = evidence.run(label + "_wrapper_plan", [*wrapper, "plan", f"-out={saved.name}"], workspace, environment)
            evidence.check(step, "providerless_wrapper_plan_succeeded", result.returncode == 0 and saved.is_file())
            evidence.check(step, "synthetic_project_identity_checked", identity_called.is_file() and identity_called.read_text() == "verified")
            for output in ("deployment.auto.tfvars.json", "preparation.auto.tfvars.json"):
                evidence.check(step, f"{output}_omits_activation_flag", name not in json.loads((stack / output).read_text()))
            step, result = evidence.run(label + "_show", [*terraform, "show", "-json", str(saved)], workspace, environment)
            evidence.check(step, "saved_plan_inspected", result.returncode == 0)
            document = json.loads(result.stdout)
            evidence.check(step, "saved_value_matches_fixture_default", document["variables"][name]["value"] is default)
            evidence.check(step, "declared_default_matches_fixture", document["configuration"]["root_module"]["variables"][name]["default"] is default)
            step, result = evidence.run(label + "_accept", [*check_plan, "--check-plan", str(saved)], workspace, environment)
            evidence.check(step, "committed_default_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
            overridden = stack / f"{label}_override.tfplan"
            step, result = evidence.run(
                label + "_override_plan",
                [
                    *terraform,
                    "plan",
                    "-input=false",
                    "-lock=false",
                    f"-var=admin_profile={ADMIN}",
                    f"-var={name}={str(not default).lower()}",
                    f"-out={overridden.name}",
                ],
                workspace,
                environment,
            )
            evidence.check(step, "contrary_plan_succeeded", result.returncode == 0 and overridden.is_file())
            message = f"Saved plan input {name} is not its committed default"
            for entry, command in (
                ("renderer", [*check_plan, "--check-plan", str(overridden)]),
                ("wrapper", [*wrapper, "apply", str(overridden)]),
            ):
                step, result = evidence.run(label + f"_{entry}_reject", command, workspace, environment)
                evidence.check(step, "override_refused_by_saved_plan_guard", result.returncode == 2 and message in result.stderr and not result.stdout)
        # The project profile is the project's administrator: the iam stack plans and applies as the project profile without an
        # administrator, and a saved plan made for one profile is refused on the path of the other.
        project_wrapper = ["/bin/bash", "scripts/infrastructure/terraform.sh", "--iam"]
        project_check = [*renderer, "--stack", "iam", "--check"]
        project_plan = stack / "project_profile.tfplan"
        identity_called.unlink(missing_ok=True)
        step, result = evidence.run("project_profile_wrapper_plan", [*project_wrapper, "plan", f"-out={project_plan.name}"], workspace, environment)
        evidence.check(step, "wrapper_plan_without_an_administrator_succeeded", result.returncode == 0 and project_plan.is_file())
        evidence.check(step, "synthetic_project_identity_checked", identity_called.is_file() and identity_called.read_text() == "verified")
        evidence.check(step, "rendered_inputs_name_no_administrator", "admin_profile" not in json.loads((stack / "deployment.auto.tfvars.json").read_text()))
        step, result = evidence.run("project_profile_show", [*terraform, "show", "-json", str(project_plan)], workspace, environment)
        document = json.loads(result.stdout)
        evidence.check(step, "saved_plan_runs_as_the_project_profile", result.returncode == 0 and document["variables"]["admin_profile"]["value"] == "")
        evidence.check(step, "saved_plan_names_the_project_profile", document["variables"]["aws_profile"]["value"] == PROFILE)
        step, result = evidence.run("project_profile_accept", [*project_check, "--check-plan", str(project_plan)], workspace, environment)
        evidence.check(step, "project_profile_plan_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
        administrator_plan = stack / "administrator.tfplan"
        step, result = evidence.run(
            "administrator_plan",
            [*terraform, "plan", "-input=false", "-lock=false", f"-var=admin_profile={ADMIN}", f"-out={administrator_plan.name}"],
            workspace,
            environment,
        )
        evidence.check(step, "administrator_plan_succeeded", result.returncode == 0 and administrator_plan.is_file())
        step, result = evidence.run(
            "project_profile_refuses_an_administrator_plan", [*project_wrapper, "apply", str(administrator_plan)], workspace, environment
        )
        evidence.check(
            step,
            "administrator_plan_refused_on_the_project_profile_path",
            result.returncode == 2 and "Saved plan input admin_profile is not its committed default" in result.stderr and not result.stdout,
        )
        step, result = evidence.run(
            "project_profile_named_as_the_administrator", [*project_wrapper, "--admin-profile", PROFILE, "plan"], workspace, environment
        )
        evidence.check(
            step,
            "project_profile_refused_as_an_administrator",
            result.returncode == 2 and "require an explicitly selected administrator profile" in result.stderr and not result.stdout,
        )
        step, result = evidence.run("administrator_refuses_a_project_profile_plan", [*wrapper, "apply", str(project_plan)], workspace, environment)
        evidence.check(
            step,
            "project_profile_plan_refused_on_the_administrator_path",
            result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr and not result.stdout,
        )
    finally:
        variable_file.write_text(original, encoding="utf-8")
    evidence.check(step, "fixture_default_restored", variable_file.read_text(encoding="utf-8") == original)


def platform_plan(values: dict[str, Any], defaults: dict[str, Any] | None = None, **changes: Any) -> dict[str, Any]:
    """Build a synthetic saved-plan document with the selected stack's declared variables and committed defaults."""
    declared: dict[str, dict[str, Any]] = {name: {} for name in values}
    defaults = {"data_volume_gb": 60, "snapshot_retain_count": 7} if defaults is None else defaults
    declared |= {name: {"default": value} for name, value in defaults.items()}
    variables = {name: {"value": value} for name, value in values.items()}
    variables |= {name: {"value": value} for name, value in defaults.items()}
    plan = {"complete": True, "errored": False, "variables": variables, "configuration": {"root_module": {"variables": declared}}}
    for key, value in changes.items():
        if key == "variables":
            plan["variables"] = {**variables, **value}
        else:
            plan[key] = value
    return plan


def iam_attachment_violations(names: set[str]) -> set[str]:
    """Find attachment types that can change a user or group policy or membership."""
    return {
        name
        for name in names
        if name != "aws_iam_role_policy_attachment" and re.search(r"(user|group)_?(policy|membership|attachment)|policy_attachment", name)
    }


def run_platform_cases(evidence: Evidence, sources: dict[str, bytes]) -> None:
    """Render platform inputs, reject stale ones and check saved platform plans through a stand-in terraform."""
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_platform_config"]
    workspace = copied_workspace(evidence.temporary, "platform", sources, FIXTURE)
    expected = {
        "aws_profile": PROFILE,
        "aws_region": FIXTURE["AWS_REGION"],
        "environment": "dev",
        "expected_account_id": FIXTURE["AWS_ACCOUNT_ID"],
        "project_name": FIXTURE["PROJECT_NAME"],
    }
    step, result = evidence.run("render_platform", renderer, workspace)
    evidence.check(step, "render_succeeded", result.returncode == 0 and "Rendered private platform inputs" in result.stdout)
    path = workspace / PLATFORM_OUTPUT
    evidence.check(step, "exact_platform_inputs", path.is_file() and json.loads(path.read_bytes()) == expected)
    evidence.check(step, "owner_only_permissions", stat.S_IMODE(path.stat().st_mode) == 0o600)
    evidence.check(step, "only_platform_output", not (workspace / OUTPUT_NAMES[0]).exists() and not (workspace / OUTPUT_NAMES[1]).exists())
    step, result = evidence.run("check_platform", [*renderer, "--check"], workspace)
    evidence.check(step, "matching_inputs_accepted", result.returncode == 0 and "Verified .env-derived platform inputs" in result.stdout)
    write_environment(workspace, {**FIXTURE, "AWS_REGION": "us-east-2"})
    before = sha256(path.read_bytes())
    step, result = evidence.run("reject_stale_platform", [*renderer, "--check"], workspace)
    evidence.check(step, "stale_inputs_rejected", result.returncode == 2 and "Generated configuration is stale" in result.stderr)
    evidence.check(step, "output_unchanged", sha256(path.read_bytes()) == before)
    write_environment(workspace, FIXTURE)

    # The stand-in prints the synthetic plan document passed as the saved-plan path; the real CLI is never run. It sits in a folder of its own
    # that only these runs put on the PATH, because the IAM saved-plan cases need the real terraform in the shared tools folder.
    stand_in = evidence.temporary / "platform_tools"
    stand_in.mkdir(exist_ok=True)
    (stand_in / "terraform").write_text(f"#!{sys.executable}\n" + PLATFORM_TERRAFORM, encoding="utf-8")
    (stand_in / "terraform").chmod(0o700)
    (stand_in / "dirname").symlink_to("/usr/bin/dirname")
    (stand_in / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
    write_gh(stand_in)
    required_plan = platform_plan(expected)
    required_plan["configuration"]["root_module"]["variables"]["example_required"] = {}
    required_plan["variables"]["example_required"] = {"value": DISCLOSURE_SENTINEL}
    cases = {
        "reject_platform_required_variable": (
            required_plan,
            2,
            "A platform variable without a default is not rendered from .env; create and review a fresh plan.",
        ),
        "accept_matching_platform_plan": (platform_plan(expected), 0, "Rendered private platform inputs"),
        "reject_changed_default": (
            platform_plan(expected, variables={"data_volume_gb": {"value": 200}}),
            2,
            "differ from .env or the committed defaults",
        ),
        "reject_changed_env_input": (
            platform_plan(expected, variables={"aws_region": {"value": "us-east-2"}}),
            2,
            "differ from .env or the committed defaults",
        ),
        "reject_undeclared_variable": (platform_plan(expected, variables={"example_extra": {"value": "x"}}), 2, "declared variables"),
        "reject_incomplete_plan": (platform_plan(expected, complete=False), 2, "Only a complete, successful saved plan"),
    }
    for name, (plan, returncode, message) in cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(plan), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
        inherited = {name: value for name, value in evidence.environment.items() if name.startswith("AWS_")}
        evidence.check(step, "platform_inspection_environment_unchanged", json.loads((stand_in / "environment.json").read_bytes()) == inherited)
    step, result = evidence.run(
        "reject_unreadable_platform_plan", [*renderer, "--check-plan", str(workspace / "absent.tfplan")], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "original_inspection_error", result.returncode == 2 and "The saved plan could not be inspected; no apply was run." in result.stderr)
    path.unlink()
    step, result = evidence.run(
        "wrapper_platform_validate_renders", ["/bin/bash", "scripts/infrastructure/terraform.sh", "--platform", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "platform_inputs_rendered", path.is_file() and json.loads(path.read_bytes()) == expected)
    calls = json.loads((stand_in / "validate_calls.json").read_bytes())
    evidence.check(step, "one_platform_validate_call", result.returncode == 0 and calls == [[f"-chdir={(workspace / 'infra/platform').resolve()}", "validate"]])
    iam_path = workspace / OUTPUT_NAMES[1]
    iam_path.unlink(missing_ok=True)
    before_calls = calls
    step, result = evidence.run(
        "wrapper_iam_validate_renders",
        ["/bin/bash", "scripts/infrastructure/terraform.sh", "--iam", "--admin-profile", ADMIN, "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    wanted = {**expected, **iam_names(), "data_bucket_name": FIXTURE["S3_BUCKET"], "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"]}
    evidence.check(step, "iam_inputs_rendered", iam_path.is_file() and json.loads(iam_path.read_bytes()) == wanted)
    calls = json.loads((stand_in / "validate_calls.json").read_bytes())
    evidence.check(
        step, "one_iam_validate_call", result.returncode == 0 and calls == [*before_calls, [f"-chdir={(workspace / 'infra/iam').resolve()}", "validate"]]
    )

    # Everything a launch or the cost budget is built from (the network, the launch template, the host group, the budget and every
    # role) belongs to the IAM stack, which the project profile applies as the project's administrator. The platform stack may
    # declare only the types listed above, and the IAM stack must declare the moved resources.
    declared = re.compile(r'^resource\s+"(aws_[a-z0-9_]+)"\s+"([a-z_]+)"', re.MULTILINE)

    def resource_types(stack: str) -> set[str]:
        return {match[1] for path in (REPO_ROOT / "infra" / stack).glob("*.tf") for match in declared.finditer(path.read_text(encoding="utf-8"))}

    for kind, refused in (
        ("aws_iam_role_policy_attachment", False),
        ("aws_iam_policy_attachment", True),
        ("aws_iam_user_policy_attachment", True),
        ("aws_iam_group_policy_attachment", True),
        ("aws_iam_user_policy", True),
        ("aws_iam_group_policy", True),
        ("aws_iam_group_membership", True),
        ("aws_iam_user_group_membership", True),
        ("aws_iam_role_policy_attachments_exclusive", True),
    ):
        evidence.check(evidence.report["steps"][-1], f"iam_attachment_scope_{kind}", bool(iam_attachment_violations({kind})) == refused)

    platform_types, iam_types = resource_types("platform"), resource_types("iam")
    step = evidence.report["steps"][-1]
    evidence.check(step, "platform_stack_declares_only_what_the_project_profile_may_create", platform_types <= PLATFORM_RESOURCE_TYPES)
    evidence.check(step, "platform_stack_owns_no_template_network_group_budget_or_role", not platform_types & OWNER_RESOURCE_TYPES)
    evidence.check(step, "iam_stack_declares_the_moved_resources", iam_types >= OWNER_RESOURCE_TYPES)
    evidence.check(step, "iam_stack_has_no_budget_action_so_nothing_stops_spending", "aws_budgets_budget_action" not in iam_types)
    evidence.check(step, "iam_stack_declares_nothing_the_project_profile_owns", iam_types & PLATFORM_RESOURCE_TYPES <= {"aws_sns_topic"})
    evidence.check(
        step,
        "iam_stack_attaches_nothing_to_users_or_groups",
        not iam_attachment_violations(iam_types),
    )


def services_environment_inputs() -> dict[str, Any]:
    """The services inputs the renderer builds from the fixture .env for the synthetic project: its task roles, its buckets, the model API addresses and its
    Parameter Store names."""
    account, project, bucket = FIXTURE["AWS_ACCOUNT_ID"], FIXTURE["PROJECT_NAME"], FIXTURE["S3_BUCKET"]
    roles = {
        "airflow_launch_task_role_arn": "airflow_launch_task",
        "code_fetch_task_role_arn": "host_code_fetch_task",
        "mlflow_task_role_arn": "mlflow_task",
        "model_api_task_role_arn": "model_api_task",
        "openmetadata_task_role_arn": "openmetadata_host_task",
        "serving_execution_role_arn": "serving_execution",
        "streamlit_task_role_arn": "streamlit_task",
    }
    return {
        "glue_name_format": f"{FIXTURE['PROJECT_NAME']}_%s_{FIXTURE['ENVIRONMENT']}",
        **{name: f"arn:aws:iam::{account}:role/{project}_{role}_dev" for name, role in roles.items()},
        **dict.fromkeys(("airflow_launch_bucket_name", "code_bucket_name", "mlflow_artifact_bucket"), bucket),
        "model_api_manifest_uri": f"s3://{bucket}/serving/deployments",
        "model_api_registry_uri": f"s3://{bucket}/lakehouse/feast/registry.pb",
        **project_parameter_values(INFRA / "services", project),
    }


def run_services_cases(evidence: Evidence, sources: dict[str, bytes], bash: str, bucket: StateBucket) -> None:
    """Exercise services rendering and the actual wrapper with synthetic platform outputs and command stand-ins. ``bucket`` holds the record of the data key
    cutover, which an apply that carries the data key reads."""
    workspace = copied_workspace(evidence.temporary, "services", sources, FIXTURE).resolve()
    add_repository_files(workspace)
    # The launch hold steps that terraform.sh runs around a services apply: a stand-in that records them and makes no AWS call
    # (scripts/infrastructure/run_services_apply_e2e.py checks the real steps).
    (workspace / "scripts/infrastructure/services_apply.py").write_text(
        "import json, sys\nfrom pathlib import Path\n"
        "with Path('services_apply_calls.jsonl').open('a') as calls:\n    calls.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "failed = Path(sys.argv[1] + '_fails').is_file()\n"
        "if sys.argv[1] == 'lock' and not failed:\n    print('standin-host:1:20261110T220000Z:0123abcd')\n"
        "sys.exit(1 if failed else 0)\n",
        encoding="utf-8",
    )
    tools = workspace / "tools"
    tools.mkdir()
    for name, body in {"terraform": SERVICES_TERRAFORM, "aws": SERVICES_AWS}.items():
        (tools / name).write_text(f"#!{sys.executable}\n" + body, encoding="utf-8")
        (tools / name).chmod(0o700)
    (tools / "dirname").symlink_to("/usr/bin/dirname")
    (tools / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
    write_gh(tools)
    credentials, config = workspace / "aws_credentials", workspace / "aws_config"
    credentials.write_text(f"[{PROFILE}]\naws_access_key_id=AKIAPROJECTSTANDIN\naws_secret_access_key=stand-in\n", encoding="utf-8")
    config.write_text(f"[profile {PROFILE}]\nregion={FIXTURE['AWS_REGION']}\n", encoding="utf-8")
    environment = {
        "PATH": str(tools),
        "AWS_ACCESS_KEY_ID": DISCLOSURE_SENTINEL,
        "AWS_SECRET_ACCESS_KEY": DISCLOSURE_SENTINEL,
        "AWS_SHARED_CREDENTIALS_FILE": str(credentials),
        "AWS_CONFIG_FILE": str(config),
        "AWS_ENDPOINT_URL_S3": bucket.endpoint,
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    outputs = {name: {"value": value} for name, value in SERVICES_FOUNDATION.items()}
    outputs["aws_region"] = {"value": "us-east-2"}
    call_path = workspace / "terraform_calls.jsonl"
    output_path = workspace / "platform_outputs.json"
    output_path.write_text(json.dumps(outputs), encoding="utf-8")
    expected = {
        "aws_profile": PROFILE,
        "aws_region": "eu-west-1",
        "environment": "dev",
        "expected_account_id": "111111111111",
        "project_name": "example_project",
        "data_key_arn": "arn:aws:kms:eu-west-1:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
        **SERVICES_FOUNDATION,
        **services_environment_inputs(),
    }
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_platform_config", "--stack", "services"]
    wrapper = [bash, "scripts/infrastructure/terraform.sh", "--services"]
    path = workspace / SERVICES_OUTPUT
    step, result = evidence.run("render_services", renderer, workspace, environment)
    evidence.check(step, "render_succeeded", result.returncode == 0 and "Rendered private services inputs" in result.stdout)
    evidence.check(step, "exact_services_inputs_from_env_and_platform", path.is_file() and json.loads(path.read_bytes()) == expected)
    evidence.check(step, "owner_only_permissions", stat.S_IMODE(path.stat().st_mode) == 0o600)
    evidence.check(step, "only_services_output", not any((workspace / name).exists() for name in (*OUTPUT_NAMES, PLATFORM_OUTPUT)))
    evidence.check(step, "values_not_printed", all(value not in result.stdout + result.stderr for value in string_values(expected)))
    original = sha256(path.read_bytes())
    step, result = evidence.run("rerender_services", renderer, workspace, environment)
    evidence.check(step, "stable_bytes", result.returncode == 0 and sha256(path.read_bytes()) == original)
    step, result = evidence.run("check_services", [*renderer, "--check"], workspace, environment)
    evidence.check(step, "matching_inputs_accepted", result.returncode == 0)
    output_path.write_text(json.dumps({**outputs, "cluster_name": {"value": "example_changed_cluster"}}), encoding="utf-8")
    step, result = evidence.run("reject_stale_services", [*renderer, "--check"], workspace, environment)
    evidence.check(step, "stale_inputs_rejected", result.returncode == 2 and "Generated configuration is stale" in result.stderr)
    evidence.check(step, "output_unchanged", sha256(path.read_bytes()) == original)
    for missing in SERVICES_FOUNDATION:
        output_path.write_text(json.dumps({name: item for name, item in outputs.items() if name != missing}), encoding="utf-8")
        step, result = evidence.run(f"reject_missing_services_{missing}", renderer, workspace, environment)
        evidence.check(step, "missing_output_named", result.returncode == 2 and f"Missing platform output: {missing}" in result.stderr)
        evidence.check(step, "output_unchanged", sha256(path.read_bytes()) == original)
    for name, broken in {"null": {"value": None}, "no_value": {}, "wrong_shape": DISCLOSURE_SENTINEL}.items():
        output_path.write_text(json.dumps({**outputs, "cluster_name": broken}), encoding="utf-8")
        step, result = evidence.run(f"reject_invalid_services_output_{name}", renderer, workspace, environment)
        evidence.check(step, "missing_output_named", result.returncode == 2 and "Missing platform output: cluster_name" in result.stderr)
    output_path.write_text(json.dumps(outputs), encoding="utf-8")
    error_marker = workspace / "output_error"
    error_marker.touch()
    step, result = evidence.run("reject_failed_services_output", renderer, workspace, environment)
    evidence.check(step, "read_failed_without_values", result.returncode == 2 and "platform outputs could not be read" in result.stderr)
    for name, missing_env in (("validate_services_without_platform", False), ("validate_services_without_env", True)):
        if missing_env:
            (workspace / ".env").rename(workspace / "unused.env")
        before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(name, [*wrapper, "validate"], workspace, environment)
        calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()][before_calls:]
        evidence.check(step, "validation_ignores_render_inputs", result.returncode == 0 and [call["arguments"][1] for call in calls] == ["validate"])
        evidence.check(step, "services_validation_directory", calls[-1]["arguments"] == [f"-chdir={workspace / 'infra/services'}", "validate"])
        evidence.check(step, "generated_inputs_unchanged", sha256(path.read_bytes()) == original)
        if missing_env:
            (workspace / "unused.env").rename(workspace / ".env")
    error_marker.unlink()
    for name, foundation_value in SERVICES_FOUNDATION.items():
        bad_values = (
            {"type": DISCLOSURE_SENTINEL, "member": {"component": 7}}
            if isinstance(foundation_value, dict)
            else {"type": {"bad": DISCLOSURE_SENTINEL}, "empty": ""}
        )
        for kind, bad in bad_values.items():
            output_path.write_text(json.dumps({**outputs, name: {"value": bad}}), encoding="utf-8")
            step, result = evidence.run(f"reject_services_output_{kind}_{name}", renderer, workspace, environment)
            evidence.check(step, "output_type_named", result.returncode == 2 and f"Invalid platform output type: {name}" in result.stderr)
            evidence.check(step, "output_unchanged", sha256(path.read_bytes()) == original)
    output_path.write_text("[]", encoding="utf-8")
    step, result = evidence.run("reject_nonobject_services_outputs", renderer, workspace, environment)
    evidence.check(step, "object_required", result.returncode == 2 and "Terraform must return a JSON object" in result.stderr)
    output_path.write_text(DISCLOSURE_SENTINEL, encoding="utf-8")
    step, result = evidence.run("reject_malformed_services_output", renderer, workspace, environment)
    evidence.check(step, "invalid_response_rejected", result.returncode == 2 and "platform outputs" in result.stderr)
    output_path.write_text(json.dumps(outputs), encoding="utf-8")
    images = workspace / "infra/services/images.auto.tfvars.json"
    images.write_text(json.dumps({"image_digests": SERVICES_DIGESTS}), encoding="utf-8")
    images_before = sha256(images.read_bytes())
    plan_values = {**expected, "image_digests": SERVICES_DIGESTS}
    plan = platform_plan(plan_values, defaults={"host_memory_mib": 16384})
    plan_path = workspace / "infra/services/reviewed.tfplan"
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    step, result = evidence.run("accept_matching_services_plan", [*renderer, "--check-plan", str(plan_path)], workspace, environment)
    evidence.check(step, "matching_plan_accepted", result.returncode == 0)
    images_content = images.read_bytes()
    for label, contents, message in (
        ("missing", None, "Record pushed image digests"),
        ("malformed", DISCLOSURE_SENTINEL, "Record pushed image digests"),
        ("wrong_shape", "[]", "must contain the image_digests map"),
        ("wrong_map", json.dumps({"image_digests": "invalid"}), "must contain the image_digests map"),
    ):
        if contents is None:
            images.unlink()
        else:
            images.write_text(contents, encoding="utf-8")
        step, result = evidence.run(f"reject_services_images_{label}", [*renderer, "--check-plan", str(plan_path)], workspace, environment)
        evidence.check(step, "image_record_rejected", result.returncode == 2 and message in result.stderr)
        images.write_bytes(images_content)
    for label, contents, message in (
        ("missing", None, "The saved plan could not be inspected"),
        ("malformed", DISCLOSURE_SENTINEL, "Terraform returned invalid JSON"),
        ("nonobject", "[]", "Terraform must return a JSON object"),
    ):
        if contents is None:
            plan_path.unlink()
        else:
            plan_path.write_text(contents, encoding="utf-8")
        step, result = evidence.run(f"reject_services_plan_document_{label}", [*renderer, "--check-plan", str(plan_path)], workspace, environment)
        evidence.check(step, "plan_document_rejected", result.returncode == 2 and message in result.stderr)
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    changed_inputs = {**expected, "image_digests": {"postgres": "sha256:" + "f" * 64}, "host_memory_mib": 32768}
    for name, value in changed_inputs.items():
        changed = "example_plan_override" if isinstance(value, str) else {"example_override": "example_value"} if isinstance(value, dict) else value
        plan_path.write_text(
            json.dumps(platform_plan(plan_values, defaults={"host_memory_mib": 16384}, variables={name: {"value": changed}})), encoding="utf-8"
        )
        before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(f"reject_services_plan_{name}", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
        calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()][before_calls:]
        evidence.check(step, "apply_not_started", not any(call["arguments"][1] == "apply" for call in calls))
        evidence.check(step, "changed_input_refused_before_apply", result.returncode == 2 and "Saved plan inputs differ" in result.stderr)
        evidence.check(step, "output_unchanged", sha256(path.read_bytes()) == original)
        evidence.check(step, "values_not_printed", "example_plan_override" not in result.stdout + result.stderr)
    required_plan = platform_plan(plan_values, defaults={"host_memory_mib": 16384})
    required_plan["configuration"]["root_module"]["variables"]["example_required"] = {}
    required_plan["variables"]["example_required"] = {"value": DISCLOSURE_SENTINEL}
    missing_input = platform_plan(plan_values, defaults={"host_memory_mib": 16384})
    for section in (missing_input["variables"], missing_input["configuration"]["root_module"]["variables"]):
        section.pop("cluster_name")
    for name, broken_plan, message in (
        ("required_variable", required_plan, "A services variable without a default is not rendered from its input sources"),
        ("missing_input", missing_input, "declared variables"),
        ("errored", platform_plan(plan_values, defaults={"host_memory_mib": 16384}, errored=True), "Only a complete, successful saved plan"),
        ("incomplete", platform_plan(plan_values, defaults={"host_memory_mib": 16384}, complete=False), "Only a complete, successful saved plan"),
        (
            "undeclared",
            platform_plan(plan_values, defaults={"host_memory_mib": 16384}, variables={"example_extra": {"value": "example_value"}}),
            "declared variables",
        ),
    ):
        plan_path.write_text(json.dumps(broken_plan), encoding="utf-8")
        step, result = evidence.run(f"reject_services_plan_{name}", [*renderer, "--check-plan", str(plan_path)], workspace, environment)
        evidence.check(step, "invalid_plan_refused", result.returncode == 2 and message in result.stderr)
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    call_path.write_text("", encoding="utf-8")
    step, result = evidence.run("wrapper_services_plan", [*wrapper, "plan", "-out=services.tfplan"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()]
    evidence.check(
        step,
        "services_stack_selected",
        result.returncode == 0 and calls[-1]["arguments"] == [f"-chdir={workspace / 'infra/services'}", "plan", "-input=false", "-out=services.tfplan"],
    )
    evidence.check(step, "identity_verified", (workspace / "identity_called").exists())
    evidence.check(step, "platform_output_uses_project_profile", calls[0]["profile"] == PROFILE and all(not call["static_credentials"] for call in calls))
    evidence.check(step, "values_not_printed", all(value not in result.stdout + result.stderr for value in string_values(expected)))
    (workspace / "identity_called").unlink()
    # The services apply hands every task the data key, so it waits for the cutover stage whose key policy names the roles; the plan above needs no stage.
    for stage in ("key", "roles-named"):
        record_cutover_stage(workspace, stage)
        bucket.objects[CUTOVER_RECORD_KEY] = (workspace / CUTOVER_RECORD).read_bytes()
        before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(f"wrapper_services_apply_at_the_stage_{stage}", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
        calls = [json.loads(line)["arguments"][1] for line in call_path.read_text(encoding="utf-8").splitlines()[before_calls:]]
        if stage == "key":
            refused = result.returncode == 2 and "the recorded stage is key" in result.stderr and "apply" not in calls
            evidence.check(step, "a_writer_apply_before_the_roles_are_named_is_refused", refused)
            evidence.check(step, "no_lock_and_no_hold", not (workspace / "services_apply_calls.jsonl").exists())
            step, result = evidence.run("wrapper_services_plan_at_the_stage_key", [*wrapper, "plan", "-out=services.tfplan"], workspace, environment)
            evidence.check(step, "the_plan_stays_allowed", result.returncode == 0)
        else:
            evidence.check(step, "applied_once_the_roles_are_named", result.returncode == 0 and "apply" in calls)
            (workspace / "services_apply_calls.jsonl").unlink()
    (workspace / "identity_called").unlink()
    step, result = evidence.run("wrapper_services_apply", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()]
    evidence.check(
        step,
        "saved_services_plan_applied",
        result.returncode == 0 and calls[-1]["arguments"] == [f"-chdir={workspace / 'infra/services'}", "apply", "-input=false", "reviewed.tfplan"],
    )
    holds = [json.loads(line) for line in (workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines()]
    evidence.check(step, "lock_then_hold_then_settle_with_the_token", [item[0] for item in holds] == ["lock", "hold", "settle"])
    evidence.check(step, "settle_gets_the_lock_token", holds[-1][-2:] == ["--token", "standin-host:1:20261110T220000Z:0123abcd"])
    evidence.check(step, "launch_hold_names_the_plan", "--reason" in holds[1] and "reviewed.tfplan" in " ".join(holds[1]))
    evidence.check(step, "apply_identity_verified", (workspace / "identity_called").is_file())
    evidence.check(step, "image_record_unchanged", sha256(images.read_bytes()) == images_before)
    # Host job cap change: --keep-launch-hold names the change in the hold and leaves it and the lock set after the apply, so the jobs apply can follow
    # and only finish ends it. --continue-launch-hold answers a failed jobs apply with another services apply under the same lock.
    lock_id = "standin-host:1:20261110T220000Z:0123abcd"
    # The change freezes the reviewed jobs inputs when it starts, so the wrapper takes their path and digest and checks them before the lock.
    jobs_inputs = workspace / "jobs_inputs.json"
    jobs_inputs.write_text(
        json.dumps({"schema_version": 1, "root": "jobs", "variables": {"host_jobs_enabled": True, "host_jobs": ["silver"]}}, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    jobs_digest = sha256(jobs_inputs.read_bytes())
    keep = ["--keep-launch-hold", "--jobs-inputs", str(jobs_inputs), "--jobs-sha256", jobs_digest]
    for label, options, lock_extra in (
        ("keep", keep, []),
        ("continue", ["--continue-launch-hold", lock_id], ["--continue-token", lock_id]),
    ):
        before_holds = len((workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(f"wrapper_services_apply_{label}_hold", [*wrapper, *options, "apply", "reviewed.tfplan"], workspace, environment)
        holds = [json.loads(line) for line in (workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines()][before_holds:]
        evidence.check(step, "lock_hold_then_settle_that_keeps_the_hold", result.returncode == 0 and [item[0] for item in holds] == ["lock", "hold", "settle"])
        evidence.check(step, "lock_continues_only_when_asked", holds[0][-len(lock_extra) :] == lock_extra if lock_extra else "--continue-token" not in holds[0])
        evidence.check(step, "hold_names_the_cap_change", "--migration" in holds[1])
        evidence.check(
            step,
            "hold_freezes_the_jobs_inputs_only_when_the_change_starts",
            holds[1][-4:] == ["--jobs-inputs", str(jobs_inputs), "--jobs-sha256", jobs_digest] if label == "keep" else "--jobs-inputs" not in holds[1],
        )
        evidence.check(step, "settle_gets_the_token_and_keep_hold", holds[-1][-3:] == ["--token", lock_id, "--keep-hold"])
    (workspace / "apply_fails").write_text("stand-in failure", encoding="utf-8")
    step, result = evidence.run("wrapper_services_apply_keep_hold_failed", [*wrapper, *keep, "apply", "reviewed.tfplan"], workspace, environment)
    (workspace / "apply_fails").unlink()
    evidence.check(
        step, "failed_apply_names_finish_not_resolve", result.returncode == 1 and "services_apply finish" in result.stderr and lock_id in result.stderr
    )
    for label, arguments in (
        ("outside_a_services_apply", ["/bin/bash", "scripts/infrastructure/terraform.sh", "--keep-launch-hold", "plan"]),
        ("on_a_services_plan", [*wrapper, "--keep-launch-hold", "plan"]),
        ("both_options", [*wrapper, "--keep-launch-hold", "--continue-launch-hold", lock_id, "apply", "reviewed.tfplan"]),
        ("a_malformed_token", [*wrapper, "--continue-launch-hold", "not a token", "apply", "reviewed.tfplan"]),
        ("keep_without_the_jobs_inputs", [*wrapper, "--keep-launch-hold", "apply", "reviewed.tfplan"]),
        ("jobs_inputs_without_the_change_hold", [*wrapper, "--jobs-inputs", str(jobs_inputs), "--jobs-sha256", jobs_digest, "apply", "reviewed.tfplan"]),
        ("jobs_inputs_without_a_digest", [*wrapper, "--keep-launch-hold", "--jobs-inputs", str(jobs_inputs), "apply", "reviewed.tfplan"]),
        ("a_digest_of_other_bytes", [*wrapper, "--keep-launch-hold", "--jobs-inputs", str(jobs_inputs), "--jobs-sha256", "0" * 64, "apply", "reviewed.tfplan"]),
        (
            "missing_jobs_inputs",
            [*wrapper, "--keep-launch-hold", "--jobs-inputs", str(workspace / "absent.json"), "--jobs-sha256", jobs_digest, "apply", "reviewed.tfplan"],
        ),
    ):
        before_holds = len((workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(f"wrapper_keep_hold_refused_{label}", arguments, workspace, environment)
        evidence.check(
            step,
            "refused_before_any_step",
            result.returncode == 2 and ("launch-hold" in result.stderr or "--jobs-" in result.stderr),
        )
        evidence.check(step, "no_lock_and_no_hold", len((workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines()) == before_holds)
    # Launch hold during services applies: a failed apply keeps the hold, and a hold that cannot be set stops the apply.
    for marker, label in (
        ("apply_fails", "failed_services_apply_keeps_the_hold"),
        ("hold_fails", "unset_hold_stops_the_services_apply"),
        ("lock_fails", "held_apply_lock_stops_the_services_apply"),
    ):
        (workspace / marker).write_text("stand-in failure", encoding="utf-8")
        before_holds = len((workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines())
        before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
        step, result = evidence.run(label, [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
        (workspace / marker).unlink()
        holds = [json.loads(line)[0] for line in (workspace / "services_apply_calls.jsonl").read_text(encoding="utf-8").splitlines()][before_holds:]
        applied = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()][before_calls:]
        applied = [call for call in applied if call["arguments"][1:2] == ["apply"]]
        if marker == "apply_fails":
            evidence.check(step, "lock_hold_apply_and_no_settle", result.returncode == 1 and holds == ["lock", "hold"] and len(applied) == 1)
            evidence.check(step, "resolve_command_names_the_token", "services_apply resolve" in result.stderr and "standin-host:1:" in result.stderr)
            evidence.check(step, "hold_and_lock_stay", "launch hold" in result.stderr and "apply lock" in result.stderr)
        elif marker == "hold_fails":
            evidence.check(step, "no_apply_without_the_hold", result.returncode == 1 and holds == ["lock", "hold"] and not applied)
            # The hold may not be set, so the message must not claim it; the lock alone keeps launches and other applies out.
            evidence.check(
                step,
                "message_true_without_the_hold",
                "launch hold and the apply lock stay set" not in result.stderr and "apply lock stays set" in result.stderr,
            )
        else:
            evidence.check(step, "no_hold_and_no_apply_without_the_lock", result.returncode == 1 and holds == ["lock"] and not applied)
    (workspace / "identity").write_text("example_other_user", encoding="utf-8")
    step, result = evidence.run("reject_services_identity", [*wrapper, "plan"], workspace, environment)
    evidence.check(step, "wrong_identity_refused", result.returncode == 2 and "same-named IAM user" in result.stderr)
    before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
    step, result = evidence.run("reject_services_apply_identity", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()][before_calls:]
    evidence.check(step, "wrong_apply_identity_refused", result.returncode == 2 and "same-named IAM user" in result.stderr)
    evidence.check(step, "apply_not_started", not any(call["arguments"][1] == "apply" for call in calls))


def run_alerts_cases(evidence: Evidence, sources: dict[str, bytes], bash: str) -> None:
    """Exercise alerts rendering and the wrapper: the address comes from .env, the topic from the platform output, no other stack gets the address."""
    workspace = copied_workspace(evidence.temporary, "alerts", sources, {**FIXTURE, "ALERT_EMAIL": ALERTS_ADDRESS}).resolve()
    tools = workspace / "tools"
    tools.mkdir()
    for name, body in {"terraform": ALERTS_TERRAFORM, "aws": SERVICES_AWS}.items():
        (tools / name).write_text(f"#!{sys.executable}\n" + body, encoding="utf-8")
        (tools / name).chmod(0o700)
    (tools / "dirname").symlink_to("/usr/bin/dirname")
    environment = {"PATH": str(tools), "AWS_ACCESS_KEY_ID": DISCLOSURE_SENTINEL, "AWS_SECRET_ACCESS_KEY": DISCLOSURE_SENTINEL}
    call_path = workspace / "terraform_calls.jsonl"
    output_path = workspace / "platform_outputs.json"
    output_path.write_text(json.dumps({"alerts_topic_arn": {"value": ALERTS_TOPIC}}), encoding="utf-8")
    expected = {
        "aws_profile": PROFILE,
        "aws_region": "eu-west-1",
        "environment": "dev",
        "expected_account_id": "111111111111",
        "project_name": "example_project",
        "alerts_topic_arn": ALERTS_TOPIC,
        "alert_email": ALERTS_ADDRESS,
    }
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_platform_config", "--stack", "alerts"]
    wrapper = [bash, "scripts/infrastructure/terraform.sh", "--alerts"]
    path = workspace / ALERTS_OUTPUT
    step, result = evidence.run("render_alerts", renderer, workspace, environment)
    evidence.check(step, "render_succeeded", result.returncode == 0 and "Rendered private alerts inputs" in result.stdout)
    evidence.check(step, "exact_alerts_inputs_from_env_and_platform", path.is_file() and json.loads(path.read_bytes()) == expected)
    evidence.check(step, "owner_only_permissions", stat.S_IMODE(path.stat().st_mode) == 0o600)
    evidence.check(step, "only_alerts_output", not any((workspace / name).exists() for name in (*OUTPUT_NAMES, PLATFORM_OUTPUT, SERVICES_OUTPUT)))
    evidence.check(step, "address_not_printed", ALERTS_ADDRESS not in result.stdout + result.stderr)
    step, result = evidence.run("wrapper_alerts_plan", [*wrapper, "plan", "-out=alerts.tfplan"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()]
    evidence.check(
        step,
        "alerts_root_selected",
        result.returncode == 0 and calls[-1]["arguments"] == [f"-chdir={workspace / 'infra/alerts'}", "plan", "-input=false", "-out=alerts.tfplan"],
    )
    evidence.check(step, "identity_verified", (workspace / "identity_called").exists())
    evidence.check(step, "platform_output_uses_project_profile", calls[0]["profile"] == PROFILE and all(not call["static_credentials"] for call in calls))
    evidence.check(step, "address_not_printed", ALERTS_ADDRESS not in result.stdout + result.stderr)
    plan_path = workspace / "infra/alerts/reviewed.tfplan"
    plan_path.write_text(json.dumps(platform_plan(expected, defaults={})), encoding="utf-8")
    (workspace / "identity_called").unlink()
    step, result = evidence.run("wrapper_alerts_apply", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()]
    evidence.check(
        step,
        "saved_alerts_plan_applied",
        result.returncode == 0 and calls[-1]["arguments"] == [f"-chdir={workspace / 'infra/alerts'}", "apply", "-input=false", "reviewed.tfplan"],
    )
    evidence.check(step, "no_launch_hold_around_an_alerts_apply", not (workspace / "services_apply_calls.jsonl").exists())
    evidence.check(step, "apply_identity_verified", (workspace / "identity_called").is_file())
    original = path.read_bytes()
    plan_path.write_text(json.dumps(platform_plan({**expected, "alert_email": "other@example.org"}, defaults={})), encoding="utf-8")
    step, result = evidence.run("reject_alerts_plan_with_another_address", [*wrapper, "apply", "reviewed.tfplan"], workspace, environment)
    evidence.check(step, "other_address_refused", result.returncode == 2 and "Saved plan inputs differ" in result.stderr)
    evidence.check(
        step, "no_value_disclosure", "other@example.org" not in result.stdout + result.stderr and ALERTS_ADDRESS not in result.stdout + result.stderr
    )
    evidence.check(step, "inputs_unchanged", sha256(path.read_bytes()) == sha256(original))
    before_calls = len(call_path.read_text(encoding="utf-8").splitlines())
    step, result = evidence.run("validate_alerts_without_platform", [*wrapper, "validate"], workspace, environment)
    calls = [json.loads(line) for line in call_path.read_text(encoding="utf-8").splitlines()][before_calls:]
    evidence.check(step, "validation_ignores_render_inputs", result.returncode == 0 and [call["arguments"][1] for call in calls] == ["validate"])
    (workspace / ".env").write_text("\n".join(f"{key}={value}" for key, value in FIXTURE.items()) + "\n", encoding="utf-8")
    step, result = evidence.run("render_alerts_without_address", renderer, workspace, environment)
    unset = json.loads(path.read_bytes())
    evidence.check(step, "unset_address_renders_no_address_input", result.returncode == 0 and set(unset) == set(expected) - {"alert_email"})
    (workspace / ".env").write_text("\n".join(f"{key}={value}" for key, value in {**FIXTURE, "ALERT_EMAIL": ALERTS_ADDRESS}.items()) + "\n", encoding="utf-8")
    step, result = evidence.run("render_platform_with_address", [sys.executable, "-m", "scripts.infrastructure.render_platform_config"], workspace, environment)
    platform_inputs = json.loads((workspace / PLATFORM_OUTPUT).read_bytes())
    evidence.check(
        step,
        "platform_inputs_hold_no_address",
        result.returncode == 0 and ALERTS_ADDRESS not in json.dumps(platform_inputs) and "alert_email" not in platform_inputs,
    )
    output_path.write_text(json.dumps({"alerts_topic_arn": {"value": None}}), encoding="utf-8")
    step, result = evidence.run("reject_missing_alerts_topic", renderer, workspace, environment)
    evidence.check(step, "missing_topic_named", result.returncode == 2 and "Missing platform output: alerts_topic_arn" in result.stderr)
    evidence.check(step, "address_not_printed", ALERTS_ADDRESS not in result.stdout + result.stderr)


def run_storage_retention_cases(evidence: Evidence, sources: dict[str, bytes]) -> None:
    """The MLflow retention rule changes the live lifecycle configuration: only the explicit option renders it, and only a plan made with it passes."""
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_project_config", "--stack", "storage"]
    workspace = copied_workspace(evidence.temporary, "storage_retention", sources, FIXTURE)
    expected = {
        "aws_profile": PROFILE,
        "aws_region": FIXTURE["AWS_REGION"],
        "data_bucket_name": FIXTURE["S3_BUCKET"],
        "environment": "dev",
        "expected_account_id": FIXTURE["AWS_ACCOUNT_ID"],
        "project_name": FIXTURE["PROJECT_NAME"],
        "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
    }
    stand_in = evidence.temporary / "storage_tools"
    stand_in.mkdir(exist_ok=True)
    (stand_in / "terraform").write_text(f"#!{sys.executable}\n" + PLATFORM_TERRAFORM, encoding="utf-8")
    (stand_in / "terraform").chmod(0o700)
    (stand_in / "dirname").symlink_to("/usr/bin/dirname")
    (stand_in / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
    write_gh(stand_in)
    flag = "mlflow_retention_enabled"
    plans = {"default": platform_plan(expected, {flag: False}), "enabled": platform_plan(expected, {flag: False}, variables={flag: {"value": True}})}
    cases = {
        "accept_default_storage_plan": ("default", [], 0, "Rendered private Terraform inputs"),
        "reject_retention_plan_without_the_option": ("enabled", [], 2, f"Saved plan input {flag} is not its committed default"),
        "accept_retention_plan_with_the_option": ("enabled", ["--mlflow-retention"], 0, "Rendered private Terraform inputs"),
        "reject_default_plan_with_the_option": ("default", ["--mlflow-retention"], 2, "Saved plan inputs differ from .env"),
    }
    for name, (plan, options, returncode, message) in cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(plans[plan]), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, *options, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
    output = workspace / OUTPUT_NAMES[0]
    wrapper = ["/bin/bash", "scripts/infrastructure/terraform.sh"]
    step, result = evidence.run("wrapper_storage_validate_default", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "default_inputs_hold_no_retention_flag", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run("wrapper_storage_validate_retention", [*wrapper, "--mlflow-retention", "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "retention_inputs_render_the_flag", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, flag: True})
    step, result = evidence.run("wrapper_storage_validate_default_again", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "the_flag_does_not_persist", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run(
        "wrapper_iam_refuses_the_option", [*wrapper, "--iam", "--mlflow-retention", "--admin-profile", ADMIN, "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "option_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)
    athena = "athena_retention_enabled"
    athena_plans = {"default": plans["default"], "enabled": platform_plan(expected, {athena: False}, variables={athena: {"value": True}})}
    athena_cases = {
        "reject_athena_plan_without_the_option": ("enabled", [], 2, f"Saved plan input {athena} is not its committed default"),
        "accept_athena_plan_with_the_option": ("enabled", ["--athena-retention"], 0, "Rendered private Terraform inputs"),
        "reject_default_plan_with_the_athena_option": ("default", ["--athena-retention"], 2, "Saved plan inputs differ from .env"),
    }
    for name, (plan, options, returncode, message) in athena_cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(athena_plans[plan]), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, *options, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
    step, result = evidence.run("wrapper_storage_validate_athena", [*wrapper, "--athena-retention", "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "athena_inputs_render_the_flag", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, athena: True})
    step, result = evidence.run(
        "wrapper_storage_validate_both", [*wrapper, "--mlflow-retention", "--athena-retention", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "both_options_render_both_flags", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, flag: True, athena: True})
    step, result = evidence.run("wrapper_storage_validate_after_athena", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "the_athena_flag_does_not_persist", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run(
        "wrapper_iam_refuses_the_athena_option",
        [*wrapper, "--iam", "--athena-retention", "--admin-profile", ADMIN, "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "athena_option_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)
    prometheus = "prometheus_history_retention_enabled"
    prometheus_plans = {"default": plans["default"], "enabled": platform_plan(expected, {prometheus: False}, variables={prometheus: {"value": True}})}
    prometheus_cases = {
        "reject_prometheus_plan_without_the_option": ("enabled", [], 2, f"Saved plan input {prometheus} is not its committed default"),
        "accept_prometheus_plan_with_the_option": ("enabled", ["--prometheus-history-retention"], 0, "Rendered private Terraform inputs"),
        "reject_default_plan_with_the_prometheus_option": ("default", ["--prometheus-history-retention"], 2, "Saved plan inputs differ from .env"),
    }
    for name, (plan, options, returncode, message) in prometheus_cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(prometheus_plans[plan]), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, *options, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
    step, result = evidence.run(
        "wrapper_storage_validate_prometheus", [*wrapper, "--prometheus-history-retention", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "prometheus_inputs_render_the_flag", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, prometheus: True})
    step, result = evidence.run("wrapper_storage_validate_after_prometheus", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "the_prometheus_flag_does_not_persist", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run(
        "wrapper_iam_refuses_the_prometheus_option",
        [*wrapper, "--iam", "--prometheus-history-retention", "--admin-profile", ADMIN, "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "prometheus_option_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)
    state = "terraform_state_enabled"
    principals = "terraform_state_admin_principals"
    state_values = {state: True, principals: ["role/example_admin"]}
    state_plans = {
        "default": plans["default"],
        "enabled": platform_plan(expected, {state: False, principals: []}, variables={name: {"value": value} for name, value in state_values.items()}),
    }
    state_cases = {
        "reject_state_plan_without_the_option": ("enabled", [], 2, f"Saved plan input {principals} is not its committed default"),
        "accept_state_plan_with_the_option": ("enabled", ["--state-admin", "role/example_admin"], 0, "Rendered private Terraform inputs"),
        "reject_default_plan_with_the_state_option": ("default", ["--state-admin", "role/example_admin"], 2, "Saved plan inputs differ from .env"),
        "reject_state_option_with_an_account_id": ("enabled", ["--state-admin", "role/admin_111111111111"], 2, "no 12-digit account ID"),
        "reject_state_option_with_a_full_arn": ("enabled", ["--state-admin", "arn:aws:iam::example:role/x"], 2, "role/NAME or user/NAME"),
        "reject_state_option_with_no_value": ("enabled", ["--state-admin", ""], 2, "no empty name"),
        "reject_state_option_with_no_name": ("enabled", ["--state-admin", "role/"], 2, "no empty name"),
        "reject_state_option_with_an_empty_name_after_a_slash": ("enabled", ["--state-admin", "role//"], 2, "no empty name"),
        "reject_state_option_with_an_empty_first_path_part": ("enabled", ["--state-admin", "user//x"], 2, "no empty name"),
        "reject_state_option_with_a_name_that_ends_in_a_slash": ("enabled", ["--state-admin", "role/x/"], 2, "no empty name"),
    }
    for name, (plan, options, returncode, message) in state_cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(state_plans[plan]), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, *options, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
    step, result = evidence.run(
        "wrapper_storage_validate_state", [*wrapper, "--state-admin", "role/example_admin", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(
        step, "state_inputs_render_the_flag_and_the_administrator", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, **state_values}
    )
    step, result = evidence.run("wrapper_storage_validate_after_state", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "the_state_flag_does_not_persist", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run(
        "wrapper_iam_refuses_the_state_option",
        [*wrapper, "--iam", "--state-admin", "role/example_admin", "--admin-profile", ADMIN, "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "state_option_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)
    step, result = evidence.run("wrapper_state_option_empty", [*wrapper, "--state-admin", "", "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(
        step, "an_empty_administrator_is_refused_and_the_state_prefix_stays_off", result.returncode == 2 and "one --state-admin principal" in result.stderr
    )
    step, result = evidence.run(
        "wrapper_state_option_empty_then_an_administrator",
        [*wrapper, "--state-admin", "", "--state-admin", "role/example_admin", "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "an_empty_first_value_does_not_hide_a_second_one", result.returncode == 2 and "one --state-admin principal" in result.stderr)
    # Every owner principal option takes role/NAME or user/NAME with no empty part: the wrapper refuses a malformed one before it renders anything.
    empty_parts = {"no_name": "role/", "an_empty_name_after_a_slash": "role//", "an_empty_first_path_part": "user//x", "a_name_that_ends_in_a_slash": "role/x/"}
    for option, kind in (("--state-admin", "state"), ("--access-logging", "logging")):
        for label, value in empty_parts.items():
            before = output.read_bytes()
            step, result = evidence.run(f"wrapper_{kind}_option_with_{label}", [*wrapper, option, value, "validate"], workspace, {"PATH": str(stand_in)})
            evidence.check(
                step,
                "the_principal_is_refused_and_no_input_is_rendered",
                result.returncode == 2 and "no empty name" in result.stderr and output.read_bytes() == before,
            )
    run_access_logging_cases(evidence, workspace, stand_in, expected, plans["default"], wrapper, output, state_values)
    run_access_logging_record_cases(evidence, workspace, stand_in, expected, plans["default"], wrapper, output)
    run_access_logging_sheet_cases(evidence, workspace, expected, plans["default"], wrapper, output)
    run_state_protection_cases(evidence, workspace, stand_in, expected, state_plans, wrapper, output)


CUTOVER_RECORD = Path("plans/state_migration/data_key_cutover.json")
CUTOVER_RECORD_KEY = "audit/terraform_state/data_key_cutover.json"


def record_cutover_stage(workspace: Path, stage: str = "key") -> None:
    """The record of the data key cutover at ``stage`` (the access logging migration belongs to the stage key)."""
    path = workspace / CUTOVER_RECORD
    path.parent.mkdir(parents=True, exist_ok=True)
    key = f"arn:aws:kms:{FIXTURE['AWS_REGION']}:{FIXTURE['AWS_ACCOUNT_ID']}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    record = {"data_key_arn": key, "deployment": deployment_digest(FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"]), "stage": stage}
    path.write_text(json.dumps(record), encoding="utf-8")


def run_data_key_enforcement_cases(evidence: Evidence, sources: dict[str, bytes]) -> None:
    """A storage apply whose saved plan turns the write denies of the data key on runs only at the recorded cutover stage ``roles-named`` (after the key
    policy update named the roles), for the recorded key, and only when it adds exactly the two denies. The stage comes from the durable record, not from the
    plan's own variables."""
    workspace = copied_workspace(evidence.temporary, "data_key_enforcement", sources, FIXTURE)
    expected = {
        "aws_profile": PROFILE,
        "aws_region": FIXTURE["AWS_REGION"],
        "data_bucket_name": FIXTURE["S3_BUCKET"],
        "environment": "dev",
        "expected_account_id": FIXTURE["AWS_ACCOUNT_ID"],
        "project_name": FIXTURE["PROJECT_NAME"],
        "github_oidc_subject_prefix": ANSWER["sub_claim_prefix"],
    }
    wrapper = ["/bin/bash", "scripts/infrastructure/terraform.sh"]
    bucket_name, account = FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"]
    key = f"arn:aws:kms:{FIXTURE['AWS_REGION']}:{account}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    other = f"arn:aws:kms:{FIXTURE['AWS_REGION']}:{account}:key/1a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    plain = {"Version": "2012-10-17", "Statement": logs_policy(bucket_name, "role/example_admin", account)["Statement"][:1]}
    conditions = {
        "DenyWritesThatNameNoAwsKmsEncryption": {"s3:x-amz-server-side-encryption": "aws:kms"},
        "DenyWritesThatNameNoDataKey": {"s3:x-amz-server-side-encryption-aws-kms-key-id": key},
    }
    shape = {"Effect": "Deny", "Principal": "*", "Action": ["s3:PutObject"], "NotResource": [f"arn:aws:s3:::{bucket_name}/data_bucket_logs/*"]}
    denies = [{"Sid": sid, **shape, "Condition": {"StringNotEquals": condition}} for sid, condition in conditions.items()]
    denied = {**plain, "Statement": [*plain["Statement"], *denies]}
    change = {
        "actions": ["update"],
        "before": {"bucket": bucket_name, "policy": json.dumps(plain)},
        "after": {"bucket": bucket_name, "policy": json.dumps(denied)},
        "after_unknown": {},
    }
    enforcing = {"address": LOGGING_POLICY, "change": change}
    versioning = {"address": "aws_s3_bucket_versioning.data", "change": {"actions": ["update"], "before": {}, "after": {}, "after_unknown": {}}}
    saved = workspace / "enforcing_plan.json"
    record = workspace / "plans" / "state_migration" / "data_key_cutover.json"
    record.parent.mkdir(parents=True, exist_ok=True)
    cases: dict[str, tuple[tuple[str, str] | None, list[dict[str, Any]], bool]] = {
        "without_a_record": (None, [enforcing], False),
        "before_the_key": (("pre-key", ""), [enforcing], False),
        "at_the_stage_key": (("key", key), [enforcing], False),
        "for_another_key": (("roles-named", other), [enforcing], False),
        "with_another_change": (("roles-named", key), [enforcing, versioning], False),
        "at_the_stage_roles_named": (("roles-named", key), [enforcing], True),
    }
    for name, (held, changes, applies) in cases.items():
        saved.write_text(json.dumps(platform_plan(expected, {"data_key_writes_required": True}, resource_changes=changes)), encoding="utf-8")
        record.unlink(missing_ok=True)
        if held is not None:
            document = {"data_key_arn": held[1], "deployment": deployment_digest(bucket_name, account), "stage": held[0]}
            record.write_text(json.dumps(document), encoding="utf-8")
        tools = evidence.temporary / f"data_key_enforcement_tools_{name}"
        tools.mkdir()
        (tools / "terraform").write_text(f"#!{sys.executable}\n" + LOGGING_TERRAFORM, encoding="utf-8")
        (tools / "terraform").chmod(0o700)
        with storage_environment(evidence, workspace, tools) as (_, environment, _failing):
            for command in ("dirname", "mkdir", "git"):
                if not (tools / command).is_symlink():
                    (tools / command).symlink_to(shutil.which(command, path="/usr/bin:/bin") or "")
            write_gh(tools)
            step, result = evidence.run(f"data_key_enforcing_apply_{name}", [*wrapper, "apply", str(saved)], workspace, environment)
        calls = (tools / "calls.log").read_text(encoding="utf-8").splitlines() if (tools / "calls.log").is_file() else []
        applied = any(call.split()[1] == "apply" for call in calls)
        if applies:
            evidence.check(step, "the_last_step_applies_the_write_denies", result.returncode == 0 and applied)
        else:
            evidence.check(
                step, "premature_enforcement_is_refused_before_the_apply", result.returncode == 2 and not applied and "data key cutover" in result.stderr
            )


def run_data_key_apply_cases(evidence: Evidence, sources: dict[str, bytes]) -> None:
    """The data key is created through the wrapper's own key entry point, by the named administrator only: review-key checks the targeted saved plan like an
    apply, prints its key policy and records its digest, and apply-key applies only that file. Both need --admin-profile, signed in as the approved state
    administrator. The ordinary storage apply creates no key. The key policy update has its own two actions too (review-key-policy and apply-key-policy),
    with the project profile only."""
    workspace = copied_workspace(evidence.temporary, "data_key_apply", sources, FIXTURE)
    expected = {
        "aws_profile": PROFILE,
        "aws_region": FIXTURE["AWS_REGION"],
        "data_bucket_name": FIXTURE["S3_BUCKET"],
        "environment": "dev",
        "expected_account_id": FIXTURE["AWS_ACCOUNT_ID"],
        "project_name": FIXTURE["PROJECT_NAME"],
    }
    wrapper = ["/bin/bash", "scripts/infrastructure/terraform.sh"]
    record = workspace / "plans" / "state_migration" / "data_key_cutover.json"
    record.parent.mkdir(parents=True, exist_ok=True)
    document = {"data_key_arn": "", "deployment": deployment_digest(FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"]), "stage": "pre-key"}
    record.write_text(json.dumps(document), encoding="utf-8")
    tools = evidence.temporary / "data_key_apply_tools"
    tools.mkdir()
    (tools / "terraform").write_text(f"#!{sys.executable}\n" + LOGGING_TERRAFORM, encoding="utf-8")
    (tools / "terraform").chmod(0o700)
    for command in ("dirname", "mkdir", "git"):
        (tools / command).symlink_to(shutil.which(command, path="/usr/bin:/bin") or "")
    write_gh(tools)
    account = FIXTURE["AWS_ACCOUNT_ID"]
    callers = {
        PROFILE: {"Account": account, "Arn": f"arn:aws:iam::{account}:user/{PROFILE}"},
        ADMIN: {"Account": account, "Arn": f"arn:aws:sts::{account}:assumed-role/{ADMIN}/owner"},
    }
    (tools / "aws").write_text(
        f"#!{sys.executable}\nimport json, sys\narguments = sys.argv[1:]\ncallers = {callers!r}\n"
        "profile = arguments[arguments.index('--profile') + 1] if '--profile' in arguments else None\n"
        "sys.stdout.write(json.dumps(callers[profile])) if profile in callers else sys.exit(255)\n",
        encoding="utf-8",
    )
    (tools / "aws").chmod(0o700)
    # The key is created by the approved state administrator: the verified record that the prefix apply keeps.
    state_admin = f"role/{ADMIN}"
    approval = {"terraform_state_admin_principals": [state_admin], "deployment": document["deployment"], "status": "verified"}
    (record.parent / "state_protection.json").write_text(json.dumps(approval), encoding="utf-8")
    key_inputs = {"data_key_roles_named": False, "key_admin_profile": ADMIN, "terraform_state_enabled": True, "terraform_state_admin_principals": [state_admin]}
    key_creation = key_plan(FIXTURE["S3_BUCKET"], FIXTURE["PROJECT_NAME"], FIXTURE["AWS_REGION"])
    creates, outputs = key_creation["resource_changes"], key_creation["output_changes"]
    # The first key policy names only principals that exist before any role: the account root, the project user and the administrator. It is written out
    # here and must equal, whole, the key policy that the review renders from the key policy table for the stage key.
    user, administrator = f"arn:aws:iam::{account}:user/{PROFILE}", f"arn:aws:iam::{account}:role/{ADMIN}"
    root_actions = ["kms:Describe*", "kms:Get*", "kms:List*", "kms:PutKeyPolicy", "kms:Enable*", "kms:Disable*", "kms:UpdateAlias", "kms:CreateAlias"]
    root_actions += ["kms:DeleteAlias", "kms:TagResource", "kms:UntagResource", "kms:ScheduleKeyDeletion", "kms:CancelKeyDeletion", "kms:EnableKeyRotation"]
    root_actions += ["kms:DisableKeyRotation", "kms:GetKeyRotationStatus"]
    administration = ["kms:DescribeKey", "kms:EnableKeyRotation", "kms:GetKeyPolicy", "kms:GetKeyRotationStatus", "kms:ListResourceTags", "kms:PutKeyPolicy"]
    lifecycle = ["kms:CancelKeyDeletion", "kms:CreateAlias", "kms:DeleteAlias", "kms:DisableKey", "kms:EnableKey", "kms:ScheduleKeyDeletion"]
    lifecycle += ["kms:TagResource", "kms:UntagResource", "kms:UpdateAlias"]
    use = {"kms:ViaService": f"s3.{FIXTURE['AWS_REGION']}.amazonaws.com", "kms:CallerAccount": account}
    first = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "AccountRootAdministersTheKey",
                "Effect": "Allow",
                "Principal": {"AWS": f"arn:aws:iam::{account}:root"},
                "Action": root_actions,
                "Resource": "*",
            },
            {"Sid": "KeyAdministration", "Effect": "Allow", "Principal": {"AWS": [user, administrator]}, "Action": administration, "Resource": "*"},
            {"Sid": "KeyLifecycleByTheAdministrator", "Effect": "Allow", "Principal": {"AWS": [administrator]}, "Action": lifecycle, "Resource": "*"},
            {
                "Sid": "ProjectIdentitiesUseTheKeyForStateAndPlans",
                "Effect": "Allow",
                "Principal": {"AWS": [user, administrator]},
                "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
                "Resource": "*",
                "Condition": {"StringEquals": use},
            },
        ],
    }
    creates[0]["change"]["after"]["policy"] = json.dumps(first)
    policy = json.dumps(first, indent=2)

    def planned(changes: list[dict[str, Any]], output_changes: dict[str, Any], complete: bool = False, denies_off: bool = True) -> str:
        values = {**DENIES_OFF, **key_inputs} if denies_off else {"github_oidc_subject_prefix": ANSWER["sub_claim_prefix"]}
        defaults = {"data_key_writes_required": True, "data_key_roles_named": True, "key_admin_profile": None, "github_oidc_subject_prefix": None}
        plan = platform_plan(expected, defaults, variables={name: {"value": value} for name, value in values.items()})
        return json.dumps({**plan, "complete": complete, "resource_changes": changes, "output_changes": output_changes})

    saved = workspace / "key.tfplan"
    reviewed = planned(creates, outputs)
    moved = [{"address": "aws_kms_key.data[0]", "previous_address": "aws_kms_key.other", "change": {"actions": ["no-op"]}}]

    def applies() -> int:
        log = tools / "calls.log"
        calls = log.read_text(encoding="utf-8").splitlines() if log.is_file() else []
        return len([call for call in calls if call.split()[1] == "apply"])

    with storage_environment(evidence, workspace, tools) as (_, environment, _failing):
        for action in ("review-key", "apply-key"):
            saved.write_text(reviewed, encoding="utf-8")
            step, result = evidence.run(
                f"data_key_entry_{action.replace('-', '_')}_without_the_administrator", [*wrapper, action, str(saved)], workspace, environment
            )
            evidence.check(
                step, "only_the_administrator_creates_the_key", result.returncode == 2 and "needs --admin-profile" in result.stderr and applies() == 0
            )
        steps: list[tuple[str, str, str, int, str, int]] = [
            ("apply_without_a_review", "apply-key", reviewed, 2, "no reviewed key plan", 0),
            ("review_of_a_move_only_plan", "review-key", planned(moved, {}), 2, "moved", 0),
            ("review_of_a_plan_without_the_cutover_inputs", "review-key", planned(creates, outputs, denies_off=False), 2, "Saved plan inputs differ", 0),
            ("the_ordinary_apply_creates_no_key", "apply", planned(creates, outputs, complete=True, denies_off=False), 2, "apply-key", 0),
            ("review", "review-key", reviewed, 0, f"key policy of the saved plan:\n{policy}\ndata key cutover: the saved plan creates", 0),
            ("apply_of_another_file", "apply-key", planned(creates[1:], outputs), 2, "not the reviewed file", 0),
            ("apply_of_the_reviewed_file", "apply-key", reviewed, 0, "applied the reviewed key plan", 1),
        ]
        for name, action, plan, code, words, count in steps:
            saved.write_text(plan, encoding="utf-8")
            step, result = evidence.run(f"data_key_entry_{name}", [*wrapper, "--admin-profile", ADMIN, action, str(saved)], workspace, environment)
            evidence.check(step, "expected_outcome", result.returncode == code and words in result.stdout + result.stderr and applies() == count)
        options = (["--mlflow-retention"], ["--athena-retention"], ["--prometheus-history-retention"], ["--before-data-key"], ["--state-admin", state_admin])
        for option in options:
            arguments = [*wrapper, "--admin-profile", ADMIN, *option, "review-key", str(saved)]
            step, result = evidence.run(f"data_key_entry_refuses_{option[0].strip('-')}", arguments, workspace, environment)
            evidence.check(step, "no_option_is_dropped", result.returncode == 2 and "takes no option but --data-key-cutover" in result.stderr)
        # The key policy update that names the project roles (cutover step 3.1) has its own two actions, signed by the project profile: no administrator
        # profile and no option but --data-key-cutover, and the guard runs behind them (here the recorded stage pre-key refuses the review).
        policy_steps: list[tuple[str, list[str], str]] = [
            ("data_key_policy_entry_refuses_the_administrator", ["--admin-profile", ADMIN, "review-key-policy"], "runs with the project profile"),
            ("data_key_policy_entry_refuses_state_admin", ["--state-admin", state_admin, "review-key-policy"], "takes no option but --data-key-cutover"),
            ("data_key_policy_entry_refuses_before_the_key", ["--data-key-cutover", "review-key-policy"], "follows the administrator's key apply"),
            ("data_key_policy_entry_applies_no_unreviewed_plan", ["apply-key-policy"], "no reviewed key policy plan"),
        ]
        for name, arguments, words in policy_steps:
            step, result = evidence.run(name, [*wrapper, *arguments, str(saved)], workspace, environment)
            evidence.check(step, "expected_outcome", result.returncode == 2 and words in result.stderr and applies() == 1)


def run_access_logging_cases(
    evidence: Evidence,
    workspace: Path,
    stand_in: Path,
    expected: dict[str, Any],
    default_plan: dict[str, Any],
    wrapper: list[str],
    output: Path,
    state_values: dict[str, Any],
) -> None:
    """Server access logging changes the data bucket: only the explicit option with the owner's administrator path renders the two
    inputs, a plan made without it or with another value is refused, and the principal is checked before it reaches a file."""
    enabled, readers = "access_logging_enabled", "access_logging_reader_principals"
    values = {enabled: True, readers: ["role/example_admin"]}
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_project_config", "--stack", "storage"]
    plans = {
        "default": default_plan,
        "enabled": platform_plan(expected, {enabled: False, readers: []}, variables={name: {"value": value} for name, value in values.items()}),
        "other_reader": platform_plan(expected, {enabled: False, readers: []}, variables={enabled: {"value": True}, readers: {"value": ["role/other_admin"]}}),
    }
    cases = {
        "reject_logging_plan_without_the_option": ("enabled", [], 2, f"Saved plan input {enabled} is not its committed default"),
        "accept_logging_plan_with_the_option": ("enabled", ["--access-logging", "role/example_admin"], 0, "Rendered private Terraform inputs"),
        "reject_default_plan_with_the_logging_option": ("default", ["--access-logging", "role/example_admin"], 2, "Saved plan inputs differ from .env"),
        "reject_logging_plan_with_another_reader": ("other_reader", ["--access-logging", "role/example_admin"], 2, "Saved plan inputs differ from .env"),
        "reject_logging_option_with_an_account_id": ("enabled", ["--access-logging", "role/admin_111111111111"], 2, "no 12-digit account ID"),
        "reject_logging_option_with_a_full_arn": ("enabled", ["--access-logging", "arn:aws:iam::example:role/x"], 2, "role/NAME or user/NAME"),
        "reject_logging_option_with_a_wildcard": ("enabled", ["--access-logging", "role/*"], 2, "role/NAME or user/NAME"),
        "reject_logging_option_with_no_name": ("enabled", ["--access-logging", "role/"], 2, "no empty name"),
        "reject_logging_option_with_an_empty_name_after_a_slash": ("enabled", ["--access-logging", "role//"], 2, "no empty name"),
        "reject_logging_option_with_a_name_that_ends_in_a_slash": ("enabled", ["--access-logging", "role/path/"], 2, "no empty name"),
        "reject_logging_option_with_an_empty_path_part": ("enabled", ["--access-logging", "role/path//name"], 2, "no empty name"),
        "reject_logging_option_with_no_value": ("enabled", ["--access-logging", ""], 2, "no empty name"),
        "reject_logging_option_with_an_empty_first_path_part": ("enabled", ["--access-logging", "user//x"], 2, "no empty name"),
    }
    for name, (plan, options, returncode, message) in cases.items():
        plan_path = workspace / f"{name}.json"
        plan_path.write_text(json.dumps(plans[plan]), encoding="utf-8")
        step, result = evidence.run(name, [*renderer, *options, "--check-plan", str(plan_path)], workspace, {"PATH": str(stand_in)})
        evidence.check(step, "expected_outcome", result.returncode == returncode and message in result.stdout + result.stderr)
    step, result = evidence.run(
        "wrapper_storage_validate_logging", [*wrapper, "--access-logging", "role/example_admin", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "logging_inputs_render_the_flag_and_the_reader", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, **values})
    step, result = evidence.run(
        "wrapper_storage_validate_logging_and_state",
        [*wrapper, "--access-logging", "role/example_admin", "--state-admin", "role/example_admin", "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "both_options_render_both_sets", result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, **values, **state_values})
    step, result = evidence.run("wrapper_storage_validate_after_logging", [*wrapper, "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "the_logging_flag_does_not_persist", result.returncode == 0 and json.loads(output.read_bytes()) == expected)
    step, result = evidence.run(
        "wrapper_logging_option_twice", [*wrapper, "--access-logging", "role/a", "--access-logging", "role/b", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(step, "one_reader_only", result.returncode == 2 and "one --access-logging principal" in result.stderr)
    step, result = evidence.run("wrapper_logging_option_empty", [*wrapper, "--access-logging", "", "validate"], workspace, {"PATH": str(stand_in)})
    evidence.check(step, "an_empty_reader_is_refused_and_logging_stays_off", result.returncode == 2 and "one --access-logging principal" in result.stderr)
    step, result = evidence.run(
        "wrapper_logging_option_empty_then_a_reader",
        [*wrapper, "--access-logging", "", "--access-logging", "role/example_admin", "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "an_empty_first_value_does_not_hide_a_second_one", result.returncode == 2 and "one --access-logging principal" in result.stderr)
    step, result = evidence.run(
        "wrapper_logging_option_with_a_path", [*wrapper, "--access-logging", "role/path/example_admin", "validate"], workspace, {"PATH": str(stand_in)}
    )
    evidence.check(
        step, "a_reader_path_with_a_final_name_is_rendered", result.returncode == 0 and json.loads(output.read_bytes())[readers] == ["role/path/example_admin"]
    )
    step, result = evidence.run(
        "wrapper_iam_refuses_the_logging_option",
        [*wrapper, "--iam", "--access-logging", "role/example_admin", "--admin-profile", ADMIN, "validate"],
        workspace,
        {"PATH": str(stand_in)},
    )
    evidence.check(step, "logging_option_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)


def run_access_logging_record_cases(
    evidence: Evidence, workspace: Path, stand_in: Path, expected: dict[str, Any], default_plan: dict[str, Any], wrapper: list[str], output: Path
) -> None:
    """Once the owner approved the logging reader, every storage render and apply carries it, so a routine plan keeps the logging setting and a saved plan that
    turns it off is refused. The approval is pending before the apply and counts only after the apply succeeded and the live buckets read back with the
    logging: the project bucket logs into itself under the logs prefix and only the reader may read the logs."""
    enabled, readers = "access_logging_enabled", "access_logging_reader_principals"
    reader, other = "role/example_admin", "role/other_admin"
    cutover = ["--data-key-cutover"]
    option = [*cutover, "--access-logging", reader]
    values = {enabled: True, readers: [reader]}
    planned_values = {**values, **DENIES_OFF}
    bucket_name, account = FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"]
    record_cutover_stage(workspace)
    record = workspace / "plans" / "access_logging" / "access_logging.json"
    record.unlink(missing_ok=True)
    digest = deployment_digest(bucket_name, account)
    plan_paths = {}
    for label, plan in {
        "default": default_plan,
        "enabled": platform_plan(
            expected,
            {enabled: False, readers: [], "data_key_writes_required": True},
            variables={name: {"value": value} for name, value in planned_values.items()},
            resource_changes=logging_plan_changes(bucket_name, reader, LOGGING_CHANGES, account),
        ),
    }.items():
        plan_paths[label] = workspace / f"{label}_logging_record_plan.json"
        plan_paths[label].write_text(json.dumps(plan), encoding="utf-8")
    with storage_environment(evidence, workspace, stand_in) as (bucket, environment, failing_environment):

        def stored() -> dict[str, Any]:
            return json.loads(record.read_bytes()) if record.is_file() else {}

        def live(target: str = bucket_name, prefix: str = "data_bucket_logs/", approved: str = reader) -> None:
            bucket.logging = (target, prefix)
            bucket.policy = logs_policy(bucket_name, approved, account)

        def rendered(extra: dict[str, Any]) -> bool:
            return json.loads(output.read_bytes()) == {**expected, **extra}

        step, result = evidence.run(
            "logging_apply_refused_when_the_plan_lacks_the_option", [*wrapper, *option, "apply", str(plan_paths["default"])], workspace, environment
        )
        evidence.check(
            step,
            "a_refused_apply_keeps_no_record",
            result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr + result.stdout and not record.exists(),
        )
        step, result = evidence.run(
            "logging_apply_failure_keeps_the_record_pending", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, failing_environment
        )
        evidence.check(
            step, "a_failed_apply_is_no_approval", result.returncode == 1 and stored().get("status") == "pending" and "reader stays pending" in result.stderr
        )
        step, result = evidence.run("logging_plan_while_the_record_is_pending", [*wrapper, "plan", str(plan_paths["default"])], workspace, environment)
        evidence.check(step, "a_pending_record_renders_its_reader", result.returncode == 0 and rendered(values))
        step, result = evidence.run("logging_apply_without_the_read_back", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(
            step, "no_logging_setting_stays_pending", result.returncode == 1 and stored().get("status") == "pending" and "did not read back" in result.stderr
        )
        live(target=f"{bucket_name}-logs")
        step, result = evidence.run("logging_apply_into_a_separate_bucket", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(
            step,
            "a_bucket_that_logs_into_another_bucket_stays_pending",
            result.returncode == 1 and stored().get("status") == "pending" and "did not read back" in result.stderr,
        )
        live(prefix="other_prefix/")
        step, result = evidence.run("logging_apply_under_another_prefix", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(step, "another_prefix_stays_pending", result.returncode == 1 and stored().get("status") == "pending")
        live(approved=other)
        step, result = evidence.run("logging_apply_with_another_reader_live", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(step, "another_reader_in_the_policy_stays_pending", result.returncode == 1 and stored().get("status") == "pending")
        bucket.policy = None
        step, result = evidence.run(
            "logging_apply_without_the_logging_policy", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment
        )
        evidence.check(step, "a_bucket_without_a_policy_stays_pending", result.returncode == 1 and stored().get("status") == "pending")
        # Each statement of the log prefix in the live bucket policy is read back whole: a statement that differs in any field or a missing one is no approval.
        bucket_arn = f"arn:aws:s3:::{bucket_name}"
        weakened: dict[str, Callable[[list[dict[str, Any]]], object]] = {
            "a_read_deny_without_get_object": lambda statements: statements[3].update(
                Action=["s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging"]
            ),
            "a_read_deny_without_version_tags": lambda statements: statements[3].update(
                Action=["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"]
            ),
            "a_read_deny_on_an_unrelated_prefix": lambda statements: statements[3].update(Resource=[f"{bucket_arn}/unrelated/*"]),
            "a_read_deny_with_a_second_condition": lambda statements: statements[3]["Condition"].update(Bool={"aws:SecureTransport": "true"}),
            "a_missing_read_deny": lambda statements: statements.pop(3),
            "a_log_delivery_from_another_bucket": lambda statements: statements[2]["Condition"].update(ArnLike={"aws:SourceArn": "arn:aws:s3:::other-bucket"}),
            "a_write_deny_that_exempts_another_service": lambda statements: statements[1]["Condition"].update(
                StringNotEquals={"aws:PrincipalServiceName": "other.amazonaws.com"}
            ),
            "a_missing_write_deny": lambda statements: statements.pop(1),
        }
        for label, weaken in weakened.items():
            live()
            policy = logs_policy(bucket_name, reader, account)
            weaken(policy["Statement"])
            bucket.policy = policy
            step, result = evidence.run(f"logging_apply_with_{label}", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
            evidence.check(
                step,
                "the_weakened_policy_stays_pending",
                result.returncode == 1 and stored().get("status") == "pending" and "did not read back" in result.stderr,
            )
        live()
        policy = logs_policy(bucket_name, reader, account)
        policy["Statement"][3]["Condition"]["ArnNotLike"]["aws:PrincipalArn"] = f"arn:aws:iam::{account}:{reader}"
        policy["Statement"][3]["Action"].reverse()
        bucket.policy = policy
        step, result = evidence.run(
            "logging_apply_with_the_reader_as_one_string", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment
        )
        evidence.check(
            step, "a_one_value_list_read_back_as_a_string_in_another_order_is_the_same_policy", result.returncode == 0 and stored().get("status") == "verified"
        )
        live()
        step, result = evidence.run("logging_apply_with_the_read_back", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(
            step,
            "the_approved_reader_is_kept_after_the_apply_and_the_read_back",
            result.returncode == 0 and stored() == {readers: [reader], "deployment": digest, "status": "verified"} and record.stat().st_mode & 0o077 == 0,
        )
        step, result = evidence.run("logging_validate_with_the_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "the_approved_inputs_render_without_the_option", result.returncode == 0 and rendered(values))
        step, result = evidence.run("logging_routine_plan_with_the_record", [*wrapper, *cutover, "plan", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(step, "a_follow_up_plan_without_the_option_keeps_the_logging", result.returncode == 0 and rendered(planned_values))
        step, result = evidence.run(
            "logging_apply_without_the_option_is_refused", [*wrapper, *cutover, "apply", str(plan_paths["enabled"])], workspace, environment
        )
        evidence.check(
            step,
            "a_plan_that_changes_the_logging_needs_the_logging_guard",
            result.returncode == 2 and "--access-logging" in result.stderr and stored().get("status") == "verified",
        )
        unchanged = workspace / "unchanged_logging_record_plan.json"
        unchanged.write_text(
            json.dumps(
                platform_plan(
                    expected,
                    {enabled: False, readers: [], "data_key_writes_required": True},
                    variables={name: {"value": value} for name, value in planned_values.items()},
                    resource_changes=logging_plan_changes(bucket_name, reader, dict.fromkeys(LOGGING_CHANGES, ["no-op"]), account),
                )
            ),
            encoding="utf-8",
        )
        step, result = evidence.run("logging_routine_apply_with_the_record", [*wrapper, *cutover, "apply", str(unchanged)], workspace, environment)
        evidence.check(step, "the_approved_inputs_match_the_saved_plan", result.returncode == 0)
        step, result = evidence.run("logging_apply_of_a_plan_that_turns_logging_off", [*wrapper, "apply", str(plan_paths["default"])], workspace, environment)
        evidence.check(
            step,
            "a_plan_without_the_approved_inputs_is_refused",
            result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr + result.stdout,
        )
        step, result = evidence.run("logging_validate_another_reader", [*wrapper, "--access-logging", other, "validate"], workspace, environment)
        evidence.check(step, "another_reader_is_refused", result.returncode == 2 and "differs from the approved access logging reader" in result.stderr)
        step, result = evidence.run(
            "logging_apply_another_reader", [*wrapper, "--access-logging", other, "apply", str(plan_paths["enabled"])], workspace, environment
        )
        evidence.check(step, "another_reader_is_not_kept", result.returncode == 2 and stored()[readers] == [reader])
        record.write_text(json.dumps({readers: ["role//x"], "deployment": digest, "status": "verified"}) + "\n", encoding="utf-8")
        step, result = evidence.run("logging_validate_an_invalid_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "an_invalid_record_stops_the_render", result.returncode == 2 and "not valid" in result.stderr)
        record.write_text(json.dumps({readers: [reader], "deployment": "0" * 64, "status": "verified"}), encoding="utf-8")
        step, result = evidence.run("logging_validate_a_record_of_another_deployment", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "a_foreign_record_stops_the_render", result.returncode == 2 and "another bucket or account" in result.stderr)
        record.unlink()
        step, result = evidence.run("logging_validate_without_a_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "no_record_keeps_the_defaults", result.returncode == 0 and rendered({}))
        user_arn = f"arn:aws:iam::{account}:user/{PROFILE}"
        plan_role = f"arn:aws:iam::{account}:role/example_project_gh_terraform_plan_dev"
        state_values = {"terraform_state_enabled": True, "terraform_state_admin_principals": [reader]}
        both = workspace / "both_logging_record_plan.json"
        both.write_text(
            json.dumps(
                platform_plan(
                    expected,
                    {enabled: False, readers: [], "terraform_state_enabled": False, "terraform_state_admin_principals": [], "data_key_writes_required": True},
                    variables={name: {"value": value} for name, value in {**planned_values, **state_values}.items()},
                    resource_changes=logging_plan_changes(bucket_name, reader, LOGGING_CHANGES, account),
                )
            ),
            encoding="utf-8",
        )
        bucket.policy = state_policy(bucket_name, user_arn, f"arn:aws:iam::{account}:{reader}", plan_role)
        bucket.policy["Statement"] += logs_policy(bucket_name, reader, account)["Statement"][1:]
        bucket.lifecycle = ["abort_incomplete_uploads", *STATE_RULES]
        state_record = workspace / "plans" / "state_migration" / "state_protection.json"
        step, result = evidence.run("logging_apply_with_both_options", [*wrapper, *option, "--state-admin", reader, "apply", str(both)], workspace, environment)
        evidence.check(
            step,
            "both_approvals_are_kept_after_one_apply",
            result.returncode == 0 and stored().get("status") == "verified" and json.loads(state_record.read_bytes()).get("status") == "verified",
        )
        record.unlink()
        state_record.unlink()
        # A combined apply whose logging plan the transition table refuses must leave the earlier pending state administrator untouched, so its retry
        # still passes.
        prior = "role/prior_admin"
        _, state_result = evidence.run(
            "logging_both_options_prior_state_record",
            [sys.executable, "-m", "scripts.infrastructure.state_protection", "remember", "--state-admin", prior],
            workspace,
            environment,
        )
        prior_bytes = state_record.read_bytes() if state_record.exists() else b""
        kept_logging = {readers: [reader], "deployment": digest, "status": "pending"}
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps(kept_logging) + "\n", encoding="utf-8")
        refused = workspace / "both_logging_refused_plan.json"
        refused_plan = json.loads(both.read_text(encoding="utf-8"))
        refused_plan["resource_changes"].append({"address": "aws_example.other", "change": {"actions": ["update"]}})
        refused.write_text(json.dumps(refused_plan), encoding="utf-8")
        step, result = evidence.run(
            "logging_refused_apply_with_both_options", [*wrapper, *option, "--state-admin", reader, "apply", str(refused)], workspace, environment
        )
        evidence.check(
            step,
            "a_refused_logging_plan_leaves_the_pending_state_administrator",
            state_result.returncode == 0 and prior_bytes != b"" and result.returncode == 2 and state_record.read_bytes() == prior_bytes,
        )
        record.unlink()
        state_record.unlink()


def run_access_logging_sheet_cases(
    evidence: Evidence, workspace: Path, expected: dict[str, Any], default_plan: dict[str, Any], wrapper: list[str], output: Path
) -> None:
    """The owner sheet runs through the real wrapper and renderer with inert tools (a terraform that makes the plans it is given, the loopback bucket and no
    AWS). It uses an absolute plan path, applies only a saved plan that changes exactly the three logging resources of the project bucket and nothing else (less
    those a pending run for the same reader already made), and ends with a routine plan that shows no change: logging stays on without the option."""
    enabled, readers = "access_logging_enabled", "access_logging_reader_principals"
    reader = "role/example_admin"
    values = {enabled: True, readers: [reader], **DENIES_OFF}
    bucket_name, account = FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"]
    record_cutover_stage(workspace)
    record = workspace / "plans" / "access_logging" / "access_logging.json"
    record.unlink(missing_ok=True)
    sheet = workspace / "access_logging_sheet.sh"
    sheet.write_text(ACCESS_LOGGING_SHEET.replace("role/NAME", reader), encoding="utf-8")

    def planned(changes: dict[str, list[str]], extra: tuple[dict[str, Any], ...] = (), outputs: dict[str, Any] | None = None) -> str:
        declared = {enabled: False, readers: [], "data_key_writes_required": True}
        plan = platform_plan(expected, declared, variables={name: {"value": value} for name, value in values.items()})
        plan["resource_changes"] = logging_plan_changes(bucket_name, reader, changes, account) + list(extra)
        if outputs is not None:
            plan["output_changes"] = outputs
        return json.dumps(plan)

    def kept(status: str, approved: str = reader) -> None:
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps({readers: [approved], "deployment": deployment_digest(bucket_name, account), "status": status}) + "\n", encoding="utf-8")
        record.chmod(0o600)

    def change_at(plan: dict[str, Any], address: str) -> dict[str, Any]:
        found: dict[str, Any] = next(entry["change"]["after"] for entry in plan["resource_changes"] if entry["address"] == address)
        return found

    def with_extra_statement(text: str) -> str:
        plan = json.loads(text)
        after = change_at(plan, LOGGING_POLICY)
        policy = json.loads(after["policy"])
        policy["Statement"].append({"Sid": "AllowAnyoneToRead", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "*"})
        after["policy"] = json.dumps(policy)
        return json.dumps(plan)

    def with_extra_rule(text: str) -> str:
        plan = json.loads(text)
        rules = change_at(plan, LOGGING_LIFECYCLE)["rule"]
        rules.append({**rules[0], "id": "expire_everything"})
        return json.dumps(plan)

    creates = dict(LOGGING_CHANGES)
    nothing = {address: ["no-op"] for address in LOGGING_CHANGES}
    partial = {**creates, LOGGING_POLICY: ["no-op"]}
    marker = "SYNTHETIC_INSTANCE_KEY_MARKER"
    # Each refused plan, with the words its refusal must name. The plan's whole scope counts: a move, an import or an output change beside the logging changes
    # is not the reviewed plan, and an address is named without its instance key.
    refused: dict[str, tuple[str, str]] = {
        "a_fourth_resource": (planned({**creates, "aws_s3_bucket_versioning.data": ["update"]}), "aws_s3_bucket_versioning.data update"),
        "a_missing_resource": (
            planned({address: actions for address, actions in creates.items() if address != LOGGING_POLICY}),
            "missing ['aws_s3_bucket_policy.tls']",
        ),
        "a_replaced_bucket_policy": (planned({**creates, LOGGING_POLICY: ["delete", "create"]}), "aws_s3_bucket_policy.tls delete create"),
        "a_changed_data_key": (planned({**creates, "aws_kms_key.data": ["update"]}), "aws_kms_key.data update"),
        "a_created_data_key": (planned({**creates, "aws_kms_key.data": ["create"], "aws_kms_alias.data": ["create"]}), "aws_kms_key.data create"),
        "the_write_denies_switched_on": (
            json.dumps({**json.loads(planned(creates)), "variables": {"data_key_writes_required": {"value": True}}}),
            "data_key_writes_required is not false",
        ),
        "an_extra_policy_statement": (with_extra_statement(planned(creates)), "changes a statement other than the three statements of the log prefix"),
        "an_extra_lifecycle_rule": (with_extra_rule(planned(creates)), "change a rule other than the two rules of the access logs"),
        "a_destroyed_old_logging_bucket": (planned({**creates, "aws_s3_bucket.logs[0]": ["delete"]}), "terraform state rm"),
        "a_replaced_logging_setting": (planned({**creates, "aws_s3_bucket_logging.data[0]": ["delete", "create"]}), "aws_s3_bucket_logging.data delete create"),
        "a_destroyed_resource": (planned({**creates, "aws_s3_bucket.data": ["delete"]}), "aws_s3_bucket.data delete"),
        "an_unrelated_state_move": (
            planned(creates, ({"address": "aws_s3_bucket.data", "previous_address": "aws_s3_bucket.old", "change": {"actions": ["no-op"]}},)),
            "aws_s3_bucket.data: moved",
        ),
        "an_unrelated_state_import": (
            planned(creates, ({"address": "aws_s3_bucket.data", "change": {"actions": ["no-op"], "importing": {"id": "synthetic-existing"}}},)),
            "aws_s3_bucket.data: imported",
        ),
        "an_unrelated_output_update": (planned(creates, outputs={"data_bucket_name": {"actions": ["update"]}}), "output.data_bucket_name: update"),
        "an_update_with_an_instance_key": (
            planned(creates, ({"address": f'aws_example.other["{marker}"]', "change": {"actions": ["update"]}},)),
            "aws_example.other update",
        ),
        "an_incomplete_plan": (json.dumps({**json.loads(planned(creates)), "complete": False}), "only a complete, successful saved plan"),
        "an_errored_plan": (json.dumps({**json.loads(planned(creates)), "errored": True}), "only a complete, successful saved plan"),
    }
    sheet_stand_in = evidence.temporary / "logging_sheet_stand_in"
    sheet_stand_in.mkdir(exist_ok=True)
    with storage_environment(evidence, workspace, sheet_stand_in) as (bucket, environment, _):
        bucket.logging = (bucket_name, "data_bucket_logs/")
        bucket.policy = logs_policy(bucket_name, reader, account)

        def stand_in_tools(name: str, plans: list[str], fail_apply: bool = False) -> Path:
            tools = evidence.temporary / f"logging_sheet_tools_{name}"
            (tools / "queue").mkdir(parents=True)
            (tools / "terraform").write_text(f"#!{sys.executable}\n" + LOGGING_TERRAFORM, encoding="utf-8")
            (tools / "terraform").chmod(0o700)
            for command in ("dirname", "mkdir", "git"):
                (tools / command).symlink_to(shutil.which(command, path="/usr/bin:/bin") or "")
            write_gh(tools)
            (tools / "bash").symlink_to("/bin/bash")
            for index, text in enumerate(plans):
                (tools / "queue" / f"{index}.json").write_text(text, encoding="utf-8")
            if fail_apply:
                (tools / "fail_apply").touch()
            return tools

        def run_sheet(name: str, plans: list[str], fail_apply: bool = False) -> tuple[dict[str, Any], Any, Path]:
            tools = stand_in_tools(name, plans, fail_apply)
            step, result = evidence.run(f"logging_sheet_{name}", ["/bin/bash", str(sheet)], workspace, {**environment, "PATH": str(tools)})
            return step, result, tools

        def logged(tools: Path, name: str) -> list[str]:
            return (tools / name).read_text(encoding="utf-8").splitlines() if (tools / name).exists() else []

        def commands(tools: Path) -> list[str]:
            return [call.split()[1] for call in logged(tools, "calls.log") if call.split()[1] != "show"]

        def status() -> str | None:
            return json.loads(record.read_bytes()).get("status") if record.exists() else None

        step, result, tools = run_sheet("accepts_the_three_changes", [planned(creates), planned(nothing)])
        evidence.check(
            step,
            "the_sheet_plans_checks_applies_and_plans_again",
            result.returncode == 0
            and commands(tools) == ["plan", "apply", "plan"]
            and "turns the access logging on in place" in result.stdout
            and "NAME" not in sheet.read_text(encoding="utf-8"),
        )
        evidence.check(
            step,
            "the_plan_path_is_absolute",
            all(
                str(workspace / "plans" / "access_logging" / "storage.tfplan") in call
                for call in logged(tools, "calls.log")
                if "-out" in call.split() or "apply" in call.split()
            ),
        )
        evidence.check(
            step,
            "logging_stays_on_for_the_routine_plan_at_the_end",
            json.loads(output.read_bytes()) == {**expected, **values} and status() == "verified",
        )
        for name, (plan, reason) in refused.items():
            record.unlink(missing_ok=True)
            step, result, tools = run_sheet(name, [plan])
            evidence.check(
                step,
                "the_sheet_stops_before_the_apply",
                result.returncode != 0 and "must turn the access logging on in place" in result.stderr and commands(tools) == ["plan"] and not record.exists(),
            )
            evidence.check(
                step, "the_refusal_names_the_change_without_an_instance_key", reason in result.stderr and marker not in result.stdout + result.stderr
            )
        # Every cell of the transition table: the record before the sheet by the shape of its saved plan, with the outcome and the words that name it, written
        # out here and not read from the code that decides it. An applied cell runs the sheet: it finds the record pending at the apply and verified after the
        # read-back. A refused cell gives the same saved plan to the guard and to the wrapper's apply: both refuse it before the apply and keep the record.
        other_reader = "role/other_admin"
        shapes = {
            "turns_on": creates,
            "part_made": partial,
            "all_made": nothing,
            "anything_else": {**creates, "aws_s3_bucket.data": ["update"]},
        }
        records: dict[str, tuple[str, str] | None] = {
            "absent": None,
            "pending_for_this_reader": ("pending", reader),
            "pending_for_another_reader": ("pending", other_reader),
            "verified_for_this_reader": ("verified", reader),
            "verified_for_another_reader": ("verified", other_reader),
        }
        whole = "must turn the access logging on in place"
        needs_pending = "needs a pending access logging record of this reader"
        another = "belongs to another reader"
        cells: dict[tuple[str, str], tuple[str, str]] = {
            ("absent", "turns_on"): ("apply", "turns the access logging on in place"),
            ("absent", "part_made"): ("refuse", needs_pending),
            ("absent", "all_made"): ("refuse", needs_pending),
            ("absent", "anything_else"): ("refuse", whole),
            ("pending_for_this_reader", "turns_on"): ("apply", "turns the access logging on in place"),
            ("pending_for_this_reader", "part_made"): ("apply", "makes the 2 logging changes not made yet"),
            ("pending_for_this_reader", "all_made"): ("read_back", "goes on to the read-back"),
            ("pending_for_this_reader", "anything_else"): ("refuse", whole),
            ("pending_for_another_reader", "turns_on"): ("refuse", another),
            ("pending_for_another_reader", "part_made"): ("refuse", another),
            ("pending_for_another_reader", "all_made"): ("refuse", another),
            ("pending_for_another_reader", "anything_else"): ("refuse", another),
            ("verified_for_this_reader", "turns_on"): ("apply", "turns the access logging on again in place"),
            ("verified_for_this_reader", "part_made"): ("refuse", "only a plan that makes all three"),
            ("verified_for_this_reader", "all_made"): ("refuse", "the logging is on already"),
            ("verified_for_this_reader", "anything_else"): ("refuse", whole),
            ("verified_for_another_reader", "turns_on"): ("refuse", another),
            ("verified_for_another_reader", "part_made"): ("refuse", another),
            ("verified_for_another_reader", "all_made"): ("refuse", another),
            ("verified_for_another_reader", "anything_else"): ("refuse", another),
        }
        saved = workspace / "plans" / "access_logging" / "storage.tfplan"
        for (state, shape), (outcome, words) in cells.items():
            record.unlink(missing_ok=True)
            found = records[state]
            if found is not None:
                kept(*found)
            before = record.read_bytes() if record.exists() else None
            if outcome != "refuse":
                step, result, tools = run_sheet(f"cell_{state}_{shape}", [planned(shapes[shape]), planned(nothing)])
                evidence.check(
                    step,
                    "the_sheet_applies_with_the_record_pending_and_reads_back",
                    result.returncode == 0
                    and words in result.stdout
                    and commands(tools) == ["plan", "apply", "plan"]
                    and logged(tools, "apply_record.log") == ["pending"]
                    and status() == "verified",
                )
                continue
            tools = stand_in_tools(f"cell_{state}_{shape}", [])
            saved.parent.mkdir(parents=True, exist_ok=True)
            saved.write_text(planned(shapes[shape]), encoding="utf-8")
            step, result = evidence.run(
                f"logging_guard_{state}_{shape}",
                [sys.executable, "-m", "scripts.infrastructure.access_logging", "check-plan", "--access-logging", reader, str(saved)],
                workspace,
                {**environment, "PATH": str(tools)},
            )
            evidence.check(
                step,
                "the_guard_refuses_and_keeps_the_record",
                result.returncode == 2 and words in result.stderr and (record.read_bytes() if record.exists() else None) == before,
            )
            # The wrapper refuses a reader other than a verified one before it prepares the apply.
            refusal = "differs from the approved access logging reader" if state == "verified_for_another_reader" else words
            step, result = evidence.run(
                f"logging_apply_preparation_{state}_{shape}",
                [*wrapper, "--data-key-cutover", "--access-logging", reader, "apply", str(saved)],
                workspace,
                {**environment, "PATH": str(tools)},
            )
            evidence.check(
                step,
                "the_apply_preparation_refuses_it_before_the_apply_and_keeps_the_record",
                result.returncode == 2
                and refusal in result.stderr
                and "apply" not in commands(tools)
                and (record.read_bytes() if record.exists() else None) == before,
            )
        # An apply from a verified record that fails after one resource resumes: the record went to pending before the apply, so the retry, which holds the made
        # resource unchanged and makes the other two, is applied and reads back.
        kept("verified")
        step, result, tools = run_sheet("apply_fails_after_one_resource", [planned(creates)], fail_apply=True)
        evidence.check(
            step,
            "the_failed_apply_leaves_the_record_pending",
            result.returncode == 9 and logged(tools, "apply_record.log") == ["pending"] and status() == "pending" and "reader stays pending" in result.stderr,
        )
        step, result, tools = run_sheet("apply_retry_resumes", [planned(partial), planned(nothing)])
        evidence.check(
            step,
            "the_retry_makes_the_rest_and_reads_back",
            result.returncode == 0
            and "makes the 2 logging changes not made yet" in result.stdout
            and commands(tools) == ["plan", "apply", "plan"]
            and logged(tools, "apply_record.log") == ["pending"]
            and status() == "verified",
        )
        kept("pending")
        weak = logs_policy(bucket_name, reader, account)
        weak["Statement"][3]["Action"] = ["s3:GetObjectTagging"]
        bucket.policy = weak
        step, result, tools = run_sheet("weak_read_back", [planned(creates)])
        evidence.check(
            step,
            "a_read_deny_without_get_object_stops_the_sheet_after_the_apply_and_stays_pending",
            result.returncode != 0 and commands(tools) == ["plan", "apply"] and status() == "pending",
        )
        bucket.policy = logs_policy(bucket_name, reader, account)
        record.unlink()
        for name, command in {
            "relative_path": ["--access-logging", reader, "storage.tfplan"],
            "no_reader": [str(workspace / "plans" / "access_logging" / "storage.tfplan")],
        }.items():
            step, result = evidence.run(
                f"logging_check_plan_{name}", [sys.executable, "-m", "scripts.infrastructure.access_logging", "check-plan", *command], workspace, environment
            )
            evidence.check(
                step,
                "the_check_is_refused",
                result.returncode == 2 and ("absolute path" if name == "relative_path" else "needs --access-logging") in result.stderr,
            )


@contextlib.contextmanager
def storage_environment(evidence: Evidence, workspace: Path, stand_in: Path) -> Iterator[tuple[StateBucket, dict[str, str], dict[str, str]]]:
    """The loopback project bucket and the environments of the wrapper's storage plan and apply: one whose terraform stand-in succeeds and one whose apply
    fails. The renderer runs without the identity check, the profile is a stand-in key of the bucket, and nothing reaches AWS."""
    shim = stand_in / "python_without_identity"
    lines = [
        "#!/bin/bash",
        "args=()",
        'for argument in "$@"; do [[ "$argument" == --verify-identity ]] || args+=("$argument"); done',
        f'exec {sys.executable} "${{args[@]}}"',
    ]
    shim.write_text("\n".join(lines) + "\n", encoding="utf-8")
    shim.chmod(0o700)
    failing = evidence.temporary / "storage_failing_tools"
    failing.mkdir(exist_ok=True)
    (failing / "terraform").write_text(f"#!{sys.executable}\nimport sys\nif sys.argv[2] == 'apply':\n    sys.exit(1)\n" + PLATFORM_TERRAFORM, encoding="utf-8")
    (failing / "terraform").chmod(0o700)
    if not (failing / "dirname").is_symlink():
        (failing / "dirname").symlink_to("/usr/bin/dirname")
        (failing / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
        write_gh(failing)
    credentials, config = workspace / "aws_credentials", workspace / "aws_config"
    credentials.write_text(f"[{PROFILE}]\naws_access_key_id=AKIAPROJECTSTANDIN\naws_secret_access_key=stand-in\n", encoding="utf-8")
    config.write_text(f"[profile {PROFILE}]\nregion={FIXTURE['AWS_REGION']}\n", encoding="utf-8")
    with StateBucket({"AKIAPROJECTSTANDIN": "project"}, name=FIXTURE["S3_BUCKET"]) as bucket:
        # The durable record of the data key cutover lives in the bucket, and the file in the checkout is its cache: a case that wrote the file has both.
        cutover_record = workspace / CUTOVER_RECORD
        if cutover_record.is_file():
            bucket.objects[CUTOVER_RECORD_KEY] = cutover_record.read_bytes()
        environment = {
            "PATH": str(stand_in),
            "PYTHON_BIN": str(shim),
            "AWS_SHARED_CREDENTIALS_FILE": str(credentials),
            "AWS_CONFIG_FILE": str(config),
            "AWS_ENDPOINT_URL_S3": bucket.endpoint,
            "AWS_EC2_METADATA_DISABLED": "true",
        }
        yield bucket, environment, {**environment, "PATH": str(failing)}


def run_state_protection_cases(
    evidence: Evidence, workspace: Path, stand_in: Path, expected: dict[str, Any], state_plans: dict[str, Any], wrapper: list[str], output: Path
) -> None:
    """Once the state administrator is approved, every storage render and apply carries it; a different one and a plan without it are refused. The approval
    is kept as pending before the apply and counts only after the apply succeeded and the live bucket read back with the protection; a checkout without the
    record cannot plan or apply the protection away unless the disable flag says so."""
    principals = "terraform_state_admin_principals"
    record = workspace / "plans" / "state_migration" / "state_protection.json"
    record.unlink(missing_ok=True)
    digest = deployment_digest(FIXTURE["S3_BUCKET"], FIXTURE["AWS_ACCOUNT_ID"])
    plan_paths = {}
    for label, plan in state_plans.items():
        plan_paths[label] = workspace / f"{label}_state_plan.json"
        plan_paths[label].write_text(json.dumps(plan), encoding="utf-8")
    option = ["--state-admin", "role/example_admin"]
    admin_arn = f"arn:aws:iam::{FIXTURE['AWS_ACCOUNT_ID']}:role/example_admin"
    user_arn = f"arn:aws:iam::{FIXTURE['AWS_ACCOUNT_ID']}:user/{PROFILE}"
    plan_role = f"arn:aws:iam::{FIXTURE['AWS_ACCOUNT_ID']}:role/example_project_gh_terraform_plan_dev"
    with storage_environment(evidence, workspace, stand_in) as (bucket, environment, failing_environment):
        bucket.lifecycle = ["abort_incomplete_uploads", *STATE_RULES]
        protected = state_policy(FIXTURE["S3_BUCKET"], user_arn, admin_arn, plan_role)

        def stored() -> dict[str, Any]:
            return json.loads(record.read_bytes()) if record.is_file() else {}

        step, result = evidence.run(
            "apply_refused_when_the_plan_lacks_the_option", [*wrapper, *option, "apply", str(plan_paths["default"])], workspace, environment
        )
        evidence.check(
            step,
            "a_refused_apply_keeps_no_record",
            result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr + result.stdout and not record.exists(),
        )
        step, result = evidence.run(
            "apply_failure_keeps_the_record_pending", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, failing_environment
        )
        evidence.check(
            step,
            "a_failed_apply_is_no_approval",
            result.returncode == 1 and stored().get("status") == "pending" and "stays pending" in result.stderr,
        )
        bucket.policy = protected
        step, result = evidence.run("plan_refused_while_the_record_is_pending", [*wrapper, "plan", str(plan_paths["default"])], workspace, environment)
        evidence.check(
            step,
            "a_pending_record_does_not_carry_the_plan_and_the_protected_bucket_refuses_it",
            result.returncode == 2 and "already holds the state protection" in result.stderr,
        )
        bucket.policy = None
        step, result = evidence.run("apply_without_the_read_back", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(
            step,
            "an_apply_that_does_not_read_back_stays_pending",
            result.returncode == 1 and stored().get("status") == "pending" and "did not read back" in result.stderr,
        )
        bucket.policy = protected
        step, result = evidence.run("apply_accepts_the_plan_with_the_option", [*wrapper, *option, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(
            step,
            "the_approved_administrator_is_kept_after_the_apply_and_the_read_back",
            result.returncode == 0
            and record.is_file()
            and stored() == {principals: ["role/example_admin"], "deployment": digest, "status": "verified"}
            and record.stat().st_mode & 0o077 == 0,
        )
        step, result = evidence.run("wrapper_storage_validate_with_the_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(
            step,
            "the_approved_inputs_render_without_the_option",
            result.returncode == 0 and json.loads(output.read_bytes()) == {**expected, "terraform_state_enabled": True, principals: ["role/example_admin"]},
        )
        step, result = evidence.run("apply_accepts_the_state_plan_without_the_option", [*wrapper, "apply", str(plan_paths["enabled"])], workspace, environment)
        evidence.check(step, "the_approved_inputs_match_the_saved_plan", result.returncode == 0)
        step, result = evidence.run(
            "apply_refuses_a_plan_that_would_remove_the_state_grants", [*wrapper, "apply", str(plan_paths["default"])], workspace, environment
        )
        evidence.check(
            step,
            "a_plan_without_the_approved_inputs_is_refused",
            result.returncode == 2 and "Saved plan inputs differ from .env" in result.stderr + result.stdout,
        )
        step, result = evidence.run(
            "validate_refuses_another_administrator", [*wrapper, "--state-admin", "role/other_admin", "validate"], workspace, environment
        )
        evidence.check(step, "another_administrator_is_refused", result.returncode == 2 and "differs from the approved state administrator" in result.stderr)
        step, result = evidence.run(
            "remember_refuses_another_administrator",
            [*wrapper, "--state-admin", "role/other_admin", "apply", str(plan_paths["enabled"])],
            workspace,
            environment,
        )
        evidence.check(step, "another_administrator_is_not_kept", result.returncode == 2 and stored()[principals] == ["role/example_admin"])
        record.write_text(json.dumps({principals: ["arn:aws:iam::x:role/y"], "deployment": digest, "status": "verified"}) + "\n", encoding="utf-8")
        step, result = evidence.run("validate_refuses_an_invalid_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "an_invalid_record_stops_the_render", result.returncode == 2 and "not valid" in result.stderr)
        record.write_text(json.dumps({principals: ["role/example_admin"], "deployment": "0" * 64, "status": "verified"}) + "\n", encoding="utf-8")
        step, result = evidence.run("validate_refuses_a_record_of_another_deployment", [*wrapper, "validate"], workspace, environment)
        evidence.check(step, "a_foreign_record_stops_the_render", result.returncode == 2 and "another bucket or account" in result.stderr)
        record.unlink(missing_ok=True)
        step, result = evidence.run("wrapper_storage_validate_without_a_record", [*wrapper, "validate"], workspace, environment)
        evidence.check(
            step, "no_record_keeps_the_defaults_when_nothing_is_rendered_live", result.returncode == 0 and json.loads(output.read_bytes()) == expected
        )
        step, result = evidence.run("plan_without_a_record_on_a_protected_bucket", [*wrapper, "plan", str(plan_paths["default"])], workspace, environment)
        evidence.check(
            step,
            "a_checkout_without_the_record_cannot_plan_the_protection_away",
            result.returncode == 2 and "already holds the state protection" in result.stderr,
        )
        step, result = evidence.run("apply_without_a_record_on_a_protected_bucket", [*wrapper, "apply", str(plan_paths["default"])], workspace, environment)
        evidence.check(
            step,
            "a_checkout_without_the_record_cannot_apply_the_protection_away",
            result.returncode == 2 and "already holds the state protection" in result.stderr,
        )
        step, result = evidence.run(
            "plan_with_the_disable_flag", [*wrapper, "--disable-state-protection", "plan", str(plan_paths["default"])], workspace, environment
        )
        evidence.check(step, "the_disable_flag_lets_the_protection_go_on_purpose", result.returncode == 0)
        bucket.faults.deny_all = True
        step, result = evidence.run("plan_with_an_unreadable_bucket", [*wrapper, "plan", str(plan_paths["default"])], workspace, environment)
        evidence.check(step, "an_unreadable_live_policy_refuses_the_plan", result.returncode == 2 and "could not be read" in result.stderr)
        bucket.faults.deny_all = False
        step, result = evidence.run("disable_flag_with_an_administrator", [*wrapper, "--disable-state-protection", *option, "validate"], workspace, environment)
        evidence.check(step, "the_disable_flag_excludes_an_administrator", result.returncode == 2 and "do not combine" in result.stderr)
        step, result = evidence.run(
            "wrapper_iam_refuses_the_disable_flag",
            [*wrapper, "--iam", "--disable-state-protection", "--admin-profile", ADMIN, "validate"],
            workspace,
            environment,
        )
        evidence.check(step, "disable_flag_is_for_the_storage_stack_only", result.returncode == 2 and "storage stack" in result.stderr)


def string_values(value: Any) -> list[str]:
    """List every string leaf so process diagnostics can be checked for input disclosure."""
    if isinstance(value, dict):
        return [text for item in value.values() for text in string_values(item)]
    return [value] if isinstance(value, str) else []


def render_host_boot(template: str, root: Path) -> str:
    """Fill the boot template as Terraform does and move its host paths under a temporary root."""
    script = template
    rules = (REPO_ROOT / JOB_FIREWALL_FILE).read_text(encoding="utf-8")
    for name, value in {
        **BOOT_VALUES,
        "mount_path": str(root / "data"),
        "scratch_path": str(root / "data" / "job_scratch"),
        "job_firewall_rules": rules,
    }.items():
        script = script.replace("${" + name + "}", value)
    for name, value in BOOT_TIMING.items():
        script, count = re.subn(rf"^{name}=[0-9]+$", f"{name}={value}", script, flags=re.MULTILINE)
        if count != 1:
            raise CheckFailed(f"The boot template must set {name} once on its own line")
    if "${" in script or "%{" in script:
        raise CheckFailed("The boot template holds an expression the runner does not fill")
    for name, relative in BOOT_PATHS.items():
        script, count = re.subn(rf'^{name}="[^"]*"$', f'{name}="{root / relative}"', script, flags=re.MULTILINE)
        if count != 1:
            raise CheckFailed(f"The boot template must set {name} once on its own line")
    return script


PRIVILEGE_SETTING = "ECS_DISABLE_PRIVILEGED=true\n"


def privileged_containers_disabled(config: str) -> bool:
    """True when the last ECS_DISABLE_PRIVILEGED line of the agent configuration is true: the agent reads the last value of a variable."""
    values = [line.partition("=")[2] for line in config.splitlines() if line.startswith("ECS_DISABLE_PRIVILEGED=")]
    return bool(values) and values[-1] == "true"


def allow_privileged_containers(template: str, how: str) -> str:
    """Plant the defect of review round 5: the setting is missing, false or overridden later, so a task definition could ask for a privileged container."""
    if template.count(PRIVILEGE_SETTING) != 1:
        raise CheckFailed("The boot template must write the privileged-container setting once")
    replacement = {"missing": "", "false": "ECS_DISABLE_PRIVILEGED=false\n", "overridden": PRIVILEGE_SETTING + "ECS_DISABLE_PRIVILEGED=false\n"}[how]
    return template.replace(PRIVILEGE_SETTING, replacement)


# The attribute that the placement constraint of the model API asks for: the agent sends it to ECS when the host registers.
FIREWALL_ATTRIBUTE = 'ECS_INSTANCE_ATTRIBUTES={"host_firewall":"model_api_port_restricted"}\n'
FIREWALL_CHECK = "Checking the firewall before the host attribute"
FIREWALL_INACTIVE_MESSAGE = "The host firewall is not active, so the host does not join the cluster."


def firewall_attribute_problems(config: str, log: str) -> list[str]:
    """Name what is wrong with the firewall attribute of a host that joined; an empty list means it was written once, after the rules passed their check."""
    problems = []
    written = [line for line in config.splitlines(keepends=True) if line.startswith("ECS_INSTANCE_ATTRIBUTES=")]
    if written != [FIREWALL_ATTRIBUTE]:
        problems.append(f"the agent configuration holds {written} instead of the firewall attribute")
    marks = [log.find(text) for text in (f"ended: {FIREWALL_CHECK} (status 0)", "Writing the ECS agent configuration")]
    if min(marks) < 0 or marks[0] > marks[1]:
        problems.append("the firewall was not checked before the agent configuration was written")
    return problems


def misplace_dependency(template: str) -> str:
    """Plant the defect the review found: the Docker and ECS drop-ins keep Requires= but in [Service], where systemd ignores it."""
    correct = "[Unit]\nRequires=platform_imds_guard.service\nAfter=platform_imds_guard.service\n\n[Service]\nExecStartPre=$guard_script apply\n"
    misplaced = "[Unit]\nAfter=platform_imds_guard.service\n\n[Service]\nRequires=platform_imds_guard.service\nExecStartPre=$guard_script apply\n"
    if template.count(correct) != 1:
        raise CheckFailed("The boot template must hold the Docker and ECS drop-in text the planted defect replaces")
    return template.replace(correct, misplaced)


def prepare_host_root(root: Path, template: str, stub_overrides: dict[str, str], console: str = "file", seed_files: dict[str, str] | None = None) -> Path:
    """Create a temporary host root with stand-in commands, a data volume device, the image's kernel defaults and a console.

    The console is a writable file, a directory (the script cannot open it) or a named pipe with no reader (opening it for writing blocks).
    """
    tools = root / "tools"
    for directory in (tools, root / "devices", root / "systemd", root / "state" / "sysctl"):
        directory.mkdir(parents=True)
    for command, body in {**BOOT_STUBS, **stub_overrides}.items():
        (tools / command).write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    for command, source in BOOT_PYTHON_STUBS.items():
        (tools / command).write_text(f"#!{sys.executable} -I\n{source}", encoding="utf-8")
    (tools / "systemctl").write_text(
        f"#!{sys.executable} -I\n{Path(systemd_model.__file__).read_text(encoding='utf-8')}\n{SYSTEMCTL_STUB_BODY}", encoding="utf-8"
    )
    (tools / "timeout").write_text(TIMEOUT_STUB, encoding="utf-8")
    for tool in tools.iterdir():
        tool.chmod(0o700)
    for key, value in BOOT_KERNEL_DEFAULTS.items():
        (root / "state" / "sysctl" / key).write_text(value, encoding="utf-8")
    for volume in ("volume", "scratch"):
        (root / "devices" / f"nvme-Amazon_Elastic_Block_Store_{BOOT_IDS[volume].replace('-', '')}").touch()
    (root / "fstab").touch()
    for relative, content in (seed_files or {}).items():
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_text(content, encoding="utf-8")
    if console == "file":
        (root / BOOT_PATHS["console_device"]).touch()
    elif console == "directory":
        (root / BOOT_PATHS["console_device"]).mkdir()
    else:
        os.mkfifo(root / BOOT_PATHS["console_device"])
    script = root / "host_boot.sh"
    script.write_text(render_host_boot(template, root), encoding="utf-8")
    return script


def read_lines(path: Path) -> list[str]:
    """Return a state file's lines, or none when the step never wrote it."""
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


def probe_metadata(evidence: Evidence, root: Path, environment: dict[str, str], name: str, uid: int) -> int | None:
    """Request the metadata service as one user through the stand-ins and return curl's exit status."""
    tools = root / "tools"
    request = ["curl", "-s", "-o", "/dev/null", "--max-time", "3", "http://169.254.169.254/latest/meta-data/"]
    command = (
        [str(tools / "curl"), *request[1:]] if uid == 0 else [str(tools / "setpriv"), f"--reuid={uid}", f"--regid={uid}", "--clear-groups", "--", *request]
    )
    _, result = evidence.run(name, command, root, environment)
    status: int | None = result.returncode
    return status


def check_metadata_isolation(evidence: Evidence, root: Path, environment: dict[str, str], name: str) -> None:
    """Require root to reach the metadata service and two application users to be dropped."""
    outcomes = {uid: probe_metadata(evidence, root, environment, f"{name}_uid_{uid}", uid) for uid in (0, 1000, 50000)}
    step = evidence.report["steps"][-1]
    evidence.check(step, f"{name}_root_allowed_application_users_denied", outcomes == {0: 0, 1000: 28, 50000: 28})


def unit_command(root: Path, unit: str, key: str) -> list[str]:
    """Return the one command a written unit file sets for a key, split as systemd splits a plain command line."""
    lines = [line.removeprefix(key) for line in read_lines(root / "systemd" / unit) if line.startswith(key)]
    if len(lines) != 1:
        raise CheckFailed(f"{unit} must set {key} once")
    return lines[0].split()


def parsed_unit(root: Path, unit: str) -> dict[str, dict[str, list[str]]]:
    """Read a written unit and its drop-ins the way systemd does: each directive only in the section that defines it."""
    sections: dict[str, dict[str, list[str]]] = systemd_model.read_unit(root / "systemd", unit, {}, [])
    return sections


def unit_values(root: Path, unit: str, section: str, key: str) -> list[str]:
    """Return the values of one directive as systemd reads them, or none when the section does not define it."""
    return parsed_unit(root, unit).get(section, {}).get(key, [])


def check_unit_sections(evidence: Evidence, root: Path) -> None:
    """Require every written unit to keep each directive in its own section and the dependencies to read as intended."""
    step = evidence.report["steps"][-1]
    guard = str(root / BOOT_PATHS["guard_script"])
    firewall = "platform_imds_guard.service"
    evidence.check(step, "units_have_no_misplaced_directive", not set(read_lines(root / "state" / "systemd_warnings.log")))
    evidence.check(
        step,
        "guard_unit_dependencies_in_unit_section",
        unit_values(root, firewall, "Unit", "PartOf") == ["nftables.service"]
        and unit_values(root, firewall, "Unit", "ReloadPropagatedFrom") == ["nftables.service"]
        and unit_values(root, firewall, "Unit", "After") == ["nftables.service"]
        and unit_values(root, firewall, "Unit", "Before") == ["docker.service", "ecs.service"],
    )
    evidence.check(
        step,
        "guard_unit_commands_in_service_section",
        unit_values(root, firewall, "Service", "Type") == ["oneshot"]
        and unit_values(root, firewall, "Service", "RemainAfterExit") == ["yes"]
        and unit_values(root, firewall, "Service", "ExecStart") == [f"{guard} apply"],
    )
    scratch = str(root / "data" / "job_scratch")
    for name in ("docker.service", "ecs.service"):
        evidence.check(
            step,
            f"{name.removesuffix('.service')}_requires_the_guard",
            unit_values(root, name, "Unit", "Requires") == [firewall]
            and unit_values(root, name, "Unit", "After") == [firewall]
            and unit_values(root, name, "Service", "ExecStartPre")[:1] == [f"{guard} apply"]
            and not unit_values(root, name, "Service", "Requires"),
        )
        evidence.check(
            step,
            f"{name.removesuffix('.service')}_requires_the_scratch_mount",
            unit_values(root, name, "Unit", "RequiresMountsFor") == [scratch]
            and unit_values(root, name, "Service", "ExecStartPre")[1:] == [f"{root / 'tools' / 'mountpoint'} -q {scratch}"],
        )
    evidence.check(
        step,
        "timer_directives_in_timer_section",
        unit_values(root, "platform_imds_watch.timer", "Timer", "OnUnitActiveSec") == ["10s"]
        and unit_values(root, "platform_imds_watch.timer", "Install", "WantedBy") == ["timers.target"],
    )


def restart_firewall(evidence: Evidence, root: Path, environment: dict[str, str], label: str) -> list[str]:
    """Start the ECS agent as the image does after boot, restart the firewall service and return what happened in order."""
    tools = root / "tools"
    state = root / "state"
    step, result = evidence.run(f"{label}_start_agent", [str(tools / "systemctl"), "start", "ecs.service"], root, environment)
    evidence.check(
        step, "docker_and_agent_running", result.returncode == 0 and {"docker.service", "ecs.service"} <= set(json.loads((state / "active.json").read_text()))
    )
    (state / "events.log").write_text("", encoding="utf-8")
    step, result = evidence.run(f"{label}_restart_firewall", [str(tools / "systemctl"), "restart", "nftables.service"], root, environment)
    evidence.check(step, "restart_succeeded", result.returncode == 0)
    return read_lines(state / "events.log")


def run_firewall_cases(evidence: Evidence, root: Path, environment: dict[str, str]) -> None:
    """After a successful boot, reload, flush and restart the firewall and restart Docker and the ECS agent."""
    tools = root / "tools"
    state = root / "state"
    check_unit_sections(evidence, root)
    events = restart_firewall(evidence, root, environment, "dependency")
    step = evidence.report["steps"][-1]
    step["events"] = [evidence.redact(line) for line in events]
    removed = [index for index, line in enumerate(events) if line.startswith("rule_removed")]
    stopped = [events.index(f"stop {unit}") for unit in ("ecs.service", "docker.service") if f"stop {unit}" in events]
    evidence.check(step, "containers_stopped_with_the_firewall", len(stopped) == 2 and events.index("stop platform_imds_guard.service") > max(stopped))
    evidence.check(
        step,
        "containers_stopped_before_the_rule_went",
        bool(removed) and all(events[index].endswith("containers_running=none") for index in removed) and max(stopped) < min(removed),
    )
    loaded = events.index("rule_loaded") if "rule_loaded" in events else len(events)
    evidence.check(
        step,
        "containers_started_after_the_rule_returned",
        all(f"start {unit}" in events and events.index(f"start {unit}") > loaded for unit in ("docker.service", "ecs.service")),
    )
    evidence.check(step, "containers_running_again", {"docker.service", "ecs.service"} <= set(json.loads((state / "active.json").read_text())))
    check_metadata_isolation(evidence, root, environment, "after_firewall_restart")

    check_metadata_isolation(evidence, root, environment, "after_boot")
    reload_file = root / "nftables_reload.nft"
    reload_file.write_text(f'flush ruleset\ninclude "{root / BOOT_PATHS["nftables_config"]}"\n', encoding="utf-8")
    step, result = evidence.run("nftables_include_reload", [str(tools / "nft"), "-f", str(reload_file)], root, environment)
    evidence.check(step, "reload_succeeded", result.returncode == 0)
    check_metadata_isolation(evidence, root, environment, "after_nftables_reload")
    (state / "events.log").write_text("", encoding="utf-8")
    step, result = evidence.run("nftables_service_reload", [str(tools / "systemctl"), "reload", "nftables.service"], root, environment)
    events = read_lines(state / "events.log")
    evidence.check(
        step,
        "reload_reaches_the_guard_and_stops_nothing",
        result.returncode == 0 and "reload platform_imds_guard.service" in events and not any(line.startswith(("stop ", "rule_removed")) for line in events),
    )
    check_metadata_isolation(evidence, root, environment, "after_firewall_service_reload")

    watch = unit_command(root, "platform_imds_watch.service", "ExecStart=")
    for restart in ("docker.service", "ecs.service", None):
        step, result = evidence.run(f"flush_before_{restart or 'timer'}", [str(tools / "nft"), "flush", "ruleset"], root, environment)
        evidence.check(
            step, "rule_removed", result.returncode == 0 and probe_metadata(evidence, root, environment, f"flushed_before_{restart or 'timer'}", 50000) == 0
        )
        command = [str(tools / "systemctl"), "restart", restart] if restart else watch
        step, result = evidence.run(f"restart_{restart}" if restart else "timer_check_restores_rule", command, root, environment)
        evidence.check(step, "rule_loaded_before_start", result.returncode == 0)
        check_metadata_isolation(evidence, root, environment, f"after_{restart or 'timer'}")
    evidence.check(evidence.report["steps"][-1], "timer_stopped_nothing", not any(line.startswith("stop ") for line in read_lines(state / "systemctl.log")))

    failing = {**environment, "BOOT_NFT_FAIL": "1"}
    for restart in ("docker.service", "ecs.service"):
        evidence.run(f"flush_before_failed_{restart}", [str(tools / "nft"), "flush", "ruleset"], root, environment)
        step, result = evidence.run(f"restart_{restart}_without_rule", [str(tools / "systemctl"), "restart", restart], root, failing)
        evidence.check(step, "start_refused", result.returncode != 0 and "Could not load the metadata firewall rule." in result.stderr)
    step, result = evidence.run("timer_check_cannot_restore_rule", watch, root, failing)
    evidence.check(step, "timer_failed", result.returncode != 0 and "stopping the ECS agent and Docker" in result.stderr)
    evidence.check(step, "containers_stopped", read_lines(state / "systemctl.log")[-1].split()[:3] == ["stop", "ecs.service", "docker.service"])


def run_job_table_loss_case(evidence: Evidence, root: Path, environment: dict[str, str]) -> None:
    """Delete the job firewall table alone: the timer check must notice it although the metadata table remains, and load both again."""
    tools = root / "tools"
    nft = str(tools / "nft")
    watch = unit_command(root, "platform_imds_watch.service", "ExecStart=")
    # The firewall cases end with both tables gone, so the timer check loads them first.
    step, result = evidence.run("both_tables_loaded_before_job_table_loss", watch, root, environment)
    evidence.check(step, "both_tables_loaded", result.returncode == 0)
    step, result = evidence.run("job_table_deleted_alone", [nft, "delete", "table", "inet", "platform_jobs"], root, environment)
    evidence.check(step, "job_table_deleted", result.returncode == 0)
    step, result = evidence.run("job_table_absent", [nft, "list", "table", "inet", "platform_jobs"], root, environment)
    evidence.check(step, "job_table_listed_as_missing", result.returncode != 0)
    step, result = evidence.run("metadata_table_remains", [nft, "list", "table", "inet", "platform_imds"], root, environment)
    evidence.check(step, "metadata_table_still_listed", result.returncode == 0)
    step, result = evidence.run("timer_check_after_job_table_loss", watch, root, environment)
    evidence.check(step, "timer_noticed_the_missing_job_table", result.returncode == 0 and "loading the rule again" in result.stderr)
    step, result = evidence.run("job_table_restored", [nft, "list", "table", "inet", "platform_jobs"], root, environment)
    evidence.check(step, "job_table_listed_again", result.returncode == 0 and "table inet platform_jobs {" in result.stdout)
    check_metadata_isolation(evidence, root, environment, "after_job_table_restored")


def run_later_start_cases(evidence: Evidence, root: Path, environment: dict[str, str]) -> None:
    """A later boot where the scratch volume did not mount (its fstab line is nofail): neither Docker nor the ECS agent may start."""
    tools = root / "tools"
    state = root / "state"
    mounts = state / "mounts"
    scratch = str(root / "data" / "job_scratch")
    step, result = evidence.run("later_start_stop_containers", [str(tools / "systemctl"), "stop", "ecs.service", "docker.service"], root, environment)
    evidence.check(
        step, "containers_stopped", result.returncode == 0 and not {"docker.service", "ecs.service"} & set(json.loads((state / "active.json").read_text()))
    )
    mounts.write_text("".join(line + "\n" for line in read_lines(mounts) if line != scratch), encoding="utf-8")
    for unit in ("docker.service", "ecs.service"):
        step, result = evidence.run(
            f"later_start_{unit.removesuffix('.service')}_without_scratch", [str(tools / "systemctl"), "start", unit], root, environment
        )
        active = set(json.loads((state / "active.json").read_text()))
        evidence.check(step, "start_refused", result.returncode != 0 and scratch in result.stderr)
        evidence.check(step, "docker_and_agent_not_running", not {"docker.service", "ecs.service"} & active)
    mounts.write_text(mounts.read_text(encoding="utf-8") + scratch + "\n", encoding="utf-8")
    step, result = evidence.run("later_start_with_scratch", [str(tools / "systemctl"), "start", "ecs.service"], root, environment)
    evidence.check(
        step,
        "docker_and_agent_start_once_scratch_is_mounted",
        result.returncode == 0 and {"docker.service", "ecs.service"} <= set(json.loads((state / "active.json").read_text())),
    )


def run_planted_dependency_defect(evidence: Evidence, root: Path, environment: dict[str, str]) -> None:
    """Prove the dependency checks catch the review's defect: Requires= in [Service] is reported and leaves containers running while the rule is gone."""
    state = root / "state"
    warnings = set(read_lines(state / "systemd_warnings.log"))
    step = evidence.report["steps"][-1]
    evidence.check(
        step,
        "misplaced_directive_reported",
        any("Unknown key name 'Requires' in section 'Service'" in line for line in warnings)
        and not warnings.isdisjoint({line for line in warnings if "docker.service.d" in line}),
    )
    evidence.check(step, "misplaced_directive_is_not_a_dependency", not unit_values(root, "docker.service", "Unit", "Requires"))
    events = restart_firewall(evidence, root, environment, "planted")
    step = evidence.report["steps"][-1]
    step["events"] = [evidence.redact(line) for line in events]
    unsafe = [line for line in events if line.startswith("rule_removed") and not line.endswith("containers_running=none")]
    evidence.check(step, "containers_keep_running_while_the_rule_is_gone", bool(unsafe))
    stopped = [unit_name for unit_name in ("docker.service", "ecs.service") if f"stop {unit_name}" in events]
    evidence.check(step, "firewall_restart_did_not_stop_the_containers", not stopped)


def boot_host(
    evidence: Evidence,
    bash: str,
    name: str,
    template: str,
    stub_overrides: dict[str, str],
    case_environment: dict[str, str],
    gnu_timeout: str,
    console: str = "file",
    exit_grace: float = CONSOLE_EXIT_GRACE,
    seed_files: dict[str, str] | None = None,
    plant_reader: bool = False,
) -> tuple[Path, dict[str, str], dict[str, Any], Any]:
    """Run the boot script once in its own temporary host root and return the root, the stand-in environment, the step and the result.

    The step records ``console_copy``: what the runner saw of the script's console copy within ``exit_grace`` seconds after the script exited, while
    the launch session was still open. The step's duration is the script's own.
    """
    root = evidence.temporary / name
    script = prepare_host_root(root, template, stub_overrides, console, seed_files)
    environment = {
        "PATH": f"{root / 'tools'}:/usr/bin:/bin",
        "BOOT_TIMEOUT_LOG": str(root / "deadlines.log"),
        # Five seconds, not two: a stand-in step that is not stalled can take over two seconds when the full local CI loads the Mac.
        "BOOT_TIMEOUT_CAP": "5",
        "BOOT_GRACE_CAP": "1",
        "BOOT_GNU_TIMEOUT": gnu_timeout,
        "BOOT_STATE": str(root / "state"),
        "BOOT_SYSTEMD": str(root / "systemd"),
        "BOOT_SYSTEMD_RUNTIME": str(root / BOOT_RUNTIME_UNITS),
        "BOOT_SYSTEMD_VENDOR": str(root / BOOT_VENDOR_UNITS),
        "BOOT_HOST_ROOT": str(root),
        "BOOT_IDS": json.dumps(BOOT_IDS),
        "BOOT_TOKEN": BOOT_METADATA_SENTINEL,
        "BOOT_DATA_VOLUME_NAME": BOOT_VALUES["data_volume_name"],
        "BOOT_SCRATCH_VOLUME_NAME": BOOT_VALUES["scratch_volume_name"],
        "BOOT_ADDRESS_NAME": BOOT_VALUES["address_name"],
        "BOOT_INTERFACE_NAME": BOOT_VALUES["interface_name"],
        "BOOT_INTERFACE_ADDRESS": BOOT_INTERFACE_ADDRESS,
        "BOOT_PRIMARY_MAC": BOOT_PRIMARY_MAC,
        "BOOT_PRIMARY_INTERFACE": BOOT_PRIMARY_INTERFACE,
        "BOOT_PROJECT_TAG": BOOT_VALUES["project_tag"],
        "BOOT_NFTABLES_CONFIG": str(root / BOOT_PATHS["nftables_config"]),
        "BOOT_STATE_INITIAL": "nftables.service",
    }
    hold, exited, released = root / "hold_session.sh", root / "script_exited", root / "session_released"
    hold.write_text(BOOT_SESSION_HOLD, encoding="utf-8")
    command = [bash, str(hold), str(script), str(exited), str(released)]
    started = time.monotonic()
    observation: dict[str, Any] | None = None
    script_seconds = exited_at = 0.0
    # A test seam: a reader on the console pipe lets the console copy finish, so the blocked-writer condition of a planted console wait does not hold.
    reader = os.open(root / BOOT_PATHS["console_device"], os.O_RDONLY | os.O_NONBLOCK) if plant_reader else None
    watch = ConsoleWatch(root) if console == "fifo" else None
    with LaunchPool(max_workers=1) as pool:
        run = pool.submit(evidence.run, name, command, root, {**environment, **case_environment})
        try:
            while not run.done() and not exited.exists() and time.monotonic() - started < BOOT_RUN_LIMIT:
                if watch is not None:
                    watch.sample()
                time.sleep(0.05)
            if exited.exists():
                exited_at = time.monotonic()
                script_seconds = exited_at - started
                if watch is not None:
                    watch.sample()
                observation = observe_console_copy(root, exit_grace)
                if watch is not None and observation["running"] is False:
                    watch.copy_ended_by(exited_at)
        finally:
            released.touch()
            if reader is not None:
                os.close(reader)
        step, result = run.result()
    if observation is None:
        raise CheckFailed(f"{name}: the boot script did not exit within {BOOT_RUN_LIMIT} seconds")
    step["console_copy"] = observation
    step["duration_seconds"] = round(script_seconds, 6)
    if watch is not None:
        step["console_watch"] = watch.record()
    # Only the wait after the stop request is the console's: the steps before it take longer on a loaded machine.
    waited = script_seconds if watch is None or watch.stop_at is None else exited_at - watch.stop_at
    step["console_wait_seconds"] = round(max(0.0, waited), 6)
    return root, environment, step, result


class ProcessInspectionError(Exception):
    """The state of a process could not be read, which is not the same as the process being gone."""


def process_gone(pid: int) -> bool:
    """Return True when a signal to the process finds no such process; a process of another user still counts as present."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def process_state(pid: int) -> str | None:
    """Return the state letters of the process, or None when its absence is confirmed; raise when it cannot be told either way.

    A process can exit between the first signal check and the ``ps`` query, so every unsuccessful query is followed by a second signal check, and the
    error is raised only while the process is still present.
    """
    if process_gone(pid):
        return None
    try:
        result = run_command("ps", ["-o", "stat=", "-p", str(pid)], timeout=30)
    except (OSError, TimeoutExpired) as error:
        if process_gone(pid):
            return None
        raise ProcessInspectionError(f"ps did not run: {type(error).__name__}") from None
    state = result.stdout.strip()
    if result.returncode == 0 and state:
        return state
    if process_gone(pid):
        return None
    detail = result.stderr.strip() or f"exit status {result.returncode} with no output"
    raise ProcessInspectionError(f"ps cannot read process {pid} and the signal check still finds it: {detail}")


def copy_process_running(pid: int, grace_seconds: float) -> bool:
    """Return True when the process is still running ``grace_seconds`` after the boot script exited.

    The script sends KILL to a copy stuck on the console and exits at once, so the kernel finishes the copy after the script, and a copy that
    has ended stays listed as a zombie until its new parent collects it. Neither is a leftover: poll until the process is gone or a zombie.
    Only a confirmed absence or a zombie ends the poll. A process that cannot be inspected raises ``ProcessInspectionError``.
    """
    deadline = time.monotonic() + grace_seconds
    while True:
        state = process_state(pid)
        if state is None or state.startswith("Z"):
            return False
        if time.monotonic() >= deadline:
            return True
        time.sleep(0.05)


def console_copy_pid(log: str) -> int | None:
    """Return the process number that the boot script's first log line names for its console copy, or None when the log names none."""
    found = re.search(r"\(process (\d+)\)", log)
    return None if found is None else int(found.group(1))


class ConsoleWatch:
    """Watch, while a boot script runs, whether its console copy is blocked on a pipe that nobody reads.

    A planted console wait only means something while the copy stays blocked on its write until the script's own limit ends it. A reader on the pipe
    or a copy that ended on its own removes the delay, so the case would then miss the defect it plants. ``blocked_writer_problems`` names each such difference.
    """

    def __init__(self, root: Path) -> None:
        self.pipe = root / BOOT_PATHS["console_device"]
        self.log = root / BOOT_PATHS["log_file"]
        self.stop_file = root / f"{BOOT_PATHS['log_file']}.stop"
        self.pid: int | None = None
        self.stop_at: float | None = None
        self.alive_at_stop: bool | None = None
        self.gone_after_stop: float | None = None
        self.reader_seen = False
        self.samples = 0

    def has_reader(self) -> bool:
        """Whether some process holds the pipe open for reading: a write open that does not wait fails with ENXIO when none does."""
        try:
            descriptor = os.open(self.pipe, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            if error.errno == errno.ENXIO:
                return False
            raise
        os.close(descriptor)
        return True

    def sample(self) -> None:
        """Take one reading: the copy's process number once the log names it, the reader check and the copy's life since the script's stop request."""
        self.samples += 1
        if self.pid is None:
            self.pid = console_copy_pid("\n".join(read_lines(self.log)))
        stopping = self.stop_file.exists()
        if stopping and self.stop_at is None:
            self.stop_at = time.monotonic()
            self.alive_at_stop = None if self.pid is None else not process_gone(self.pid)
        if self.has_reader():
            self.reader_seen = True
        if self.stop_at is not None and self.pid is not None and self.gone_after_stop is None and process_gone(self.pid):
            self.gone_after_stop = time.monotonic() - self.stop_at

    def copy_ended_by(self, moment: float) -> None:
        """Note that the copy had ended by MOMENT, the exit of the script that waits for it, when no reading saw it end."""
        if self.stop_at is not None and self.gone_after_stop is None:
            self.gone_after_stop = max(0.0, moment - self.stop_at)

    def record(self) -> dict[str, Any]:
        """What the watch saw, for the step's evidence."""
        return {
            "samples": self.samples,
            "pid": self.pid,
            "reader_seen": self.reader_seen,
            "stop_seen": self.stop_at is not None,
            "copy_alive_at_stop": self.alive_at_stop,
            "copy_ended_seconds_after_stop": None if self.gone_after_stop is None else round(self.gone_after_stop, 3),
        }


def blocked_writer_problems(watch: dict[str, Any], blocked_seconds: float) -> list[str]:
    """Each way the watch record shows that the console copy was not blocked on its write for the ``blocked_seconds`` that a planted console wait needs."""
    found = []
    if watch["reader_seen"]:
        found.append("a process held the console pipe open for reading, so the copy was not blocked")
    if not watch["stop_seen"]:
        found.append("the script never asked the console copy to stop while the watch ran")
    elif not watch["copy_alive_at_stop"]:
        found.append("the console copy was already gone when the script asked it to stop")
    elif watch["copy_ended_seconds_after_stop"] is not None and watch["copy_ended_seconds_after_stop"] < blocked_seconds:
        ended = watch["copy_ended_seconds_after_stop"]
        found.append(f"the console copy ended {ended:.1f} seconds after the stop request, before the {blocked_seconds:g} seconds of the wait")
    return found


def require_blocked_writer(step: dict[str, Any]) -> None:
    """Stop the suite as a setup error, never as a missed defect, when the console copy was not blocked for as long as the planted wait needs."""
    problems = blocked_writer_problems(step["console_watch"], CONSOLE_FLUSH_LIMIT)
    step["assertions"].append({"name": "console_copy_blocked_for_the_planted_wait", "passed": not problems})
    if problems:
        step["not_run"] = problems
        raise CheckFailed(
            f"{step['name']}: not run, because the blocked-writer condition did not hold ({'; '.join(problems)}). This is a setup error, not a missed defect"
        )


def observe_console_copy(root: Path, exit_grace: float) -> dict[str, Any]:
    """Look at the console copy of a boot script that has just exited; call it while the script's launch session is still open.

    Returns the copy's process number, whether it still ran after ``exit_grace`` seconds (None when that could not be told) and the inspection error.
    A copy that is not confirmed gone is ended here.
    """
    pid = console_copy_pid("\n".join(read_lines(root / BOOT_PATHS["log_file"])))
    observation: dict[str, Any] = {"pid": pid, "running": None, "error": None}
    if pid is None:
        return observation
    try:
        observation["running"] = copy_process_running(pid, exit_grace)
    except ProcessInspectionError as error:
        observation["error"] = str(error)
    if observation["running"] is not False:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    return observation


def console_copy_problems(root: Path, returncode: int | None, console_wait: float, message: str | None, flush_limit: float, copy: dict[str, Any]) -> list[str]:
    """Compare what the boot script wrote to the log with what reached the console; return one sentence per difference.

    A boot with a console that cannot be read passes ``flush_limit`` only; every other boot passes the whole comparison.
    """
    problems = []
    log = read_lines(root / BOOT_PATHS["log_file"])
    text = "\n".join(log)
    if console_copy_pid(text) is None:
        problems.append("the log does not name the console copy process")
    elif copy["error"] is not None:
        problems.append(f"the console copy process could not be inspected after the script exited: {copy['error']}")
    elif copy["running"]:
        problems.append("the console copy process was still running after the script exited")
    if console_wait >= flush_limit:
        problems.append(f"the wait for the console took {console_wait:.1f} seconds, not under {flush_limit} seconds")
    if BOOT_METADATA_SENTINEL in text or "AssociationId" in text or '"State"' in text:
        problems.append("a token or AWS CLI output reached the log")
    console_path = root / BOOT_PATHS["console_device"]
    if not console_path.is_file():
        return problems
    console = read_lines(console_path)
    if BOOT_METADATA_SENTINEL in "\n".join(console) or "AssociationId" in "\n".join(console) or '"State"' in "\n".join(console):
        problems.append("a token or AWS CLI output reached the console")
    if any(not line.startswith(CONSOLE_PREFIX) for line in console):
        problems.append("a console line lacks the prefix")
    if [line.removeprefix(CONSOLE_PREFIX) for line in console] != log:
        problems.append("the console lines differ from the log lines")
    final = console[-1] if console else ""
    if returncode == 0:
        if "finished: every step succeeded and ECS_CLUSTER is written" not in final:
            problems.append("the last console line does not report success")
        if any("FAILED" in line for line in console):
            problems.append("a successful boot reports a failure")
    else:
        if f"FAILED: exit status {returncode} " not in final:
            problems.append("the last console line does not report the failure and its exit status")
        if any("finished: every step succeeded" in line for line in console):
            problems.append("a failed boot reports success")
    if message is not None and not any(message in line for line in console):
        problems.append("the failure reason is not on the console")
    if message is not None and " did not finish within" in message:
        step = message.split(" did not finish within")[0]
        started = [index for index, line in enumerate(console) if f"starting: {step} " in line]
        if not started:
            problems.append("the console does not name the step that stalled")
    return problems


def planted_console_wait(template: str) -> str:
    """Plant a console wait of 15 seconds, over the flush limit, in place of the script's 4."""
    return replace_once(template, "console_flush_seconds=4", "console_flush_seconds=15")


def kill_the_copy_late(template: str) -> str:
    """Plant a copy that ends one second after the boot script has exited, as a KILL does when the kernel is slow to finish it."""
    short = replace_once(template, "console_flush_seconds=4", "console_flush_seconds=1")
    return replace_once(
        short, '      kill -KILL "$copy_pid" 2>/dev/null || :\n      break', '      { sleep 1; kill -KILL "$copy_pid"; } 2>/dev/null &\n      break'
    )


def boot_slowly(template: str) -> str:
    """Plant a boot whose steps take seven seconds longer, as on a loaded machine: with the console wait it is over the flush limit as a whole."""
    return replace_once(template, "console_flush_seconds=4", f"console_flush_seconds=4\nsleep {SLOW_BOOT_SECONDS}")


HELD_STEP = 'step "Writing the core dump settings"'


def write_a_step_to_the_console(template: str) -> str:
    """Plant a step that writes to the console itself, not through the copy process: a console that never accepts a write then holds the boot."""
    return replace_once(template, f"{HELD_STEP}\n", f'{HELD_STEP}\nprintf \'%s\\n\' "$current_step" >>"$console_device"\n')


def check_a_step_held_by_the_console(evidence: Evidence, bash: str, template: str, gnu_timeout: str) -> None:
    """A boot whose step waits for the console must fail at the limit of the whole run, however fast the machine is: the console never lets the step end."""
    name = "boot_with_a_step_held_by_the_console"
    with contextlib.suppress(CheckFailed):
        boot_host(evidence, bash, name, write_a_step_to_the_console(template), {}, {}, gnu_timeout, "fifo")
    step = evidence.report["steps"][-1]
    lines = read_lines(evidence.temporary / name / BOOT_PATHS["log_file"])
    evidence.check(step, "the_run_ended_at_its_limit", step["name"] == name and step.get("timed_out") is True)
    evidence.check(step, "the_boot_stopped_at_the_held_step", lines[-1:] != [] and lines[-1].endswith("Writing the core dump settings"))


def end_the_copy_as_the_script_exits(template: str) -> str:
    """Plant a console copy that ends one second after the stop request, just before the script exits, so no reading falls between the two."""
    return replace_once(
        planted_console_wait(template), '  : >"$stop_file" || return 0\n', '  : >"$stop_file" || return 0\n  sleep 1\n  kill -KILL "$copy_pid"\n  return 0\n'
    )


def run_console_copy_cases(evidence: Evidence, bash: str, template: str, gnu_timeout: str) -> None:
    """A console that cannot be opened or never accepts a write must not stop or hold the boot; each planted defect must be reported."""
    for name, console, change in (
        ("boot_console_not_writable", "directory", None),
        ("boot_console_blocks", "fifo", None),
        ("boot_console_blocks_after_a_slow_boot", "fifo", boot_slowly),
        # The kernel finishes a KILL after the signal is sent, so on a loaded machine the copy can end well after the script: that is not a leftover.
        ("boot_console_copy_ends_after_the_script", "fifo", kill_the_copy_late),
    ):
        root, _, step, result = boot_host(evidence, bash, name, template if change is None else change(template), {}, {}, gnu_timeout, console)
        problems = console_copy_problems(root, result.returncode, step["console_wait_seconds"], None, CONSOLE_FLUSH_LIMIT, step["console_copy"])
        step["console_problems"] = problems
        evidence.check(step, "boot_succeeded", result.returncode == 0)
        evidence.check(step, "console_problems_none", not problems)
        evidence.check(
            step, "cluster_joined_last", (root / "ecs.config").read_text(encoding="utf-8").rstrip("\n").endswith(f"ECS_CLUSTER={BOOT_VALUES['cluster_name']}")
        )
    planted = {
        "boot_with_console_copy_not_flushed": (
            "the last console line does not report success",
            lambda text: replace_once(text, "  stop_console_copy\n}", '  kill -KILL "$copy_pid" 2>/dev/null || :\n}'),
            "file",
            {},
            {},
        ),
        "boot_with_console_copy_left_running": (
            "the console copy process was still running after the script exited",
            lambda text: replace_once(text, "  stop_console_copy\n}", "  :\n}"),
            "file",
            {},
            {},
        ),
        "boot_with_unprefixed_console": (
            "a console line lacks the prefix",
            lambda text: replace_once(text, 'console_prefix="platform_boot:"', 'console_prefix=""'),
            "file",
            {},
            {},
        ),
        "boot_with_aws_output_on_console": (
            "a token or AWS CLI output reached the log",
            lambda text: replace_once(text, "--allow-reassociation >/dev/null", "--allow-reassociation"),
            "file",
            {},
            {},
        ),
        "boot_with_token_on_console": (
            "a token or AWS CLI output reached the log",
            lambda text: replace_once(
                text,
                '|| { echo "The instance ID could not be read."; exit 1; }',
                '|| { echo "The instance ID could not be read."; exit 1; }\nlog "token $token"',
            ),
            "file",
            {},
            {},
        ),
        "boot_with_console_wait_unbounded": (
            "the wait for the console took",
            planted_console_wait,
            "fifo",
            {},
            {},
        ),
        "boot_with_success_after_failure": (
            "a failed boot reports success",
            lambda text: replace_once(text, 'if [ "$status" -eq 0 ]; then\n    log "finished', 'if true; then\n    log "finished'),
            "file",
            {},
            {"BOOT_VOLUME_RESULT": ""},
        ),
        "boot_with_no_step_markers": (
            "the console does not name the step that stalled",
            lambda text: replace_once(text, '  log "starting: $step (limit $seconds seconds)"\n', ""),
            "file",
            {"mount": STALL},
            {},
        ),
    }
    for name, (expected, change, console, stub_overrides, case_environment) in planted.items():
        # A copy that is planted to run forever needs one second, not the whole grace, to be told from one that is still ending.
        grace = 1.0 if name == "boot_with_console_copy_left_running" else CONSOLE_EXIT_GRACE
        root, _, step, result = boot_host(evidence, bash, name, change(template), stub_overrides, case_environment, gnu_timeout, console, grace)
        stalled = "Mounting the data volume did not finish within 120 seconds." if "mount" in stub_overrides else None
        problems = console_copy_problems(root, result.returncode, step["console_wait_seconds"], stalled, CONSOLE_FLUSH_LIMIT, step["console_copy"])
        step["console_problems"] = problems
        if name == "boot_with_console_wait_unbounded":
            require_blocked_writer(step)
        evidence.check(step, "planted_console_defect_is_reported", any(expected in problem for problem in problems))
    check_a_step_held_by_the_console(evidence, bash, template, gnu_timeout)
    # The condition itself: with a reader on the pipe the same planted script ends early, and the watch must say that the wait was not tested.
    root, _, step, _ = boot_host(
        evidence, bash, "boot_with_console_wait_unbounded_and_a_reader", planted_console_wait(template), {}, {}, gnu_timeout, "fifo", plant_reader=True
    )
    watch = step["console_watch"]
    evidence.check(step, "reader_on_the_pipe_is_seen", watch["reader_seen"])
    evidence.check(step, "the_wait_was_not_served", step["console_wait_seconds"] < CONSOLE_FLUSH_LIMIT)
    evidence.check(step, "blocked_writer_condition_is_reported_unmet", bool(blocked_writer_problems(watch, CONSOLE_FLUSH_LIMIT)))
    # The same without a reader: the copy ends on its own, so close to the script's exit that no reading during the run shows it.
    _, _, step, _ = boot_host(
        evidence, bash, "boot_with_console_wait_unbounded_and_a_copy_that_ends", end_the_copy_as_the_script_exits(template), {}, {}, gnu_timeout, "fifo"
    )
    evidence.check(step, "the_wait_was_not_served", step["console_wait_seconds"] < CONSOLE_FLUSH_LIMIT)
    evidence.check(step, "blocked_writer_condition_is_reported_unmet", bool(blocked_writer_problems(step["console_watch"], CONSOLE_FLUSH_LIMIT)))
    run_boot_interrupt_cases(evidence, bash, gnu_timeout)


def boot_interrupt_result(evidence: Evidence, bash: str, gnu_timeout: str, mode: str, plant: str = "") -> dict[str, Any]:
    """Run BOOT_INTERRUPT_RUNNER, which interrupts a stalled boot run, and return what it recorded (empty when it never came back to its caller)."""
    folder = evidence.temporary / f"boot_interrupt_{mode}_{plant or 'unplanted'}"
    folder.mkdir()
    runner = folder / "runner.py"
    runner.write_text(BOOT_INTERRUPT_RUNNER, encoding="utf-8")
    arguments = ["-B", str(runner), str(REPO_ROOT), str(folder), mode, plant, bash, gnu_timeout, BOOT_STALL_WITH_PID]
    # A runner that never comes back (the defect) is stopped, with its session and everything in it, when this deadline passes.
    with contextlib.suppress(TimeoutExpired):
        run_command(sys.executable, arguments, cwd=REPO_ROOT, env=evidence.environment, timeout=BOOT_INTERRUPT_STALL_CAP + BOOT_SURVIVOR_CANCEL_WAIT + 12)
    path = folder / "result.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def pid_gone(pid: int | None) -> bool:
    """Return True when the process is confirmed gone or is a zombie; a missing process number is not a proof."""
    if pid is None:
        return False
    try:
        state = process_state(pid)
    except ProcessInspectionError:
        return False
    return state is None or state.startswith("Z")


def boot_interrupt_checks(result: dict[str, Any], mode: str) -> dict[str, bool]:
    """Return what an interrupt of the stalled boot run must show, by name; every value is True when the run behaved as required."""
    sent, returned = result.get("interrupt_sent_at"), result.get("returned_at")
    if mode == "survivor":
        return {
            "unconfirmed_stop_reaches_the_caller": result.get("raised") == "LaunchesNotStopped",
            "message_names_the_cause": "not confirmed" in result.get("message", ""),
        }
    return {
        "interrupt_reaches_the_caller": result.get("raised") == "KeyboardInterrupt",
        "interrupt_returns_before_the_stalled_step_ends_on_its_own": sent is not None and returned is not None and returned - sent < BOOT_INTERRUPT_LIMIT,
        "stalled_script_step_gone_when_the_interrupt_returns": result.get("stalled_gone_at_return") is True,
        "console_copy_gone_when_the_interrupt_returns": result.get("copy_gone_at_return") is True,
        "stalled_script_step_gone_afterwards": pid_gone(result.get("stalled_pid")),
        "console_copy_gone_afterwards": pid_gone(result.get("copy_pid")),
    }


def run_boot_interrupt_cases(evidence: Evidence, bash: str, gnu_timeout: str) -> None:
    """An interrupt during the boot run must end the boot script and its console copy at once and an unconfirmed stop must reach the caller.

    Each case interrupts a run stalled in its mount step. Each planted run (a plain thread pool again, no cancellation, the worker error dropped)
    must fail the check that names its defect.
    """
    late = "interrupt_returns_before_the_stalled_step_ends_on_its_own"
    lost = "unconfirmed_stop_reaches_the_caller"
    cases = (
        ("boot_interrupt_stops_the_script_and_the_copy", "interrupt", "", ""),
        ("boot_interrupt_reports_an_unconfirmed_stop", "survivor", "", ""),
        ("boot_interrupt_with_plain_thread_pool_is_caught", "interrupt", "plain_executor", late),
        ("boot_interrupt_without_cancellation_is_caught", "interrupt", "no_cancellation", late),
        ("boot_interrupt_unconfirmed_stop_with_plain_thread_pool_is_caught", "survivor", "plain_executor", lost),
        ("boot_interrupt_with_the_worker_error_dropped_is_caught", "survivor", "worker_error_swallowed", lost),
    )
    for name, mode, plant, expected in cases:
        result = boot_interrupt_result(evidence, bash, gnu_timeout, mode, plant)
        checks = boot_interrupt_checks(result, mode)
        step: dict[str, Any] = {"name": name, "assertions": [], "interrupt_run": {key: evidence.redact(str(value)) for key, value in result.items()}}
        evidence.report["steps"].append(step)
        if plant:
            step["failed_checks"] = [check for check, passed in checks.items() if not passed]
            evidence.check(step, "planted_defect_is_caught", expected in step["failed_checks"])
            continue
        for check, passed in checks.items():
            evidence.check(step, check, passed)


def replace_once(text: str, old: str, new: str) -> str:
    """Plant a defect: replace one exact piece of the boot template, or stop the run when the template no longer holds it."""
    if text.count(old) != 1:
        raise CheckFailed(f"The boot template must hold this text once for the planted defect: {old[:60]!r}")
    return text.replace(old, new)


# Docker stops after a good boot and starts again while the timer's second read of docker0 is on its way: that read reports no bridge,
# and Docker is active when the timer asks.
BOOT_START_RACE_CASE = "boot_bridge_docker_start_completes_during_the_timer_read"
# Success cases that check the bridge rule and the Docker daemon file only, not the whole firewall chain.
BOOT_BRIDGE_PLAIN_CASES = {
    "boot_bridge_rule_dropped_when_the_address_comes_up",
    "boot_docker_exec_start_reset_removes_the_flag",
    "boot_rerun_changes_nothing",
    "boot_bridge_lost_after_boot",
    "boot_bridge_extra_address_after_boot",
    "boot_bridge_extra_address_listed_first",
    "boot_bridge_expected_address_secondary",
    "boot_bridge_other_subnet_after_docker_restart",
    BOOT_START_RACE_CASE,
}
# Files that exist on the image before boot, by case. Another bridge subnet reaches Docker through its environment file (a vendor unit that expands
# $DOCKER_NETWORK_OPTIONS), a vendor flag or the daemon file; a local drop-in that resets ExecStart= and starts Docker without the flag leaves the default.
BOOT_DOCKER_DAEMON_FILE = "etc/docker/daemon.json"
BOOT_DOCKER_ENVIRONMENT_FILE = "etc/sysconfig/docker-network"
BOOT_DOCKER_LOG_ONLY = '{"log-driver": "json-file"}\n'
BOOT_VENDOR_FLAG_UNIT = "[Service]\nExecStart=/usr/bin/dockerd --bip=10.99.0.1/16 -H fd://\n"
BOOT_SEED_FILES = {
    "boot_docker_subnet_from_an_environment_file": {
        f"{BOOT_VENDOR_UNITS}/docker.service": "[Service]\nEnvironmentFile=/etc/sysconfig/docker-network\n"
        "ExecStart=/usr/bin/dockerd -H fd:// $DOCKER_NETWORK_OPTIONS\n",
        BOOT_DOCKER_ENVIRONMENT_FILE: 'DOCKER_NETWORK_OPTIONS="--bip=10.99.0.1/16"\n',
        BOOT_DOCKER_DAEMON_FILE: BOOT_DOCKER_LOG_ONLY,
    },
    "boot_docker_subnet_from_a_vendor_flag": {f"{BOOT_VENDOR_UNITS}/docker.service": BOOT_VENDOR_FLAG_UNIT, BOOT_DOCKER_DAEMON_FILE: BOOT_DOCKER_LOG_ONLY},
    "boot_docker_subnet_from_the_daemon_file": {BOOT_DOCKER_DAEMON_FILE: '{"log-driver": "json-file", "bip": "10.99.0.1/16"}\n'},
    "boot_docker_exec_start_reset_removes_the_flag": {
        f"{BOOT_VENDOR_UNITS}/docker.service": BOOT_VENDOR_FLAG_UNIT,
        "systemd/docker.service.d/10_local.conf": "[Service]\nExecStart=\nExecStart=/usr/bin/dockerd -H fd://\n",
        BOOT_DOCKER_DAEMON_FILE: BOOT_DOCKER_LOG_ONLY,
    },
}
# Boots that must end before ECS joins because the real docker0 is wrong, never appears or its Docker does not start: nothing reaches the ECS configuration.
BOOT_BRIDGE_REFUSED_CASES = {
    "boot_docker_subnet_from_an_environment_file",
    "boot_docker_subnet_from_a_vendor_flag",
    "boot_docker_subnet_from_the_daemon_file",
    "boot_docker_never_starts",
    "boot_docker_bridge_never_appears",
    "boot_docker_bridge_late_success",
    "boot_docker_bridge_late_success_uncapped",
}
BOOT_RERUN_CASES = {"boot_rerun_changes_nothing"}
# A bridge that changes after a good boot, by case: the new content of the stand-in's docker0 file (empty removes the bridge), or None for a Docker restart
# that picks up another subnet from the vendor unit. The persistent guard must refuse each one while Docker runs.
BOOT_LIFECYCLE_CASES = {
    "boot_bridge_lost_after_boot": "",
    "boot_bridge_extra_address_after_boot": "172.17.0.1/16\n10.99.0.1/16\n",
    "boot_bridge_extra_address_listed_first": "10.99.0.1/16\n172.17.0.1/16\n",
    "boot_bridge_expected_address_secondary": "172.17.0.1/16 secondary\n",
    "boot_bridge_other_subnet_after_docker_restart": None,
}
# A read of docker0 that starts before the deadline and answers after it: reads one and two find no bridge and read three answers after 4.5 seconds.
BOOT_LATE_ANSWER = {"BOOT_DOCKER0_LATE_READ": "3", "BOOT_DOCKER0_ANSWER_SECONDS": "4.5"}
BOOT_BRIDGE_REFUSED_MESSAGE = "docker0 holds 10.99.0.1/16 instead of the required 172.17.0.1/16"


def bridge_rules(root: Path) -> list[str]:
    """Return the policy rules that the stand-in holds for the job bridge: the lines the boot script and the guard added."""
    return read_lines(root / "state" / "ip_rules")


def bridge_rule_problems(root: Path, log: str, name: str) -> list[str]:
    """Name what a boot that ended well did wrong with the job bridge: an empty list means the subnet is pinned and the rule is set once, in time and first."""
    problems: list[str] = []
    expected = [f"{BOOT_BRIDGE_RULE_PRIORITY}:\tfrom all to {BOOT_BRIDGE_SUBNET} lookup main"]
    if bridge_rules(root) != expected:
        problems.append(f"the rules are {bridge_rules(root)} instead of {expected}")
    if BOOT_BRIDGE_RULE_PRIORITY >= BOOT_NET_UTILS_PRIORITY:
        problems.append("the rule does not come before the rules of amazon-ec2-net-utils")
    daemon = root / BOOT_DOCKER_DAEMON_FILE
    if (daemon.read_text(encoding="utf-8") if daemon.exists() else None) != BOOT_SEED_FILES.get(name, {}).get(BOOT_DOCKER_DAEMON_FILE):
        problems.append("boot changed the Docker daemon file")
    docker0 = root / "state" / "docker0"
    if not docker0.exists() or docker0.read_text(encoding="utf-8") != BOOT_BRIDGE_ADDRESS:
        problems.append("docker0 does not hold the required address after the boot")
    marks = [log.find(text) for text in ("is up on", "Setting the routing rule for the job bridge", "Attaching the data volume")]
    if min(marks) < 0 or not marks[0] < marks[1] < marks[2]:
        problems.append("the rule was not set after the host address came up and before the volumes")
    later = [
        log.find(text)
        for text in ("Attaching the scratch volume", "starting: Starting Docker", "Checking the job bridge subnet", "Writing the ECS agent configuration")
    ]
    if min(later) < 0 or later != sorted(later):
        problems.append("Docker was not started and its bridge checked after the scratch mount and before the ECS configuration")
    return problems


def check_bridge_rule(evidence: Evidence, step: dict[str, Any], root: Path, log: str, name: str) -> None:
    """Require the bridge subnet pinned in the Docker daemon file and the routing rule in place after a good boot."""
    problems = bridge_rule_problems(root, log, name)
    step["bridge_rule_problems"] = problems
    evidence.check(step, "job_bridge_pinned_and_routed_before_the_volumes", not problems)


def run_rerun_case(evidence: Evidence, root: Path, environment: dict[str, str], bash: str) -> None:
    """Run the whole boot script a second time on the same host: it must succeed and leave the files, the rule and docker0 as they were."""
    state = root / "state"
    watched = {"fstab": root / "fstab", "rules": state / "ip_rules", "docker0": state / "docker0"}
    before = {name: path.read_bytes() for name, path in watched.items()}
    starts = read_lines(state / "events.log").count("start docker.service")
    step, result = evidence.run("boot_rerun_second_run", [bash, str(root / "host_boot.sh")], root, environment)
    log = (root / "boot.log").read_text(encoding="utf-8")
    config = read_lines(root / "ecs.config")
    evidence.check(step, "second_boot_succeeded", result.returncode == 0 and log.count("finished: every step succeeded") == 2)
    evidence.check(step, "files_rule_and_docker0_unchanged", {name: path.read_bytes() for name, path in watched.items()} == before)
    evidence.check(step, "one_bridge_rule", bridge_rules(root) == [f"{BOOT_BRIDGE_RULE_PRIORITY}:\tfrom all to {BOOT_BRIDGE_SUBNET} lookup main"])
    evidence.check(step, "docker_started_once", starts == 1 and read_lines(state / "events.log").count("start docker.service") == 1)
    evidence.check(step, "cluster_joined_last_again", config[-1] == f"ECS_CLUSTER={BOOT_VALUES['cluster_name']}")
    evidence.check(step, "daemon_file_not_created", not (root / BOOT_DOCKER_DAEMON_FILE).exists())


def run_bridge_lifecycle_case(evidence: Evidence, name: str, root: Path, environment: dict[str, str]) -> None:
    """Change the bridge after a good boot while Docker runs: the agent's pre-start guard must refuse, and the timer must request the visible stop."""
    state, tools = root / "state", root / "tools"
    guard = str(root / BOOT_PATHS["guard_script"])
    watch = unit_command(root, "platform_imds_watch.service", "ExecStart=")
    restart_agent = [str(tools / "systemctl"), "restart", "ecs.service"]
    refusal = "docker0 does not hold the required address"

    def agent_starts() -> int:
        return read_lines(state / "events.log").count("start ecs.service")

    step, result = evidence.run(f"{name}_agent_starts_on_the_good_bridge", restart_agent, root, environment)
    evidence.check(step, "agent_started", result.returncode == 0 and agent_starts() == 1)
    step, result = evidence.run(f"{name}_timer_accepts_the_good_bridge", watch, root, environment)
    evidence.check(step, "timer_quiet", result.returncode == 0 and not result.stderr)
    changed = BOOT_LIFECYCLE_CASES[name]
    if changed is None:
        (root / BOOT_VENDOR_UNITS).mkdir(exist_ok=True)
        (root / BOOT_VENDOR_UNITS / "docker.service").write_text(BOOT_VENDOR_FLAG_UNIT, encoding="utf-8")
        step, result = evidence.run(f"{name}_docker_restarted", [str(tools / "systemctl"), "restart", "docker.service"], root, environment)
        evidence.check(
            step,
            "restart_ended_in_the_agent_refusal_with_another_subnet",
            result.returncode != 0 and refusal in result.stderr and (state / "docker0").read_text(encoding="utf-8") == "10.99.0.1/16",
        )
    elif changed:
        (state / "docker0").write_text(changed, encoding="utf-8")
    else:
        (state / "docker0").unlink()
    started = agent_starts()
    step, result = evidence.run(f"{name}_agent_start_refused", restart_agent, root, environment)
    evidence.check(step, "agent_refused_with_the_reason", result.returncode != 0 and refusal in result.stderr)
    evidence.check(step, "agent_not_started", agent_starts() == started)
    step, result = evidence.run(f"{name}_guard_check_fails", [guard, "check"], root, environment)
    evidence.check(step, "check_refuses_the_bridge", result.returncode != 0)
    (state / "systemctl.log").write_text("", encoding="utf-8")
    step, result = evidence.run(f"{name}_timer_requests_the_stop", watch, root, environment)
    evidence.check(step, "timer_failed_visibly", result.returncode != 0 and "could not be restored" in result.stderr)
    evidence.check(step, "containers_stopped", read_lines(state / "systemctl.log")[-1].split()[:3] == ["stop", "ecs.service", "docker.service"])
    if not changed and changed is not None:
        # Docker is stopped now, and before Docker starts a missing bridge is allowed: the check passes and Docker's own start brings the bridge back.
        step, result = evidence.run(f"{name}_allowed_before_docker_starts", [guard, "check"], root, environment)
        evidence.check(step, "missing_bridge_accepted_while_docker_is_stopped", result.returncode == 0)
        step, result = evidence.run(f"{name}_docker_started_again", [str(tools / "systemctl"), "start", "docker.service"], root, environment)
        evidence.check(
            step, "docker_started_and_bridge_back", result.returncode == 0 and (state / "docker0").read_text(encoding="utf-8") == BOOT_BRIDGE_ADDRESS
        )


def run_bridge_start_race_case(evidence: Evidence, name: str, root: Path, environment: dict[str, str]) -> None:
    """Let a correct Docker start finish between the timer's missing-bridge read and its service check: the timer must succeed and request no stop."""
    state, systemctl = root / "state", str(root / "tools" / "systemctl")
    watch = unit_command(root, "platform_imds_watch.service", "ExecStart=")
    step, result = evidence.run(f"{name}_docker_stopped", [systemctl, "stop", "ecs.service", "docker.service"], root, environment)
    evidence.check(step, "docker_stopped", result.returncode == 0)
    # The stopped Docker has no bridge, and the routing rule is gone, so the timer's check fails and its repair reads docker0 a second time.
    (state / "docker0").unlink()
    (state / "ip_rules").unlink(missing_ok=True)
    (state / "docker0_missing_reads").unlink(missing_ok=True)
    (state / "systemctl.log").write_text("", encoding="utf-8")
    step, result = evidence.run(f"{name}_timer_check", watch, root, {**environment, "BOOT_DOCKER_STARTS_DURING_READ": "2"})
    requests = read_lines(state / "systemctl.log")
    evidence.check(step, "docker_started_during_the_read", "start docker.service" in requests)
    evidence.check(step, "timer_succeeded", result.returncode == 0 and "could not be restored" not in result.stderr)
    evidence.check(step, "no_stop_requested", not any(line.startswith("stop ") for line in requests))
    evidence.check(step, "docker_holds_the_exact_bridge", (state / "docker0").read_text(encoding="utf-8") == BOOT_BRIDGE_ADDRESS)
    evidence.check(step, "one_bridge_rule", bridge_rules(root) == [f"{BOOT_BRIDGE_RULE_PRIORITY}:\tfrom all to {BOOT_BRIDGE_SUBNET} lookup main"])
    step, result = evidence.run(f"{name}_docker_still_active", [systemctl, "is-active", "--quiet", "docker.service"], root, environment)
    evidence.check(step, "docker_active", result.returncode == 0)


def run_bridge_rule_cases(evidence: Evidence, root: Path, environment: dict[str, str]) -> None:
    """Drop the bridge rule as a network reconfiguration does: the timer check must put it back once, and stop Docker when it cannot."""
    state = root / "state"
    watch = unit_command(root, "platform_imds_watch.service", "ExecStart=")
    rule = f"{BOOT_BRIDGE_RULE_PRIORITY}:\tfrom all to {BOOT_BRIDGE_SUBNET} lookup main"
    step, result = evidence.run("bridge_rule_dropped_both_tables_loaded", watch, root, environment)
    evidence.check(step, "tables_and_rule_loaded", result.returncode == 0 and bridge_rules(root) == [rule])
    (state / "ip_rules").unlink()
    step, result = evidence.run("bridge_rule_dropped_timer_check", watch, root, environment)
    evidence.check(step, "timer_noticed_the_missing_bridge_rule", result.returncode == 0 and "loading the rule again" in result.stderr)
    evidence.check(step, "timer_put_the_rule_back_once", bridge_rules(root) == [rule])
    step, result = evidence.run("bridge_rule_present_timer_check", watch, root, environment)
    evidence.check(step, "second_check_changes_nothing", result.returncode == 0 and not result.stderr and bridge_rules(root) == [rule])
    guard = str(root / BOOT_PATHS["guard_script"])
    step, result = evidence.run("bridge_rule_added_twice", [guard, "route"], root, environment)
    evidence.check(step, "route_is_idempotent", result.returncode == 0 and bridge_rules(root) == [rule])
    # A rule with a suffix is not the rule the guard owns: this one skips the bridge's own /16 route, so the reply falls through to the interface table.
    suppressed = f"{rule} suppress_prefixlength 16"
    (state / "ip_rules").write_text(suppressed + "\n", encoding="utf-8")
    step, result = evidence.run("bridge_rule_suppressed_check", [guard, "check"], root, environment)
    evidence.check(step, "check_refuses_the_suppressing_rule", result.returncode != 0)
    step, result = evidence.run("bridge_rule_suppressed_timer_check", watch, root, environment)
    evidence.check(step, "timer_noticed_the_suppressing_rule", result.returncode == 0 and "loading the rule again" in result.stderr)
    evidence.check(step, "timer_added_the_plain_rule", rule in bridge_rules(root))
    step, result = evidence.run("bridge_rule_suppressed_then_restored_check", [guard, "check"], root, environment)
    evidence.check(step, "check_accepts_the_restored_rule", result.returncode == 0)
    failing = {**environment, "BOOT_IP_RULE_FAIL": "1"}
    (state / "ip_rules").unlink()
    (state / "systemctl.log").write_text("", encoding="utf-8")
    step, result = evidence.run("bridge_rule_dropped_and_cannot_be_set", watch, root, failing)
    evidence.check(step, "timer_failed", result.returncode != 0 and "Could not set the routing rule for the job bridge." in result.stderr)
    evidence.check(step, "containers_stopped", read_lines(state / "systemctl.log")[-1].split()[:3] == ["stop", "ecs.service", "docker.service"])
    step, result = evidence.run("bridge_rule_missing_start_refused", [str(root / "tools" / "systemctl"), "start", "docker.service"], root, failing)
    evidence.check(step, "start_refused", result.returncode != 0 and "Could not set the routing rule for the job bridge." in result.stderr)


def run_host_boot_cases(evidence: Evidence, bash: str, only: frozenset[str] | None = None) -> None:
    """Run the host boot script against stand-in system commands; a stalled or failed step must stop the boot in time.

    ``only`` names the cases to run alone; the plants and the console copy cases that follow the table run only without it.
    """
    template = (REPO_ROOT / BOOT_TEMPLATE).read_text(encoding="utf-8")
    evidence.report["source_hashes"][BOOT_TEMPLATE] = {"original_sha256": sha256(template.encode())}
    gnu_timeout = shutil.which("gtimeout") or shutil.which("timeout") or ""
    evidence.report["boot_timeout"] = gnu_timeout or "the GNU-compatible stand-in in TIMEOUT_STUB; no GNU timeout on PATH"
    cases: dict[str, tuple[dict[str, str], dict[str, str], str | None]] = {
        "boot_completes": ({}, {}, None),
        "boot_stalled_service_start": (
            {},
            {"BOOT_SYSTEMCTL_STALL": "amazon-ssm-agent"},
            "Starting the Session Manager agent did not finish within 120 seconds.",
        ),
        "boot_stalled_format": ({"mkfs.xfs": STALL}, {}, "Formatting the data volume did not finish within 300 seconds."),
        "boot_stalled_mount": ({"mount": STALL}, {}, "Mounting the data volume did not finish within 120 seconds."),
        "boot_format_ignores_term": (
            {"mkfs.xfs": STALL_IGNORING_TERM},
            {},
            "Formatting the data volume did not finish within 300 seconds and ignored the stop signal, so it was killed 10 seconds later.",
        ),
        "boot_firewall_fails_to_load": ({}, {"BOOT_NFT_FAIL": "1"}, "The metadata firewall did not start, so the host does not join the cluster."),
        "boot_firewall_lost_before_the_host_joins": ({}, {"BOOT_NFT_FAIL": "after_docker"}, FIREWALL_INACTIVE_MESSAGE),
        "boot_core_dump_settings_ignored": ({}, {"BOOT_SYSCTL_IGNORE": "1"}, "The core dump settings did not take effect"),
        "boot_data_volume_not_found": ({}, {"BOOT_VOLUME_RESULT": ""}, "Exactly one data volume must carry the project tags"),
        "boot_data_volume_duplicated": (
            {},
            {"BOOT_VOLUME_RESULT": "vol-0123456789abcdef0\tvol-0fedcba987654321"},
            "Exactly one data volume must carry the project tags",
        ),
        "boot_data_volume_malformed": ({}, {"BOOT_VOLUME_RESULT": "not-an-id"}, "Exactly one data volume must carry the project tags"),
        "boot_data_volume_search_fails": ({}, {"BOOT_AWS_FAIL": "describe-volumes"}, "The data volume could not be listed."),
        "boot_elastic_ip_not_found": ({}, {"BOOT_ALLOCATION_RESULT": ""}, "Exactly one Elastic IP must carry the project tags"),
        "boot_elastic_ip_duplicated": (
            {},
            {"BOOT_ALLOCATION_RESULT": "eipalloc-0123456789abcdef0\teipalloc-0fedcba987654321"},
            "Exactly one Elastic IP must carry the project tags",
        ),
        "boot_elastic_ip_malformed": ({}, {"BOOT_ALLOCATION_RESULT": "not-an-id"}, "Exactly one Elastic IP must carry the project tags"),
        "boot_elastic_ip_search_fails": ({}, {"BOOT_AWS_FAIL": "describe-addresses"}, "The Elastic IP could not be listed."),
        "boot_with_the_step_lost_in_a_substitution": ({}, {"BOOT_AWS_FAIL": "describe-volumes"}, "The data volume could not be listed."),
        "boot_scratch_volume_not_found": ({}, {"BOOT_SCRATCH_RESULT": ""}, "Exactly one scratch volume must carry the project tags"),
        "boot_scratch_volume_duplicated": (
            {},
            {"BOOT_SCRATCH_RESULT": "vol-0123456789abcdef1\tvol-0fedcba987654321"},
            "Exactly one scratch volume must carry the project tags",
        ),
        "boot_scratch_volume_malformed": ({}, {"BOOT_SCRATCH_RESULT": "not-an-id"}, "Exactly one scratch volume must carry the project tags"),
        "boot_scratch_search_fails": ({}, {"BOOT_AWS_FAIL": "host_scratch"}, "The scratch volume could not be listed."),
        "boot_scratch_not_mounted": (
            {"mount": "exit 0", "mountpoint": "exit 1"},
            {},
            "The scratch volume is not mounted, so the host does not join the cluster.",
        ),
        "boot_stalled_grow": ({"xfs_growfs": STALL}, {}, "Growing the data volume file system did not finish within 120 seconds."),
        "boot_grow_fails": ({"xfs_growfs": "exit 1"}, {}, "FAILED: exit status 1"),
        "boot_interface_already_attached": ({}, {"BOOT_INTERFACE_HOLDER": BOOT_INSTANCE_ID}, None),
        "boot_interface_slow_attach": ({}, {"BOOT_INTERFACE_ATTACH_FAILURES": "2"}, None),
        "boot_interface_not_found": ({}, {"BOOT_INTERFACE_RESULT": ""}, "Exactly one network interface must carry the host address tags"),
        "boot_interface_duplicated": (
            {},
            {"BOOT_INTERFACE_RESULT": "eni-0123456789abcdef0\t10.40.0.20\neni-0fedcba987654321\t10.40.0.21"},
            "Exactly one network interface must carry the host address tags",
        ),
        "boot_interface_malformed": (
            {},
            {"BOOT_INTERFACE_RESULT": "not-an-id\tnot-an-address"},
            "Exactly one network interface must carry the host address tags",
        ),
        "boot_interface_search_fails": (
            {},
            {"BOOT_AWS_FAIL": "tag:Name,Values=example_project_host_address_dev"},
            "The host network interface could not be listed.",
        ),
        "boot_interface_attachment_unreadable": ({}, {"BOOT_AWS_FAIL": "--network-interface-ids"}, "The host network interface attachment could not be read."),
        "boot_interface_held_by_another_instance": (
            {},
            {"BOOT_INTERFACE_HOLDER": "i-0aaaaaaaaaaaaaaaa"},
            "The host network interface did not attach within 6 seconds.",
        ),
        "boot_host_address_never_up": ({}, {"BOOT_ADDRESS_NEVER_UP": "1"}, "The host address did not come up within 6 seconds."),
        "boot_primary_interface_unreadable": ({}, {"BOOT_PRIMARY_INTERFACE_FAIL": "1"}, "The primary network interface ID could not be read."),
        "boot_bridge_rule_dropped_when_the_address_comes_up": ({}, {"BOOT_IP_FLUSH_ON_ATTACH": "1"}, None),
        "boot_bridge_rule_cannot_be_set": ({}, {"BOOT_IP_RULE_FAIL": "1"}, "Could not set the routing rule for the job bridge."),
        "boot_bridge_rule_behind_a_table_rule": ({}, {"BOOT_IP_LOW_TABLE_RULE": "1"}, "The job bridge routing rule is not ahead of every table rule."),
        "boot_docker_bridge_has_another_subnet": ({}, {"BOOT_DOCKER0_ADDRESS": "10.99.0.1/16"}, "docker0 does not hold the required address"),
        "boot_docker_subnet_from_an_environment_file": ({}, {}, BOOT_BRIDGE_REFUSED_MESSAGE),
        "boot_docker_subnet_from_a_vendor_flag": ({}, {}, BOOT_BRIDGE_REFUSED_MESSAGE),
        "boot_docker_subnet_from_the_daemon_file": ({}, {}, BOOT_BRIDGE_REFUSED_MESSAGE),
        "boot_docker_exec_start_reset_removes_the_flag": ({}, {}, None),
        "boot_docker_never_starts": ({}, {"BOOT_DOCKERD_FAIL": "1"}, "Docker did not start"),
        "boot_docker_bridge_never_appears": ({}, {"BOOT_DOCKERD_NO_BRIDGE": "1"}, "docker0 did not appear within 6 seconds"),
        "boot_rerun_changes_nothing": ({}, {}, None),
        "boot_docker_bridge_late_success": ({}, BOOT_LATE_ANSWER, "docker0 did not appear within 6 seconds"),
        "boot_docker_bridge_late_success_uncapped": ({}, BOOT_LATE_ANSWER, "docker0 answered after the 6 second limit"),
        **{name: ({}, {}, None) for name in BOOT_LIFECYCLE_CASES},
        BOOT_START_RACE_CASE: ({}, {}, None),
        "boot_with_misplaced_dependency": ({}, {}, None),
        "boot_with_privileged_containers_allowed": ({}, {}, None),
        "boot_without_the_privilege_setting": ({}, {}, None),
        "boot_with_the_privilege_setting_overridden": ({}, {}, None),
    }
    failing_steps = {
        "boot_data_volume_search_fails": "Finding the data volume",
        "boot_with_the_step_lost_in_a_substitution": "Finding the data volume",
        "boot_elastic_ip_search_fails": "Finding the Elastic IP",
        "boot_scratch_search_fails": "Finding the scratch volume",
        "boot_grow_fails": "Growing the data volume file system",
        "boot_interface_search_fails": "Finding the host network interface",
        "boot_interface_attachment_unreadable": "Reading the host network interface attachment",
        "boot_host_address_never_up": "Waiting for the host address",
        "boot_docker_subnet_from_an_environment_file": "Checking the job bridge subnet",
        "boot_docker_subnet_from_a_vendor_flag": "Checking the job bridge subnet",
        "boot_docker_subnet_from_the_daemon_file": "Checking the job bridge subnet",
        "boot_docker_never_starts": "Starting Docker",
        "boot_firewall_lost_before_the_host_joins": FIREWALL_CHECK,
        "boot_docker_bridge_never_appears": "Waiting for docker0",
        "boot_docker_bridge_late_success": "Waiting for docker0",
        "boot_docker_bridge_late_success_uncapped": "Waiting for docker0",
    }
    planted_privilege = {
        "boot_with_privileged_containers_allowed": "false",
        "boot_without_the_privilege_setting": "missing",
        "boot_with_the_privilege_setting_overridden": "overridden",
    }
    for name, (stub_overrides, case_environment, message) in cases.items():
        if only is not None and name not in only:
            continue
        planted = name == "boot_with_misplaced_dependency"
        case_template = (
            misplace_dependency(template)
            if planted
            else allow_privileged_containers(template, planted_privilege[name])
            if name in planted_privilege
            else replace_once(template, 'current_step="Finding the data volume"\n', "")
            if name == "boot_with_the_step_lost_in_a_substitution"
            else replace_once(template, "query_seconds=$((remaining - 1))", "query_seconds=30")
            if name == "boot_docker_bridge_late_success_uncapped"
            else template
        )
        root, environment, step, result = boot_host(
            evidence, bash, name, case_template, stub_overrides, case_environment, gnu_timeout, seed_files=BOOT_SEED_FILES.get(name)
        )
        log = (root / "boot.log").read_text(encoding="utf-8") if (root / "boot.log").exists() else ""
        config = (root / "ecs.config").read_text(encoding="utf-8") if (root / "ecs.config").exists() else ""
        deadlines = read_lines(root / "deadlines.log")
        metadata = read_lines(root / "state" / "metadata_requests.log")
        step["boot_log"] = evidence.redact(log)
        step["requested_deadlines"] = [evidence.redact(line) for line in deadlines]
        step["metadata_requests"] = metadata
        console_problems = console_copy_problems(root, result.returncode, 0.0, message, CONSOLE_FLUSH_LIMIT, step["console_copy"])
        step["console_problems"] = console_problems
        evidence.check(step, "console_copy_matches_log", not console_problems)
        evidence.check(step, "every_deadline_kills_after_a_grace_period", all(line.startswith("--kill-after=") for line in deadlines))
        rule_checked_first = "65534 dropped" in metadata and metadata.index("65534 dropped") < metadata.index("0 reached") if "0 reached" in metadata else True
        evidence.check(step, "no_root_metadata_read_before_the_rule", rule_checked_first)
        if message is None:
            sysctl = root / "state" / "sysctl"
            evidence.check(step, "boot_succeeded", result.returncode == 0)
            evidence.check(step, "cluster_joined_last", config.rstrip("\n").splitlines()[-1] == f"ECS_CLUSTER={BOOT_VALUES['cluster_name']}")
            attribute_problems = firewall_attribute_problems(config, log)
            step["firewall_attribute_problems"] = attribute_problems
            evidence.check(step, "firewall_attribute_written_after_the_check", not attribute_problems)
            evidence.check(step, "host_network_task_roles", "ECS_ENABLE_TASK_IAM_ROLE_NETWORK_HOST=true" in config.splitlines())
            if name in planted_privilege:
                evidence.check(step, "planted_privileged_containers_are_detected", not privileged_containers_disabled(config))
            else:
                evidence.check(step, "privileged_containers_disabled", privileged_containers_disabled(config))
            evidence.check(
                step,
                "every_slow_step_bounded",
                {
                    "--kill-after=10 120 systemctl enable --now platform_imds_guard.service",
                    "--kill-after=10 120 systemctl enable --now amazon-ssm-agent",
                    f"--kill-after=10 300 mkfs.xfs {(root / 'devices').resolve()}/nvme-Amazon_Elastic_Block_Store_{BOOT_IDS['volume'].replace('-', '')}",
                    f"--kill-after=10 120 mount {root / 'data'}",
                    f"--kill-after=10 30 sysctl -q -p {root / BOOT_PATHS['sysctl_file']}",
                }
                <= set(deadlines),
            )
            calls = read_lines(root / "state" / "aws_calls.log")
            step["aws_calls"] = calls
            evidence.check(
                step,
                "volume_and_address_found_by_tag_under_a_deadline",
                all(any(line.startswith(f"--kill-after=10 60 aws ec2 {call}") for line in deadlines) for call in ("describe-volumes", "describe-addresses")),
            )
            evidence.check(
                step,
                "found_ids_used_for_association_and_attach",
                any("associate-address" in line and BOOT_IDS["allocation"] in line for line in calls)
                and any("attach-volume" in line and BOOT_IDS["volume"] in line for line in calls),
            )
            evidence.check(step, "data_volume_in_fstab", f"{root / 'data'} xfs defaults,nofail 0 2" in (root / "fstab").read_text(encoding="utf-8"))
            scratch_path = root / "data" / "job_scratch"
            fstab_lines = (root / "fstab").read_text(encoding="utf-8").splitlines()
            evidence.check(
                step,
                "scratch_volume_in_fstab_beside_the_data_volume",
                len(fstab_lines) == 2 and fstab_lines[1].endswith(f"{scratch_path} xfs defaults,nofail 0 2"),
            )
            evidence.check(
                step,
                "scratch_volume_attached_as_its_own_device",
                any("attach-volume" in line and BOOT_IDS["scratch"] in line and "--device /dev/xvdg" in line for line in calls),
            )
            evidence.check(
                step,
                "scratch_volume_found_by_tag_under_a_deadline",
                sum(line.startswith("--kill-after=10 60 aws ec2 describe-volumes") for line in deadlines) == 2,
            )
            evidence.check(
                step,
                "both_file_systems_grown_after_mounting",
                read_lines(root / "state" / "mounts") == [str(root / "data"), str(scratch_path)]
                and read_lines(root / "state" / "grown") == [str(root / "data"), str(scratch_path)],
            )
            evidence.check(step, "scratch_folder_created_under_the_data_mount", scratch_path.is_dir())
            evidence.check(
                step,
                "job_firewall_table_loaded_with_the_metadata_table",
                "table inet platform_jobs {" in (root / "state" / "nft_table").read_text(encoding="utf-8"),
            )
            evidence.check(
                step,
                "plain_core_dumps_without_set_user_id",
                (sysctl / "kernel.core_pattern").read_text(encoding="utf-8") == "core" and (sysctl / "fs.suid_dumpable").read_text(encoding="utf-8") == "0",
            )
            evidence.check(step, "timer_started", "enable --now platform_imds_watch.timer" in read_lines(root / "state" / "systemctl.log"))
            check_interface_attachment(evidence, step, name, calls, deadlines, log)
            check_bridge_rule(evidence, step, root, log, name)
            if name in BOOT_RERUN_CASES:
                run_rerun_case(evidence, root, environment, bash)
            if name in BOOT_LIFECYCLE_CASES:
                run_bridge_lifecycle_case(evidence, name, root, environment)
            if name == BOOT_START_RACE_CASE:
                run_bridge_start_race_case(evidence, name, root, environment)
            if planted:
                run_planted_dependency_defect(evidence, root, environment)
            elif name not in planted_privilege and name not in INTERFACE_ATTACH_CALLS and name not in BOOT_BRIDGE_PLAIN_CASES:
                run_firewall_cases(evidence, root, environment)
                run_job_table_loss_case(evidence, root, environment)
                run_later_start_cases(evidence, root, environment)
                run_bridge_rule_cases(evidence, root, environment)
        else:
            evidence.check(step, "boot_failed", result.returncode not in (0, None))
            evidence.check(step, "failure_reported", message in log)
            if name in failing_steps:
                names_step = log.rstrip("\n").splitlines()[-1].endswith(f"during: {failing_steps[name]}")
                if name == "boot_with_the_step_lost_in_a_substitution":
                    evidence.check(step, "planted_lost_step_is_detected", not names_step)
                else:
                    evidence.check(step, "failure_names_the_failing_step", names_step)
            evidence.check(step, "stopped_within_deadline", step["duration_seconds"] < 15)
            evidence.check(step, "cluster_not_joined", "ECS_CLUSTER=" not in config)
            evidence.check(step, "no_firewall_attribute", "ECS_INSTANCE_ATTRIBUTES" not in config)
            if name in BOOT_BRIDGE_REFUSED_CASES:
                evidence.check(step, "ecs_configuration_not_written", not config)
            if name in BOOT_BRIDGE_REFUSED_CASES or name == "boot_docker_bridge_has_another_subnet":
                daemon = root / BOOT_DOCKER_DAEMON_FILE
                seeded = BOOT_SEED_FILES.get(name, {}).get(BOOT_DOCKER_DAEMON_FILE)
                evidence.check(step, "daemon_file_left_alone", (daemon.read_text(encoding="utf-8") if daemon.exists() else None) == seeded)
    if only is not None:
        return
    run_interface_plants(evidence, bash, template, gnu_timeout)
    run_attribute_plants(evidence, bash, template, gnu_timeout)
    run_console_copy_cases(evidence, bash, template, gnu_timeout)


# Attach calls of a successful boot: none when this instance holds the interface, three for a slow attach (two fail), else one.
INTERFACE_ATTACH_CALLS = {"boot_interface_already_attached": 0, "boot_interface_slow_attach": 3}


def interface_attachment_problems(name: str, calls: list[str], deadlines: list[str], log: str) -> list[str]:
    """Name what a boot that ended well did wrong with the host's network interface; an empty list means it found, attached and checked it as required."""
    attaches = [index for index, line in enumerate(calls) if "attach-network-interface" in line]
    volumes = [index for index, line in enumerate(calls) if "attach-volume" in line]
    problems: list[str] = []
    searched = any(
        "describe-network-interfaces" in line
        and f"Name=tag:Name,Values={BOOT_VALUES['interface_name']}" in line
        and f"Name=tag:Project,Values={BOOT_VALUES['project_tag']}" in line
        for line in calls
    )
    if not searched:
        problems.append("the interface was not found by its Name and Project tags")
    if len(attaches) != INTERFACE_ATTACH_CALLS.get(name, 1):
        problems.append(f"{len(attaches)} attach calls instead of {INTERFACE_ATTACH_CALLS.get(name, 1)}")
    if any(f"--network-interface-id {BOOT_IDS['interface']}" not in calls[index] or "--device-index 1" not in calls[index] for index in attaches):
        problems.append("an attach call names another interface or not the second device index")
    if any(f"--instance-id {BOOT_INSTANCE_ID}" not in calls[index] for index in attaches):
        problems.append("an attach call names another instance")
    if attaches and volumes and attaches[0] > volumes[0]:
        problems.append("the interface was attached after the first volume")
    if attaches and not any(line.startswith("--kill-after=10 60 aws ec2 attach-network-interface") for line in deadlines):
        problems.append("the attach call ran without a deadline")
    if not any(line.startswith(f"--kill-after=10 30 ip -o -4 addr show to {BOOT_INTERFACE_ADDRESS}") for line in deadlines):
        problems.append("the address was not checked on the host")
    associations = [line for line in calls if "associate-address" in line]
    if not associations or any(
        f"--network-interface-id {BOOT_PRIMARY_INTERFACE}" not in line or "--allow-reassociation" not in line or "--instance-id" in line
        for line in associations
    ):
        problems.append("the Elastic IP was not associated with the primary network interface")
    steps = [log.find(text) for text in ("Waiting for the host address", "Writing the ECS agent configuration")]
    if min(steps) < 0 or steps[0] > steps[1]:
        problems.append("the address was not up before ECS joined")
    return problems


def check_interface_attachment(evidence: Evidence, step: dict[str, Any], name: str, calls: list[str], deadlines: list[str], log: str) -> None:
    """Require the interface found by tag, attached once as the second interface (never when already attached) under a deadline and before the volumes."""
    problems = interface_attachment_problems(name, calls, deadlines, log)
    step["interface_problems"] = problems
    evidence.check(step, "host_interface_found_attached_and_up_before_ecs_joined", not problems)


def run_interface_plants(evidence: Evidence, bash: str, template: str, gnu_timeout: str) -> None:
    """Plant three defects in the interface handling and require the checks above to notice each one."""
    plants = {
        # Attach once and treat a refusal as the end: an interface this instance already holds, or a transient failure, then stops the boot.
        "boot_plant_attach_without_reading_the_attachment": (
            lambda text: replace_once(
                replace_once(
                    text,
                    'holder=$(attached_instance) || {\n  echo "The host network interface attachment could not be read."\n  exit 1\n}\nwhile',
                    "holder=None\nwhile",
                ),
                ' || echo "The attach call failed; reading the attachment again." >&2',
                "",
            ),
            {"BOOT_INTERFACE_HOLDER": BOOT_INSTANCE_ID},
            "boot_interface_already_attached",
        ),
        # The attach call runs without a deadline.
        "boot_plant_attach_without_a_deadline": (
            lambda text: replace_once(text, 'run_within 60 "Attaching the host network interface" aws ec2', "aws ec2"),
            {},
            "boot_completes",
        ),
        # The wait for the address ends at once, so a host whose address never comes up joins the cluster.
        "boot_plant_no_wait_for_the_address": (
            lambda text: replace_once(text, 'if [ -n "$shown" ]; then break; fi', "break"),
            {"BOOT_ADDRESS_NEVER_UP": "1"},
            "boot_host_address_never_up",
        ),
    }
    for name, (plant, case_environment, scenario) in plants.items():
        root, _, step, result = boot_host(evidence, bash, name, plant(template), {}, case_environment, gnu_timeout)
        log = (root / "boot.log").read_text(encoding="utf-8") if (root / "boot.log").exists() else ""
        calls = read_lines(root / "state" / "aws_calls.log")
        deadlines = read_lines(root / "deadlines.log")
        if scenario == "boot_host_address_never_up":
            noticed = result.returncode == 0 and "ECS_CLUSTER=" in (root / "ecs.config").read_text(encoding="utf-8")
        else:
            noticed = result.returncode != 0 or bool(interface_attachment_problems(scenario, calls, deadlines, log))
        evidence.check(step, "planted_interface_defect_is_detected", noticed)


def run_attribute_plants(evidence: Evidence, bash: str, template: str, gnu_timeout: str) -> None:
    """Plant three defects in the firewall attribute and require the checks above to notice each one."""
    first_step = 'step "Writing the metadata firewall files"\n'
    plants: dict[str, tuple[Callable[[str], str], dict[str, str]]] = {
        "boot_plant_no_firewall_attribute": (lambda text: replace_once(text, FIREWALL_ATTRIBUTE, ""), {}),
        # The attribute is written before the rules are loaded, so a host without them carries it.
        "boot_plant_attribute_before_the_rules": (
            lambda text: replace_once(
                replace_once(text, FIREWALL_ATTRIBUTE, ""), first_step, f"cat >>\"$ecs_config_file\" <<'CONFIG'\n{FIREWALL_ATTRIBUTE}CONFIG\n{first_step}"
            ),
            {"BOOT_NFT_FAIL": "1"},
        ),
        # The last check is gone, so a host that lost its rules during the boot joins with the attribute.
        "boot_plant_attribute_without_the_check": (
            lambda text: replace_once(text, f'run_within 60 "{FIREWALL_CHECK}" "$guard_script" check', "true"),
            {"BOOT_NFT_FAIL": "after_docker"},
        ),
    }
    for name, (plant, case_environment) in plants.items():
        root, _, step, _ = boot_host(evidence, bash, name, plant(template), {}, case_environment, gnu_timeout)
        config = (root / "ecs.config").read_text(encoding="utf-8") if (root / "ecs.config").exists() else ""
        noticed = "ECS_INSTANCE_ATTRIBUTES" in config if case_environment else bool(firewall_attribute_problems(config, (root / "boot.log").read_text("utf-8")))
        evidence.check(step, "planted_attribute_defect_is_detected", noticed)


def nft_check_prefix(evidence: Evidence, nft: str) -> list[str] | None:
    """The command prefix that lets nft -c run: none as root; else a new user and network namespace with root mapped; else sudo without a password (a
    hosted Ubuntu runner restricts unprivileged user namespaces but allows it). None when neither works, so the check is recorded as pending."""
    if os.geteuid() == 0:
        return []
    unshare = shutil.which("unshare")
    if unshare:
        namespace = [unshare, "--user", "--map-root-user", "--net"]
        # The probe runs nft by its absolute path: the child PATH holds only the suite's own tools.
        step, result = evidence.run("job_firewall_namespace_probe", [*namespace, nft, "--version"], evidence.temporary)
        if result.returncode == 0:
            return namespace
    sudo = shutil.which("sudo")
    if sudo:
        step, result = evidence.run("job_firewall_sudo_probe", [sudo, "-n", "true"], evidence.temporary)
        if result.returncode == 0:
            return [sudo, "-n"]
    return None


def run_job_firewall_syntax_cases(evidence: Evidence) -> None:
    """Check the job firewall file with the real nft where one exists, and record the check as pending where it does not. On hosted CI the check must
    run: a runner without nft, or without a way to run it, fails the suite instead of passing with the check pending."""
    hosted = os.environ.get("GITHUB_ACTIONS") == "true"
    nft = shutil.which("nft")
    if nft is None and hosted:
        raise CheckFailed("job_firewall_syntax: hosted CI must check the job firewall file, but nft is not installed on the runner")
    if nft is None:
        evidence.report.setdefault("pending", []).append(
            {
                "name": "job_firewall_syntax",
                "reason": "nft is not installed on this machine, and Docker calls go only through the project launcher.",
                "runs_where": "any Linux machine with nft: the case checks the tracked rules file with nft -c -f and then a planted typo",
            }
        )
        return
    prefix = nft_check_prefix(evidence, nft)
    if prefix is None and hosted:
        raise CheckFailed("job_firewall_syntax: hosted CI must check the job firewall file, but the runner allows neither a user namespace nor sudo -n")
    if prefix is None:
        evidence.report.setdefault("pending", []).append(
            {
                "name": "job_firewall_syntax",
                "reason": "nft is installed, but this user can neither map root in a new user namespace nor run sudo without a password.",
                "runs_where": "a Linux machine that allows unprivileged user namespaces, or passwordless sudo, or as root",
            }
        )
        return
    rules = REPO_ROOT / JOB_FIREWALL_FILE
    step, result = evidence.run("job_firewall_syntax_accepted", [*prefix, nft, "-c", "-f", str(rules)], evidence.temporary)
    evidence.check(step, "the_tracked_rules_file_passes_nft_check", result.returncode == 0)
    planted = evidence.temporary / "job_firewall_planted.nft"
    text = rules.read_text(encoding="utf-8")
    planted.write_text(replace_once(text, "tcp dport 443 accept", "tcp dprot 443 accept"), encoding="utf-8")
    step, result = evidence.run("job_firewall_syntax_planted_typo", [*prefix, nft, "-c", "-f", str(planted)], evidence.temporary)
    evidence.check(step, "a_planted_typo_fails_nft_check", result.returncode != 0 and "dprot" in result.stderr)


def run_suite(evidence: Evidence) -> None:
    """Verify configuration lifecycle and pre-deployment guards without AWS access."""
    sources = fixture_sources(evidence)
    (evidence.temporary / "home").mkdir()
    tools = evidence.temporary / "tools"
    tools.mkdir()
    dirname = shutil.which("dirname", path="/usr/bin:/bin")
    bash = shutil.which("bash", path="/bin:/usr/bin")
    if not dirname or not bash:
        raise CheckFailed("This check requires the real bash and dirname utilities")
    (tools / "dirname").symlink_to(dirname)
    (tools / "git").symlink_to(shutil.which("git") or "/usr/bin/git")
    write_gh(tools)
    terraform = shutil.which("terraform")
    if not terraform:
        raise CheckFailed("This check requires the real terraform command")
    (tools / "terraform").symlink_to(terraform)
    workspace = copied_workspace(evidence.temporary, "lifecycle", sources, FIXTURE)
    renderer = [sys.executable, "-m", "scripts.infrastructure.render_project_config"]
    shell_renderer = [bash, "scripts/infrastructure/render_project_config.sh", "--admin-profile", ADMIN]
    step, result = evidence.run("render_initial", shell_renderer, workspace)
    evidence.check(step, "render_succeeded", result.returncode == 0 and not result.stderr)
    initial_hashes = evidence.capture_outputs(step, workspace, FIXTURE["AWS_REGION"])
    step, result = evidence.run("check_initial", [*renderer, "--check"], workspace)
    evidence.check(step, "matching_inputs_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
    write_environment(workspace, {**FIXTURE, "AWS_REGION": "us-east-2"})
    for stack in ("storage", "iam"):
        step, result = evidence.run(f"reject_stale_{stack}", [*renderer, "--stack", stack, "--check"], workspace)
        evidence.check(step, "stale_inputs_rejected", result.returncode == 2 and "Generated configuration is stale" in result.stderr and not result.stdout)
        evidence.check(step, "outputs_unchanged", {name: sha256((workspace / name).read_bytes()) for name in OUTPUT_NAMES} == initial_hashes)
    step, result = evidence.run("render_refreshed", shell_renderer, workspace)
    evidence.check(step, "rerender_succeeded", result.returncode == 0 and not result.stderr)
    evidence.capture_outputs(step, workspace, "us-east-2")
    step, result = evidence.run("check_refreshed", [*renderer, "--check"], workspace)
    evidence.check(step, "refreshed_inputs_accepted", result.returncode == 0 and "Verified .env-derived" in result.stdout)
    run_platform_cases(evidence, sources)
    run_storage_retention_cases(evidence, sources)
    run_data_key_enforcement_cases(evidence, sources)
    run_data_key_apply_cases(evidence, sources)
    with StateBucket({"AKIAPROJECTSTANDIN": "project"}, name=FIXTURE["S3_BUCKET"]) as bucket:
        run_services_cases(evidence, sources, bash, bucket)
    run_alerts_cases(evidence, sources, bash)
    run_host_boot_cases(evidence, bash)
    run_job_firewall_syntax_cases(evidence)

    alternate = copied_workspace(
        evidence.temporary,
        "alternate_project",
        sources,
        {
            **FIXTURE,
            "PROJECT_NAME": "sample_project",
            "AWS_PROFILE": "sample_project_dev",
            "AWS_REGION": "ap-southeast-2",
        },
    )
    step, result = evidence.run("render_alternate_project", shell_renderer, alternate)
    evidence.check(step, "alternate_project_accepted_without_source_patching", result.returncode == 0 and not result.stderr)
    evidence.capture_outputs(step, alternate, "ap-southeast-2", "sample_project")

    isolated = copied_workspace(evidence.temporary, "unsupported_setting", sources, {**FIXTURE, "EXAMPLE_UNUSED_SETTING": DISCLOSURE_SENTINEL})
    step, result, written = evidence.run_refused("reject_unsupported_setting", renderer, isolated)
    evidence.check(step, "unsupported_setting_rejected", result.returncode == 2 and "Unsupported .env settings" in result.stderr)
    evidence.check_no_output(step, result, written)

    for admin in ("", " ", PROFILE):
        isolated = copied_workspace(evidence.temporary, f"invalid_admin_{len(admin)}", sources, FIXTURE)
        step, result, written = evidence.run_refused(f"reject_admin_{len(admin)}", [*renderer, "--admin-profile", admin], isolated)
        evidence.check(step, "invalid_admin_rejected", result.returncode == 2 and "explicitly selected administrator" in result.stderr)
        evidence.check_no_output(step, result, written)

    invalid_values = {
        "AWS_ACCOUNT_ID": "invalid_private_account",
        "AWS_REGION": "invalid_private_region",
        "PROJECT_NAME": "invalid-private-project",
        "S3_BUCKET": "invalid_private_bucket*",
        "AWS_PROFILE": "example_unrelated_user",
        "ENVIRONMENT": "invalid_private_environment",
    }
    for key, value in invalid_values.items():
        evidence.redactions[value] = "<REDACTED_INVALID_VALUE>"
        isolated = copied_workspace(evidence.temporary, f"invalid_{key.lower()}", sources, {**FIXTURE, key: value})
        step, result, written = evidence.run_refused(f"reject_invalid_{key.lower()}", renderer, isolated)
        evidence.check(step, "invalid_input_rejected", result.returncode == 2 and f"Set a valid {key}" in result.stderr)
        evidence.check(step, "offending_value_not_echoed", value not in result.stdout + result.stderr)
        evidence.check_no_output(step, result, written)

    isolated = copied_workspace(evidence.temporary, "missing_env", sources, FIXTURE)
    step, result, written = evidence.run_refused("reject_missing_env", [*renderer, "--env-file", "missing.env"], isolated)
    evidence.check(step, "missing_env_rejected", result.returncode == 2 and "selected .env file does not exist" in result.stderr)
    evidence.check_no_output(step, result, written)
    isolated = copied_workspace(evidence.temporary, "shell_expansion", sources, {**FIXTURE, "AWS_ACCOUNT_ID": "${PRIVATE_ACCOUNT}"})
    step, result, written = evidence.run_refused("reject_shell_expansion", renderer, isolated, {"PRIVATE_ACCOUNT": "111111111111"})
    evidence.check(step, "shell_value_not_expanded", result.returncode == 2 and "Set a valid AWS_ACCOUNT_ID" in result.stderr)
    evidence.check_no_output(step, result, written, "no_output_or_value_disclosure", "${PRIVATE_ACCOUNT}" not in result.stderr)

    isolated = copied_workspace(evidence.temporary, "wrapper_guards", sources, FIXTURE)
    guards: list[tuple[list[str], dict[str, str], str]] = [
        (["--admin-profile", ADMIN, "plan"], {}, ADMIN_PROFILE_REFUSED),
        (["--platform", "--admin-profile", ADMIN, "plan"], {}, ADMIN_PROFILE_REFUSED),
        (["--iam", "--platform", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
        (["--platform", "--platform", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
        (["--services", "--admin-profile", ADMIN, "plan"], {}, ADMIN_PROFILE_REFUSED),
        (["--services", "--platform", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
        (["--platform", "--services", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
        (["--services", "--services", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
        (["--services", "apply"], {}, "Apply requires one reviewed saved-plan path."),
        (["--platform", "apply"], {}, "Apply requires one reviewed saved-plan path."),
        (["apply"], {}, "Apply requires one reviewed saved-plan path."),
        (["plan", "-var=aws_profile=example_unapproved"], {}, "Set project inputs only in .env."),
        (["plan", "-chdir=example_other"], {}, "Set project inputs only in .env."),
        (["plan", "--var=aws_profile=example_unapproved"], {}, "Set project inputs only in .env."),
        (["plan", "-var-file=example_unapproved.tfvars"], {}, "Set project inputs only in .env."),
        (["plan", "--var-file=example_unapproved.tfvars"], {}, "Set project inputs only in .env."),
        (["plan", "--chdir=example_other"], {}, "Set project inputs only in .env."),
    ]
    for name, arguments in (
        ("TF_CLI_ARGS", ["plan"]),
        ("TF_CLI_ARGS_plan", ["plan"]),
        ("TF_CLI_ARGS_apply", ["apply", "example.tfplan"]),
        ("TF_CLI_ARGS_show", ["apply", "example.tfplan"]),
        ("TF_CLI_ARGS_validate", ["validate"]),
        ("TF_CLI_ARGS_future", ["validate"]),
    ):
        guards.append((arguments, {name: "-var=project_name=example_unapproved"}, f"Unset {name};"))
    guards.extend(
        [
            (["--iam", "--jobs", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--iam", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--platform", "--jobs", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--platform", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--jobs", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--admin-profile", ADMIN, "plan"], {}, ADMIN_PROFILE_REFUSED),
            (["--jobs", "apply"], {}, "Apply requires one reviewed saved-plan path."),
            (["--services", "--jobs", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--services", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--alerts", "--alerts", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--alerts", "--platform", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--platform", "--alerts", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--alerts", "--iam", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--jobs", "--alerts", "plan"], {}, "Choose one stack: --iam, --platform, --services, --jobs or --alerts."),
            (["--alerts", "--admin-profile", ADMIN, "plan"], {}, ADMIN_PROFILE_REFUSED),
            (["--alerts", "apply"], {}, "Apply requires one reviewed saved-plan path."),
            (["--data-key-cutover", "--admin-profile", ADMIN, "apply", "example.tfplan"], {}, ADMIN_PROFILE_REFUSED),
            (["--data-key-cutover", "--admin-profile", ADMIN, "validate"], {}, ADMIN_PROFILE_REFUSED),
            (["--data-key-cutover", "--admin-profile", ADMIN, "plan"], {}, "--admin-profile plans only the key: give -target=aws_kms_key.data"),
            *(
                (["--data-key-cutover", "--admin-profile", ADMIN, "plan", *arguments], {}, "--admin-profile plans only the key: give -target=aws_kms_key.data")
                for arguments in KEY_PLAN_ARGUMENTS_REFUSED
            ),
            (
                ["--alerts", "--preparation-inputs", "inputs.json", "--preparation-sha256", "0" * 64, "plan"],
                {},
                "Preparation inputs are allowed only with --jobs or --services.",
            ),
            (
                ["--platform", "--preparation-inputs", "inputs.json", "--preparation-sha256", "0" * 64, "plan"],
                {},
                "Preparation inputs are allowed only with --jobs or --services.",
            ),
        ]
    )
    for index, (arguments, exports, message) in enumerate(guards, start=1):
        step, result, written = evidence.run_refused(
            f"wrapper_guard_{index:02d}",
            [bash, "scripts/infrastructure/terraform.sh", *arguments],
            isolated,
            {**exports, "PYTHON_BIN": str(isolated / "must_not_run")},
        )
        step["synthetic_environment_overrides"] = {key: evidence.redact(value) for key, value in exports.items()}
        evidence.check(step, "guard_rejected_before_renderer", result.returncode == 2 and message in result.stderr and "must_not_run" not in result.stderr)
        evidence.check_no_output(step, result, written)
        evidence.check(step, "no_injected_value_disclosure", "example_unapproved" not in result.stderr)
    # The administrator's plan of the key with --data-key-cutover and its one argument list passes the administrator-profile guard and reaches the renderer.
    step, result, written = evidence.run_refused(
        "wrapper_guard_admits_the_administrator_key_plan",
        [
            bash,
            "scripts/infrastructure/terraform.sh",
            "--data-key-cutover",
            "--admin-profile",
            ADMIN,
            "plan",
            *KEY_PLAN_ARGUMENTS,
        ],
        isolated,
        {"PYTHON_BIN": str(isolated / "must_not_run")},
    )
    evidence.check(
        step, "guard_passed_to_the_renderer", result.returncode != 0 and ADMIN_PROFILE_REFUSED not in result.stderr and "must_not_run" in result.stderr
    )
    evidence.check_no_output(step, result, written)

    check_saved_plans(evidence, sources, renderer, shell_renderer)
    run_preparation_cases(evidence, sources, renderer, shell_renderer)

    before = {path.relative_to(evidence.output).as_posix(): sha256(path.read_bytes()) for path in evidence.output.rglob("*") if path.is_file()}
    step, result = evidence.run(
        "refuse_existing_evidence",
        [sys.executable, "-m", "scripts.infrastructure.run_e2e", "--output-directory", str(evidence.output)],
        REPO_ROOT,
    )
    evidence.check(step, "existing_directory_rejected", result.returncode == 2 and "Output directory already exists" in result.stderr)
    after = {path.relative_to(evidence.output).as_posix(): sha256(path.read_bytes()) for path in evidence.output.rglob("*") if path.is_file()}
    evidence.check(step, "existing_evidence_unchanged", before == after)


def main() -> None:
    """Run synthetic E2E checks and retain redacted evidence at a fresh path."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-directory", type=Path, required=True, help="New directory for redacted evidence; existing paths are refused.")
    arguments = parser.parse_args()
    output = arguments.output_directory.expanduser().absolute()
    try:
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
    except FileExistsError:
        parser.error("Output directory already exists; choose a new directory.")
    output.chmod(0o700)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="configuration_e2e_") as directory:
        evidence = Evidence(output, Path(directory))
        try:
            run_suite(evidence)
            evidence.report["status"] = "passed"
        except (CheckFailed, OSError, ValueError, TypeError) as error:
            evidence.report.update(status="failed", failure=evidence.redact(str(error)))
        finally:
            evidence.finish()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger(__name__).info("event=configuration_e2e status=%s processes=%s", evidence.report["status"], evidence.report["process_count"])
    if evidence.report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
