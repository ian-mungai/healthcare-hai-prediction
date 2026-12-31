"""Run the IAM preflight through its real entry points against a stand-in ``aws`` that answers from the rendered policy files, and write the report.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.run_iam_preflight_e2e --output-directory <NEW_DIRECTORY>``.
No AWS call is made. The stand-in ``aws`` executable sits first on ``PATH`` and decides each simulation with the offline policy evaluator over a copy of
``infra/iam``, so a planted policy defect reaches the preflight the way a real role change would. What the generated rows judge (the data key grants, the job
launches and the registered task definitions) comes from a live state that each case writes (``live_state``). The report records each case, its defect, the
outcome and the number of stand-in calls.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts.infrastructure.airflow_launch_policy_cases import family_role
from scripts.infrastructure.iam_preflight import write_line
from scripts.infrastructure.iam_preflight_policies import (
    ARN_FORMS,
    EVIDENCE_SOURCES,
    INFRA,
    OFFLINE_VALUES,
    TABLE,
    expand,
    infra_names,
    load_table,
    published_form,
)
from scripts.infrastructure.iam_preflight_stand_in import SLOW_SECONDS
from scripts.infrastructure.policy_cases import SESSION_OWNER
from scripts.infrastructure.render_project_config import REPO_ROOT
from scripts.process import run_command

PROFILE = f"{OFFLINE_VALUES['PROJECT_NAME']}_{OFFLINE_VALUES['ENVIRONMENT']}"
ENV_TEXT = (
    f"AWS_ACCOUNT_ID={OFFLINE_VALUES['AWS_ACCOUNT_ID']}\nAWS_REGION={OFFLINE_VALUES['AWS_REGION']}\nENVIRONMENT={OFFLINE_VALUES['ENVIRONMENT']}\n"
    f"PROJECT_NAME={OFFLINE_VALUES['PROJECT_NAME']}\nS3_BUCKET={OFFLINE_VALUES['DATA_BUCKET_NAME']}\nAWS_PROFILE={PROFILE}\n"
)
STAND_IN = '#!/bin/sh\nexec "$IAM_PREFLIGHT_PYTHON" -m scripts.infrastructure.iam_preflight_stand_in "$@"\n'
# The stand-in terraform answers the one read of the key: the storage stack output data_key_arn. In the mode no_key the read fails after it prints a key, and
# in the mode slow_setup the answer takes its time.
TERRAFORM = f"""#!/bin/sh
[ "$2 $3 $4" = "output -json data_key_arn" ] || exit 1
[ "$IAM_PREFLIGHT_MODE" != slow_setup ] || sleep {SLOW_SECONDS}
printf '"%s"' "{OFFLINE_VALUES["DATA_KEY_ARN"]}"
[ "$IAM_PREFLIGHT_MODE" != no_key ]
"""
DESCRIBE = ("ecs", "describe-task-definition")
READ_ONLY = {("sts", "get-caller-identity"), ("iam", "simulate-principal-policy"), DESCRIBE}
LIVE_MODULE = "scripts.infrastructure.iam_preflight"
OFFLINE_MODULE = "scripts.infrastructure.iam_preflight_policies"
STAND_IN_MODULE = "scripts.infrastructure.iam_preflight_stand_in"
SECONDS = 240  # one live run of the whole table starts a stand-in process per row
HOST_JOBS = Path("config/orchestration/host_jobs.json")
# What the preflight reads below its repository root: the tables of the data key and of the launcher.
KEY_ROLE_TABLE = Path("infra/kms_key_roles.json")
ROOT_FILES = (
    KEY_ROLE_TABLE,
    Path("infra/kms_key_policy.json"),
    HOST_JOBS,
    Path("config/orchestration/ecs_broker_jobs.json"),
    Path("config/orchestration/ecs_broker_jobs.schema.json"),
    Path("config/orchestration/direct_jobs.json"),
)
# The use of the data key by each role, as the plan tests of the IAM stack hold it to Terraform's own output.
KEY_USES: dict[str, str] = json.loads((REPO_ROOT / "infra/iam/tests/data_key_roles.golden.json").read_text(encoding="utf-8"))
NOT_UNDERSTOOD = "the answer was not understood"
KEY_ACTIONS = {"read": ["kms:Decrypt"], "write": ["kms:Decrypt", "kms:GenerateDataKey"]}
FAMILIES = sorted(json.loads((REPO_ROOT / HOST_JOBS).read_text(encoding="utf-8"))["jobs"])
ACCOUNT, REGION = OFFLINE_VALUES["AWS_ACCOUNT_ID"], OFFLINE_VALUES["AWS_REGION"]
DEPLOYED_VALUES = {**infra_names(), **OFFLINE_VALUES}
LiveState = dict[str, dict[str, Any]]
ROW_LINE = re.compile(r"(PASS|FAIL) \w+ (?!arn:)[a-z][a-z0-9-]*:\w+ (\S+?)(: \S.*)?")
IAM_NAME = r"[A-Za-z0-9_+=,.@-]+"
SUMMARY_LINE = re.compile(r"([0-9]+) of ([0-9]+) (?:\w+ )?checks passed")
PLACED_ARN = "arn:aws:s3:::example/private/${ENVIRONMENT}"  # an ARN with a placeholder that no table holds as a resource
# The template of the resource type of each action: one action for each type that the table names, in the form of the AWS service authorization reference. Some
# placeholders have another name than there, because a name proves nothing.
TEMPLATES = {
    "s3:GetObject": "arn:${Partition}:s3:::${BucketName}/${KeyName}",
    "s3:ListBucket": "arn:${Partition}:s3:::${BucketName}",
    "ssm:GetParameter": "arn:${Partition}:ssm:${Region}:${Account}:parameter/${ParameterName}",
    "ecs:DescribeTasks": "arn:${Partition}:ecs:${Region}:${Account}:task/${ClusterName}/${TaskId}",
    "ecs:ListContainerInstances": "arn:${Partition}:ecs:${Region}:${Account}:cluster/${ClusterName}",
    "ecs:DescribeContainerInstances": "arn:${Partition}:ecs:${Region}:${Account}:container-instance/${ClusterName}/${ContainerInstanceId}",
    "kms:Decrypt": "arn:${Partition}:kms:${Region}:${Account}:key/${KeyId}",
    "logs:PutLogEvents": "arn:${Partition}:logs:${Region}:${Account}:log-group:${LogGroupName}:log-stream:${LogStreamName}",
    "ecr:BatchGetImage": "arn:${Partition}:ecr:${Region}:${Account}:repository/${RepositoryName}",
    "ecs:RunTask": "arn:${Partition}:ecs:${Region}:${Account}:task-definition/${FamilyName}:${RevisionNumber}",
    "iam:PassRole": "arn:${Partition}:iam::${Account}:role/${RoleName}",
    "iam:SimulatePrincipalPolicy": "arn:${Partition}:iam::${Account}:user/${UserName}",
}


def deployed(suffix: str) -> str:
    """The name of a project resource in the deployment of the cases."""
    return f"{OFFLINE_VALUES['PROJECT_NAME']}_{suffix}_{OFFLINE_VALUES['ENVIRONMENT']}"


def role_arn(suffix: str) -> str:
    return f"arn:aws:iam::{ACCOUNT}:role/{deployed(suffix)}"


TASK_ROLES = {family: "job_publisher_task" if family == "publisher" else family_role(family) for family in FAMILIES}
PASSED_ROLES = sorted({"job_execution", *TASK_ROLES.values()})
LAUNCH_ROLE, SILVER_ROLE = deployed("airflow_launch_task"), deployed("job_write_silver_task")


def allow(action: str | list[str], resource: str | list[str], condition: dict[str, Any]) -> dict[str, Any]:
    """A policy document with one Allow statement."""
    return {"Version": "2012-10-17", "Statement": [{"Sid": "Live", "Effect": "Allow", "Action": action, "Resource": resource, "Condition": condition}]}


def key_grant(actions: list[str], key: str = OFFLINE_VALUES["DATA_KEY_ARN"]) -> dict[str, Any]:
    return allow(actions, key, {"StringEquals": {"kms:ViaService": f"s3.{REGION}.amazonaws.com"}})


def launch_grants(families: list[str], roles: list[str], cluster: str = "cluster", tags: list[str] | None = None) -> list[dict[str, Any]]:
    """The grants of the launch role: it starts these families on the one cluster with their tags (or ``tags``), and passes these roles to ECS tasks."""
    definitions = [f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{deployed(f'job_{family}_host')}:*" for family in families]
    condition = {
        "ArnEquals": {"ecs:cluster": f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{deployed(cluster)}"},
        "StringEquals": {"aws:RequestTag/Project": OFFLINE_VALUES["PROJECT_NAME"], "aws:RequestTag/HaiJob": tags or families},
        "ForAllValues:StringEquals": {"aws:TagKeys": ["Project", "HaiJob"]},
    }
    passes = allow("iam:PassRole", [role_arn(role) for role in roles], {"StringEquals": {"iam:PassedToService": "ecs-tasks.amazonaws.com"}})
    return [allow("ecs:RunTask", definitions, condition), passes]


def definition(family: str, /, **fields: Any) -> dict[str, Any]:
    """The answer of ECS for the registered host definition of one family. A field of None is left out."""
    name = deployed(f"job_{family}_host")
    found = {
        "taskDefinitionArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{name}:7",
        "family": name,
        "revision": 7,
        "status": "ACTIVE",
        "taskRoleArn": role_arn(TASK_ROLES[family]),
        "executionRoleArn": role_arn("job_execution"),
        **fields,
    }
    return {"taskDefinition": {key: value for key, value in found.items() if value is not None}}


def live_state() -> LiveState:
    """The live state without a defect: every role of the plan tests' map holds its key grant, the launch role starts every family and passes every role of
    the registered definitions."""
    policies = {name: [key_grant(KEY_ACTIONS[use])] for name, use in KEY_USES.items()}
    policies[LAUNCH_ROLE] += launch_grants(FAMILIES, PASSED_ROLES)
    return {"policies": policies, "boundaries": {}, "definitions": {deployed(f"job_{family}_host"): definition(family) for family in FAMILIES}}


@dataclass
class Run:
    """The outcome of one command: its exit status, output and elapsed seconds, and the exact texts that its row lines may have as the resource."""

    code: int
    out: str
    err: str
    seconds: float
    calls: list[dict[str, Any]] = field(default_factory=list)
    resources: set[str] = field(default_factory=set)


def plant(infra: Path, file: str, old: str, new: str) -> None:
    """Change one text in a copy of the IAM stack; the old text must exist, or the defect would silently not be planted."""
    path = infra / file
    text = path.read_text(encoding="utf-8")
    if old not in text:
        raise RuntimeError(f"cannot plant the defect: {old!r} is not in {file}")
    path.write_text(text.replace(old, new), encoding="utf-8")


def execute(root: Path, module: str, arguments: list[str], environment: dict[str, str]) -> Run:
    started = time.monotonic()
    result = run_command(sys.executable, ["-m", module, *arguments], cwd=REPO_ROOT, env=environment, timeout=SECONDS)
    log = root / "calls.jsonl"
    calls = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()] if log.is_file() else []
    log.unlink(missing_ok=True)
    return Run(result.returncode, result.stdout, result.stderr, time.monotonic() - started, calls)


def environment_for(root: Path, infra: Path, mode: str) -> dict[str, str]:
    bin_directory = root / "bin"
    bin_directory.mkdir(exist_ok=True)
    for name, text in (("aws", STAND_IN), ("terraform", TERRAFORM)):
        stand_in = bin_directory / name
        stand_in.write_text(text, encoding="utf-8")
        stand_in.chmod(stand_in.stat().st_mode | stat.S_IXUSR)
    environment = {key: value for key, value in os.environ.items() if not key.startswith("AWS_")}
    environment.update(
        PATH=f"{bin_directory}{os.pathsep}{environment.get('PATH', '')}",
        IAM_PREFLIGHT_PYTHON=sys.executable,
        IAM_PREFLIGHT_INFRA=str(infra),
        IAM_PREFLIGHT_MODE=mode,
        IAM_PREFLIGHT_LOG=str(root / "calls.jsonl"),
    )
    return environment


def count(run: Run, word: str) -> int:
    return sum(1 for line in run.out.splitlines() if line.startswith(word + " "))


def role_resource(value: Any) -> str | None:
    """The text of the row line of a role that a definition names, or None when the value is no role of the project account."""
    named = re.fullmatch(f"arn:aws:iam::{ACCOUNT}:role/({IAM_NAME})", value) if isinstance(value, str) else None
    if named is None:
        return None
    own = re.fullmatch(deployed("(.+)"), named[1])
    name = f"${{PROJECT_NAME}}_{own[1]}_${{ENVIRONMENT}}" if own else named[1]
    return "arn:aws:iam::${AWS_ACCOUNT_ID}:role/" + re.sub(r"[0-9]{12,}", "[number]", name.replace(ACCOUNT, "${AWS_ACCOUNT_ID}"))


def row_resources(table: Path, state: LiveState) -> set[str]:
    """The exact texts that a row line of a run may have as its resource: those of its table, the data key and those of the registered definitions. A role
    whose name lost a number has the mark of a definition field that names it."""
    found = {row["resource"] for row in json.loads(table.read_text(encoding="utf-8"))["checks"]} | {"${DATA_KEY_ARN}"}
    for family in FAMILIES:
        answer = state["definitions"].get(deployed(f"job_{family}_host"))
        fields = answer["taskDefinition"] if isinstance(answer, dict) else {}
        identifier = f"arn:aws:ecs:${{AWS_REGION}}:${{AWS_ACCOUNT_ID}}:task-definition/${{PROJECT_NAME}}_job_{family}_host_${{ENVIRONMENT}}"
        found.add(identifier)
        if "revision" in fields:
            found.add(f"{identifier}:{re.sub(r'[0-9]{12,}', '[number]', str(fields['revision']))}")
        for item in ("taskRoleArn", "executionRoleArn"):
            role = role_resource(fields.get(item))
            if role is not None:
                found.add(f"{role}#{family}.{item}" if "[number]" in role else role)
    return found


def output_rule(run: Run) -> list[str]:
    """Each line of a live run is one that the command writes, none holds a 12-digit number, and an ARN stands only as the resource of a row line, which
    has one of the exact texts of the run. Only a FAIL has a cause, and the one summary has the numbers of the rows."""
    lines = run.out.splitlines()
    rows = [ROW_LINE.fullmatch(line) for line in lines]
    others = [row[3] or "" if row else line for row, line in zip(rows, lines, strict=True)] + run.err.splitlines()
    found = [f"the output holds the number {number}" for number in re.findall(r"[0-9]{12,}", run.out + run.err)]
    found += [f"the output holds the ARN {arn} outside a resource" for text in others for arn in re.findall(r"(?i)arn:\S+", text)]
    found += [f"the run does not have the resource {row[2]}" for row in rows if row and row[2] not in run.resources]
    found += [f"a {row[1]} line {'with' if row[3] else 'without'} a cause: {row[0]}" for row in rows if row and (row[1] == "FAIL") != bool(row[3])]
    summaries = [(int(line[1]), int(line[2])) for line in map(SUMMARY_LINE.fullmatch, lines) if line]
    if summaries != ([(count(run, "PASS"), sum(map(bool, rows)))] if lines else []):
        found.append(f"the summary does not have the numbers of the rows: {summaries}")
    found += [f"unknown output line: {line}" for row, line in zip(rows, lines, strict=True) if not row and not SUMMARY_LINE.fullmatch(line)]
    return (found + [f"unknown error line: {line}" for line in run.err.splitlines() if line.startswith(("PASS", "FAIL"))])[:5]


def cases(root: Path, rows: int, silver: int) -> list[tuple[str, str, Callable[[], Run], Callable[[Run], list[str]]]]:
    """Each case: name, defect, the command run and the check of its result, which returns the failed expectations."""
    env_file = root / "project.env"
    env_file.write_text(ENV_TEXT, encoding="utf-8")

    def table_without(file: str) -> Path:
        table = json.loads(TABLE.read_text(encoding="utf-8"))
        table["checks"] = [row for row in table["checks"] if not row["resource"].endswith("/" + file)]
        path = root / f"table_without_{len(list(root.glob('table_without_*')))}.json"
        path.write_text(json.dumps(table), encoding="utf-8")
        return path

    def lakehouse_copy(edits: list[tuple[str, str, str]]) -> Path:
        """The publish code and layer_acceptance in a scratch folder with planted edits, for the evidence coverage check."""
        folder = root / f"lakehouse_{len(list(root.glob('lakehouse_*')))}"
        folder.mkdir()
        for name in EVIDENCE_SOURCES:
            shutil.copy(REPO_ROOT / "scripts" / "lakehouse" / name, folder / name)
        for name, old, new in edits:
            plant(folder, name, old, new)
        return folder

    def planted(edits: list[tuple[str, str, str]]) -> Path:
        """A copy of the IAM stack in the repository layout (``<copy>/infra/iam``), with the host job table beside it at ``<copy>/config``, which the launch
        families are read from two folders above the stack."""
        copy = root / f"infra_{len(list(root.glob('infra_*')))}"
        infra = copy / "infra" / "iam"
        shutil.copytree(INFRA, infra, ignore=shutil.ignore_patterns(".terraform*", "tests"))
        host_jobs = INFRA.parent.parent / HOST_JOBS
        (copy / HOST_JOBS).parent.mkdir(parents=True)
        shutil.copy(host_jobs, copy / HOST_JOBS)
        for edit in edits:
            plant(infra, *edit)
        return infra

    def live_run(
        infra: Path = INFRA, mode: str = "ok", extra: list[str] | None = None, env_path: Path = env_file, state: LiveState | None = None
    ) -> Callable[[], Run]:
        def started() -> Run:
            live, options = state or live_state(), extra or []
            (root / "live.json").write_text(json.dumps(live), encoding="utf-8")
            run = execute(root, LIVE_MODULE, ["--env-file", str(env_path), *options], environment_for(root, infra, mode))
            run.resources = row_resources(Path(options[options.index("--table") + 1]) if "--table" in options else TABLE, live)
            return run

        return started

    def state_with(**changes: dict[str, Any]) -> LiveState:
        """The live state without a defect, with these entries of its parts replaced. An entry of None is left out."""
        state = live_state()
        for part, entries in changes.items():
            state[part] = {name: value for name, value in {**state[part], **entries}.items() if value is not None}
        return state

    def offline_run(infra: Path, extra: list[str] | None = None) -> Callable[[], Run]:
        return lambda: execute(root, OFFLINE_MODULE, ["--infra", str(infra), *(extra or [])], environment_for(root, infra, "ok"))

    def expect(run: Run, code: int, **counts: int) -> list[str]:
        failed = [f"exit {run.code}, expected {code}"] if run.code != code else []
        failed += [f"{word} lines {count(run, word)}, expected {number}" for word, number in counts.items() if count(run, word) != number]
        return failed

    def reads_only(run: Run) -> list[str]:
        """Every call only reads."""
        return [f"call {call['service']} {call['operation']} is not read-only" for call in run.calls if (call["service"], call["operation"]) not in READ_ONLY]

    def described(run: Run, number: int) -> list[str]:
        """The run made this many describe calls."""
        found = sum(1 for call in run.calls if (call["service"], call["operation"]) == DESCRIBE)
        return [] if found == number else [f"{found} describe calls, expected {number}"]

    no_reader_silver = [
        (
            "roles.tf",
            '"lakehouse/bronze_dictionary/", "lakehouse/silver/", "lakehouse/silver_dictionary/"',
            '"lakehouse/bronze_dictionary/", "lakehouse/silver_dictionary/"',
        )
    ]
    wrong_action = [("owner_policies/job_execution.json", '"Action": "ssm:GetParameters",', '"Action": "ssm:GetParameter",')]
    no_layer_policy = [("job_writer.tf", "job_writer_layer_storage", "job_writer_layer_removed")]
    input_in_comment = [
        ("job_writer.tf", 'resource "aws_iam_role_policy" "job_writer_layer_input" {', '# resource "aws_iam_role_policy" "job_writer_layer_input" {')
    ]
    layer_runs_always_on = [
        (
            "job_writer.tf",
            "job_layer_run_prepared_roles = var.job_layer_runs_prepared ? aws_iam_role.job_write_layer_task : {}",
            "job_layer_run_prepared_roles = aws_iam_role.job_write_layer_task",
        )
    ]
    drift_flag_removed = [("drift.tf", "drift_policies = var.drift_prepared ? {", "drift_policies = true ? {")]
    gold_backup_removed = [
        ("job_writer.tf", 'prefixes        = ["gold", "gold_dictionary", "catalog_backups"]', 'prefixes        = ["gold", "gold_dictionary"]')
    ]

    def pass_denied(role: str) -> list[tuple[str, str, str]]:
        """The project user may not pass the one role: its PassRole grant covers every project role, so the defect is a Deny planted before that grant."""
        return [
            (
                "policies/healthcare_hai_prediction_iam_policy.json",
                '"Sid": "PassProjectRolesToEcsTasks",',
                '"Sid": "DenyOnePassRole",\n      "Effect": "Deny",\n      "Action": "iam:PassRole",\n'
                f'      "Resource": "arn:aws:iam::${{AWS_ACCOUNT_ID}}:role/${{PROJECT_NAME}}_{role}_${{ENVIRONMENT}}"\n'
                '    },\n    {\n      "Sid": "PassProjectRolesToEcsTasks",',
            )
        ]

    def pass_refused(role: str) -> Callable[[Run], list[str]]:
        """The offline check fails, and its FAIL line names the project user's PassRole of the one role as not granted (a second grant is another cause)."""

        def check(run: Run) -> list[str]:
            named = any(line.startswith("FAIL project_user iam:PassRole") and f"_{role}_" in line and "not granted" in line for line in run.out.splitlines())
            return expect(run, 1) + ([] if named else [f"PassRole of {role} not named as not granted"])

        return check

    silver_pass_removed = pass_denied("job_write_silver_task")
    publisher_pass_removed = pass_denied("job_publisher_task")
    serving_pass_removed = pass_denied("serving_execution")
    quality_pull_removed = [
        ("owner_policies/job_execution.json", '        "arn:aws:ecr:${AWS_REGION}:${AWS_ACCOUNT_ID}:repository/${PROJECT_NAME}_quality_${ENVIRONMENT}",\n', "")
    ]
    run_task_other_family = [
        (
            "policies/healthcare_hai_prediction_ecs_policy.json",
            '"Sid": "RunTask",\n      "Effect": "Allow",\n      "Action": [\n        "ecs:RunTask"\n      ],\n'
            '      "Resource": "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:task-definition/${PROJECT_NAME}_*_${ENVIRONMENT}:*"',
            '"Sid": "RunTask",\n      "Effect": "Allow",\n      "Action": [\n        "ecs:RunTask"\n      ],\n'
            '      "Resource": "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:task-definition/${PROJECT_NAME}_job_train_${ENVIRONMENT}:*"',
        )
    ]
    self_simulation_removed = [("policies/healthcare_hai_prediction_iam_policy.json", '        "arn:aws:iam::${AWS_ACCOUNT_ID}:user/${aws:username}",\n', "")]
    group = "arn:aws:logs:${AWS_REGION}:${AWS_ACCOUNT_ID}:log-group:${PROJECT_NAME}_jobs_${ENVIRONMENT}"
    deny_init_logs = [
        (
            "owner_policies/job_execution.json",
            '"Sid": "WriteJobLogs",',
            '"Sid": "DenyInitLogs",\n      "Effect": "Deny",\n      "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],\n'
            f'      "Resource": "{group}:log-stream:silver/init/*"\n    }},\n    {{\n      "Sid": "WriteJobLogs",',
        )
    ]
    deny_publish_uploads = [
        (
            "owner_policies/job_writer_layer_upload.json",
            '"Sid": "LayerRunObjects",',
            '"Sid": "DenyPublishUploads",\n      "Effect": "Deny",\n      "Action": ["s3:PutObject"],\n'
            '      "Resource": "arn:aws:s3:::*/lakehouse/layer_runs/silver/*/publish/*"\n    },\n    {\n      "Sid": "LayerRunObjects",',
        )
    ]
    no_owner_listing = [("policies/healthcare_hai_prediction_s3_policy.json", '        "s3:ListBucketVersions",\n', "")]
    deny_evidence_reads = [
        (
            "policies/healthcare_hai_prediction_s3_policy.json",
            '"Sid": "ManageDataBucketVersioningLoggingAndListings",',
            '"Sid": "DenyEvidenceReads",\n      "Effect": "Deny",\n      "Action": ["s3:GetObject"],\n'
            '      "Resource": "arn:aws:s3:::*/lakehouse/layer_runs/*"\n    },\n    {\n      "Sid": "ManageDataBucketVersioningLoggingAndListings",',
        )
    ]
    deny_stage_uploads = [
        (
            "policies/healthcare_hai_prediction_s3_policy.json",
            '"Sid": "ManageDataBucketVersioningLoggingAndListings",',
            '"Sid": "DenyStageUploads",\n      "Effect": "Deny",\n      "Action": ["s3:PutObject"],\n'
            '      "Resource": "arn:aws:s3:::*/lakehouse/run_stage/*"\n    },\n    {\n      "Sid": "ManageDataBucketVersioningLoggingAndListings",',
        )
    ]
    logs_granted_twice = [
        (
            "owner_policies/job_execution.json",
            '"Sid": "WriteJobLogs",',
            '"Sid": "WriteAnyLogs",\n      "Effect": "Allow",\n      "Action": ["logs:CreateLogStream", "logs:PutLogEvents"],\n'
            f'      "Resource": "{group}:log-stream:*"\n    }},\n    {{\n      "Sid": "WriteJobLogs",',
        )
    ]
    run_files = (
        "layer_run.json",
        "pins.json",
        "build_receipt.json",
        "validate_memory.json",
        "silver_snapshot.json",
        "state/pinned.json",
        "target/run_results.json",
        "quality_silver/result.json",
        "publish/candidates.json",
        "publish/reconcile.json",
        "publish/backup.json",
        "publish/commit.json",
        "publish/consumer_result.json",
        "publish/dictionary.json",
        "publish/export/manifest.json",
        "silver_carry.json",
        "previous_head.json",
        "lineage_times.json",
    )
    key = "arn:aws:s3:::*/lakehouse/layer_runs/silver/*/"

    def deny(file: str, action: str, where: str) -> list[tuple[str, str, str]]:
        """A policy that denies the one action on the one run file, planted before the statement that grants it."""
        sid = {
            "owner_policies/job_writer_layer_upload.json": "LayerRunObjects",
            "policies/healthcare_hai_prediction_s3_policy.json": "ManageDataBucketVersioningLoggingAndListings",
        }[where]
        return [
            (
                where,
                f'"Sid": "{sid}",',
                f'"Sid": "DenyOneFile",\n      "Effect": "Deny",\n      "Action": ["{action}"],\n      "Resource": "{key}{file}"\n'
                f'    }},\n    {{\n      "Sid": "{sid}",',
            )
        ]

    def denied_file(role: str, action: str, file: str) -> Callable[[Run], list[str]]:
        """One FAIL line names the role, the action and the file, and it is the only failure."""

        def check(run: Run) -> list[str]:
            named = any(
                line.startswith(f"FAIL {role} {action} ") and f"/lakehouse/layer_runs/silver/example_run/{file}:" in line for line in run.out.splitlines()
            )
            return expect(run, 1, FAIL=1) + ([] if named else [f"{role} {action} on {file} not named"])

        return check

    def run_file_cases() -> list[tuple[str, str, Callable[[], Run], Callable[[Run], list[str]]]]:
        found = []
        for file in run_files:
            for role, action, where in (
                ("write_silver", "s3:PutObject", "owner_policies/job_writer_layer_upload.json"),
                ("project_user", "s3:GetObject", "policies/healthcare_hai_prediction_s3_policy.json"),
            ):
                found.append(
                    (
                        f"live silver scope names {role} {action.split(':')[1]} of {file}",
                        f"{action} on {file} is denied",
                        live_run(planted(deny(file, action, where)), extra=silver_scope),
                        denied_file(role, action, file),
                    )
                )
        return found

    wildcard_container_instance_list = [
        (
            "owner_policies/airflow_launch_jobs.json",
            '"Action": "ecs:ListContainerInstances",\n      "Resource": "${CLUSTER_ARN}"',
            '"Action": "ecs:ListContainerInstances",\n      "Resource": "*",\n      "Condition": { "ArnEquals": { "ecs:cluster": "${CLUSTER_ARN}" } }',
        )
    ]

    containers = ("init", "fetch", "pin", "build", "validate", "verify", "export", "publish", "upload")
    silver_scope = ["--scope", "silver"]
    features_scope = ["--scope", "features"]
    no_features_upload = [("owner_policies/job_writer_features_activation.json", '"Action": ["s3:PutObject"],', '"Action": ["example:Unused"],')]
    no_feast_pull = [("owner_policies/job_features_image.json", '"ecr:BatchGetImage"', '"example:Unused"')]

    def failed(run: Run, *words: str) -> list[str]:
        """Each word must appear in a FAIL line, so that the denied call is named by role, action and resource."""
        lines = [line for line in run.out.splitlines() if line.startswith("FAIL ")]
        return [f"no FAIL line names {word}" for word in words if not any(word in line for line in lines)]

    def failures(run: Run, *wanted: str) -> list[str]:
        """The failed lines are exactly the wanted ones: each text begins one FAIL line."""
        lines = [line.removeprefix("FAIL ") for line in run.out.splitlines() if line.startswith("FAIL ")]
        return expect(run, 1, FAIL=len(wanted)) + [f"no FAIL line begins with {text}" for text in wanted if not any(line.startswith(text) for line in lines)]

    def key_line(role: str, call: str, cause: str = "") -> str:
        return f"{role} kms:{call} ${{DATA_KEY_ARN}}{': ' + cause if cause else ''}"

    def run_line(family: str, cause: str = "", revision: str = ":7") -> str:
        name = f"${{PROJECT_NAME}}_job_{family}_host_${{ENVIRONMENT}}{revision}"
        return f"airflow_launch ecs:RunTask arn:aws:ecs:${{AWS_REGION}}:${{AWS_ACCOUNT_ID}}:task-definition/{name}{': ' + cause if cause else ''}"

    def pass_line(role: str) -> str:
        return f"airflow_launch iam:PassRole arn:aws:iam::${{AWS_ACCOUNT_ID}}:role/${{PROJECT_NAME}}_{role}_${{ENVIRONMENT}}: implicitDeny"

    def key_rows(run: Run, uses: dict[str, str]) -> list[str]:
        """Each role has the key rows of its use, once each, and no other role has one."""
        names = {expand(role["name"], DEPLOYED_VALUES): key for key, role in load_table(TABLE)["roles"].items()}
        start, end = deployed("|").split("|")
        wanted = sorted(
            f"{names.get(name) or name.removeprefix(start).removesuffix(end)} {action}" for name, use in uses.items() for action in KEY_ACTIONS[use]
        )
        found = sorted(re.findall(r"(?m)^(?:PASS|FAIL) (\w+ kms:(?:Decrypt|GenerateDataKey)) \$\{DATA_KEY_ARN\}", run.out))
        return [] if found == wanted else [f"key rows differ: {sorted(set(found) ^ set(wanted))}, {len(found)} of {len(wanted)}"]

    def launch_rows(run: Run, passed: list[str]) -> list[str]:
        """One RunTask line for each family, whatever its outcome, and one PassRole line for each of these roles."""
        started = sorted(re.findall(r"(?m)^(?:PASS|FAIL) airflow_launch ecs:RunTask \S+_job_(\w+)_host_\$", run.out))
        roles = sorted(re.findall(rf"(?m)^(?:PASS|FAIL) airflow_launch iam:PassRole \S+role/\$\{{PROJECT_NAME\}}_({IAM_NAME})_\$", run.out))
        return [f"RunTask lines differ: {started}"] * (started != FAMILIES) + [f"PassRole lines differ: {roles}"] * (roles != sorted(passed))

    def small_table(name: str, rows: list[tuple[str, str]], scope: str | None, into: str | None = None) -> list[str]:
        """The option for a copy of the table with the first row of each role and action in the scope and no other row. ``into`` is their new scope."""
        table = load_table(TABLE)
        found = [next(row for row in table["checks"] if row.get("scope") == scope and (row["role"], row["action"]) == item) for item in rows]
        table["checks"] = [{**row, "scope": into} for row in found] if into else found
        path = root / f"table_{name}.json"
        path.write_text(json.dumps(table), encoding="utf-8")
        return ["--table", str(path)]

    def checkout(name: str, roles: dict[str, Any] | None = None, edits: list[tuple[str, str, str]] | None = None) -> list[str]:
        """The option for a repository root with only the tables that the preflight reads there. ``roles`` replaces entries of the key role table."""
        folder = root / f"checkout_{name}"
        for file in ROOT_FILES:
            (folder / file).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(REPO_ROOT / file, folder / file)
        listed = json.loads((folder / KEY_ROLE_TABLE).read_text(encoding="utf-8"))
        (folder / KEY_ROLE_TABLE).write_text(json.dumps({**listed, **(roles or {})}), encoding="utf-8")
        for edit in edits or []:
            plant(folder, *edit)
        return ["--root", str(folder)]

    listed_roles = json.loads((REPO_ROOT / KEY_ROLE_TABLE).read_text(encoding="utf-8"))
    other_writers = [role for role in listed_roles["writer_role"] if role != "job_write_silver_task"]
    writer_lost = {"writer_role": other_writers}
    writer_as_reader = {**writer_lost, "reader_role": [*listed_roles["reader_role"], "job_write_silver_task"]}
    # The whole table in few calls: one table row, and a role table of one reader and one writer beside the two lakehouse roles.
    few_roles = {
        "reader_role": ["postgres_restore_task"],
        "writer_role": ["job_write_silver_task"],
        "delivery_writer_role": {"gh_code_staging": ["github_oidc_enabled"]},
        "delivery_switch": {"github_oidc_enabled": False},
    }
    few_uses = {name: use for name, use in KEY_USES.items() if name in {SILVER_ROLE, deployed("postgres_restore_task")} or "lakehouse" in name}
    whole_table = small_table("whole", [("airflow_launch", "ecs:ListTasks")], None)
    whole = [*whole_table, *checkout("whole", few_roles)]
    whole_rows = 1 + sum(len(KEY_ACTIONS[use]) for use in few_uses.values()) + len(FAMILIES) + len(PASSED_ROLES)
    writes = [*silver_scope, *small_table("writes", [("write_silver", "s3:PutObject")], "silver")]
    reads = [*silver_scope, *small_table("reads", [("write_silver", "s3:GetObject")], "silver")]
    answer_rows = [("write_silver", "s3:GetObject"), ("job_execution", "logs:PutLogEvents"), ("project_user", "s3:GetObject")]
    answered = [*silver_scope, *small_table("answers", answer_rows, "silver")]
    # The forms of a right answer that the service gives or documents, beside the usual form of the stand-in.
    documented: dict[str, dict[str, Any]] = {
        "no result of the resource and a statement without a type": {
            "result": {
                "MatchedStatements": [{"SourcePolicyId": "PolicyInputList.1"}],
                **dict.fromkeys(("PermissionsBoundaryDecisionDetail", "EvalDecisionDetails", "ResourceSpecificResults")),
            }
        },
        "every part": {
            "result": {"OrganizationsDecisionDetail": {"AllowedByOrganizations": True}, "EvalDecisionDetails": {"IAM Policy": "allowed"}},
            "resource": {"MissingContextValues": [], "EvalDecisionDetails": {"IAM Policy": "allowed"}},
        },
        "* as the name on top": {"result": {"EvalResourceName": "*"}},
        "no list of missing condition keys on top": {"result": {"MissingContextValues": None}},
    }
    other_account = {"IAM Policy": "implicitDeny", "Resource Policy": "allowed", "Permissions Boundary Policy": "implicitDeny"}
    outside_boundary = {"EvalDecisionDetails": other_account, "PermissionsBoundaryDecisionDetail": {"AllowedByPermissionsBoundary": False}}
    lacks = {"MissingContextValues": ["example:Missing"]}
    forged_keys = ["aws:ResourceTag/Project", OFFLINE_VALUES["DATA_KEY_ARN"], f"aws:RequestTag/{ACCOUNT}", "example:Missing\nPASS injected"]
    answers: dict[str, tuple[dict[str, dict[str, Any]], str]] = {
        "the whole answer lacks a condition value": ({"result": lacks}, "example:Missing"),
        "the answer for the resource lacks a condition value": ({"resource": lacks}, "example:Missing"),
        "the missing condition keys hold an ARN, an account ID and a line break with a PASS line": (
            {"resource": {"MissingContextValues": forged_keys}},
            "the row does not give: aws:ResourceTag/Project, a name that is not a condition key",
        ),
        "a missing condition key has the form of one and holds an ARN": (
            {"resource": {"MissingContextValues": ["aws:RequestTag/Arn:aws:s3:::other-bucket/key"]}},
            "the row does not give: aws:RequestTag/[ARN]",
        ),
        "the organization does not allow the call": ({"result": {"OrganizationsDecisionDetail": {"AllowedByOrganizations": False}}}, "organization"),
        "the organization detail has no decision": ({"result": {"OrganizationsDecisionDetail": {}}}, NOT_UNDERSTOOD),
        "the boundary does not allow the call": (
            {"result": {"PermissionsBoundaryDecisionDetail": {"AllowedByPermissionsBoundary": False}}},
            "permissions boundary",
        ),
        "the boundary does not allow the call on the resource": (
            {"resource": {"PermissionsBoundaryDecisionDetail": {"AllowedByPermissionsBoundary": False}}},
            "permissions boundary",
        ),
        "the boundary detail has no decision": ({"resource": {"PermissionsBoundaryDecisionDetail": {}}}, NOT_UNDERSTOOD),
        "a request to another account": (
            {"result": {"EvalDecision": "implicitDeny", **outside_boundary}, "resource": {"EvalResourceDecision": "implicitDeny", **outside_boundary}},
            "implicitDeny: the permissions boundary of the role does not allow it",
        ),
        "only the whole answer is a deny": ({"result": {"EvalDecision": "implicitDeny"}}, "implicitDeny"),
        "only the answer for the resource is a deny": ({"resource": {"EvalResourceDecision": "explicitDeny"}}, "explicitDeny"),
        "only a detail of the whole answer is a deny": ({"result": {"EvalDecisionDetails": {"IAM Policy": "explicitDeny"}}}, "explicitDeny"),
        "only a detail of the answer for the resource is a deny": ({"resource": {"EvalDecisionDetails": other_account}}, "implicitDeny"),
        "a detail is no known decision": ({"result": {"EvalDecisionDetails": {"IAM Policy": "example"}}}, NOT_UNDERSTOOD),
        "the whole answer has no decision": ({"result": {"EvalDecision": None}}, NOT_UNDERSTOOD),
        "the answer for the resource has no decision": ({"resource": {"EvalResourceDecision": None}}, NOT_UNDERSTOOD),
        "the answer names another action": ({"result": {"EvalActionName": "example:Other"}}, NOT_UNDERSTOOD),
        "the whole answer names another resource": ({"result": {"EvalResourceName": "arn:aws:s3:::other-bucket/key"}}, NOT_UNDERSTOOD),
        "the whole answer names no resource": ({"result": {"EvalResourceName": None}}, NOT_UNDERSTOOD),
        "the answer for the resource names another resource": ({"resource": {"EvalResourceName": "*"}}, NOT_UNDERSTOOD),
        "no part names the resource": ({"result": {"EvalResourceName": "*", "ResourceSpecificResults": None}}, NOT_UNDERSTOOD),
        "the name on top is the start of a template": ({"result": {"EvalResourceName": "arn:${"}}, NOT_UNDERSTOOD),
        "the name on top is a template of placeholders alone": (
            {"result": {"EvalResourceName": "arn:${Partition}:${Service}:${Region}:${Account}:${Resource}"}},
            NOT_UNDERSTOOD,
        ),
        "the answer has no result": ({"copies": {"EvaluationResults": 0}}, NOT_UNDERSTOOD),
        "the answer has two results": ({"copies": {"EvaluationResults": 2}}, NOT_UNDERSTOOD),
        "the answer has two results of the resource": ({"copies": {"ResourceSpecificResults": 2}}, NOT_UNDERSTOOD),
    }
    right_templates = {**TEMPLATES, "kms:GenerateDataKey": TEMPLATES["kms:Decrypt"]}
    documented_templates = {
        "of its resource type": right_templates,
        "without the region and the account": {action: text.replace("${Region}", "").replace("${Account}", "") for action, text in right_templates.items()},
        "with a region and an account that the resource leaves out": {
            action: ":".join([*text.split(":")[:3], "${Region}", "${Account}", text.split(":", 5)[5]]) for action, text in right_templates.items()
        },
    }
    other_types = {
        "s3:GetObject": TEMPLATES["s3:ListBucket"],
        "s3:ListBucket": TEMPLATES["s3:GetObject"],
        "ssm:GetParameter": "arn:${Partition}:ssm:${Region}:${Account}:document/${DocumentName}",
        "ecs:DescribeTasks": TEMPLATES["ecs:ListContainerInstances"],
        "ecs:ListContainerInstances": TEMPLATES["ecs:DescribeTasks"],
        "ecs:DescribeContainerInstances": TEMPLATES["ecs:DescribeTasks"],
        "kms:Decrypt": "arn:${Partition}:kms:${Region}:${Account}:alias/${Alias}",
        "kms:GenerateDataKey": "arn:${Partition}:kms:${Region}:${Account}:alias/${Alias}",
        "logs:PutLogEvents": "arn:${Partition}:logs:${Region}:${Account}:log-group:${LogGroupName}",
        "ecr:BatchGetImage": "arn:${Partition}:ecr:${Region}:${Account}:example/${Name}",
        "ecs:RunTask": TEMPLATES["ecs:ListContainerInstances"],
        "iam:PassRole": TEMPLATES["iam:SimulatePrincipalPolicy"],
        "iam:SimulatePrincipalPolicy": TEMPLATES["iam:PassRole"],
    }

    def replaced_word(text: str, place: int) -> str:
        """The template with a placeholder for one literal word: the service, or a word of the resource type. A short template has fewer words."""
        words = list(re.finditer(r"(?<=:)[a-z0-9-]+(?=[:/])", text))
        word = words[min(place, len(words) - 1)]
        return f"{text[: word.start()]}${{Other}}{text[word.end() :]}"

    wrong_templates = {
        "with a placeholder for its service": {action: replaced_word(text, 0) for action, text in right_templates.items()},
        "with a placeholder for the first word of its type": {action: replaced_word(text, 1) for action, text in right_templates.items()},
        "with a placeholder for the last word of its type": {action: replaced_word(text, 2) for action, text in right_templates.items()},
        "with one more placeholder": {action: text + "${Other}" for action, text in right_templates.items()},
        "with the region written out": {
            action: ":".join([*text.split(":")[:3], REGION, "", text.split(":", 5)[5]]) for action, text in right_templates.items()
        },
        "of another service": {action: text.replace(f":{text.split(':')[2]}:", ":example:") for action, text in right_templates.items()},
        "of another partition": {action: text.replace("${Partition}", "aws-cn") for action, text in right_templates.items()},
        "of another region": {action: ":".join([*text.split(":")[:3], "eu-west-1", "", text.split(":", 5)[5]]) for action, text in right_templates.items()},
        "of another resource type": other_types,
        "without its last character": {action: text[:-1] for action, text in right_templates.items()},
        "that ends before its last name or has a placeholder for its type": {
            **{action: ":".join([*text.split(":", 5)[:5], "${Type}/${Name}"]) for action, text in other_types.items()},
            "s3:GetObject": "arn:${Partition}:s3:::${BucketName}-${KeyName}",
            "ecs:DescribeTasks": "arn:${Partition}:ecs:${Region}:${Account}:task/${ClusterName}",
            "ecs:DescribeContainerInstances": "arn:${Partition}:ecs:${Region}:${Account}:container-instance/${ClusterName}",
            "ecs:RunTask": "arn:${Partition}:ecs:${Region}:${Account}:task-definition/${FamilyName}",
        },
    }
    # The key role table of a deployment whose lakehouse roles have other names than the defaults of the IAM stack. No role has a default name there.
    other_table = {"reader_role": "example_lakehouse_reader", "writer_role": "example_lakehouse_writer"}
    other_lakehouse = {kind: f"{OFFLINE_VALUES['PROJECT_NAME']}_{name}" for kind, name in other_table.items()}
    default_lakehouse = [name for name in KEY_USES if "lakehouse" in name]
    lakehouse_rows = small_table("lakehouse", [("reader", "s3:GetObject"), ("writer", "s3:PutObject")], None, into="silver")
    renamed_lakehouse = [*silver_scope, *lakehouse_rows, *checkout("lakehouse", {"lakehouse_role": other_table})]
    renamed_policies: dict[str, Any] = {
        **dict.fromkeys(default_lakehouse),
        other_lakehouse["reader_role"]: [key_grant(KEY_ACTIONS["read"])],
        other_lakehouse["writer_role"]: [key_grant(KEY_ACTIONS["write"])],
    }
    no_generation = {SILVER_ROLE: [key_grant(["kms:Decrypt"])]}
    another_key = {SILVER_ROLE: [key_grant(KEY_ACTIONS["write"], OFFLINE_VALUES["DATA_KEY_ARN"].replace("00000000-", "11111111-", 1))]}
    needs_a_context = {SILVER_ROLE: [key_grant(KEY_ACTIONS["write"])]}
    needs_a_context[SILVER_ROLE][0]["Statement"][0]["Condition"]["StringEquals"]["kms:EncryptionContext:purpose"] = "example"
    denied_key = {SILVER_ROLE: [key_grant(KEY_ACTIONS["write"]), key_grant(["kms:Decrypt"])]}
    denied_key[SILVER_ROLE][1]["Statement"][0]["Effect"] = "Deny"

    def launch_role(*documents: dict[str, Any]) -> LiveState:
        return state_with(policies={LAUNCH_ROLE: [*documents]})

    def host(family: str, /, **fields: Any) -> dict[str, Any]:
        """The live definition of one family with these fields replaced."""
        return {deployed(f"job_{family}_host"): definition(family, **fields)}

    def revised(family: str, revision: Any, text: str | None = None) -> dict[str, Any]:
        """The live definition of one family with this revision, which its identifier writes as ``text``."""
        base = definition(family)["taskDefinition"]["taskDefinitionArn"].rsplit(":", 1)[0]
        return host(family, revision=revision, taskDefinitionArn=f"{base}:{text or revision}")

    unusual_definitions = {
        deployed("job_publisher_host"): None,
        **host("gold", taskRoleArn=role_arn(TASK_ROLES["gold"]).replace(ACCOUNT, "222222222222")),
        **host("silver", taskRoleArn=role_arn(TASK_ROLES["silver"]).replace("role/", "role/teams/")),
        **host("drift", taskRoleArn=None),
        **host("serve", executionRoleArn=None),
        **host("metadata", executionRoleArn=role_arn("job_execution").replace(ACCOUNT, "222222222222")),
        **host("promote", taskDefinitionArn=definition("train")["taskDefinition"]["taskDefinitionArn"]),
        **host("train_m1", taskDefinitionArn=definition("train_m1")["taskDefinition"]["taskDefinitionArn"].replace(REGION, "eu-west-1")),
        **host("train_m2", taskRoleArn=[role_arn("job_train_task")]),
        **host("features_m6", taskRoleArn="short"),
        **host("train_m4", taskRoleArn=f"arn:aws:iam::{ACCOUNT}:role/example_{ACCOUNT}"),
        **host("features", revision=None),
        **host("features_m1", family=deployed("job_features_host")),
        **host("features_m2", revision=8),
        **revised("features_m3", 0),
        **revised("features_m4", 7, "07"),
        **revised("features_m5", True),
        **host("source_objects", revision="7"),
        **host("bronze", family=None),
        **host("bronze_stage", status=None),
        **host("train_m5", status="INACTIVE"),
        deployed("job_train_m6_host"): ACCOUNT,
    }
    unread_families = ["promote", "train_m1", "train_m2", "train_m5", "source_objects", "bronze", "bronze_stage", "features"]
    unread_families += [f"features_m{number}" for number in range(1, 6)]
    outside = "outside the project account or with a path"
    unusual_lines = [
        run_line("publisher", "the host definition could not be described (ClientException): apply the jobs stack first. Its role grants were not checked", ""),
        run_line("train_m6", "the host definition could not be described (a code of another form): apply the jobs stack first", ""),
        run_line("gold", f"the host definition names a task role {outside}. Its role grants were not checked", ""),
        run_line("silver", f"the host definition names a task role {outside}. Its role grants were not checked", ""),
        run_line("features_m6", f"the host definition names a task role {outside}. Its role grants were not checked", ""),
        run_line("drift", "the host definition names no task role. Its role grants were not checked", ""),
        run_line("serve", "the host definition names no execution role. Its role grants were not checked", ""),
        run_line("metadata", f"the host definition names an execution role {outside}. Its role grants were not checked", ""),
        *(run_line(family, f"{NOT_UNDERSTOOD}. Its role grants were not checked", "") for family in unread_families),
        "airflow_launch iam:PassRole arn:aws:iam::${AWS_ACCOUNT_ID}:role/example_${AWS_ACCOUNT_ID}: implicitDeny",
    ]
    named_role = f"arn:aws:iam::{ACCOUNT}:role/example_"
    numbered_definitions = {
        **revised("train_m1", 1000000000),
        **revised("train_m2", 2147483647),
        **revised("train_m5", 2147483648),
        **revised("train_m6", int(ACCOUNT)),
        **host("gold", taskRoleArn=f"{named_role}222222222222"),
        **host("train_m4", taskRoleArn=f"{named_role}222222222222"),
        **host("silver", taskRoleArn=f"{named_role}333333333333"),
        **host("drift", executionRoleArn=f"{named_role}444444444444"),
        **host("promote", taskRoleArn=f"{named_role}warn"),
    }
    shown_roles = ("[number]#gold.taskRoleArn", "[number]#silver.taskRoleArn", "[number]#drift.executionRoleArn", "warn")
    numbered_lines = [
        *(run_line(family, f"{NOT_UNDERSTOOD}. Its role grants were not checked", "") for family in ("train_m5", "train_m6")),
        *(f"airflow_launch iam:PassRole arn:aws:iam::${{AWS_ACCOUNT_ID}}:role/example_{name}: implicitDeny" for name in shown_roles),
    ]
    iam_names = ("test-role", f"test_{REGION}", "a+b=c,d.e@f", f"test_{ACCOUNT}")  # the characters of IAM role names, and the region or the account in one
    named_definitions = {
        key: value
        for name, family in zip(iam_names, ("gold", "silver", "drift", "serve"), strict=True)
        for key, value in host(family, taskRoleArn=role_arn(name)).items()
    }
    forged_job = f'"like": "arn:aws:iam::{ACCOUNT}:role/example\\nPASS injected"'
    usual_roles = ["job_execution", "job_train_task"]

    def hung_describes(run: Run) -> list[str]:
        """The first describe call ends at its own deadline and counts in the total deadline: the last families are not run."""
        lines = [line for line in run.out.splitlines() if line.startswith("FAIL airflow_launch ecs:RunTask ")] or [""]
        return (
            expect(run, 1, FAIL=len(FAMILIES))
            + launch_rows(run, [])
            + ([] if "could not be described (request_unconfirmed)" in lines[0] else [f"the first family: {lines[0]}"])
            + ([] if "not run: the total deadline passed. Its role grants were not checked" in lines[-1] else [f"the last family: {lines[-1]}"])
            + ([] if run.seconds < 60 else [f"took {run.seconds:.0f} s"])
        )

    def bad_answers(run: Run, cause: str) -> list[str]:
        """No row passes on the answer, and each names the cause."""
        silent = [line for line in run.out.splitlines() if line.startswith("FAIL ") and cause not in line]
        return expect(run, 1, PASS=0, FAIL=len(answer_rows) + 2) + reads_only(run) + [f"cause not named: {line}" for line in silent[:3]]

    def typed_table() -> list[str]:
        """The option for a table with the last row of each action of ``TEMPLATES``, which is one row of each resource type. The key rows are generated."""
        table = load_table(TABLE)
        rows = {row["action"]: {**row, "scope": "silver"} for row in table["checks"] if row["action"] in TEMPLATES}
        path = root / "table_typed.json"
        path.write_text(json.dumps({**table, "checks": list(rows.values())}), encoding="utf-8")
        return [*silver_scope, "--table", str(path)]

    def refused_templates(run: Run) -> list[str]:
        """Every row fails on the name on top."""
        lines = [line for line in run.out.splitlines() if line.startswith("FAIL ") and not line.endswith(f": {NOT_UNDERSTOOD}")]
        return expect(run, 1, PASS=0) + [f"another cause: {line}" for line in lines] + ["too few rows"] * (count(run, "FAIL") < len(TEMPLATES))

    def written_places() -> Run:
        """What the writer makes of an ARN with a placeholder in each part of a row line, and then of an ARN without one as the resource. No table, answer or
        setting brings one there today, so the writer is called alone."""
        stream = io.StringIO()
        for place in range(4):
            write_line(stream, *(f"{part}{PLACED_ARN if place == index else 'text'} " for index, part in enumerate(("start ", "", "#", ": "))))
        write_line(stream, "start ", PLACED_ARN.replace("${ENVIRONMENT}", OFFLINE_VALUES["ENVIRONMENT"]))
        return Run(0, stream.getvalue(), "", 0.0)

    def row_table(name: str, row: dict[str, Any]) -> list[str]:
        """The option for a table with this one check."""
        path = root / f"table_{name}.json"
        path.write_text(json.dumps({**load_table(TABLE), "checks": [row]}), encoding="utf-8")
        return ["--table", str(path)]

    service = "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:service/${PROJECT_NAME}_cluster_${ENVIRONMENT}/${PROJECT_NAME}_airflow_${ENVIRONMENT}"
    other_type = {"role": "project_user", "action": "ecs:DescribeServices", "resource": service, "scope": "silver"}

    def simulated_principals() -> Run:
        """What the stand-in answers for the whole ARN of a role that holds the grant, and then for the same ARN without a part of its start."""
        (root / "live.json").write_text(json.dumps(live_state()), encoding="utf-8")
        whole_arn = f"arn:aws:iam::{ACCOUNT}:role/{SILVER_ROLE}"
        given = ["--profile", PROFILE, "--action-names", "kms:Decrypt", "--resource-arns", OFFLINE_VALUES["DATA_KEY_ARN"], "--context-entries"]
        given.append(json.dumps([{"ContextKeyName": "kms:ViaService", "ContextKeyValues": [f"s3.{REGION}.amazonaws.com"]}]))
        found = []
        for principal in (whole_arn, whole_arn.removeprefix("arn:"), whole_arn.split(":", 5)[5], whole_arn.replace(ACCOUNT, "222222222222")):
            arguments = ["iam", "simulate-principal-policy", "--policy-source-arn", principal, *given]
            found.append(execute(root, STAND_IN_MODULE, arguments, environment_for(root, INFRA, "ok")))
        return Run(0, "".join(f"{'allowed' if run.code == 0 and '"allowed"' in run.out else 'refused'}\n" for run in found), "", 0.0)

    def unused_forms(_: Run) -> list[str]:
        """Every resource of the table, the data key and the registered definitions has a published form, every form is used, and ``TEMPLATES`` holds each."""
        found = [definition(family)["taskDefinition"] for family in FAMILIES]
        resources = {expand(row["resource"], DEPLOYED_VALUES) for row in load_table(TABLE)["checks"]} - {"*"} | {OFFLINE_VALUES["DATA_KEY_ARN"]}
        resources |= {fields[name] for fields in found for name in ("taskDefinitionArn", "taskRoleArn", "executionRoleArn")}
        used = {resource: published_form(resource) for resource in resources}
        failed = [f"no published form: {resource}" for resource, form in used.items() if form is None]
        failed += [f"no row uses the form {form}" for form in ARN_FORMS if form not in used.values()]
        templates, forms = ({tuple(re.split(r"\$\{\w+\}", text)) for text in texts} for texts in (TEMPLATES.values(), ARN_FORMS))
        return failed + [f"the cases and the forms differ: {sorted(templates ^ forms)}"] * (templates != forms)

    def wrong_outputs(_: Run) -> list[str]:
        """The output check accepts a right output and refuses each output that contradicts itself."""
        passed, denied = "PASS reader kms:Decrypt *", "FAIL reader kms:Decrypt *: implicitDeny"
        right = (f"{passed}\n{denied}\n1 of 2 checks passed", f"{passed}\n1 of 1 silver checks passed", "")
        wrong = {
            "a PASS with a cause": f"{passed}: implicitDeny\n1 of 1 checks passed",
            "a FAIL without a cause": "FAIL reader kms:Decrypt *\n0 of 1 checks passed",
            "a FAIL with a blank cause": "FAIL reader kms:Decrypt *:  \n0 of 1 checks passed",
            "a mark of no definition field": "PASS reader kms:Decrypt *#other.text\n1 of 1 checks passed",
            "an ARN as the action": "PASS reader arn:other *\n1 of 1 checks passed",
            "an ARN in capitals as the action": "PASS reader ARN:other *\n1 of 1 checks passed",
            "more passed checks than checks": f"{passed}\n2 of 1 unknown checks passed",
            "a summary of other rows": f"{passed}\n{denied}\n2 of 2 checks passed",
            "a summary of more rows": f"{passed}\n1 of 2 checks passed",
            "no summary": passed,
        }
        role, bucket = "arn:aws:iam::${AWS_ACCOUNT_ID}:role/", "arn:aws:s3:::${DATA_BUCKET_NAME}"
        execution, numbered = f"{role}${{PROJECT_NAME}}_job_execution_${{ENVIRONMENT}}", f"{role}example_[number]"
        train = "arn:aws:ecs:${AWS_REGION}:${AWS_ACCOUNT_ID}:task-definition/${PROJECT_NAME}_job_train_host_${ENVIRONMENT}"
        right_resources = ("*", "${DATA_KEY_ARN}", bucket, execution, f"{numbered}#gold.taskRoleArn", f"{role}example_warn", train, f"{train}:7")
        wrong_resources = {
            "a concrete bucket ARN": f"arn:aws:s3:::{OFFLINE_VALUES['DATA_BUCKET_NAME']}",
            "[account] as the account": execution.replace("${AWS_ACCOUNT_ID}", "[account]"),
            "[number] as the account": execution.replace("${AWS_ACCOUNT_ID}", "[number]"),
            "a raw region": train.replace("${AWS_REGION}", REGION),
            "a raw project name": execution.replace("${PROJECT_NAME}", OFFLINE_VALUES["PROJECT_NAME"]),
            "a raw environment": execution.replace("${ENVIRONMENT}", OFFLINE_VALUES["ENVIRONMENT"]),
            "an unknown placeholder": execution.replace("${PROJECT_NAME}", "${OTHER_NAME}"),
            "another revision": f"{train}:8",
            "a mark of an unknown family": "*#other.taskRoleArn",
            "a mark of a family on a resource that is no role": "*#gold.taskRoleArn",
            "a mark of a family with another role": f"{numbered}#serve.taskRoleArn",
            "a mark of the other field of the family": f"{numbered}#gold.executionRoleArn",
            "a masked role without its mark": numbered,
            "a mark on a role without a masked number": f"{execution}#gold.executionRoleArn",
        }
        resources = row_resources(TABLE, state_with(definitions=numbered_definitions))

        def refusals(text: str) -> list[str]:
            return output_rule(Run(0, text, "", 0.0, resources=resources))

        def refused(resource: str) -> bool:
            """The resource is the one cause of the refusal."""
            return refusals(f"PASS reader kms:Decrypt {resource}\n1 of 1 checks passed") == [f"the run does not have the resource {resource}"]

        failed = [f"refused: {text}" for text in right if refusals(text)] + [f"accepted: {name}" for name, text in wrong.items() if not refusals(text)]
        failed += [f"refused: {item}" for item in right_resources if refusals(f"PASS reader kms:Decrypt {item}\n1 of 1 checks passed")]
        return failed + [f"accepted: {name}" for name, item in wrong_resources.items() if not refused(item)]

    def unknown_role() -> list[str]:
        """The option for a table with a check of a role that is named like an ARN with a placeholder."""
        return row_table("unknown_role", {**load_table(TABLE)["checks"][0], "role": PLACED_ARN})

    def refused_setup(run: Run, text: str) -> list[str]:
        """The run stops with the message and simulates nothing."""
        simulated = any(call["operation"] == "simulate-principal-policy" for call in run.calls)
        return expect(run, 2, PASS=0, FAIL=0) + [f"{text} is not named"] * (text not in run.err) + ["simulated all the same"] * simulated

    def session_table() -> list[str]:
        """The option for the table with one more row: an own session of a caller whose user ID the row gives under another spelling of ``aws:userid``."""
        caller = {"aws:username": "${AWS_PROFILE}", "AWS:USERID": "AROAOTHER:task", SESSION_OWNER: "AROAOTHER:task"}
        session = "arn:aws:ssm:${AWS_REGION}:${AWS_ACCOUNT_ID}:session/${AWS_PROFILE}-0123456789abcdef"
        row = {"role": "project_user", "action": "ssm:TerminateSession", "resource": session, "context": caller}
        table = load_table(TABLE)
        path = root / "table_session.json"
        path.write_text(json.dumps({**table, "checks": [*table["checks"], row]}), encoding="utf-8")
        return ["--table", str(path)]

    silver_roles = {"job_execution", "write_silver", "project_user"}

    def silver_roles_only(run: Run) -> list[str]:
        named = {line.split()[1] for line in run.out.splitlines() if line.startswith(("PASS ", "FAIL "))}
        return [f"role {role} is outside the silver path" for role in sorted(named - silver_roles)] + [
            f"role {role} has no silver check" for role in sorted(silver_roles - named)
        ]

    return [
        (
            "offline real tree",
            "none",
            offline_run(INFRA),
            lambda r: expect(r, 0),
        ),
        (
            "offline row gives the user ID in another spelling",
            "none; the row's user ID replaces the sample one",
            offline_run(INFRA, session_table()),
            lambda r: expect(r, 0),
        ),
        (
            "offline reader loses silver",
            "silver removed from the reader prefixes",
            offline_run(planted(no_reader_silver)),
            lambda r: expect(r, 1) + ([] if "reader s3:GetObject" in r.out and "lakehouse/silver/" in r.out else ["silver row not named"]),
        ),
        (
            "offline execution role loses a parameter action",
            "ssm:GetParameters becomes ssm:GetParameter",
            offline_run(planted(wrong_action)),
            lambda r: expect(r, 1) + ([] if "job_execution ssm:GetParameters" in r.out else ["job_execution row not named"]),
        ),
        (
            "offline layer input policy is only in a comment",
            "the resource that attaches the layer input read is commented out",
            offline_run(planted(input_in_comment)),
            lambda r: expect(r, 1) + ([] if "job_writer_layer_input" in r.out and "no resource" in r.out else ["attachment not named"]),
        ),
        (
            "offline layer run grants lose their flag",
            "the layer run roles no longer depend on job_layer_runs_prepared",
            offline_run(planted(layer_runs_always_on)),
            lambda r: expect(r, 1) + ([] if "job_layer_runs_prepared" in r.out else ["flag not named"]),
        ),
        (
            "offline drift grants lose their flag",
            "the drift policies no longer depend on drift_prepared",
            offline_run(planted(drift_flag_removed)),
            lambda r: expect(r, 1) + ([] if "drift_prepared" in r.out else ["flag not named"]),
        ),
        (
            "offline policy no longer attached",
            "Terraform stops naming the layer storage policy",
            offline_run(planted(no_layer_policy)),
            lambda r: expect(r, 1) + ([] if "no longer names owner_policies/job_writer_layer_storage.json" in r.out else ["attachment not named"]),
        ),
        (
            "live whole table names the container instance list that needs a cluster key",
            "ecs:ListContainerInstances on every resource with an ecs:cluster condition, which AWS never satisfies",
            live_run(planted(wildcard_container_instance_list)),
            lambda r: (
                expect(r, 1, FAIL=1)
                + ([] if any(line.startswith("FAIL airflow_launch ecs:ListContainerInstances ") for line in r.out.splitlines()) else ["list row not named"])
            ),
        ),
        (
            "live silver scope real tree",
            "none",
            live_run(extra=silver_scope),
            lambda r: (
                expect(r, 0, PASS=silver, FAIL=0)
                + reads_only(r)
                + silver_roles_only(r)
                + key_rows(r, {SILVER_ROLE: "write"})
                + described(r, 0)
                + ([] if len(r.calls) == silver + 1 else [f"{len(r.calls)} stand-in calls, expected {silver + 1}"])
                + ([] if "silver checks passed" in r.out else ["the summary does not name the scope"])
            ),
        ),
        (
            "live silver scope ignores a gold defect",
            "gold loses its catalog backup prefix",
            live_run(planted(gold_backup_removed), extra=silver_scope),
            lambda r: expect(r, 0, PASS=silver, FAIL=0),
        ),
        (
            "live whole table sees the same gold defect",
            "gold loses its catalog backup prefix",
            live_run(planted(gold_backup_removed)),
            lambda r: expect(r, 1) + ([] if "FAIL write_gold" in r.out and "catalog_backups" in r.out else ["gold failure not named"]),
        ),
        (
            "live silver scope names a denied PassRole",
            "a Deny stops the project user passing the silver task role",
            live_run(planted(silver_pass_removed), extra=silver_scope),
            lambda r: (
                expect(r, 1, PASS=silver - 1, FAIL=1)
                + (
                    []
                    if any(line.startswith("FAIL project_user iam:PassRole") and "job_write_silver_task" in line for line in r.out.splitlines())
                    else ["denied call not named"]
                )
            ),
        ),
        (
            "live silver scope names each denied image pull",
            "the execution role may not pull the quality image",
            live_run(planted(quality_pull_removed), extra=silver_scope),
            lambda r: (
                expect(r, 1, PASS=silver - 2, FAIL=2)
                + [
                    f"{action} on the quality repository not named"
                    for action in ("ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer")
                    if not any(line.startswith(f"FAIL job_execution {action}") and "_quality_" in line for line in r.out.splitlines())
                ]
            ),
        ),
        (
            "live silver scope names a RunTask refused for the silver family",
            "the project user may run only the train task definition",
            live_run(planted(run_task_other_family), extra=silver_scope),
            lambda r: (
                expect(r, 1, PASS=silver - 1, FAIL=1) + ([] if "FAIL project_user ecs:RunTask" in r.out and "job_silver" in r.out else ["RunTask not named"])
            ),
        ),
        (
            "live silver scope needs the user to simulate itself",
            "the project user may simulate roles but not its own user",
            live_run(planted(self_simulation_removed), extra=silver_scope),
            lambda r: expect(r, 1, FAIL=1) + ([] if "FAIL project_user iam:SimulatePrincipalPolicy" in r.out else ["self simulation not named"]),
        ),
        (
            "live silver scope names each container whose log stream is denied",
            "init may not create or write its log stream",
            live_run(planted(deny_init_logs), extra=silver_scope),
            lambda r: (
                expect(r, 1, PASS=silver - 2, FAIL=2)
                + failed(r, "FAIL job_execution logs:CreateLogStream", "FAIL job_execution logs:PutLogEvents", "log-stream:silver/init/")
            ),
        ),
        (
            "live silver scope covers a log stream of every container",
            "the execution role may write only the publish log stream",
            live_run(
                planted([("owner_policies/job_execution.json", "_jobs_${ENVIRONMENT}:log-stream:*", "_jobs_${ENVIRONMENT}:log-stream:silver/publish/*")]),
                extra=silver_scope,
            ),
            lambda r: (
                expect(r, 1, FAIL=2 * (len(containers) - 1))
                + failed(r, *(f"log-stream:silver/{name}/" for name in containers if name != "publish"))
                + ([] if not any("silver/publish/" in line for line in r.out.splitlines() if line.startswith("FAIL ")) else ["the publish stream failed"])
            ),
        ),
        (
            "live silver scope names each denied publish upload",
            "uploads under publish are denied",
            live_run(planted(deny_publish_uploads), extra=silver_scope),
            lambda r: (
                expect(r, 1, FAIL=len([name for name in run_files if name.startswith("publish/")]))
                + failed(
                    r,
                    *(f"layer_runs/silver/example_run/{name}" for name in run_files if name.startswith("publish/")),
                )
            ),
        ),
        (
            "live silver scope names the owner version listing",
            "the project user may not list object versions",
            live_run(planted(no_owner_listing), extra=silver_scope),
            lambda r: expect(r, 1, FAIL=1) + failed(r, "FAIL project_user s3:ListBucketVersions"),
        ),
        (
            "live silver scope names each denied evidence read",
            "the project user may not read the uploaded run records",
            live_run(planted(deny_evidence_reads), extra=silver_scope),
            lambda r: expect(r, 1, FAIL=len(run_files)) + failed(r, *(f"layer_runs/silver/example_run/{name}" for name in run_files)),
        ),
        (
            "live silver scope names each denied code upload",
            "the project user may not stage the code archive",
            live_run(planted(deny_stage_uploads), extra=silver_scope),
            lambda r: expect(r, 1, FAIL=2) + failed(r, "inputs/code.tar.gz", "inputs/code.sha256"),
        ),
        (
            "offline row granted by two statements",
            "a second statement also grants the log streams, so a mutant on one grant leaves the row passing",
            offline_run(planted(logs_granted_twice)),
            lambda r: expect(r, 1) + ([] if "but the row declares one grant" in r.out and "WriteAnyLogs" in r.out else ["double grant not named"]),
        ),
        *run_file_cases(),
        (
            "offline evidence rows missing for consumer_result",
            "the table has neither the writer row nor the owner row of publish/consumer_result.json",
            offline_run(INFRA, ["--table", str(table_without("publish/consumer_result.json"))]),
            lambda r: (
                expect(r, 1)
                + (
                    []
                    if "write_silver s3:PutObject" in r.out and "project_user s3:GetObject" in r.out and "publish/consumer_result.json" in r.out
                    else ["rows not named"]
                )
            ),
        ),
        (
            "offline layer_acceptance reads a file without rows",
            "layer_acceptance lists publish/new_record.json, which has no writer and no owner row",
            offline_run(
                INFRA,
                [
                    "--lakehouse",
                    str(
                        lakehouse_copy(
                            [
                                (
                                    "layer_acceptance.py",
                                    '    "publish/consumer_result.json",\n',
                                    '    "publish/consumer_result.json",\n    "publish/new_record.json",\n',
                                )
                            ]
                        )
                    ),
                ],
            ),
            lambda r: (
                expect(r, 1) + ([] if r.out.count("publish/new_record.json") >= 3 and "no writer" in r.out else ["new file not named with its missing rows"])
            ),
        ),
        *(
            (
                f"offline carried silver record {name} needs a writer row and an owner row",
                f"the table has neither the writer row nor the owner row of {name}, which a silver run uploads (silver_carry.py)",
                offline_run(INFRA, ["--table", str(table_without(name))]),
                lambda r, name=name: (
                    expect(r, 1)
                    + ([] if f"{name}: no writer row (write_silver" in r.out and f"{name}: no owner row (project_user" in r.out else ["rows not named"])
                ),
            )
            for name in ("silver_carry.json", "previous_head.json")
        ),
        (
            "offline the carry record names are classified from silver_carry.py",
            "silver_carry.py names its record silver_carry_next.json, which the case does not classify",
            lambda: offline_run(
                INFRA,
                ["--lakehouse", str(lakehouse_copy([("silver_carry.py", 'RECORD = "silver_carry.json"', 'RECORD = "silver_carry_next.json"')]))],
            )(),
            lambda r: (
                expect(r, 1)
                + ([] if "silver_carry_next.json (silver_carry.py)" in r.out and "not classified" in r.out else ["the renamed record is not named"])
            ),
        ),
        (
            "offline layer_acceptance reads a carried file without rows",
            "the carried evidence list of layer_acceptance names publish/carry_extra.json, which has no writer and no owner row",
            lambda: offline_run(
                INFRA,
                [
                    "--lakehouse",
                    str(
                        lakehouse_copy(
                            [("layer_acceptance.py", '"publish/commit.json")  # a carried', '"publish/commit.json", "publish/carry_extra.json")  # a carried')]
                        )
                    ),
                ],
            )(),
            lambda r: (
                expect(r, 1)
                + ([] if "layer_acceptance reads publish/carry_extra.json" in r.out and "no writer" in r.out else ["the carried file is not named"])
            ),
        ),
        (
            "offline publish code names a file nobody classified",
            "layer_run.py names extra_record.json, which the case does not classify",
            offline_run(
                INFRA,
                [
                    "--lakehouse",
                    str(
                        lakehouse_copy(
                            [("layer_run.py", 'STAGE_PREFIX = "lakehouse/run_stage"', 'STAGE_PREFIX = "lakehouse/run_stage"\nEXTRA = "extra_record.json"')]
                        )
                    ),
                ],
            ),
            lambda r: expect(r, 1) + ([] if "extra_record.json" in r.out and "not classified" in r.out else ["unclassified file not named"]),
        ),
        (
            "live features scope real tree",
            "none",
            live_run(extra=features_scope),
            lambda r: (
                expect(r, 0, FAIL=0)
                + reads_only(r)
                + key_rows(r, {deployed("job_write_features_task"): "write"})
                + described(r, 0)
                + ([] if "features checks passed" in r.out and count(r, "PASS") > 40 else ["the summary does not name the features scope and its rows"])
            ),
        ),
        (
            "live features scope names the denied upload of the features run",
            "the features role has no upload grant",
            live_run(planted(no_features_upload), extra=features_scope),
            lambda r: (
                expect(r, 1)
                + (
                    []
                    if "FAIL write_features s3:PutObject" in r.out and "layer_runs/features/example_run/publish/commit.json" in r.out
                    else ["upload not named"]
                )
            ),
        ),
        (
            "live features scope names the denied pull of the feature store image",
            "the feature store pull is removed",
            live_run(planted(no_feast_pull), extra=features_scope),
            lambda r: expect(r, 1) + ([] if "FAIL job_execution ecr:BatchGetImage" in r.out and "feature_store" in r.out else ["image pull not named"]),
        ),
        (
            "offline a features evidence file needs a writer row and an owner row",
            "the feast record has no rows",
            lambda: execute(root, OFFLINE_MODULE, ["--table", str(table_without("feast_apply.json"))], environment_for(root, INFRA, "ok")),
            lambda r: (
                expect(r, 1) + ([] if "feast_apply.json: no writer row" in r.out and "feast_apply.json: no owner row" in r.out else ["evidence rows not named"])
            ),
        ),
        (
            "live key grant of the silver writer lacks data key generation",
            "the applied grant of a writer holds kms:Decrypt alone",
            live_run(extra=writes, state=state_with(policies=no_generation)),
            lambda r: failures(r, key_line("write_silver", "GenerateDataKey", "implicitDeny: no policy of the role allows it")),
        ),
        (
            "live key grant names another key",
            "the applied grant names a key that is not the data key",
            live_run(extra=writes, state=state_with(policies=another_key)),
            lambda r: failures(r, *(key_line("write_silver", call, "implicitDeny") for call in ("Decrypt", "GenerateDataKey"))),
        ),
        (
            "live key grant needs a condition key that the request lacks",
            "the applied grant also needs an encryption context",
            live_run(extra=writes, state=state_with(policies=needs_a_context)),
            lambda r: failures(r, *(key_line("write_silver", call) for call in ("Decrypt", "GenerateDataKey"))) + failed(r, "kms:EncryptionContext:purpose"),
        ),
        (
            "live key use denied to the silver writer",
            "a policy of the role denies kms:Decrypt",
            live_run(extra=writes, state=state_with(policies=denied_key)),
            lambda r: failures(r, key_line("write_silver", "Decrypt", "explicitDeny")),
        ),
        (
            "live key use outside the boundary of the silver writer",
            "the permissions boundary of the role allows kms:Decrypt alone",
            live_run(extra=writes, state=state_with(boundaries={SILVER_ROLE: [key_grant(["kms:Decrypt"])]})),
            lambda r: failures(r, key_line("write_silver", "GenerateDataKey", "implicitDeny: the permissions boundary of the role does not allow it")),
        ),
        (
            "live key role table loses the silver writer",
            "the role table no longer names a role that writes to the bucket, and the applied role has no key grant",
            live_run(extra=[*writes, *checkout("writer_lost", writer_lost)], state=state_with(policies={SILVER_ROLE: []})),
            lambda r: failures(r, *(key_line("write_silver", call, "implicitDeny") for call in ("Decrypt", "GenerateDataKey"))),
        ),
        (
            "live key role table names the silver writer as a reader",
            "the role table says read, a table row writes to the bucket, and the applied grant holds kms:Decrypt alone",
            live_run(extra=[*writes, *checkout("writer_as_reader", writer_as_reader)], state=state_with(policies=no_generation)),
            lambda r: failures(r, key_line("write_silver", "GenerateDataKey", "implicitDeny")),
        ),
        (
            "live key rows of a role that only reads the bucket",
            "the role table does not name the role, and its one table row reads",
            live_run(extra=[*reads, *checkout("reader_lost", writer_lost)], state=state_with(policies=no_generation)),
            lambda r: expect(r, 0, PASS=2, FAIL=0) + key_rows(r, {SILVER_ROLE: "read"}),
        ),
        (
            "live key rows need the write of the role table",
            "no table row writes, the role table says write, and the applied grant holds kms:Decrypt alone",
            live_run(extra=reads, state=state_with(policies=no_generation)),
            lambda r: failures(r, key_line("write_silver", "GenerateDataKey", "implicitDeny")),
        ),
        (
            "live whole table in few calls",
            "none",
            live_run(extra=whole),
            lambda r: (
                expect(r, 0, PASS=whole_rows, FAIL=0)
                + reads_only(r)
                + key_rows(r, few_uses)
                + launch_rows(r, PASSED_ROLES)
                + described(r, len(FAMILIES))
                + ([] if len(r.calls) == 1 + whole_rows + len(FAMILIES) else [f"{len(r.calls)} stand-in calls"])
            ),
        ),
        (
            "live key grant missing from a role outside the table",
            "the applied restore role has no key grant",
            live_run(extra=whole, state=state_with(policies={deployed("postgres_restore_task"): []})),
            lambda r: failures(r, key_line("postgres_restore_task", "Decrypt", "implicitDeny")),
        ),
        (
            "live role outside the table does not exist",
            "the restore role was never applied",
            live_run(extra=whole, state=state_with(policies={deployed("postgres_restore_task"): None})),
            lambda r: failures(r, key_line("postgres_restore_task", "Decrypt", "the role does not exist yet")),
        ),
        (
            "live launch role was applied without the source_objects family",
            "the applied grant starts every family but one",
            live_run(
                extra=whole,
                state=launch_role(*launch_grants([family for family in FAMILIES if family != "source_objects"], PASSED_ROLES)),
            ),
            lambda r: failures(r, run_line("source_objects", "implicitDeny")) + launch_rows(r, PASSED_ROLES),
        ),
        (
            "live launch role passes another role than the publisher definition names",
            "the launch role passes job_train_task for the publisher, whose definition names job_publisher_task",
            live_run(extra=whole, state=launch_role(*launch_grants(FAMILIES, [role for role in PASSED_ROLES if role != "job_publisher_task"]))),
            lambda r: failures(r, pass_line("job_publisher_task")) + launch_rows(r, PASSED_ROLES),
        ),
        (
            "live launch role starts jobs on another cluster",
            "the applied grant names a cluster that is not the project cluster",
            live_run(extra=whole, state=launch_role(*launch_grants(FAMILIES, PASSED_ROLES, "other_cluster"))),
            lambda r: failures(r, *(run_line(family, "implicitDeny") for family in FAMILIES)),
        ),
        (
            "live launch role names a family in capitals",
            "the applied grant names features_M6, and the launcher starts features_m6",
            live_run(extra=whole, state=launch_role(*launch_grants([family.replace("features_m6", "features_M6") for family in FAMILIES], PASSED_ROLES))),
            lambda r: failures(r, run_line("features_m6", "implicitDeny")),
        ),
        (
            "live launch role may not tag one family",
            "the applied grant names the features_m6 definition and not its job tag",
            live_run(extra=whole, state=launch_role(*launch_grants(FAMILIES, PASSED_ROLES, tags=[family for family in FAMILIES if family != "features_m6"]))),
            lambda r: failures(r, run_line("features_m6", "implicitDeny")),
        ),
        (
            "live host definitions that name no roles to judge",
            "one definition is not registered, one error code is an account ID, the other answers contradict the request or name other roles",
            live_run(extra=whole, state=state_with(definitions=unusual_definitions)),
            lambda r: failures(r, *unusual_lines) + launch_rows(r, usual_roles) + reads_only(r),
        ),
        (
            "live host definitions with long numbers",
            "the largest revision, one above it and one of 12 digits, three roles that differ in a number and a role name that ends in arn",
            live_run(extra=whole, state=state_with(definitions=numbered_definitions)),
            lambda r: (
                failures(r, *numbered_lines)
                + [
                    f"revision {revision} did not pass"
                    for family, revision in (("train_m1", ":1000000000"), ("train_m2", ":2147483647"))
                    if f"PASS {run_line(family, revision=revision)}\n" not in r.out
                ]
            ),
        ),
        (
            "live host definitions that name roles with every character of IAM",
            "none",
            live_run(
                extra=whole,
                state=state_with(
                    definitions=named_definitions,
                    policies={LAUNCH_ROLE: [key_grant(KEY_ACTIONS["read"]), *launch_grants(FAMILIES, [*PASSED_ROLES, *iam_names])]},
                ),
            ),
            lambda r: (
                expect(r, 0, FAIL=0)
                + [
                    f"{name} is not named"
                    for name in iam_names
                    if f"PASS {pass_line(name).removesuffix(': implicitDeny')}\n".replace(ACCOUNT, "${AWS_ACCOUNT_ID}") not in r.out
                ]
            ),
        ),
        (
            "live describe calls count in the total deadline",
            "ECS never answers a describe call",
            live_run(mode="hang_describe", extra=[*whole, "--call-seconds", "5", "--total-seconds", "30"]),
            hung_describes,
        ),
        (
            "live identity answer outlives the total deadline",
            "the identity answer takes longer than the whole run may take",
            live_run(mode="slow_setup", extra=[*writes, "--total-seconds", str(SLOW_SECONDS - 4)]),
            lambda r: refused_setup(r, "Could not verify the project AWS identity"),
        ),
        (
            "live setup counts in the total deadline",
            "the identity answer and the key output each arrive in time, and together they take longer than the whole run may take",
            live_run(mode="slow_setup", extra=[*writes, "--total-seconds", str(2 * SLOW_SECONDS - 2)]),
            lambda r: refused_setup(r, "data_key_arn"),
        ),
        (
            "live lakehouse roles of the key role table",
            "the key role table names other lakehouse roles than the defaults of the IAM stack, and no role has a default name",
            live_run(extra=renamed_lakehouse, state=state_with(policies=renamed_policies)),
            lambda r: expect(r, 0, PASS=5, FAIL=0) + key_rows(r, dict(zip(default_lakehouse, ("read", "write"), strict=True))),
        ),
        (
            "live key output missing",
            "the read of the output data_key_arn fails, whatever it prints",
            live_run(mode="no_key", extra=writes),
            lambda r: refused_setup(r, "data_key_arn"),
        ),
        (
            "live key role table of another form",
            "the role table has no writer",
            live_run(extra=[*writes, *checkout("no_writer", {"writer_role": []})]),
            lambda r: refused_setup(r, "infra/kms_key_roles.json") + ([] if not r.calls else ["called AWS without the role table"]),
        ),
        (
            "live launcher tables of another form",
            "the host table makes a family like a job that does not exist",
            live_run(extra=[*whole_table, *checkout("no_such_job", few_roles, [(str(HOST_JOBS), '"like": "train"', '"like": "no_such_job"')])]),
            lambda r: refused_setup(r, "host_jobs.json") + ([] if not r.calls else ["called AWS without the launcher tables"]),
        ),
        (
            "live launcher tables with an ARN and a second line in a name",
            "the host table makes a family like a job whose name holds an ARN, a line break and a PASS line",
            live_run(extra=[*whole_table, *checkout("forged_job", few_roles, [(str(HOST_JOBS), '"like": "train"', forged_job)])]),
            lambda r: refused_setup(r, "is like [ARN] PASS injected") + ([] if len(r.err.splitlines()) == 1 else ["more than one error line"]),
        ),
        *(
            (
                f"live answer in a documented form: {form}",
                "none",
                live_run(mode=json.dumps(edits), extra=answered),
                lambda r: expect(r, 0, PASS=len(answer_rows) + 2, FAIL=0),
            )
            for form, edits in documented.items()
        ),
        *(
            (
                f"live answer that proves no grant: {defect}",
                defect,
                live_run(mode=json.dumps(edits), extra=answered),
                lambda r, cause=cause: bad_answers(r, cause),
            )
            for defect, (edits, cause) in answers.items()
        ),
        *(
            (
                f"live template on top {form}",
                "none",
                live_run(mode=json.dumps({"top": tops}), extra=typed_table()),
                lambda r: expect(r, 0, FAIL=0) + ["too few rows"] * (count(r, "PASS") < len(TEMPLATES)),
            )
            for form, tops in documented_templates.items()
        ),
        *(
            (
                f"live template on top {form}",
                f"the name on top is a template {form}",
                live_run(mode=json.dumps({"top": tops}), extra=typed_table()),
                refused_templates,
            )
            for form, tops in wrong_templates.items()
        ),
        (
            "live table asks about a resource type without a published ARN form",
            "the table has a check of an ECS service, which the policies allow",
            live_run(extra=[*silver_scope, *row_table("other_type", other_type)]),
            lambda r: failures(r, f"project_user ecs:DescribeServices {service}: the preflight has no published ARN form for this resource type"),
        ),
        (
            "live answer for every resource has no name on top",
            "the check asks about *, and only the result of the resource names it",
            live_run(
                mode=json.dumps(
                    {"result": {"EvalResourceName": None, "ResourceSpecificResults": [{"EvalResourceName": "*", "EvalResourceDecision": "allowed"}]}}
                ),
                extra=[*silver_scope, *small_table("every", [("job_execution", "ecr:GetAuthorizationToken")], "silver")],
            ),
            lambda r: failures(r, f"job_execution ecr:GetAuthorizationToken *: {NOT_UNDERSTOOD}"),
        ),
        (
            "stand-in refuses a principal without its whole start",
            "the principal of the request lacks a part of its ARN or names another account",
            simulated_principals,
            lambda r: [] if r.out.split() == ["allowed", "refused", "refused", "refused"] else [f"answers: {r.out.split()}"],
        ),
        (
            "published ARN forms are those of the resource types that the rows use",
            "none",
            lambda: Run(0, "", "", 0.0),
            unused_forms,
        ),
        (
            "output check refuses lines that contradict each other",
            "a PASS with a cause, a FAIL without one, a summary of other numbers and resources in another text than the product writes",
            lambda: Run(0, "", "", 0.0),
            wrong_outputs,
        ),
        (
            "live table names an unknown role that is an ARN with a placeholder",
            "the role of a check is an ARN with a placeholder of the table",
            live_run(extra=unknown_role()),
            lambda r: refused_setup(r, "A check names the unknown role [ARN]") + ([] if not r.calls else ["called AWS without a table"]),
        ),
        (
            "writer shows an ARN with a placeholder only as the resource",
            "each part of a row line in turn holds an ARN with a placeholder, and then the resource is an ARN without one",
            written_places,
            lambda r: (
                [f"part {place}: {line}" for place, line in enumerate(r.out.splitlines()) if (PLACED_ARN in line) != (place == 1)]
                + ["the ARN without a placeholder is not masked"] * (r.out.splitlines()[-1] != "start [ARN]")
            ),
        ),
        (
            "live error code of another form",
            "the error code of the simulation is an account ID",
            live_run(mode="forged_error_code", extra=answered),
            lambda r: bad_answers(r, "the call failed (a code of another form)"),
        ),
        (
            "live unknown scope",
            "the scope bronze has no table",
            live_run(extra=["--scope", "bronze"]),
            lambda r: expect(r, 2) + ([] if not r.calls else ["called AWS with an unknown scope"]),
        ),
        (
            "offline project user loses the silver PassRole",
            "a Deny stops the project user passing the silver task role",
            offline_run(planted(silver_pass_removed)),
            pass_refused("job_write_silver_task"),
        ),
        (
            "live real tree",
            "none",
            live_run(),
            lambda r: (
                expect(r, 0, PASS=rows, FAIL=0)
                + reads_only(r)
                + key_rows(r, KEY_USES)
                + launch_rows(r, PASSED_ROLES)
                + described(r, len(FAMILIES))
                + ([] if r.calls and r.calls[0]["operation"] == "get-caller-identity" else ["no identity check first"])
            ),
        ),
        (
            "live full run names a denied publisher PassRole",
            "a Deny stops the project user passing the publisher task role",
            live_run(planted(publisher_pass_removed)),
            lambda r: (
                expect(r, 1, PASS=rows - 1, FAIL=1)
                + (
                    []
                    if any(line.startswith("FAIL project_user iam:PassRole") and "job_publisher_task" in line for line in r.out.splitlines())
                    else ["denied call not named"]
                )
            ),
        ),
        (
            "offline project user loses the publisher PassRole",
            "a Deny stops the project user passing the publisher task role",
            offline_run(planted(publisher_pass_removed)),
            pass_refused("job_publisher_task"),
        ),
        (
            "live full run names a denied serving PassRole",
            "a Deny stops the project user passing the serving execution role",
            live_run(planted(serving_pass_removed)),
            lambda r: (
                expect(r, 1, PASS=rows - 1, FAIL=1)
                + (
                    []
                    if any(line.startswith("FAIL project_user iam:PassRole") and "serving_execution" in line for line in r.out.splitlines())
                    else ["denied call not named"]
                )
            ),
        ),
        (
            "offline project user loses the serving PassRole",
            "a Deny stops the project user passing the serving execution role",
            offline_run(planted(serving_pass_removed)),
            pass_refused("serving_execution"),
        ),
        (
            "live grant removed",
            "silver removed from the reader prefixes",
            live_run(planted(no_reader_silver)),
            lambda r: expect(r, 1, FAIL=2) + ([] if "FAIL reader s3:GetObject" in r.out else ["silver failure not named"]),
        ),
        (
            "live simulation denied",
            "the project profile lacks iam:SimulatePrincipalPolicy",
            live_run(mode="denied"),
            lambda r: (
                expect(r, 1, PASS=0, FAIL=rows)
                + ([] if "iam:SimulatePrincipalPolicy" in r.out and "applies" in r.out else ["denied message does not name the grant and the apply"])
            ),
        ),
        (
            "live deadline",
            "the simulation never answers",
            live_run(mode="hang", extra=["--call-seconds", "5", "--total-seconds", "15"]),
            lambda r: (
                expect(r, 1, PASS=0, FAIL=rows - len(PASSED_ROLES))
                + launch_rows(r, [])
                + ([] if r.seconds < 40 else [f"took {r.seconds:.0f} s"])
                + ([] if "deadline" in r.out else ["deadline not named"])
            ),
        ),
        (
            "live invalid response",
            "the simulation answers with text that is not JSON",
            live_run(mode="garbage"),
            lambda r: expect(r, 1, PASS=0, FAIL=rows),
        ),
        (
            "live wrong identity",
            "the profile authenticates as another user",
            live_run(mode="other_user"),
            lambda r: (
                expect(r, 2) + ([] if not any(call["operation"] == "simulate-principal-policy" for call in r.calls) else ["simulated under the wrong identity"])
            ),
        ),
        (
            "live missing env file",
            "the env file does not exist",
            live_run(env_path=root / "absent.env"),
            lambda r: expect(r, 2) + ([] if not r.calls else ["called AWS without configuration"]),
        ),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-directory", type=Path, required=True, help="New directory for the report; an existing path is refused.")
    parser.add_argument(
        "--case", action="append", default=[], help="Run only the cases whose name contains this text; repeat it to name more. The default runs every case."
    )
    arguments = parser.parse_args()
    if arguments.output_directory.exists():
        sys.stderr.write("The output directory exists; pass a new path.\n")
        return 2
    checks = load_table(TABLE)["checks"]
    # The whole table also has the key rows of every role, a RunTask row per family and a PassRole row per role; the silver scope has the writer's two.
    rows = len(checks) + sum(len(KEY_ACTIONS[use]) for use in KEY_USES.values()) + len(FAMILIES) + len(PASSED_ROLES)
    silver = sum(1 for row in checks if row.get("scope") == "silver") + len(KEY_ACTIONS["write"])
    results = []
    with tempfile.TemporaryDirectory(prefix="iam_preflight_e2e_") as scratch:
        root = Path(scratch)
        for name, defect, run, check in cases(root, rows, silver):
            if arguments.case and not any(text in name for text in arguments.case):
                continue
            outcome = run()
            failed = check(outcome) + (output_rule(outcome) if name.startswith("live ") else [])
            results.append(
                {
                    "case": name,
                    "defect": defect,
                    "passed": not failed,
                    "failed_expectations": failed,
                    "exit": outcome.code,
                    "seconds": round(outcome.seconds, 1),
                    "pass_lines": count(outcome, "PASS"),
                    "fail_lines": count(outcome, "FAIL"),
                    "first_fail_line": next((line for line in outcome.out.splitlines() if line.startswith("FAIL")), ""),
                    "stand_in_calls": len(outcome.calls),
                    "stderr": outcome.err.strip()[-300:],
                }
            )
            sys.stdout.write(f"{'OK  ' if not failed else 'FAIL'} {name}: {failed or ''}\n")
    arguments.output_directory.mkdir(parents=True)
    report = {
        "tool": "iam_preflight",
        "table_rows": rows,
        "silver_rows": silver,
        "commands": {
            "live": ".venv/bin/python -m scripts.infrastructure.iam_preflight --env-file <ENV_FILE>",
            "silver": ".venv/bin/python -m scripts.infrastructure.iam_preflight --env-file <ENV_FILE> --scope silver",
            "offline": ".venv/bin/python -m scripts.infrastructure.iam_preflight_policies",
        },
        "substitution": "the aws executable is a stand-in that evaluates the rendered infra/iam policies offline; no AWS call was made",
        "results": results,
    }
    (arguments.output_directory / "iam_preflight_e2e.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    failed_cases = [item["case"] for item in results if not item["passed"]]
    sys.stdout.write(f"{len(results) - len(failed_cases)} of {len(results)} cases passed\n")
    return 1 if failed_cases else 0


if __name__ == "__main__":
    raise SystemExit(main())
