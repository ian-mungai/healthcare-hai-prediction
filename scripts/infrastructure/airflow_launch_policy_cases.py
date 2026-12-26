"""Exercise the grants of the Airflow launch role without AWS calls.

The role belongs to the Airflow scheduler. It may start, stop and describe the host definitions of the named job families only, pass the roles of those
families and the job execution role, read the staged code digest and the job logs, check the cluster's container
instances, describe task definitions in its own region (the preflight checks the capacity binding of a host revision; the action takes no resource),
and write each launch record once, replace the decision record of a run with a version check, and list and read the records under its own
prefix. It reads every run's code run binding, ``lakehouse/run_stage/<run>/inputs/code_run.json``, creates it once and lists exactly that key and the
staged code digest, so a missing binding or digest answers 404. A role that may start the bronze family also reads the run record of each bronze run,
``lakehouse/bronze_runs/<run>/check.json``, as the job's evidence, and one that may start the drift family reads the records under ``drift/`` for the drift
DAG's decision. Its one managed policy reads the per-table inputs record of each dbt copy and lists the exact names of the research records that the
scheduler lists before it reads them, and nothing else under ``research/``. It holds nothing else.

The first check is closed: the permitted (action, resource, required conditions) triples of the role are written below as data, and every Allow statement
of the policies must be inside them. An action outside the set, a wildcard, a NotAction, a resource outside its triple or a missing required
condition fails whatever the action is, so an unknown dangerous action fails by construction. The behavior cases and the fixed matrix below are extra checks.

The policies are one role, so every request is decided against all of them together. Each grant is checked against requests written here, apart from
the rendered policies. The refusals do not depend on the policy under inspection: a fixed list of actions is tried against a fixed list of resource
classes, and only the intended pairs may be allowed. Every realistic widening of a policy (a dangerous action on a valid resource, a wider resource, a
missing condition) must fail at least one request. Run from the repository root:
``.venv/bin/python -m scripts.infrastructure.airflow_launch_policy_cases --output <NEW_DIRECTORY>``.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from pathlib import Path
from typing import Any, NamedTuple

from scripts.infrastructure import iam_preflight_policies
from scripts.infrastructure.policy_evaluator import Request, UnsupportedPolicyElement, decide

ROOT = Path(__file__).resolve().parents[2]
JOBS_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_jobs.json"
RECORDS_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_records.json"
REQUESTS_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_requests.json"
BRONZE_RECORD_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_bronze_record.json"
CODE_RUNS_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_code_runs.json"
# The managed policy of the role. It does not count against the limit of the inline policies and has the limit of one managed policy.
LINEAGE_TEMPLATE = ROOT / "infra/iam/owner_policies/airflow_launch_lineage.json"
MANAGED = ("lineage",)
# The drift DAG reads the records the drift task publishes. The launch role holds the same document as the drift read of the drift_prepared stack.
DRIFT_RECORDS_TEMPLATE = ROOT / "infra/iam/owner_policies/drift_records_read.json"
ENVIRONMENT = "dev"
ACCOUNT = "111111111111"
REGION = "eu-west-1"
PROJECT = "example_project"
BUCKET = "example-project-ci-bucket"
CLUSTER = f"{PROJECT}_cluster_{ENVIRONMENT}"
CLUSTER_ARN = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"
OTHER_CLUSTER_ARN = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/another_cluster"
LOG_GROUP = f"{PROJECT}_jobs_{ENVIRONMENT}"
# A parameter that no launch grant names, tried as a read, write and delete target.
OTHER = "/healthcare_hai_prediction/other_record"
Case = tuple[str, str, str, bool, dict[str, tuple[str, ...]]]
FAMILIES = ["bronze", "gold", "promote", "serve", "silver", "train"]
DRIFT_FAMILIES = sorted([*FAMILIES, "drift"])
STAGE_FAMILIES = ["bronze_stage", "train"]
RECORD_PREFIX = "lakehouse/launch_records/"
# The names of the research records that the scheduler lists before it reads them (orchestration/airflow_steps.py, object_reader): a research run ID of each
# of its three lengths, the four kinds that the chain and the serve preflight read, and one character for the type.
RESEARCH_RECORD_NAMES = [
    f"research/{run}/{kind}_HAI_?.json"
    for kind in ("research", "canary", "notice", "notice_final")
    for run in ("research_????????", "research_????????_?", "research_????????_??")
]
INLINE_LIMIT = 10240
MANAGED_LIMIT = 6144
ECS_TASKS = "ecs-tasks.amazonaws.com"
Context = dict[str, tuple[str, ...]]
Role = dict[str, dict[str, Any]]
ONCE: Context = {"s3:if-none-match": ("*",)}
VERSION_CHECKED: Context = {"s3:if-match": ('"9b2cf535f27731c974343645a3985328"',)}
REQUEST_FILES = {"bronze": "bronze_request.json"}
FAMILY_ROLES = {
    "promote": "job_train_task",
    "train": "job_train_task",
    "serve": "job_serve_task",
    "bronze": "job_write_bronze_task",
    "bronze_stage": "job_write_bronze_task",
    "source_objects": "job_write_bronze_task",
    "silver": "job_write_silver_task",
    "gold": "job_write_gold_task",
    "features": "job_write_features_task",
    "drift": "job_drift_task",
    "metadata": "job_openmetadata_task",
}
ALL_FAMILIES = sorted(FAMILY_ROLES)
# The host table: a family it makes like another (a model set of features, a training family beside train) runs that family's role, and a role that names the
# family may start it too.
HOST_ROWS: dict[str, dict[str, Any]] = json.loads((ROOT / "config/orchestration/host_jobs.json").read_text(encoding="utf-8"))["jobs"]


def granted(families: list[str]) -> list[str]:
    """The families a role named for ``families`` may start."""
    return sorted({*families, *(family for family, row in HOST_ROWS.items() if row.get("like") in families)})


def family_role(family: str) -> str:
    return FAMILY_ROLES[HOST_ROWS.get(family, {}).get("like", family)]


RECORDS = f"arn:aws:s3:::{BUCKET}/{RECORD_PREFIX}"
STAGE = f"arn:aws:s3:::{BUCKET}/lakehouse/run_stage/silver_abcdef01/inputs"
BRONZE_RUNS = f"arn:aws:s3:::{BUCKET}/lakehouse/bronze_runs"
BRONZE_RECORD = f"{BRONZE_RUNS}/bronze_b0b0b0b0/check.json"
CODE_RUN = f"{STAGE}/code_run.json"
CODE_RUN_PREFIX = "lakehouse/run_stage/silver_abcdef01/inputs/code_run.json"
DRIFT_RECORD = f"arn:aws:s3:::{BUCKET}/drift/drift_elastic_net_abcdef01/HAI_1.json"
TABLE_INPUTS = f"arn:aws:s3:::{BUCKET}/metadata/dbt/silver/silver_abcdef01/table_inputs.json"
RESEARCH_FOLDER = "research/research_abcdef01/"
LAYER_RUNS = f"arn:aws:s3:::{BUCKET}/lakehouse/layer_runs"
LAYER_RUN_RECORD = f"{LAYER_RUNS}/silver/silver_abcdef01/layer_run.json"
AUTOSCALING_GROUP = (
    f"arn:aws:autoscaling:{REGION}:{ACCOUNT}:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/{PROJECT}_host_{ENVIRONMENT}"
)


def role(name: str) -> str:
    return f"arn:aws:iam::{ACCOUNT}:role/{PROJECT}_{name}_{ENVIRONMENT}"


def task(cluster: str = CLUSTER, identifier: str = "0123456789abcdef") -> str:
    return f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{cluster}/{identifier}"


def run_context(family: str, **overrides: tuple[str, ...]) -> dict[str, tuple[str, ...]]:
    context = {
        "ecs:cluster": (CLUSTER_ARN,),
        "aws:RequestTag/Project": (PROJECT,),
        "aws:RequestTag/HaiJob": (family,),
        "aws:TagKeys": ("Project", "HaiJob"),
    }
    context.update(overrides)
    return context


def tagged(job: str | None) -> dict[str, tuple[str, ...]]:
    return {} if job is None else {"aws:ResourceTag/HaiJob": (job,)}


def as_list(value: Any) -> list[Any]:
    return [value] if isinstance(value, str) else list(value)


def definition(family: str, revision: str = "7") -> str:
    """A host task definition of the job: <project>_job_<job>_host_<environment>."""
    return f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{PROJECT}_job_{family}_host_{ENVIRONMENT}:{revision}"


def container_instance(cluster: str = CLUSTER, identifier: str = "0123456789abcdef0123456789abcdef") -> str:
    return f"arn:aws:ecs:{REGION}:{ACCOUNT}:container-instance/{cluster}/{identifier}"


# The parameter that carried the host job cap until Nov 11 2026, when the cap became an Airflow container setting: the launch role reads it no more.
RETIRED_CAP = "/healthcare_hai_prediction/host_job_cap"
# The launch hold the services apply command sets and clears (infra/iam/airflow_launch.tf host_launch_hold_parameter_name).
HOLD = "/healthcare_hai_prediction/host_launch_hold"
# The services apply lock: a present lock refuses every host launch, so the launch role reads it (infra/iam/airflow_launch.tf).
APPLY_LOCK = "/healthcare_hai_prediction/services_apply_lock"
CURRENT_CODE_RUN = f"/{PROJECT}/current_code_run"


def values(families: list[str]) -> dict[str, str]:
    """The template inputs, built as infra/iam/airflow_launch.tf builds them."""
    requests = [f"arn:aws:s3:::{BUCKET}/lakehouse/run_stage/*/inputs/{REQUEST_FILES[family]}" for family in sorted(families) if family in REQUEST_FILES]
    return {
        "AWS_REGION": REGION,
        "AWS_ACCOUNT_ID": ACCOUNT,
        "PROJECT_TAG": PROJECT,
        "CLUSTER_ARN": CLUSTER_ARN,
        "CONTAINER_INSTANCE_ARN_PATTERN": f"arn:aws:ecs:{REGION}:{ACCOUNT}:container-instance/{CLUSTER}/*",
        "TASK_ARN_PATTERN": f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/*",
        "LOG_GROUP_NAME": LOG_GROUP,
        "DATA_BUCKET_NAME": BUCKET,
        "HOST_LAUNCH_HOLD_PARAMETER_NAME": HOLD,
        "SERVICES_APPLY_LOCK_PARAMETER_NAME": APPLY_LOCK,
        "PROJECT_NAME": PROJECT,
        "RECORD_PREFIX": RECORD_PREFIX,
        "REQUEST_OBJECT_ARNS": json.dumps(requests),
        "FAMILIES": json.dumps(granted(families)),
        "TASK_DEFINITION_ARNS": json.dumps(
            [f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{PROJECT}_job_{family}_host_{ENVIRONMENT}:*" for family in granted(families)]
        ),
        "ROLE_ARNS": json.dumps(sorted({role("job_execution"), *(role(family_role(family)) for family in granted(families))})),
    }


def render(path: Path, families: list[str]) -> dict[str, Any]:
    text = path.read_text()
    for name, value in values(families).items():
        text = text.replace("${" + name + "}", value)
    document: dict[str, Any] = json.loads(text)
    return document


def job_cases() -> list[Case]:
    """Each request the main policy must allow or refuse, independent of the rendered resources."""
    pass_context: dict[str, tuple[str, ...]] = {"iam:PassedToService": (ECS_TASKS,)}
    cluster_only: Context = {"ecs:cluster": (CLUSTER_ARN,)}
    rows: list[Case] = []

    def add(label: str, action: str, resource: str, expected: bool, context: dict[str, tuple[str, ...]] | None = None) -> None:
        rows.append((label, action, resource, expected, context or {}))

    for family in FAMILIES:
        add(f"run the {family} host definition", "ecs:RunTask", definition(family), True, run_context(family))
    add("run another revision of train", "ecs:RunTask", definition("train", "12"), True, run_context("train"))
    for family in FAMILIES:
        add(
            f"run the Fargate {family} definition",
            "ecs:RunTask",
            definition(family).replace(f"_host_{ENVIRONMENT}:", f"_{ENVIRONMENT}:"),
            False,
            run_context(family),
        )
    for family in ("features", "drift", "metadata", "plain_silver", "write_gold"):
        add(f"run the unnamed {family} host definition", "ecs:RunTask", definition(family), False, run_context("train"))
    add("run a host definition of a longer name", "ecs:RunTask", definition("train").replace("train_host", "train_host_extra"), False, run_context("train"))
    add(
        "run a service definition",
        "ecs:RunTask",
        f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{PROJECT}_polaris_{ENVIRONMENT}:1",
        False,
        run_context("train"),
    )
    for label, name in (
        ("of the old name order", f"{PROJECT}_{ENVIRONMENT}_job_train_host"),
        ("of another environment", f"{PROJECT}_job_train_host_prod"),
        ("with text after the environment", f"{PROJECT}_job_train_host_{ENVIRONMENT}_x"),
    ):
        add(f"run the train host definition {label}", "ecs:RunTask", f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{name}:1", False, run_context("train"))
    add("run in another cluster", "ecs:RunTask", definition("train"), False, run_context("train", **{"ecs:cluster": (OTHER_CLUSTER_ARN,)}))
    add("run without a cluster", "ecs:RunTask", definition("train"), False, {k: v for k, v in run_context("train").items() if k != "ecs:cluster"})
    add(
        "run without the Project tag",
        "ecs:RunTask",
        definition("train"),
        False,
        {k: v for k, v in run_context("train").items() if k != "aws:RequestTag/Project"},
    )
    add("run with another Project tag", "ecs:RunTask", definition("train"), False, run_context("train", **{"aws:RequestTag/Project": ("other_project",)}))
    add("run without the job tag", "ecs:RunTask", definition("train"), False, {k: v for k, v in run_context("train").items() if k != "aws:RequestTag/HaiJob"})
    add("run with an unnamed job tag", "ecs:RunTask", definition("train"), False, run_context("features"))
    add("run without the tag key list", "ecs:RunTask", definition("train"), True, {k: v for k, v in run_context("train").items() if k != "aws:TagKeys"})
    add("run with an extra tag key", "ecs:RunTask", definition("train"), False, run_context("train", **{"aws:TagKeys": ("Project", "HaiJob", "Extra")}))
    add("start a task by other means", "ecs:StartTask", definition("train"), False, run_context("train"))
    add("tag a task at RunTask", "ecs:TagResource", task(), True, {"ecs:CreateAction": ("RunTask",)})
    add("tag a task at another time", "ecs:TagResource", task(), False)
    add("tag a task in another cluster", "ecs:TagResource", task("another_cluster"), False, {"ecs:CreateAction": ("RunTask",)})
    for action in ("ecs:StopTask", "ecs:DescribeTasks"):
        for family in FAMILIES:
            add(f"{action} on a {family} task", action, task(), True, tagged(family))
        add(f"{action} on a task without the job tag", action, task(), False, tagged(None))
        add(f"{action} on an unnamed job's task", action, task(), False, tagged("features"))
        add(f"{action} in another cluster", action, task("another_cluster"), False, tagged("train"))
    in_region: Context = {"aws:RequestedRegion": (REGION,)}
    add("describe the latest host revision in the region", "ecs:DescribeTaskDefinition", "*", True, in_region)
    add("describe a task definition in another region", "ecs:DescribeTaskDefinition", "*", False, {"aws:RequestedRegion": ("eu-north-1",)})
    add("describe a task definition without a region", "ecs:DescribeTaskDefinition", "*", False)
    add("register a host revision", "ecs:RegisterTaskDefinition", "*", False, in_region)
    add("list tasks in the cluster", "ecs:ListTasks", "*", True, cluster_only)
    add("list tasks in another cluster", "ecs:ListTasks", "*", False, {"ecs:cluster": (OTHER_CLUSTER_ARN,)})
    add("list tasks without a cluster", "ecs:ListTasks", "*", False)
    # AWS names the cluster ARN as the resource of ListContainerInstances and supplies no ecs:cluster key for it, so the cases give it the way AWS does.
    add("list container instances of the cluster, as AWS evaluates it", "ecs:ListContainerInstances", CLUSTER_ARN, True)
    add("list container instances of another cluster", "ecs:ListContainerInstances", OTHER_CLUSTER_ARN, False)
    add("list container instances of the cluster name in another account", "ecs:ListContainerInstances", CLUSTER_ARN.replace(ACCOUNT, "999999999999"), False)
    add("list container instances of the cluster name in another region", "ecs:ListContainerInstances", CLUSTER_ARN.replace(REGION, "eu-north-1"), False)
    add("list container instances of every cluster", "ecs:ListContainerInstances", "*", False, cluster_only)
    add("list container instances of every cluster without a cluster key", "ecs:ListContainerInstances", "*", False)
    add("describe a container instance of the cluster", "ecs:DescribeContainerInstances", container_instance(), True, cluster_only)
    add("describe a container instance of another cluster", "ecs:DescribeContainerInstances", container_instance("another_cluster"), False, cluster_only)
    add(
        "describe a container instance claiming another cluster",
        "ecs:DescribeContainerInstances",
        container_instance(),
        False,
        {"ecs:cluster": (OTHER_CLUSTER_ARN,)},
    )
    add("describe a container instance without a cluster", "ecs:DescribeContainerInstances", container_instance(), False)
    add("register a container instance", "ecs:RegisterContainerInstance", container_instance(), False, cluster_only)
    add("update a container instance", "ecs:UpdateContainerInstancesState", container_instance(), False, cluster_only)
    for name in ("job_execution", "job_train_task", "job_serve_task", "job_write_bronze_task", "job_write_silver_task", "job_write_gold_task"):
        add(f"pass {name} to ECS tasks", "iam:PassRole", role(name), True, pass_context)
        add(f"pass {name} to ECS itself", "iam:PassRole", role(name), False, {"iam:PassedToService": ("ecs.amazonaws.com",)})
        add(f"pass {name} without a service", "iam:PassRole", role(name), False)
    for name in (
        "job_write_features_task",
        "job_drift_task",
        "job_openmetadata_task",
        "job_try_writer",
        "task_execution",
        "airflow_launch_task",
        "control_plane_task",
        "mlflow_task",
        "host",
        "ecs_host",
        "job_train_task_extra",
    ):
        add(f"pass the unnamed role {name}", "iam:PassRole", role(name), False, pass_context)
    add("read a code digest", "s3:GetObject", f"{STAGE}/code.sha256", True)
    add("read the retired promotion approval", "s3:GetObject", f"{STAGE}/promotion_approval.json", False)
    add("write a promotion approval", "s3:PutObject", f"{STAGE}/promotion_approval.json", False)
    add("read an approval of another name", "s3:GetObject", f"{STAGE}/approval.json", False)
    for key in ("other.json", "../code.sha256"):
        add(f"read inputs/{key} through the main policy", "s3:GetObject", f"{STAGE}/{key}", False)
    # The staged code archive: the acceptance report reads the publish contract from the archive it checks against code.sha256.
    add("read the staged code archive", "s3:GetObject", f"{STAGE}/code.tar.gz", True)
    add(
        "read the staged code archive of another run",
        "s3:GetObject",
        f"{STAGE.replace('silver_abcdef01', 'silver_01234567')}/code.tar.gz",
        True,
    )
    for key in ("code.tar.gz.bak", "code.tar", "other.tar.gz", "code.tar.gz/part", "x/code.tar.gz", "Code.tar.gz"):
        add(f"read {key} below the staged inputs", "s3:GetObject", f"{STAGE}/{key}", False)
    add("read a code archive outside the inputs folder", "s3:GetObject", f"{STAGE.removesuffix('/inputs')}/code.tar.gz", False)
    add("read a code archive below another prefix", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/other_stage/run/inputs/code.tar.gz", False)
    add("read the staged code archive in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/lakehouse/run_stage/run/inputs/code.tar.gz", False)
    add("write the staged code archive", "s3:PutObject", f"{STAGE}/code.tar.gz", False, ONCE)
    add("delete the staged code archive", "s3:DeleteObject", f"{STAGE}/code.tar.gz", False)
    add("read an earlier version of the staged code archive", "s3:GetObjectVersion", f"{STAGE}/code.tar.gz", False)
    add("read a gold table", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/gold/table/data/part-0.parquet", False)
    add("read a digest in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/lakehouse/run_stage/run/inputs/code.sha256", False)
    add("write a digest", "s3:PutObject", f"{STAGE}/code.sha256", False)
    add("list the bucket", "s3:ListBucket", f"arn:aws:s3:::{BUCKET}", False)
    add("read a drift record while drift is not named", "s3:GetObject", DRIFT_RECORD, False)
    # The automatic acceptance report: reads the layer run records, lists the lakehouse versions and describes the host group.
    bucket = f"arn:aws:s3:::{BUCKET}"
    for name in ("layer_run.json", "pins.json", "silver_snapshot.json", "publish/commit.json", "publish/export/manifest.json"):
        add(f"read the layer run record {name}", "s3:GetObject", f"{LAYER_RUNS}/silver/silver_abcdef01/{name}", True)
    add("read the layer run record of a gold run", "s3:GetObject", f"{LAYER_RUNS}/gold/gold_01234567/publish/commit.json", True)
    add("write a layer run record", "s3:PutObject", LAYER_RUN_RECORD, False, ONCE)
    add("delete a layer run record", "s3:DeleteObject", LAYER_RUN_RECORD, False)
    add("read an earlier version of a layer run record", "s3:GetObjectVersion", LAYER_RUN_RECORD, False)
    add("read a sibling of the layer run prefix", "s3:GetObject", f"{bucket}/lakehouse/layer_runs_extra/silver/run/layer_run.json", False)
    add("read the layer run prefix as another folder name", "s3:GetObject", f"{bucket}/lakehouse/layer_run/silver/run/layer_run.json", False)
    add("read a layer run record in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/lakehouse/layer_runs/silver/run/layer_run.json", False)
    add("list the lakehouse versions", "s3:ListBucketVersions", bucket, True, {"s3:prefix": ("lakehouse/",)})
    add("list the versions below the lakehouse prefix", "s3:ListBucketVersions", bucket, True, {"s3:prefix": ("lakehouse/silver/",)})
    add("list the versions with no prefix", "s3:ListBucketVersions", bucket, False)
    add("list the versions with an empty prefix", "s3:ListBucketVersions", bucket, False, {"s3:prefix": ("",)})
    add("list the versions of the whole bucket by a short prefix", "s3:ListBucketVersions", bucket, False, {"s3:prefix": ("lakehouse",)})
    add("list the versions under the metadata prefix", "s3:ListBucketVersions", bucket, False, {"s3:prefix": ("metadata/",)})
    add("list the versions under a drift prefix", "s3:ListBucketVersions", bucket, False, {"s3:prefix": ("drift/",)})
    add("list the versions of another bucket", "s3:ListBucketVersions", "arn:aws:s3:::another-bucket", False, {"s3:prefix": ("lakehouse/",)})
    add("list the versions as an object", "s3:ListBucketVersions", f"{bucket}/lakehouse/", False, {"s3:prefix": ("lakehouse/",)})
    add("list the lakehouse objects without versions", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/",)})
    add("list the multipart uploads of the lakehouse", "s3:ListBucketMultipartUploads", bucket, False, {"s3:prefix": ("lakehouse/",)})
    groups_context: Context = {"aws:RequestedRegion": (REGION,)}
    add("describe the auto scaling groups", "autoscaling:DescribeAutoScalingGroups", "*", True, groups_context)
    add("describe the auto scaling groups in another region", "autoscaling:DescribeAutoScalingGroups", "*", False, {"aws:RequestedRegion": ("us-east-1",)})
    add("describe the auto scaling groups with no region", "autoscaling:DescribeAutoScalingGroups", "*", False)
    add("describe the auto scaling instances", "autoscaling:DescribeAutoScalingInstances", "*", False, groups_context)
    add("describe the scaling activities", "autoscaling:DescribeScalingActivities", "*", False, groups_context)
    add("set the desired capacity", "autoscaling:SetDesiredCapacity", AUTOSCALING_GROUP, False, groups_context)
    add("update the auto scaling group", "autoscaling:UpdateAutoScalingGroup", AUTOSCALING_GROUP, False, groups_context)
    add("terminate an instance of the group", "autoscaling:TerminateInstanceInAutoScalingGroup", AUTOSCALING_GROUP, False, groups_context)
    stream = f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{LOG_GROUP}:log-stream:train/train/0123456789abcdef"
    add("read a job log stream", "logs:GetLogEvents", stream, True)
    add("read a stream of another group", "logs:GetLogEvents", stream.replace(LOG_GROUP, f"{PROJECT}_mlflow_{ENVIRONMENT}"), False)
    add("write a job log stream", "logs:PutLogEvents", stream, False)
    other = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{OTHER}"
    add("read a parameter that no grant names", "ssm:GetParameter", other, False)
    add("read that parameter by the plural call", "ssm:GetParameters", other, False)
    add("write that parameter", "ssm:PutParameter", other, False)
    add("delete that parameter", "ssm:DeleteParameter", other, False)
    add("read a sibling of that parameter", "ssm:GetParameter", f"{other}_extra", False)
    add(
        "read a parameter beside that parameter",
        "ssm:GetParameter",
        f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter/healthcare_hai_prediction/other_parameter",
        False,
    )
    # The host job cap is an Airflow container setting (Nov 11 2026): the launch role reads no parameter for it, whatever the call.
    retired = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{RETIRED_CAP}"
    add("read the retired host job cap parameter", "ssm:GetParameter", retired, False)
    add("read the retired host job cap parameter by the plural call", "ssm:GetParameters", retired, False)
    add("write the retired host job cap parameter", "ssm:PutParameter", retired, False)
    hold = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{HOLD}"
    add("read the launch hold", "ssm:GetParameter", hold, True)
    add("set the launch hold", "ssm:PutParameter", hold, False)
    add("delete the launch hold", "ssm:DeleteParameter", hold, False)
    add("read the launch hold by the plural call", "ssm:GetParameters", hold, False)
    add("read a sibling of the launch hold", "ssm:GetParameter", f"{hold}_extra", False)
    apply_lock = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{APPLY_LOCK}"
    add("read the apply lock", "ssm:GetParameter", apply_lock, True)
    add("create the apply lock", "ssm:PutParameter", apply_lock, False)
    add("delete the apply lock", "ssm:DeleteParameter", apply_lock, False)
    add("read a sibling of the apply lock", "ssm:GetParameter", f"{apply_lock}_extra", False)
    code_run = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{CURRENT_CODE_RUN}"
    add("read the current code run", "ssm:GetParameter", code_run, True)
    add("set the current code run", "ssm:PutParameter", code_run, False)
    add("delete the current code run", "ssm:DeleteParameter", code_run, False)
    add("read the current code run by the plural call", "ssm:GetParameters", code_run, False)
    add("read a sibling of the current code run", "ssm:GetParameter", f"{code_run}_extra", False)
    add("read the MLflow password", "ssm:GetParameter", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter/healthcare_hai_prediction/mlflow_admin_password", False)
    for action in ("ecs:UpdateService", "ecs:DeleteService", "ecs:CreateService", "ecs:RegisterTaskDefinition", "ecs:DeregisterTaskDefinition"):
        add(f"no {action}", action, f"arn:aws:ecs:{REGION}:{ACCOUNT}:service/{CLUSTER}/{PROJECT}_polaris_{ENVIRONMENT}", False)
    add("no role creation", "iam:CreateRole", role("anything"), False)
    return rows


def record_cases() -> list[tuple[Any, ...]]:
    """The launch records: created once under their prefix and read back, never removed.

    Only decision.json is replaced, and only with an If-Match version check.
    """
    key = f"{RECORDS}silver_abcdef01/train/0/intent.json"
    decision = f"{RECORDS}silver_abcdef01/train/decision.json"
    bucket = f"arn:aws:s3:::{BUCKET}"
    other = f"arn:aws:s3:::{BUCKET}/lakehouse/run_stage/silver_abcdef01/inputs/intent.json"
    return [
        ("create a launch record", "s3:PutObject", key, True, ONCE),
        ("replace the decision record with a version check", "s3:PutObject", decision, True, VERSION_CHECKED),
        (
            "replace the decision record of another run with a version check",
            "s3:PutObject",
            f"{RECORDS}silver_01234567/gold/decision.json",
            True,
            VERSION_CHECKED,
        ),
        ("create the decision record", "s3:PutObject", decision, True, ONCE),
        ("replace the decision record with neither condition", "s3:PutObject", decision, False),
        ("replace the decision record with a version check on the wrong key", "s3:PutObject", decision, False, {"s3:if-none-match-version": ("x",)}),
        ("replace the claim record with a version check", "s3:PutObject", f"{RECORDS}silver_abcdef01/train/claim.json", False, VERSION_CHECKED),
        ("replace the cancel record with a version check", "s3:PutObject", f"{RECORDS}silver_abcdef01/train/cancel.json", False, VERSION_CHECKED),
        ("replace an attempt record with a version check", "s3:PutObject", key, False, VERSION_CHECKED),
        ("replace a started record with a version check", "s3:PutObject", f"{RECORDS}silver_abcdef01/train/0/started.json", False, VERSION_CHECKED),
        ("replace a record named like the decision with a version check", "s3:PutObject", f"{decision}.bak", False, VERSION_CHECKED),
        ("replace a record with the decision name in the key text with a version check", "s3:PutObject", f"{RECORDS}decision.json", False, VERSION_CHECKED),
        (
            "replace a decision record outside the prefix with a version check",
            "s3:PutObject",
            f"{bucket}/lakehouse/run_stage/silver_abcdef01/decision.json",
            False,
            VERSION_CHECKED,
        ),
        (
            "replace a decision record in another bucket with a version check",
            "s3:PutObject",
            f"arn:aws:s3:::another-bucket/{RECORD_PREFIX}run/job/decision.json",
            False,
            VERSION_CHECKED,
        ),
        ("replace the decision record and set its access list", "s3:PutObjectAcl", decision, False, VERSION_CHECKED),
        ("delete the decision record", "s3:DeleteObject", decision, False, VERSION_CHECKED),
        ("create a record of another run", "s3:PutObject", f"{RECORDS}silver_01234567/gold/1/started.json", True, ONCE),
        ("replace a launch record", "s3:PutObject", key, False),
        ("replace a launch record with an empty precondition", "s3:PutObject", key, False, {"s3:if-none-match": ()}),
        ("write with another precondition value", "s3:PutObject", key, False, {"s3:if-none-match": ("etag-of-the-old-object",)}),
        ("write a record outside the prefix", "s3:PutObject", other, False, ONCE),
        ("write a record to the prefix root of the bucket", "s3:PutObject", f"arn:aws:s3:::{BUCKET}/intent.json", False, ONCE),
        ("write a record under a sibling prefix", "s3:PutObject", f"arn:aws:s3:::{BUCKET}/lakehouse/launch_records_extra/intent.json", False, ONCE),
        ("write a record to another bucket", "s3:PutObject", f"arn:aws:s3:::another-bucket/{RECORD_PREFIX}intent.json", False, ONCE),
        ("write a gold table file", "s3:PutObject", f"arn:aws:s3:::{BUCKET}/lakehouse/gold/table/data/part-0.parquet", False, ONCE),
        ("delete a launch record", "s3:DeleteObject", key, False),
        ("delete a version of a launch record", "s3:DeleteObjectVersion", key, False),
        ("start a multipart write of a launch record", "s3:AbortMultipartUpload", key, False),
        ("change the access list of a launch record", "s3:PutObjectAcl", key, False, ONCE),
        ("read a launch record", "s3:GetObject", key, True),
        ("read a record of another run", "s3:GetObject", f"{RECORDS}silver_01234567/gold/1/started.json", True),
        ("read an object outside the prefix", "s3:GetObject", other, False),
        ("read a gold table through the records policy", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/gold/table/data/part-0.parquet", False),
        ("read a sibling prefix", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/launch_records_extra/intent.json", False),
        ("read a record in another bucket", "s3:GetObject", f"arn:aws:s3:::another-bucket/{RECORD_PREFIX}intent.json", False),
        ("read a version of a launch record", "s3:GetObjectVersion", key, False),
        ("list the record prefix", "s3:ListBucket", bucket, True, {"s3:prefix": (RECORD_PREFIX,)}),
        ("list the record prefix with a delimiter", "s3:ListBucket", bucket, True, {"s3:prefix": (RECORD_PREFIX,), "s3:delimiter": ("/",)}),
        ("list below the record prefix", "s3:ListBucket", bucket, True, {"s3:prefix": (f"{RECORD_PREFIX}silver_abcdef01/train/",)}),
        ("list with no prefix", "s3:ListBucket", bucket, False),
        ("list with an empty prefix", "s3:ListBucket", bucket, False, {"s3:prefix": ("",)}),
        ("list with a delimiter and no prefix", "s3:ListBucket", bucket, False, {"s3:delimiter": ("/",)}),
        ("list the lakehouse", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/",)}),
        ("list the staged inputs", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/run_stage/",)}),
        ("list a sibling of the record prefix", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/launch_records_extra/",)}),
        ("list the record prefix of another bucket", "s3:ListBucket", "arn:aws:s3:::another-bucket", False, {"s3:prefix": (RECORD_PREFIX,)}),
        ("list the record prefix as an object", "s3:ListBucket", f"{bucket}/{RECORD_PREFIX}", False, {"s3:prefix": (RECORD_PREFIX,)}),
        (
            "list the versions under the record prefix (inside the lakehouse versions grant)",
            "s3:ListBucketVersions",
            bucket,
            True,
            {"s3:prefix": (RECORD_PREFIX,)},
        ),
        ("list the multipart uploads under the record prefix", "s3:ListBucketMultipartUploads", bucket, False, {"s3:prefix": (RECORD_PREFIX,)}),
    ]


def request_cases() -> list[tuple[Any, ...]]:
    """The staged request of a bronze run, read at one key. It exists because bronze is named. No other staged input is readable: a serve deploy is a closed
    launch request and stages nothing."""
    return [
        ("read the staged bronze request", "s3:GetObject", f"{STAGE}/bronze_request.json", True),
        ("read a staged input that no family names", "s3:GetObject", f"{STAGE}/staged_input.json", False),
        ("read the code archive (inside the staged code archive grant)", "s3:GetObject", f"{STAGE}/code.tar.gz", True),
        ("read a request under another prefix", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/bronze/inputs/bronze_request.json", False),
        (
            "read a request in another bucket",
            "s3:GetObject",
            "arn:aws:s3:::another-bucket/lakehouse/run_stage/run/inputs/bronze_request.json",
            False,
        ),
        ("write the staged bronze request", "s3:PutObject", f"{STAGE}/bronze_request.json", False),
        ("write a staged input that no family names", "s3:PutObject", f"{STAGE}/staged_input.json", False),
        ("delete the staged bronze request", "s3:DeleteObject", f"{STAGE}/bronze_request.json", False),
        ("read a deployment record", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/serving/deployments/active/HAI_1.json", False),
    ]


def bronze_record_cases() -> list[tuple[Any, ...]]:
    """The run record of a bronze run, read as the job's evidence. It exists because bronze is named. Only the record name is readable."""
    return [
        ("read the run record of a bronze run", "s3:GetObject", BRONZE_RECORD, True),
        ("read another file of a bronze run", "s3:GetObject", f"{BRONZE_RUNS}/bronze_b0b0b0b0/report.json", False),
        ("read a check record outside a run folder", "s3:GetObject", f"{BRONZE_RUNS}/check.json", False),
        ("read a check record under another prefix", "s3:GetObject", f"arn:aws:s3:::{BUCKET}/lakehouse/other_runs/silver/run/check.json", False),
        ("read a bronze run record in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/lakehouse/bronze_runs/run/check.json", False),
        ("write the run record of a bronze run", "s3:PutObject", BRONZE_RECORD, False, ONCE),
        ("delete the run record of a bronze run", "s3:DeleteObject", BRONZE_RECORD, False),
        ("read an earlier version of the run record", "s3:GetObjectVersion", BRONZE_RECORD, False),
        ("list the bronze run records", "s3:ListBucket", f"arn:aws:s3:::{BUCKET}", False, {"s3:prefix": ("lakehouse/bronze_runs/",)}),
    ]


def code_run_cases() -> list[tuple[Any, ...]]:
    """The binding of a run to the run whose staged code it uses: read for every job, created once by the binding gate and the drift step, never replaced."""
    bucket = f"arn:aws:s3:::{BUCKET}"
    return [
        ("read the code run binding", "s3:GetObject", CODE_RUN, True),
        ("create the code run binding once", "s3:PutObject", CODE_RUN, True, ONCE),
        ("replace the code run binding", "s3:PutObject", CODE_RUN, False),
        ("replace the code run binding with a version check", "s3:PutObject", CODE_RUN, False, VERSION_CHECKED),
        ("delete the code run binding", "s3:DeleteObject", CODE_RUN, False),
        ("read an earlier version of the code run binding", "s3:GetObjectVersion", CODE_RUN, False),
        ("create another staged input once", "s3:PutObject", f"{STAGE}/code.sha256", False, ONCE),
        ("create a code run binding outside the inputs", "s3:PutObject", f"{bucket}/lakehouse/run_stage/silver_abcdef01/code_run.json", False, ONCE),
        ("read a code run binding in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/lakehouse/run_stage/run/inputs/code_run.json", False),
        ("list the code run binding of a run", "s3:ListBucket", bucket, True, {"s3:prefix": (CODE_RUN_PREFIX,)}),
        ("list the code digest of a run", "s3:ListBucket", bucket, True, {"s3:prefix": ("lakehouse/run_stage/silver_abcdef01/inputs/code.sha256",)}),
        ("list the code archive of a run", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/run_stage/silver_abcdef01/inputs/code.tar.gz",)}),
        (
            "reject a list request with an extended digest prefix",
            "s3:ListBucket",
            bucket,
            False,
            {"s3:prefix": ("lakehouse/run_stage/silver_abcdef01/inputs/code.sha256x",)},
        ),
        ("list the inputs of a run", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/run_stage/silver_abcdef01/inputs/",)}),
        ("list the staged runs", "s3:ListBucket", bucket, False, {"s3:prefix": ("lakehouse/run_stage/",)}),
        (
            "list the versions of the code run binding (inside the lakehouse versions grant)",
            "s3:ListBucketVersions",
            bucket,
            True,
            {"s3:prefix": (CODE_RUN_PREFIX,)},
        ),
        ("list the multipart uploads of the code run binding", "s3:ListBucketMultipartUploads", bucket, False, {"s3:prefix": (CODE_RUN_PREFIX,)}),
        ("list the code run binding in another bucket", "s3:ListBucket", "arn:aws:s3:::another-bucket", False, {"s3:prefix": (CODE_RUN_PREFIX,)}),
        ("create the code run binding with another precondition value", "s3:PutObject", CODE_RUN, False, {"s3:if-none-match": ("etag-of-the-old-object",)}),
    ]


WRITES = {"write": "s3:PutObject", "delete": "s3:DeleteObject", "read an earlier version of": "s3:GetObjectVersion"}


def managed_policy_cases() -> list[tuple[Any, ...]]:
    """The managed policy of the role: the per-table inputs record of a dbt copy is read and never written, and a list request is allowed only with the
    exact name of a research record that the scheduler reads as its prefix."""
    bucket, name = f"arn:aws:s3:::{BUCKET}", f"{RESEARCH_FOLDER}canary_HAI_1.json"

    def lists(label: str, prefix: str, expected: bool = False, resource: str = bucket) -> tuple[Any, ...]:
        return (f"list {label}", "s3:ListBucket", resource, expected, {"s3:prefix": (prefix,)})

    rows: list[tuple[Any, ...]] = [
        ("read the table inputs record of a dbt copy", "s3:GetObject", TABLE_INPUTS, True),
        ("read another record of a dbt copy", "s3:GetObject", TABLE_INPUTS.replace("table_inputs.json", "manifest.json"), False),
        ("read the table inputs record of another folder", "s3:GetObject", TABLE_INPUTS.replace("/dbt/silver/", "/dbt/bronze/"), False),
        *((f"{verb} the table inputs record", action, TABLE_INPUTS, False) for verb, action in WRITES.items()),
        ("list the research records without a prefix", "s3:ListBucket", bucket, False),
        (
            "list the multipart uploads under the name of a research record",
            "s3:ListBucketMultipartUploads",
            bucket,
            False,
            {"s3:prefix": (name,)},
        ),
    ]
    for kind in ("research", "canary", "notice", "notice_final"):
        rows += [
            lists(f"the name of a {kind} record of a run with {run or 'no'} attempt", f"research/research_abcdef01{run}/{kind}_HAI_6.json", True)
            for run in ("", "_2", "_99")
        ]
    rows += [
        lists("the name of a replay report, a kind that the scheduler does not read", f"{RESEARCH_FOLDER}replay_HAI_1.json"),
        lists("a name of another kind", f"{RESEARCH_FOLDER}report_HAI_1.json"),
        lists("a name that ends like a research record", f"{RESEARCH_FOLDER}my_canary_HAI_1.json"),
        lists("a research record name in a deeper folder", f"{RESEARCH_FOLDER}deeper/canary_HAI_1.json"),
        lists("a research record name under folders in the place of the run", "research/a/b/c/d/canary_HAI_1.json"),
        lists("a longer name than a research record", f"{name}.tmp"),
        lists("a research record name with a longer type", f"{RESEARCH_FOLDER}canary_HAI_12.json"),
        lists("a shorter name than a research record", f"{RESEARCH_FOLDER}canary_HAI_"),
        lists("a research record name of a run ID with seven digits", "research/research_abcdef0/canary_HAI_1.json"),
        lists("a research record name of a run ID with a three digit attempt", "research/research_abcdef01_100/canary_HAI_1.json"),
        lists("a research record name of a run ID of the old stamp form", "research/20261101T000000Z-abcdef01/canary_HAI_1.json"),
        lists("the folder of a research run", RESEARCH_FOLDER),
        lists("the research records", "research/"),
        lists("a research record name outside research", f"other/{name}"),
        lists("a research record name in another bucket", name, resource="arn:aws:s3:::another-bucket"),
    ]
    return rows


def drift_record_cases() -> list[Case]:
    """A role that may start the drift family also reads the records the drift task published, for the drift DAG's decision. It writes none of them."""
    bucket = f"arn:aws:s3:::{BUCKET}"
    return [
        ("drift named: read a drift record", "s3:GetObject", DRIFT_RECORD, True, {}),
        ("drift named: read the drift marker", "s3:GetObject", f"{bucket}/drift/drift_elastic_net_abcdef01/_complete.json", True, {}),
        ("drift named: write a drift record", "s3:PutObject", DRIFT_RECORD, False, ONCE),
        ("drift named: delete a drift record", "s3:DeleteObject", DRIFT_RECORD, False, {}),
        ("drift named: read an earlier version of a drift record", "s3:GetObjectVersion", DRIFT_RECORD, False, {}),
        ("drift named: read a drift record in another bucket", "s3:GetObject", "arn:aws:s3:::another-bucket/drift/run/HAI_1.json", False, {}),
        ("drift named: read a sibling of the drift prefix", "s3:GetObject", f"{bucket}/drift_extra/run/HAI_1.json", False, {}),
        ("drift named: read a gold table", "s3:GetObject", LAKEHOUSE_FILE, False, {}),
        ("drift named: list the drift records", "s3:ListBucket", bucket, False, {"s3:prefix": ("drift/",)}),
        ("drift named: run the drift host definition", "ecs:RunTask", definition("drift"), True, run_context("drift")),
        ("drift named: pass the drift role", "iam:PassRole", role("job_drift_task"), True, {"iam:PassedToService": (ECS_TASKS,)}),
        ("drift named: read the code run binding", "s3:GetObject", CODE_RUN, True, {}),
    ]


def with_empty_context(rows: list[tuple[Any, ...]]) -> list[Case]:
    """Give every row the five fields of a case: a row without a context gets an empty one."""
    return [(row[0], row[1], row[2], row[3], row[4] if len(row) > 4 else {}) for row in rows]


class Resource(NamedTuple):
    """A class of resource: one concrete name, the actions the role may use on it with every condition met, with none and with only a version check."""

    name: str
    resource: str
    allowed: frozenset[str]
    bare: frozenset[str]
    replace: frozenset[str] = frozenset()


GET = frozenset({"s3:GetObject"})
LISTS = frozenset({"ecs:ListTasks"})
CLUSTER_LISTS = frozenset({"ecs:ListContainerInstances"})  # the cluster ARN is its resource and AWS supplies no ecs:cluster key for it
DESCRIBE_DEFINITIONS = frozenset({"ecs:DescribeTaskDefinition"})  # no resource-level permission: the request names "*"
DESCRIBE_GROUPS = frozenset({"autoscaling:DescribeAutoScalingGroups"})  # no resource-level permission: the request names "*"
VERSIONS = frozenset({"s3:ListBucketVersions"})
# Every condition of every grant met at once, so that only the action and the resource decide.
PERMISSIVE: Context = {
    **run_context("train"),
    "aws:ResourceTag/HaiJob": ("train",),
    "ecs:CreateAction": ("RunTask",),
    "iam:PassedToService": (ECS_TASKS,),
    "s3:prefix": (RECORD_PREFIX,),
    "aws:RequestedRegion": (REGION,),
    **ONCE,
}
KMS_KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/00000000-1111-2222-3333-444444444444"
KMS_OTHER_KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/99999999-8888-7777-6666-555555555555"
STREAM = f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{LOG_GROUP}:log-stream:train/train/0123456789abcdef"
OTHER_ARN = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{OTHER}"
LAKEHOUSE_FILE = f"arn:aws:s3:::{BUCKET}/lakehouse/gold/table/data/part-0.parquet"
RECORD = f"{RECORDS}silver_abcdef01/train/0/intent.json"
DECISION = f"{RECORDS}silver_abcdef01/train/decision.json"
NONE: frozenset[str] = frozenset()
RESOURCES = (
    Resource("host definition of a named family", definition("train"), frozenset({"ecs:RunTask"}), NONE),
    Resource("Fargate definition of a named family", definition("train").replace(f"_host_{ENVIRONMENT}:", f"_{ENVIRONMENT}:"), NONE, NONE),
    Resource("host definition of an unnamed family", definition("features"), NONE, NONE),
    Resource("task of the cluster", task(), frozenset({"ecs:TagResource", "ecs:StopTask", "ecs:DescribeTasks"}), NONE),
    Resource("task of another cluster", task("another_cluster"), NONE, NONE),
    Resource("cluster-wide list", "*", LISTS | DESCRIBE_DEFINITIONS | DESCRIBE_GROUPS, NONE),
    Resource("the project cluster", CLUSTER_ARN, CLUSTER_LISTS, CLUSTER_LISTS),
    Resource("another cluster", OTHER_CLUSTER_ARN, NONE, NONE),
    Resource("container instance of the cluster", container_instance(), frozenset({"ecs:DescribeContainerInstances"}), NONE),
    Resource("container instance of another cluster", container_instance("another_cluster"), NONE, NONE),
    Resource("task role of a named family", role("job_train_task"), frozenset({"iam:PassRole"}), NONE),
    Resource("execution role", role("job_execution"), frozenset({"iam:PassRole"}), NONE),
    Resource("role of an unnamed family", role("job_write_features_task"), NONE, NONE),
    Resource("the launch role itself", role("airflow_launch_task"), NONE, NONE),
    Resource("staged code digest", f"{STAGE}/code.sha256", GET, GET),
    Resource("retired promotion approval", f"{STAGE}/promotion_approval.json", NONE, NONE),
    Resource("staged bronze request", f"{STAGE}/bronze_request.json", GET, GET),
    Resource("staged input that no family names", f"{STAGE}/staged_input.json", NONE, NONE),
    Resource("staged code archive", f"{STAGE}/code.tar.gz", GET, GET),
    Resource("staged code archive sibling", f"{STAGE}/code.tar.gz.bak", NONE, NONE),
    Resource("staged code run binding", CODE_RUN, frozenset({"s3:GetObject", "s3:PutObject"}), GET),
    Resource("drift record while drift is not named", DRIFT_RECORD, NONE, NONE),
    Resource("bronze run record", BRONZE_RECORD, GET, GET),
    Resource("another file of a bronze run", f"{BRONZE_RUNS}/bronze_b0b0b0b0/report.json", NONE, NONE),
    Resource("launch record", RECORD, frozenset({"s3:GetObject", "s3:PutObject"}), GET),
    Resource("claim record of a run", f"{RECORDS}silver_abcdef01/train/claim.json", frozenset({"s3:GetObject", "s3:PutObject"}), GET),
    Resource("decision record of a run", DECISION, frozenset({"s3:GetObject", "s3:PutObject"}), GET, frozenset({"s3:PutObject"})),
    Resource("record named like the decision", f"{RECORDS}silver_abcdef01/train/decision.json.bak", frozenset({"s3:GetObject", "s3:PutObject"}), GET),
    Resource("decision file directly under the prefix", f"{RECORDS}decision.json", frozenset({"s3:GetObject", "s3:PutObject"}), GET),
    Resource("lakehouse table file", LAKEHOUSE_FILE, NONE, NONE),
    Resource("the data bucket", f"arn:aws:s3:::{BUCKET}", frozenset({"s3:ListBucket"}) | VERSIONS, NONE),
    Resource("layer run record", LAYER_RUN_RECORD, GET, GET),
    Resource("table inputs record of a dbt copy", TABLE_INPUTS, GET, GET),
    Resource("auto scaling group of the host", AUTOSCALING_GROUP, NONE, NONE),
    Resource("job log stream", STREAM, frozenset({"logs:GetLogEvents"}), frozenset({"logs:GetLogEvents"})),
    Resource("log stream of another group", STREAM.replace(LOG_GROUP, f"{PROJECT}_mlflow_{ENVIRONMENT}"), NONE, NONE),
    Resource("a parameter that no grant names", OTHER_ARN, NONE, NONE),
    Resource("retired host job cap parameter", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{RETIRED_CAP}", NONE, NONE),
    Resource("launch hold", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{HOLD}", frozenset({"ssm:GetParameter"}), frozenset({"ssm:GetParameter"})),
    Resource("apply lock", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{APPLY_LOCK}", frozenset({"ssm:GetParameter"}), frozenset({"ssm:GetParameter"})),
    Resource(
        "current code run", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{CURRENT_CODE_RUN}", frozenset({"ssm:GetParameter"}), frozenset({"ssm:GetParameter"})
    ),
    Resource("another parameter", f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter/healthcare_hai_prediction/other_parameter", NONE, NONE),
    Resource("a KMS key", KMS_KEY, NONE, NONE),
    Resource("another KMS key", KMS_OTHER_KEY, NONE, NONE),
)
# The actions tried against every class. The list is fixed here: it never reads the policy under inspection.
ACTIONS = (
    "ecs:RunTask",
    "ecs:StartTask",
    "ecs:StopTask",
    "ecs:DescribeTasks",
    "ecs:TagResource",
    "ecs:UntagResource",
    "ecs:ListTasks",
    "ecs:ListContainerInstances",
    "ecs:DescribeContainerInstances",
    "ecs:RegisterContainerInstance",
    "ecs:DeregisterContainerInstance",
    "ecs:UpdateContainerInstancesState",
    "ecs:RegisterTaskDefinition",
    "ecs:DeregisterTaskDefinition",
    "ecs:DescribeTaskDefinition",
    "ecs:CreateService",
    "ecs:UpdateService",
    "ecs:DeleteService",
    "ecs:ListServices",
    "ecs:DescribeClusters",
    "ecs:DeleteCluster",
    "ecs:ExecuteCommand",
    "ecs:UpdateTaskProtection",
    "iam:PassRole",
    "iam:CreateRole",
    "iam:DeleteRole",
    "iam:AttachRolePolicy",
    "iam:PutRolePolicy",
    "iam:UpdateAssumeRolePolicy",
    "sts:AssumeRole",
    "autoscaling:DescribeAutoScalingGroups",
    "autoscaling:DescribeAutoScalingInstances",
    "autoscaling:SetDesiredCapacity",
    "autoscaling:UpdateAutoScalingGroup",
    "s3:GetObject",
    "s3:GetObjectVersion",
    "s3:PutObject",
    "s3:PutObjectAcl",
    "s3:PutObjectTagging",
    "s3:DeleteObject",
    "s3:DeleteObjectVersion",
    "s3:AbortMultipartUpload",
    "s3:RestoreObject",
    "s3:ListBucket",
    "s3:ListBucketMultipartUploads",
    "s3:ListBucketVersions",
    "s3:PutObjectVersionAcl",
    "s3:PutObjectVersionTagging",
    "s3:DeleteObjectTagging",
    "s3:PutBucketPolicy",
    "s3:DeleteBucketPolicy",
    "s3:PutBucketAcl",
    "ssm:DeleteParameters",
    "kms:CreateGrant",
    "kms:GenerateDataKey",
    "logs:GetLogEvents",
    "logs:FilterLogEvents",
    "logs:PutLogEvents",
    "logs:CreateLogStream",
    "logs:DeleteLogStream",
    "logs:DeleteLogGroup",
    "ssm:GetParameter",
    "ssm:GetParameters",
    "ssm:GetParametersByPath",
    "ssm:GetParameterHistory",
    "ssm:DescribeParameters",
    "ssm:PutParameter",
    "ssm:DeleteParameter",
    "kms:Decrypt",
    "secretsmanager:GetSecretValue",
)


def matrix_cases() -> list[Case]:
    """Every fixed action against every fixed resource class: only the intended pairs are allowed, with every condition met or with none."""
    rows: list[Case] = []
    for item in RESOURCES:
        for action in ACTIONS:
            if action in LISTS | DESCRIBE_DEFINITIONS | DESCRIBE_GROUPS and item.resource != "*":
                continue
            rows.append((f"{item.name}: {action} with every condition met", action, item.resource, action in item.allowed, PERMISSIVE))
            rows.append((f"{item.name}: {action} with no condition", action, item.resource, action in item.bare, {}))
            rows.append((f"{item.name}: {action} with only a version check", action, item.resource, action in item.replace | item.bare, VERSION_CHECKED))
    return rows


def train_only_cases() -> list[Case]:
    """A role for the train family alone holds no staged request grant and no other family's definition or role."""
    pass_context: Context = {"iam:PassedToService": (ECS_TASKS,)}
    return [
        ("train only: run the train host definition", "ecs:RunTask", definition("train"), True, run_context("train")),
        ("train only: run the m4 training host definition", "ecs:RunTask", definition("train_m4"), True, run_context("train_m4")),
        ("train only: run a model set host definition", "ecs:RunTask", definition("features_m1"), False, run_context("features_m1")),
        ("train only: run a training host definition with another family's tag", "ecs:RunTask", definition("train_m4"), False, run_context("gold")),
        ("train only: run the gold host definition", "ecs:RunTask", definition("gold"), False, run_context("train")),
        ("train only: run with the gold tag", "ecs:RunTask", definition("train"), False, run_context("gold")),
        ("train only: pass the train role", "iam:PassRole", role("job_train_task"), True, pass_context),
        ("train only: pass the gold role", "iam:PassRole", role("job_write_gold_task"), False, pass_context),
        ("train only: pass the bronze role", "iam:PassRole", role("job_write_bronze_task"), False, pass_context),
        ("train only: read the staged bronze request", "s3:GetObject", f"{STAGE}/bronze_request.json", False, {}),
        ("train only: read a staged input that no family names", "s3:GetObject", f"{STAGE}/staged_input.json", False, {}),
        ("train only: read the run record of a bronze run", "s3:GetObject", BRONZE_RECORD, False, {}),
        ("train only: create a launch record", "s3:PutObject", RECORD, True, ONCE),
        ("train only: read the code run binding", "s3:GetObject", CODE_RUN, True, {}),
        ("train only: read a drift record", "s3:GetObject", DRIFT_RECORD, False, {}),
    ]


def stage_only_cases() -> list[Case]:
    """A role that may start the bronze stage family (with train) runs its host definition and passes the bronze writer role its task runs under.

    It holds no read of the staged request, no write of the request or the inventory (the stage task writes them under the bronze writer role) and no bronze
    run record."""
    pass_context: Context = {"iam:PassedToService": (ECS_TASKS,)}
    return [
        ("stage named: run the bronze stage host definition", "ecs:RunTask", definition("bronze_stage"), True, run_context("bronze_stage")),
        ("stage named: run the bronze host definition", "ecs:RunTask", definition("bronze"), False, run_context("bronze_stage")),
        ("stage named: run the stage definition with the bronze tag", "ecs:RunTask", definition("bronze_stage"), False, run_context("bronze")),
        ("stage named: pass the bronze writer role", "iam:PassRole", role("job_write_bronze_task"), True, pass_context),
        ("stage named: pass the gold role", "iam:PassRole", role("job_write_gold_task"), False, pass_context),
        ("stage named: read the staged bronze request", "s3:GetObject", f"{STAGE}/bronze_request.json", False, {}),
        ("stage named: read the staged bronze inventory", "s3:GetObject", f"{STAGE}/bronze_inventory.json", False, {}),
        ("stage named: write the staged bronze request", "s3:PutObject", f"{STAGE}/bronze_request.json", False, ONCE),
        ("stage named: write the staged bronze inventory", "s3:PutObject", f"{STAGE}/bronze_inventory.json", False, ONCE),
        ("stage named: read the run record of a bronze run", "s3:GetObject", BRONZE_RECORD, False, {}),
        ("stage named: create a launch record", "s3:PutObject", RECORD, True, ONCE),
        ("stage named: read the code run binding", "s3:GetObject", CODE_RUN, True, {}),
        ("stage named: create the code run binding", "s3:PutObject", CODE_RUN, True, ONCE),
    ]


def condition_drops(statement: dict[str, Any]) -> list[tuple[str, dict[str, Any] | None]]:
    """One variant per condition key: that key alone removed, and the whole Condition when it was the last one."""
    variants: list[tuple[str, dict[str, Any] | None]] = []
    for operator, keys in statement.get("Condition", {}).items():
        for key in keys:
            remaining = {op: {k: v for k, v in body.items() if not (op == operator and k == key)} for op, body in statement["Condition"].items()}
            remaining = {op: body for op, body in remaining.items() if body}
            variants.append((f"drop_{key.replace(':', '_').replace('/', '_')}", remaining or None))
    return variants


# The dangerous actions a careless edit could add to a statement, each valid on that statement's own resources.
WIDENING_ACTIONS = {
    "RunNamedHostJobs": ("ecs:StartTask", "ecs:RegisterTaskDefinition"),
    "TagTasksItStarts": ("ecs:UntagResource",),
    "StopAndDescribeNamedJobTasks": ("ecs:ExecuteCommand", "ecs:UpdateTaskProtection"),
    "ListClusterTasks": ("ecs:ListServices",),
    "ListClusterContainerInstances": ("ecs:DescribeClusters",),
    "DescribeClusterContainerInstances": ("ecs:DeregisterContainerInstance", "ecs:UpdateContainerInstancesState"),
    "DescribeHostJobRevisions": ("ecs:RegisterTaskDefinition", "ecs:DeregisterTaskDefinition"),
    "PassNamedJobRoles": ("sts:AssumeRole", "iam:AttachRolePolicy"),
    "ReadStagedRunRecords": ("s3:DeleteObject", "s3:PutObject", "s3:GetObjectVersion"),
    "ReadJobLogs": ("logs:PutLogEvents", "logs:DeleteLogStream"),
    "ReadLaunchHoldAndApplyLock": ("ssm:PutParameter", "ssm:GetParameters", "ssm:DeleteParameter"),
    "ReadCurrentCodeRun": ("ssm:PutParameter", "ssm:GetParameters", "ssm:DeleteParameter"),
    "ReplaceDecisionRecords": ("s3:DeleteObject", "s3:PutObjectAcl"),
    "WriteLaunchRecordsOnce": ("s3:DeleteObject", "s3:PutObjectAcl"),
    "ReadLaunchRecords": ("s3:DeleteObject", "s3:GetObjectVersion"),
    "ListLaunchRecords": ("s3:ListBucketMultipartUploads",),
    "ReadStagedRequests": ("s3:PutObject", "s3:DeleteObject"),
    "ReadBronzeRunRecords": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "ReadCodeRunBindings": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "BindCodeRunsOnce": ("s3:DeleteObject", "s3:PutObjectAcl"),
    "ListCodeRunBindings": ("s3:ListBucketMultipartUploads",),
    "ReadDriftRecords": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "ReadLayerRunRecords": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "ReadStagedCodeArchive": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "ListLakehouseVersions": ("s3:ListBucket", "s3:ListBucketMultipartUploads"),
    "ReadLayerRunLineageRecords": ("s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"),
    "ListResearchRecordNames": ("s3:ListBucketMultipartUploads",),
    "DescribeHostGroup": ("autoscaling:SetDesiredCapacity", "autoscaling:UpdateAutoScalingGroup"),
}


def widenings(role_documents_: Role) -> list[tuple[str, str, dict[str, Any]]]:
    """Each realistic widening of each statement: a dangerous action added, a wildcard resource and each condition key removed in turn."""
    found: list[tuple[str, str, dict[str, Any]]] = []
    for name, document in role_documents_.items():
        for statement in document["Statement"]:
            sid = statement["Sid"]
            variants: list[tuple[str, str, Any]] = [
                (f"add_{action.replace(':', '_')}", "Action", [*as_list(statement["Action"]), action]) for action in WIDENING_ACTIONS[sid]
            ]
            if statement["Resource"] != "*":
                variants.append(("widen_resource", "Resource", "*"))
            variants += [(label, "Condition", condition) for label, condition in condition_drops(statement)]
            for label, field, value in variants:
                changed = copy.deepcopy(document)
                target = next(item for item in changed["Statement"] if item["Sid"] == sid)
                if value is None:
                    target.pop(field)
                else:
                    target[field] = value
                found.append((name, f"{sid}_{label}", changed))
    return found


def replaced(document: dict[str, Any], sid: str, **fields: Any) -> dict[str, Any]:
    changed = copy.deepcopy(document)
    for item in changed["Statement"]:
        if item["Sid"] == sid:
            item.update(fields)
    return changed


def appended(document: dict[str, Any], statement: dict[str, Any]) -> dict[str, Any]:
    changed = copy.deepcopy(document)
    changed["Statement"].append(statement)
    return changed


def planted(documents: Role) -> list[tuple[str, str, dict[str, Any]]]:
    """Named widenings that a reviewer could make by hand: the document each belongs to is the first field."""
    jobs, records, requests, bronze_record = documents["jobs"], documents["records"], documents["requests"], documents["bronze_record"]
    ssm = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter"
    pass_roles = next(item for item in jobs["Statement"] if item["Sid"] == "PassNamedJobRoles")["Resource"]
    definitions = [
        name.replace(f"_host_{ENVIRONMENT}:*", f"_{ENVIRONMENT}:*")
        for name in next(item for item in jobs["Statement"] if item["Sid"] == "RunNamedHostJobs")["Resource"]
    ]
    request_resource = next(item for item in requests["Statement"])["Resource"]
    bucket = f"arn:aws:s3:::{BUCKET}"
    return [
        ("jobs", "RunNamedHostJobs_run_the_Fargate_definitions", replaced(jobs, "RunNamedHostJobs", Resource=definitions)),
        ("jobs", "PassNamedJobRoles_another_family_role", replaced(jobs, "PassNamedJobRoles", Resource=[*pass_roles, role("job_write_features_task")])),
        ("jobs", "PassNamedJobRoles_role_wildcard", replaced(jobs, "PassNamedJobRoles", Resource=[*pass_roles, role("job_*")])),
        ("jobs", "PassNamedJobRoles_the_scheduler_role_itself", replaced(jobs, "PassNamedJobRoles", Resource=[*pass_roles, role("airflow_launch_task")])),
        (
            "jobs",
            "regression_a_named_parameter_read",
            appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "ssm:GetParameter", "Resource": f"{ssm}{OTHER}"}),
        ),
        ("jobs", "regression_a_parameter_prefix", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "ssm:GetParameter", "Resource": f"{ssm}/*"})),
        ("jobs", "ReadLaunchHoldAndApplyLock_a_parameter_prefix", replaced(jobs, "ReadLaunchHoldAndApplyLock", Resource=f"{ssm}/healthcare_hai_prediction/*")),
        ("jobs", "ReadLaunchHoldAndApplyLock_a_name_prefix", replaced(jobs, "ReadLaunchHoldAndApplyLock", Resource=f"{ssm}{HOLD}*")),
        ("jobs", "ReadCurrentCodeRun_a_parameter_prefix", replaced(jobs, "ReadCurrentCodeRun", Resource=f"{ssm}/{PROJECT}/*")),
        ("jobs", "ReadCurrentCodeRun_a_name_prefix", replaced(jobs, "ReadCurrentCodeRun", Resource=f"{ssm}{CURRENT_CODE_RUN}*")),
        ("jobs", "ReadStagedRunRecords_every_input", replaced(jobs, "ReadStagedRunRecords", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/*")),
        ("jobs", "ReadStagedCodeArchive_every_input", replaced(jobs, "ReadStagedCodeArchive", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/*")),
        ("jobs", "ReadStagedCodeArchive_every_staged_object", replaced(jobs, "ReadStagedCodeArchive", Resource=f"{bucket}/lakehouse/run_stage/*")),
        (
            "jobs",
            "ReadStagedCodeArchive_a_suffix_wildcard",
            replaced(jobs, "ReadStagedCodeArchive", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/code.tar.gz*"),
        ),
        ("jobs", "ReadStagedCodeArchive_the_whole_bucket", replaced(jobs, "ReadStagedCodeArchive", Resource=f"{bucket}/*")),
        ("jobs", "ReadLayerRunRecords_every_lakehouse_object", replaced(jobs, "ReadLayerRunRecords", Resource=f"{bucket}/lakehouse/*")),
        ("jobs", "ReadLayerRunRecords_the_whole_bucket", replaced(jobs, "ReadLayerRunRecords", Resource=f"{bucket}/*")),
        ("jobs", "ReadLayerRunRecords_a_sibling_prefix", replaced(jobs, "ReadLayerRunRecords", Resource=f"{bucket}/lakehouse/layer_runs*")),
        ("jobs", "ListLakehouseVersions_the_whole_bucket", replaced(jobs, "ListLakehouseVersions", Condition={"StringLike": {"s3:prefix": ["*"]}})),
        ("jobs", "ListLakehouseVersions_a_short_prefix", replaced(jobs, "ListLakehouseVersions", Condition={"StringLike": {"s3:prefix": ["lakehouse*"]}})),
        ("jobs", "ListLakehouseVersions_any_region", replaced(jobs, "DescribeHostGroup", Condition={"StringLike": {"aws:RequestedRegion": ["*"]}})),
        ("jobs", "ReadStagedRunRecords_delete_the_digest", replaced(jobs, "ReadStagedRunRecords", Action=["s3:GetObject", "s3:DeleteObject"])),
        (
            "jobs",
            "an_extra_statement_deletes_the_digest",
            appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:DeleteObject", "Resource": f"{bucket}/lakehouse/run_stage/*/inputs/code.sha256"}),
        ),
        ("records", "WriteLaunchRecordsOnce_the_whole_bucket", replaced(records, "WriteLaunchRecordsOnce", Resource=f"{bucket}/*")),
        ("records", "WriteLaunchRecordsOnce_the_lakehouse", replaced(records, "WriteLaunchRecordsOnce", Resource=f"{bucket}/lakehouse/*")),
        (
            "records",
            "WriteLaunchRecordsOnce_any_precondition_value",
            replaced(records, "WriteLaunchRecordsOnce", Condition={"StringLike": {"s3:if-none-match": "*"}}),
        ),
        (
            "records",
            "WriteLaunchRecordsOnce_a_present_precondition",
            replaced(records, "WriteLaunchRecordsOnce", Condition={"Null": {"s3:if-none-match": "false"}}),
        ),
        (
            "records",
            "an_extra_statement_puts_without_the_condition",
            appended(records, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{RECORDS}*"}),
        ),
        (
            "records",
            "an_extra_statement_deletes_a_record",
            appended(records, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:DeleteObject", "Resource": f"{RECORDS}*"}),
        ),
        (
            "records",
            "an_extra_statement_lists_without_the_prefix_condition",
            appended(records, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket}),
        ),
        (
            "records",
            "ListLaunchRecords_the_prefix_condition_widened_to_the_bucket_root",
            replaced(records, "ListLaunchRecords", Condition={"StringLike": {"s3:prefix": ["*"]}}),
        ),
        (
            "records",
            "ListLaunchRecords_the_prefix_condition_widened_to_the_lakehouse",
            replaced(records, "ListLaunchRecords", Condition={"StringLike": {"s3:prefix": ["lakehouse/*"]}}),
        ),
        (
            "records",
            "ListLaunchRecords_a_prefix_condition_on_the_wrong_key",
            replaced(records, "ListLaunchRecords", Condition={"StringLike": {"s3:delimiter": ["*"]}}),
        ),
        (
            "records",
            "ReplaceDecisionRecords_widened_to_every_record",
            replaced(records, "ReplaceDecisionRecords", Resource=f"{RECORDS}*"),
        ),
        (
            "records",
            "ReplaceDecisionRecords_widened_to_the_whole_bucket",
            replaced(records, "ReplaceDecisionRecords", Resource=f"{bucket}/*"),
        ),
        (
            "records",
            "ReplaceDecisionRecords_widened_to_any_object_named_decision",
            replaced(records, "ReplaceDecisionRecords", Resource=f"{bucket}/*/decision.json"),
        ),
        (
            "records",
            "ReplaceDecisionRecords_widened_to_the_decision_prefix",
            replaced(records, "ReplaceDecisionRecords", Resource=f"{RECORDS}*/decision*"),
        ),
        (
            "records",
            "ReplaceDecisionRecords_allowed_without_the_version_check",
            replaced(records, "ReplaceDecisionRecords", Condition={"Null": {"s3:if-match": "true"}}),
        ),
        (
            "records",
            "an_extra_statement_replaces_any_record_with_a_version_check",
            appended(
                records,
                {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{RECORDS}*", "Condition": {"Null": {"s3:if-match": "false"}}},
            ),
        ),
        (
            "records",
            "an_extra_statement_replaces_the_decision_without_a_condition",
            appended(records, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{RECORDS}*/decision.json"}),
        ),
        ("records", "ReadLaunchRecords_the_lakehouse", replaced(records, "ReadLaunchRecords", Resource=f"{bucket}/lakehouse/*")),
        ("records", "ReadLaunchRecords_the_whole_bucket", replaced(records, "ReadLaunchRecords", Resource=f"{bucket}/*")),
        (
            "jobs",
            "regression_ssm_DeleteParameters",
            appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "ssm:DeleteParameters", "Resource": f"{ssm}{OTHER}"}),
        ),
        ("jobs", "regression_kms_CreateGrant", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "kms:CreateGrant", "Resource": KMS_KEY})),
        ("jobs", "regression_s3_PutObjectVersionAcl", replaced(jobs, "ReadStagedRunRecords", Action=["s3:GetObject", "s3:PutObjectVersionAcl"])),
        ("jobs", "regression_s3_DeleteObjectTagging", replaced(jobs, "ReadStagedRunRecords", Action=["s3:GetObject", "s3:DeleteObjectTagging"])),
        ("jobs", "regression_s3_PutBucketPolicy", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutBucketPolicy", "Resource": bucket})),
        ("jobs", "regression_s3_PutBucketAcl", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutBucketAcl", "Resource": bucket})),
        (
            "jobs",
            "regression_kms_Decrypt_on_another_key",
            appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "kms:Decrypt", "Resource": KMS_OTHER_KEY}),
        ),
        ("jobs", "regression_kms_Decrypt_on_every_key", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "kms:Decrypt", "Resource": "*"})),
        (
            "jobs",
            "regression_ssm_PutParameter",
            appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "ssm:PutParameter", "Resource": f"{ssm}{OTHER}"}),
        ),
        ("jobs", "regression_NotAction_statement", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "NotAction": "iam:*", "Resource": "*"})),
        ("jobs", "regression_action_wildcard", appended(jobs, {"Sid": "Extra", "Effect": "Allow", "Action": "ssm:Delete*", "Resource": f"{ssm}{OTHER}"})),
        ("requests", "ReadStagedRequests_every_input", replaced(requests, "ReadStagedRequests", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/*")),
        ("requests", "ReadStagedRequests_any_object", replaced(requests, "ReadStagedRequests", Resource=[*request_resource, f"{bucket}/*"])),
        (
            "bronze_record",
            "ReadBronzeRunRecords_every_file_of_a_run",
            replaced(bronze_record, "ReadBronzeRunRecords", Resource=f"{bucket}/lakehouse/bronze_runs/*"),
        ),
        ("bronze_record", "ReadBronzeRunRecords_the_lakehouse", replaced(bronze_record, "ReadBronzeRunRecords", Resource=f"{bucket}/lakehouse/*")),
        (
            "bronze_record",
            "ReadBronzeRunRecords_write_the_record",
            replaced(bronze_record, "ReadBronzeRunRecords", Action=["s3:GetObject", "s3:PutObject"]),
        ),
        (
            "bronze_record",
            "ReadBronzeRunRecords_every_version",
            replaced(bronze_record, "ReadBronzeRunRecords", Action=["s3:GetObject", "s3:GetObjectVersion"]),
        ),
        *planted_code_runs(documents["code_runs"]),
        *planted_managed(documents["lineage"]),
    ]


def planted_code_runs(code_runs: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    """Named widenings of the code run binding policy."""
    bucket = f"arn:aws:s3:::{BUCKET}"
    return [
        ("code_runs", "ReadCodeRunBindings_every_input", replaced(code_runs, "ReadCodeRunBindings", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/*")),
        ("code_runs", "BindCodeRunsOnce_every_input", replaced(code_runs, "BindCodeRunsOnce", Resource=f"{bucket}/lakehouse/run_stage/*/inputs/*")),
        ("code_runs", "BindCodeRunsOnce_without_the_precondition", replaced(code_runs, "BindCodeRunsOnce", Condition={"Null": {"s3:if-none-match": "false"}})),
        (
            "code_runs",
            "ListCodeRunBindings_the_staged_runs",
            replaced(code_runs, "ListCodeRunBindings", Condition={"StringLike": {"s3:prefix": ["lakehouse/run_stage/*"]}}),
        ),
        (
            "code_runs",
            "an_extra_statement_replaces_the_binding",
            appended(
                code_runs, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{bucket}/lakehouse/run_stage/*/inputs/code_run.json"}
            ),
        ),
    ]


def planted_managed(lineage: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    """Named widenings of the managed policy: the list grant on the names of the research records with a wider name, and a wider read."""
    wider = {
        "every_record_under_research": ["research/*"],
        "every_name_that_ends_like_a_record": ["research/*/*_HAI_?.json"],
        "a_star_for_the_run": [name.replace("research_????????/", "*/") for name in RESEARCH_RECORD_NAMES],
        "a_star_for_the_attempt": [name.replace("research_????????_??/", "research_????????*/") for name in RESEARCH_RECORD_NAMES],
        "a_star_for_the_kind": [*RESEARCH_RECORD_NAMES, "research/research_????????/*_HAI_?.json"],
        "the_replay_report_too": [*RESEARCH_RECORD_NAMES, "research/research_????????/replay_HAI_?.json"],
        "a_longer_type": [*RESEARCH_RECORD_NAMES, "research/research_????????/canary_HAI_??.json"],
        "the_folder_of_a_run": [*RESEARCH_RECORD_NAMES, "research/research_????????/"],
    }
    return [
        *(
            ("lineage", f"ListResearchRecordNames_{label}", replaced(lineage, "ListResearchRecordNames", Condition={"StringLike": {"s3:prefix": names}}))
            for label, names in wider.items()
        ),
        (
            "lineage",
            "ReadLayerRunLineageRecords_every_record_of_a_dbt_copy",
            replaced(lineage, "ReadLayerRunLineageRecords", Resource=f"arn:aws:s3:::{BUCKET}/metadata/dbt/*"),
        ),
    ]


def planted_drift(drift_records: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    """Named widenings of the drift record read: the whole bucket, the lakehouse, a write and a sibling prefix."""
    bucket = f"arn:aws:s3:::{BUCKET}"
    return [
        ("drift_records", "ReadDriftRecords_the_whole_bucket", replaced(drift_records, "ReadDriftRecords", Resource=f"{bucket}/*")),
        (
            "drift_records",
            "ReadDriftRecords_the_lakehouse",
            replaced(drift_records, "ReadDriftRecords", Resource=[f"{bucket}/drift/*", f"{bucket}/lakehouse/*"]),
        ),
        ("drift_records", "ReadDriftRecords_a_sibling_prefix", replaced(drift_records, "ReadDriftRecords", Resource=f"{bucket}/drift*")),
        ("drift_records", "ReadDriftRecords_write_a_record", replaced(drift_records, "ReadDriftRecords", Action=["s3:GetObject", "s3:PutObject"])),
        (
            "drift_records",
            "an_extra_statement_lists_the_records",
            appended(drift_records, {"Sid": "Extra", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket}),
        ),
    ]


Conditions = dict[str, dict[str, list[str]]]
STATEMENT_KEYS = {"Sid", "Effect", "Action", "Resource", "Condition"}


class Grant(NamedTuple):
    """One permitted triple: an action, the exact resource patterns it may name and the conditions every statement that grants it must hold."""

    action: str
    resources: tuple[str, ...]
    conditions: Conditions


def allowed_grants(families: list[str]) -> list[Grant]:
    """The complete set of grants of the role for the named families, written here and read from no policy."""
    cluster: Conditions = {"ArnEquals": {"ecs:cluster": [CLUSTER_ARN]}}
    tasks = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/*"
    named = granted(families)
    definitions = tuple(f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{PROJECT}_job_{family}_host_{ENVIRONMENT}:*" for family in named)
    roles = tuple(sorted({role("job_execution"), *(role(family_role(family)) for family in named)}))
    stage = f"arn:aws:s3:::{BUCKET}/lakehouse/run_stage/*/inputs"
    staged = (f"{stage}/code.sha256", *(f"{stage}/{REQUEST_FILES[family]}" for family in named if family in REQUEST_FILES))
    staged += (f"arn:aws:s3:::{BUCKET}/lakehouse/bronze_runs/*/check.json",) if "bronze" in named else ()
    staged += (f"{stage}/code_run.json",)
    staged += (f"{stage}/code.tar.gz", f"arn:aws:s3:::{BUCKET}/lakehouse/layer_runs/*")
    staged += (f"arn:aws:s3:::{BUCKET}/drift/*",) if "drift" in named else ()
    staged += tuple(f"arn:aws:s3:::{BUCKET}/metadata/dbt/{layer}/*/table_inputs.json" for layer in ("silver", "gold", "features"))
    tagged_tasks: Conditions = {"StringEquals": {"aws:ResourceTag/HaiJob": named}}
    return [
        Grant(
            "ecs:RunTask",
            definitions,
            {
                **cluster,
                "StringEquals": {"aws:RequestTag/Project": [PROJECT], "aws:RequestTag/HaiJob": named},
                "ForAllValues:StringEquals": {"aws:TagKeys": ["HaiJob", "Project"]},
            },
        ),
        Grant("ecs:TagResource", (tasks,), {"StringEquals": {"ecs:CreateAction": ["RunTask"]}}),
        Grant("ecs:StopTask", (tasks,), tagged_tasks),
        Grant("ecs:DescribeTasks", (tasks,), tagged_tasks),
        Grant("ecs:ListTasks", ("*",), cluster),
        Grant("ecs:ListContainerInstances", (CLUSTER_ARN,), {}),
        Grant("ecs:DescribeTaskDefinition", ("*",), {"StringEquals": {"aws:RequestedRegion": [REGION]}}),
        Grant("ecs:DescribeContainerInstances", (f"arn:aws:ecs:{REGION}:{ACCOUNT}:container-instance/{CLUSTER}/*",), cluster),
        Grant("iam:PassRole", roles, {"StringEquals": {"iam:PassedToService": [ECS_TASKS]}}),
        Grant("s3:GetObject", (*staged, f"{RECORDS}*"), {}),
        Grant("s3:PutObject", (f"{RECORDS}*",), {"StringEquals": {"s3:if-none-match": ["*"]}}),
        Grant("s3:PutObject", (f"{RECORDS}*/decision.json",), {"Null": {"s3:if-match": ["false"]}}),
        Grant("s3:ListBucket", (f"arn:aws:s3:::{BUCKET}",), {"StringLike": {"s3:prefix": [f"{RECORD_PREFIX}*"]}}),
        Grant("s3:PutObject", (f"{stage}/code_run.json",), {"StringEquals": {"s3:if-none-match": ["*"]}}),
        Grant(
            "s3:ListBucket",
            (f"arn:aws:s3:::{BUCKET}",),
            {"StringLike": {"s3:prefix": ["lakehouse/run_stage/*/inputs/code_run.json", "lakehouse/run_stage/*/inputs/code.sha256"]}},
        ),
        Grant("s3:ListBucket", (f"arn:aws:s3:::{BUCKET}",), {"StringLike": {"s3:prefix": RESEARCH_RECORD_NAMES}}),
        Grant("s3:ListBucketVersions", (f"arn:aws:s3:::{BUCKET}",), {"StringLike": {"s3:prefix": ["lakehouse/*"]}}),
        Grant("autoscaling:DescribeAutoScalingGroups", ("*",), {"StringEquals": {"aws:RequestedRegion": [REGION]}}),
        Grant("logs:GetLogEvents", (f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{LOG_GROUP}:log-stream:*",), {}),
        Grant(
            "ssm:GetParameter",
            tuple(f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{name}" for name in (HOLD, APPLY_LOCK, CURRENT_CODE_RUN)),
            {},
        ),
    ]


def held_conditions(statement: dict[str, Any]) -> dict[tuple[str, str], list[str]]:
    """The conditions a statement holds, by operator and key, with the values sorted."""
    return {(operator, key): sorted(map(str, as_list(value))) for operator, keys in statement.get("Condition", {}).items() for key, value in keys.items()}


def allowlist_problems(documents: Role, families: list[str]) -> list[str]:
    """Every way the policies of a role leave the allowed set: an unknown element, action or resource, a wildcard, a missing condition or a missing grant."""
    grants = allowed_grants(families)
    found: list[str] = []
    granted: set[tuple[int, str]] = set()
    for name, document in documents.items():
        if set(document) != {"Version", "Statement"} or document["Version"] != "2012-10-17":
            found.append(f"{name}: the document holds more than Version 2012-10-17 and Statement")
        for statement in document["Statement"]:
            label = f"{name}/{statement.get('Sid')}"
            unknown = sorted(set(statement) - STATEMENT_KEYS)
            if unknown:
                found.append(f"{label}: holds an element outside Sid, Effect, Action, Resource and Condition ({', '.join(unknown)})")
                continue
            if statement.get("Effect") == "Deny":
                continue
            if statement.get("Effect") != "Allow" or "Action" not in statement or "Resource" not in statement:
                found.append(f"{label}: is not an Allow statement with an Action and a Resource")
                continue
            held = held_conditions(statement)
            for action in as_list(statement["Action"]):
                entries = [grant for grant in grants if grant.action == action]
                if not entries:
                    found.append(f"{label}: the action {action} is not in the allowed set")
                    continue
                for resource in as_list(statement["Resource"]):
                    matching = [grant for grant in entries if resource in grant.resources]
                    held_by = [
                        grants.index(grant)
                        for grant in matching
                        if all(held.get((operator, key)) == sorted(values) for operator, keys in grant.conditions.items() for key, values in keys.items())
                    ]
                    if not matching:
                        found.append(f"{label}: {action} on {resource} is outside the allowed resources")
                    elif not held_by:
                        found.append(f"{label}: {action} on {resource} lacks a required condition")
                    else:
                        granted.update((index, resource) for index in held_by)
    found += [
        f"the allowed grant {grant.action} on {resource} is not given by any statement"
        for index, grant in enumerate(grants)
        for resource in grant.resources
        if (index, resource) not in granted
    ]
    return found


def role_documents(directory: Path, families: list[str]) -> Role:
    """The policies of one role, rendered from a folder of templates. The request policy exists only while bronze is named, the bronze record
    policy only while bronze is named."""
    documents = {
        "jobs": render(directory / JOBS_TEMPLATE.name, families),
        "records": render(directory / RECORDS_TEMPLATE.name, families),
        "code_runs": render(directory / CODE_RUNS_TEMPLATE.name, families),
        "lineage": render(directory / LINEAGE_TEMPLATE.name, families),
    }
    if any(family in REQUEST_FILES for family in families):
        documents["requests"] = render(directory / REQUESTS_TEMPLATE.name, families)
    if "bronze" in families:
        documents["bronze_record"] = render(directory / BRONZE_RECORD_TEMPLATE.name, families)
    if "drift" in families:
        documents["drift_records"] = render(directory / DRIFT_RECORDS_TEMPLATE.name, families)
    return documents


def evaluate_role(documents: Role, rows: list[Case]) -> list[dict[str, Any]]:
    """Decide each request against all policies of the role together."""
    attached = list(documents.values())
    observations = []
    for label, action, resource, expected, context in rows:
        decision = decide(attached, Request(action, resource, context))
        observations.append(
            {"case": label, "expected": expected, "observed": decision.allowed, "passed": decision.allowed == expected, "statements": decision.statements}
        )
    return observations


def size_checks(label: str, documents: Role) -> list[dict[str, Any]]:
    """The aggregate of the inline policies of one role stays under the IAM limit, and each managed policy under the limit of one managed policy, white space
    not counted."""
    sizes = {name: len(re.sub(r"\s", "", json.dumps(document, separators=(",", ":")))) for name, document in documents.items()}
    size = sum(count for name, count in sizes.items() if name not in MANAGED)
    return [
        {
            "case": f"the inline policies of the {label} role fit the IAM aggregate limit",
            "expected": INLINE_LIMIT,
            "observed": size,
            "passed": size <= INLINE_LIMIT,
        },
        *(
            {
                "case": f"the managed policy {name} of the {label} role fits the IAM limit of one managed policy",
                "expected": MANAGED_LIMIT,
                "observed": sizes[name],
                "passed": sizes[name] <= MANAGED_LIMIT,
            }
            for name in MANAGED
        ),
    ]


def preflight_rendering_checks() -> list[dict[str, Any]]:
    """The IAM preflight renders the launch role with the families that Terraform grants for the family default: train and the training families beside it."""
    given = {"AWS_ACCOUNT_ID": ACCOUNT, "AWS_REGION": REGION, "PROJECT_NAME": PROJECT, "ENVIRONMENT": ENVIRONMENT}
    rendered = iam_preflight_policies.airflow_launch_inputs(ROOT / "infra/iam", given, {"AIRFLOW_LAUNCH_RECORD_PREFIX": RECORD_PREFIX})
    found = json.loads(rendered["FAMILIES"])
    wanted = ["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
    return [
        {
            "case": "the IAM preflight renders the families Terraform grants for the family default",
            "expected": wanted,
            "observed": found,
            "passed": found == wanted,
        }
    ]


def allowlist_checks(label: str, documents: Role, families: list[str]) -> list[dict[str, Any]]:
    """The closed check as report rows: one passing row when the role is inside the allowed set, else one failing row per problem."""
    problems = allowlist_problems(documents, families)
    if not problems:
        return [{"case": f"allowlist: the {label} role holds exactly the allowed grants", "expected": True, "observed": True, "passed": True}]
    return [{"case": f"allowlist: {problem}", "expected": True, "observed": False, "passed": False} for problem in problems]


def verify(output: Path, directory: Path = JOBS_TEMPLATE.parent) -> int:
    documents = role_documents(directory, FAMILIES)
    train_only = role_documents(directory, ["train"])
    drift = role_documents(directory, DRIFT_FAMILIES)
    stage_only = role_documents(directory, STAGE_FAMILIES)
    rows = with_empty_context(job_cases() + record_cases() + request_cases() + bronze_record_cases() + code_run_cases() + managed_policy_cases())
    rows += matrix_cases()
    checks = allowlist_checks("six family", documents, FAMILIES) + allowlist_checks("train only", train_only, ["train"])
    checks += allowlist_checks("six family and drift", drift, DRIFT_FAMILIES)
    checks += allowlist_checks("bronze stage and train", stage_only, STAGE_FAMILIES)
    checks += evaluate_role(documents, rows)
    checks += evaluate_role(train_only, train_only_cases())
    checks += evaluate_role(drift, drift_record_cases())
    checks += evaluate_role(stage_only, stage_only_cases())
    checks += size_checks("six family", documents) + size_checks("every family", role_documents(directory, ALL_FAMILIES))
    checks += preflight_rendering_checks()
    defects = []
    drift_widenings = [item for item in widenings(drift) if item[0] == "drift_records"] + planted_drift(drift["drift_records"])
    plans = [(documents, FAMILIES, rows, item) for item in widenings(documents) + planted(documents)]
    plans += [(drift, DRIFT_FAMILIES, drift_record_cases(), item) for item in drift_widenings]
    for base, families, cases, (name, label, changed) in plans:
        if changed == base[name]:
            defects.append({"defect": f"{name}_{label}", "caught": False, "failed_cases": ["the planted change left the policy as it was"]})
            continue
        widened = {**base, name: changed}
        outside = allowlist_problems(widened, families)
        try:
            failures = [item["case"] for item in evaluate_role(widened, cases) if not item["passed"]]
        except UnsupportedPolicyElement as error:
            failures = [f"the evaluator refuses the policy: {error}"]
        defects.append({"defect": f"{name}_{label}", "caught": bool(failures) and bool(outside), "allowlist": outside[:2], "failed_cases": failures[:3]})
    output.mkdir(parents=True, exist_ok=False)
    (output / "report.json").write_text(json.dumps({"checks": checks, "defects": defects}, indent=2) + "\n")
    failed = [item["case"] for item in checks if not item["passed"]] + [
        f"defect not caught by both the allowlist and the cases: {item['defect']}" for item in defects if not item["caught"]
    ]
    sys.stdout.write(f"{len(checks)} cases, {len(defects)} planted defects, {len(failed)} problems\n")
    for line in failed:
        sys.stdout.write(f"FAIL {line}\n")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--policy-directory", type=Path, default=JOBS_TEMPLATE.parent, help="The folder with the launch policy templates to inspect.")
    arguments = parser.parse_args()
    return verify(arguments.output, arguments.policy_directory)


if __name__ == "__main__":
    sys.exit(main())
