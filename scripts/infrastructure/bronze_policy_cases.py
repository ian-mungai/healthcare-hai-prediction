"""Evaluate the bronze policy templates with synthetic resources and the project's IAM evaluator.

Some collections have no table left in the bronze table map (``INVENTORY_COLLECTIONS``). The bronze role still lists their versions and reads their capture
manifests, by version and nothing else, because Registry Q4 (owner, Nov 18 2026) requires a maintained searchable inventory of every captured object, which
``scripts.lakehouse.source_objects`` fills as that role.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from string import Template
from types import ModuleType
from typing import Any

from scripts.infrastructure.policy_evaluator import Request, decide, merged_context

ROOT = Path(__file__).resolve().parents[2]
POLICIES = ROOT / "infra/iam/owner_policies"
BUCKET = "arn:aws:s3:::example-data-bucket"
PRODUCTION = ("bronze", "bronze_dictionary", "smoke_check", "duckdb_view_check")
TWINS = ("bronze_e2e", "bronze_dictionary_e2e", "smoke_check_e2e", "duckdb_view_check_e2e")
PAYLOADS = "bronze_objects/sha256"
RECORD_FOLDERS = ("raw/ingestion_units/", "raw/ingestion_stale/")
# The collections whose tables all left the table map. Registry Q4: the source_objects inventory lists them and reads their manifests, and nothing else of them.
INVENTORY_COLLECTIONS = (
    "ahrq/patient_safety_indicators",
    "california_cdph/infection_prevention",
    "cms/chronic_conditions",
    "hrsa/nursing_workforce",
    "illinois/hospital_report_card",
    "iroquois_healthcare/workforce",
    "maryland/nurse_support",
    "massachusetts_chia/healthcare_workforce",
    "mississippi_hospitals/workforce",
    "new_york_health/hospital_infections",
    "nsi/retention_and_staffing",
    "patientcarelink/nursing_workforce",
    "texas_dshs/hospital_nurse_staffing",
    "vermont_health/hospital_reports",
)
# Under raw/ the bronze role reads the files of these collections only; of every other mapped collection it reads the manifests.
RAW_READ_COLLECTIONS = tuple(json.loads((ROOT / "config/lakehouse/raw_read_collections.json").read_text()))
KEY_PARAMETER = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"
PROJECT = "healthcare_hai_prediction"
PROJECT_TAG = {"aws:RequestTag/Project": (PROJECT,), "aws:TagKeys": ("Project",)}
ALERTS_TOPIC = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
LARGEST_BUCKET = "a" * 63  # the longest valid bucket name
INLINE_QUOTA = 10240  # all inline policies of one role together, whitespace excluded
MANAGED_QUOTA = 6144  # each managed policy, whitespace excluded


MARGIN = 0.9  # each bound keeps a tenth of its quota free
TEST_NAMESPACES = ("silver_e2e", "gold_e2e", "features_e2e", *TWINS)


def other_version(suffix: str) -> str:
    """The key parameter ARN with another version suffix, for requests that must be refused."""
    return KEY_PARAMETER.removesuffix("v1") + suffix


def load(name: str, values: dict[str, str], defect: tuple[str, str, str] | None = None) -> dict[str, Any]:
    """Render one owner policy template. A planted defect replaces text in its template first."""
    text = (POLICIES / f"{name}.json").read_text()
    if defect is not None and defect[0] == name:
        if defect[1] not in text:
            raise ValueError(f"storage defect has no source match in {name}")
        text = text.replace(defect[1], defect[2])
    return dict(json.loads(Template(text).substitute(values)))


def source_arn(bucket: str, root: str, collection: str) -> str:
    """The object ARN pattern that Terraform grants for one mapped collection under one root."""
    return f"{bucket}/{root}{collection}/{'*' if root == '' or collection in RAW_READ_COLLECTIONS else 'manifests/*'}"


def render(
    names: tuple[str, ...],
    collections: tuple[str, ...],
    *,
    bucket: str = BUCKET,
    raw: bool = False,
    defect: tuple[str, str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Render every policy of the bronze role from its exact template: the inline table policy and the managed source and key policies."""
    roots = ("", "raw/") if raw else ("",)
    table = {
        "BUCKET_ARN": bucket,
        "TABLE_OBJECT_ARNS": json.dumps([f"{bucket}/lakehouse/{name}/*" for name in names]),
        "TABLE_LIST_PREFIXES": json.dumps([f"lakehouse/{name}/*" for name in names]),
    }
    documents = {
        "inline": load("bronze_writer_storage", table, defect),
        "source_lists": load(
            "bronze_writer_source_lists",
            {
                "BUCKET_ARN": bucket,
                "SOURCE_LIST_PREFIXES": json.dumps(
                    [
                        *(f"{root}{collection}/*" for root in roots for collection in (*collections, *INVENTORY_COLLECTIONS)),
                        *(f"{root}{PAYLOADS}/*" for root in roots),
                        *(f"{folder}*" for folder in RECORD_FOLDERS if raw),
                    ]
                ),
            },
            defect,
        ),
        "key": load("bronze_writer_pseudonym_key", {"PSEUDONYM_KEY_ARN": KEY_PARAMETER, "PROJECT_NAME": PROJECT}, defect),
    }
    documents["run_record_writes"] = load(
        "bronze_writer_run_record_writes",
        {
            "BRONZE_RUN_RECORD_ARNS": json.dumps(
                [
                    f"{bucket}/lakehouse/bronze_runs/*/check.json",
                    f"{bucket}/lakehouse/bronze_runs/*/carried_over.json",
                    f"{bucket}/lakehouse/bronze_runs/*/carried_over_notice.json",
                    f"{bucket}/lakehouse/bronze_runs/*/mirror_*.json",
                    f"{bucket}/lakehouse/run_stage/bronze_*/inputs/bronze_request.json",
                    f"{bucket}/lakehouse/run_stage/bronze_*/inputs/bronze_inventory.json",
                    f"{bucket}/lakehouse/run_stage/bronze_*/inputs/bronze_stage_report.json",
                ]
            ),
            "BRONZE_RUN_RECORD_READ_ARNS": json.dumps(
                [
                    f"{bucket}/lakehouse/bronze_runs/*/carried_over.json",
                    f"{bucket}/lakehouse/bronze_runs/*/carried_over_notice.json",
                    f"{bucket}/lakehouse/bronze_runs/*/mirror_*.json",
                ]
            ),
        },
        defect,
    )
    documents["owner_notice"] = load("owner_notice", {"ALERTS_TOPIC_ARN": ALERTS_TOPIC}, defect)
    if raw:
        documents["run_records_read"] = load(
            "bronze_writer_run_records",
            {
                "BUCKET_ARN": bucket,
                "RUN_RECORD_ARNS": json.dumps([f"{bucket}/raw/ingestion_runs/*/run.json"]),
                "RUN_RECORD_LIST_PREFIXES": json.dumps(["raw/ingestion_runs/*"]),
            },
            defect,
        )
    for root in roots:
        arns = [*(source_arn(bucket, root, collection) for collection in collections), f"{bucket}/{root}{PAYLOADS}/*"]
        arns += [f"{bucket}/{root}{collection}/manifests/*" for collection in INVENTORY_COLLECTIONS]
        arns += [f"{bucket}/{folder}*" for folder in RECORD_FOLDERS if root]
        documents[f"source_objects_{'raw' if root else 'root'}"] = load("bronze_writer_source_objects", {"SOURCE_OBJECT_ARNS": json.dumps(arns)}, defect)
    return documents


def evaluate(documents: dict[str, dict[str, Any]], names: tuple[str, ...], collections: tuple[str, ...], *, raw: bool = False) -> list[str]:
    """Check independently listed allowed and forbidden storage requests. The raw root is readable only when its switch is on."""
    failures = []

    def check(
        action: str,
        resource: str,
        allowed: bool,
        *,
        prefix: str | None = None,
        once: str | None = None,
        overwrite: str | None = None,
        tags: Mapping[str, tuple[str, ...]] | None = None,
    ) -> None:
        context: dict[str, tuple[str, ...]] = {} if prefix is None else {"s3:prefix": (prefix,)}
        if once is not None:
            context["s3:if-none-match"] = (once,)
        if overwrite is not None:
            context["ssm:Overwrite"] = (overwrite,)
        if decide(list(documents.values()), Request(action, resource, merged_context(context, tags or {}))).allowed != allowed:
            failures.append(f"{action} {'allowed' if allowed else 'denied'} at {resource.removeprefix(BUCKET)}")

    for name in names:
        for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"):
            check(action, f"{BUCKET}/lakehouse/{name}/table/data.parquet", True)
        check("s3:GetObjectVersion", f"{BUCKET}/lakehouse/{name}/table/data.parquet", False)
        check("s3:ListBucket", BUCKET, True, prefix=f"lakehouse/{name}/")
        check("s3:ListBucket", BUCKET, True, prefix=f"lakehouse/{name}/table/")
    others = set((*PRODUCTION, *TWINS, "silver", "gold", "features", "catalog_journal", "run_stage", "bronze_dictionary_extra")) - set(names)
    for name in others:
        for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"):
            check(action, f"{BUCKET}/lakehouse/{name}/object", False)
        check("s3:ListBucket", BUCKET, False, prefix=f"lakehouse/{name}/")
    for collection in collections:
        for key in (f"{collection}/objects/source.csv", f"{collection}/manifests/capture/manifest.json"):
            check("s3:GetObjectVersion", f"{BUCKET}/{key}", True)
            for action in ("s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:GetObject"):
                check(action, f"{BUCKET}/{key}", False)
        check("s3:ListBucketVersions", BUCKET, True, prefix=f"{collection}/manifests/")
    payload = f"{BUCKET}/{PAYLOADS}/" + "ab" * 32
    check("s3:GetObjectVersion", payload, True)
    raw_payload = f"{BUCKET}/raw/{PAYLOADS}/" + "ab" * 32
    check("s3:GetObjectVersion", raw_payload, raw)
    for action in ("s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:GetObject"):
        check(action, raw_payload, False)
    for collection in collections:
        check("s3:GetObjectVersion", f"{BUCKET}/raw/{collection}/objects/source.csv", raw and collection in RAW_READ_COLLECTIONS)
        check("s3:GetObjectVersion", f"{BUCKET}/raw/{collection}/manifests/capture/manifest.json", raw)
        check("s3:ListBucketVersions", BUCKET, raw, prefix=f"raw/{collection}/manifests/")
        for action in ("s3:PutObject", "s3:DeleteObject", "s3:GetObject"):
            check(action, f"{BUCKET}/raw/{collection}/objects/source.csv", False)
    for action in ("s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:GetObject"):
        check(action, payload, False)
    for folder in ("ingestion_units", "ingestion_stale"):
        record = f"{BUCKET}/raw/{folder}/" + "ab" * 32 + "/" + "cd" * 32 + ".json"
        check("s3:GetObjectVersion", record, raw)
        check("s3:GetObjectVersion", record.removesuffix(".json") + ".bronze_ab12cd34.json", raw)
        check("s3:ListBucketVersions", BUCKET, raw, prefix=f"raw/{folder}/")
        check("s3:GetObjectVersion", f"{BUCKET}/{folder}/" + "ab" * 32 + "/" + "cd" * 32 + ".json", False)
        check("s3:ListBucketVersions", BUCKET, False, prefix=f"{folder}/")
        for action in ("s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:GetObject"):
            check(action, record, False)
    test_record = f"{BUCKET}/ingestion_test/ingestion_aaaaaaaa/ingestion_units/" + "ab" * 32 + "/" + "cd" * 32 + ".json"
    check("s3:GetObjectVersion", test_record, False)
    check("s3:ListBucketVersions", BUCKET, False, prefix="ingestion_test/ingestion_aaaaaaaa/ingestion_units/")
    check("s3:GetObjectVersion", test_record.replace(f"{BUCKET}/", f"{BUCKET}/raw/"), False)
    check("s3:ListBucketVersions", BUCKET, False, prefix="raw/ingestion_test/ingestion_aaaaaaaa/")
    check("s3:GetObjectVersion", f"{BUCKET}/bronze_objects/other/" + "ab" * 32, False)
    check("s3:ListBucketVersions", BUCKET, True, prefix=f"{PAYLOADS}/")
    check("s3:ListBucketVersions", BUCKET, raw, prefix=f"raw/{PAYLOADS}/")
    check("s3:ListBucketVersions", BUCKET, False, prefix="bronze_objects/other/")
    for collection in INVENTORY_COLLECTIONS:
        for root, readable in (("", True), ("raw/", raw)):
            check("s3:ListBucketVersions", BUCKET, readable, prefix=f"{root}{collection}/")
            manifest = f"{BUCKET}/{root}{collection}/manifests/capture/manifest.json"
            check("s3:GetObjectVersion", manifest, readable)
            check("s3:GetObjectVersion", f"{BUCKET}/{root}{collection}/datasets/report.pdf", False)
            for action in ("s3:PutObject", "s3:DeleteObject", "s3:GetObject"):
                check(action, manifest, False)
    check("s3:GetObjectVersion", f"{BUCKET}/example/not_mapped/source.csv", False)
    check("s3:ListBucketVersions", BUCKET, False, prefix="example/not_mapped/")
    check("s3:ListBucket", BUCKET, False, prefix="")
    check("s3:GetBucketLocation", BUCKET, False)
    # A record or a staged input is created once: the write is allowed only with the header if-none-match "*". A missing header and any other value are
    # refused, so the role cannot replace what a run wrote. Each denial of another key carries the right header, so the key and not the header refuses it.
    runs = f"{BUCKET}/lakehouse/bronze_runs/bronze_ab12cd34"
    stage = f"{BUCKET}/lakehouse/run_stage"
    attempt = "mirror_001.json"
    written = [f"{runs}/{record}" for record in ("check.json", "carried_over.json", "carried_over_notice.json", attempt)]
    written += [
        f"{stage}/{run}/inputs/{staged}"
        for run in ("bronze_ab12cd34", "bronze_ab12cd34_2")
        for staged in ("bronze_request.json", "bronze_inventory.json", "bronze_stage_report.json")
    ]
    for key in written:
        check("s3:PutObject", key, True, once="*")
        check("s3:PutObject", key, False)
        for wrong in ('"9b2cf535f27731c974343645a3985328"', "", "*/*", "etag"):
            check("s3:PutObject", key, False, once=wrong)
        for action in ("s3:DeleteObject", "s3:GetObjectVersion", "s3:AbortMultipartUpload"):
            check(action, key, False)
            check(action, key, False, once="*")
    for key in written[:4]:
        check("s3:GetObject", key, key.endswith(("carried_over.json", "carried_over_notice.json")) or "/mirror_" in key)
    for key in written[4:]:
        check("s3:GetObject", key, False)  # the stage read of every job role grants this read; the bronze role's own policies add none
    for other in (
        "lakehouse/bronze_runs/bronze_ab12cd34/other.json",
        "lakehouse/bronze_runs/bronze_ab12cd34/mirror.json",
        "lakehouse/bronze_runs/bronze_ab12cd34/mirror/001.json",
        "lakehouse/bronze_runs/mirror_001.json",
        "lakehouse/run_stage/bronze_ab12cd34/inputs/mirror_001.json",
        "lakehouse/bronze_runs/check.json",
        "lakehouse/bronze_run/bronze_ab12cd34/check.json",
        "bronze_runs/bronze_ab12cd34/check.json",
        "lakehouse/run_stage/silver_ab12cd34/inputs/bronze_request.json",
        "lakehouse/run_stage/silver_ab12cd34/inputs/bronze_inventory.json",
        "lakehouse/run_stage/silver_ab12cd34/inputs/bronze_stage_report.json",
        "lakehouse/run_stage/bronze_ab12cd34/inputs/code.tar.gz",
        "lakehouse/run_stage/bronze_ab12cd34/inputs/code.sha256",
        "lakehouse/run_stage/bronze_ab12cd34/inputs/code_run.json",
        "lakehouse/run_stage/bronze_ab12cd34/inputs/publisher_request.json",
        "lakehouse/run_stage/bronze_ab12cd34/tries/bronze_request.json",
        "lakehouse/run_stage/bronze_ab12cd34/grants/bronze_request.json",
        "run_stage/bronze_ab12cd34/inputs/bronze_request.json",
    ):
        check("s3:PutObject", f"{BUCKET}/{other}", False, once="*")
        check("s3:GetObject", f"{BUCKET}/{other}", False)
    run_record = f"{BUCKET}/raw/ingestion_runs/ingestion_ab12cd34/run.json"
    check("s3:GetObjectVersion", run_record, raw)
    check("s3:GetObjectVersion", f"{BUCKET}/raw/ingestion_runs/ingestion_retry_ab12cd34_2/run.json", raw)
    check("s3:ListBucketVersions", BUCKET, raw, prefix="raw/ingestion_runs/ingestion_ab12cd34/run.json")
    for denied in ("bootstrap.json", "state/unit.json", "plan_rebuild/report.json"):
        check("s3:GetObjectVersion", f"{BUCKET}/raw/ingestion_runs/ingestion_ab12cd34/{denied}", False)
    check("s3:GetObjectVersion", f"{BUCKET}/ingestion_runs/ingestion_ab12cd34/run.json", False)
    check("s3:ListBucketVersions", BUCKET, False, prefix="ingestion_runs/ingestion_ab12cd34/run.json")
    check("s3:GetObjectVersion", f"{BUCKET}/raw/ingestion_test/ingestion_ab12cd34/ingestion_runs/ingestion_ab12cd34/run.json", False)
    for action in ("s3:PutObject", "s3:DeleteObject", "s3:GetObject"):
        check(action, run_record, False)
    check("sns:Publish", ALERTS_TOPIC, True)
    check("sns:Publish", ALERTS_TOPIC.replace("alerts", "other"), False)
    for action in ("sns:Subscribe", "sns:SetTopicAttributes", "sns:DeleteTopic"):
        check(action, ALERTS_TOPIC, False)
    check("ssm:GetParameters", KEY_PARAMETER, True)
    # The key version is created once by this role: a create is allowed, any overwrite is denied, and nothing else reaches the key.
    check("ssm:PutParameter", KEY_PARAMETER, False)  # the create must say Overwrite=false; the bronze job always does
    check("ssm:PutParameter", KEY_PARAMETER, True, overwrite="false")
    for value in ("true", "True", "TRUE", "maybe"):
        check("ssm:PutParameter", KEY_PARAMETER, False, overwrite=value)
    for action in (
        "ssm:GetParameter",
        "ssm:GetParametersByPath",
        "ssm:GetParameterHistory",
        "ssm:DeleteParameter",
        "ssm:DeleteParameters",
        "ssm:AddTagsToResource",
        "ssm:LabelParameterVersion",
    ):
        check(action, KEY_PARAMETER, False)
    # The create carries the Project tag and nothing else; no other tag, value or version is tagged.
    check("ssm:AddTagsToResource", KEY_PARAMETER, True, tags=PROJECT_TAG)
    check("ssm:AddTagsToResource", KEY_PARAMETER, False, tags={"aws:RequestTag/Owner": ("x",), "aws:TagKeys": ("Owner",)})
    check("ssm:AddTagsToResource", KEY_PARAMETER, False, tags={**PROJECT_TAG, "aws:RequestTag/Owner": ("x",), "aws:TagKeys": ("Project", "Owner")})
    check("ssm:AddTagsToResource", KEY_PARAMETER, False, tags={"aws:RequestTag/Project": ("other",), "aws:TagKeys": ("Project",)})
    check("ssm:AddTagsToResource", KEY_PARAMETER, False)
    check("ssm:AddTagsToResource", other_version("v2"), False, tags=PROJECT_TAG)
    check("ssm:RemoveTagsFromResource", KEY_PARAMETER, False, tags=PROJECT_TAG)
    check("ssm:GetParameters", other_version("v2"), False)
    check("ssm:PutParameter", other_version("v2"), False, overwrite="false")
    check("ssm:PutParameter", KEY_PARAMETER.replace("pseudonym_key_v1", "mlflow_admin_password"), False, overwrite="false")
    check("ssm:GetParameters", KEY_PARAMETER.replace("pseudonym_key_v1", "mlflow_admin_password"), False)
    return sorted(failures)


def storage_policy_scope(subject: ModuleType, journal: ModuleType, out: Path) -> dict[str, Any]:
    """Check both identities against the real policy template without reading deployment values."""
    from scripts.lakehouse.bronze_writer_cases import require

    table_map = json.loads((ROOT / "config/lakehouse/bronze_tables.json").read_text())
    collections = tuple(sorted({entry["collection"] for entry in table_map["tables"]}))
    production = render(PRODUCTION, collections)
    qualification = render(TWINS, ("cms/hospitals",))
    failures = evaluate(production, PRODUCTION, collections) + evaluate(qualification, TWINS, ("cms/hospitals",))
    failures += evaluate(render(PRODUCTION, collections, raw=True), PRODUCTION, collections, raw=True)
    require(not failures, "storage policy scope differs: " + ", ".join(failures[:3]))
    largest = render(PRODUCTION, collections, bucket=f"arn:aws:s3:::{LARGEST_BUCKET}", raw=True)
    stage = Template((POLICIES / "job_stage_read.json").read_text()).substitute(DATA_BUCKET_NAME=LARGEST_BUCKET, TASK_USER_ID="${aws:userid}")
    inline = len(json.dumps(largest["inline"], separators=(",", ":"))) + len(json.dumps(json.loads(stage), separators=(",", ":")))
    require(
        inline <= int(INLINE_QUOTA * MARGIN), f"bronze inline policies together are {inline} characters at the longest bucket name, over the role quota margin"
    )
    for name, document in largest.items():
        if name != "inline":
            size = len(json.dumps(document, separators=(",", ":")))
            require(
                size <= int(MANAGED_QUOTA * MARGIN),
                f"managed bronze policy {name} is {size} characters at the longest bucket name, over the managed quota margin",
            )
    account = "1" * 12
    parameter_prefix = f"arn:aws:ssm:us-west-2:{account}:parameter/healthcare_hai_prediction/"
    pair = [parameter_prefix + "aws_polaris_bronze_client_id", parameter_prefix + "aws_polaris_bronze_client_secret"]
    execution = json.loads(Template((POLICIES / "bronze_execution.json").read_text()).substitute(BRONZE_PARAMETER_ARNS=json.dumps(pair)))
    role = f"arn:aws:iam::{account}:role/example_project_job_write_bronze_task_dev"
    project = json.loads(Template((POLICIES / "bronze_project_delta.json").read_text()).substitute(BRONZE_TASK_ROLE_ARN=json.dumps(role)))
    for parameter in pair:
        require(decide([execution], Request("ssm:GetParameters", parameter)).allowed, "ECS execution role cannot inject the bronze pair")
        require(not decide([project], Request("ssm:GetParameters", parameter)).allowed, "project delta grants a writer-pair read")
    for name in ("polaris_root_secret", "aws_polaris_reader_client_id", "aws_polaris_e2e_client_secret"):
        require(not decide([execution], Request("ssm:GetParameters", parameter_prefix + name)).allowed, "bronze execution delta reads another catalog identity")
    require(
        decide([project], Request("iam:PassRole", role, {"iam:PassedToService": ("ecs-tasks.amazonaws.com",)})).allowed,
        "project delta cannot pass the bronze role to ECS",
    )
    require(
        not decide([project], Request("iam:PassRole", role, {"iam:PassedToService": ("ec2.amazonaws.com",)})).allowed,
        "project delta can pass the bronze role outside ECS",
    )
    out.mkdir(parents=True, exist_ok=False)
    for label, documents in (("production", production), ("qualification", qualification)):
        for name, document in documents.items():
            (out / f"{label}_{name}_policy.json").write_text(json.dumps(document, indent=2) + "\n")
    return {"production_prefixes": list(PRODUCTION), "qualification_prefixes": list(TWINS), "source_collections": list(collections), "evaluator": "offline IAM"}


STORAGE_DEFECTS = (
    ("source_write_allowed", ("bronze_writer_source_objects", '"s3:GetObjectVersion"', '"s3:GetObjectVersion", "s3:PutObject"')),
    ("all_lakehouse_paths_writable", ("bronze_writer_storage", "${TABLE_OBJECT_ARNS}", json.dumps([f"{BUCKET}/lakehouse/*"]))),
    (
        "dictionary_storage_missing",
        (
            "bronze_writer_storage",
            "${TABLE_OBJECT_ARNS}",
            json.dumps([f"{BUCKET}/lakehouse/bronze/*", f"{BUCKET}/lakehouse/smoke_check/*", f"{BUCKET}/lakehouse/duckdb_view_check/*"]),
        ),
    ),
    ("run_record_write_widened", ("bronze_writer_run_record_writes", "${BRONZE_RUN_RECORD_ARNS}", json.dumps([f"{BUCKET}/lakehouse/bronze_runs/*"]))),
    (
        "stage_write_widened",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_ARNS}",
            json.dumps(
                [f"{BUCKET}/lakehouse/bronze_runs/*/check.json", f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json", f"{BUCKET}/lakehouse/run_stage/*"]
            ),
        ),
    ),
    (
        "stage_request_not_writable",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_ARNS}",
            json.dumps([f"{BUCKET}/lakehouse/bronze_runs/*/check.json", f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json"]),
        ),
    ),
    (
        "mirror_attempt_not_writable",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_ARNS}",
            json.dumps(
                [
                    f"{BUCKET}/lakehouse/bronze_runs/*/check.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over_notice.json",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_request.json",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_inventory.json",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_stage_report.json",
                ]
            ),
        ),
    ),
    (
        "mirror_attempt_write_widened",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_ARNS}",
            json.dumps(
                [
                    f"{BUCKET}/lakehouse/bronze_runs/*/check.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over_notice.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/mirror*",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_request.json",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_inventory.json",
                    f"{BUCKET}/lakehouse/run_stage/bronze_*/inputs/bronze_stage_report.json",
                ]
            ),
        ),
    ),
    (
        "mirror_attempt_not_readable",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_READ_ARNS}",
            json.dumps([f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json", f"{BUCKET}/lakehouse/bronze_runs/*/carried_over_notice.json"]),
        ),
    ),
    (
        "mirror_attempt_read_widened",
        (
            "bronze_writer_run_record_writes",
            "${BRONZE_RUN_RECORD_READ_ARNS}",
            json.dumps(
                [
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/carried_over_notice.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/mirror_*.json",
                    f"{BUCKET}/lakehouse/bronze_runs/*/check.json",
                ]
            ),
        ),
    ),
    (
        "record_write_unconditional",
        ("bronze_writer_run_record_writes", ',\n      "Condition": {"StringEquals": {"s3:if-none-match": "*"}}', ""),
    ),
    (
        "record_write_any_header",
        ("bronze_writer_run_record_writes", '"StringEquals": {"s3:if-none-match": "*"}', '"StringLike": {"s3:if-none-match": "*"}'),
    ),
    (
        "record_write_only_without_header",
        ("bronze_writer_run_record_writes", '"StringEquals": {"s3:if-none-match": "*"}', '"Null": {"s3:if-none-match": "true"}'),
    ),
    (
        "record_read_widened",
        ("bronze_writer_run_record_writes", "${BRONZE_RUN_RECORD_READ_ARNS}", json.dumps([f"{BUCKET}/lakehouse/bronze_runs/*"])),
    ),
    ("run_record_delete_allowed", ("bronze_writer_run_record_writes", '"s3:PutObject"', '"s3:PutObject", "s3:DeleteObject"')),
    ("run_record_read_widened", ("bronze_writer_run_records", "${RUN_RECORD_ARNS}", json.dumps([f"{BUCKET}/raw/ingestion_runs/*"]))),
    ("run_record_current_read_allowed", ("bronze_writer_run_records", '"s3:GetObjectVersion"', '"s3:GetObjectVersion", "s3:GetObject"')),
    ("notice_topic_wildcard", ("owner_notice", "${ALERTS_TOPIC_ARN}", ALERTS_TOPIC.replace("alerts_dev", "*"))),
    ("notice_subscribe_allowed", ("owner_notice", '"sns:Publish"', '["sns:Publish", "sns:Subscribe"]')),
    ("key_delete_allowed", ("bronze_writer_pseudonym_key", '"ssm:GetParameters"', '"ssm:GetParameters", "ssm:DeleteParameter"')),
    (
        "key_tag_condition_removed",
        ("bronze_writer_pseudonym_key", '"ForAllValues:StringEquals": {"aws:TagKeys": ["Project"]}', '"StringLike": {"aws:RequestTag/Owner": "*"}'),
    ),
    ("key_tag_value_open", ("bronze_writer_pseudonym_key", '"aws:RequestTag/Project": "${PROJECT_NAME}"', '"aws:RequestTag/Project": "*"')),
    (
        "key_create_condition_open",
        ("bronze_writer_pseudonym_key", '"Condition": {"StringEquals": {"ssm:Overwrite": "false"}}', '"Condition": {"StringLike": {"ssm:Overwrite": "*"}}'),
    ),
    ("key_overwrite_deny_inverted", ("bronze_writer_pseudonym_key", '"ssm:Overwrite": "true"', '"ssm:Overwrite": "false"')),
    ("key_overwrite_deny_is_allow", ("bronze_writer_pseudonym_key", '"Effect": "Deny"', '"Effect": "Allow"')),
    ("key_single_read_allowed", ("bronze_writer_pseudonym_key", '"ssm:GetParameters"', '"ssm:GetParameters", "ssm:GetParameter"')),
    ("key_version_wildcard", ("bronze_writer_pseudonym_key", "${PSEUDONYM_KEY_ARN}", KEY_PARAMETER.replace("pseudonym_key_v1", "pseudonym_key_*"))),
)


def planted_storage_defects(out: Path) -> list[dict[str, Any]]:
    """Require independent storage-scope assertions to catch widened or missing policy grants."""
    results = []
    for name, defect in STORAGE_DEFECTS:
        documents = render(PRODUCTION, ("cms/hospitals",), raw=True, defect=defect)
        failures = evaluate(documents, PRODUCTION, ("cms/hospitals",), raw=True)
        folder = out / name
        folder.mkdir(parents=True, exist_ok=False)
        for label, document in documents.items():
            (folder / f"{label}_policy.json").write_text(json.dumps(document, indent=2) + "\n")
        results.append({"defect": name, "status": "caught" if failures else "survived", "caught_by": failures})
    return results
