"""The bronze load's Glue hook lists only the source prefixes its task role is allowed to list, and a refused S3 listing is not blamed on Glue.

Live finding of Dec 5 2026 (run pipeline_c29bb5c3): the hook failed with "the source collection of a bronze table cannot be listed: AccessDenied from Glue".
The refused call was an S3 ``ListObjectVersions`` for ``raw/california_hcai/hospital_utilization/manifests/``: the evidence listed both read roots, while the
bronze writer's ``source_lists`` grant covers the ``raw/`` prefixes only with ``source_raw_root_enabled`` (then off in
``config/aws/iam_preparation.json``), the switch that also sets ``HAI_READ_RAW_ROOT`` on the task. The fake bucket below refuses a listing like IAM does:
``s3:prefix`` must match one of the granted ``StringLike`` patterns, built the way ``infra/iam/bronze_writer.tf`` builds them."""

from __future__ import annotations

from fnmatch import fnmatchcase
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts.lakehouse import bronze, bronze_source_history, glue_mirror
from scripts.lakehouse import run_glue_mirror_e2e as stand_in
from tests.support import check
from tests.test_bronze_glue_hook_unsourced import HCAI, TABLE, run_hook, table_map


def granted_patterns(raw_root_enabled: bool) -> list[str]:
    """The ``s3:prefix`` patterns of the bronze writer's ``source_lists`` policy: each mapped collection under each enabled root, and the two ingestion record
    folders under ``raw/`` while the raw root is enabled."""
    collections = sorted({str(entry["collection"]) for entry in table_map()["tables"]})
    roots = ["", "raw/"] if raw_root_enabled else [""]
    folders = ["raw/ingestion_units/*", "raw/ingestion_stale/*"] if raw_root_enabled else []
    return [f"{root}{collection}/*" for root in roots for collection in collections] + folders


class IamClient(stand_in.VersionedClient):
    """The versioned stand-in client with the IAM list rule: a listing whose prefix matches no granted pattern is refused with S3's AccessDenied."""

    def __init__(self, patterns: list[str]) -> None:
        super().__init__(stand_in.FakeSources(), stand_in.FakeS3())
        self.patterns = patterns
        self.refused: list[str] = []

    def get_paginator(self, operation: str) -> Any:
        inner = super().get_paginator(operation)
        outer = self

        class Pages:
            def paginate(self, Bucket: str, Prefix: str) -> Any:
                if operation == "list_object_versions" and not any(fnmatchcase(Prefix, pattern) for pattern in outer.patterns):
                    outer.refused.append(Prefix)
                    raise ClientError({"Error": {"Code": "AccessDenied", "Message": "not authorized"}}, "ListObjectVersions")
                return inner.paginate(Bucket=Bucket, Prefix=Prefix)

        return Pages()


def test_the_policy_rule_allows_the_granted_prefix_and_refuses_its_neighbours() -> None:
    patterns = granted_patterns(False)
    collection = "california_hcai/hospital_utilization"
    client = IamClient(patterns)
    client.get_paginator("list_object_versions").paginate(Bucket="b", Prefix=f"{collection}/")
    client.get_paginator("list_object_versions").paginate(Bucket="b", Prefix=f"{collection}/manifests/")
    for neighbour in (f"raw/{collection}/", f"{collection}", "california_hcai/", "raw/ingestion_units/"):
        with pytest.raises(ClientError):
            client.get_paginator("list_object_versions").paginate(Bucket="b", Prefix=neighbour)
    check(len(client.refused) == 4, f"{client.refused}")
    wider = IamClient(granted_patterns(True))
    wider.get_paginator("list_object_versions").paginate(Bucket="b", Prefix=f"raw/{collection}/manifests/")
    wider.get_paginator("list_object_versions").paginate(Bucket="b", Prefix="raw/ingestion_units/")


def test_the_hook_lists_only_the_prefixes_of_the_roots_its_task_holds_and_leaves_the_sourceless_table_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """Failing first: the hook listed ``raw/`` too and its role was refused."""
    monkeypatch.delenv("HAI_READ_RAW_ROOT", raising=False)
    client = IamClient(granted_patterns(False))
    report = run_hook(stand_in.FakeGlue(), bronze.S3Storage.from_client(client), [TABLE])
    check(client.refused == [], f"the role was refused these listings: {client.refused}")
    check(report["status"] == "ok" and report["tables"][TABLE].startswith("left out: "), f"{report['status']}: {report.get('reason')}")


def test_with_the_raw_root_on_the_hook_lists_both_roots_inside_the_grant(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    client = IamClient(granted_patterns(True))
    report = run_hook(stand_in.FakeGlue(), bronze.S3Storage.from_client(client), [TABLE], listed=(HCAI,))
    check(client.refused == [] and report["status"] == "ok", f"{client.refused} {report.get('reason')}")
    check(any(prefix.startswith("raw/") for prefix in client.lists), f"raw was not listed: {client.lists}")


def test_every_unsourced_table_of_the_map_lists_inside_the_grant(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HAI_READ_RAW_ROOT", raising=False)
    names = [str(entry["table"]) for entry in table_map()["tables"]]
    client = IamClient(granted_patterns(False))
    found = bronze_source_history.source_evidence(bronze.S3Storage.from_client(client), "example-bucket", table_map(), names)
    check(client.refused == [] and found == frozenset(), f"{client.refused} {sorted(found)}")


def test_an_s3_refusal_is_named_as_s3_and_a_glue_refusal_as_glue() -> None:
    denied = ClientError({"Error": {"Code": "AccessDenied", "Message": "x"}}, "ListObjectVersions")
    check(glue_mirror.explain(denied, "S3") == "AccessDenied from S3", glue_mirror.explain(denied, "S3"))
    check(glue_mirror.explain(denied) == "AccessDenied from Glue", "the default service changed")
    check(glue_mirror.explain(RuntimeError("down"), "S3") == "RuntimeError: down", "an error without a code")


def test_a_refused_source_listing_reads_from_s3_in_the_failure_the_hook_reports() -> None:
    client = IamClient([])
    report = run_hook(stand_in.FakeGlue(), bronze.S3Storage.from_client(client), [TABLE])
    outcome = report["tables"][TABLE]
    check("the source collection of a bronze table cannot be listed: AccessDenied from S3" in outcome and "from Glue" not in outcome, outcome)
