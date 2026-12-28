"""The omission outcome of the bronze Glue hook names the roots it checked, and a refusal is named after the service that gave it.

The hook leaves a table out on the evidence of the roots the load reads (the bucket root, and ``raw/`` only with ``HAI_READ_RAW_ROOT=true``). A delete-marked
manifest under ``raw/`` is therefore not seen while the raw read is off, and the outcome says so: it never reads as absence across the whole collection. The
by-hand registration runs with the owner's credentials, lists both roots and keeps such a table required. An S3 refusal never reads as a Glue refusal, whatever
its error code.

The service wrapper covers the whole interaction: every page as it is fetched and every body as it is read. A listing still ends at the page that answers the
question, so a later page cannot fail it."""

from __future__ import annotations

import io
from collections.abc import Iterator
from typing import Any

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from botocore.response import StreamingBody

from scripts.lakehouse import bronze, bronze_source_history, glue_mirror
from scripts.lakehouse import run_glue_mirror_e2e as stand_in
from tests.support import check
from tests.test_bronze_glue_hook_unsourced import HCAI, TABLE, by_hand, history_reader, run_hook
from tests.test_bronze_glue_mirror_hook import SIDE_SNAPSHOTS, enabled, reader
from tests.test_bronze_unsourced_required import BUCKET, RUN_A, Bucket, Glue, key_of, record, versioned


@pytest.mark.parametrize("switch", ["", "true"], ids=["raw read off", "raw read on for another collection"])
def test_raw_only_history_is_omitted_by_the_hook_with_the_scoped_wording_and_kept_required_by_hand(monkeypatch: pytest.MonkeyPatch, switch: str) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", switch)
    report = run_hook(stand_in.FakeGlue(), history_reader("raw/", deleted=True), [TABLE], listed=("census/saipe",))
    outcome = report["tables"][TABLE]
    check(report["status"] == "ok" and outcome.startswith("left out: "), f"{report['status']}: {outcome}")
    check("under the read roots: ['']" in outcome, outcome)
    check("raw/ was not checked" in outcome and "not absence across the whole collection" in outcome, outcome)
    _, left_out, kept = by_hand(history_reader("raw/", deleted=True))
    check(left_out == [] and kept == {TABLE: bronze_source_history.HISTORY_REASON}, f"{left_out} {kept}")


def test_with_the_raw_read_on_the_outcome_names_both_roots_and_makes_no_scope_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    outcome = run_hook(stand_in.FakeGlue(), history_reader(), [TABLE], listed=(HCAI,))["tables"][TABLE]
    check(outcome.startswith("left out: ") and "under the read roots: ['', 'raw/']" in outcome and "not checked" not in outcome, outcome)


def test_the_by_hand_registration_names_both_roots_for_a_table_it_leaves_out() -> None:
    check(bronze_source_history.READ_ROOTS == ("", "raw/"), "the by-hand roots changed")
    check(
        "under the read roots: ['', 'raw/']" in glue_mirror.left_out_line("bronze", TABLE, bronze_source_history.READ_ROOTS), "the by-hand line lacks its roots"
    )


class AccessDeniedExceptionS3(stand_in.VersionedClient):
    """A source listing that S3 refuses with the error code that Glue uses."""

    def get_paginator(self, operation: str) -> Any:
        if operation == "list_object_versions":
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "stand-in"}}, "ListObjectVersions")
        return super().get_paginator(operation)


def test_an_s3_refusal_with_the_glue_error_code_is_a_failed_mirror_not_an_unavailable_glue(capsys: pytest.CaptureFixture[str]) -> None:
    storage = bronze.S3Storage.from_client(AccessDeniedExceptionS3(stand_in.FakeSources(), stand_in.FakeS3()))
    report = run_hook(stand_in.FakeGlue(), storage, [TABLE])
    check(report["status"] == "failed", f"{report['status']}: {report.get('reason')}")
    check("AccessDeniedException from S3" in report["reason"] and "from Glue" not in report["reason"], report["reason"])
    check("Glue refused" not in capsys.readouterr().err, "an S3 refusal was reported as a Glue refusal")


def test_a_glue_refusal_is_still_an_unavailable_mirror() -> None:
    report = run_hook(stand_in.FakeGlue(fail={"get_table": "AccessDeniedException"}), history_reader(), [TABLE])
    check(report["status"] == "unavailable" and "AccessDeniedException from Glue" in report["reason"], f"{report['status']}: {report.get('reason')}")


def test_the_by_hand_registration_names_s3_when_the_s3_metadata_listing_is_refused() -> None:
    class Refusing:
        def get_paginator(self, operation: str) -> Any:
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "stand-in"}}, "ListObjectsV2")

    report = glue_mirror.register_from_s3(enabled(), "bronze", ["alpha_data"], Refusing(), stand_in.BUCKET, stand_in.FakeGlue())
    outcome = report["tables"]["alpha_data"]
    check("AccessDeniedException from S3" in outcome and "from Glue" not in outcome, outcome)


def test_a_glue_registration_refusal_is_named_glue_in_the_by_hand_registration() -> None:
    s3 = stand_in.FakeS3()
    glue = stand_in.FakeGlue(fail={"get_table": "AccessDeniedException"})
    report = glue_mirror.register_from_s3(enabled(), "bronze", ["alpha_data"], s3, stand_in.BUCKET, glue)
    check("AccessDeniedException from Glue" in report["tables"]["alpha_data"], report["tables"]["alpha_data"])


METADATA_KEY = f"lakehouse/bronze/{TABLE}/metadata/00001-0f0f0f0f-0f0f-0f0f-0f0f-0f0f0f0f0f0f.metadata.json"


def stalled() -> ReadTimeoutError:
    """A new error for each use: the service tag stays on the instance."""
    return ReadTimeoutError(endpoint_url="https://example.invalid")


class RefusedBody:
    def read(self) -> bytes:
        raise ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "GetObject")


def truncated_body() -> StreamingBody:
    """botocore's own body, one byte short of the nine more it announced."""
    return StreamingBody(io.BytesIO(b"{"), 10)


# A page that says more pages follow and names the next markers of either listing, as S3 does, so the next fetch is the one that fails.
MORE = {"IsTruncated": True, "NextContinuationToken": "page_2", "NextKeyMarker": "next/key", "NextVersionIdMarker": "next_version"}


class Listing:
    """A paginator that fetches as it is iterated, as boto3's does: it gives ``pages`` and the next fetch fails."""

    def __init__(self, pages: list[dict[str, Any]]) -> None:
        self.pages, self.fetched = pages, 0

    def paginate(self, Bucket: str, Prefix: str) -> Iterator[dict[str, Any]]:
        for page in self.pages:
            self.fetched += 1
            yield page
        self.fetched += 1
        raise self.fault()

    def fault(self) -> Exception:
        return stalled()


class RefusedListing(Listing):
    def fault(self) -> Exception:
        return ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "ListObjectsV2")


class Listed:
    def __init__(self, listing: Listing) -> None:
        self.listing = listing

    def get_paginator(self, operation: str) -> Listing:
        return self.listing


def test_a_metadata_file_on_the_first_page_ends_the_listing_before_a_refused_second_page() -> None:
    listing = RefusedListing([{**MORE, "Contents": [{"Key": METADATA_KEY}]}])
    report = run_hook(stand_in.FakeGlue(), history_reader(), [TABLE], s3=Listed(listing), read_loader=reader({**SIDE_SNAPSHOTS, TABLE: 5}))
    check(report["status"] == "ok" and report["tables"][TABLE] == "created", f"{report['status']}: {report.get('reason')}")
    check(listing.fetched == 1, f"{listing.fetched} pages were fetched")


def test_a_metadata_page_that_fails_while_it_is_fetched_is_named_s3() -> None:
    report = run_hook(stand_in.FakeGlue(), history_reader(), [TABLE], s3=Listed(Listing([dict(MORE)])))
    outcome = report["tables"][TABLE]
    check("the bronze table metadata in S3 cannot be listed: ReadTimeoutError from S3" in outcome, outcome)


def test_a_registration_listing_that_fails_on_its_second_page_is_named_s3() -> None:
    report = glue_mirror.register_from_s3(enabled(), "bronze", ["alpha_data"], Listed(Listing([dict(MORE)])), stand_in.BUCKET, stand_in.FakeGlue())
    outcome = report["tables"]["alpha_data"]
    check("ReadTimeoutError from S3" in outcome and "Glue" not in outcome, outcome)


@pytest.mark.parametrize(
    ("body", "named"), [(RefusedBody, "AccessDenied from S3"), (truncated_body, "IncompleteReadError from S3")], ids=["refused", "truncated"]
)
def test_a_metadata_body_that_fails_while_it_is_read_is_named_s3(body: Any, named: str) -> None:
    class FailingBody(stand_in.FakeS3):
        def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            return {"Body": body()}

    s3 = FailingBody(stand_in.s3_with(["alpha_data"], layer="bronze").objects)
    outcome = glue_mirror.register_from_s3(enabled(), "bronze", ["alpha_data"], s3, stand_in.BUCKET, stand_in.FakeGlue())["tables"]["alpha_data"]
    check(named in outcome and "Glue" not in outcome, outcome)


def test_a_glue_call_that_gets_no_answer_is_named_glue() -> None:
    class SilentGlue(stand_in.FakeGlue):
        def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
            raise stalled()

    report = glue_mirror.register_from_s3(enabled(), "bronze", ["alpha_data"], stand_in.FakeS3(), stand_in.BUCKET, SilentGlue())
    check("ReadTimeoutError from Glue" in report["tables"]["alpha_data"], report["tables"]["alpha_data"])


class TruncatedRecord(Bucket):
    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        return {"Body": truncated_body()}


@pytest.mark.parametrize(
    ("records", "named"),
    [
        (TruncatedRecord({key_of(RUN_A): record(RUN_A, ["alpha"], [TABLE])}), "IncompleteReadError from S3"),
        (Listed(Listing([dict(MORE)])), "ReadTimeoutError from S3"),
    ],
    ids=["record body", "record listing"],
)
def test_a_run_record_read_that_fails_part_way_is_named_s3(records: Any, named: str) -> None:
    with pytest.raises(glue_mirror.MirrorError) as refused:
        glue_mirror.bronze_register_tables(records, BUCKET, Glue(), "bronze", history_reader())
    check(f"the bronze run records cannot be read as evidence: {named}" in str(refused.value), str(refused.value))


class TruncatedManifest(stand_in.VersionedClient):
    def get_object(self, Bucket: str, Key: str, VersionId: str | None = None) -> dict[str, Any]:
        return {"Body": truncated_body()}


class StalledHistory(stand_in.VersionedClient):
    def get_paginator(self, operation: str) -> Any:
        return Listing([dict(MORE)])


@pytest.mark.parametrize(
    ("client", "named"),
    [(TruncatedManifest, "IncompleteReadError from S3"), (StalledHistory, "ReadTimeoutError from S3")],
    ids=["manifest body", "version listing"],
)
def test_a_source_history_read_that_fails_part_way_is_named_s3(client: type[stand_in.VersionedClient], named: str) -> None:
    sources = versioned("", manifests=True, payloads=False)[1]
    report = run_hook(stand_in.FakeGlue(), bronze.S3Storage.from_client(client(sources, stand_in.FakeS3())), [TABLE])
    outcome = report["tables"][TABLE]
    check(f"the source collection of a bronze table cannot be listed: {named}" in outcome, outcome)


class MalformedFirstPageRecord:
    """Page one lists a run record whose body is not JSON; fetching page two is refused."""

    def __init__(self) -> None:
        self.listing = RefusedListing([{**MORE, "Contents": [{"Key": key_of(RUN_A)}]}])

    def get_paginator(self, operation: str) -> Listing:
        return self.listing

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        return {"Body": io.BytesIO(b"not a record")}


def test_a_malformed_record_on_the_first_page_is_named_before_a_refused_second_page() -> None:
    records = MalformedFirstPageRecord()
    with pytest.raises(glue_mirror.MirrorError) as refused:
        glue_mirror.bronze_register_tables(records, BUCKET, Glue(), "bronze", history_reader())
    check(key_of(RUN_A) in str(refused.value) and "AccessDenied" not in str(refused.value), str(refused.value))
    check(records.listing.fetched == 1, f"{records.listing.fetched} pages were fetched")
