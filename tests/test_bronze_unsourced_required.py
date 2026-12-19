"""A declared bronze table that no run loaded is not required by the steps that read "every mapped table", on evidence a forged record cannot fake.

Live finding of Nov 18 2026: the bronze load leaves ``hcai_util_workbook_sheet_rows`` out until its workbooks arrive, so no Iceberg table exists for it.
``register_aws_catalog.required_tables`` and ``glue_mirror register --layer bronze`` listed every table of ``config/lakehouse/bronze_tables.json`` and would
refuse for the absent table.

Review round 2 (Codex, High): a record the reader accepted was not bound to anything. The rule is now:

- a record is a complete bronze run record (the shape ``raw_lineage.loaded_objects`` checks) whose run ID is the one in its key and whose skipped reasons are
  the stage's reason; a key that is not a run's record key is not evidence, and any other defect refuses the read (nothing is guessed);
- a table is unsourced when some record skips it and no record loaded it, whatever the order of the records, the write times or the argument order;
- a table that has Iceberg metadata in S3, a registration in Glue or a table in the source catalog is never left out, whatever a record says.

Review round 3 (Codex, two Mediums): a complete record alone still authorized an omission, and an existing Glue entry without S3 metadata was left out.
The routes now reconcile every candidate omission themselves: the table map's own source collection and selectors (both read roots, excluded observation
history included) must show no source object, and Glue must answer table-not-found; a listing or Glue call that fails fails the layer.

Failure modes: a body with missing fields; a record under a wrong key or whose body names another run; a skipped reason that is not the stage's; a table that
a record skipped and another loaded, in either write order; a record that skips a table whose metadata exists; a silver reader of a skipped table; records
that cannot be read (the layer fails).
"""

from __future__ import annotations

import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from botocore.exceptions import ClientError

from scripts.lakehouse import bronze_unsourced, glue_mirror, register_aws_catalog
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
BUCKET = "example-bucket"
TABLE = "hcai_util_workbook_sheet_rows"
RUN_A, RUN_B = "bronze_00000001", "bronze_ffffffff"


def record(run: str, loaded: list[str], skipped: list[str], **changes: Any) -> bytes:
    """A complete run record as the check phase writes it (``bronze_run.run_record``)."""
    body: dict[str, Any] = {
        "schema_version": 1,
        "run_id": run,
        "target": "real",
        "namespaces": ["bronze", "bronze_dictionary"],
        "tables": loaded,
        "report_sha256": "a" * 64,
        "metadata_generation": "7",
        "snapshots": {name: 100 + number for number, name in enumerate(loaded)},
        "objects": [{"table": name, "bucket": BUCKET, "key": f"raw/{name}/1.csv", "version_id": "v1", "sha256": "b" * 64, "byte_count": 1} for name in loaded],
        "skipped_tables": [{"table": name, "reason": "no source object"} for name in skipped],
    }
    return json.dumps(body | changes).encode()


def key_of(run: str) -> str:
    return f"lakehouse/bronze_runs/{run}/check.json"


def test_a_complete_record_names_the_tables_it_loaded_and_the_tables_it_skipped() -> None:
    loaded, skipped = bronze_unsourced.record_tables(record(RUN_A, ["a", "b"], ["c"]), key_of(RUN_A), RUN_A)
    check(loaded == {"a", "b"} and skipped == {"c"}, f"{loaded} {skipped}")
    older = json.loads(record(RUN_A, ["a"], []))
    del older["skipped_tables"]
    check(bronze_unsourced.record_tables(json.dumps(older).encode(), key_of(RUN_A), RUN_A) == ({"a"}, frozenset()), "an older record skipped something")


FORGED = json.dumps({"schema_version": 1, "target": "real", "tables": [], "skipped_tables": [{"table": TABLE, "reason": None}]}).encode()


@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b"[]",
        FORGED,
        record(RUN_A, ["a"], [], schema_version=2),
        record(RUN_A, ["a"], [], target="qualify"),
        record(RUN_A, ["a"], [], namespaces=["x"]),
        record(RUN_A, ["a"], ["a"]),
        record(RUN_A, ["a"], ["c", "c"]),
        record(RUN_A, ["a"], [], skipped_tables="c"),
        record(RUN_A, ["a"], [], skipped_tables=[{"table": "c"}]),
        record(RUN_A, ["a"], [], skipped_tables=[{"table": "c", "reason": None}]),
        record(RUN_A, ["a"], [], skipped_tables=[{"table": "c", "reason": "because"}]),
        record(RUN_B, ["a"], []),
        record(RUN_A, ["a"], [], objects=[]),
        record(RUN_A, ["a"], [], snapshots={}),
        record(RUN_A, cast(Any, "a"), []),
    ],
    ids=[
        "not json",
        "not an object",
        "the reviewer's forged body",
        "another schema version",
        "not a real run",
        "another namespace list",
        "skipped and loaded",
        "skipped twice",
        "skipped not a list",
        "a skipped table with no reason",
        "a null reason",
        "a reason that is not the stage's",
        "the body names another run",
        "no loaded object",
        "no snapshot",
        "tables not a list",
    ],
)
def test_a_body_that_is_not_a_complete_record_of_its_own_run_is_refused(body: bytes) -> None:
    with pytest.raises(bronze_unsourced.UnsourcedError):
        bronze_unsourced.record_tables(body, key_of(RUN_A), RUN_A)


def test_a_table_is_unsourced_when_a_record_skips_it_and_no_record_loaded_it_in_any_order() -> None:
    skip = (frozenset({"a"}), frozenset({"c"}))
    load: tuple[frozenset[str], frozenset[str]] = (frozenset({"a", "c"}), frozenset())
    other = (frozenset({"a", "b"}), frozenset({"d"}))
    check(bronze_unsourced.unsourced_in([skip]) == {"c"}, "a skipped table is not unsourced")
    check(bronze_unsourced.unsourced_in([skip, other]) == {"c", "d"}, "two skipped tables")
    for records in ([skip, load], [load, skip]):
        check(bronze_unsourced.unsourced_in(records) == frozenset(), "a table that a record loaded was left out")
    check(bronze_unsourced.unsourced_in([]) == frozenset(), "no record leaves a table out")


def test_a_silver_reader_of_a_skipped_table_keeps_it_required_and_an_undeclared_name_is_ignored() -> None:
    declared = ["a", "b", "c"]
    check(bronze_unsourced.left_out(declared, {"c"}, set()) == {"c"}, "the skipped table was required")
    check(bronze_unsourced.left_out(declared, {"c"}, {"c"}) == frozenset(), "silver reads the table, so it stays required")
    check(bronze_unsourced.left_out(declared, {"ghost"}, set()) == frozenset(), "an undeclared name was left out")


def test_the_catalog_registration_does_not_require_the_unsourced_table_but_requires_every_other_bronze_table() -> None:
    every = register_aws_catalog.required_tables(ROOT)
    check(("bronze", TABLE) in every, "the table is not required when no record skips it")
    left = register_aws_catalog.required_tables(ROOT, frozenset({TABLE}))
    check(("bronze", TABLE) not in left and every - left == {("bronze", TABLE)}, f"{sorted(every - left)}")
    check(("bronze", "file_metadata") in left, "the file metadata table is no longer required")


def test_the_catalog_registration_still_requires_a_table_a_silver_model_reads_even_when_a_record_skips_it() -> None:
    mapped = {entry["table"] for entry in json.loads((ROOT / "config/lakehouse/bronze_tables.json").read_text())["tables"]}
    readers = sorted(glue_mirror.silver_bronze_sources() & mapped)
    check(bool(readers), "no mapped table is read by silver")
    kept = register_aws_catalog.required_tables(ROOT, frozenset({readers[0]}))
    check(("bronze", readers[0]) in kept, f"{readers[0]} is read by silver but was left out")


def test_the_registration_reads_the_unsourced_tables_from_records_given_with_their_run_in_any_order() -> None:
    skip, load = (RUN_A, record(RUN_A, ["a"], ["c"])), (RUN_B, record(RUN_B, ["a", "c"], []))
    check(register_aws_catalog.unsourced_from_records([skip]) == {"c"}, "the skipped table was not read")
    for records in ([skip, load], [load, skip]):
        check(register_aws_catalog.unsourced_from_records(records) == frozenset(), "a record that loaded the table did not require it, in one argument order")
    for bad in ([(RUN_A, b"not json")], [(RUN_A, FORGED)], [(RUN_B, record(RUN_A, ["a"], ["c"]))], [("not_a_run", record(RUN_A, ["a"], ["c"]))]):
        with pytest.raises(register_aws_catalog.RegistrationError) as error:
            register_aws_catalog.unsourced_from_records(bad)
        check(error.value.code == "coverage", f"{error.value.code}")


class Bucket:
    """The read calls the readers may use: a listing by prefix and a read by key. It holds run records and table metadata files."""

    def __init__(self, objects: dict[str, bytes], broken: bool = False) -> None:
        self.objects, self.broken = objects, broken

    def get_paginator(self, operation: str) -> Any:
        outer = self

        class Pages:
            def paginate(self, Bucket: str, Prefix: str) -> list[dict[str, Any]]:
                keys = sorted(key for key in outer.objects if key.startswith(Prefix))
                return [{"Contents": [{"Key": key} for key in keys], "IsTruncated": False}] if keys else [{"IsTruncated": False}]

        return Pages()

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if self.broken:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}


def test_the_run_records_are_read_without_regard_to_their_names_write_times_or_order() -> None:
    skipped_then_loaded = Bucket({key_of(RUN_B): record(RUN_B, ["a"], ["c"]), key_of(RUN_A): record(RUN_A, ["a", "c"], [])})
    check(bronze_unsourced.read_unsourced(skipped_then_loaded, BUCKET) == frozenset(), "a record that loaded the table did not require it")
    only_skipped = Bucket({key_of(RUN_B): record(RUN_B, ["a"], ["c"])})
    check(bronze_unsourced.read_unsourced(only_skipped, BUCKET) == {"c"}, "the skipped table was not read")


def test_a_file_under_another_key_is_not_evidence_and_a_wrong_record_under_a_run_key_refuses_the_read() -> None:
    forged = Bucket({"lakehouse/bronze_runs/not_a_run/check.json": FORGED, "lakehouse/bronze_runs/bronze_00000001/carried_over.json": b"{}"})
    check(bronze_unsourced.read_unsourced(forged, BUCKET) == frozenset(), "a key that is not a run record was read")
    wrong = Bucket({key_of(RUN_A): record(RUN_B, ["a"], ["c"])})
    with pytest.raises(bronze_unsourced.UnsourcedError, match="run"):
        bronze_unsourced.read_unsourced(wrong, BUCKET)
    with pytest.raises(bronze_unsourced.UnsourcedError):
        bronze_unsourced.read_unsourced(Bucket({key_of(RUN_A): FORGED}), BUCKET)


class NoHistory:
    """A source reader whose bucket holds nothing: no manifest, no object and no version history."""

    def list_history(self, bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
        return []


def normalized(name: str) -> dict[str, Any]:
    """A table entry as ``bronze.load_table_map`` returns it, with the roles and encodings that discovery reads."""
    return {"table": name, "collection": f"org/{name}", "dataset_ids": [name], "roles": ["data"], "encodings": ["utf-8"]}


class Glue:
    """The one Glue call the omission check may use. ``tables`` holds existing entries; ``error`` is raised as a service error for every table."""

    def __init__(self, tables: set[str] | None = None, error: str | None = None) -> None:
        self.tables, self.error = tables or set(), error
        self.calls: list[tuple[str, str]] = []

    def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
        self.calls.append((DatabaseName, Name))
        if self.error:
            raise ClientError({"Error": {"Code": self.error, "Message": "stand-in"}}, "GetTable")
        if Name not in self.tables:
            raise ClientError({"Error": {"Code": "EntityNotFoundException", "Message": "stand-in"}}, "GetTable")
        return {"Table": {"Name": Name, "Parameters": {"metadata_location": f"s3://{BUCKET}/lakehouse/bronze/{Name}/metadata/00001-lost.metadata.json"}}}


class Registered:
    """The bronze register with the table map, the listing of silver readers, discovery and the registration of each table replaced."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, found: list[str] | None = None, history: list[str] | None = None, discovery_error: str | None = None
    ) -> None:
        self.tables: list[list[str]] = []
        self.discoveries: list[tuple[list[str], Any]] = []
        monkeypatch.setattr(glue_mirror, "layer_tables", lambda layer: ["alpha", "beta", "gamma"])
        monkeypatch.setattr(glue_mirror, "silver_bronze_sources", lambda *arguments: {"alpha"})
        monkeypatch.setattr(
            glue_mirror, "bronze_table_map", lambda: {"namespace": "bronze", "tables": [normalized(name) for name in ("alpha", "beta", "gamma")]}
        )

        def register_from_s3(config: Any, layer: str, tables: list[str], *rest: Any, **keywords: Any) -> dict[str, Any]:
            self.tables.append(list(tables))
            return {"status": "ok", "tables": {name: "created" for name in tables}}

        def discover(storage: Any, bucket: str, config: Any, names: list[str], *rest: Any, **keywords: Any) -> tuple[list[dict[str, Any]], list[Any]]:
            check(keywords.get("count_superseded") is True, "the omission evidence did not count superseded copies")
            self.discoveries.append((list(names), keywords.get("roots")))
            if discovery_error:
                raise ClientError({"Error": {"Code": discovery_error, "Message": "stand-in"}}, "ListObjectVersions")
            return [{"table": name} for name in names if name in (found or [])], [{"copy": {"table": name}} for name in names if name in (history or [])]

        monkeypatch.setattr(glue_mirror, "register_from_s3", register_from_s3)
        monkeypatch.setattr(bronze_unsourced.bronze, "discover", discover)


CONFIG = SimpleNamespace(layers={"bronze": SimpleNamespace(database="bronze")})


def run_register(s3: Bucket, capsys: pytest.CaptureFixture[str], glue: Glue | None = None) -> tuple[int, str, str]:
    code = glue_mirror.main(
        ["register", "--source", "s3", "--layer", "bronze", "--bucket", BUCKET], glue=glue or Glue(), s3=s3, config=cast(Any, CONFIG), sources=NoHistory()
    )
    out = capsys.readouterr()
    return code, out.out, out.err


def skipping(*names: str) -> Bucket:
    return Bucket({key_of(RUN_A): record(RUN_A, ["alpha", "beta"], list(names))})


def test_the_bronze_register_leaves_out_the_unsourced_table_only_when_its_own_checks_find_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    registered = Registered(monkeypatch)
    glue = Glue()
    code, out, _ = run_register(skipping("gamma"), capsys, glue)
    check(code == 0 and registered.tables == [["alpha", "beta"]], f"{code} {registered.tables}")
    check("bronze.gamma: left out" in out and "no source object" in out, out)
    check(registered.discoveries == [(["gamma"], ("", "raw/"))], f"discovery must read the candidate only, from both read roots: {registered.discoveries}")
    check(glue.calls == [("bronze", "gamma")], f"Glue was not asked about the candidate: {glue.calls}")


def test_a_complete_record_alone_never_authorizes_an_omission_when_the_source_collection_holds_an_object_or_its_history(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Review round 3, M1: a complete record for a table whose collection holds a matching object, with no metadata and no Glue entry."""
    for found, history in ((["gamma"], []), ([], ["gamma"])):
        registered = Registered(monkeypatch, found=found, history=history)
        code, out, _ = run_register(skipping("gamma"), capsys)
        check(code == 0 and registered.tables == [["alpha", "beta", "gamma"]], f"{found} {history}: the table was left out: {registered.tables}")
        check("bronze.gamma: required" in out and "source collection" in out and "left out" not in out, out)


def test_a_listing_that_fails_fails_the_layer_and_registers_nothing(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    registered = Registered(monkeypatch, discovery_error="AccessDenied")
    code, out, err = run_register(skipping("gamma"), capsys)
    check(code == 1 and registered.tables == [], f"a layer whose source listing failed registered tables: {registered.tables}")
    check("bronze" in out + err and "source" in out + err, out + err)


def test_an_existing_glue_entry_stays_required_even_without_s3_metadata(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Review round 3, M2: the entry points at metadata that is gone. It must flow to normal metadata resolution, which fails clearly, and never be left out."""
    registered = Registered(monkeypatch)
    code, out, _ = run_register(skipping("gamma"), capsys, Glue({"gamma"}))
    check(code == 0 and registered.tables == [["alpha", "beta", "gamma"]], f"an existing Glue entry was left out: {registered.tables}")
    check("bronze.gamma: required" in out and "Glue" in out and "left out" not in out, out)


@pytest.mark.parametrize("error", ["AccessDeniedException", "InternalServiceException", "ThrottlingException"])
def test_only_a_glue_table_not_found_response_supports_absence_and_any_other_failure_fails_the_layer(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], error: str
) -> None:
    registered = Registered(monkeypatch)
    code, out, err = run_register(skipping("gamma"), capsys, Glue(error=error))
    check(code == 1 and registered.tables == [], f"{error}: {registered.tables}")
    check("bronze" in out + err and "Glue" in out + err, out + err)


def test_the_bronze_register_never_leaves_out_a_table_that_has_metadata_whatever_a_record_says(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    registered = Registered(monkeypatch)
    metadata = {"lakehouse/bronze/gamma/metadata/00001-0f0f0f0f-0f0f-0f0f-0f0f-0f0f0f0f0f0f.metadata.json": b"{}"}
    code, out, _ = run_register(Bucket({key_of(RUN_A): record(RUN_A, ["alpha", "beta"], ["gamma"]), **metadata}), capsys)
    check(code == 0 and registered.tables == [["alpha", "beta", "gamma"]], f"a table with metadata was left out: {registered.tables}")
    check("bronze.gamma" in out and "metadata exists" in out, out)
    forged = Registered(monkeypatch)
    code, _, _ = run_register(
        Bucket({"lakehouse/bronze_runs/not_a_run/check.json": FORGED.replace(b"hcai_util_workbook_sheet_rows", b"gamma"), **metadata}), capsys
    )
    check(code == 0 and forged.tables == [["alpha", "beta", "gamma"]], f"{forged.tables}")


def test_the_bronze_register_still_registers_a_table_that_silver_reads_even_when_a_record_skips_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    registered = Registered(monkeypatch)
    code, _, _ = run_register(Bucket({key_of(RUN_A): record(RUN_A, ["beta"], ["alpha"])}), capsys)
    check(code == 0 and registered.tables == [["alpha", "beta", "gamma"]], f"{registered.tables}")


def test_the_bronze_register_with_no_run_record_registers_every_table_as_before(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    registered = Registered(monkeypatch)
    code, _, _ = run_register(Bucket({}), capsys)
    check(code == 0 and registered.tables == [["alpha", "beta", "gamma"]] and registered.discoveries == [], f"{registered.tables} {registered.discoveries}")


def test_the_bronze_register_fails_the_layer_when_a_run_record_cannot_be_read_or_is_not_a_complete_record(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    registered = Registered(monkeypatch)
    code, out, err = run_register(Bucket({key_of(RUN_A): record(RUN_A, ["alpha"], ["gamma"])}, broken=True), capsys)
    check(code == 1 and registered.tables == [], f"a layer whose records cannot be read registered tables: {registered.tables}")
    check("bronze" in out + err and "run record" in out + err, out + err)
    code, out, _ = run_register(Bucket({key_of(RUN_A): FORGED}), capsys)
    check(code == 1 and registered.tables == [] and "run record" in out, out)


def test_the_source_evidence_is_real_discovery_over_both_read_roots_and_counts_history(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def discover(storage: Any, bucket: str, config: Any, names: list[str], *rest: Any, **keywords: Any) -> tuple[list[dict[str, Any]], list[Any]]:
        check(keywords.get("count_superseded") is True, "the omission evidence did not count superseded copies")
        seen.append((list(names), keywords.get("roots")))
        return [{"table": "a"}], [{"copy": {"table": "b"}}, {"collection": "c", "file_name": "x.csv"}]

    monkeypatch.setattr(bronze_unsourced.bronze, "discover", discover)
    check(
        bronze_unsourced.source_evidence(NoHistory(), BUCKET, {"tables": [normalized(name) for name in "abc"]}, ["a", "b", "c"], bronze_unsourced.READ_ROOTS)
        == {"a", "b"},
        "the evidence is the loadable and the history tables",
    )
    check(seen == [(["a", "b", "c"], ("", "raw/"))], f"{seen}")
    check(
        bronze_unsourced.source_evidence(NoHistory(), BUCKET, {"tables": []}, []) == frozenset() and len(seen) == 1, "an empty candidate list listed the bucket"
    )


def sourced_collection(root: str, correct: bool) -> tuple[Any, dict[str, Any]]:
    """The real selectors of ``hcai_util_workbook_sheet_rows``, a stored workbook object with its manifest and, with ``correct``, a valid correction manifest
    that supersedes it and changes the object's role from data to reference. Returns the source stand-in and a one-table map as the loader reads it."""
    from scripts.lakehouse import bronze
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    entry = next(table for table in bronze.load_table_map()["tables"] if table["table"] == TABLE)
    sources = stand_in.FakeSources()
    stand_in.store_source(sources, root + entry["collection"], "hcai_util_2026.xlsx")
    if correct:
        stand_in.store_role_correction(sources, root + entry["collection"])
    return sources, {"namespace": "bronze", "tables": [entry]}


@pytest.mark.parametrize("root", ["", "raw/"])
def test_a_superseded_copy_whose_role_a_correction_changed_still_counts_as_source_history_under_each_read_root(root: str) -> None:
    """Review round 4, M1: ordinary discovery drops a superseded copy that no earlier generation published, so the omission evidence must count it itself."""
    from scripts.lakehouse import bronze

    for correct in (False, True):
        sources, config = sourced_collection(root, correct)
        check(
            bronze_unsourced.source_evidence(sources, BUCKET, config, [TABLE], bronze_unsourced.READ_ROOTS) == {TABLE},
            f"correction {correct}, root {root!r}: the table has no evidence",
        )
    found, excluded = bronze.discover(sources, BUCKET, config, [TABLE], bronze.RetiredObjects(), roots=("", "raw/"))
    check(found == [] and excluded == [], f"the loader's own discovery changed: {found} {excluded}")


def test_the_evidence_refuses_a_table_map_the_loader_did_not_normalize_and_a_table_the_map_lacks() -> None:
    """Review round 4, L1: a map without the loader's defaults used to fail inside discovery with a bare ``KeyError`` that the callers reported as a refusal."""
    sources, config = sourced_collection("", False)
    entry = {key: value for key, value in config["tables"][0].items() if key not in {"roles", "encodings"}}
    bad_maps: list[dict[str, Any]] = [{"tables": [entry]}, {"tables": []}, {"tables": [{**entry, "roles": ["data"]}]}]
    for bad in bad_maps:
        with pytest.raises(bronze_unsourced.UnsourcedError, match="table map is malformed"):
            bronze_unsourced.source_evidence(sources, BUCKET, bad, [TABLE])


def test_a_failed_read_propagates_and_is_never_counted_as_evidence_or_absence() -> None:
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    class Failing(stand_in.FakeSources):
        def list_history(self, bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "ListObjectVersions")

    _, config = sourced_collection("", False)
    with pytest.raises(ClientError):
        bronze_unsourced.source_evidence(Failing(), BUCKET, config, [TABLE])


def test_a_rejected_capture_that_a_correction_also_supersedes_counts_and_a_file_the_selector_does_not_match_does_not() -> None:
    """Other kinds of history the omission evidence must keep (round 4 search): rejected then superseded counts, a stored file that the table's selector
    does not match is not this table's source, and a correction the loader cannot validate fails the read instead of counting as absence."""
    from scripts.lakehouse import bronze
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    sources, config = sourced_collection("", False)
    collection = config["tables"][0]["collection"]
    rejected = stand_in.FakeSources()
    stand_in.store_source(rejected, collection, "hcai_util_2026.xlsx", status="rejected")
    stand_in.store_role_correction(rejected, collection)
    check(bronze_unsourced.source_evidence(rejected, BUCKET, config, [TABLE]) == {TABLE}, "a rejected and superseded capture was not counted")
    other = stand_in.FakeSources()
    stand_in.store_source(other, collection, "unrelated_file.xlsx")
    check(
        bronze_unsourced.source_evidence(other, BUCKET, config, [TABLE]) == frozenset(),
        "a file that the selector does not match counted as this table's source",
    )
    broken = stand_in.FakeSources()
    stand_in.store_source(broken, collection, "hcai_util_2026.xlsx")
    stand_in.store_role_correction(broken, collection)
    (key, version), body = next((identity, raw) for identity, raw in broken.objects.items() if "/correction/" in identity[0])
    document = json.loads(body)
    document["objects"][0]["object"]["byte_count"] = 1
    broken.put(key, json.dumps(document).encode())
    with pytest.raises(bronze.BronzeError):
        bronze_unsourced.source_evidence(broken, BUCKET, config, [TABLE])


def versioned(root: str, *, manifests: bool, payloads: bool) -> tuple[Any, Any, dict[str, Any]]:
    """The real ``S3Storage`` adapter over a boto-compatible versioned client that holds a stored workbook object and its manifest, with a delete marker on the
    manifest keys and or the payload keys. Returns the adapter, the stand-in bucket and a one-table map as the loader reads it."""
    from scripts.lakehouse import bronze
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    sources, config = sourced_collection(root, False)
    stand_in.delete_sources(sources, root + config["tables"][0]["collection"], manifests=manifests, payloads=payloads)
    return bronze.S3Storage.from_client(stand_in.VersionedClient(sources, stand_in.FakeS3())), sources, config


@pytest.mark.parametrize("root", ["", "raw/"])
@pytest.mark.parametrize(("manifests", "payloads"), [(True, False), (False, True), (True, True)], ids=["manifest deleted", "payload deleted", "both deleted"])
def test_a_delete_marker_on_the_manifest_or_the_payload_leaves_source_history_that_the_omission_evidence_counts(
    root: str, manifests: bool, payloads: bool
) -> None:
    """Review round 5: the loader's listing keeps current versions only, so a delete marker hid the manifest (and its table) from the omission evidence."""
    reader, _, config = versioned(root, manifests=manifests, payloads=payloads)
    check(
        bronze_unsourced.source_evidence(reader, BUCKET, config, [TABLE], bronze_unsourced.READ_ROOTS) == {TABLE},
        f"{root!r} manifests {manifests} payloads {payloads}: no evidence",
    )


@pytest.mark.parametrize("root", ["", "raw/"])
def test_the_loader_listing_is_unchanged_and_still_drops_the_deleted_manifest_while_the_history_listing_keeps_it(root: str) -> None:
    from scripts.lakehouse import bronze

    reader, sources, config = versioned(root, manifests=True, payloads=False)
    prefix = root + config["tables"][0]["collection"] + "/"
    check(reader.list_keys(BUCKET, prefix) == [], "the loader's manifest listing returned a deleted manifest")
    found, excluded = bronze.discover(reader, BUCKET, config, [TABLE], bronze.RetiredObjects(), roots=("", "raw/"), count_superseded=True)
    check(found == [] and excluded == [], f"ordinary discovery through the loader's adapter changed: {found} {excluded}")
    history = reader.list_history(BUCKET, prefix)
    check(any(key.endswith("/manifest.json") and not marker for key, _, marker in history), f"the history listing lost the manifest version: {history}")
    check(any(key.endswith("/manifest.json") and marker for key, _, marker in history), f"the history listing lost the delete marker: {history}")
    check(len(sources.objects) == len([entry for entry in history if not entry[2]]), "the history listing lost or added a version")


@pytest.mark.parametrize("root", ["", "raw/"])
def test_a_payload_with_no_manifest_and_a_delete_marker_still_counts_and_a_source_that_never_existed_does_not(root: str) -> None:
    from scripts.lakehouse import bronze
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    _, config = sourced_collection(root, False)
    collection = root + config["tables"][0]["collection"]
    orphan = stand_in.FakeSources()
    stand_in.store_payload_only(orphan, collection, "hcai_util_2026.xlsx")
    reader = bronze.S3Storage.from_client(stand_in.VersionedClient(orphan, stand_in.FakeS3()))
    check(
        bronze_unsourced.source_evidence(reader, BUCKET, config, [TABLE], bronze_unsourced.READ_ROOTS) == {TABLE},
        "an orphan payload with a delete marker was not counted",
    )
    other = stand_in.FakeSources()
    stand_in.store_payload_only(other, collection, "unrelated_file.xlsx")
    reader = bronze.S3Storage.from_client(stand_in.VersionedClient(other, stand_in.FakeS3()))
    check(
        bronze_unsourced.source_evidence(reader, BUCKET, config, [TABLE], bronze_unsourced.READ_ROOTS) == frozenset(),
        "a deleted file that the selector does not match counted",
    )
    empty = bronze.S3Storage.from_client(stand_in.VersionedClient(stand_in.FakeSources(), stand_in.FakeS3()))
    check(bronze_unsourced.source_evidence(empty, BUCKET, config, [TABLE], bronze_unsourced.READ_ROOTS) == frozenset(), "a source that never existed counted")


def test_a_dataset_id_table_counts_a_deleted_payload_under_its_dataset_folder_and_a_failed_version_listing_raises() -> None:
    from scripts.lakehouse import bronze
    from scripts.lakehouse import run_glue_mirror_e2e as stand_in

    config = {
        "namespace": "bronze",
        "tables": [{"table": "ghost", "collection": "org/ghost", "dataset_ids": ["synthetic"], "roles": ["data"], "encodings": ["utf-8"]}],
    }
    sources = stand_in.FakeSources()
    stand_in.store_payload_only(sources, "org/ghost", "anything.csv")
    reader = bronze.S3Storage.from_client(stand_in.VersionedClient(sources, stand_in.FakeS3()))
    check(bronze_unsourced.source_evidence(reader, BUCKET, config, ["ghost"]) == {"ghost"}, "a payload under the dataset folder was not counted")
    failing = bronze.S3Storage.from_client(stand_in.VersionedClient(sources, stand_in.FakeS3(), fail_listing=True))
    with pytest.raises(ClientError):
        bronze_unsourced.source_evidence(failing, BUCKET, config, ["ghost"])


def test_a_source_reader_that_lists_current_objects_only_cannot_prove_absence() -> None:
    """Review round 5: a reader without ``list_history`` could not see a delete marker, so the evidence refuses it instead of reporting an empty collection."""

    class CurrentOnly:
        def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
            return []

        def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
            return []

    _, config = sourced_collection("", False)
    with pytest.raises(TypeError, match="version history"):
        bronze_unsourced.source_evidence(CurrentOnly(), BUCKET, config, [TABLE])
