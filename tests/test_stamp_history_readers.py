"""A reader of stored history accepts the stamp-form run IDs of before the run ID redesign, and a new run or request takes the run ID form alone.

Each case sends a stored record, row, pin or file name that names a stamp-form run through the real reader. The same record with a run ID of the form passes
in the same case, so a case fails for the run's form and nothing else. A stored value that is of neither form is still refused.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from orchestration import training_contract as contract
from tests.support import check

STAMP = "20261107T133742Z-14bad53c"
OTHER_STAMP = "20261111T224035Z-3f1a9c7d"
NEW = "silver_abcdef01"
BAD = ("20261107T133742Z-14bad53", "UPPER_abcdef01", "silver_abcdef0", "latest", "")


def refused(action: Any, *names: str) -> str:
    """The message of the refusal an action raises, which must be one of the named types (by class name)."""
    try:
        action()
    except Exception as error:
        check(type(error).__name__ in names, f"the refusal is {type(error).__name__}, not one of {names}: {error}")
        return str(error)
    raise AssertionError(f"nothing refused; expected one of {names}")


# publication reads: one stamp row must not block the other rows


class Rows:
    """A ``publish_runs`` table stand-in that scans to the given rows."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def scan(self, selected_fields: tuple[str, ...]) -> Rows:
        return self

    def to_arrow(self) -> Rows:
        return self

    def to_pylist(self) -> list[dict[str, Any]]:
        return self.rows

    def schema(self) -> Any:
        return SimpleNamespace(fields=[SimpleNamespace(name=name) for name in ("run_id", "committed_at", "snapshot_set", "base_run")])


def publication_rows(monkeypatch: pytest.MonkeyPatch, *rows: dict[str, Any]) -> Any:
    from scripts.features import publication_reads as reads

    monkeypatch.setattr(reads, "load_table", lambda catalog, namespace, name: Rows(list(rows)))
    return reads


def row(run: str, committed: str, base: str | None = None) -> dict[str, Any]:
    return {"run_id": run, "committed_at": committed, "snapshot_set": json.dumps({"t1": 7}), "base_run": base}


def test_a_retired_stamp_publication_row_does_not_block_the_other_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    reads = publication_rows(monkeypatch, row(STAMP, "2026-11-07T13:37:42+00:00"), row("features_abcdef01", "2026-11-13T10:00:00+00:00"))
    check(reads.read_publication(object(), "features").run_id == "features_abcdef01", "the head is not the valid row")
    check(reads.read_publication(object(), "features", "features_abcdef01").run_id == "features_abcdef01", "the named valid row is not read")
    message = refused(lambda: reads.read_publication(object(), "features", STAMP), "ReadError")
    check("retired" in str(message), f"a named retired stamp row is not refused as retired: {message}")


def test_a_stamp_publication_row_and_a_stamp_base_run_are_history_and_other_row_identities_refuse(monkeypatch: pytest.MonkeyPatch) -> None:
    reads = publication_rows(monkeypatch, row(OTHER_STAMP, "2026-11-13T10:00:00+00:00", base=STAMP))
    found = reads.read_publication(object(), "features")
    check((found.run_id, found.base_run) == (OTHER_STAMP, STAMP), f"a stamp row with a stamp base run is not read: {found}")
    for bad in BAD:
        reads = publication_rows(monkeypatch, row(bad, "2026-11-13T10:00:00+00:00"))
        refused(lambda reads=reads: reads.read_publication(object(), "features"), "ReadError")
        reads = publication_rows(monkeypatch, row("features_abcdef01", "2026-11-13T10:00:00+00:00", base=bad or "x"))
        refused(lambda reads=reads: reads.read_publication(object(), "features"), "ReadError")


# layer acceptance: the claim of a stamp-form launch names the writes of its recovery


def listing(*keys: str) -> list[tuple[str, str, str, int]]:
    return [(key, "v1", "e", 1) for key in keys]


def test_the_claim_of_a_stamp_form_launch_names_its_recovery_writes_as_another_runs() -> None:
    from scripts.lakehouse import layer_acceptance as acceptance

    for run in (STAMP, "gold_abcdef02"):
        base = f"lakehouse/launch_records/{run}/gold"
        claimed = acceptance.other_runs_claims([listing(f"{base}/claim.json")])
        check(claimed == {run: {"gold"}}, f"the claim of {run} is not read: {claimed}")
        for key in (f"{base}/cancel.json", f"{base}/decision.json", f"{base}/01/end.json", f"lakehouse/launch_records/families/gold/{run}.json"):
            check(acceptance.other_runs_key(key, claimed), f"{key} is not another run's write")
        check(
            not acceptance.other_runs_key(f"lakehouse/launch_records/families/silver/{run}.json", claimed),
            "a family index key of another job is another run's write",
        )
    check(acceptance.other_runs_claims([listing("lakehouse/launch_records/20261107T133742Z-14bad53/gold/claim.json")]) == {}, "a malformed run names a claim")
    check(acceptance.other_runs_claims([listing("lakehouse/launch_records/x/gold/claim.json")]) == {}, "a name that is no run names a claim")


def test_the_pin_check_of_a_report_reads_a_stamp_form_producer_run() -> None:
    from scripts.lakehouse import layer_acceptance as acceptance

    check(acceptance.STORED_RUN.fullmatch(STAMP) is not None and acceptance.STORED_RUN.fullmatch(NEW) is not None, "the report does not read both forms")
    check(all(acceptance.STORED_RUN.fullmatch(bad) is None for bad in BAD), "the report reads a malformed run")
    check(acceptance.RUN_ID.fullmatch(STAMP) is None, "the run of a new report takes a stamp form")


# committed sets, pins and lineage


def test_a_committed_silver_set_of_a_stamp_run_is_read_and_a_malformed_one_is_refused() -> None:
    from scripts.lakehouse import silver_publish

    spark = SimpleNamespace(sql=lambda query: SimpleNamespace(collect=lambda: [(5,)]))
    ctx: Any = SimpleNamespace(mode="real", plan=SimpleNamespace(tables=("t1",)), spark=spark, fq=lambda name: name)
    for run in (STAMP, NEW):
        done = silver_publish.checked_set(ctx, {"mode": "real", "run_id": run, "snapshot_set": {"t1": 5}})
        check(done == {"t1": 5}, f"the committed set of {run} is not read: {done}")
    for bad in BAD:
        refused(lambda bad=bad: silver_publish.checked_set(ctx, {"mode": "real", "run_id": bad, "snapshot_set": {"t1": 5}}), "PublishError")


@pytest.mark.parametrize("source", [STAMP, NEW])
def test_a_pin_names_a_stamp_or_redesigned_source_run(source: str) -> None:
    from orchestration import pipeline_protocol
    from scripts.features import features_input

    pin = {"schema": 1, "run_id": "gold_abcdef02", "mode": "real", "namespace": "silver", "source_run_id": source, "snapshot_set": {"t1": 5}}
    pipeline_protocol.check_pin(pin, "gold_abcdef02", "real", {"t1"})
    features_pin = {**pin, "namespace": "gold"}
    features_input.check_pin(features_pin, "gold_abcdef02", "real", {"t1"}, {"real": "gold"}, "gold")
    for bad in BAD:
        refused(lambda bad=bad: pipeline_protocol.check_pin({**pin, "source_run_id": bad}, "gold_abcdef02", "real", {"t1"}), "PipelineError")
        refused(
            lambda bad=bad: features_input.check_pin({**features_pin, "source_run_id": bad}, "gold_abcdef02", "real", {"t1"}, {"real": "gold"}, "gold"),
            "PipelineError",
        )


@pytest.mark.parametrize("source", [STAMP, NEW])
def test_the_input_lineage_of_a_pin_reads_a_stamp_source_run(source: str) -> None:
    from orchestration import ecs_lineage

    pin_key = f"{ecs_lineage.EVIDENCE_PREFIX}/gold/gold_abcdef02/silver_pins.json"
    pin = {"schema": 1, "run_id": "gold_abcdef02", "mode": "real", "namespace": "silver", "source_run_id": source, "snapshot_set": {"s1": 21}}
    evidence: Any = SimpleNamespace(read=lambda key: pin if key == pin_key else None)
    facts = ecs_lineage.LaunchFacts("gold_abcdef02", "gold", 1, "2026-11-18T00:00:00+00:00", "2026-11-18T01:00:00+00:00", "succeeded", "latest")
    checks = ecs_lineage.Checks(frozen=False)
    try:
        _, _, _, found = ecs_lineage.input_pins(evidence, facts, {}, checks)
    except ecs_lineage.LineageRefused as error:
        check("is not a run ID" not in str(error), f"the pin source {source} is refused as no run ID: {error}")
    else:
        check(found == source, f"the input run is {found}, not {source}")
    bad_pin = {**pin, "source_run_id": "silver_abcdef0"}
    evidence = SimpleNamespace(read=lambda key: bad_pin if key == pin_key else None)
    check(
        "is not a run ID" in refused(lambda: ecs_lineage.input_pins(evidence, facts, {}, checks), "LineageRefused"),
        "a malformed source is not refused as no run ID",
    )


# research records: reading the record of a stamp-form research run


def test_the_research_records_of_a_stamp_run_are_read_and_the_key_of_a_new_one_is_written_in_the_run_id_form_only() -> None:
    from orchestration import promotion_chain

    key = f"research/{STAMP}/research_HAI_1.json"
    check(contract.stored_record_key("research", STAMP, "HAI_1") == key, "the stored key of a stamp research run is wrong")
    check(contract.stored_record_key("research", "research_abcdef01", "HAI_1") == contract.record_key("research", "research_abcdef01", "HAI_1"), "keys differ")
    refused(lambda: contract.record_key("research", STAMP, "HAI_1"), "ValueError")
    for bad in BAD:
        refused(lambda bad=bad: contract.stored_record_key("research", bad, "HAI_1"), "ValueError")
    refused(lambda: contract.stored_record_key("research", STAMP, "HAI_9"), "ValueError")
    stored = {key: json.dumps({"hai_type": "HAI_1", "promotion": {"challenger": {"model": "m2", "version": "3"}}}).encode()}
    key_name, document = promotion_chain.research_document(stored.get, STAMP, "HAI_1")
    check(key_name == key and document["hai_type"] == "HAI_1", "the stamp research record is not read")
    canary_key = f"research/{STAMP}/canary_HAI_1.json"
    canary = {"research_run": STAMP, "hai_type": "HAI_1", "model": "m2", "version": "3", "decision": "hold"}
    check(
        promotion_chain.stored_decision({canary_key: json.dumps(canary).encode()}.get, STAMP, "HAI_1", "m2", "3") == "hold",
        "the stamp canary decision is not read",
    )


def test_the_features_run_of_a_research_record_is_read_in_either_form() -> None:
    from orchestration import promotion_chain

    for features_run in (STAMP, "features_ols_abcdef01"):
        record = {
            "hai_type": "HAI_1",
            "features_runs": {"m1": features_run},
            "promotion": {"challenger": {"model": "m1", "version": "3"}, "production_version": None},
        }
        stored = {f"research/{STAMP}/research_HAI_1.json": json.dumps(record).encode()}
        found = promotion_chain.challenger_of(stored.get, STAMP, "HAI_1")
        check(found is not None and found.features_run == features_run, f"the features run {features_run} of a research record is not read")
    record["features_runs"] = {"m1": "features_ols_abcdef0"}
    stored = {f"research/{STAMP}/research_HAI_1.json": json.dumps(record).encode()}
    refused(lambda: promotion_chain.challenger_of(stored.get, STAMP, "HAI_1"), "RecordRefused")


def chain_launches(features_run: str, production: str | None) -> tuple[tuple[list[str], list[str]], list[tuple[str, str, dict[str, Any]]]]:
    """The failures of each of the two passes and the launches of the chain of a redesigned research run whose challenger has ``features_run``."""
    from scripts.orchestration import research_chain_cases

    research = "research_abcdef01"
    record = {
        "hai_type": "HAI_1",
        "features_runs": {"m2": features_run},
        "promotion": {"challenger": {"model": "m2", "version": "3"}, "production_version": production},
    }
    canary = {"research_run": research, "hai_type": "HAI_1", "model": "m2", "version": "3", "decision": "promote"}
    stored = {
        contract.record_key("research", research, "HAI_1"): json.dumps(record).encode(),
        contract.record_key("canary", research, "HAI_1"): json.dumps(canary).encode(),
    }
    launches: list[tuple[str, str, dict[str, Any]]] = []
    failures = research_chain_cases.run_chain(research, ("HAI_1",), lambda template, run, params: launches.append((template, run, params)), stored.get)
    return failures, launches


def test_a_challenger_whose_features_run_is_a_stamp_is_refused_before_any_deployment_or_promotion() -> None:
    failures, launches = chain_launches(STAMP, "2")
    for pass_, found in zip(("chain", "close"), failures, strict=True):
        check(len(found) == 1 and "release" in found[0], f"the pass {pass_} does not refuse the stamp-form features run by the release binding: {found}")
    effects = [template for template, _, _ in launches if template != "owner_notice"]
    check(effects == [], f"a deployment, check or promotion ran before the release binding was refused: {effects}")
    notices = [params["outcome"] for template, _, params in launches if template == "owner_notice"]
    check(notices == ["held"], f"the owner is not told the challenger is held: {notices}")


def test_a_challenger_whose_features_run_is_of_the_run_id_form_runs_its_whole_chain_and_a_first_champion_needs_no_release_binding() -> None:
    failures, launches = chain_launches("features_elastic_net_0a0a0a02", "2")
    check(failures == ([], []), f"the redesigned features run is refused: {failures}")
    check(
        [template for template, _, _ in launches] == ["serve_deploy", "canary_check", "promote", "release_online", "serve_deploy", "owner_notice"],
        f"{launches}",
    )
    failures, launches = chain_launches(STAMP, None)
    check(failures == ([], []), f"a first champion, which launches no release, is refused for its features run: {failures}")
    check("release_online" not in [template for template, _, _ in launches], "a first champion launched a release")


# training extraction: the stored gold run and base run of a publication


def extraction(tmp_path: Path, stored: str | None) -> dict[str, Any]:
    """Extract through the real ``training_extract.extract`` over the synthetic publication of the lane B cases, naming the stamp form in the stored field
    that the check reads (None for none, ``gold`` for the build input's gold run, ``base`` for the publication's base run and the base's own rows)."""
    from scripts.features import training_extract
    from scripts.training import lane_b_cases as cases

    source = tmp_path / "source"
    cases.fixture(source)
    reader = cases.SyntheticReader(source)
    if stored == "base":
        reader.published[cases.PUBLICATION]["base_run"] = STAMP
        reader.published[STAMP] = reader.published.pop(cases.BASE)
        reader.heads[STAMP] = reader.heads.pop(cases.BASE)
        reader.tables["feature_build_inputs"][0]["features_run_id"] = STAMP
    if stored == "gold":
        reader.tables["feature_build_inputs"][0]["gold_run_id"] = STAMP
    return training_extract.extract(
        source, tmp_path / "out", cases.RUN, cases.PARAMETERS, "a" * 64, reader, writer_lock_sha256="b" * 64, writer=cases.JsonTableStandIn()
    )


@pytest.mark.parametrize("stored", [None, "gold", "base"])
def test_extraction_writes_all_outputs_for_a_publication_whose_stored_gold_run_or_base_run_is_a_stamp(tmp_path: Path, stored: str | None) -> None:
    from scripts.features import training_extract

    done = extraction(tmp_path, stored)
    check(len(done["outputs"]) == 16, f"the extraction wrote {len(done['outputs'])} outputs, not 16")
    manifest = json.loads((tmp_path / "out" / "manifest_HAI_1.json").read_bytes())
    wanted = {"gold": ("gold_run_id", STAMP), "base": ("base_run", STAMP)}.get(stored or "")
    check(wanted is None or manifest[wanted[0]] == wanted[1], f"the manifest does not carry the stored stamp run: {wanted}")
    check(re.fullmatch(training_extract.STORED_GOLD_RUN, STAMP) and re.fullmatch(training_extract.STORED_BASE_RUN, STAMP), "the stored patterns refuse a stamp")
    check(
        re.fullmatch(training_extract.STORED_GOLD_RUN, "gold_abcdef01") and re.fullmatch(training_extract.STORED_BASE_RUN, "features_abcdef01"),
        "new form refused",
    )


def test_extraction_still_refuses_a_stored_gold_run_or_base_run_of_neither_form_and_a_stamp_run_of_its_own(tmp_path: Path) -> None:
    from scripts.features import training_extract
    from scripts.training import lane_b_cases as cases

    for field in ("gold", "base"):
        for bad in BAD[:3]:
            source = tmp_path / f"{field}_{bad}"
            cases.fixture(source)
            reader = cases.SyntheticReader(source)
            if field == "base":
                reader.published[cases.PUBLICATION]["base_run"] = bad
            else:
                reader.tables["feature_build_inputs"][0]["gold_run_id"] = bad
            refused(
                lambda reader=reader, source=source: training_extract.extract(
                    source, source / "out", cases.RUN, cases.PARAMETERS, "a" * 64, reader, writer_lock_sha256="b" * 64, writer=cases.JsonTableStandIn()
                ),
                "ExtractError",
            )
    source = tmp_path / "own"
    cases.fixture(source)
    refused(
        lambda: training_extract.extract(
            source,
            source / "out",
            STAMP,
            cases.PARAMETERS,
            "a" * 64,
            cases.SyntheticReader(source),
            writer_lock_sha256="b" * 64,
            writer=cases.JsonTableStandIn(),
        ),
        "ExtractError",
    )


# maintenance: the registration of a reader on a stamp-form gold run


@pytest.mark.parametrize("snapshot_set", [STAMP, "gold_abcdef01"])
def test_maintenance_protects_a_reader_registered_on_a_stamp_or_redesigned_gold_run(snapshot_set: str) -> None:
    from orchestration import launcher

    state = {"guards": {}, "readers": {"gold:r1": {"namespace": "gold", "state": "registered", "snapshot_set": snapshot_set, "at": "2026-11-18T00:00:00Z"}}}
    items = launcher.Launcher.maintenance_protection(state)
    check(items == [{"kind": "registration", "id": "gold:r1", "run_id": snapshot_set}], f"the registration on {snapshot_set} is not protected: {items}")
    for bad in BAD:
        state["readers"]["gold:r1"]["snapshot_set"] = bad
        refused(lambda: launcher.Launcher.maintenance_protection(state), "LauncherError")


# stored protection records, receipts, holds and file names


def test_a_protected_file_registration_of_a_stamp_run_is_read(tmp_path: Path) -> None:
    from scripts.lakehouse import gold_maintenance

    def protected(run: str) -> Path:
        path = tmp_path / f"{run}.json"
        document = {
            "schema": 1,
            "fence": {"run_id": "gold_abcdef02", "attempt_id": "a1", "taken_at": "2026-11-18T00:00:00Z"},
            "items": [{"kind": "registration", "id": "reader", "run_id": run}],
        }
        path.write_text(json.dumps(document))
        return path

    for run in (STAMP, NEW):
        items = gold_maintenance.load_protected(protected(run)).items
        check(items[0].run_id == run, f"the registration of {run} is not read")
    for bad in BAD:
        refused(lambda bad=bad: gold_maintenance.load_protected(protected(bad)), "PublishError")


def test_a_prerequisite_receipt_of_a_stamp_publication_is_read() -> None:
    from scripts.lakehouse import register_aws_catalog as registration

    required = {("silver", "t1"), ("gold", "t2"), ("silver", "publish_runs"), ("gold", "publish_runs")}

    def receipts(run: str) -> dict[str, bytes]:
        def body(table: str) -> bytes:
            return json.dumps({"schema": 1, "state": "committed", "run_id": run, "backup_sha256": "a" * 64, "snapshot_set": {table: 5}}).encode()

        return {"silver": body("t1"), "gold": body("t2")}

    for run in (STAMP, NEW):
        done = registration.checked_receipts(receipts(run), required)
        check(done["silver"]["run_id"] == run, f"the receipt of {run} is not read")
    refused(lambda: registration.checked_receipts(receipts("silver_abcdef0"), required), "RegistrationError")


def test_the_holds_and_loads_of_a_stamp_base_run_are_read() -> None:
    from scripts.features import feast_sets, online_reload

    for base in (STAMP, "features_abcdef01"):
        hold = {"feature_set": "m1", "run_id": "features_ols_abcdef02", "set_schema_sha256": "b" * 64, "base_run": base}
        holds = SimpleNamespace(read=lambda name, run, hold=hold: hold)
        online_reload.check_held_run("m1", "features_ols_abcdef02", "b" * 64, holds)
        record = {
            "step": "materialize",
            "feature_set": "m1",
            "run_id": "features_ols_abcdef02",
            "mode": "real",
            "online": feast_sets.feature_sets.LOAD,
            "set_schema_sha256": "b" * 64,
            "load_id": "load-1",
            "base_run": base,
        }
        feast_sets.direct_load_record("m1", "features_ols_abcdef02", "real", "b" * 64, SimpleNamespace(read=lambda name, run, record=record: record))
    refused(
        lambda: online_reload.check_held_run(
            "m1", "features_ols_abcdef02", "b" * 64, SimpleNamespace(read=lambda name, run: {**hold, "base_run": "features_abcdef0"})
        ),
        "ReadError",
    )


@pytest.mark.parametrize("base", [STAMP, "features_abcdef01"])
def test_the_feast_set_reads_the_stored_base_run_of_its_snapshot_record_in_either_form(tmp_path: Path, base: str) -> None:
    from scripts.features import feast_sets

    (tmp_path / feast_sets.SNAPSHOT_RECORD).write_text(json.dumps({"base_run": base}))
    check(feast_sets.base_run_of(tmp_path) == base, f"the stored base run {base} is not read")
    for bad in BAD:
        (tmp_path / feast_sets.SNAPSHOT_RECORD).write_text(json.dumps({"base_run": bad}))
        refused(lambda: feast_sets.base_run_of(tmp_path), "ReadError")


def test_the_pin_source_and_launch_claim_input_run_of_the_openmetadata_chain_are_read_in_either_form() -> None:
    from scripts.infrastructure import openmetadata_chain as chain

    for run in (STAMP, NEW):
        pin = {"schema": 1, "run_id": "gold_abcdef02", "mode": "real", "namespace": "silver", "source_run_id": run, "snapshot_set": {"t1": 5}}
        s3 = SimpleNamespace(get_object=lambda Bucket, Key, pin=pin: {"Body": SimpleNamespace(read=lambda limit, pin=pin: json.dumps(pin).encode())})
        check(chain.source_run(s3, "bucket", "gold", "gold_abcdef02", "silver_pins.json", "silver") == run, f"the source {run} is not read")
        claim = {"event": "claim", "run_id": "silver_abcdef03", "job": "silver", "bound": {"code_digest": "a" * 64, "input_run": run}}
        s3 = SimpleNamespace(get_object=lambda Bucket, Key, claim=claim: {"Body": SimpleNamespace(read=lambda limit, claim=claim: json.dumps(claim).encode())})
        check(chain.bronze_run(s3, "bucket", "silver_abcdef03") == run, f"the input run {run} of a claim is not read")
    pin["source_run_id"] = "silver_abcdef0"
    s3 = SimpleNamespace(get_object=lambda Bucket, Key: {"Body": SimpleNamespace(read=lambda limit: json.dumps(pin).encode())})
    refused(lambda: chain.source_run(s3, "bucket", "gold", "gold_abcdef02", "silver_pins.json", "silver"), "ChainError")


def metadata_ingest(tmp_path: Path, gold: str) -> tuple[int, list[str], str]:
    """The exit code, the dbt layers that were ingested and the standard error of the host ingestion of the dbt source for a features run that pins ``gold``."""
    from scripts.infrastructure import run_openmetadata_e2e as e2e

    features, silver = "features_abcdef02", "silver_abcdef03"

    def pin(run: str, source: str, namespace: str) -> bytes:
        return json.dumps({"schema": 1, "run_id": run, "mode": "real", "namespace": namespace, "source_run_id": source, "snapshot_set": {"t": 1}}).encode()

    keys = {
        f"lakehouse/layer_runs/features/{features}/gold_pins.json": pin(features, gold, "gold"),
        f"lakehouse/layer_runs/gold/{gold}/silver_pins.json": pin(gold, silver, "silver"),
    }
    for layer, run in (("silver", silver), ("gold", gold), ("features", features)):
        keys[f"metadata/dbt/{layer}/{run}/manifest.json"] = json.dumps({"layer": layer}).encode()
    seen: list[str] = []

    def workflow(config: dict[str, Any]) -> None:
        source = config["source"]["sourceConfig"]["config"].get("dbtConfigSource")
        if source is not None:
            seen.append(json.loads(Path(source["dbtManifestFilePath"]).read_text())["layer"])

    args, env = e2e.host_ingest_environment(tmp_path, FEATURES_RUN=features)
    args = [*args[:-2], "dbt"]
    code, _, err = e2e.run_host_ingest(args, env, workflow, s3_client=e2e.FakeS3(keys))
    return code, seen, err


@pytest.mark.parametrize("gold", [STAMP, "gold_abcdef01"])
def test_the_host_ingestion_forwards_the_stored_layer_runs_a_pin_resolved_in_either_form(tmp_path: Path, gold: str) -> None:
    code, seen, err = metadata_ingest(tmp_path, gold)
    check(code == 0 and seen == ["silver", "gold", "features"], f"the chain with the gold run {gold} is not ingested: exit {code}, layers {seen}, {err}")


def dbt_run_refused(tmp_path: Path, *items: str, **internal: Any) -> bool:
    """True when ``openmetadata_ingest dbt`` refuses the ``--dbt-run`` items with exit 2. A run that passes reaches the config read, which finds none."""
    from scripts.infrastructure import openmetadata_ingest as ingest

    arguments = ["dbt", "--config-dir", str(tmp_path / "missing"), "--work-dir", str(tmp_path), "--token-env", "TOKEN"]
    for item in items:
        arguments += ["--dbt-run", item]
    try:
        return ingest.main(arguments, **internal) == 2
    except FileNotFoundError:
        return False


def test_the_public_ingest_command_and_the_features_run_input_stay_strict(tmp_path: Path) -> None:
    from scripts.infrastructure import run_openmetadata_e2e as e2e

    check(dbt_run_refused(tmp_path, f"gold={STAMP}"), "the public command takes a stamp layer run")
    check(dbt_run_refused(tmp_path, "gold=gold_abcdef0"), "the public command takes a malformed layer run")
    check(not dbt_run_refused(tmp_path, "gold=gold_abcdef01"), "the public command refuses a layer run of the run ID form")
    check(dbt_run_refused(tmp_path, "gold=gold_abcdef01", "gold=gold_abcdef02", stored_layer_runs=True), "a duplicate layer is taken")
    check(not dbt_run_refused(tmp_path, f"gold={STAMP}", stored_layer_runs=True), "an internally resolved stored stamp run is refused")
    check(dbt_run_refused(tmp_path, "gold=gold_abcdef0", "silver=latest", stored_layer_runs=True), "an internal malformed run is taken")
    args, env = e2e.host_ingest_environment(tmp_path, FEATURES_RUN=STAMP)
    code, _, err = e2e.run_host_ingest([*args[:-2], "dbt"], env, lambda config: None, s3_client=e2e.FakeS3({}))
    check(code == 2 and "FEATURES_RUN must be" in err, f"a stamp FEATURES_RUN input is not refused: {code} {err}")


def test_a_gold_report_reads_the_stamp_run_its_pin_names(tmp_path: Path) -> None:
    from orchestration import layer_report

    pin = {"source_run_id": STAMP}
    access: Any = SimpleNamespace(directory=tmp_path)
    try:
        layer_report.silver_input(access, pin, tmp_path)
    except layer_report.ReportError as error:
        check("names no silver run" not in str(error), f"the gold pin that names a stamp silver run is refused: {error}")
    refused(lambda: layer_report.silver_input(access, {"source_run_id": "silver_abcdef0"}, tmp_path), "ReportError")


# the patterns themselves


def test_the_stored_run_pattern_is_the_stamp_form_and_the_run_id_form_and_nothing_else() -> None:
    from scripts.lakehouse import gold_publish_record as record

    for pattern in (contract.STORED_RUN, record.STORED_RUN_PATTERN):
        for run in (STAMP, NEW, "features_elastic_net_abcdef01_2", "ingestion_retry_abcdef01_2"):
            check(re.fullmatch(pattern, run) is not None, f"{run} is refused")
        for bad in (*BAD, f"{STAMP}\n", f"x{STAMP}", f"{STAMP}0"):
            check(re.fullmatch(pattern, bad) is None, f"{bad!r} is accepted")
    check(re.fullmatch(contract.RUN_ID, STAMP) is None and record.RUN_ID.fullmatch(STAMP) is None, "a new run or request takes the stamp form")
