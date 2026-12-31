"""Cases of the acceptance of the data dictionaries' lineage in the metadata job (``openmetadata_dictionary_edges``).

On a fresh catalog the events that a bronze, silver or gold run sends for its rebuilt dictionaries arrive before the Glue ingestion has catalogued the
dictionaries: the receiver answers them with 200 and draws nothing. The metadata job therefore replays them after that ingestion and reads each edge back. The
catalog, the lineage route and the bucket are stand-ins in memory, so the cases prove this code's own rules and no behavior of the real server. Each case raises
``AssertionError`` on a defect. ``run_openmetadata_e2e`` runs them.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import io
import json
import os
import tarfile
import tempfile
import types
import urllib.parse
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError

from orchestration import ecs_lineage, run_manifest
from scripts import data_key
from scripts.infrastructure import openmetadata_lineage_check_cases as check_cases
from scripts.lakehouse import manifest_source

ROOT = Path(__file__).resolve().parents[2]
API = "http://10.0.1.20:8585/api"
BUCKET = "example-project-data-dev"
BEARER = "synthetic.jwt.token"
RUNS = {"bronze": "bronze_0a1b2c3d", "silver": "silver_0a1b2c3d", "gold": "gold_0a1b2c3d"}
FEATURES_RUN = "features_0a1b2c3d"
REPORT_KEY = f"lakehouse/metadata_checks/lineage/{FEATURES_RUN}/dictionaries.json"
RECORD_KEYS = {
    "bronze": f"lakehouse/bronze_runs/{RUNS['bronze']}/check.json",
    "silver": f"lakehouse/layer_runs/silver/{RUNS['silver']}/publish/dictionary.json",
    "gold": f"lakehouse/layer_runs/gold/{RUNS['gold']}/publish/dictionary.json",
}
LAYERS = ("bronze", "silver", "gold")
# The identity record of the chain's silver run and the staged code archive it names: the metadata job reads the silver declaration from the archive's run
# manifest, checked against the code digest of the silver launch claim.
IDENTITY_KEY = f"lakehouse/layer_runs/silver/{RUNS['silver']}/layer_run.json"
SILVER_CONTRACT = manifest_source.CONTRACTS["silver"]
CODE_RUN = "bronze_abcdef10"  # the code run that staged the archive of the silver run
REVISION = "a" * 40
STAGE_KEY = f"lakehouse/run_stage/{CODE_RUN}/inputs/code.tar.gz"


def declared_today(job: str) -> dict[str, Any]:
    """Today's declaration of a job: a silver run's is its manifest's (that of this checkout's files), any other job's is read from files."""
    if job == "silver":
        return ecs_lineage.declared_from_manifest("silver", manifest_source.from_checkout(ROOT, REVISION))
    return ecs_lineage.declared_lineage(job)


@functools.cache
def staged(overrides: tuple[tuple[str, str], ...] = (), bare: bool = False) -> bytes:
    """The staged code archive of a silver run (a ``git archive`` under the pax header that carries the revision): the run manifest of the files of
    ``overrides`` (today's files otherwise) and a member that is not wanted; ``bare`` has no run manifest."""
    texts = {path: dict(overrides).get(path, (ROOT / path).read_text()) for path in manifest_source.FILES}
    held = manifest_source.from_texts(REVISION, texts).to_bytes()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": REVISION}) as tar:
        for name, body in (("dbt/dbt_project.yml", b"name: hai\n"), *(() if bare else ((run_manifest.MANIFEST_NAME, held),))):
            member = tarfile.TarInfo(name)
            member.size = len(body)
            tar.addfile(member, io.BytesIO(body))
    return buffer.getvalue()


def digest_of(archive: bytes) -> str:
    return hashlib.sha256(archive).hexdigest()


def identity(digest: str, run: str = RUNS["silver"]) -> bytes:
    """The identity record of a silver run: its run, layer and mode, the code run that staged its archive, the archive's digest and its revision."""
    record = {"run_id": run, "layer": "silver", "mode": "real", "code_run": CODE_RUN, "code_sha256": digest, "git_revision": REVISION}
    return json.dumps(record).encode()


def module() -> Any:
    from scripts.infrastructure import openmetadata_dictionary_edges

    return openmetadata_dictionary_edges


def require(condition: object, message: object) -> None:
    if not condition:
        raise AssertionError(message)


def tables_of(layer: str) -> list[str]:
    """The tables whose dictionaries the layer's run rebuilt: every published table of silver and gold, whose publish rebuilds all of them, and two tables of
    bronze, whose load rebuilds the dictionaries of the tables it loaded."""
    names = [item["name"].split(".")[-1] for item in declared_today(layer)["outputs"]]
    return names[:2] if layer == "bronze" else names


def fqn(schema: str, table: str) -> str:
    return ecs_lineage.connector_fqn(ecs_lineage.dataset(schema, table))


def rebuilt(layer: str, names: list[str] | None = None) -> dict[str, Any]:
    """The record of the dictionaries the layer's run rebuilt: those of ``names``, or of today's tables of the layer."""
    uses = layer != "bronze"
    tables = {name: {"describes": str(11 + index), "snapshot": str(21 + index), "glossary": uses} for index, name in enumerate(names or tables_of(layer))}
    part: dict[str, Any] = {
        "namespace": f"{layer}_dictionary",
        "status": "ok",
        "completed_at": "2026-12-16T10:25:00+00:00",
        "lineage": {"glossary_snapshot": "31" if uses else None, "tables": tables},
    }
    if layer == "bronze":
        part |= {"started_at": "2026-12-16T10:05:00+00:00", "rebuilt": sorted(tables), "snapshot_failures": {}}
        part |= {"mirror": {"status": "ok", "tables": dict.fromkeys(sorted(tables), "created")}}
    else:
        written = [*sorted(tables), "glossary"]
        part |= {"tables": dict.fromkeys(written, "3 rows"), "seconds": 41.5, "mirror": {"status": "ok", "tables": dict.fromkeys(written, "created")}}
    return {"run_id": RUNS[layer], "dictionary": part} if layer == "bronze" else {"schema": 1, "run_id": RUNS[layer], **part}


def part_of(layer: str, record: dict[str, Any]) -> dict[str, Any]:
    part: dict[str, Any] = record["dictionary"] if layer == "bronze" else record
    return part


def expected_edges() -> set[tuple[str, str]]:
    found = set()
    for layer in LAYERS:
        for name in tables_of(layer):
            output = fqn(f"{layer}_dictionary", name)
            found.add((fqn(layer, name), output))
            if layer != "bronze":
                found.add((fqn(f"{layer}_dictionary", "glossary"), output))
    return found


class Catalog:
    """A catalog and its lineage route in memory. ``post`` is the route: a COMPLETE draws an edge from each input it holds to each output it holds and every
    event is answered 200, as OpenMetadata answers an event whose datasets it cannot resolve. ``http`` answers the lineage read of one table."""

    def __init__(self, draws: bool = True) -> None:
        self.tables = {name for pair in expected_edges() for name in pair}
        self.edges: set[tuple[str, str]] = set()
        self.draws = draws
        self.posted: list[bytes] = []

    def post(self, url: str, payload: bytes, credential: str, timeout: float = 5.0) -> int:
        require(url == API.removesuffix("/api") and credential == BEARER, f"an event went to {url}")
        self.posted.append(payload)
        event = json.loads(payload)
        if self.draws and event["eventType"] == "COMPLETE":
            sources = [f"glue_mirror.{item['name']}" for item in event["inputs"]]
            targets = [f"glue_mirror.{item['name']}" for item in event["outputs"]]
            self.edges |= {(source, target) for source in sources for target in targets if source in self.tables and target in self.tables}
        return 200

    def http(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None, timeout: float = 20.0) -> tuple[int, Any]:
        path = urllib.parse.urlsplit(url).path
        prefix = "/api/v1/lineage/table/name/"
        require(method == "GET" and path.startswith(prefix) and headers["Authorization"] == f"Bearer {BEARER}", f"{method} {path}")
        name = urllib.parse.unquote(path.removeprefix(prefix))
        if name not in self.tables:
            return 404, {"message": "not found"}
        upstream = sorted(source for source, target in self.edges if target == name)
        return 200, {
            "entity": {"id": f"id-{name}"},
            "nodes": [{"id": f"id-{source}", "fullyQualifiedName": source} for source in upstream],
            "upstreamEdges": [{"fromEntity": f"id-{source}", "toEntity": f"id-{name}"} for source in upstream],
            "downstreamEdges": [],
        }


class Bucket:
    """The records of the chain's runs, and the identity record and staged archive of its silver run (``archive``, today's files by default)."""

    def __init__(self, records: Mapping[str, Any], archive: bytes | None = None) -> None:
        self.objects = {RECORD_KEYS[layer]: json.dumps(record).encode() for layer, record in records.items()}
        stage = staged() if archive is None else archive
        self.objects |= {IDENTITY_KEY: identity(digest_of(stage)), STAGE_KEY: stage}
        self.denied: set[str] = set()

    def get_object(self, **request: Any) -> dict[str, Any]:
        key = str(request["Key"])
        if key in self.denied:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "GetObject")
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[key])}

    def put_object(self, **request: Any) -> dict[str, Any]:
        if not check_cases.base().KEY_ARGUMENTS.items() <= request.items():  # the bucket policy denies a put that does not name the data key
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "refused"}}, "PutObject")
        self.objects[str(request["Key"])] = bytes(request["Body"])
        return {}


def healthy() -> Bucket:
    return Bucket({layer: rebuilt(layer) for layer in LAYERS})


def accept(catalog: Catalog, bucket: Bucket, bronze: str | None = RUNS["bronze"], claimed: str | None = None) -> tuple[int, dict[str, dict[str, str]], str]:
    """The exit code of the acceptance, its rules by name from the report it wrote, and what it printed. ``claimed`` is the code digest of the silver launch
    claim: by default the digest of the archive the bucket holds."""
    out, err = io.StringIO(), io.StringIO()
    environment = {"FEATURES_RUN": FEATURES_RUN, "DATA_BUCKET_NAME": BUCKET}
    digest = claimed if claimed is not None else digest_of(bucket.objects[STAGE_KEY]) if STAGE_KEY in bucket.objects else digest_of(staged())
    layers = {"silver": RUNS["silver"], "gold": RUNS["gold"]}
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = module().run(API, BEARER, environment, catalog.http, bucket, layers, bronze, digest, post=catalog.post)
    said = out.getvalue() + err.getvalue()
    require(REPORT_KEY in bucket.objects, f"no report was written: exit {code}: {said}")
    report = json.loads(bucket.objects[REPORT_KEY])
    require(BEARER not in said and BEARER not in json.dumps(report), "the token is shown")
    return int(code), {item["rule"]: item for item in report["rules"]}, said


def dictionary_edges_are_drawn_by_the_replay_after_glue_ingestion() -> None:
    """Events that arrive before the dictionaries are catalogued are answered 200 and draw nothing. After the Glue ingestion the acceptance replays them, every
    edge of the bronze, silver and gold dictionaries exists and each layer's rule passes. A second run sends the same bytes and changes nothing."""
    catalog = Catalog()
    cataloged = set(catalog.tables)
    catalog.tables = {name for name in cataloged if "_dictionary." not in name}
    evidence = ecs_lineage.S3Evidence(healthy(), BUCKET)
    for layer in LAYERS:
        record = ecs_lineage.read_dictionary_record(evidence, layer, RUNS[layer])
        for line in ecs_lineage.dictionary_replay(layer, RUNS[layer], record, declared_today(layer))[1]:
            require(catalog.post(API.removesuffix("/api"), line.encode(), BEARER) == 200, f"{layer}: an early event was refused")
    require(catalog.edges == set() and catalog.posted, "events before the ingestion drew an edge")
    catalog.tables = cataloged
    catalog.posted = []
    code, rules, said = accept(catalog, healthy())
    require(code == 0, said)
    require(catalog.edges == expected_edges(), f"the edges differ: {sorted(catalog.edges ^ expected_edges())}")
    require({name: rule["verdict"] for name, rule in rules.items()} == {f"dictionary_edges:{layer}": "pass" for layer in LAYERS}, rules)
    first = list(catalog.posted)
    catalog.posted = []
    code, _, said = accept(catalog, healthy())
    require(code == 0 and catalog.posted == first and catalog.edges == expected_edges(), "a second run is not the same")


def a_report_that_names_another_key_is_refused_by_the_store() -> None:
    """The store compares the key of the report with the project's key, not with the one the task holds: a task with another valid ARN keeps no report."""
    bucket, another = healthy(), check_cases.base().STAND_IN_DATA_KEY[:-1] + "e"
    with mock.patch.dict(os.environ, {data_key.VARIABLE: another}):
        try:
            accept(Catalog(), bucket)
        except AssertionError as refusal:
            require("exit 1" in str(refusal) and "AccessDenied" in str(refusal), refusal)
        else:
            raise AssertionError("a report under another key was kept")
    require(REPORT_KEY not in bucket.objects, "the refused report is in the store")


def a_dictionary_without_its_edge_fails_acceptance_by_layer() -> None:
    """One dictionary that the catalog does not hold after the ingestion has no edge: the rule of its layer fails and names it, and the other layers pass."""
    for broken in LAYERS:
        catalog = Catalog()
        missing = fqn(f"{broken}_dictionary", tables_of(broken)[0])
        catalog.tables.discard(missing)
        code, rules, said = accept(catalog, healthy())
        require(code == 1, f"{broken}: {said}")
        verdicts = {name: rule["verdict"] for name, rule in rules.items()}
        require(verdicts == {f"dictionary_edges:{layer}": "fail" if layer == broken else "pass" for layer in LAYERS}, f"{broken}: {verdicts}")
        require(missing in rules[f"dictionary_edges:{broken}"]["detail"] and missing in said, f"{broken}: the dictionary is not named: {said}")


def an_answer_of_200_that_drew_nothing_fails_acceptance() -> None:
    """The receiver's 200 proves nothing: a catalog that accepts every event and draws no edge fails every layer's rule."""
    code, rules, said = accept(Catalog(draws=False), healthy())
    require(code == 1 and {rule["verdict"] for rule in rules.values()} == {"fail"} and len(rules) == 3, said)


def a_missing_glossary_edge_fails_acceptance() -> None:
    """A dictionary that uses its layer's glossary table needs both edges: the one from the table it describes and the one from the glossary."""
    catalog = Catalog()
    catalog.tables.discard(fqn("gold_dictionary", "glossary"))
    code, rules, said = accept(catalog, healthy())
    require(code == 1 and rules["dictionary_edges:gold"]["verdict"] == "fail" and fqn("gold_dictionary", "glossary") in said, said)
    require(rules["dictionary_edges:silver"]["verdict"] == "pass" and rules["dictionary_edges:bronze"]["verdict"] == "pass", rules)


def a_record_that_cannot_be_read_fails_acceptance() -> None:
    """A missing, denied or refused record of a chain run is a failed rule of its layer that names the record: it is never read as nothing to check."""

    def missing(bucket: Bucket, key: str) -> None:
        del bucket.objects[key]

    def denied(bucket: Bucket, key: str) -> None:
        bucket.denied.add(key)

    def broken(bucket: Bucket, key: str) -> None:
        bucket.objects[key] = b"[nope"

    def of_another_run(bucket: Bucket, key: str) -> None:
        bucket.objects[key] = json.dumps({**json.loads(bucket.objects[key]), "run_id": "gold_ffffffff"}).encode()

    changes: list[Callable[[Bucket, str], None]] = [missing, denied, broken, of_another_run]
    for layer in LAYERS:
        for change in changes:
            bucket = healthy()
            change(bucket, RECORD_KEYS[layer])
            code, rules, said = accept(Catalog(), bucket)
            rule = rules[f"dictionary_edges:{layer}"]
            require(code == 1 and rule["verdict"] == "fail" and RECORD_KEYS[layer] in rule["detail"], f"{layer} {change.__name__}: {said}")


def a_run_record_without_its_dictionary_part_fails_acceptance() -> None:
    """A bronze run record that says nothing about dictionaries is not a load that rebuilt none."""
    bucket = Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "bronze": {"run_id": RUNS["bronze"]}})
    code, rules, said = accept(Catalog(), bucket)
    require(code == 1 and rules["dictionary_edges:bronze"]["verdict"] == "fail", said)


def a_failed_rebuild_fails_acceptance() -> None:
    """A publish whose record says a dictionary failed to rebuild fails its layer's rule and names the dictionary, though the others have their edges."""
    record = rebuilt("silver")
    failed = tables_of("silver")[1]
    del record["lineage"]["tables"][failed]
    record |= {"status": "failed", "reason": "1 of 2 dictionaries failed", "tables": {tables_of("silver")[0]: "3 rows", failed: "failed: DeadlineExceeded"}}
    code, rules, said = accept(Catalog(), Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "silver": record}))
    require(code == 1 and rules["dictionary_edges:silver"]["verdict"] == "fail" and failed in rules["dictionary_edges:silver"]["detail"], said)
    whole = {"schema": 1, "run_id": RUNS["gold"], "status": "failed", "reason": "FileNotFoundError", "tables": {}, "seconds": 0.2}
    code, rules, said = accept(Catalog(), Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "gold": whole}))
    require(code == 1 and rules["dictionary_edges:gold"]["verdict"] == "fail" and "FileNotFoundError" in rules["dictionary_edges:gold"]["detail"], said)


def refused_before_any_edge_is_asked_for(layer: str, record: dict[str, Any], *wanted: str) -> None:
    """The acceptance with ``record`` as the layer's record, against a catalog that already holds every edge of an earlier run: the layer's rule fails with each
    of ``wanted`` in its detail, the other layers pass and no event of the layer is replayed, so no old edge can stand for this run's."""
    catalog = Catalog()
    catalog.edges = expected_edges()
    code, rules, said = accept(catalog, Bucket({**{name: rebuilt(name) for name in LAYERS}, layer: record}))
    verdicts = {name: rule["verdict"] for name, rule in rules.items()}
    require(code == 1 and verdicts == {f"dictionary_edges:{name}": "fail" if name == layer else "pass" for name in LAYERS}, f"{layer} {wanted}: {said}")
    detail = rules[f"dictionary_edges:{layer}"]["detail"]
    require(all(text in detail for text in wanted), f"{layer}: {wanted} not all in {detail}")
    require(all(f".{layer}_dictionary." not in payload.decode() for payload in catalog.posted), f"{layer}: events were replayed for a refused record")


def a_bronze_dictionary_whose_snapshot_could_not_be_read_fails_acceptance() -> None:
    """The record is the real one of a load whose rebuild wrote both dictionaries and then got a TimeoutError reading the second's snapshot: it names both as
    rebuilt and the failure, and the acceptance fails on it."""
    from scripts.lakehouse import bronze, bronze_run, dictionary

    names = sorted(tables_of("bronze"))

    def snapshot(spark: Any, namespace: str, name: str) -> int:
        if name == names[1]:
            raise TimeoutError("synthetic catalog timeout")
        return 21

    with mock.patch.object(bronze, "latest_snapshot", snapshot), contextlib.redirect_stderr(io.StringIO()):
        found = dictionary.rebuilt(object(), "bronze_dictionary", list(names), {names[0]: 11, names[1]: 12}, "2026-12-16T10:05:00+00:00")
    job = bronze_run.Job(RUNS["bronze"], mock.MagicMock(), BUCKET, tuple(names), "real")
    report = {"snapshots": {names[0]: 11, names[1]: 12}, "metadata_index": {"generation": "1"}, "dictionary_lineage": found}
    inventory = {"objects": [[names[0], "raw/a.csv", "v1", "0" * 64, 1]]}
    record = bronze_run.run_record(job, report, b"{}", inventory)
    catalog = Catalog()
    catalog.edges = expected_edges()
    code, rules, said = accept(catalog, Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "bronze": record}))
    detail = rules["dictionary_edges:bronze"]["detail"]
    require(code == 1 and rules["dictionary_edges:bronze"]["verdict"] == "fail", f"acceptance passed on {record['dictionary']}\n{said}")
    require(names[1] in detail and "TimeoutError" in detail, f"the dictionary and the failure are not named: {detail}")
    require(found.get("rebuilt") == names, f"the rebuilt dictionaries are not named: {found}")
    require(found.get("snapshot_failures") == {names[1]: "its snapshot cannot be read (TimeoutError)"}, f"the read failure is not recorded: {found}")
    require(set(found["tables"]) == {names[0]} and record["dictionary"]["status"] == "failed", record["dictionary"])


def a_bronze_record_with_partial_or_unattributed_evidence_fails_acceptance() -> None:
    """Each rebuilt dictionary needs its snapshots and each entry needs a rebuilt name. A record that does not say what was rebuilt is not a load that rebuilt
    none, also when it has no entry."""
    first, second = sorted(tables_of("bronze"))

    def without_an_entry(part: dict[str, Any]) -> None:
        del part["lineage"]["tables"][second]

    def without_the_names(part: dict[str, Any]) -> None:
        del part["rebuilt"]

    def nothing_without_the_names(part: dict[str, Any]) -> None:
        del part["rebuilt"]
        part["lineage"]["tables"] = {}

    def an_entry_nobody_rebuilt(part: dict[str, Any]) -> None:
        part["rebuilt"] = [first]

    def without_lineage(part: dict[str, Any]) -> None:
        del part["lineage"]

    def without_the_failures(part: dict[str, Any]) -> None:
        del part["snapshot_failures"]

    changes: list[tuple[Callable[[dict[str, Any]], None], str]] = [
        (without_an_entry, second),
        (without_the_names, "does not name the dictionaries"),
        (nothing_without_the_names, "does not name the dictionaries"),
        (an_entry_nobody_rebuilt, second),
        (without_lineage, "no lineage"),
        (without_the_failures, "snapshot_failures"),
    ]
    for change, wanted in changes:
        record = rebuilt("bronze")
        change(part_of("bronze", record))
        refused_before_any_edge_is_asked_for("bronze", record, wanted)


def a_layer_record_without_complete_rebuild_evidence_fails_acceptance() -> None:
    """A silver or gold publish rebuilds the dictionary of every published table and the glossary table. A record without lineage, without one published table's
    entry or without the glossary snapshot fails its layer, though the catalog holds the edges of an earlier run."""

    def without_lineage(record: dict[str, Any]) -> None:
        del record["lineage"]

    def without_any_entry(record: dict[str, Any]) -> None:
        record["lineage"]["tables"] = {}

    def without_one_table(record: dict[str, Any]) -> None:
        del record["lineage"]["tables"][max(record["lineage"]["tables"])]

    def without_the_glossary(record: dict[str, Any]) -> None:
        record["lineage"]["glossary_snapshot"] = None
        for edge in record["lineage"]["tables"].values():
            edge["glossary"] = False

    for layer in ("gold", "silver"):
        changes: list[tuple[Callable[[dict[str, Any]], None], str]] = [
            (without_lineage, "no lineage"),
            (without_any_entry, "published tables have no rebuild evidence"),
            (without_one_table, max(tables_of(layer))),
            (without_the_glossary, "glossary"),
        ]
        for change, wanted in changes:
            record = rebuilt(layer)
            change(record)
            refused_before_any_edge_is_asked_for(layer, record, wanted)


def a_layer_record_whose_outcomes_are_not_of_its_dictionaries_fails_acceptance() -> None:
    """A successful publish has a rebuild outcome for the dictionary of every published table and of the glossary table. A record whose outcome map is empty,
    lacks one of them or names another table fails its layer before any event is sent, though its lineage and Glue registration are complete."""
    accepted: list[str] = []
    for layer in ("gold", "silver"):
        outcomes = part_of(layer, rebuilt(layer))["tables"]
        last = max(tables_of(layer))
        maps: list[tuple[str, dict[str, str], tuple[str, ...]]] = [
            ("empty", {}, (f"{len(outcomes)} of {len(outcomes)} dictionaries have no rebuild outcome",)),
            ("foreign_only", {"made_up_table": "3 rows"}, (f"{len(outcomes)} of {len(outcomes)} dictionaries have no rebuild outcome",)),
            ("without_the_glossary", {name: rows for name, rows in outcomes.items() if name != "glossary"}, ("1 of", "have no rebuild outcome: glossary")),
            ("without_one_table", {name: rows for name, rows in outcomes.items() if name != last}, ("1 of", f"have no rebuild outcome: {last}")),
            (
                "one_swapped",
                {**{name: rows for name, rows in outcomes.items() if name != last}, "made_up_table": "3 rows"},
                (f"have no rebuild outcome: {last}",),
            ),
            ("one_more", {**outcomes, "made_up_table": "3 rows"}, ("that the publish does not have", "made_up_table")),
        ]
        for label, found, wanted in maps:
            record = rebuilt(layer)
            record["tables"] = found
            try:
                refused_before_any_edge_is_asked_for(layer, record, *wanted)
            except AssertionError as error:
                accepted.append(f"{layer} {label}: {str(error)[:400]}")
    require(not accepted, f"{len(accepted)} outcome maps were not refused:\n" + "\n".join(accepted))


def a_layer_record_without_a_successful_glue_registration_fails_acceptance() -> None:
    """Edges of an earlier run stay in the catalog, so they prove nothing about a run whose dictionaries were not registered in Glue."""
    for layer in ("silver", "gold"):
        written = [*sorted(tables_of(layer)), "glossary"]
        outcomes: list[tuple[Any, str]] = [
            ({"status": "failed", "reason": "AccessDeniedException", "tables": {}}, "AccessDeniedException"),
            ({"status": "skipped", "reason": "the mirror is off", "tables": {}}, "the mirror is off"),
            ({"status": "superseded", "reason": "3 of 3 tables superseded by run gold_4567cdef", "tables": {}}, "superseded by run gold_4567cdef"),
            (None, "no Glue registration"),
            ({"status": "ok", "tables": {}}, "Glue registration"),
            ({"status": "ok", "tables": dict.fromkeys(written[:-1], "created")}, "glossary"),
            ({"status": "ok", "tables": {**dict.fromkeys(written, "created"), written[0]: "failed: Throttling"}}, written[0]),
        ]
        for outcome, wanted in outcomes:
            record = rebuilt(layer)
            if outcome is None:
                del record["mirror"]
            else:
                record["mirror"] = outcome
            refused_before_any_edge_is_asked_for(layer, record, wanted)


def checked_bronze_record(mirror: dict[str, Any] | None) -> dict[str, Any]:
    """The run record that the real check phase makes of a load that rebuilt the two bronze dictionaries and whose loader report holds ``mirror`` (None: a
    report without one). The report names a dictionary's registration ``bronze_dictionary.<table>`` and a bronze table's by the table alone."""
    from scripts.lakehouse import bronze_run

    names = sorted(tables_of("bronze"))
    part = part_of("bronze", rebuilt("bronze"))
    found = {key: part[key] for key in ("started_at", "completed_at", "rebuilt", "snapshot_failures")} | {"tables": part["lineage"]["tables"]}
    report: dict[str, Any] = {"snapshots": dict.fromkeys(names, 11), "metadata_index": {"generation": "1"}, "dictionary_lineage": found}
    if mirror is not None:
        report["mirror"] = mirror
    job = bronze_run.Job(RUNS["bronze"], mock.MagicMock(), BUCKET, tuple(names), "real")
    return bronze_run.run_record(job, report, b"{}", {"objects": [[names[0], "raw/a.csv", "v1", "0" * 64, 1]]})


def a_bronze_dictionary_without_a_successful_glue_registration_fails_acceptance() -> None:
    """A Glue mirror that failed fails no bronze phase and the catalog keeps the edges of earlier runs, so the run record must prove the registration of every
    dictionary the load rebuilt. The registration of the bronze table of the same name is not the dictionary's."""
    first, second = sorted(tables_of("bronze"))
    tables = {first: "created", second: "created"}
    both = {f"bronze_dictionary.{name}": "created" for name in (first, second)}
    throttled = {**tables, **both, f"bronze_dictionary.{second}": "failed: ThrottlingException"}
    denied = {**tables, **dict.fromkeys(both, "failed: AccessDeniedException from Glue")}
    outcomes: list[tuple[dict[str, Any] | None, tuple[str, ...]]] = [
        ({"status": "failed", "reason": "synthetic throttle", "tables": throttled}, ("1 dictionaries", second, "ThrottlingException")),
        ({"status": "unavailable", "reason": "Glue refused", "tables": denied}, ("2 dictionaries", "unavailable", "AccessDeniedException")),
        ({"status": "failed", "reason": "FileNotFoundError", "tables": {}}, ("2 dictionaries", "FileNotFoundError", "no outcome")),
        ({"status": "skipped", "reason": "the mirror is off", "tables": {}}, ("2 dictionaries", "the mirror is off")),
        ({"status": "ok", "tables": tables}, ("2 dictionaries", "no outcome")),
        ({"status": "ok", "tables": {**tables, f"bronze_dictionary.{first}": "created"}}, ("1 dictionaries", f"{second}: no outcome")),
        (None, ("no Glue registration",)),
    ]
    for outcome, wanted in outcomes:
        refused_before_any_edge_is_asked_for("bronze", checked_bronze_record(outcome), *wanted)


def a_bronze_load_whose_dictionaries_are_registered_passes() -> None:
    """Every registration that stands passes: created, updated or unchanged. A bronze table whose own registration failed is not a dictionary that was not
    registered, so it does not fail this acceptance."""
    first, second = sorted(tables_of("bronze"))
    registered = {f"bronze_dictionary.{first}": "updated", f"bronze_dictionary.{second}": "unchanged"}
    outcomes: list[dict[str, Any]] = [
        {"status": "ok", "tables": dict.fromkeys(registered, "created")},
        {"status": "ok", "tables": registered},
        {"status": "failed", "reason": "synthetic table failure", "tables": {first: "failed: ThrottlingException", **registered}},
    ]
    for outcome in outcomes:
        catalog = Catalog()
        code, rules, said = accept(catalog, Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "bronze": checked_bronze_record(outcome)}))
        require(code == 0 and "2 dictionaries" in rules["dictionary_edges:bronze"]["detail"], f"{outcome}: {said}")
        require(catalog.edges == expected_edges(), f"{outcome}: the edges differ: {sorted(catalog.edges ^ expected_edges())}")


def a_layer_whose_registrations_did_not_change_passes() -> None:
    """``unchanged`` is the mirror's answer for registrations that already point at the rebuilt snapshots: that is a successful registration."""
    record = rebuilt("gold")
    record["mirror"] = {"status": "unchanged", "tables": dict.fromkeys(record["mirror"]["tables"], "unchanged")}
    code, _, said = accept(Catalog(), Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "gold": record}))
    require(code == 0, said)


def a_gold_record_whose_glossary_snapshot_is_no_snapshot_id_fails_acceptance() -> None:
    """No gold dictionary of the record uses the glossary, so no edge would name the glossary table, and the catalog does not hold that table. The record's
    glossary snapshot is still a field of the record: text that is no snapshot ID refuses the record before any event is sent."""
    record = rebuilt("gold")
    record["lineage"]["glossary_snapshot"] = "not-a-snapshot"
    for edge in record["lineage"]["tables"].values():
        edge["glossary"] = False
    catalog = Catalog()
    catalog.tables.discard(fqn("gold_dictionary", "glossary"))
    code, rules, said = accept(catalog, Bucket({**{name: rebuilt(name) for name in LAYERS}, "gold": record}))
    rule = rules["dictionary_edges:gold"]
    require(code == 1 and rule["verdict"] == "fail", f"acceptance passed a glossary snapshot that is no snapshot ID: {said}")
    require("lineage.glossary_snapshot" in rule["detail"] and "not-a-snapshot" in rule["detail"], rule["detail"])
    require(all(".gold_dictionary." not in payload.decode() for payload in catalog.posted), "events were replayed for a refused record")


MISSING = object()


def changed(layer: str, path: tuple[str, ...], value: Any) -> dict[str, Any]:
    """The layer's healthy record with the field at ``path`` of its dictionary part set to ``value``, or taken out for ``MISSING``. ``*`` is the record's first
    dictionary. A bronze record keeps its run ID outside the dictionary part."""
    record = rebuilt(layer)
    holder: dict[str, Any] = record if path == ("run_id",) else part_of(layer, record)
    steps = [sorted(tables_of(layer))[0] if step == "*" else step for step in path]
    for step in steps[:-1]:
        holder = holder[step]
    if value is MISSING:
        del holder[steps[-1]]
    else:
        holder[steps[-1]] = value
    return record


def malformed_fields(layer: str) -> list[tuple[tuple[str, ...], Any, str]]:
    """One record field, a value its schema does not allow and what the refusal says. Every field of the layer's record type is here, most of them more than
    once: missing, of another type, and of the right type in another format."""
    first = sorted(tables_of(layer))[0]
    edge = ("lineage", "tables", "*")
    at = f"lineage.tables.{first}"
    found: list[tuple[tuple[str, ...], Any, str]] = [
        (("run_id",), 7, "run_id"),
        (("run_id",), MISSING, "run_id"),
        (("status",), "done", "status"),
        (("status",), True, "status"),
        (("status",), MISSING, "status"),
        (("namespace",), layer, "the record's namespace is"),
        (("namespace",), MISSING, "the record has no namespace"),
        (("completed_at",), "yesterday", "the record's completed_at is"),
        (("completed_at",), "2026-12-16T10:25:00", "the record's completed_at is"),
        (("completed_at",), MISSING, "the record has no completed_at"),
        (("extra",), "x", "extra"),
        (("lineage",), [], "lineage"),
        (("lineage",), MISSING, "no lineage"),
        (("lineage", "extra"), "x", "extra"),
        (("lineage", "glossary_snapshot"), MISSING, "glossary_snapshot"),
        (("lineage", "tables"), [], "lineage.tables"),
        (("lineage", "tables"), MISSING, "lineage.tables"),
        (("lineage", "tables", "Not A Table"), {"describes": "11", "snapshot": "21", "glossary": False}, "'Not A Table'"),
        (edge, "21", at),
        ((*edge, "extra"), "x", "extra"),
        ((*edge, "describes"), MISSING, f"{at}.describes"),
        ((*edge, "describes"), 11, f"{at}.describes"),
        ((*edge, "describes"), "not-a-snapshot", f"{at}.describes"),
        ((*edge, "snapshot"), MISSING, f"{at}.snapshot"),
        ((*edge, "snapshot"), "", f"{at}.snapshot"),
        ((*edge, "snapshot"), "021", f"{at}.snapshot"),
        ((*edge, "snapshot"), "9223372036854775808", f"{at}.snapshot"),
        ((*edge, "snapshot"), "21\n", f"{at}.snapshot"),
        ((*edge, "glossary"), MISSING, f"{at}.glossary"),
        ((*edge, "glossary"), "false", f"{at}.glossary"),
        ((*edge, "glossary"), 0, f"{at}.glossary"),
        ((*edge, "glossary"), None, f"{at}.glossary"),
        (("mirror",), [], "mirror"),
        (("mirror", "extra"), "x", "extra"),
        (("mirror", "status"), "great", "mirror.status"),
        (("mirror", "status"), MISSING, "mirror.status"),
        (("mirror", "reason"), 3, "mirror.reason"),
        (("mirror", "tables"), [], "mirror.tables"),
        (("mirror", "tables"), MISSING, "mirror.tables"),
        (("mirror", "tables", first), 1, f"mirror.tables.{first}"),
        (("mirror", "tables", "Not A Table"), "created", "'Not A Table'"),
    ]
    if layer == "bronze":
        return found + [
            (("started_at",), "soon", "started_at"),
            (("started_at",), MISSING, "started_at"),
            (("rebuilt",), "all", "rebuilt"),
            (("rebuilt",), [*sorted(tables_of(layer)), "Not A Table"], "rebuilt"),
            (("rebuilt",), [*sorted(tables_of(layer)), first], "rebuilt"),
            (("rebuilt",), MISSING, "does not name the dictionaries"),
            (("snapshot_failures",), [], "snapshot_failures"),
            (("snapshot_failures",), MISSING, "snapshot_failures"),
            (("snapshot_failures", first), 1, f"snapshot_failures.{first}"),
            (("snapshot_failures", "Not A Table"), "no snapshot", "'Not A Table'"),
            (("lineage", "glossary_snapshot"), "31", "lineage.glossary_snapshot"),
            ((*edge, "glossary"), True, f"{at}.glossary"),
        ]
    return found + [
        (("schema",), "1", "schema"),
        (("schema",), True, "schema"),
        (("schema",), 2, "schema"),
        (("schema",), MISSING, "schema"),
        (("reason",), "nothing failed", "reason"),
        (("tables",), [], "tables"),
        (("tables",), MISSING, "tables"),
        (("tables", first), 3, f"tables.{first}"),
        (("tables", first), "some rows", f"tables.{first}"),
        (("tables", first), "failed: DeadlineExceeded", f"tables.{first}"),
        (("tables", "Not A Table"), "3 rows", "'Not A Table'"),
        (("seconds",), "41", "seconds"),
        (("seconds",), True, "seconds"),
        (("seconds",), -1, "seconds"),
        (("seconds",), MISSING, "seconds"),
        (("lineage", "glossary_snapshot"), None, "lineage.glossary_snapshot"),
        (("lineage", "glossary_snapshot"), False, "lineage.glossary_snapshot"),
        (("lineage", "glossary_snapshot"), 31, "lineage.glossary_snapshot"),
        (("lineage", "glossary_snapshot"), "0", "lineage.glossary_snapshot"),
        (("lineage", "glossary_snapshot"), "not-a-snapshot", "lineage.glossary_snapshot"),
    ]


def every_field_of_a_dictionary_record_is_checked_before_any_decision() -> None:
    """Each record type that the acceptance reads has one schema. A record with one field that its schema does not allow is refused with that field's name, its
    layer alone fails and none of its events is sent, though the catalog holds every edge of an earlier run."""
    accepted: list[str] = []
    for layer in LAYERS:
        for path, value, wanted in malformed_fields(layer):
            try:
                refused_before_any_edge_is_asked_for(layer, changed(layer, path, value), wanted)
            except AssertionError as error:
                shown = "missing" if value is MISSING else repr(value)
                accepted.append(f"{layer} {'.'.join(path)} = {shown}: {str(error)[:400]}")
    require(not accepted, f"{len(accepted)} malformed records were not refused by their field:\n" + "\n".join(accepted))


def every_field_of_a_failed_layer_record_is_checked_before_any_decision() -> None:
    """A failed publish's record has a shape of its own, with its reason. A malformed one is refused for its field and not reported as that failure."""
    accepted: list[str] = []
    for layer in ("silver", "gold"):
        whole = {"schema": 1, "run_id": RUNS[layer], "status": "failed", "reason": "FileNotFoundError", "tables": {}, "seconds": 0.2}
        changes: list[tuple[dict[str, Any], str]] = [
            ({key: value for key, value in whole.items() if key != "reason"}, "the record has no reason"),
            ({**whole, "reason": 7}, "reason"),
            ({**whole, "seconds": "soon"}, "seconds"),
            ({**whole, "tables": {"glossary": "who knows"}}, "tables.glossary"),
            ({**whole, "lineage": {"glossary_snapshot": "not-a-snapshot", "tables": {}}}, "lineage.glossary_snapshot"),
            ({**whole, "completed_at": "later"}, "completed_at"),
        ]
        for record, wanted in changes:
            try:
                refused_before_any_edge_is_asked_for(layer, record, f"the record's {wanted}" if wanted in record or "." in wanted else wanted)
            except AssertionError as error:
                accepted.append(f"{layer} {wanted}: {str(error)[:400]}")
    require(not accepted, f"{len(accepted)} malformed failed records were not refused by their field:\n" + "\n".join(accepted))


def the_records_that_a_publish_writes_pass_their_schema() -> None:
    """The schema of a silver or gold record is the shape that the publish writes: the record of a rebuild that the real step makes is accepted whole, and the
    record of one that could not start is refused for its own reason."""
    from scripts.lakehouse import gold_publish, layer_dictionary

    for layer in ("silver", "gold"):
        head = {"run_id": RUNS[layer], "snapshot_set": {name: 11 + index for index, name in enumerate(tables_of(layer))}}
        for found, wanted in ((head, None), (None, "no committed snapshot set exists")):
            with tempfile.TemporaryDirectory() as folder:
                ctx: Any = types.SimpleNamespace(
                    plan=types.SimpleNamespace(namespaces={"real": layer}),
                    mode="real",
                    run_id=RUNS[layer],
                    config_root=ROOT,
                    spark=object(),
                    path=lambda name, folder=folder: Path(folder) / name,
                )

                def registered(ctx: Any, space: str, names: list[str], run_id: str) -> dict[str, Any]:
                    return {"status": "ok", "tables": dict.fromkeys(names, "created")}

                with (
                    mock.patch.object(gold_publish, "published_head", lambda ctx, found=found: found),
                    mock.patch.object(gold_publish, "ensure_namespace", lambda ctx, space: None),
                    mock.patch.object(gold_publish, "iceberg_columns", lambda ctx, name, snapshot: [("county_fips", "string")]),
                    mock.patch.object(gold_publish, "main_snapshot", lambda ctx, space, name, budget: 4_611_686_018_427_387_904),
                    mock.patch.object(layer_dictionary, "replace_table", lambda spark, name, rows, schema: len(rows)),
                    mock.patch.object(gold_publish, "mirror_dictionaries", registered),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    gold_publish.dictionaries_after_commit(ctx)
                record = json.loads((Path(folder) / "dictionary.json").read_bytes())
            if wanted is None:
                code, rules, said = accept(Catalog(), Bucket({**{name: rebuilt(name) for name in LAYERS}, layer: record}))
                require(code == 0, f"{layer}: the record the publish wrote is refused: {record}\n{said}")
            else:
                refused_before_any_edge_is_asked_for(layer, record, "the rebuild did not succeed", wanted)


def each_layer_record_is_read_once() -> None:
    """The record that is validated is the record whose events are replayed and whose edges are read back."""
    bucket = healthy()
    reads: list[str] = []
    real = bucket.get_object

    def counted(**request: Any) -> dict[str, Any]:
        reads.append(str(request["Key"]))
        return real(**request)

    with mock.patch.object(bucket, "get_object", counted):
        code, _, said = accept(Catalog(), bucket)
    require(code == 0, said)
    require(sorted(reads) == sorted([*RECORD_KEYS.values(), IDENTITY_KEY, STAGE_KEY]), f"the records read: {reads}")


def a_bronze_load_that_rebuilt_nothing_passes() -> None:
    """A rerun of bronze that changed no table rebuilt no dictionary: its record says so and there is no registration and no edge to ask for."""
    record = rebuilt("bronze")
    record["dictionary"]["rebuilt"] = []
    del record["dictionary"]["mirror"]
    record["dictionary"]["lineage"]["tables"] = {}
    catalog = Catalog()
    code, rules, said = accept(catalog, Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "bronze": record}))
    require(code == 0 and "0 dictionaries" in rules["dictionary_edges:bronze"]["detail"], said)
    require(all("bronze_dictionary" not in payload.decode() for payload in catalog.posted), "an event was sent for a dictionary that was not rebuilt")


def a_chain_without_a_bronze_run_says_so() -> None:
    """A silver run that was started on ``latest`` names no bronze run. The bronze rule says that nothing was checked, and silver and gold are still checked."""
    code, rules, said = accept(Catalog(), healthy(), bronze=None)
    require(code == 0 and "names no bronze run" in rules["dictionary_edges:bronze"]["detail"], said)
    require({rule["verdict"] for rule in rules.values()} == {"pass"} and len(rules) == 3, rules)


def a_refused_send_fails_acceptance() -> None:
    catalog = Catalog()

    def refused(url: str, payload: bytes, credential: str, timeout: float = 5.0) -> int:
        raise ecs_lineage.DeliveryFailed("the receiver answered HTTP 403")

    with mock.patch.object(catalog, "post", refused):
        code, rules, said = accept(catalog, healthy())
    require(code == 1 and all("HTTP 403" in rule["detail"] for rule in rules.values()), said)


def a_catalog_that_does_not_answer_ends_at_the_deadline() -> None:
    catalog = Catalog()
    now = [0.0]

    def slow(*arguments: Any, **keywords: Any) -> tuple[int, Any]:
        now[0] += module().DEADLINE_SECONDS
        return 200, {}

    clock = types.SimpleNamespace(monotonic=lambda: now[0])
    with (
        mock.patch.object(catalog, "http", slow),
        mock.patch.object(check_cases.check(), "time", clock),
        mock.patch.object(module(), "time", clock),
    ):
        code, rules, said = accept(catalog, healthy())
    require(code == 1 and "deadline" in rules, said)


def host_ingest_replays_the_dictionary_edges_before_the_lineage_check() -> None:
    """The metadata job runs the acceptance for the silver and gold runs of the chain, the bronze run of silver's claim and the code digest that claim bound. A
    failed acceptance fails the task and the lineage check still runs."""
    from scripts.infrastructure import openmetadata_chain, openmetadata_dictionary_edges, openmetadata_host_ingest, openmetadata_lineage_check, startup_check

    calls: list[tuple[Any, ...]] = []

    def dictionaries(
        api: str, token: str, environment: Mapping[str, str], http: Any, s3: Any, layers: Mapping[str, str], bronze: str | None, silver_digest: str | None
    ) -> int:
        calls.append(("dictionary_edges", dict(layers), bronze, silver_digest))
        return 1

    def lineage(*arguments: Any) -> int:
        calls.append(("lineage_check",))
        return 0

    env = {"OM_API": API, "OM_INGESTION_TOKEN": BEARER, "FEATURES_RUN": FEATURES_RUN, "DATA_BUCKET_NAME": BUCKET}
    runs = {"silver": RUNS["silver"], "gold": RUNS["gold"], "features": FEATURES_RUN}
    out, err = io.StringIO(), io.StringIO()
    with (
        mock.patch.object(startup_check, "check_phase", lambda *names: None),
        mock.patch.object(openmetadata_chain, "layer_runs", lambda s3, bucket, run: runs),
        mock.patch.object(openmetadata_chain, "silver_claim", lambda s3, bucket, run: (RUNS["bronze"], "c" * 64)),
        mock.patch.object(openmetadata_dictionary_edges, "run", dictionaries),
        mock.patch.object(openmetadata_lineage_check, "run", lineage),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        code = openmetadata_host_ingest.main(
            ["--config-dir", "unused", "--work-dir", "unused", "dictionary_edges", "lineage_check"], env=env, s3_client=object()
        )
    require(calls == [("dictionary_edges", runs, RUNS["bronze"], "c" * 64), ("lineage_check",)], f"{calls}\n{err.getvalue()}")
    require(code == 1, f"exit {code}")


def silver_events(catalog: Catalog) -> list[bytes]:
    return [payload for payload in catalog.posted if b"silver_dictionary" in payload]


def a_silver_run_is_judged_by_the_tables_of_its_staged_manifest() -> None:
    """The silver dictionaries are judged by the publish contract of the run's own staged code, never by today's files: a run staged with one table more than
    today's contract passes with that table's dictionary, and a run staged with one table fewer refuses the entry of the table it did not publish."""
    contract = json.loads((ROOT / SILVER_CONTRACT).read_text())
    today = sorted(contract["publish"]["tables"])
    more = {**contract, "publish": {**contract["publish"], "tables": {**contract["publish"]["tables"], "added_silver_table": {"merge_key": ["added_key"]}}}}
    archive = staged(((SILVER_CONTRACT, json.dumps(more)),))
    catalog = Catalog()
    catalog.tables |= {fqn("silver", "added_silver_table"), fqn("silver_dictionary", "added_silver_table")}
    record = rebuilt("silver", [*tables_of("silver"), "added_silver_table"])
    code, rules, said = accept(catalog, Bucket({**{layer: rebuilt(layer) for layer in LAYERS}, "silver": record}, archive))
    require(code == 0 and rules["dictionary_edges:silver"]["verdict"] == "pass", f"a run staged with one table more: {said}")
    require((fqn("silver", "added_silver_table"), fqn("silver_dictionary", "added_silver_table")) in catalog.edges, "the added table's edge is drawn")
    fewer = {**contract, "publish": {**contract["publish"], "tables": {name: contract["publish"]["tables"][name] for name in today[1:]}}}
    catalog = Catalog()
    code, rules, said = accept(catalog, Bucket({layer: rebuilt(layer) for layer in LAYERS}, staged(((SILVER_CONTRACT, json.dumps(fewer)),))))
    rule = rules["dictionary_edges:silver"]
    require(code == 1 and rule["verdict"] == "fail" and today[0] in rule["detail"], f"a run staged with one table fewer: {said}")
    require(rules["dictionary_edges:bronze"]["verdict"] == "pass" and rules["dictionary_edges:gold"]["verdict"] == "pass", rules)
    require(silver_events(catalog) == [], "a refused silver record sends no event")


def an_archive_that_is_not_the_claimed_code_fails_silver_with_no_event() -> None:
    """The silver declaration is read from the code the launch claim bound: an archive that does not hash to the claim's digest, and an identity record and
    archive that agree with each other on other code than the claim's, each fail ``dictionary_edges:silver`` before any silver event is posted."""
    other = staged(((SILVER_CONTRACT, (ROOT / SILVER_CONTRACT).read_text() + "\n"),))
    swapped = healthy()
    swapped.objects[STAGE_KEY] = other
    agreed = Bucket({layer: rebuilt(layer) for layer in LAYERS}, other)
    for name, bucket in (("an archive of other bytes", swapped), ("an identity and archive of other code", agreed)):
        catalog = Catalog()
        code, rules, said = accept(catalog, bucket, claimed=digest_of(staged()))
        rule = rules["dictionary_edges:silver"]
        require(code == 1 and rule["verdict"] == "fail", f"{name}: {said}")
        require(rules["dictionary_edges:bronze"]["verdict"] == "pass" and rules["dictionary_edges:gold"]["verdict"] == "pass", f"{name}: {rules}")
        require(silver_events(catalog) == [], f"{name}: a silver event was posted")


def a_silver_run_whose_staged_code_cannot_be_read_fails_silver_by_name() -> None:
    """A missing identity record, an archive staged before run manifests and a denied archive each fail the silver rule and name what was not read, while the
    bronze and gold dictionaries are still judged."""

    def missing(bucket: Bucket) -> None:
        del bucket.objects[IDENTITY_KEY]

    def denied(bucket: Bucket) -> None:
        bucket.denied.add(STAGE_KEY)

    changes = [("no identity record", healthy, missing, IDENTITY_KEY), ("denied archive", healthy, denied, STAGE_KEY)]
    changes.append(
        ("archive without a manifest", lambda: Bucket({layer: rebuilt(layer) for layer in LAYERS}, staged(bare=True)), lambda bucket: None, STAGE_KEY)
    )
    for name, make, change, key in changes:
        bucket = make()
        change(bucket)
        code, rules, said = accept(Catalog(), bucket)
        rule = rules["dictionary_edges:silver"]
        require(code == 1 and rule["verdict"] == "fail" and key in rule["detail"] and key in said, f"{name}: {said}")
        require(rules["dictionary_edges:bronze"]["verdict"] == "pass" and rules["dictionary_edges:gold"]["verdict"] == "pass", f"{name}: {rules}")


CASES: list[Callable[[], None]] = [
    dictionary_edges_are_drawn_by_the_replay_after_glue_ingestion,
    a_report_that_names_another_key_is_refused_by_the_store,
    a_dictionary_without_its_edge_fails_acceptance_by_layer,
    an_answer_of_200_that_drew_nothing_fails_acceptance,
    a_missing_glossary_edge_fails_acceptance,
    a_record_that_cannot_be_read_fails_acceptance,
    a_run_record_without_its_dictionary_part_fails_acceptance,
    a_failed_rebuild_fails_acceptance,
    a_bronze_dictionary_whose_snapshot_could_not_be_read_fails_acceptance,
    a_bronze_record_with_partial_or_unattributed_evidence_fails_acceptance,
    a_layer_record_without_complete_rebuild_evidence_fails_acceptance,
    a_layer_record_whose_outcomes_are_not_of_its_dictionaries_fails_acceptance,
    a_layer_record_without_a_successful_glue_registration_fails_acceptance,
    a_bronze_dictionary_without_a_successful_glue_registration_fails_acceptance,
    a_bronze_load_whose_dictionaries_are_registered_passes,
    a_layer_whose_registrations_did_not_change_passes,
    a_gold_record_whose_glossary_snapshot_is_no_snapshot_id_fails_acceptance,
    every_field_of_a_dictionary_record_is_checked_before_any_decision,
    every_field_of_a_failed_layer_record_is_checked_before_any_decision,
    the_records_that_a_publish_writes_pass_their_schema,
    each_layer_record_is_read_once,
    a_bronze_load_that_rebuilt_nothing_passes,
    a_chain_without_a_bronze_run_says_so,
    a_refused_send_fails_acceptance,
    a_catalog_that_does_not_answer_ends_at_the_deadline,
    host_ingest_replays_the_dictionary_edges_before_the_lineage_check,
    a_silver_run_is_judged_by_the_tables_of_its_staged_manifest,
    an_archive_that_is_not_the_claimed_code_fails_silver_with_no_event,
    a_silver_run_whose_staged_code_cannot_be_read_fails_silver_by_name,
]
