"""Draw the lineage edges of the data dictionaries in the persistent OpenMetadata catalog and accept them only when the catalog holds them.

A bronze load and a silver or gold publish send one lineage event for each data dictionary they rebuild. On a fresh catalog the dictionaries are not catalogued
when those events arrive, and OpenMetadata answers an event whose datasets it cannot resolve with HTTP 200 and draws nothing, so the answer proves nothing. This
is the ``dictionary_edges`` source of ``openmetadata_host_ingest``: it runs in the metadata job after the Glue ingestion, for the silver and gold runs of the
job's chain and the bronze run that the chain's silver run was bound to. For each of them it reads the run's record of the dictionaries it rebuilt once,
requires that the record proves the rebuild (``evidence_problem``), replays its events (``orchestration.ecs_lineage.dictionary_replay``) to the lineage route
with the ingestion bot token, whose role is the lineage bot's, and reads the upstream edges of every rebuilt dictionary back. The catalog keeps the edges of
earlier runs, so no edge is asked for until the record has passed.

One rule per layer, ``dictionary_edges:<layer>``, and the task fails by name when one fails:

- the run's record cannot be read or is missing;
- the record does not have the schema of its type (``record_problem``): every field's presence, type and format is checked before anything is decided from it;
- the record is of another run, or says that a dictionary failed to rebuild;
- a bronze record does not name what its load rebuilt, or names a rebuilt dictionary without its snapshots or without a successful Glue registration (a load
  that rebuilt none says so with no names);
- a silver or gold record does not have the rebuild outcomes of exactly the published tables' dictionaries and the glossary table, or lacks the snapshots of
  one of them or a successful Glue registration of each of them. The published tables of a silver run are those of the run manifest of its own staged code
  archive, which must hash to the code digest of its launch claim (``ecs_lineage.manifest_declared``): an identity record or archive that is missing, denied,
  of other code or without a manifest fails the silver rule by name, and the bronze and gold rules are still judged. Bronze and gold are declared by files;
- the lineage route refuses an event or does not answer;
- a rebuilt dictionary is not in the catalog, or lacks the edge from the table it describes or, where it uses it, from its layer's glossary table.

A chain whose silver run names no bronze run has no bronze record to read, and the bronze rule says so. A catalog that does not answer and a check that passes
its deadline fail as ``catalog_read`` and ``deadline``, and no other rule is judged then.

The result is written to ``lakehouse/metadata_checks/lineage/<features run>/dictionaries.json``, beside the report of ``openmetadata_lineage_check``, and a
one-line JSON summary goes to standard output. A repeat sends the same events and draws the same edges. Output names tables, keys and status codes, never the
token.
"""

from __future__ import annotations

import json
import re
import sys
import time
import urllib.parse
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from typing import Any

from orchestration import ecs_lineage
from scripts.infrastructure import openmetadata_lineage_check as lineage_check
from scripts.infrastructure.openmetadata_raw_files import http_request

LAYERS = ("bronze", "silver", "gold")
# The whole acceptance: two events per rebuilt dictionary at the 0.22 s each that the lineage deadlines are sized for (141 s for the 106 bronze, 143 silver
# and 71 gold dictionaries of the largest full chain) and one lineage read per dictionary, with room for a slow catalog.
DEADLINE_SECONDS = 900.0
REPORT_KEY = "lakehouse/metadata_checks/lineage/{run}/dictionaries.json"
SHOWN = 20
REGISTERED = frozenset({"created", "updated", "unchanged"})  # the outcomes of a registration that stands (glue_mirror.register); unchanged also as a status
Post = Callable[..., int]
SNAPSHOT_IDS = range(1, 2**63)  # Iceberg's snapshot ID: a positive signed 64-bit long
MIRROR_STATUSES = ("ok", "unchanged", "failed", "skipped", "unavailable")  # the statuses a Glue mirror reports (bronze_mirror.MIRROR_STATUSES)
ROWS_WRITTEN = re.compile(r"[0-9]+ rows")  # the outcome of a dictionary that a silver or gold publish rebuilt
FAILED = "failed: "  # how the outcome of one that it could not rebuild begins

# A schema answers why a value is not valid at ``where``, a dotted path into the record, or ``""``.
Schema = Callable[[Any, str], str]


def value_of(wanted: str, valid: Callable[[Any], bool]) -> Schema:
    def problem(value: Any, where: str) -> str:
        return "" if valid(value) else f"the record's {where} is {repr(value)[:120]}, not {wanted}"

    return problem


def object_of(required: Mapping[str, Schema], optional: Mapping[str, Schema] | None = None, missing: Mapping[str, str] | None = None) -> Schema:
    """An object with every field of ``required``, any of ``optional`` and no other. ``missing`` words the refusal of a required field that is absent."""
    fields = {**required, **(optional or {})}

    def problem(value: Any, where: str) -> str:
        if type(value) is not dict:
            return f"the record's {where} is {repr(value)[:120]}, not an object"
        at = f"{where}." if where != "" else ""
        for key in required:
            if key not in value:
                return (missing or {}).get(key, f"the record has no {at}{key}")
        unknown = sorted(set(value) - set(fields))
        if len(unknown) > 0:
            return f"the record holds fields that its schema does not have: {', '.join(f'{at}{key}' for key in unknown[:SHOWN])}"
        for key, field in fields.items():
            if key in value and (found := field(value[key], f"{at}{key}")) != "":
                return found
        return ""

    return problem


def by_table(item: Schema) -> Schema:
    """An object with one ``item`` per table, by table name."""

    def problem(value: Any, where: str) -> str:
        if type(value) is not dict:
            return f"the record's {where} is {repr(value)[:120]}, not an object by table name"
        for name, entry in value.items():
            if ecs_lineage.IDENTIFIER.fullmatch(name) is None:
                return f"the record's {where} has the key {repr(name)[:120]}, which is not a table name"
            if (found := item(entry, f"{where}.{name}")) != "":
                return found
        return ""

    return problem


def is_snapshot(value: Any) -> bool:
    """A snapshot ID as a record writes the catalog's: the decimal digits of the Iceberg long, as text."""
    return type(value) is str and ecs_lineage.SNAPSHOT_ID.fullmatch(value) is not None and int(value) in SNAPSHOT_IDS


def is_utc_time(value: Any) -> bool:
    try:
        ecs_lineage.timestamp_text(value, "")
    except ecs_lineage.LineageRefused:
        return False
    return True


def is_table_names(value: Any) -> bool:
    if type(value) is not list or not all(type(name) is str and ecs_lineage.IDENTIFIER.fullmatch(name) is not None for name in value):
        return False
    return len(set(value)) == len(value)


TEXT = value_of("text", lambda value: type(value) is str)
SNAPSHOT = value_of("a snapshot ID", is_snapshot)
TIME = value_of("a UTC time", is_utc_time)
MIRROR = object_of(
    {"status": value_of(f"one of {', '.join(MIRROR_STATUSES)}", lambda value: type(value) is str and value in MIRROR_STATUSES), "tables": by_table(TEXT)},
    {"reason": TEXT},
)


def lineage_of(glossary_snapshot: Schema, uses_glossary: Schema) -> Schema:
    edge = object_of({"describes": SNAPSHOT, "snapshot": SNAPSHOT, "glossary": uses_glossary})
    return object_of({"glossary_snapshot": glossary_snapshot, "tables": by_table(edge)})


def record_schema(layer: str, status: str) -> Schema:
    """The schema of the record of a run of ``layer`` whose rebuild ended ``status``: the ``dictionary`` part of a bronze run record under that record's run ID
    (``bronze_run.run_record``), or a silver or gold publish's ``dictionary.json`` (``gold_publish.dictionaries_after_commit``). A publish that succeeded has
    the snapshot of its glossary table and rows for every dictionary; one that failed gives its reason and has what it got to."""
    common = {"run_id": TEXT, "status": value_of("ok or failed", lambda value: value in ("ok", "failed"))}
    namespace = value_of(f"{layer}_dictionary", lambda value: value == f"{layer}_dictionary")
    if layer == "bronze":
        no_glossary = value_of("null: bronze has no glossary table", lambda value: value is None)
        fields = {
            **common,
            "namespace": namespace,
            "started_at": TIME,
            "completed_at": TIME,
            "rebuilt": value_of("a list of different table names", is_table_names),
            "snapshot_failures": by_table(TEXT),
            "lineage": lineage_of(no_glossary, value_of("false: bronze has no glossary table", lambda value: value is False)),
        }
        missing = {
            "lineage": "the record has no lineage",
            "rebuilt": "the record does not name the dictionaries that the load rebuilt",
            "snapshot_failures": "the record has no snapshot_failures, so it does not say that the snapshot of every rebuilt dictionary was read",
        }
        return object_of(fields, {"mirror": MIRROR}, missing)
    uses_glossary = value_of("a boolean", lambda value: type(value) is bool)
    publish = {
        **common,
        "schema": value_of("1", lambda value: type(value) is int and value == 1),
        "seconds": value_of("a number of seconds", lambda value: type(value) in (int, float) and 0 <= value < float("inf")),
    }
    if status == "ok":
        fields = {
            **publish,
            "namespace": namespace,
            "tables": by_table(value_of("a count of rows", lambda value: type(value) is str and ROWS_WRITTEN.fullmatch(value) is not None)),
            "completed_at": TIME,
            "lineage": lineage_of(SNAPSHOT, uses_glossary),
        }
        return object_of(fields, {"mirror": MIRROR}, {"lineage": "the record has no lineage"})
    outcome = value_of(
        "a count of rows or a failure", lambda value: type(value) is str and (ROWS_WRITTEN.fullmatch(value) is not None or value.startswith(FAILED))
    )
    snapshot_or_none = value_of("a snapshot ID or null", lambda value: value is None or is_snapshot(value))
    reached = {"namespace": namespace, "completed_at": TIME, "lineage": lineage_of(snapshot_or_none, uses_glossary), "mirror": MIRROR}
    return object_of({**publish, "tables": by_table(outcome), "reason": TEXT}, reached)


def record_problem(layer: str, record: Mapping[str, Any]) -> str:
    """Why ``record`` does not have the schema of its type, or ``""``. Nothing is decided from a record before this has answered ``""``."""
    return record_schema(layer, "failed" if record.get("status") == "failed" else "ok")(dict(record), "")


def failed_rebuilds(record: Mapping[str, Any]) -> str:
    """What a valid record says went wrong with its dictionaries, or ``""`` for a record whose status is ok."""
    if record["status"] == "ok":
        return ""
    failed = sorted(name for name, outcome in record.get("tables", {}).items() if outcome.startswith(FAILED))
    if len(failed) > 0:
        return f"{len(failed)} dictionaries failed to rebuild: {', '.join(failed[:SHOWN])}"
    return f"the rebuild did not succeed: {record.get('reason', 'no reason recorded')[:300]}"


def unregistered_problem(mirror: Mapping[str, Any], names: Collection[str]) -> str:
    """Why ``mirror``, the Glue registration that a valid record holds, has no registration that stands of the dictionary of each of ``names``, or ``""``."""
    outcomes = mirror["tables"]
    unregistered = sorted(name for name in names if outcomes.get(name) not in REGISTERED)
    if len(unregistered) == 0:
        return ""
    named = "; ".join(f"{name}: {outcomes.get(name, 'no outcome')[:300]}" for name in unregistered[:SHOWN])
    return f"{len(unregistered)} dictionaries have no successful Glue registration: {named}"


def bronze_registration_problem(record: Mapping[str, Any], names: Collection[str]) -> str:
    """Why a bronze run's record does not prove the Glue registration of the dictionaries ``names`` that its load rebuilt, or ``""``. Only their own outcomes
    count: the mirror's status is also failed when a bronze table's registration failed."""
    if len(names) == 0:
        return ""
    if "mirror" not in record:
        return "the record holds no Glue registration of the dictionaries"
    mirror = record["mirror"]
    if (refused := unregistered_problem(mirror, names)) != "":
        cause = f": {mirror['reason'][:300]}" if "reason" in mirror else ""
        return f"{refused} (the Glue mirror was {mirror['status']}{cause})"
    return ""


def bronze_problem(record: Mapping[str, Any]) -> str:
    """Why a valid bronze record does not prove the dictionaries its load rebuilt, or ``""``. One that rebuilt none passes only with its empty list of names."""
    names, failures, entries = record["rebuilt"], record["snapshot_failures"], record["lineage"]["tables"]
    lacking = sorted((set(names) - set(entries)) | set(failures))
    if len(lacking) > 0:
        named = "; ".join(f"{name}: {failures.get(name, 'no entry')[:300]}" for name in lacking[:SHOWN])
        return f"{len(lacking)} rebuilt dictionaries have no snapshot evidence: {named}"
    unattributed = sorted(set(entries) - set(names))
    if len(unattributed) > 0:
        return f"{len(unattributed)} entries are of dictionaries that the record does not name as rebuilt: {', '.join(unattributed[:SHOWN])}"
    refused = failed_rebuilds(record)
    return refused if refused != "" else bronze_registration_problem(record, names)


def publish_problem(layer: str, record: Mapping[str, Any], declared: Mapping[str, Any]) -> str:
    """Why a valid silver or gold record does not prove that its publish rebuilt and registered the dictionary of every published table and the glossary table,
    or ``""``. ``declared`` is the run's declaration, which names its published tables."""
    if (refused := failed_rebuilds(record)) != "":
        return refused
    published = {str(item["name"]).rsplit(".", 1)[-1] for item in declared["outputs"]}
    dictionaries, outcomes = {*published, ecs_lineage.GLOSSARY_TABLE}, set(record["tables"])
    unwritten = sorted(dictionaries - outcomes)
    if len(unwritten) > 0:
        return f"{len(unwritten)} of {len(dictionaries)} dictionaries have no rebuild outcome: {', '.join(unwritten[:SHOWN])}"
    foreign = sorted(outcomes - dictionaries)
    if len(foreign) > 0:
        return f"{len(foreign)} rebuild outcomes are of dictionaries that the publish does not have: {', '.join(foreign[:SHOWN])}"
    lacking = sorted(published - set(record["lineage"]["tables"]))
    if len(lacking) > 0 or len(published) == 0:
        return f"{len(lacking)} of {len(published)} published tables have no rebuild evidence: {', '.join(lacking[:SHOWN])}"
    if "mirror" not in record:
        return "the record holds no Glue registration of the dictionaries"
    mirror = record["mirror"]
    if mirror["status"] not in ("ok", "unchanged"):
        return f"the Glue registration of the dictionaries did not succeed: {mirror['status']}: {mirror.get('reason', 'no reason recorded')[:300]}"
    return unregistered_problem(mirror, dictionaries)


def evidence_problem(layer: str, run_id: str, record: Any, declared: Mapping[str, Any]) -> str:
    """Why ``record`` does not prove the data dictionaries of the layer run ``run_id`` declared by ``declared``, or ``""``. Absent, malformed, partial or
    unattributed evidence is a refusal, and a record is read against its schema first."""
    if type(record) is not dict:
        return "missing, or it holds no record of rebuilt data dictionaries"
    if (refused := record_problem(layer, record)) != "":
        return refused
    if record["run_id"] != run_id:
        return f"belongs to another run ({record['run_id']!r})"
    return bronze_problem(record) if layer == "bronze" else publish_problem(layer, record, declared)


def upstream(client: lineage_check.Client, api: str, fqn: str) -> set[str] | None:
    """The names of the tables with a direct edge into ``fqn``, or None when the catalog holds no such table."""
    status, answer = client.get(f"{api}/v1/lineage/table/name/{urllib.parse.quote(fqn, safe='')}?upstreamDepth=1&downstreamDepth=0")
    if status == 404:
        return None
    if status != 200 or not isinstance(answer, dict):
        raise lineage_check.CheckFailed(f"the lineage of {fqn} cannot be read: HTTP {status}")
    entity = str((answer.get("entity") or {}).get("id") or "")
    names = {str(node.get("id")): str(node.get("fullyQualifiedName")) for node in answer.get("nodes") or [] if isinstance(node, dict)}
    edges = [edge for edge in answer.get("upstreamEdges") or [] if isinstance(edge, dict) and entity and str(edge.get("toEntity")) == entity]
    return {names.get(str(edge.get("fromEntity")), str(edge.get("fromEntity"))) for edge in edges}


def missing_edges(client: lineage_check.Client, api: str, rebuilt: list[tuple[str, list[dict[str, Any]], dict[str, Any]]]) -> list[str]:
    """One line for each rebuilt dictionary that is not in the catalog and for each edge into one that the catalog does not hold."""
    found = []
    for _, inputs, output in rebuilt:
        target = ecs_lineage.connector_fqn({"namespace": output["namespace"], "name": output["name"]})
        held = upstream(client, api, target)
        if held is None:
            found.append(f"{target} is not in the catalog")
            continue
        sources = [ecs_lineage.connector_fqn({"namespace": item["namespace"], "name": item["name"]}) for item in inputs]
        found += [f"no edge from {source} to {target}" for source in sources if source not in held]
    return found


def layer_problem(
    client: lineage_check.Client,
    api: str,
    token: str,
    post: Post,
    evidence: ecs_lineage.S3Evidence,
    layer: str,
    run_id: str,
    declare: Callable[[], Mapping[str, Any]],
) -> tuple[bool, str]:
    """Whether the dictionaries that ``run_id`` rebuilt have their edges after the replay of their events, and what was found. ``declare`` gives the run's
    declaration; a refusal or an unreadable object while it is read fails this layer's rule by name."""
    key = ecs_lineage.dictionary_record_key(layer, run_id)
    try:
        record = client.run(lambda: ecs_lineage.read_dictionary_record(evidence, layer, run_id))
        declared = declare()
        if (refused := evidence_problem(layer, run_id, record, declared)) != "":
            return False, f"{key}: {refused}"
        rebuilt, lines = ecs_lineage.dictionary_replay(layer, run_id, record, declared)
    except (ecs_lineage.LineageRefused, ecs_lineage.EvidenceUnavailable) as error:
        return False, f"{type(error).__name__}: {error}"
    for line in lines:
        try:
            post(api.removesuffix("/api"), line.encode(), token, timeout=min(ecs_lineage.DELIVERY_SECONDS, client.remaining()))
        except ecs_lineage.DeliveryFailed as error:
            client.remaining()
            return False, f"the replay of the events was not delivered: {error}"
    problems = missing_edges(client, api, rebuilt)
    if problems:
        return False, f"{len(problems)} missing after the replay: {'; '.join(problems[:SHOWN])}"
    return True, f"{len(rebuilt)} dictionaries of run {run_id} have their edges"


def declaration(
    client: lineage_check.Client, evidence: ecs_lineage.S3Evidence, layer: str, run_id: str, silver_digest: str | None
) -> Callable[[], Mapping[str, Any]]:
    """How the declaration of one layer run is read: a silver run's from the run manifest of the staged code its launch claim bound, within the check's budget,
    and a bronze or gold run's from files (the recorded limit of ``orchestration/ecs_lineage.py``)."""
    if layer != "silver":
        return lambda: ecs_lineage.declared_lineage(layer)

    def manifest() -> Mapping[str, Any]:
        if silver_digest is None or not ecs_lineage.DIGEST.fullmatch(silver_digest):
            raise ecs_lineage.LineageRefused(f"the silver launch claim of run {run_id} names no code digest, so its staged code is not known")
        return client.run(lambda: ecs_lineage.manifest_declared(evidence, run_id, silver_digest))

    return manifest


def run(
    api: str,
    token: str,
    environment: Mapping[str, str],
    http: lineage_check.TimedHttp = http_request,
    s3: Any = None,
    layers: Mapping[str, str] | None = None,
    bronze: str | None = None,
    silver_digest: str | None = None,
    post: Post = ecs_lineage.post_event,
) -> int:
    """The acceptance against the catalog at ``api`` for the chain of ``FEATURES_RUN``. ``layers`` names the chain's silver and gold runs, ``bronze`` is the
    bronze run that its silver run was bound to, or None, and ``silver_digest`` the code digest that the silver run's launch claim bound: the silver run is
    declared by the run manifest of that code (``ecs_lineage.manifest_declared``), bronze and gold by files (``ecs_lineage.declared_lineage``)."""
    features_run = environment.get("FEATURES_RUN", "")
    bucket = environment.get("DATA_BUCKET_NAME", "")
    client = lineage_check.Client(http, {"Authorization": f"Bearer {token}", "Accept": "application/json"}, time.monotonic() + DEADLINE_SECONDS)
    evidence = ecs_lineage.S3Evidence(s3, bucket)
    runs = {"bronze": bronze, **{layer: (layers or {}).get(layer) for layer in ("silver", "gold")}}
    rules: list[dict[str, str]] = []
    try:
        for layer in LAYERS:
            run_id = runs[layer]
            if run_id is None:
                passed, detail = layer == "bronze", f"the chain names no {layer} run, so no {layer} dictionary was checked"
            else:
                passed, detail = layer_problem(client, api, token, post, evidence, layer, run_id, declaration(client, evidence, layer, run_id, silver_digest))
            rules.append({"rule": f"dictionary_edges:{layer}", "verdict": "pass" if passed else "fail", "detail": detail})
    except lineage_check.CheckFailed as error:
        rules = [
            {
                "rule": error.rule,
                "verdict": "fail",
                "detail": str(error) if error.rule != "deadline" else f"the acceptance passed its {DEADLINE_SECONDS:.0f} second deadline",
            }
        ]
    result = {
        "schema": 1,
        "checked_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "features_run": features_run,
        "chain_runs": runs,
        "rules": rules,
        "passed": all(item["verdict"] == "pass" for item in rules),
    }
    key = REPORT_KEY.format(run=features_run)
    refusal = lineage_check.write_report(s3, bucket, key, result)
    failed = [item["rule"] for item in rules if item["verdict"] == "fail"]
    if refusal is not None:
        failed.append("report_write")
        sys.stderr.write(f"openmetadata_dictionary_edges: report_write: the report {key} was not written or is unconfirmed ({refusal})\n")
    summary = {
        "check": "openmetadata_dictionary_edges",
        "passed": not failed,
        "failed": failed,
        "features_run": features_run,
        "report_key": key if refusal is None else None,
    }
    sys.stdout.write(json.dumps(summary, sort_keys=True, separators=(",", ":")) + "\n")
    for item in rules:
        if item["verdict"] == "fail":
            sys.stderr.write(f"openmetadata_dictionary_edges: {item['rule']}: {item['detail']}\n")
    return 1 if failed else 0
