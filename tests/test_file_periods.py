"""The period rows of the files bronze loads: what they are for the reviewed captures and how the bronze load stores or refuses them."""

from __future__ import annotations

import hashlib
import json
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from scripts.lakehouse import bronze, file_periods, geography_file_periods, period_receipts
from tests import test_bronze_completion_records as f
from tests.support import ROOT, check
from tests.test_bronze_loader_retry import harness

INPUTS = json.loads((ROOT / "tests/fixtures/file_period_inputs.json").read_text())
CAPTURES = [start + digest for digest, start in INPUTS["captures"]]
FILES = [{"table": table, "sha256": sha256, "release_id": CAPTURES[capture], "file_name": name} for table, sha256, capture, name in INPUTS["files"]]
# The SHA-256 of the three period files as they were committed before the bronze load derived the rows. A change of one row changes its digest.
REVIEWED = {
    "geography_file_periods": (1749, "a7570f3e684b0c872564ab219683f6b67fd3ffae8134066e24328bc78f7bbc6b"),
    "ownership_release_periods": (106, "b86439a2621b8e4ac7eb073cbe08274ce5677d8525b9c88575eb8a4aba3f3360"),
    "pos_file_periods": (37, "e41e11c97b0a39ae74bd23a8397e24d5e63f1a3931939a7370e9c8f0130e3fa2"),
}


def receipt(table: str, release: str, label: str, start: str, end: str) -> dict[str, Any]:
    """A capture receipt that states the label and the period where the captures of ``table`` state them."""
    if table in ("cms_provider_of_services", "cms_hsa_csv"):
        return {"snapshot_id": release, "measurement_periods": [{"label": json.dumps({"catalog_temporal": f"{start}/{end}"})}]}
    periods = [{"source_basis": "publisher_stated", "start_date": start, "end_date": end}] if start else []
    return {"snapshot_id": release, "release": {"publisher_release_label": label}, "measurement_periods": periods}


RECEIPTS = {table: [receipt(table, CAPTURES[capture], *facts) for capture, *facts in captures] for table, captures in INPUTS["receipts"].items()}


def test_the_rows_of_the_reviewed_captures_are_the_committed_ones() -> None:
    found = file_periods.digests(file_periods.derive(FILES, RECEIPTS))
    check(
        found == {name: {"rows": rows, "sha256": sha256} for name, (rows, sha256) in REVIEWED.items()},
        f"the period rows differ from the reviewed ones: {found}",
    )


def model_digest(name: str, rows: list[tuple[Any, ...]]) -> dict[str, Any]:
    """The digest of what the silver model of the set ``name`` returns over a bronze.file_periods that holds ``rows``."""
    text = (ROOT / f"dbt/models/silver/staging/stg_bronze__{name}.sql").read_text().replace("{{ pinned_bronze_source('file_periods') }}", "file_periods")
    columns = file_periods.SETS[name]
    order = {"pos_file_periods": "period_end", "ownership_release_periods": "bronze_table, period_end"}.get(name, "bronze_table, vintage")
    with duckdb.connect() as connection:
        connection.execute(f"create table file_periods ({', '.join(f'{field} varchar' for field in file_periods.FIELDS)})")
        connection.executemany("insert into file_periods values (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        found = connection.sql(text)
        check(tuple(found.columns) == columns, f"{name}: {found.columns}")
        types = {str(kind) for column, kind in zip(found.columns, found.types, strict=True) if column in ("period_start", "period_end")}
        check(types == {"DATE"}, f"{name}: the period columns are {types}")
        values = found.order(f"{order}, member_sha256").fetchall()
    listed = [{column: "" if value is None else str(value) for column, value in zip(columns, row, strict=True)} for row in values]
    return file_periods.digests({**dict.fromkeys(file_periods.SETS, []), name: listed})[name]


@pytest.mark.parametrize("name", REVIEWED)
def test_the_silver_model_of_each_set_gives_the_committed_rows(name: str) -> None:
    periods = file_periods.derive(FILES, RECEIPTS)
    rows, sha256 = REVIEWED[name]
    found = model_digest(name, file_periods.table_rows(periods))
    check(found == {"rows": rows, "sha256": sha256}, f"{name}: {found}")


# --- the bronze load stores the rows of its files ---

HUD, HSA, RUCC, ENROLLMENTS = "hud_zip_county", "cms_hsa_csv", "rucc", "cms_hospital_enrollments"
COLLECTIONS = {HUD: "geography/hud", HSA: "geography/service_area", RUCC: "geography/rucc", ENROLLMENTS: "cms/ownership"}
POS, SVI, WONDER, SAHIE, BLS = "cms_provider_of_services", "svi", "wonder_county_mortality", "sahie", "bls_laus"
FOLDERS = {
    **COLLECTIONS,
    POS: "cms/provider_of_services",
    SVI: "geography/svi",
    WONDER: "cdc/wonder_mortality",
    SAHIE: "census/sahie",
    BLS: "bls/local_area_unemployment",
}
RUCC_NAME, RUCC_BYTES = "2023-rural-urban-continuum-codes.csv", b"fips,code\n01001,2\n"
REVIEWED_RUCC = (RUCC, RUCC_NAME, f.digest(RUCC_BYTES))
STATED = {
    HUD: ("1st Quarter 2024", "2024-01-01", "2024-03-31"),
    HSA: ("", "2023-01-01", "2023-12-31"),
    RUCC: ("", "", ""),
    ENROLLMENTS: ("Hospital Enrollments : 2024-01-01", "2024-01-01", "2024-01-31"),
    POS: ("", "2024-01-01", "2024-03-31"),
    SVI: ("SVI 2022", "", ""),
    WONDER: ("Underlying Cause of Death 2018-2022", "2018-01-01", "2022-12-31"),
    SAHIE: ("", "", ""),
    BLS: ("", "", ""),
}


def file_name(table: str) -> str:
    return RUCC_NAME if table == RUCC else f"{table}.csv"


def store(
    lake: f.Lake,
    table: str,
    *,
    stated: dict[str, Any] | None = None,
    body: bytes | None = None,
    receipts: int = 1,
    tamper: bool = False,
    release: str = "",
    name: str = "",
    folder: str = "",
    role: str = "data",
    status: str = "",
    place: str = "datasets",
    spare: dict[str, Any] | None = None,
) -> str:
    """Store one capture of ``table`` with its manifest, which lists ``receipts`` receipts with the content ``stated``. Return the manifest key.

    Identical files of two captures are one stored object, as in S3; another ``place`` stores the bytes a second time. The manifest can also list a ``spare``
    receipt that has another role."""
    collection, release = FOLDERS[table], release or f"{table}_release"
    data = body if body is not None else RUCC_BYTES if table == RUCC else f"a,b\n{table},1\n".encode()
    name = name or file_name(table)
    base = f"{collection}/manifests/release_date=2026-01-01/{release}/{folder or table}"

    def listed(key: str, content: bytes, sha256: str) -> dict[str, Any]:
        return {"bucket": f.BUCKET, "key": key, "version_id": lake.put(key, content), "sha256": sha256, "byte_count": len(content)}

    key = f"{collection}/{place}/{table}/release_date=2026-01-01/{f.digest(data)}/{file_name(table)}"
    entries = [{"role": role, "dataset_id": table, "object": listed(key, data, f.digest(data)), "member_chain": [name]}]
    text = f.canonical(stated if stated is not None else receipt(table, release, *STATED[table]))
    for number in range(receipts):
        sha256 = "f" * 64 if tamper else f.digest(text)
        entries.append({"role": "capture_receipt", "dataset_id": table, "object": listed(f"{base}/receipt_{number}.json", text, sha256)})
    if spare is not None:
        entries.append({"role": "documentation", "dataset_id": table, "object": listed(f"{base}/spare.json", f.canonical(spare), f.digest(f.canonical(spare)))})
    manifest = {"snapshot_id": release, "source_id": table.upper(), "dataset_id": table, "release_id": release, "objects": entries}
    lake.put(f"{base}/manifest.json", json.dumps(manifest | ({"snapshot_status": status} if status else {})).encode())
    return f"{base}/manifest.json"


def period_harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *tables: str) -> types.SimpleNamespace:
    """The real ``bronze.main`` of the retry cases with ``tables`` in its table map. The reviewed list holds the synthetic RUCC file only."""
    case = harness(tmp_path, monkeypatch)
    case.config["tables"] += [
        {**case.config["tables"][0], "table": table, "collection": FOLDERS[table], "member_pattern": r"\.csv$"} for table in tables or COLLECTIONS
    ]
    names = [*f.BOTH, *(tables or COLLECTIONS)]
    monkeypatch.setattr(bronze, "object_counts", lambda *args: {name: {} for name in names})
    monkeypatch.setattr(bronze, "verify", lambda *args: {name: {"passed": case.passing["verify"]} for name in names})
    monkeypatch.setattr(geography_file_periods, "REVIEWED_VINTAGES", {REVIEWED_RUCC: "2023"})
    return case


def stored(case: types.SimpleNamespace) -> dict[str, tuple[Any, ...]]:
    """The stored period row of each table: the release, the file name, the label, the vintage, the period and its basis."""
    return {row[0]: tuple(row[2:]) for row in case.state["periods"]}


EXPECTED = {
    HUD: (f"{HUD}_release", f"{HUD}.csv", None, "1st Quarter 2024", "2024-01-01", "2024-03-31", "receipt_publisher_quarter"),
    HSA: (f"{HSA}_release", f"{HSA}.csv", None, "2023", "2023-01-01", "2023-12-31", "job_catalog_coverage"),
    RUCC: (f"{RUCC}_release", RUCC_NAME, None, "2023", None, None, "reviewed_file_name"),
    ENROLLMENTS: (f"{ENROLLMENTS}_release", f"{ENROLLMENTS}.csv", STATED[ENROLLMENTS][0], None, "2024-01-01", "2024-01-31", None),
}


@pytest.mark.parametrize("pinned", [True, False], ids=["with an inventory", "without an inventory"])
def test_a_load_stores_one_period_row_for_each_dated_file(pinned: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch)
    case.pinned["on"] = pinned
    for table in COLLECTIONS:
        store(case.lake, table)
    status, error = case.run(tables=[*f.BOTH, *COLLECTIONS])
    check(status == 0, error)
    check(stored(case) == EXPECTED and len(case.state["periods"]) == 4, f"the stored rows: {case.state['periods']}")
    report = json.loads(case.state["printed"])
    check(
        {name: entry["rows"] for name, entry in report["file_periods"].items()}
        == {"geography_file_periods": 3, "ownership_release_periods": 1, "pos_file_periods": 0},
        f"the report counts the rows: {report['file_periods']}",
    )
    check(report["mirror"]["tables"]["file_periods"] == "created", f"the load registers the rows: {report['mirror']}")
    registered = case.glue.tables[("bronze", "file_periods")]["Parameters"]["hai_snapshot_id"]
    case.writes.clear()
    status, error = case.run(tables=[*f.BOTH, *COLLECTIONS])
    check(status == 0 and case.writes == [], f"an identical retry writes nothing: {error} {case.writes}")
    report = json.loads(case.state["printed"])
    check(report["mirror"]["tables"]["file_periods"] == "unchanged", f"an identical retry keeps the registration: {report['mirror']}")
    check(case.glue.tables[("bronze", "file_periods")]["Parameters"]["hai_snapshot_id"] == registered, "an identical retry keeps the snapshot")
    case.state["periods"] = None
    status, error = case.run(tables=[*f.BOTH, *COLLECTIONS])
    check(status == 0 and case.writes == ["bronze.file_periods"] and stored(case) == EXPECTED, f"a retry stores rows that are missing: {error} {case.writes}")
    case.state["periods"].append(case.state["periods"][0])
    status, error = case.run(tables=[*f.BOTH, *COLLECTIONS])
    check(status == 0 and len(case.state["periods"]) == 4, f"a retry removes a second copy of a row: {error} {case.state['periods']}")


def test_a_load_of_some_tables_keeps_the_period_rows_of_the_others(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch)
    for table in COLLECTIONS:
        store(case.lake, table)
    status, error = case.run(tables=[*f.BOTH, *COLLECTIONS])
    check(status == 0, error)
    case.state["periods"] = [(*row[:3], "stale.csv", *row[4:]) for row in case.state["periods"]]
    case.state["periods"].append((HUD, "0" * 64, "gone", "gone.csv", None, "old", None, None, "receipt_publisher_quarter"))
    status, error = case.run(tables=[*f.BOTH, HUD])
    check(status == 0, error)
    names = sorted((row[0], row[3]) for row in case.state["periods"])
    check(names == [(ENROLLMENTS, "stale.csv"), (HSA, "stale.csv"), (HUD, f"{HUD}.csv"), (RUCC, "stale.csv")], f"only the rows of {HUD} are replaced: {names}")
    case.writes.clear()
    status, error = case.run(tables=[*f.BOTH, HUD])
    check(status == 0 and case.writes == [], f"an identical load of some tables writes nothing: {error} {case.writes}")


def test_a_load_that_fails_its_checks_stores_no_period_row(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, HUD)
    store(case.lake, HUD)
    case.passing["verify"] = False
    status, error = case.run(tables=[*f.BOTH, HUD])
    check(status == 1 and case.state["periods"] is None, f"{error} {case.state['periods']}")


def two_periods(table: str) -> dict[str, Any]:
    document = receipt(table, f"{table}_release", *STATED[table])
    return document | {"measurement_periods": [*document["measurement_periods"], *receipt(table, "", "x", "2020-01-01", "2020-12-31")["measurement_periods"]]}


REFUSALS: dict[str, tuple[Callable[[f.Lake], str], tuple[str, ...]]] = {
    "an undated HUD file": (lambda lake: store(lake, HUD, stated=receipt(HUD, f"{HUD}_release", "label", "", "")), (HUD, "has no recorded quarter")),
    "a HUD file with two periods": (lambda lake: store(lake, HUD, stated=two_periods(HUD)), (HUD, "more than one publisher period")),
    "an undated service area file": (
        lambda lake: store(lake, HSA, stated={"snapshot_id": f"{HSA}_release", "measurement_periods": []}),
        (HSA, "has no recorded catalog coverage"),
    ),
    "a service area file with two periods": (lambda lake: store(lake, HSA, stated=two_periods(HSA)), (HSA, "more than one catalog coverage")),
    "an enrollment file without a period": (
        lambda lake: store(lake, ENROLLMENTS, stated=receipt(ENROLLMENTS, f"{ENROLLMENTS}_release", "label", "", "")),
        (ENROLLMENTS, "has no recorded period"),
    ),
    "an enrollment file with two periods": (
        lambda lake: store(lake, ENROLLMENTS, stated=two_periods(ENROLLMENTS)),
        (ENROLLMENTS, "more than one publisher period"),
    ),
    "a provider file with two periods": (lambda lake: store(lake, POS, stated=two_periods(POS)), (POS, "more than one catalog coverage")),
    "a file with two edition years": (
        lambda lake: store(lake, SVI, stated=receipt(SVI, f"{SVI}_release", "SVI 2020 and 2022", "", "")),
        (SVI, "more than one edition year"),
    ),
    "a HUD file with a period and no quarter": (
        lambda lake: store(lake, HUD, stated=receipt(HUD, f"{HUD}_release", "", "2024-01-01", "2024-03-31")),
        (HUD, "no quarter label"),
    ),
    "a period that ends before it starts": (
        lambda lake: store(lake, HUD, stated=receipt(HUD, f"{HUD}_release", "label", "2024-03-31", "2024-01-01")),
        (HUD, "no valid period"),
    ),
    "a period with an impossible date": (
        lambda lake: store(lake, HSA, stated=receipt(HSA, f"{HSA}_release", "", "2023-01-01", "2023-13-31")),
        (HSA, "no valid period"),
    ),
    "a reviewed name with other bytes": (lambda lake: store(lake, RUCC, body=b"fips,code\n01001,3\n"), (RUCC_NAME, "not the reviewed bytes")),
    "a manifest without a receipt": (lambda lake: store(lake, HUD, receipts=0), (HUD, "lists 0 capture receipts")),
    "a manifest with two receipts": (lambda lake: store(lake, HUD, receipts=2), (HUD, "lists 2 capture receipts")),
    "a receipt with other bytes": (lambda lake: store(lake, HUD, tamper=True), (HUD, "differs from the SHA-256")),
}


@pytest.mark.parametrize("name", REFUSALS)
@pytest.mark.parametrize("diagnose", [False, True], ids=["load", "diagnose"])
def test_a_file_without_one_sound_period_stops_the_load_before_it_writes(name: str, diagnose: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    spoil, words = REFUSALS[name]
    table = RUCC if words[0] == RUCC_NAME else words[0]
    case = period_harness(tmp_path, monkeypatch, table)
    spoil(case.lake)
    mapped = [*f.BOTH, table]
    status, error = case.invoke(["--bootstrap-all", "--diagnose"], mapped) if diagnose else case.run(tables=mapped)
    check(status == 1 and all(word in error for word in words) and "Traceback" not in error, f"{status} {error}")
    check(case.writes == [] and case.loads == [] and case.state["periods"] is None, f"nothing is written: {case.writes}")


def test_a_diagnosis_gives_the_digests_of_the_period_rows_and_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch)
    for table in COLLECTIONS:
        store(case.lake, table)
    case.invoke(["--bootstrap-all", "--diagnose"], [*f.BOTH, *COLLECTIONS])
    printed = json.loads(case.state["printed"])["file_periods"]
    check(
        {name: entry["rows"] for name, entry in printed.items()} == {"geography_file_periods": 3, "ownership_release_periods": 1, "pos_file_periods": 0},
        f"{printed}",
    )
    check(case.writes == [] and case.state["periods"] is None, f"a diagnosis writes nothing: {case.writes}")


def test_a_reviewed_list_that_names_a_file_twice_is_refused(tmp_path: Path) -> None:
    listed = json.loads(geography_file_periods.REVIEWED_LIST.read_text())
    first = listed["files"][0]
    path = tmp_path / "reviewed_file_vintages.json"
    path.write_text(json.dumps({**listed, "files": [*listed["files"], {**first, "vintage": "1900"}]}))
    with pytest.raises(file_periods.PeriodError, match="lists one file twice"):
        geography_file_periods.reviewed_vintages(path)


# --- identical files under two captures: the load keeps one copy, and every eligible copy must state its period ---

FIRST, SECOND = "capture_a", "capture_b"  # the load keeps the copy of FIRST or of SECOND, whichever object key sorts first
Copy = dict[str, Any]


def stating(table: str, release: str, label: str, start: str, end: str) -> Copy:
    return {"release": release, "stated": receipt(table, release, label, start, end)}


def kept_first(table: str, name: str = "") -> tuple[str, str]:
    """The IDs of the two captures, the one with the smaller object key first: a first load keeps its copy."""
    kept, other = sorted((FIRST, SECOND), key=lambda release: hashlib.sha256(f"{release}\0{json.dumps([name or file_name(table)])}".encode()).hexdigest())
    return kept, other


OTHER = {
    HUD: ("2nd Quarter 2024", "2024-04-01", "2024-06-30"),
    HSA: ("", "2022-01-01", "2022-12-31"),
    ENROLLMENTS: ("Hospital Enrollments : 2024-02-01", "2024-02-01", "2024-02-29"),
    POS: ("", "2024-04-01", "2024-06-30"),
    SVI: ("SVI 2020", "", ""),
    WONDER: ("Underlying Cause of Death 2018-2023", "2018-01-01", "2023-12-31"),
}
CONFLICTS = {**{table: (table, facts) for table, facts in OTHER.items()}, "another release label": (ENROLLMENTS, ("Corrected", *STATED[ENROLLMENTS][1:]))}


@pytest.mark.parametrize("pinned", [True, False], ids=["with an inventory", "without an inventory"])
@pytest.mark.parametrize("name", CONFLICTS)
def test_identical_files_whose_receipts_state_two_periods_are_refused(name: str, pinned: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    table, other = CONFLICTS[name]
    case = period_harness(tmp_path, monkeypatch, table)
    case.pinned["on"] = pinned
    store(case.lake, table, **stating(table, FIRST, *STATED[table]))
    store(case.lake, table, **stating(table, SECOND, *other))
    status, error = case.run(tables=[*f.BOTH, table])
    words = (table, f"{table}.csv", FIRST, SECOND, "has copies with two periods")
    check(status == 1 and all(word in error for word in words) and "Traceback" not in error, f"{status} {error}")
    check(case.writes == [] and case.loads == [] and case.state["periods"] is None, f"nothing is written: {case.writes}")


def test_identical_files_with_two_publisher_years_in_their_names_are_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, SAHIE)
    store(case.lake, SAHIE, release=FIRST, name="sahie_2022.csv")
    store(case.lake, SAHIE, release=SECOND, name="sahie_2023.csv")
    status, error = case.run(tables=[*f.BOTH, SAHIE])
    check(status == 1 and "has copies with two periods" in error and "sahie_202" in error, f"{status} {error}")
    check(case.writes == [] and case.loads == [], f"nothing is written: {case.writes}")


@pytest.mark.parametrize("dated_kept", [True, False], ids=["the load keeps the dated copy", "the load keeps the undated copy"])
def test_an_identical_file_without_a_period_is_refused(dated_kept: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, HUD)
    dated, undated = kept_first(HUD) if dated_kept else kept_first(HUD)[::-1]
    store(case.lake, HUD, **stating(HUD, dated, *STATED[HUD]))
    store(case.lake, HUD, **stating(HUD, undated, "", "", ""))
    status, error = case.run(tables=[*f.BOTH, HUD])
    check(status == 1 and undated in error and "has no recorded quarter" in error, f"{status} {error}")
    check(case.writes == [], f"nothing is written: {case.writes}")


@pytest.mark.parametrize("table", [HUD, SVI, WONDER])
def test_one_capture_whose_two_receipts_state_two_periods_is_refused(table: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, table)
    store(case.lake, table, folder="part_a", **stating(table, FIRST, *STATED[table]))
    store(case.lake, table, folder="part_b", **stating(table, FIRST, *OTHER[table]))
    status, error = case.run(tables=[*f.BOTH, table])
    check(status == 1 and FIRST in error and "has two recorded" in error, f"{status} {error}")
    check(case.writes == [], f"nothing is written: {case.writes}")


@pytest.mark.parametrize("table", [HUD, ENROLLMENTS, SAHIE, RUCC])
def test_identical_files_that_state_one_period_load_as_one_row(table: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, table)
    name = "sahie_2023.csv" if table == SAHIE else ""
    kept, other = kept_first(table, name)
    for release in (kept, other):
        store(case.lake, table, name=name, **stating(table, release, *STATED[table]))
    status, error = case.run(tables=[*f.BOTH, table])
    check(status == 0, error)
    check([row[2] for row in case.state["periods"]] == [kept], f"one row, of the copy the load keeps: {case.state['periods']}")


def test_an_unchanged_file_captured_on_two_days_keeps_the_day_of_the_copy_the_load_keeps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, BLS)
    for day in ("20260926", "20261026"):
        store(case.lake, BLS, release=f"BLS_API__{day}T201226Z__{'a' * 32}")
    status, error = case.run(tables=[*f.BOTH, BLS])
    check(status == 0 and len(case.state["periods"]) == 1, f"{error} {case.state['periods']}")
    row = case.state["periods"][0]
    check(row[5].replace("-", "") in row[2] and row[8] == "capture_date", f"the row's day is the one of its own capture: {row}")


def retire(case: types.SimpleNamespace, monkeypatch: pytest.MonkeyPatch, manifest_key: str) -> None:
    """Put the data object of the capture on the reviewed retired list."""
    stored_object = json.loads(next(body for (key, _), body in case.lake.objects.items() if key == manifest_key))["objects"][0]["object"]
    identity = (stored_object["key"], stored_object["version_id"])
    monkeypatch.setattr(bronze, "load_retired", lambda: bronze.RetiredObjects({identity: stored_object["sha256"]}, {identity: '{"reason":"replaced"}'}))


def replace(case: types.SimpleNamespace, manifest_key: str, *roles: str) -> None:
    """Store the corrected manifest that takes the place of the capture's manifest and gives its objects the ``roles`` that they should have had."""
    (key, version), raw = next(item for item in case.lake.objects.items() if item[0][0] == manifest_key)
    original = json.loads(raw)
    entries = original["objects"]
    changes = [
        {"key": entry["object"]["key"], "version_id": entry["object"]["version_id"], "from_role": entry["role"], "to_role": role}
        for entry, role in zip(entries, roles, strict=True)
        if entry["role"] != role
    ]
    corrected = original | {
        "objects": [{**entry, "role": role} for entry, role in zip(entries, roles, strict=True)],
        "supersedes": {"key": key, "version_id": version, "sha256": f.digest(raw)},
        "correction": {"changes": changes},
    }
    case.lake.put(manifest_key.replace("/manifest.json", "/corrected/manifest.json"), json.dumps(corrected).encode())


@pytest.mark.parametrize("why", ["retired", "replaced", "published and replaced", "a failed capture", "another role"])
def test_a_copy_that_no_load_may_choose_does_not_refuse_the_file(why: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, HUD)
    case.pinned["on"] = False
    kept, other = kept_first(HUD)
    store(case.lake, HUD, **stating(HUD, kept, *STATED[HUD]))
    settings: dict[str, Copy] = {
        "retired": {"place": "earlier"},
        "published and replaced": {"spare": receipt(HUD, other, *STATED[HUD])},
        "a failed capture": {"status": "rejected"},
        "another role": {"role": "documentation"},
    }
    manifest_key = store(case.lake, HUD, **stating(HUD, other, *OTHER[HUD]), **settings.get(why, {}))
    if why == "published and replaced":
        # A generation of the load without this comparison published both copies.
        with monkeypatch.context() as earlier:
            earlier.setattr(file_periods, "of_inputs", lambda *_: {name: [] for name in file_periods.SETS})
            status, error = case.run(tables=[*f.BOTH, HUD])
        check(status == 0, error)
    if why == "retired":
        retire(case, monkeypatch, manifest_key)
    if why == "replaced":
        replace(case, manifest_key, "documentation", "capture_receipt")
    if why == "published and replaced":
        replace(case, manifest_key, "data", "documentation", "capture_receipt")
    status, error = case.run(tables=[*f.BOTH, HUD])
    check(status == 0, error)
    check([row[2:8] for row in case.state["periods"]] == [(kept, f"{HUD}.csv", None, *STATED[HUD])], f"{case.state['periods']}")
    if why in ("retired", "published and replaced"):
        listed = [row for row in case.state["rows"] if row["kind"] == "observation" and row["table_name"] == HUD]
        check(len(listed) == (2 if why == "retired" else 3), f"the copy is still listed with its history: {listed}")


@pytest.mark.parametrize("agree", [True, False], ids=["one period", "two periods"])
def test_the_command_that_reads_the_bucket_compares_the_copies_too(
    agree: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    case = period_harness(tmp_path, monkeypatch, HUD)
    monkeypatch.setattr(file_periods, "TABLES", (HUD,))
    monkeypatch.setattr(period_receipts, "source", lambda: (case.lake, f.BUCKET, case.config, bronze.RetiredObjects()))
    store(case.lake, HUD, **stating(HUD, FIRST, *STATED[HUD]))
    store(case.lake, HUD, **stating(HUD, SECOND, *(STATED if agree else OTHER)[HUD]))
    status, printed = file_periods.main(), capsys.readouterr()
    if agree:
        check(status == 0 and json.loads(printed.out)["geography_file_periods"]["rows"] == 1, f"{status} {printed}")
    else:
        check(status == 1 and "has copies with two periods" in printed.err and printed.out == "", f"{status} {printed}")


def test_a_passing_load_and_its_retry_report_no_failure_of_the_mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = period_harness(tmp_path, monkeypatch, HUD)
    store(case.lake, HUD)
    for expected in ("ok", "unchanged"):
        case.writes.clear()
        status, error = case.run(tables=[*f.BOTH, HUD])
        mirror = json.loads(case.state["printed"])["mirror"]
        check(status == 0 and error == "" and mirror["status"] == expected, f"{status} {error} {mirror}")
