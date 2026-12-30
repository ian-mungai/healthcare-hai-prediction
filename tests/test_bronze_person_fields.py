"""Bronze pseudonymizes the person fields of a version 2 capture at load and leaves a version 1 capture unchanged.

Every value is synthetic. The cases run the loader's real CSV boundary (``bronze.read_csv_object``) over files written to a temporary folder and
read the rows bronze would hand to Spark. The Spark write that follows is covered by the bronze end-to-end suites.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import json
import re
import shutil
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import cms_owners_contract, onc_mu_contract
from scripts.lakehouse import bronze, person_fields
from tests.support import check

PSEUDONYM = re.compile("v1:[0-9a-f]{64}")
OWNER_TABLE = "cms_hospital_owners"
ONC_TABLE = "onc_pi_attestations_csv"
PEOPLE = ("Zelda", "Quimby", "Wally", "Obrien", "0123456789", "0999999999", "11 Nowhere Lane", "Sampletown", "Zelda Quimby Holdings", "Owner Alpha")


def key_for(label: str) -> Callable[[str], str | None]:
    text = base64.urlsafe_b64encode(hashlib.sha256(label.encode()).digest()).decode()
    return lambda _version: text


def no_key(_version: str) -> str | None:
    raise AssertionError("the key must not be read for this capture")


def write_csv(path: Path, headers: list[str], rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(headers)
        writer.writerows([[row.get(h, "") for h in headers] for row in rows])
    return path


def owner_row(kind: str, **cells: str) -> dict[str, str]:
    return {"ENROLLMENT ID": "E-1", "ASSOCIATE ID": "A-1", "TYPE - OWNER": kind, "PERCENTAGE OWNERSHIP": "25", "STATE - OWNER": "ZZ", **cells}


OWNER_ROWS = [
    owner_row(
        "I",
        **{
            "ASSOCIATE ID - OWNER": "0123456789",
            "FIRST NAME - OWNER": "Zelda",
            "LAST NAME - OWNER": "Quimby",
            "TITLE - OWNER": "Owner Alpha",
            "ADDRESS LINE 1 - OWNER": "11 Nowhere Lane",
            "CITY - OWNER": "Sampletown",
            "ZIP CODE - OWNER": "99999",
        },
    ),
    owner_row(
        "I",
        **{
            "ASSOCIATE ID - OWNER": "0999999999",
            "FIRST NAME - OWNER": "Wally",
            "LAST NAME - OWNER": "Obrien",
            "ADDRESS LINE 1 - OWNER": "22 Elsewhere Road",
            "CITY - OWNER": "Sampletown",
            "ZIP CODE - OWNER": "99998",
        },
    ),
    owner_row(
        "O",
        **{
            "ASSOCIATE ID - OWNER": "B-777",
            "ORGANIZATION NAME - OWNER": "Plain Industries Inc",
            "ADDRESS LINE 1 - OWNER": "1 Main Street",
            "CITY - OWNER": "Orgville",
            "ZIP CODE - OWNER": "99001",
        },
    ),
    owner_row("O", **{"ASSOCIATE ID - OWNER": "B-778", "ORGANIZATION NAME - OWNER": "Zelda Quimby Holdings LLC"}),
]


def load(tmp_path: Path, table: str, headers: list[str], rows: list[dict[str, str]], keys: Callable[[str], str | None] | None) -> tuple[dict, str]:
    source = write_csv(tmp_path / "source.csv", headers, rows)
    rows_path = tmp_path / "rows.jsonl"
    item = {"table": table, "encodings": ["utf-8", "cp1252"], "format": "csv"}
    found = bronze.read_csv_object(item, source, rows_path, keys)
    return (found, rows_path.read_text())


def records(text: str) -> list[list[str]]:
    return [json.loads(line)["v"] for line in text.splitlines()]


def test_version_2_owner_capture_reaches_bronze_without_person_fields(tmp_path: Path) -> None:
    headers = cms_owners_contract.HEADERS["v2"]
    found, text = load(tmp_path, OWNER_TABLE, headers, OWNER_ROWS, key_for("synthetic one"))
    for value in PEOPLE[:-1]:
        check(
            value.lower() not in text.lower() and value not in found["headers"], 'expected: value.lower() not in text.lower() and value not in found["headers"]'
        )
    for column in cms_owners_contract.DROPPED:
        check(
            column not in found["headers"] or column in ("ADDRESS LINE 1 - OWNER", "ADDRESS LINE 2 - OWNER", "CITY - OWNER", "ZIP CODE - OWNER"),
            'expected: column not in found["headers"] or column in ("ADDRESS LINE 1 - OWNER", "ADDRESS LINE 2 - O',
        )
    check(
        "FIRST NAME - OWNER" not in found["headers"] and "TITLE - OWNER" not in found["headers"],
        'expected: "FIRST NAME - OWNER" not in found["headers"] and "TITLE - OWNER" not in found["headers"]',
    )
    table = [dict(zip(found["headers"], row, strict=True)) for row in records(text)]
    check(len(table) == 4 and found["rows"] == 4, 'expected: len(table) == 4 and found["rows"] == 4')
    check(
        all(PSEUDONYM.fullmatch(r["owner_person_pseudonym"]) and PSEUDONYM.fullmatch(r["owner_name_match_pseudonym"]) for r in table[:2]),
        'expected: all(PSEUDONYM.fullmatch(r["owner_person_pseudonym"]) and PSEUDONYM.fullmatch(r["owner_name',
    )
    check(
        table[0]["owner_person_pseudonym"] != table[1]["owner_person_pseudonym"],
        'expected: table[0]["owner_person_pseudonym"] != table[1]["owner_person_pseudonym"]',
    )
    check(
        table[0]["ASSOCIATE ID - OWNER"] == "" and table[0]["ADDRESS LINE 1 - OWNER"] == "" and (table[0]["ZIP CODE - OWNER"] == ""),
        'expected: table[0]["ASSOCIATE ID - OWNER"] == "" and table[0]["ADDRESS LINE 1 - OWNER"] == "" and ta',
    )
    organisation = table[2]
    check(
        organisation["ASSOCIATE ID - OWNER"] == "B-777" and organisation["ADDRESS LINE 1 - OWNER"] == "1 Main Street",
        'expected: organisation["ASSOCIATE ID - OWNER"] == "B-777" and organisation["ADDRESS LINE 1 - OWNER"]',
    )
    check(
        organisation["owner_person_pseudonym"] == "" and organisation["owner_name_match_pseudonym"] == "",
        'expected: organisation["owner_person_pseudonym"] == "" and organisation["owner_name_match_pseudonym"',
    )
    check(table[3]["ORGANIZATION NAME - OWNER"] == "[REDACTED]", 'expected: table[3]["ORGANIZATION NAME - OWNER"] == "[REDACTED]"')
    check(
        table[0]["ENROLLMENT ID"] == "E-1" and table[0]["PERCENTAGE OWNERSHIP"] == "25" and (table[0]["STATE - OWNER"] == "ZZ"),
        'expected: table[0]["ENROLLMENT ID"] == "E-1" and table[0]["PERCENTAGE OWNERSHIP"] == "25" and table[',
    )
    check(
        found["stats"]["person_rows"] == 4 and found["stats"]["person_cells_scrubbed"] == 1,
        'expected: found["stats"]["person_rows"] == 4 and found["stats"]["person_cells_scrubbed"] == 1',
    )


def test_version_1_owner_capture_loads_unchanged_without_a_key(tmp_path: Path) -> None:
    headers = cms_owners_contract.kept_columns("v1")
    organisations = [{k: v for k, v in row.items() if k in headers} for row in OWNER_ROWS if row["TYPE - OWNER"] == "O"]
    organisations[1]["ORGANIZATION NAME - OWNER"] = "[REDACTED]"
    found, text = load(tmp_path, OWNER_TABLE, headers, organisations, no_key)
    check(
        found["headers"] == headers and found["rows"] == 2 and ("person_rows" not in found["stats"]),
        'expected: found["headers"] == headers and found["rows"] == 2 and "person_rows" not in found["stats"]',
    )
    check(
        records(text) == [[row.get(h, "") for h in headers] for row in organisations],
        'expected: records(text) == [[row.get(h, "") for h in headers] for row in organisations]',
    )


def test_same_input_and_key_give_the_same_pseudonyms_and_a_new_key_gives_new_ones(tmp_path: Path) -> None:
    headers = cms_owners_contract.HEADERS["v1"]
    first = load(tmp_path, OWNER_TABLE, headers, OWNER_ROWS, key_for("synthetic one"))[1]
    again = load(tmp_path, OWNER_TABLE, headers, OWNER_ROWS, key_for("synthetic one"))[1]
    other = load(tmp_path, OWNER_TABLE, headers, OWNER_ROWS, key_for("synthetic two"))[1]
    check(first == again and first != other, "expected: first == again and first != other")
    check(
        {r[-2] for r in records(first)[:2]}.isdisjoint({r[-2] for r in records(other)[:2]}),
        "expected: {r[-2] for r in records(first)[:2]}.isdisjoint({r[-2] for r in records(other)[:2]})",
    )


@pytest.mark.parametrize("reader", [lambda _v: None, lambda _v: "  ", lambda _v: "not base64 !!"])
def test_a_missing_or_bad_key_stops_the_load_before_any_row_is_handed_on(tmp_path: Path, reader: Callable[[str], str | None]) -> None:
    source = write_csv(tmp_path / "source.csv", cms_owners_contract.HEADERS["v2"], OWNER_ROWS)
    rows_path = tmp_path / "rows.jsonl"
    item = {"table": OWNER_TABLE, "encodings": ["utf-8"], "format": "csv"}
    with pytest.raises(bronze.BronzeError, match="key_(missing|malformed)") as error:
        bronze.read_csv_object(item, source, rows_path, reader)
    check(not rows_path.exists(), "expected: not rows_path.exists()")
    check(
        not any(value.lower() in str(error.value).lower() for value in PEOPLE),
        "expected: not any(value.lower() in str(error.value).lower() for value in PEOPLE)",
    )


def test_a_person_column_without_a_reviewed_layout_stops_the_load(tmp_path: Path) -> None:
    headers = [*cms_owners_contract.HEADERS["v2"], "SOCIAL HANDLE - OWNER"]
    source = write_csv(tmp_path / "source.csv", headers, OWNER_ROWS)
    rows_path = tmp_path / "rows.jsonl"
    with pytest.raises(bronze.BronzeError, match="reviewed layout"):
        bronze.read_csv_object({"table": OWNER_TABLE, "encodings": ["utf-8"], "format": "csv"}, source, rows_path, key_for("synthetic one"))
    check(not rows_path.exists(), "expected: not rows_path.exists()")


def test_an_unapproved_owner_type_stops_the_load(tmp_path: Path) -> None:
    rows = [owner_row("X", **{"ASSOCIATE ID - OWNER": "0123456789", "FIRST NAME - OWNER": "Zelda"})]
    source = write_csv(tmp_path / "source.csv", cms_owners_contract.HEADERS["v2"], rows)
    rows_path = tmp_path / "rows.jsonl"
    with pytest.raises(bronze.BronzeError, match="discriminator_unknown"):
        bronze.read_csv_object({"table": OWNER_TABLE, "encodings": ["utf-8"], "format": "csv"}, source, rows_path, key_for("synthetic one"))
    check(not rows_path.exists(), "expected: not rows_path.exists()")


def onc_row(kind: str, npi: str, zip_code: str, specialty: str) -> dict[str, str]:
    return {
        "NPI": npi,
        "CCN": "999999",
        "Provider_Type": kind,
        "Business_State_Territory": "ZZ",
        "ZIP": zip_code,
        "Specialty": specialty,
        "Program_Year": "2014",
    }


def test_version_2_onc_file_reaches_bronze_with_clinician_identifiers_pseudonymized(tmp_path: Path) -> None:
    rows = [onc_row("EP", "1111111111", "99997", "Synthetic Cardiology"), onc_row("Hospital", "2222222222", "99996", "")]
    found, text = load(tmp_path, ONC_TABLE, onc_mu_contract_header(), rows, key_for("synthetic one"))
    check(
        "1111111111" not in text and "99997" not in text and ("Synthetic Cardiology" not in text) and ("Specialty" not in found["headers"]),
        'expected: "1111111111" not in text and "99997" not in text and "Synthetic Cardiology" not in text an',
    )
    table = [dict(zip(found["headers"], row, strict=True)) for row in records(text)]
    check(
        PSEUDONYM.fullmatch(table[0]["provider_pseudonym"]) and table[0]["NPI"] == "" and (table[0]["ZIP"] == ""),
        'expected: PSEUDONYM.fullmatch(table[0]["provider_pseudonym"]) and table[0]["NPI"] == "" and table[0]',
    )
    check(
        table[1]["NPI"] == "2222222222" and table[1]["ZIP"] == "99996" and (table[1]["provider_pseudonym"] == ""),
        'expected: table[1]["NPI"] == "2222222222" and table[1]["ZIP"] == "99996" and table[1]["provider_pseu',
    )
    check(
        table[0]["Business_State_Territory"] == "ZZ" and table[0]["Program_Year"] == "2014",
        'expected: table[0]["Business_State_Territory"] == "ZZ" and table[0]["Program_Year"] == "2014"',
    )


def onc_mu_contract_header() -> list[str]:
    return list(onc_mu_contract.read_json(onc_mu_contract.PLAN_PATH)["header"])


def test_version_1_onc_file_loads_unchanged_and_refuses_clinician_rows(tmp_path: Path) -> None:
    headers = [h for h in onc_mu_contract_header() if h not in onc_mu_contract.DROPPED]
    hospitals = [{k: v for k, v in onc_row("Hospital", "2222222222", "99996", "").items() if k in headers}]
    found, text = load(tmp_path, ONC_TABLE, headers, hospitals, no_key)
    check(
        found["headers"] == headers and records(text) == [[hospitals[0].get(h, "") for h in headers]],
        'expected: found["headers"] == headers and records(text) == [[hospitals[0].get(h, "") for h in header',
    )
    clinicians = [{k: v for k, v in onc_row("EP", "1111111111", "99997", "").items() if k in headers}]
    with pytest.raises(bronze.BronzeError, match="guard"):
        load(tmp_path, ONC_TABLE, headers, clinicians, no_key)


def test_policy_headers_match_the_acquisition_contracts() -> None:
    policies = {p["headers"] if isinstance(p["headers"], str) else tuple(p["headers"]) for p in person_fields.load_policies()[OWNER_TABLE]["policies"]}
    check(
        policies == {tuple(cms_owners_contract.HEADERS["v1"]), tuple(cms_owners_contract.HEADERS["v2"])},
        'expected: policies == {tuple(cms_owners_contract.HEADERS["v1"]), tuple(cms_owners_contract.HEADERS["',
    )
    layouts = {tuple(layout["headers"]) for layout in person_fields.load_policies()[OWNER_TABLE]["unchanged"]}
    check(
        layouts == {tuple(cms_owners_contract.kept_columns("v1")), tuple(cms_owners_contract.kept_columns("v2"))},
        'expected: layouts == {tuple(cms_owners_contract.kept_columns("v1")), tuple(cms_owners_contract.kept_',
    )
    onc = person_fields.load_policies()[ONC_TABLE]
    check(
        [tuple(p["headers"]) for p in onc["policies"]] == [tuple(onc_mu_contract_header())],
        'expected: [tuple(p["headers"]) for p in onc["policies"]] == [tuple(onc_mu_contract_header())]',
    )


ORGANISATION_NAME_CASES = [
    ("Fixturegiven Fixturesurname Clinic", True),
    ("Fixturegiven Fixturemiddle Fixturesurname Clinic", True),
    ("FIXTUREGIVEN FIXTURESURNAME'S CLINIC", True),
    ("Clinic of fixturegiven   fixturesurname", True),
    ("Fixturegiven Clinic", False),
    ("Fixturesurname Associates", False),
    ("Unrelated Clinic", False),
]


@pytest.mark.parametrize("layout", ["v1", "v2"])
def test_an_organisation_name_holding_a_collected_person_name_is_scrubbed(tmp_path: Path, layout: str) -> None:
    owner = owner_row(
        "I",
        **{
            "ASSOCIATE ID - OWNER": "0123456789",
            "FIRST NAME - OWNER": "Fixturegiven",
            "MIDDLE NAME - OWNER": "Fixturemiddle",
            "LAST NAME - OWNER": "Fixturesurname",
        },
    )
    rows = [owner] + [owner_row("O", **{"ORGANIZATION NAME": name, "ASSOCIATE ID - OWNER": f"B-{n}"}) for n, (name, _) in enumerate(ORGANISATION_NAME_CASES)]
    found, text = load(tmp_path, OWNER_TABLE, cms_owners_contract.HEADERS[layout], rows, key_for("synthetic one"))
    table = [dict(zip(found["headers"], row, strict=True)) for row in records(text)]
    check(len(table) == len(rows), "a row was lost")
    for row, (name, scrubbed) in zip(table[1:], ORGANISATION_NAME_CASES, strict=True):
        check(row["ORGANIZATION NAME"] == ("[REDACTED]" if scrubbed else name), f"organisation name handled wrongly: {name}")
    check(found["stats"]["person_cells_scrubbed"] == sum(scrubbed for _, scrubbed in ORGANISATION_NAME_CASES), "the scrub count is wrong")
    check(not re.search("fixturegiven fixture(middle )?surname", text, re.IGNORECASE), "a collected full name survived in the rows")


def start_with_policies(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], root: Path, content: str | bytes | None
) -> tuple[int, str, list[str]]:
    """Run the real ``bronze.main`` over a copy of the bronze configuration with this policy file: its exit code, its error text and the steps after it.
    An error that leaves it is code -1 and its class name."""
    shutil.copytree("config/lakehouse", root / "config/lakehouse")
    policies = root / person_fields.POLICY_PATH
    if content is None:
        policies.unlink()
    else:
        policies.write_bytes(content.encode() if isinstance(content, str) else content)
    steps: list[str] = []

    def storage(**_kwargs: Any) -> Any:
        steps.append("storage")
        raise RuntimeError("the start reached the source storage")

    monkeypatch.setattr(bronze, "S3Storage", storage)
    monkeypatch.chdir(root)
    person_fields.read_policies.cache_clear()
    try:
        code = bronze.main(["--tables", ONC_TABLE, "--bucket", "synthetic-bucket", "--task-role"])
    except Exception as error:
        code = -1
        steps += [] if steps else [error.__class__.__name__]
    finally:
        person_fields.read_policies.cache_clear()
    return code, capsys.readouterr().err, steps


@pytest.mark.parametrize("name", ["other letters", "unknown"])
@pytest.mark.parametrize("kind", ["treated", "blocked", "sheet"])
def test_a_policy_of_no_bronze_table_stops_the_start_before_any_source_is_read(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, kind: str, name: str
) -> None:
    """The load finds a policy by its exact table name, so a policy under another name would protect nothing."""
    document = json.loads(person_fields.POLICY_PATH.read_text())
    tables = document["tables"]
    table = "hcai_util_workbook_sheet_rows" if kind == "sheet" else OWNER_TABLE
    entry = tables.pop(table)
    tables[table.upper() if name == "other letters" else "zz_planted_table"] = {"blocked": "synthetic reason"} if kind == "blocked" else entry
    code, error, steps = start_with_policies(monkeypatch, capsys, tmp_path, json.dumps(document))
    expected = "bronze: person_policies.json: policy table 3 is not a table of the bronze table map\n"
    check((code, error, steps) == (1, expected, []), f"a policy of no table must stop the start: {code} {error} {steps}")


@pytest.mark.parametrize("key", ["table", "field"])
def test_a_policy_file_with_a_key_given_twice_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, key: str
) -> None:
    """Python keeps the last of two equal keys, so the first policy of the table would be lost in silence."""
    text = person_fields.POLICY_PATH.read_text()
    place, first = (f'"{OWNER_TABLE}": {{', f'"{OWNER_TABLE}": {{"blocked": "synthetic"}}, ') if key == "table" else ('"key_version":', '"key_version": "v9", ')
    check(text.count(place) == 1, "the committed file holds the key once")
    code, error, steps = start_with_policies(monkeypatch, capsys, tmp_path, text.replace(place, first + place))
    check((code, error, steps) == (1, "bronze: person_policies.json: an object holds a key twice\n", []), f"{code} {error} {steps}")


PLANTED = "zz_planted_value"


def changed_policies(change: Callable[[dict[str, Any]], Any]) -> bytes:
    """The committed policy file with a change of its tables. The table of each changed entry gets the planted name, which no message may show."""
    document = json.loads(person_fields.POLICY_PATH.read_text())
    change(document["tables"])
    return json.dumps(document).encode()


def planted_entry(entry: Any) -> bytes:
    return changed_policies(lambda tables: tables.update({PLANTED: entry}))


def planted_sheet_rule(**fields: Any) -> bytes:
    def change(tables: dict[str, Any]) -> None:
        entry = tables.pop("hcai_util_workbook_sheet_rows")
        tables[PLANTED] = {**entry, "sheet_cells": {**entry["sheet_cells"], **fields}}

    return changed_policies(change)


def planted_treatment(tables: dict[str, Any]) -> None:
    entry = tables[PLANTED] = tables.pop(OWNER_TABLE)
    entry["policies"][0]["treatments"][PLANTED] = {"treatment": PLANTED}


ENTRY = "policy table 4: person policy entry invalid"
# A policy file that cannot be used, each with the planted text, and what the start says of it: the position of the entry and a fixed text or a class name.
UNUSABLE_POLICY_FILES: dict[str, tuple[bytes | None, str]] = {
    "blocked with another value": (planted_entry({"blocked": [PLANTED]}), ENTRY),
    "blocked with another field": (planted_entry({"blocked": PLANTED, PLANTED: 1}), ENTRY),
    "entry with another field": (planted_entry({"reason": PLANTED, PLANTED: []}), ENTRY),
    "entry that is a text": (planted_entry(PLANTED), ENTRY),
    "entry that is nothing": (planted_entry(None), "policy table 4: TypeError"),
    "policy without its fields": (planted_entry({"reason": PLANTED, "policies": [{PLANTED: PLANTED}], "unchanged": []}), "policy table 4: policy_invalid"),
    "treatment that is unknown": (changed_policies(planted_treatment), "policy table 3: policy_invalid"),
    "sheet pattern of an unknown group": (planted_sheet_rule(personal_pattern=f"(?P={PLANTED})"), "policy table 3: PatternError"),
    "sheet pattern with a number too large": (planted_sheet_rule(personal_pattern=PLANTED + "{99999999999}"), "policy table 3: OverflowError"),
    "sheet pattern nested too deep": (planted_sheet_rule(personal_pattern=PLANTED + "(" * 20_000), "policy table 3: RecursionError"),
    "sheet pattern that is no text": (planted_sheet_rule(personal_pattern=[PLANTED]), "policy table 3: TypeError"),
    "sheet rule without layouts": (
        planted_sheet_rule(layouts=PLANTED),
        "policy table 3: person policy entry invalid (no reviewed workbook layout)",
    ),
    "tables that are a list": (json.dumps({"version": 1, "key_version": "v1", "tables": [PLANTED]}).encode(), "AttributeError"),
    "another shape": (json.dumps({PLANTED: PLANTED}).encode(), "person policy file invalid"),
    "a list": (json.dumps([PLANTED]).encode(), "person policy file invalid"),
    "no JSON": (f'{{"{PLANTED}": {PLANTED}'.encode(), "JSONDecodeError"),
    "no text": (PLANTED.encode() + b"\xff", "UnicodeDecodeError"),
    "nested too deep": (f'{{"{PLANTED}": '.encode() + b"[" * 200_000, "RecursionError"),
    "no file": (None, "FileNotFoundError"),
}


def everything_of(error: BaseException | None) -> str:
    """The message, the traceback and the fields of an error and of every error attached to it."""
    if error is None:
        return ""
    fields = {name: getattr(error, name, "") for name in ("args", "doc", "pattern", "object")}
    return f"{''.join(traceback.format_exception(error))} {vars(error)} {fields} {everything_of(error.__cause__)} {everything_of(error.__context__)}"


@pytest.mark.parametrize("what", UNUSABLE_POLICY_FILES)
def test_a_policy_file_that_cannot_be_used_stops_the_start_without_its_text(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, what: str
) -> None:
    """The start prints one line of its own, and the error behind it has no other error and no text of the file."""
    content, problem = UNUSABLE_POLICY_FILES[what]
    code, error, steps = start_with_policies(monkeypatch, capsys, tmp_path, content)
    with pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.read_policies(tmp_path / person_fields.POLICY_PATH)
    check((code, error, steps) == (1, f"bronze: person_policies.json: {problem}\n", []), f"{code} {error[-300:]} {steps}")
    check(raised.value.__cause__ is None and raised.value.__context__ is None, "another error is attached to the refusal")
    check(PLANTED not in everything_of(raised.value) + error, "the refusal shows a text of the policy file")


def test_the_committed_policies_let_the_start_go_on_to_the_source_storage(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    code, error, steps = start_with_policies(monkeypatch, capsys, tmp_path, person_fields.POLICY_PATH.read_text())
    check((code, error, steps) == (-1, "", ["storage"]), f"the committed policies must pass: {code} {error} {steps}")
