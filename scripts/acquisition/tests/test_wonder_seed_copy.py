"""The published copies of the CDC WONDER exports: every row with no death is shown as CDC shows a count of 1 to 9, and every other byte stays.

The exports of these cases are synthetic. The rows with no death and the refused small counts are made while a case runs.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import build_wonder_plan, store_wonder_export, wonder_seed_copy
from scripts.acquisition import wonder_export_contract as contract
from scripts.acquisition.run_wonder_export_e2e import FLOOR, export_text, rows
from scripts.acquisition.s3_store import encoded_json, fingerprint
from scripts.acquisition.source_registry import canonical_hash, read_json
from tests.support import check

BUNDLE = Path("config/acquisition/baseline_run")
SEED = Path("config/acquisition/bootstrap_seed/manual_units")
HIDDEN_ROWS = {"D76_1999_2005": 7, "D76_2006_2012": 13, "D76_2013_2019": 11, "D76_2020_2020": 3, "D158_2018_2024": 10, "D158_2024_2024": 1}
TOKEN = b"Suppressed"


def line(code: str, year: int, *values: str) -> bytes:
    """One table row as WONDER writes it: the names and codes in quotes, the values without."""
    return "\t".join(["", f'"County {code}"', f'"{code}"', f'"{year}"', f'"{year}"', *values]).encode()


def export(*rows: bytes, header: bytes | None = None, end: bytes = b"\n") -> bytes:
    """An export with these table rows and the query record and notes of a WONDER file."""
    text = export_text("D76", 2020, 2020).replace(b"\r\n", b"\n").split(b"\n")
    notes = text[text.index(b'"---"') :]
    return end.join([text[0] if header is None else header, *rows, *notes])


SHOWN = line("01001", 2020, "120", "10000", "1200.0", "990.1", "1409.9", "109.5")
NO_DEATH = line("01003", 2020, "0", "800", "Unreliable", "0.0", "461.1", "0.0")
OTHER_NO_DEATH = line("01005", 2020, "0", "700", "0.0", "0.0", "527.0", "0.0")
CDC_HIDDEN = line("01007", 2020, "Suppressed", "900", "Suppressed", "Suppressed", "Suppressed", "Suppressed")
MISSING = line("01009", 2020, "Missing", "Missing", "Missing", "Missing", "Missing", "Missing")


@pytest.mark.parametrize("end", [b"\n", b"\r\n"], ids=["line_feed", "carriage_return"])
def test_each_row_with_no_death_gets_the_token_in_five_columns_and_every_other_byte_stays(end: bytes) -> None:
    original = export(SHOWN, NO_DEATH, CDC_HIDDEN, MISSING, OTHER_NO_DEATH, end=end)
    copy, hidden = wonder_seed_copy.hide(original)
    first = b"\t".join([*NO_DEATH.split(b"\t")[:5], TOKEN, b"800", TOKEN, TOKEN, TOKEN, TOKEN])
    second = b"\t".join([*OTHER_NO_DEATH.split(b"\t")[:5], TOKEN, b"700", TOKEN, TOKEN, TOKEN, TOKEN])
    check(hidden == 2 and copy == export(SHOWN, first, CDC_HIDDEN, MISSING, second, end=end), "only the two rows changed, in exactly five columns")
    table, _ = contract.split_export(copy)
    values = [row[5:] for row in table if row[2] in {"01003", "01007"}]
    check([row[:1] + row[2:] for row in values] == [["Suppressed"] * 5] * 2, f"a hidden row reads as a row that CDC hid: {values}")


SMALL = str(4 + 3)


@pytest.mark.parametrize(
    ("original", "message"),
    [
        (export(SHOWN, CDC_HIDDEN, MISSING), "no row with 0 deaths"),
        (export(NO_DEATH, line("01011", 2020, SMALL, "900", "1.0", "1.0", "1.0", "1.0")), "count of 1 to 9"),
        (export(NO_DEATH, header=export_text("D76", 2020, 2020).split(b"\r\n")[0].replace(b'"Population"', b'"Persons"')), "other columns"),
        (export(NO_DEATH, header=export_text("D76", 2020, 2020).split(b"\r\n")[0] + b'\t"Age"'), "other columns"),
        (export(NO_DEATH, SHOWN + b"\t1"), "another number of columns"),
        (export(NO_DEATH).replace(b'"---"', b'"***"'), "no query record"),
    ],
    ids=["no_such_row", "small_count", "renamed_column", "added_column", "long_row", "no_notes"],
)
def test_an_input_that_is_not_an_untouched_export_is_refused_without_naming_a_county(original: bytes, message: str) -> None:
    with pytest.raises(ValueError, match=message) as refused:
        wonder_seed_copy.hide(original)
    check("County 0" not in str(refused.value), f"the message names no county: {refused.value}")


def test_nine_deaths_are_too_few_to_publish_and_ten_are_not() -> None:
    for deaths, small in ((9, 1), (10, 0)):
        body = export(line("01001", 2020, str(deaths), "900", "1.0", "1.0", "1.0", "1.0"), NO_DEATH)
        check(contract.unpublishable_line(body) == (2 if small else 3), "the first line that is too small to publish is named")
        if small:
            with pytest.raises(ValueError, match="count of 1 to 9"):
                wonder_seed_copy.hide(body)
        else:
            check(wonder_seed_copy.hide(body)[1] == 1, "a count that CDC shows stays")


def table_with_no_death(year: int) -> list[list[str]]:
    """The rows of a synthetic export in which one county has no death."""
    table = rows("D76", range(year, year + 1))
    table[3][5:] = ["0", "800", "Unreliable", "0.0", "461.1", "0.0"]
    return table


class Folder:
    """A bundle with two WONDER units, their plan and a folder with their originals."""

    def __init__(self, root: Path) -> None:
        self.bundle, self.seed, self.originals, self.plan = root / "bundle", root / "seed", root / "originals", root / "plan.json"
        self.bundle.mkdir()
        self.bodies: dict[str, bytes] = {}
        units, specs, batches = [], {}, []
        for number, year in enumerate((2019, 2020)):
            snapshot, name = f"WONDER_EXPORT__{number}", f"wonder_D76_{year}_{year}.txt"
            body = export_text("D76", year, year, table_with_no_death(year))
            self.bodies[f"{snapshot}/{name}"] = body
            batches.append({"database": "D76", "years": [year, year], "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)})
            units.append({"snapshot_id": snapshot, "mode": "wonder_export", "disposition": "approved_manual"})
            specs[snapshot] = {"mode": "wonder_export", "stored_data_files": ["county_year.csv", name]}
        self.write(self.originals, self.bodies)
        (self.bundle / "queue.json").write_text(json.dumps({"queue": units}))
        (self.bundle / "capture_specs.json").write_text(json.dumps({"kind": "capture_specs", "specs": specs}, indent=1, sort_keys=True) + "\n")
        self.locked: dict[str, Any] = {
            "header": contract.HEADER,
            "fixed_parameters": contract.FIXED_PARAMETERS,
            "min_counties_per_year": 100,
            "required_state_fips": ["01"],
            "batches": batches,
        }

    @staticmethod
    def write(folder: Path, bodies: dict[str, bytes]) -> None:
        for name, body in bodies.items():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_bytes(body)

    def run(self, monkeypatch: pytest.MonkeyPatch, originals: Path | None = None) -> None:
        folders = ["--originals", str(originals or self.originals), "--root", str(self.bundle), "--seed", str(self.seed)]
        monkeypatch.setattr(sys, "argv", ["wonder_seed_copy", *folders])
        monkeypatch.setattr(wonder_seed_copy, "locked_plan", lambda _path: self.locked)
        wonder_seed_copy.main()

    def written(self) -> dict[str, bytes]:
        found = {path.relative_to(self.seed).as_posix(): path.read_bytes() for path in self.seed.rglob("*") if path.is_file()}
        return found | {"specs": (self.bundle / "capture_specs.json").read_bytes()}


def test_the_step_writes_each_copy_with_its_record_and_a_second_run_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = Folder(tmp_path)
    folder.run(monkeypatch)
    first = folder.written()
    check(set(first) == {*folder.bodies, "specs"}, f"one copy for each unit, under its stored name, and nothing else: {sorted(first)}")
    specs = json.loads(first["specs"])["specs"]
    for (name, original), batch in zip(folder.bodies.items(), folder.locked["batches"], strict=True):
        record = specs[name.split("/")[0]]["seeded_copy"]
        derived = contract.validate_export(first[name], batch, folder.locked)[0]
        check((record["original_sha256"], record["original_bytes"]) == (batch["sha256"], batch["bytes"]), "the record names the original")
        check((record["sha256"], record["bytes"]) == (hashlib.sha256(first[name]).hexdigest(), len(first[name])), "the record names the copy")
        check((record["derived_sha256"], record["derived_bytes"]) == (hashlib.sha256(derived).hexdigest(), len(derived)), "and the file rebuilt from it")
        check(record["rows_hidden"] == 1 and record["change"] == contract.CHANGE and first[name] != original, f"and the change: {record}")
    folder.run(monkeypatch)
    check(folder.written() == first, "the same originals give the same bytes")
    folder.run(monkeypatch, originals=folder.seed)
    check(folder.written() == first, "its own output stays as it is")
    said = capsys.readouterr().out
    check("Synthetic 0" not in said and "01005" not in said, f"the output names no county: {said}")


def test_a_file_that_is_neither_the_recorded_original_nor_its_copy_is_refused_and_nothing_is_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = Folder(tmp_path)
    before = folder.written()
    last = list(folder.bodies)[-1]
    (folder.originals / last).write_bytes(folder.bodies[last] + b"\n")
    with pytest.raises(ValueError, match="neither the recorded original nor its copy"):
        folder.run(monkeypatch)
    check(folder.written() == before, "no copy and no record was written, also not for the units before it")


def test_the_six_published_copies_show_no_count_of_nine_or_fewer_and_hide_the_rows_the_note_counts() -> None:
    specs = read_json(BUNDLE / "capture_specs.json")["specs"]
    hidden = {}
    for batch in read_json(contract.PLAN_PATH)["batches"]:
        name = contract.stored_name(batch)
        [snapshot] = [snapshot for snapshot, spec in specs.items() if name in spec["stored_data_files"]]
        body = (SEED / snapshot / name).read_bytes()
        record = specs[snapshot]["seeded_copy"]
        check(contract.unpublishable_line(body) is None, f"{name} shows no count of nine or fewer")
        check((record["original_sha256"], record["sha256"]) == (batch["sha256"], hashlib.sha256(body).hexdigest()), f"{name} is the recorded copy")
        hidden[name.removeprefix("wonder_").removesuffix(".txt")] = record["rows_hidden"]
    check(hidden == HIDDEN_ROWS, f"the rows hidden in each file: {hidden}")


def lock_specification(bundle: Path, batch: dict, record: dict | None) -> Path:
    """A bundle whose specification records RECORD for the export of BATCH, with its lock. Returns the specification."""
    bundle.mkdir(exist_ok=True)
    spec = {"mode": "wonder_export", "stored_data_files": ["county_year.csv", contract.stored_name(batch)]} | ({"seeded_copy": record} if record else {})
    path = bundle / "capture_specs.json"
    path.write_bytes(encoded_json({"kind": "capture_specs", "specs": {"WONDER_EXPORT__x": spec}}))
    listed = [{"path": path.name, "bytes": path.stat().st_size, "sha256": fingerprint(path)[0]}]
    (bundle / "inputs.lock.json").write_bytes(encoded_json({"files": listed}))
    return path


@pytest.fixture(scope="module")
def capture(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """The stored capture of a published copy, written by the collector under a synthetic locked plan."""
    root = tmp_path_factory.mktemp("capture")
    original = export_text("D76", 2020, 2020, table_with_no_death(2020))
    known = {"database": "D76", "years": [2020, 2020], "filename": "x.xls", "bytes": len(original), "sha256": hashlib.sha256(original).hexdigest()}
    plan = build_wonder_plan.build({"verified_downloads": [known]}, min_counties_per_year=FLOOR)
    [batch] = plan["batches"]
    copy, record = wonder_seed_copy.published(original, batch, plan)
    source = root / "source"
    source.mkdir()
    (source / contract.stored_name(batch)).write_bytes(copy)
    proof = {
        "file_name": "x.xls",
        "origin_urls": [contract.ORIGIN + "D76"],
        "created_at_utc": "2026-09-28T23:18:44+00:00",
        "captured_at_utc": "2026-12-30T20:00:00+00:00",
        "changed_copy": {name: record[name] for name in contract.COPY_FIELDS},
    }
    (source / "download.json").write_bytes(encoded_json(proof))
    (root / "plan.json").write_bytes(encoded_json(plan))
    (root / "plan.lock.json").write_bytes(encoded_json({"plan_sha256": canonical_hash(plan)}))
    lock_specification(root / "bundle", batch, record)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(contract, "PLAN_PATH", root / "plan.json")
        patch.setattr(contract, "SPECS_PATH", root / "bundle/capture_specs.json")
        store_wonder_export.make_receipt(plan, batch, source / contract.stored_name(batch), root)
        (root / "original.txt").write_bytes(original)
        yield root


def altered(capture: Path, target: Path, change: Callable[[dict, dict, Path], None]) -> Path:
    """A copy of the capture with a changed receipt lineage or proof and, for each file, the digest of its present bytes."""
    shutil.copytree(capture / "capture", target)
    receipt, proof = read_json(target / "receipt.json"), read_json(target / "evidence/download_proof.json")
    lineage = json.loads(receipt["lineage"]["extraction_or_query"])
    change(lineage, proof, target)
    (target / "evidence/download_proof.json").write_bytes(encoded_json(proof))
    for item in receipt["artifacts"]:
        item["sha256"], item["byte_count"] = fingerprint(target / item["storage_path"])
    receipt["lineage"]["extraction_or_query"] = json.dumps(lineage)
    (target / "receipt.json").write_bytes(encoded_json(receipt))
    return target / "receipt.json"


def test_the_stored_capture_of_a_published_copy_is_accepted(capture: Path, tmp_path: Path) -> None:
    receipt = store_wonder_export.verify_local(altered(capture, tmp_path / "same", lambda *_: None))
    check(receipt["artifacts"][0]["sha256"] == json.loads(receipt["lineage"]["extraction_or_query"])["changed_copy"]["sha256"], "it stores the copy")


def record_change(**values: object) -> Callable[[dict, dict, Path], None]:
    def change(lineage: dict, proof: dict, _target: Path) -> None:
        lineage["changed_copy"] |= values
        proof["changed_copy"] = lineage["changed_copy"]

    return change


def without_record(lineage: dict, _proof: dict, _target: Path) -> None:
    del lineage["changed_copy"]


def proof_without_record(_lineage: dict, proof: dict, _target: Path) -> None:
    del proof["changed_copy"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (record_change(original_sha256="0" * 64), "names another original"),
        (record_change(original_bytes=1), "names another original"),
        (record_change(change="nothing"), "copy record differs"),
        (record_change(rows_hidden=0), "copy record differs"),
        (record_change(note="x"), "copy record differs"),
        (record_change(sha256="0" * 64), "raw hash differs"),
        (without_record, "raw hash differs"),
        (proof_without_record, "download proof differs"),
    ],
    ids=["original_digest", "original_size", "another_change", "no_hidden_row", "another_field", "copy_digest", "lineage_silent", "proof_silent"],
)
def test_a_receipt_that_does_not_say_what_the_copy_is_cannot_be_stored(
    capture: Path, tmp_path: Path, change: Callable[[dict, dict, Path], None], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        store_wonder_export.verify_local(altered(capture, tmp_path / "changed", change))


def test_a_copy_that_still_shows_a_row_of_no_death_cannot_be_stored(capture: Path, tmp_path: Path) -> None:
    def showing(lineage: dict, proof: dict, target: Path) -> None:
        body = (capture / "original.txt").read_bytes() + b"\r\n"
        lineage["expected_sha256"] = proof["sha256"] = hashlib.sha256(body).hexdigest()
        record_change(sha256=lineage["expected_sha256"], bytes=len(body))(lineage, proof, target)
        next((target / "raw").iterdir()).write_bytes(body)

    with pytest.raises(ValueError, match="shows a count of nine or fewer deaths"):
        store_wonder_export.verify_local(altered(capture, tmp_path / "showing", showing))


def another_copy(lineage: dict, proof: dict, target: Path) -> None:
    """Another file that hides one more row than the locked copy. The receipt, the proof and the rebuilt file all agree with it."""
    plan = read_json(target / "references/scope.json")
    [raw] = (target / "raw").iterdir()
    lines = raw.read_bytes().split(b"\r\n")
    number = next(number for number, text in enumerate(lines[1:], 1) if text.split(b"\t")[5].strip(b'"').isdigit())
    fields = lines[number].split(b"\t")
    lines[number] = b"\t".join([*fields[:5], TOKEN, fields[6], TOKEN, TOKEN, TOKEN, TOKEN])
    body = b"\r\n".join(lines)
    derived, statistics = contract.validate_export(body, plan["batches"][0], plan)
    raw.write_bytes(body)
    (target / "derived/county_year.csv").write_bytes(derived)
    values = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body), "rows_hidden": 2}
    lineage["expected_sha256"] = values["sha256"]
    proof |= {"sha256": values["sha256"], "bytes": values["bytes"], "statistics": statistics, "query": statistics["query"]}
    record_change(**values)(lineage, proof, target)


@pytest.mark.parametrize(
    "change",
    [record_change(rows_hidden=1_000_000), record_change(rows_hidden=2), record_change(rows_hidden=True), another_copy],
    ids=["more_rows_than_the_export", "one_row_more", "another_type", "another_file"],
)
def test_a_receipt_that_agrees_with_itself_but_not_with_the_locked_specification_is_refused(
    capture: Path, tmp_path: Path, change: Callable[[dict, dict, Path], None]
) -> None:
    with pytest.raises(ValueError, match="changed copy differs from the locked specification"):
        store_wonder_export.verify_local(altered(capture, tmp_path / "changed", change))


@pytest.mark.parametrize("state", ["not_locked", "no_record", "no_unit"])
def test_a_changed_copy_needs_a_locked_specification_that_records_it(capture: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state: str) -> None:
    [batch] = read_json(capture / "plan.json")["batches"]
    record = read_json(capture / "bundle/capture_specs.json")["specs"]["WONDER_EXPORT__x"]["seeded_copy"]
    path = lock_specification(tmp_path / "bundle", batch, None if state == "no_record" else record)
    if state == "no_unit":
        path = lock_specification(tmp_path / "bundle", batch | {"years": [1999, 1999]}, record)
    if state == "not_locked":
        path.write_bytes(path.read_bytes() + b"\n")
    monkeypatch.setattr(contract, "SPECS_PATH", path)
    with pytest.raises(ValueError, match="WONDER specification"):
        store_wonder_export.verify_local(altered(capture, tmp_path / "same", lambda *_: None))


def one_time(_lineage: dict, proof: dict, _target: Path) -> None:
    proof["created_at_utc"] = proof.pop("captured_at_utc")


def another_time(_lineage: dict, proof: dict, _target: Path) -> None:
    proof["captured_at_utc"] = proof["created_at_utc"]


@pytest.mark.parametrize("change", [one_time, another_time], ids=["one_time", "another_time"])
def test_a_changed_copy_whose_proof_does_not_name_the_capture_time_is_refused(
    capture: Path, tmp_path: Path, change: Callable[[dict, dict, Path], None]
) -> None:
    """No person downloaded the changed copy, so its proof must tell the time of the capture from the time the export was saved."""
    with pytest.raises(ValueError, match="download proof differs"):
        store_wonder_export.verify_local(altered(capture, tmp_path / "changed", change))
