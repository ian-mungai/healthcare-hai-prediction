"""The labels of the IPPS and occupational-mix files: the reviewed label rows hold for the same files under any capture."""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest
from jinja2 import Environment, StrictUndefined, select_autoescape

from scripts.lakehouse import bronze, ipps_file_labels
from tests.support import ROOT, check

ALL = list(csv.DictReader((ROOT / "dbt/seeds/ipps_occmix_copy_labels.csv").read_text().splitlines()))
SEED = [row for row in ALL if row["snapshot_id"]]
# The rows of files that the publisher added after our download.
ADDED = [row for row in ALL if not row["snapshot_id"]]
HOLDS = list(csv.DictReader((ROOT / "dbt/seeds/staging_label_holds.csv").read_text().splitlines()))
LABELS = ("label_source", "family", "role", "rule_fiscal_year", "data_fiscal_year", "identity_year", "rule_stage")
# The SHA-256 of the object key and the labels of each reviewed copy, as the label model gave them when it joined on the object key alone.
REVIEWED = (651, "c8cff0d225d26b2c8e4af1e6fad9177367edc0b8606d25d6b952c3b61312e132")
RELATIONS = {
    "ipps_occmix_copy_labels": "seed",
    "staging_label_holds": "holds",
    "stg_bronze__release_observations": "copies",
    "stg_bronze__file_labels": "labelled",
    "stg_bronze__files": "files",
    "ipps_occmix_twins": "twins",
    "stg_cms_ipps_text_lines": "ipps_lines",
    "stg_cms_occupational_mix_text_lines": "occmix_lines",
    "stg_cms_occupational_mix_text_lines_utf16": "occmix_lines",
    "stg_cms_ipps_sheet_rows": "ipps_sheets",
    "stg_cms_occupational_mix_sheet_rows": "occmix_sheets",
}
COMMAND = ".venv/bin/python -m scripts.lakehouse.ipps_file_labels"
# The stored names of these two archives lack the rule stage that their addresses name.
UNSTAGED = ("fy2020-nprm-wi-disparities-alternative-file.zip", "fy2023-ipps-nprm-alternative-budget-neutral-factors.zip")
JINJA = Environment(undefined=StrictUndefined, autoescape=select_autoescape(default_for_string=False), extensions=["jinja2.ext.do"])
MACRO_FILES = ("dbt/macros/file_metadata.sql", "dbt/macros/twin_rows.sql")
MACROS: Any = JINJA.from_string("\n".join((ROOT / path).read_text() for path in MACRO_FILES)).make_module({"ref": lambda name: RELATIONS[name]})


def key(snapshot: str, path: str) -> str:
    """The object key that the bronze load gives the file at ``path`` in the capture ``snapshot``."""
    return hashlib.sha256(f"{snapshot}\0{json.dumps(path.split('!'))}".encode()).hexdigest()[:32]


def copies(rows: list[dict[str, str]], capture: Callable[[str], str] = lambda snapshot: snapshot) -> list[dict[str, str]]:
    """One stored copy for each label row, in the capture that ``capture`` gives for the reviewed one."""
    return [{**row, "snapshot_id": capture(row["snapshot_id"]), "object_key": key(capture(row["snapshot_id"]), row["member_path"])} for row in rows]


def again(snapshot: str) -> str:
    """The ID of a later capture of the same download."""
    return f"{snapshot.split('__')[0]}__20270105T000000Z__{hashlib.sha256(snapshot.encode()).hexdigest()[:32]}"


class Silver:
    """The committed SQL over an in-memory DuckDB that holds the label rows and the stored copies."""

    def __init__(self, stored: list[dict[str, str]], seed: list[dict[str, str]] | None = None, holds: list[dict[str, str]] | None = None) -> None:
        self.connection = duckdb.connect()
        self.table("seed", ALL if seed is None else seed)
        self.table("holds", HOLDS if holds is None else holds)
        fields = ("bronze_table", "object_key", "member_sha256", "member_path", "snapshot_id")
        rows = [
            {field: item[field] for field in fields} | {"observation_id": str(number), "file_name": item["member_path"].rsplit("!", 1)[-1]}
            for number, item in enumerate(stored)
        ]
        self.table("copies", rows)
        for column in ("copy_key varchar", "source_family varchar default 'ipps'"):
            self.connection.execute(f"alter table copies add column {column}")
        self.connection.execute("create view files as select distinct bronze_table, member_sha256 from copies")

    def table(self, name: str, rows: list[dict[str, str]]) -> None:
        self.connection.execute(f"create table {name} ({', '.join(f'{column} varchar' for column in rows[0])})")
        for row in rows:
            self.connection.table(name).insert([value or None for value in row.values()])

    def sql(self, path: str) -> str:
        globals_ = {name: getattr(MACROS, name) for name in dir(MACROS) if not name.startswith("_")}
        return JINJA.from_string((ROOT / path).read_text()).render(ref=lambda name: RELATIONS[name], config=lambda **_: "", **globals_)

    def label(self) -> list[dict[str, Any]]:
        """The rows of the label model, whose guard runs first."""
        self.connection.execute(str(MACROS.assert_original_label_keys())).fetchall()
        self.connection.execute(f"create or replace table labelled as {self.sql('dbt/models/silver/staging/stg_bronze__file_labels.sql')}")
        found = self.connection.sql("select * from labelled order by bronze_table, object_key, observation_id")
        return [dict(zip(found.columns, row, strict=True)) for row in found.fetchall()]

    def problems(self, test: str) -> list[tuple[Any, ...]]:
        """The rows of a committed data test, which fails when it returns one."""
        self.label()
        return self.connection.sql(self.sql(f"dbt/tests/{test}.sql")).fetchall()


def labels(rows: list[dict[str, Any]]) -> list[tuple[str, ...]]:
    return sorted((row["member_sha256"], row["member_path"], *(str(row[name] or "") for name in LABELS)) for row in rows)


def found_labels(silver: Silver) -> list[tuple[str, ...]]:
    """The labels that the model gives each copy, with the path of the copy."""
    rows = silver.label()
    paths = dict(silver.connection.sql("select observation_id, member_path from copies").fetchall())
    return labels([{**row, "member_path": paths[row["observation_id"]]} for row in rows])


def test_the_reviewed_captures_keep_their_labels() -> None:
    rows = Silver(copies(SEED)).label()
    text = "\n".join("|".join([row["object_key"], *(str(row[name] or "") for name in LABELS), str(row["is_label_checksum_match"])]) for row in rows)
    found = (len(rows), hashlib.sha256(text.encode()).hexdigest())
    check(found == REVIEWED, f"the labels of the reviewed copies differ: {found}")


def test_each_label_row_names_the_path_of_its_file() -> None:
    wrong = [row["object_key"] for row in SEED if key(row["snapshot_id"], row["member_path"]) != row["object_key"]]
    check(wrong == [], f"{len(wrong)} label rows name another path than the object key: {wrong[:3]}")


def test_the_same_files_under_new_captures_get_the_reviewed_labels() -> None:
    silver = Silver(copies(SEED, again))
    check(found_labels(silver) == labels(SEED), "the labels differ under the new captures")
    check(silver.problems("assert_file_labels_cover_copies") == [], "the new captures are refused")
    two_sets: dict[str, set[tuple[str, ...]]] = {}
    for row in SEED:
        two_sets.setdefault(row["member_sha256"], set()).add(tuple(row[name] for name in LABELS))
    several = {sha256 for sha256, found in two_sets.items() if len(found) > 1}
    check(len(several) == 21, f"{len(several)} files carry more than one label set")


def test_the_table_map_puts_the_same_files_into_the_same_tables_under_a_new_capture() -> None:
    tables = [table for table in bronze.load_table_map(ROOT / bronze.TABLE_MAP)["tables"] if table["collection"] in ("cms/ipps", "cms/occupational_mix")]
    collections = {table["table"]: table["collection"] for table in tables}
    wrong = {}
    for row in SEED:
        name = row["member_path"].rsplit("!", 1)[-1].rsplit("/", 1)[-1]
        for snapshot in (row["snapshot_id"], again(row["snapshot_id"])):
            chosen = [
                table["table"] for table in tables if table["collection"] == collections[row["bronze_table"]] and bronze.select(table, "", name, snapshot)
            ]
            if chosen != [row["bronze_table"]]:
                wrong[snapshot, name] = chosen
    check(wrong == {}, f"{len(wrong)} files change their table: {list(wrong.items())[:2]}")


def test_a_new_file_or_a_new_path_gets_no_label_and_is_refused() -> None:
    first, second, *rest = copies(SEED, again)
    silver = Silver([{**first, "member_sha256": "0" * 64}, {**second, "member_path": f"other/{second['member_path']}"}, *rest])
    check(sorted(row["observation_id"] for row in silver.label() if row["label_source"] is None) == ["0", "1"], "only the two changed copies have no label")
    with pytest.raises(duckdb.Error, match="files without a label: 2,") as refused:
        silver.problems("assert_file_labels_cover_copies")
    text = str(refused.value)
    check(all(row["member_path"].rsplit("!", 1)[-1] in text for row in (first, second)) and COMMAND in text, text)


def test_a_label_row_or_a_hold_without_its_file_is_refused_beside_a_reviewed_capture_only() -> None:
    held = HOLDS[0]["member_sha256"]
    missing = [row for row in SEED if row["member_sha256"] == held]
    left = [row for row in SEED if row["member_sha256"] != held]
    reviewed = Silver(copies(left))
    check(len(reviewed.problems("assert_file_labels_cover_copies")) == len(missing) > 0, "a label row without its file is refused in the reviewed set")
    check([row[1] for row in reviewed.problems("assert_label_holds_name_stored_files")] == [held], "a hold without its file is refused in the reviewed set")
    new = Silver(copies(left, again))
    check(new.problems("assert_file_labels_cover_copies") == [], "a new set may lack a labelled file")
    check(new.problems("assert_label_holds_name_stored_files") == [], "a new set may lack a held file")
    mixed = Silver([*copies(left[:1]), *copies(left[1:], again)])
    check(len(mixed.problems("assert_file_labels_cover_copies")) == len(missing), "one reviewed capture is enough to refuse")
    check(len(mixed.problems("assert_label_holds_name_stored_files")) == 1, "one reviewed capture is enough to refuse a hold")


def test_one_file_at_one_path_with_two_label_sets_is_refused() -> None:
    repeated = {**SEED[0], "object_key": "another", "snapshot_id": "another", "rule_fiscal_year": "1999"}
    with pytest.raises(duckdb.Error, match="conflicting IPPS label classifications"):
        Silver(copies(SEED), [*SEED, repeated]).label()


def test_a_new_set_with_the_files_that_the_publisher_added_gets_their_labels() -> None:
    found = {row["member_path"]: tuple(row[name] for name in ("bronze_table", "member_sha256", *LABELS)) for row in ADDED}
    cmi = ("names", "cmis_billed_drgs", "data", "2027", "2025", "2025")
    text, workbook = "d5fa2d04966c423ff0abc8214d5f4e8c9cc4a359272bb8632b96b2d6833a63ab", "604985c3b638b7132757b929afd231e34842efe1c58dbe0e1def2a0d3851b2b5"
    wanted = {
        "FY25 CMIs - V42 Billed DRGs (CN 2027).txt": ("cms_ipps_text_lines", text, *cmi, "correction"),
        "FY25 CMIs - V42 Billed DRGs (FR and CN 2027).xls": ("cms_ipps_sheet_rows", workbook, *cmi, "correction+final"),
    }
    check(found == wanted, f"{found}")
    check([row["object_key"] for row in ADDED] == ["", ""], "a row of an added file names no stored object")
    gone = "FY25 CMIs - V42 Billed DRGs (FR 2027).xls"
    held = [row for row in SEED if row["member_path"] != gone] + ADDED
    silver = Silver(copies(held, lambda snapshot: again(snapshot or "main-cmi-ipps__")))
    check(found_labels(silver) == labels(held), "the labels of the new set differ")
    check(silver.problems("assert_file_labels_cover_copies") == [], "the new set is refused")


def test_the_reviewed_set_passes_without_the_added_files() -> None:
    silver = Silver(copies(SEED))
    check(ADDED != [] and silver.problems("assert_file_labels_cover_copies") == [], "the reviewed set is refused for a file that it never held")


def test_an_added_file_with_other_bytes_is_refused_by_name() -> None:
    changed = [{**row, "member_sha256": "0" * 64} for row in copies(ADDED, lambda _: "main-cmi-ipps__new")]
    with pytest.raises(duckdb.Error, match="files without a label: 1,") as refused:
        Silver([*copies(SEED), changed[0]]).problems("assert_file_labels_cover_copies")
    check(changed[0]["member_path"] in str(refused.value) and COMMAND in str(refused.value), str(refused.value))


def test_the_refusal_names_five_files_and_counts_all() -> None:
    changed = [{**row, "member_sha256": "0" * 64} for row in copies(SEED[:7])]
    with pytest.raises(duckdb.Error, match="files without a label: 7,") as refused:
        Silver(changed).problems("assert_file_labels_cover_copies")
    named = [row for row in changed if f"{row['bronze_table']} {row['member_path'].rsplit('!', 1)[-1]}" in str(refused.value)]
    check(len(named) == 5, str(refused.value))


def test_an_added_row_with_a_wrong_label_conflicts_with_the_row_of_the_stored_file() -> None:
    wrong = [{**row, "rule_stage": "proposed"} for row in ADDED[:1]]
    made = copies(ADDED[:1], lambda _: "main-cmi-ipps__new")
    with pytest.raises(duckdb.Error, match="conflicting IPPS label classifications"):
        Silver([*copies(SEED), *made], [*SEED, *made, *wrong]).label()
    check(len(Silver([*copies(SEED), *made], [*SEED, *made, *ADDED[:1]]).label()) == len(SEED) + 1, "an equal row doubles no copy")


def stored_files(rows: list[dict[str, str]]) -> list[ipps_file_labels.Stored]:
    """The stored files of ``rows`` as the generator reads them, each with the name of the archive that its capture asked for."""
    queue = json.loads((ROOT / "config/acquisition/baseline_run/queue.json").read_text())
    archives = {unit["snapshot_id"]: unit["url"].rsplit("/", 1)[-1] for unit in queue["queue"] if "url" in unit}
    names = {snapshot: "" if name in UNSTAGED else name for snapshot, name in archives.items()}
    return [
        ipps_file_labels.Stored(
            row["bronze_table"],
            row["object_key"],
            row["member_sha256"],
            row["snapshot_id"],
            names.get(row["snapshot_id"], ""),
            tuple(row["member_path"].split("!")),
        )
        for row in rows
    ]


class Generator:
    """The real command on copies of the two seeds, with the stored files given."""

    def __init__(self, folder: Path, patch: pytest.MonkeyPatch, stored: list[dict[str, str]]) -> None:
        self.labels, self.twins = folder / "labels.csv", folder / "twins.csv"
        self.labels.write_text(ipps_file_labels.LABELS_SEED.read_text())
        self.twins.write_text(ipps_file_labels.TWINS_SEED.read_text())
        patch.setattr(ipps_file_labels, "LABELS_SEED", self.labels)
        patch.setattr(ipps_file_labels, "TWINS_SEED", self.twins)
        patch.setattr(ipps_file_labels, "collect", lambda: stored_files(stored))
        self.patch = patch

    def run(self, *arguments: str) -> int:
        self.patch.setattr(sys, "argv", ["ipps_file_labels", *arguments])
        return ipps_file_labels.main()


def test_the_command_reproduces_the_seeds_of_the_reviewed_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    before = ipps_file_labels.LABELS_SEED.read_text()
    generator = Generator(tmp_path, monkeypatch, SEED)
    check(generator.run("--check") == 0, "the check refuses the reviewed set")
    check(generator.run() == 0 and generator.labels.read_text() == before, "the command changes the label rows of the reviewed set")
    lost = before.replace("\n" + ",".join(ADDED[0].values()) + "\n", "\n")
    generator.labels.write_text(before.replace(SEED[0]["snapshot_id"], "").replace(SEED[0]["object_key"], ""))
    check(generator.run("--check") == 1, "a stored file whose row names no capture passes the check")
    generator.labels.write_text(lost)
    check(lost != before and generator.run() == 0 and generator.labels.read_text() == lost, "the command makes a row for a file that it does not know")


@pytest.mark.parametrize("changed", ["", "labels", "twins"], ids=["the committed seeds", "another label", "another twin pair"])
def test_the_real_staging_run_compares_the_seeds_that_the_command_makes(changed: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import run_staging_e2e

    generator = Generator(tmp_path, monkeypatch, SEED)
    if changed:
        seed: Path = getattr(generator, changed)
        seed.write_text(seed.read_text().rsplit("\n", 2)[0] + "\n")

    class Stopped(Exception):
        """The run stops where its first build would start."""

    def no_build(*_: Any) -> None:
        raise Stopped

    monkeypatch.setattr(run_staging_e2e, "CASES", tmp_path / "cases")
    monkeypatch.setattr(run_staging_e2e, "pinned_run", no_build)
    with pytest.raises(Stopped):
        run_staging_e2e.real_stage(once=True)
    found = run_staging_e2e.REAL_PARTIAL["outcome"]["checks"]
    check(found == {"generator_reproduces_seeds": not changed}, f"{found}")


def test_the_command_puts_the_row_of_a_stored_file_in_place_of_the_added_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    later = copies(ADDED[:1], lambda _: "main-cmi-ipps__new")
    generator = Generator(tmp_path, monkeypatch, [*SEED, *later])
    check(generator.run("--check") == 1, "the check passes a seed without the row of the stored file")
    for _ in range(2):
        check(generator.run() == 0, "the command fails")
        rows = list(csv.DictReader(generator.labels.read_text().splitlines()))
        found = [row for row in rows if row["member_sha256"] == ADDED[0]["member_sha256"]]
        check(found == later and len(rows) == len(ALL), f"{found}")
        check([row for row in rows if not row["snapshot_id"]] == ADDED[1:], "the row of the other added file is lost")
    check(generator.run("--check") == 0, "the check refuses its own result")


def test_the_command_refuses_an_added_row_that_differs_from_the_stored_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    generator = Generator(tmp_path, monkeypatch, [*SEED, *copies(ADDED[:1], lambda _: "main-cmi-ipps__new")])
    row = ",".join(ADDED[0].values())
    wrong = generator.labels.read_text().replace(row, ",".join({**ADDED[0], "rule_stage": "proposed"}.values()))
    generator.labels.write_text(wrong)
    check(generator.run() == 1 and generator.labels.read_text() == wrong, "the command hides the wrong label")
    text = capsys.readouterr().err
    check(ADDED[0]["member_path"] in text and "rule_stage" in text, text)


def test_the_command_keeps_an_added_row_beside_another_file_of_its_name_or_the_same_file_at_another_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = [{**ADDED[1], "member_sha256": "0" * 64}, {**ADDED[1], "member_path": f"other.zip!{ADDED[1]['member_path']}"}]
    generator = Generator(tmp_path, monkeypatch, [*SEED, *copies(other, lambda _: "main-cmi-ipps__new")])
    check(generator.run() == 0, "the command fails")
    rows = list(csv.DictReader(generator.labels.read_text().splitlines()))
    check([row for row in rows if not row["snapshot_id"]] == ADDED and len(rows) == len(ALL) + 2, f"{len(rows)} rows")


def test_the_command_drops_the_row_of_an_ordinary_file_that_is_not_stored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gone = next(row for row in SEED if row["member_path"] == "FY25 CMIs - V42 Billed DRGs (FR 2027).xls")
    generator = Generator(tmp_path, monkeypatch, [row for row in SEED if row is not gone])
    check(generator.run("--check") == 1, "the check passes a row without its file")
    check(generator.run() == 0, "the command fails")
    check(list(csv.DictReader(generator.labels.read_text().splitlines())) == [row for row in ALL if row is not gone], "another row than the lost one changed")


def test_the_rows_of_the_added_files_follow_the_rules_of_the_generator() -> None:
    made = [ipps_file_labels.label(stored, {}) for stored in stored_files(ADDED)]
    check(made == ADDED, f"{made}")


def test_the_same_labels_from_two_captures_give_each_copy_one_row() -> None:
    twice = [*copies(SEED), *copies(SEED[:3], again)]
    rows = Silver(twice, twice).label()
    check(len(rows) == len(twice) == len({row["observation_id"] for row in rows}), f"{len(rows)} rows for {len(twice)} copies")


def test_a_labelled_path_that_no_copy_holds_is_refused_though_its_file_is_stored_at_another_path() -> None:
    paths: dict[str, list[dict[str, str]]] = {}
    for row in SEED:
        paths.setdefault(row["member_sha256"], []).append(row)
    missing = next(rows[0] for rows in paths.values() if len(rows) > 1)
    problems = Silver(copies([row for row in SEED if row is not missing])).problems("assert_file_labels_cover_copies")
    check([row[1] for row in problems] == [missing["object_key"]], f"{problems}")


def test_a_reviewed_override_holds_for_the_same_file_under_a_new_capture() -> None:
    overridden = [row for row in SEED if row["label_source"] == "override"]
    check(len(overridden) == 2, f"{len(overridden)} overridden rows")
    stored = [
        ipps_file_labels.Stored(row["bronze_table"], row["object_key"], row["member_sha256"], row["snapshot_id"], "", tuple(row["member_path"].split("!")))
        for row in copies(overridden, again)
    ]
    rows = ipps_file_labels.labels(stored, ipps_file_labels.load_overrides())
    check(labels(rows) == labels(overridden), f"{rows}")
    changed = ipps_file_labels.Stored("cms_ipps_text_lines", "key", "0" * 64, "capture", "", stored[0].member_chain)
    with pytest.raises(ipps_file_labels.LabelError, match="no fiscal year"):
        ipps_file_labels.labels([changed], ipps_file_labels.load_overrides())


def test_the_generator_gives_the_reviewed_row_of_each_file_inside_an_archive() -> None:
    inside = [row for row in SEED if "!" in row["member_path"]]
    check(len(inside) == 332, f"{len(inside)} files inside an archive")
    overrides = ipps_file_labels.load_overrides()
    made = [
        ipps_file_labels.label(
            ipps_file_labels.Stored(row["bronze_table"], row["object_key"], row["member_sha256"], row["snapshot_id"], "", tuple(row["member_path"].split("!"))),
            overrides,
        )
        for row in inside
    ]
    wrong = [row["object_key"] for row, found in zip(inside, made, strict=True) if row != found]
    check(wrong == [], f"{len(wrong)} rows differ from the reviewed ones: {wrong[:3]}")


@pytest.mark.parametrize("loaded", [("text", "workbook"), ("text",), ("workbook",)], ids=" and ".join)
def test_a_twin_pair_counts_only_where_both_of_its_files_are_loaded(loaded: tuple[str, ...]) -> None:
    files = {"text": ("cms_ipps_text_lines", "a" * 64), "workbook": ("cms_ipps_sheet_rows", "b" * 64)}
    stored = [
        {"bronze_table": table, "object_key": side, "member_sha256": sha256, "member_path": side, "snapshot_id": "capture"}
        for side, (table, sha256) in files.items()
        if side in loaded
    ]
    silver = Silver(stored)
    pair = {f"{side}_{field}": value for side, values in files.items() for field, value in zip(("table", "sha256"), values, strict=True)}
    silver.table("twins", [pair])
    for kind in ("ipps", "occmix"):
        silver.connection.execute(f"create table {kind}_lines (_member_sha256 varchar, _row_number integer, line_text varchar)")
        silver.connection.execute(f"create table {kind}_sheets (_member_sha256 varchar, sheet_name varchar, sheet_row integer, cells varchar[])")
    if "text" in loaded:
        silver.connection.table("ipps_lines").insert([files["text"][1], 1, "010001\t1.5"])
    if "workbook" in loaded:
        silver.connection.table("ipps_sheets").insert([files["workbook"][1], "Sheet1", 1, ["010001", "1.5"]])
    found = silver.connection.sql(silver.sql("dbt/models/silver/staging/stg_bronze__twin_comparison.sql"))
    rows = [dict(zip(found.columns, row, strict=True)) for row in found.fetchall()]
    check([row["twin_status"] for row in rows] == (["agree"] if len(loaded) == 2 else []), f"{rows}")
