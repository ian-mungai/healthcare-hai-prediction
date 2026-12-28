"""E2E cases for the drift check on synthetic fixtures: no real patient, hospital or CMS record is read or written.

Every case writes small Parquet matrices with DuckDB from a fixed hash, starts ``python -m monitoring.drift_check`` as a child process and judges its exit
code, its message and the record file it leaves. The cases that need Evidently run only when ``.tools/evidently`` exists and its python reports the
project Python (``requires-python``), and are reported as blocked otherwise, never as passed. The host environment has no Evidently by design, so a
case that starts the check with it must see the dependency named.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
from jsonschema import Draft202012Validator

from monitoring.drift_check import parse_record
from scripts.process import run_command
from scripts.quality import python_version

ROOT = Path(__file__).resolve().parents[1]
PYTHON = str(ROOT / ".venv/bin/python")
EVIDENTLY_PYTHON = ROOT / ".tools/evidently/bin/python"
EVIDENTLY_PROGRAM = str(EVIDENTLY_PYTHON)
RECORD_SCHEMA = ROOT / "data_contracts/monitoring/drift_record.schema.json"
DASHBOARD = ROOT / "monitoring/grafana/dashboards/hai_drift.json"
ALERT_RULES = ROOT / "monitoring/grafana/provisioning/alerting/rules_drift.yml"
TIMEOUT = 600
RUN_ID = "drift_elastic_net_0a1b2c3d"
NUMERIC = ("f_num_a", "f_num_b", "f_num_c", "f_num_d")
FEATURES = (*NUMERIC, "f_cat")
SPINE_KEY_SQL = "printf('%06d:%d', {hospital}, {year})"  # <CCN>:<window year>, as the feature store writes it
Problems = list[str]


class Blocked(Exception):
    """The case needs a tool this machine does not have."""


@dataclass
class Fixture:
    """The knobs of one synthetic pair of matrices. Row ``i`` of each side is hospital ``i``, so the current rows are hospitals of the reference. The
    ``other_rows`` are more current rows, of hospitals that the reference does not hold, whose values lie far off. ``draw`` names another random draw of the
    current values, and ``shift_sd`` moves every current number by that many standard deviations. ``numbers`` is the SQL of every numeric feature on the
    reference side and on the current side, in place of the uniform draw, and ``category`` the SQL of the categorical feature on both sides."""

    shifted: tuple[str, ...] = ()
    reference_rows: int = 1500
    current_rows: int = 1200
    other_rows: int = 0
    draw: str = ""
    shift_sd: float = 0.0
    numbers: tuple[str, str] | None = None
    category: str = ""
    reference_newest_year: int = 2021
    current_year: int = 2022
    population: str = "primary"
    current_population: str = "primary"
    hai_type: str = "HAI_1"
    current_hai_type: str = "HAI_1"
    features: tuple[str, ...] = FEATURES
    null_in_reference: tuple[str, ...] = ()
    null_in_current: tuple[str, ...] = ()
    nan_in_reference: tuple[str, ...] = ()
    nan_in_current: tuple[str, ...] = ()
    mostly_null_in_reference: str | None = None
    drop_from_current: str | None = None
    drop_from_reference: str | None = None
    cat_as_number_in_current: bool = False
    corrupt_reference: str = ""
    corrupt_current: str = ""
    extra: dict[str, Any] = field(default_factory=dict)


CHANGED_ROWS = "share of changed rows"  # the measure of the size when the reference of a number holds one value only
UNIFORM_SD = 12**-0.5  # the standard deviation of a uniform draw between 0 and 1


def column_sql(name: str, shifted: bool, draw: str = "", shift_sd: float = 0.0, number: str = "", category: str = "") -> str:
    if category and name == "f_cat":
        return category
    if number and name != "f_cat":
        return number
    drawn = f"hash('{name}{draw}' || i::VARCHAR)"
    if name == "f_cat":
        return f"CASE WHEN {drawn} % 10 < 8 THEN 'x' ELSE 'y' END" if shifted else f"(['x', 'y', 'z'])[({drawn} % 3)::BIGINT + 1]"
    unit = f"({drawn} % 1000000) / 1000000.0"
    moved = 0.5 if shifted else shift_sd * UNIFORM_SD
    return f"{unit} + {moved}" if moved else unit


def write_matrix(
    path: Path,
    rows: int,
    year_of: str,
    shifted: tuple[str, ...],
    null: tuple[str, ...],
    drop: str | None,
    numeric_cat: bool = False,
    mostly_null: str | None = None,
    nan: tuple[str, ...] = (),
    other_rows: int = 0,
    draw: str = "",
    shift_sd: float = 0.0,
    number: str = "",
    category: str = "",
) -> None:
    columns = []
    for name in FEATURES:
        if name == drop:
            continue
        expression = (
            ("NULL::VARCHAR" if name == "f_cat" else "NULL::DOUBLE") if name in null else column_sql(name, name in shifted, draw, shift_sd, number, category)
        )
        if name in nan:
            expression = "'NaN'::DOUBLE"
        if name == mostly_null:
            expression = f"CASE WHEN i % 10 = 0 THEN {expression} ELSE NULL END"
        if numeric_cat and name == "f_cat":
            expression = "(hash('f_cat' || i::VARCHAR) % 3)::DOUBLE"
        if other_rows:
            expression = f"CASE WHEN i < {rows} THEN {expression} ELSE {"'w'" if name == 'f_cat' else '9.0'} END"
        columns.append(f"{expression} AS {name}")
    key = SPINE_KEY_SQL.format(hospital=f"CASE WHEN i < {rows} THEN i ELSE 900000 + i END", year=year_of)
    projection = f"{key} AS spine_key, {year_of} AS window_year, (hash('label' || i::VARCHAR) % 1000) / 500.0 AS label_value, {', '.join(columns)}"
    duckdb.sql("SELECT range AS i FROM range(?)", params=[rows + other_rows]).project(projection).write_parquet(str(path))


def corrupt(path: Path, mode: str) -> None:
    """Damage a written Parquet file the way a failed copy or a bad disk does."""
    raw = path.read_bytes()
    damaged = {"garbage": b"not a parquet file", "truncated": raw[:-20], "footer": raw[:-40] + b"\xff" * 30 + raw[-10:]}[mode]
    path.write_bytes(damaged)


def write_inputs(folder: Path, fixture: Fixture) -> dict[str, Path]:
    start = fixture.reference_newest_year - 2
    reference, current = folder / "reference.parquet", folder / "current.parquet"
    write_matrix(
        reference,
        fixture.reference_rows,
        f"{start} + i // ({fixture.reference_rows} // 3 + 1)",
        (),
        fixture.null_in_reference,
        fixture.drop_from_reference,
        mostly_null=fixture.mostly_null_in_reference,
        nan=fixture.nan_in_reference,
        number=fixture.numbers[0] if fixture.numbers else "",
        category=fixture.category,
    )
    write_matrix(
        current,
        fixture.current_rows,
        str(fixture.current_year),
        fixture.shifted,
        fixture.null_in_current,
        fixture.drop_from_current,
        fixture.cat_as_number_in_current,
        nan=fixture.nan_in_current,
        other_rows=fixture.other_rows,
        draw=fixture.draw,
        shift_sd=fixture.shift_sd,
        number=fixture.numbers[1] if fixture.numbers else "",
        category=fixture.category,
    )
    for path, mode in ((reference, fixture.corrupt_reference), (current, fixture.corrupt_current)):
        if mode:
            corrupt(path, mode)
    paths = {"reference-matrix": reference, "current-matrix": current}
    for name, hai_type, population, extra in (
        ("reference-manifest", fixture.hai_type, fixture.population, {"newest_window_year": fixture.reference_newest_year}),
        ("current-manifest", fixture.current_hai_type, fixture.current_population, {}),
    ):
        paths[name] = folder / f"{name}.json"
        paths[name].write_text(json.dumps({"hai_type": hai_type, "population": population, **extra}) + "\n")
    paths["features"] = folder / "features.json"
    paths["features"].write_text(json.dumps(list(fixture.features)) + "\n")
    return paths


def run_check(
    folder: Path, fixture: Fixture, *, evidently: bool = False, config: Path | None = None, out: Path | None = None, hash_seed: str = "random"
) -> tuple[int, str, Path]:
    """Write the fixture, start the check on it and return its exit code, text and output folder. ``hash_seed`` is Python's seed for the hash of a text."""
    paths = write_inputs(folder, fixture)
    out = out or folder / "out"
    arguments = [f"--{name}={path}" for name, path in paths.items()] + [f"--run-id={RUN_ID}", f"--out={out}"]
    if config is not None:
        arguments.append(f"--config={config}")
    done = run_command(
        EVIDENTLY_PROGRAM if evidently else PYTHON,
        ["-m", "monitoring.drift_check", *arguments],
        cwd=ROOT,
        env=os.environ | {"PYTHONHASHSEED": hash_seed},
        timeout=TIMEOUT,
    )
    return done.returncode, done.stdout + done.stderr, out


def need_evidently() -> bool:
    if not EVIDENTLY_PYTHON.is_file():
        raise Blocked("needs .tools/evidently (an install the lead must approve)")
    if python_version.environment_version(EVIDENTLY_PYTHON.parent.parent) != python_version.version():
        raise Blocked(f"needs .tools/evidently on the project Python {python_version.version()} (a reinstall the lead must approve)")
    return True


def read_record(out: Path, hai_type: str = "HAI_1") -> dict[str, Any]:
    return parse_record((out / f"drift_{hai_type}.json").read_text())


def schema_problems(record: dict[str, Any]) -> Problems:
    validator = Draft202012Validator(json.loads(RECORD_SCHEMA.read_text()))
    return [f"record breaks its schema: {error.message}" for error in validator.iter_errors(record)][:3]


def skipped(reason: str, fixture: Fixture) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        code, text, out = run_check(folder, fixture)
        if code != 0:
            return [f"exit {code}: {text[:300]}"]
        record = read_record(out)
        problems = schema_problems(record)
        if record["schema_version"] != 3:
            problems.append(f"the record is schema version {record['schema_version']}, the writer's is 3")
        if record["status"] != "skipped" or record["skip_reason"] != reason:
            problems.append(f"expected a skipped record with reason {reason}, got {record['status']} {record['skip_reason']}")
        if record["triggered"]:
            problems.append("a skipped check triggered retraining")
        return problems

    return case


def refused(name: str, fixture: Fixture, detail: str = "") -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        code, text, out = run_check(folder, fixture)
        problems = [] if code == 2 else [f"expected exit 2, got {code}: {text[:300]}"]
        for needle in (name, detail):
            if needle not in text:
                problems.append(f"the message does not name {needle}: {text[:300]}")
        if list(out.glob("drift_*.json")):
            problems.append("a refused check left a record")
        return problems

    return case


def a_manifest_value_that_breaks_its_rule_is_refused(folder: Path) -> Problems:
    """Each field that the check reads from a manifest is taken whole and in its own type. The message names the field and never repeats the value."""
    paths = write_inputs(folder, Fixture(current_year=2021))
    arguments = [f"--{name}={path}" for name, path in paths.items()] + [f"--run-id={RUN_ID}", f"--out={folder / 'out'}"]
    problems = []
    for side, key, value in (
        ("reference-manifest", "newest_window_year", True),
        ("reference-manifest", "newest_window_year", 31415),
        ("reference-manifest", "hai_type", "HAI_1\n"),
        ("current-manifest", "population", "synthetic detail"),
    ):
        held = paths[side].read_text()
        paths[side].write_text(json.dumps(json.loads(held) | {key: value}) + "\n")
        done = run_command(PYTHON, ["-m", "monitoring.drift_check", *arguments], cwd=ROOT, timeout=TIMEOUT)
        paths[side].write_text(held)
        text = done.stdout + done.stderr
        if done.returncode != 2 or "manifest_invalid" not in text or f"{key} must be" not in text:
            problems.append(f"a {side} with {key} {value!r} gave exit {done.returncode}: {text[:300]}")
        if value in (31415, "synthetic detail") and str(value) in text:
            problems.append(f"the refusal of {key} repeats the value: {text[:300]}")
    return problems + (["a refused check left a record"] if list((folder / "out").glob("drift_*.json")) else [])


def stalled_input_hits_the_deadline(folder: Path) -> Problems:
    """A manifest that never delivers (a named pipe, as a hung mount would) must end the check at the configured deadline."""
    config = folder / "drift.json"
    document = json.loads((ROOT / "config/monitoring/drift.json").read_text())
    document["deadline_seconds"] = 1
    config.write_text(json.dumps(document) + "\n")
    fixture = Fixture()
    paths = write_inputs(folder, fixture)
    paths["reference-manifest"].unlink()
    os.mkfifo(paths["reference-manifest"])
    arguments = [f"--{name}={path}" for name, path in paths.items()] + [f"--run-id={RUN_ID}", f"--out={folder / 'out'}", f"--config={config}"]
    done = run_command(PYTHON, ["-m", "monitoring.drift_check", *arguments], cwd=ROOT, timeout=60)
    text = done.stdout + done.stderr
    problems = [] if done.returncode == 2 else [f"expected exit 2, got {done.returncode}: {text[:300]}"]
    if "deadline" not in text or "1 seconds" not in text:
        problems.append(f"the message does not name the deadline: {text[:300]}")
    if list((folder / "out").glob("drift_*.json")):
        problems.append("a check that hit its deadline left a record")
    return problems


def evidently_missing(folder: Path) -> Problems:
    code, text, out = run_check(folder, Fixture(shifted=FEATURES))
    problems = [] if code == 3 else [f"expected exit 3, got {code}: {text[:300]}"]
    if "dependency_missing" not in text or "evidently" not in text.lower():
        problems.append(f"the message does not name the missing dependency: {text[:300]}")
    if list(out.glob("drift_*.json")):
        problems.append("a check without Evidently left a record")
    return problems


def checked(fixture: Fixture, expect_triggered: bool, expect_drifted: int | None = None, excluded: tuple[str, ...] = ()) -> Callable[[Path], Problems]:
    """Run the check on the fixture: the record must be checked, cover the compared features (the list minus ``excluded``) and name the excluded ones."""

    def case(folder: Path) -> Problems:
        code, text, out = run_check(folder, fixture, evidently=need_evidently())
        if code != 0:
            return [f"exit {code}: {text[:400]}"]
        record = read_record(out)
        problems = schema_problems(record)
        if record["schema_version"] != 3:
            problems.append(f"the record is schema version {record['schema_version']}, the writer's is 3")
        if record["status"] != "checked":
            problems.append(f"status {record['status']}")
        if record["triggered"] is not expect_triggered:
            problems.append(f"triggered is {record['triggered']}, expected {expect_triggered}, share {record['drift_share']}")
        if expect_drifted is not None and record["drifted_count"] != expect_drifted:
            problems.append(f"{record['drifted_count']} features drifted, expected {expect_drifted}")
        compared = [name for name in fixture.features if name not in excluded]
        names = {item["name"] for item in record["features"]}
        if names != set(compared):
            problems.append(f"the record covers {sorted(names)}, not the compared features {sorted(compared)}")
        if record["feature_count"] != len(compared):
            problems.append(f"feature_count is {record['feature_count']}, expected the {len(compared)} compared features")
        expected_excluded = [{"name": name, "reason": "all_missing_in_reference"} for name in fixture.features if name in excluded]
        if record["excluded_features"] != expected_excluded:
            problems.append(f"excluded_features is {record['excluded_features']}, expected {expected_excluded}")
        if record["drift_share"] is not None and record["drifted_count"] != round(record["drift_share"] * record["feature_count"]):
            problems.append(f"the drift share {record['drift_share']} is not drifted_count over feature_count")
        for item in record["features"]:
            if item["drifted"] is not (item["score"] < item["threshold"] and item["size"] >= item["size_threshold"]):
                problems.append(f"the numbers of {item['name']} do not give its drift flag: {item}")
        return problems

    return case


def tests_are_the_decided_ones(folder: Path) -> Problems:
    """Evidently's own choice depends on the row count, so the configured test and the configured measure of the size must be named explicitly."""
    code, text, out = run_check(folder, Fixture(shifted=FEATURES), evidently=need_evidently())
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    problems = []
    for item in read_record(out)["features"]:
        numerical = item["column_type"] == "numerical"
        expected = ("K-S p_value", 0.05, "Wasserstein distance (normed)", 0.1) if numerical else ("chi-square p_value", 0.05, "Jensen-Shannon distance", 0.1)
        used = (item["test"], item["threshold"], item["size_measure"], item["size_threshold"])
        if used != expected:
            problems.append(f"{item['name']} used {used}, expected {expected}")
    return problems


def one_result_alone_is_no_drift(fixture: Fixture, alone: str, at_least: int) -> Callable[[Path], Problems]:
    """At least ``at_least`` features reach their limit in the ``alone`` result (``test`` or ``size``) and none in both: nothing drifted. With that result
    alone, this fixture would train."""

    def case(folder: Path) -> Problems:
        problems = checked(fixture, False, 0)(folder)
        features = read_record(folder / "out")["features"] if not problems else []
        reached = {
            "test": sum(item["score"] < item["threshold"] for item in features),
            "size": sum(item["size"] >= item["size_threshold"] for item in features),
        }
        return problems or ([] if reached[alone] >= at_least else [f"the fixture does not separate the results: {reached}, expected {at_least} of {alone}"])

    return case


def drifts_with_the_size(fixture: Fixture, triggered: bool, size: float, measure: str = "Wasserstein distance (normed)") -> Callable[[Path], Problems]:
    """Every numeric feature gets the same values, so all of them drift or none does, and each one's recorded size is ``size`` of ``measure``."""

    def case(folder: Path) -> Problems:
        problems = checked(fixture, triggered, len(NUMERIC) if triggered else 0)(folder)
        sizes = {(item["size"], item["size_measure"]) for item in read_record(folder / "out")["features"]} if not problems else set()
        return problems + [
            f"the recorded size is {found} {named}, expected {size} {measure}" for found, named in sizes if abs(found - size) > 1e-9 or named != measure
        ]

    return case


def a_category_on_its_own_is_no_drift(folder: Path) -> Problems:
    """One category in every row of both sides gives the chi-square test nothing to compare. The record holds the score 1 (no difference) and stays JSON."""
    problems = checked(Fixture(category="'x'", features=("f_cat", *NUMERIC)), False, 0)(folder)
    if problems:
        return problems
    found = [(item["score"], item["size"]) for item in read_record(folder / "out")["features"] if item["name"] == "f_cat"]
    return [] if found == [(1.0, 0.0)] else [f"the score and the size are {found}, expected 1 and 0"]


def compares_the_reference_hospitals(fixture: Fixture, expect_triggered: bool) -> Callable[[Path], Problems]:
    """The current window also holds hospitals that the model was not trained on, with far values. The record compares the others and counts those left out."""

    def case(folder: Path) -> Problems:
        problems = checked(fixture, expect_triggered, len(fixture.features) if expect_triggered else 0)(folder)
        if problems:
            return problems
        current = read_record(folder / "out")["current"]
        held = (current["rows"], current["hospitals_left_out"])
        return [] if held == (fixture.current_rows, fixture.other_rows) else [f"the record compared and left out {held}"]

    return case


def other_hospitals_do_not_reach_the_minimum(current_rows: int) -> Callable[[Path], Problems]:
    """The minimum of 100 rows counts the hospitals the model was trained on. A new window without any of them is still a new window."""

    def case(folder: Path) -> Problems:
        problems = skipped("too_few_current_rows", Fixture(current_rows=current_rows, other_rows=500))(folder)
        if problems:
            return problems
        current = read_record(folder / "out")["current"]
        held = (current["rows"], current["hospitals_left_out"], current["window_years"])
        return [] if held == (current_rows, 500, [2022]) else [f"the record holds {held}"]

    return case


def rerun_is_identical(folder: Path) -> Problems:
    return rerun_with(folder, Fixture(shifted=NUMERIC[:2]))


def rerun_with_an_excluded_feature_is_identical(folder: Path) -> Problems:
    problems = rerun_with(folder, Fixture(shifted=NUMERIC[:2], null_in_reference=("f_num_d",)))
    return problems or ([] if read_record(folder / "out")["excluded_features"] else ["the rerun fixture excluded no feature"])


def rerun_with(folder: Path, fixture: Fixture) -> Problems:
    """The order of a set of texts follows Python's hash seed. Added up in that order, the categories of f_cat give other last digits of its size with seed 1
    than with seed 2 (and, when Evidently gets the texts themselves, than with seed 3)."""
    evidently = need_evidently()
    code, text, out = run_check(folder, fixture, evidently=evidently, hash_seed="1")
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    first = (out / "drift_HAI_1.json").read_bytes()
    problems = []
    for seed in ("2", "3"):
        code, text, _ = run_check(folder, fixture, evidently=evidently, out=out, hash_seed=seed)
        problems += [] if code == 0 else [f"the rerun with seed {seed} exited {code}: {text[:300]}"]
        if (out / "drift_HAI_1.json").read_bytes() != first:
            problems.append(f"a rerun on the same inputs with seed {seed} changed the record")
    if sorted(path.name for path in out.iterdir()) != ["drift_HAI_1.json"]:
        problems.append(f"the output folder holds more than the record: {sorted(path.name for path in out.iterdir())}")
    return problems


def excluded_feature_is_not_a_type_check(folder: Path) -> Problems:
    """A feature with no reference value is excluded before its type is judged: an all-missing text column against a numeric one is no type mismatch."""
    code, text, out = run_check(folder, Fixture(null_in_reference=("f_cat",), cat_as_number_in_current=True), evidently=need_evidently())
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    record = read_record(out)
    return [] if [item["name"] for item in record["excluded_features"]] == ["f_cat"] else [f"excluded_features is {record['excluded_features']}"]


def a_feature_the_list_leaves_out_does_not_appear(folder: Path) -> Problems:
    """A column that is all missing but not on the feature list (training dropped it) is neither compared nor excluded: the record does not name it at all."""
    code, text, out = run_check(
        folder, Fixture(null_in_reference=("f_num_d",), null_in_current=("f_num_d",), features=FEATURES[:3]), evidently=need_evidently()
    )
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    record = read_record(out)
    problems = schema_problems(record)
    if "f_num_d" in json.dumps(record):
        problems.append("the record names a feature that the list does not hold")
    if record["excluded_features"] != [] or record["feature_count"] != 3:
        problems.append(f"expected no exclusion and 3 compared features, got {record['excluded_features']} and {record['feature_count']}")
    return problems


def skipped_record_excludes_nothing(folder: Path) -> Problems:
    code, text, out = run_check(folder, Fixture(current_rows=10, null_in_reference=("f_num_a",)))
    if code != 0:
        return [f"exit {code}: {text[:300]}"]
    record = read_record(out)
    return schema_problems(record) + ([] if record["excluded_features"] == [] else [f"a skipped record names excluded features {record['excluded_features']}"])


def record_names_its_inputs(folder: Path) -> Problems:
    fixture = Fixture(shifted=("f_num_a",))
    code, text, out = run_check(folder, fixture, evidently=need_evidently())
    if code != 0:
        return [f"exit {code}: {text[:300]}"]
    record = read_record(out)
    paths = write_inputs(folder, fixture)
    problems = []
    if record["reference"]["matrix_sha256"] != hashlib.sha256(paths["reference-matrix"].read_bytes()).hexdigest():
        problems.append("the reference hash is not the hash of the reference matrix")
    if record["current"]["matrix_sha256"] != hashlib.sha256(paths["current-matrix"].read_bytes()).hexdigest():
        problems.append("the current hash is not the hash of the current matrix")
    if record["current"]["window_years"] != [2022] or record["current"]["rows"] != 1200:
        problems.append("the current window is not 2022 with 1200 rows")
    return problems


def readers_name_a_refused_type(folder: Path) -> Problems:
    """A refused type pushes its status and no comparison value. What reads the comparison values says so, or an absent line reads as "no drift". The alert rule
    raises nothing on a missing value."""
    panels = {expression: panel for panel in json.loads(DASHBOARD.read_text())["panels"] for expression in [str(panel.get("targets"))]}
    problems = []
    for metric in ("hai_drift_share", "hai_drift_features_drifted", "hai_drift_triggered", "hai_drift_current_rows"):
        text = " ".join(str(panel.get("description")) for expression, panel in panels.items() if metric in expression)
        if "refused" not in text or "not that there is no drift" not in text:
            problems.append(f"the panel of {metric} does not say what a refused type shows: {text!r}")
    status = " ".join(str(panel.get("description")) for expression, panel in panels.items() if "hai_drift_status" in expression).lower()
    states = json.loads(RECORD_SCHEMA.read_text())["properties"]["status"]["enum"]
    problems += [f"the status panel does not name {word!r}" for word in (*states, "error", "feature schema", "group") if word not in status]
    rule = importlib.import_module("yaml").safe_load(ALERT_RULES.read_text())["groups"][0]["rules"][0]
    if "hai_drift_triggered" not in str(rule["data"]) or rule["noDataState"] != "OK":
        problems.append(f"the drift rule raises {rule['noDataState']!r} when no type reports a trigger")
    if "refused" not in rule["annotations"]["recovered"]:
        problems.append(f"the recovery text does not name a refused type: {rule['annotations']['recovered']!r}")
    return problems


def two_values(high: float, shift: float) -> Fixture:
    """A reference of half 0 and half ``high`` (its standard deviation is half of ``high``), and a current side that is ``shift`` higher."""
    return Fixture(numbers=(f"(i % 2) * {high:.9f}::DOUBLE", f"(i % 2) * {high:.9f}::DOUBLE + {shift:.9f}::DOUBLE"), features=NUMERIC)


def infinite(number: str) -> str:
    """The SQL ``number`` with an infinity in every fourth row and no missing value."""
    return f"CASE WHEN i % 4 = 0 THEN 'Infinity'::DOUBLE ELSE {number} END"


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    return [
        ("skips_when_no_window_is_newer", skipped("no_new_window", Fixture(current_year=2021, shifted=FEATURES))),
        ("skips_when_current_rows_are_too_few", skipped("too_few_current_rows", Fixture(current_rows=10, shifted=FEATURES))),
        ("skips_just_below_the_minimum_of_100_rows", skipped("too_few_current_rows", Fixture(current_rows=99, shifted=FEATURES))),
        ("skips_when_other_hospitals_fill_the_window", other_hospitals_do_not_reach_the_minimum(99)),
        ("skips_when_no_current_hospital_is_in_the_reference", other_hospitals_do_not_reach_the_minimum(0)),
        (
            "skips_the_sensitivity_population",
            skipped("population_not_monitored", Fixture(population="sensitivity", current_population="sensitivity", shifted=FEATURES)),
        ),
        ("refuses_mixed_populations", refused("population_mismatch", Fixture(population="primary", current_population="sensitivity"))),
        ("refuses_mixed_hai_types", refused("hai_type_mismatch", Fixture(hai_type="HAI_1", current_hai_type="HAI_2"))),
        ("refuses_a_feature_missing_from_current", refused("feature_missing", Fixture(drop_from_current="f_num_b"), "f_num_b")),
        ("refuses_a_feature_missing_from_reference", refused("feature_missing", Fixture(drop_from_reference="f_cat"), "f_cat")),
        ("refuses_a_feature_of_another_type", refused("feature_type_differs", Fixture(cat_as_number_in_current=True), "f_cat")),
        ("refuses_a_feature_missing_only_in_current", refused("feature_all_missing", Fixture(null_in_current=("f_num_a",)), "f_num_a")),
        ("refuses_when_every_feature_is_missing_in_reference", refused("no_comparable_feature", Fixture(null_in_reference=FEATURES))),
        (
            "refuses_a_kept_feature_that_loses_its_values_in_current",
            refused("feature_all_missing", Fixture(null_in_current=("f_num_b",), null_in_reference=("f_num_a",)), "f_num_b"),
        ),
        ("refuses_a_feature_that_is_nan_in_every_current_row", refused("feature_all_missing", Fixture(nan_in_current=("f_num_a",)), "f_num_a")),
        (
            "refuses_when_every_feature_is_nan_in_reference",
            refused("no_comparable_feature", Fixture(nan_in_reference=NUMERIC, features=NUMERIC)),
        ),
        ("refuses_an_empty_feature_list", refused("features_empty", Fixture(features=()))),
        ("refuses_a_garbage_reference_matrix", refused("matrix_unreadable", Fixture(corrupt_reference="garbage"), "reference")),
        ("refuses_a_truncated_reference_matrix", refused("matrix_unreadable", Fixture(corrupt_reference="truncated"), "reference")),
        ("refuses_a_garbage_current_matrix", refused("matrix_unreadable", Fixture(corrupt_current="garbage"), "current")),
        ("refuses_a_current_matrix_with_a_damaged_footer", refused("matrix_unreadable", Fixture(corrupt_current="footer"), "current")),
        ("refuses_a_manifest_value_that_breaks_its_rule", a_manifest_value_that_breaks_its_rule_is_refused),
        ("ends_at_the_deadline_on_a_stalled_input", stalled_input_hits_the_deadline),
        ("names_the_missing_dependency", evidently_missing),
        ("triggers_when_every_feature_drifts", checked(Fixture(shifted=FEATURES), True, len(FEATURES))),
        ("stays_quiet_without_drift", checked(Fixture(), False, 0)),
        ("triggers_at_exactly_half", checked(Fixture(shifted=NUMERIC[:2], features=NUMERIC), True, 2)),
        ("checks_at_exactly_the_minimum_of_100_rows", checked(Fixture(current_rows=100, shifted=FEATURES), True, len(FEATURES))),
        (
            "stays_quiet_without_a_change_at_100_rows",
            one_result_alone_is_no_drift(Fixture(reference_rows=15000, current_rows=100, draw="s1", features=NUMERIC), "size", 2),
        ),
        (
            "stays_quiet_on_a_very_small_change_at_3000_rows",
            one_result_alone_is_no_drift(Fixture(reference_rows=15000, current_rows=3000, draw="s3", shift_sd=0.05, features=NUMERIC), "test", 2),
        ),
        (
            "triggers_on_a_clear_change_at_3000_rows",
            checked(Fixture(reference_rows=15000, current_rows=3000, draw="s0", shift_sd=0.3, features=NUMERIC), True, len(NUMERIC)),
        ),
        ("triggers_on_a_clear_change_of_a_very_small_number", drifts_with_the_size(two_values(0.00002, 0.00005), True, 5.0)),
        ("stays_quiet_on_a_small_change_of_two_values", drifts_with_the_size(two_values(2.0, 0.05), False, 0.05)),
        ("stays_quiet_just_below_the_size", drifts_with_the_size(two_values(2.0, 0.0999996), False, 0.0999996)),
        ("triggers_just_above_the_size", drifts_with_the_size(two_values(2.0, 0.1000004), True, 0.1000004)),
        ("stays_quiet_when_one_value_stays", drifts_with_the_size(Fixture(numbers=("3.0", "3.0"), features=NUMERIC), False, 0.0, CHANGED_ROWS)),
        ("triggers_when_one_value_becomes_another", drifts_with_the_size(Fixture(numbers=("3.0", "3.5"), features=NUMERIC), True, 1.0, CHANGED_ROWS)),
        (
            "triggers_when_a_quarter_leaves_the_one_value",
            drifts_with_the_size(Fixture(numbers=("3.0", "CASE WHEN i % 4 = 0 THEN 4.0 ELSE 3.0 END"), features=NUMERIC), True, 0.25, CHANGED_ROWS),
        ),
        (
            "an_infinity_beside_the_one_value_is_no_value",
            drifts_with_the_size(Fixture(numbers=("3.0", infinite("3.0")), features=NUMERIC), False, 0.0, CHANGED_ROWS),
        ),
        (
            "an_infinity_of_the_reference_is_no_value",
            drifts_with_the_size(Fixture(numbers=(infinite("i % 4"), "i % 3 + 1.3"), features=NUMERIC), True, 0.3 / (2 / 3) ** 0.5),
        ),
        ("a_category_on_its_own_is_no_drift", a_category_on_its_own_is_no_drift),
        ("stays_quiet_when_only_other_hospitals_differ", compares_the_reference_hospitals(Fixture(other_rows=800), False)),
        ("triggers_when_the_reference_hospitals_change", compares_the_reference_hospitals(Fixture(other_rows=800, shifted=FEATURES), True)),
        ("stays_quiet_below_half", checked(Fixture(shifted=NUMERIC[:1], features=NUMERIC), False, 1)),
        (
            "excludes_a_feature_missing_in_every_reference_row",
            checked(Fixture(null_in_reference=("f_num_a",)), False, 0, excluded=("f_num_a",)),
        ),
        (
            "excludes_a_feature_that_is_nan_in_every_reference_row",
            checked(Fixture(nan_in_reference=("f_num_a",)), False, 0, excluded=("f_num_a",)),
        ),
        (
            "excludes_a_feature_missing_in_the_whole_baseline",
            checked(Fixture(null_in_reference=("f_num_a",), null_in_current=("f_num_a",)), False, 0, excluded=("f_num_a",)),
        ),
        (
            "excludes_several_features_in_list_order",
            checked(Fixture(null_in_reference=("f_num_c", "f_num_a")), False, 0, excluded=("f_num_a", "f_num_c")),
        ),
        (
            "judges_the_share_on_the_compared_features",
            checked(Fixture(shifted=("f_num_a",), features=NUMERIC[:3], null_in_reference=("f_num_c",)), True, 1, excluded=("f_num_c",)),
        ),
        ("compares_a_mostly_missing_feature", checked(Fixture(mostly_null_in_reference="f_num_a"), False, None)),
        ("excluded_feature_is_not_a_type_check", excluded_feature_is_not_a_type_check),
        ("a_feature_the_list_leaves_out_does_not_appear", a_feature_the_list_leaves_out_does_not_appear),
        ("skipped_record_excludes_nothing", skipped_record_excludes_nothing),
        ("uses_the_decided_tests_and_measures", tests_are_the_decided_ones),
        ("rerun_changes_nothing", rerun_is_identical),
        ("rerun_with_an_excluded_feature_changes_nothing", rerun_with_an_excluded_feature_is_identical),
        ("record_names_its_inputs", record_names_its_inputs),
        ("readers_name_a_refused_type", readers_name_a_refused_type),
    ]
