"""E2E cases for the drift gate of one model: which types train, which skip and why, from the baseline and the drift records."""

from __future__ import annotations

import json
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from monitoring import aws_cases, drift_gate, reader_cases
from monitoring.drift_check import CheckError
from orchestration import training_contract

Problems = list[str]
SHA_A, SHA_B = "a" * 64, "b" * 64


def record(triggered: bool, skip_reason: str | None = None, excluded: tuple[str, ...] = (), status: str = "checked") -> dict[str, Any]:
    return {
        "kind": "drift_record",
        "status": status,
        "triggered": triggered,
        "skip_reason": skip_reason,
        "excluded_features": [{"name": name, "reason": "all_missing_in_reference"} for name in excluded],
    }


def refused(call: Callable[[], Any], text: str) -> Problems:
    try:
        call()
    except (drift_gate.GateRefused, CheckError) as error:
        return [] if text in str(error) else [f"the refusal does not name {text}: {error}"]
    return [f"no refusal naming {text}"]


def baseline_record(monitored: dict[str, str | None], unmonitored: dict[str, tuple[str, str | None]] | None = None) -> dict[str, Any]:
    """What the baseline phase records: each monitored type, and each unmonitored type with its reason, both with the model of the type's Production version
    (None: the phase read none)."""
    others = unmonitored or {}
    named = {**monitored, **{hai_type: production for hai_type, (_, production) in others.items()}}
    return {
        "monitored": list(monitored),
        "unmonitored": {hai_type: reason for hai_type, (reason, _) in others.items()},
        "production": {hai_type: production for hai_type, production in named.items() if production is not None},
    }


def drifted_model_trains(folder: Path) -> Problems:
    decision = drift_gate.decide("m2", baseline_record({"HAI_1": "m2", "HAI_2": "m2"}), {"HAI_1": record(True), "HAI_2": record(False)})
    expected = {"HAI_1": {"train": True, "reason": "drifted"}, "HAI_2": {"train": False, "reason": "not_drifted"}}
    return [] if decision["decisions"] == expected and decision["train_types"] == ["HAI_1"] and decision["train"] else [f"decision {decision}"]


def quiet_model_skips_with_its_reasons(folder: Path) -> Problems:
    records = {"HAI_1": record(False), "HAI_2": record(False, "no_new_window")}
    decision = drift_gate.decide("m4", baseline_record({"HAI_1": "m4", "HAI_2": "m4"}), records)
    expected = {"HAI_1": "not_drifted", "HAI_2": "no_new_window"}
    return [] if not decision["train"] and decision["train_types"] == [] and decision["skip_reasons"] == expected else [f"decision {decision}"]


def excluded_features_do_not_change_the_decision(folder: Path) -> Problems:
    """The gate reads ``triggered`` and the skip reason; a record that names excluded features gives the decision of the same record without them."""
    problems = []
    for triggered, skip_reason in ((True, None), (False, None), (False, "no_new_window")):
        plain = drift_gate.decide("m2", baseline_record({"HAI_1": "m2"}), {"HAI_1": record(triggered, skip_reason)})
        named = drift_gate.decide("m2", baseline_record({"HAI_1": "m2"}), {"HAI_1": record(triggered, skip_reason, ("c142__value__number",))})
        if plain != named:
            problems.append(f"an excluded feature changed the decision for triggered={triggered} {skip_reason}: {plain} against {named}")
    return problems


def types_that_need_no_check_train(folder: Path) -> Problems:
    """A type with no Production model, and a type whose Production model is this model on another feature schema or without features, train unchecked."""
    problems = []
    for reason, production in (("no_production_model", None), ("feature_schema_changed", "m1"), ("no_features", "m1")):
        decision = drift_gate.decide("m1", baseline_record({}, {"HAI_3": (reason, production)}), {})
        if decision["decisions"] != {"HAI_3": {"train": True, "reason": reason}} or decision["train_types"] != ["HAI_3"]:
            problems.append(f"{reason} did not train: {decision}")
    return problems


def a_type_of_another_models_production_does_not_train(folder: Path) -> Problems:
    """m1's own set says nothing about a type whose Production model is m2: the gate of m1 trains it not and names the reason, and says so in schema 2."""
    decision = drift_gate.decide("m1", baseline_record({}, {"HAI_3": ("production_model_of_another_model", "m2")}), {})
    expected = {"HAI_3": {"train": False, "reason": "production_model_of_another_model"}}
    problems = [] if decision["decisions"] == expected and decision["train_types"] == [] and not decision["train"] else [f"the gate decided {decision}"]
    return problems + ([] if decision["schema"] == 2 else [f"the gate has the schema {decision['schema']}"])


def unknown_reason_or_model_is_refused(folder: Path) -> Problems:
    return (
        refused(lambda: drift_gate.decide("m2", baseline_record({}, {"HAI_1": ("artifact_missing", None)}), {}), "does not allow a decision")
        + refused(lambda: drift_gate.decide("m7", baseline_record({}), {}), "m7")
        + refused(lambda: drift_gate.decide("m2", baseline_record({"HAI_1": "m2"}), {}), "no drift record")
    )


def a_baseline_without_its_production_models_is_refused(folder: Path) -> Problems:
    """A record that was written before the phase recorded the Production models, or whose list is no list, supports no decision."""
    held = baseline_record({"HAI_1": "m2"})
    records = {"HAI_1": record(False)}
    problems = []
    for damaged in ({name: value for name, value in held.items() if name != "production"}, {**held, "production": ["HAI_1"]}, {**held, "production": None}):
        problems += refused(partial(drift_gate.decide, "m2", damaged, records), "before drift decided training")
    return problems


def a_production_model_that_contradicts_its_type_is_refused(folder: Path) -> Problems:
    """The Production model of each type must fit what the phase says of the type, or the judge of the type is unknown. A refused type may have none: its
    baseline can be refused before its manifest names the model."""
    another = "production_model_of_another_model"
    problems = []
    for what, baseline, records in (
        ("a checked type with none", baseline_record({"HAI_1": None}), {"HAI_1": record(False)}),
        ("a checked type of another model", baseline_record({"HAI_1": "m4"}), {"HAI_1": record(False)}),
        ("a refused type of another model", baseline_record({"HAI_1": "m4"}), {"HAI_1": record(False, "artifact_missing", status="refused")}),
        ("another model that is this one", baseline_record({}, {"HAI_1": (another, "m2")}), {}),
        ("another model that is none", baseline_record({}, {"HAI_1": (another, None)}), {}),
        ("another model that is unknown", baseline_record({}, {"HAI_1": (another, "m9")}), {}),
        ("no Production model that is one", baseline_record({}, {"HAI_1": ("no_production_model", "m2")}), {}),
        ("a changed schema of another model", baseline_record({}, {"HAI_1": ("feature_schema_changed", "m4")}), {}),
        ("a changed schema of none", baseline_record({}, {"HAI_1": ("feature_schema_changed", None)}), {}),
        ("no features of another model", baseline_record({}, {"HAI_1": ("no_features", "m4")}), {}),
    ):
        problems += [f"{what}: {problem}" for problem in refused(partial(drift_gate.decide, "m2", baseline, records), "Production model of HAI_1")]
    extra = baseline_record({"HAI_1": "m2"})
    extra["production"]["HAI_2"] = "m2"
    problems += refused(lambda: drift_gate.decide("m2", extra, {"HAI_1": record(False)}), "HAI_2")
    for production in (None, "m2"):
        decision = drift_gate.decide("m2", baseline_record({"HAI_1": production}), {"HAI_1": record(False, "artifact_missing", status="refused")})
        if decision["decisions"] != {"HAI_1": {"train": False, "reason": "artifact_missing"}}:
            problems.append(f"a refused type with the Production model {production} gave {decision}")
    return problems


def marker_of(model: str, types: dict[str, tuple[str | None, str]]) -> dict[str, Any]:
    """The part of ``model``'s marker that the type list reads. ``types`` gives each type its Production model and what the judge's own check says."""
    monitored: dict[str, str | None] = {}
    unmonitored: dict[str, tuple[str, str | None]] = {}
    records = {}
    for hai_type, (production, word) in types.items():
        if production is None and word == "no_production_model":
            unmonitored[hai_type] = (word, None)
        elif production is not None and production != model:
            unmonitored[hai_type] = ("production_model_of_another_model", production)
        elif word in ("feature_schema_changed", "no_features"):
            unmonitored[hai_type] = (word, production)
        else:
            monitored[hai_type] = production
            records[hai_type] = record(
                word == "drifted", None if word in ("drifted", "not_drifted") else word, status="refused" if production is None else "checked"
            )
    baseline = baseline_record(monitored, unmonitored)
    return {"production": baseline["production"], "gate": drift_gate.decide(model, baseline, records)}


# One base: the Production model of each type and what that model's own check says of it.
JUDGED: dict[str, tuple[str | None, str]] = {
    "HAI_1": ("m2", "drifted"),
    "HAI_2": ("m2", "no_new_window"),
    "HAI_3": (None, "no_production_model"),
    "HAI_4": ("m4", "feature_schema_changed"),
    "HAI_5": ("m4", "not_drifted"),
    "HAI_6": ("m4", "no_features"),
}


def one_type_list_for_all_six_models(folder: Path) -> Problems:
    """Each type is judged by the gate of its Production model, so every model that decides gets the same list: a type trains with no Production model, a
    drifted one, another feature schema or no features, and each verdict names its judge and its reason."""
    markers = {model: marker_of(model, JUDGED) for model in training_contract.MODELS}
    trained = ("drifted", "no_production_model", "feature_schema_changed", "no_features")
    expected = {hai_type: (word in trained, word, production) for hai_type, (production, word) in JUDGED.items()}
    problems = []
    for model in training_contract.MODELS:
        needed = {name: markers[name] for name in {model, "m2", "m4"}}
        found = training_contract.type_verdicts(model, needed)
        if found != expected or list(found) != list(training_contract.HAI_TYPES):
            problems.append(f"{model} judges {found}, not {expected}")
    return problems


def a_refused_type_without_a_known_judge_trains_nowhere(folder: Path) -> Problems:
    """Every baseline of HAI_2 was refused before its manifest named the Production model: each model reads its own record, which trains nothing."""
    types = {**JUDGED, "HAI_2": (None, "artifact_missing")}
    markers = {model: marker_of(model, types) for model in ("m1", "m2", "m4")}
    found = training_contract.type_verdicts("m1", markers)["HAI_2"]
    return [] if found == (False, "artifact_missing", "m1") else [f"the refused type is judged as {found}"]


def a_type_list_with_a_gap_is_refused(folder: Path) -> Problems:
    """No absent, foreign or contradictory record reads as no drift: a type that a gate leaves out, a judge whose marker was not read and a judge whose
    marker says that the type is not its own are refused, naming the type."""
    markers = {model: marker_of(model, JUDGED) for model in ("m1", "m2", "m4")}
    five = {hai_type: found for hai_type, found in JUDGED.items() if hai_type != "HAI_5"}
    moved = {**JUDGED, "HAI_1": ("m4", "drifted")}
    judge = training_contract.type_verdicts
    return (
        refused(lambda: judge("m4", {**markers, "m4": marker_of("m4", five)}), "HAI_5")
        + refused(lambda: judge("m1", {**markers, "m1": marker_of("m1", five)}), "HAI_5")
        + refused(lambda: judge("m1", {**markers, "m4": marker_of("m4", five)}), "HAI_5")
        + refused(lambda: judge("m1", {"m1": markers["m1"], "m2": markers["m2"]}), "m4")
        + refused(lambda: judge("m1", {**markers, "m2": marker_of("m2", moved)}), "HAI_1")
    )


def baseline_names_a_production_model_of_another_model(folder: Path) -> Problems:
    baseline = reader_cases.Baseline(folder, manifest=reader_cases.manifest_document(model="m2", feature_list_sha256=SHA_A))
    return refused(lambda: fetch_for(baseline, model="m4"), "production_model_of_another_model")


def baseline_names_a_changed_feature_schema(folder: Path) -> Problems:
    baseline = reader_cases.Baseline(folder, manifest=reader_cases.manifest_document(model="m2", feature_list_sha256=SHA_A))
    return refused(lambda: fetch_for(baseline, model="m2", feature_list_sha=SHA_B), "feature_schema_changed")


def fetch_for(baseline: reader_cases.Baseline, **gate: Any) -> Any:
    from monitoring import baseline as module

    return module.fetch(baseline.store, "HAI_1", baseline.out, project=baseline.work.project, **gate)


def baseline_of_the_same_model_and_schema_is_fetched(folder: Path) -> Problems:
    baseline = reader_cases.Baseline(folder, manifest=reader_cases.manifest_document(model="m2", feature_list_sha256=SHA_A))
    fetched = fetch_for(baseline, model="m2", feature_list_sha=SHA_A)
    return [] if fetched.hai_type == "HAI_1" and (baseline.out / "reference.parquet").is_file() else ["the matching baseline was not fetched"]


def published_marker_carries_the_decision(folder: Path) -> Problems:
    s3 = aws_cases.MemoryS3()
    work, _ = aws_cases.publish_records(folder, s3, gate_model="m2")
    marker = json.loads(s3.objects[("bucket-for-tests", f"drift/{aws_cases.RUN}/_complete.json")])
    gate = marker.get("gate", {})
    problems = [] if marker.get("model") == "m2" and gate.get("model") == "m2" else [f"the marker is {marker}"]
    if gate.get("decisions") != {"HAI_1": {"train": False, "reason": "no_new_window"}} or gate.get("train") is not False:
        problems.append(f"the gate decision is {gate}")
    return problems + ([] if marker.get("production") == {"HAI_1": "m2"} else [f"the marker names the Production models {marker.get('production')}"])


def the_job_records_the_production_model_of_each_type(folder: Path) -> Problems:
    """The baseline phase of each model's own job, on one registry, records the model of the Production run it read for each type: its own type that is
    checked, one of another feature schema and one whose matrix is damaged, and a type of another model. A type with no Production model, and one whose run
    holds no manifest or the manifest of another type, name none. The marker carries the same names, and the gate of the job trains nothing for a type of
    another model."""
    baseline = reader_cases.Baseline(folder, manifest=reader_cases.manifest_document(model="m2", newest_window_year=2024))
    held = {"HAI_2": {"model": "m4"}, "HAI_3": {"model": "m2", "feature_list_sha256": SHA_B}, "HAI_4": {"model": "m2"}}
    for index, (hai_type, changes) in enumerate(held.items(), start=2):
        scratch = folder / f"run{index}"
        scratch.mkdir()
        (scratch / f"manifest_{hai_type}.json").write_text(json.dumps({**baseline.manifest, "hai_type": hai_type, **changes}) + "\n")
        (scratch / "feature_list.json").write_text(json.dumps(reader_cases.feature_document(baseline.columns)) + "\n")
        baseline.work.store.log_artifact(f"run{index}", str(scratch / f"manifest_{hai_type}.json"), "extract")
        baseline.work.store.log_artifact(f"run{index}", str(scratch / "feature_list.json"), "bundle")
        baseline.store.aliases[(f"hai_model_{hai_type}", "production")] = SimpleNamespace(run_id=f"run{index}", version="1")
    baseline.work.store.log_artifact("run5", str(folder / "run2" / "feature_list.json"), "bundle")
    baseline.store.aliases[("hai_model_HAI_5", "production")] = SimpleNamespace(run_id="run5", version="1")
    named = {"HAI_1": "m2", "HAI_2": "m4", "HAI_3": "m2", "HAI_4": "m2"}
    other = "production_model_of_another_model"
    problems = []
    for model, unmonitored in (
        ("m2", {"HAI_2": other, "HAI_3": "feature_schema_changed", "HAI_6": "no_production_model"}),
        ("m1", {"HAI_1": other, "HAI_2": other, "HAI_3": other, "HAI_4": other, "HAI_6": "no_production_model"}),
    ):
        done = aws_cases.aws_run().baseline_phase(
            baseline.store, folder / model, aws_cases.RUN, project=baseline.work.project, model=model, feature_list_sha=SHA_A
        )
        if done["unmonitored"] != unmonitored or done.get("production") != named or "HAI_5" not in done["refused"]:
            problems.append(f"the baseline phase of {model} recorded {done}")
        (folder / "manifest_HAI_5.json").write_text(json.dumps({**baseline.manifest, "hai_type": "HAI_4"}) + "\n")  # for the next job
        baseline.work.store.log_artifact("run5", str(folder / "manifest_HAI_5.json"), "extract")
    return problems + the_marker_of_another_models_types(folder / "publish")


def the_marker_of_another_models_types(folder: Path) -> Problems:
    """The publish phase of m1 on a base whose HAI_1 has the Production model m2 and whose other types have none."""
    other = {"HAI_1": "production_model_of_another_model"}
    absent = {hai_type: "no_production_model" for hai_type in training_contract.HAI_TYPES if hai_type != "HAI_1"}
    (folder / "work" / "drift" / aws_cases.RUN).mkdir(parents=True)
    work = aws_cases.prepared_types(folder, [], model="m1", unmonitored={**other, **absent}, production={"HAI_1": "m2"})
    s3 = aws_cases.MemoryS3()
    aws_cases.publish(s3, work)
    marker = json.loads(s3.objects[("bucket-for-tests", f"drift/{aws_cases.RUN}/_complete.json")])
    decided = marker["gate"]["decisions"]["HAI_1"]
    problems = [] if decided == {"train": False, "reason": other["HAI_1"]} else [f"the gate of m1 decided {decided} for the type of m2"]
    problems += [] if marker["gate"]["train_types"] == list(absent) else [f"the gate of m1 trains {marker['gate']['train_types']}"]
    return problems + ([] if marker.get("production") == {"HAI_1": "m2"} else [f"the marker names the Production models {marker.get('production')}"])


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    return [
        ("gate_trains_a_drifted_type_and_skips_a_quiet_one", drifted_model_trains),
        ("gate_skips_a_quiet_model_with_a_reason_per_type", quiet_model_skips_with_its_reasons),
        ("gate_ignores_excluded_features", excluded_features_do_not_change_the_decision),
        ("gate_trains_without_a_production_model_or_after_a_schema_change", types_that_need_no_check_train),
        ("gate_does_not_train_a_type_of_another_models_production", a_type_of_another_models_production_does_not_train),
        ("gate_refuses_an_unknown_reason_an_unknown_model_and_a_missing_record", unknown_reason_or_model_is_refused),
        ("gate_refuses_a_baseline_without_its_production_models", a_baseline_without_its_production_models_is_refused),
        ("gate_refuses_a_production_model_that_contradicts_its_type", a_production_model_that_contradicts_its_type_is_refused),
        ("gate_one_type_list_for_all_six_models", one_type_list_for_all_six_models),
        ("gate_a_refused_type_without_a_known_judge_trains_nowhere", a_refused_type_without_a_known_judge_trains_nowhere),
        ("gate_refuses_a_type_list_with_a_gap", a_type_list_with_a_gap_is_refused),
        ("gate_baseline_names_a_production_model_of_another_model", baseline_names_a_production_model_of_another_model),
        ("gate_baseline_names_a_changed_feature_schema", baseline_names_a_changed_feature_schema),
        ("gate_baseline_of_the_same_model_and_schema_is_fetched", baseline_of_the_same_model_and_schema_is_fetched),
        ("gate_marker_carries_the_decision", published_marker_carries_the_decision),
        ("gate_job_records_the_production_model_of_each_type", the_job_records_the_production_model_of_each_type),
    ]
