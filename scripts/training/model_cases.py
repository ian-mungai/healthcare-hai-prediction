"""Synthetic caller scenarios for model bodies, research statistics and separated analyses."""

from __future__ import annotations

import importlib
import json
import math
import os
import sys
import tempfile
import warnings
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import date
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import numpy as np

from scripts.training.model_test_support import (
    ON_BOUNDARY,
    SINGULAR_ATTEMPT,
    ConvergenceWarning,
    ExactF,
    SpatialLag,
    SpatialOLS,
    dense_profile_peak,
    libraries,
    near_boundary_fit,
    upper_f_tail,
)


def require(condition: Any, reason: str) -> None:
    """Fail a scenario at its independently specified observable contract."""
    if not condition:
        raise AssertionError(reason)


def rejects(call: Callable[[], Any], reason: str) -> None:
    """Require the intended domain error, rather than any failing dependency or assertion."""
    from scripts.training.models.common import ModelError

    try:
        call()
    except ModelError as error:
        require(reason in str(error), f"wrong rejection: expected {reason}, got {error}")
    else:
        raise AssertionError(f"missing rejection: {reason}")


def request(years: Sequence[int] = range(2020, 2024), hospitals: int = 48) -> Any:
    """Build synthetic hospital panels over the given window years and small, explicitly non-native analysis settings."""
    from scripts.training.models.common import SLOTS, Dataset, Deadline, Feature, ModelRequest

    rng = np.random.default_rng(726)
    features = (
        Feature("feature_matrix_care_compare:process", "number", "C119", "care_compare"),
        Feature("feature_matrix_hospital_window:cmi", "number", "", "hospital_window"),
        Feature("feature_matrix_hospital:extra", "number", "C001", "hospital"),
    )
    rows = []
    for hospital in range(hospitals):
        effect = (hospital % 6 - 2.5) * 0.2
        for year in years:
            process, cmi, extra = rng.normal(size=3)
            rows.append(
                {
                    "spine_key": f"{990000 + hospital}:{year}",
                    "ccn": str(990000 + hospital),
                    "window_year": year,
                    "control_type_code": str(hospital % 6),
                    "county_fips": str(99001 + hospital // 4),
                    "process": float(process),
                    "cmi": float(cmi),
                    "extra": float(extra),
                    "hai_1__sir__number": float(2 + 0.4 * process + 0.25 * cmi + 0.6 * extra + effect + rng.normal(scale=0.03)),
                }
            )
    config: dict[str, Any] = {
        "master_seed": 42,
        "minimum_rows": {"training": 100, "holdout": 30},
        "thresholds": {"max_missing_fraction": 0.5, "significance_level": 0.05},
        "cross_validation": {"folds": 3, "shuffle": True},
        "moran": {"permutations": 99, "p_value": "p_sim"},
        "bootstrap": {
            "clustered_test": {"draws": 199, "maximum_tested_per_cluster": 0.2, "weights": "rademacher"},
            "nested_comparison": {"draws": 99, "confidence_level": 0.95},
            "mediation": {"draws": 99, "confidence_level": 0.95},
        },
        "budgets": {"fit_seconds": 60, "bootstrap_seconds": 20, "shap_seconds": 10},
        "shap": {"sample_cap": 128},
        "slots": {slot: {"grid": {}, "budget_seconds": 10} for slot in SLOTS},
    }
    config["slots"]["m2_elastic_net"]["grid"] = {"alpha": [0.01, 0.1], "l1_ratio": [0.1, 0.5]}
    config["slots"]["m4_boosting"]["grid"] = {"learning_rate": [0.1], "max_depth": [3], "n_estimators": [5]}
    config["slots"]["m4_boosting"]["check"] = {"grid": {"max_depth": [3], "n_estimators": [5]}}
    references = tuple(feature.reference for feature in features)
    lists = {slot: references for slot in SLOTS}
    lists["m1_ols"] = references[:1]
    lists["rq4_reduced"] = references[:1]
    return ModelRequest(
        Dataset(tuple(rows), features, "HAI_1"),
        lists,
        config,
        (),
        (references[0],),
        references[1],
        1,
        Deadline.after(60),
    )


def flagged_request(years: Sequence[int] = range(2018, 2024), hospitals: int = 60) -> Any:
    """``request`` plus a rare 0/1 flag, a two-level category and a partly missing predictor, for the Elastic Net fold and winsorizing cases."""
    from scripts.training.models.common import SLOTS, Dataset, Feature

    base = request(years=years, hospitals=hospitals)
    features = (
        *base.data.features,
        Feature("feature_matrix_hospital:flag", "number", "C002", "hospital"),
        Feature("feature_matrix_hospital:kind", "category", "C003", "hospital"),
    )
    rows = tuple(
        {
            **row,
            "flag": 1.0 if row["ccn"] == "990007" and row["window_year"] == 2019 else 0.0,
            "kind": "ab"[int(row["ccn"]) % 2],
            "extra": None if int(row["ccn"]) % 7 == 0 else row["extra"],
        }
        for row in base.data.rows
    )
    references = tuple(feature.reference for feature in features)
    lists = {slot: references for slot in SLOTS} | {"m1_ols": references[:1], "rq4_reduced": references[:1]}
    return replace(base, data=Dataset(rows, features, "HAI_1"), feature_lists=lists)


def planted(source: Any, years: Sequence[int], count: int = 6, value: float = 1.0e6) -> Any:
    """The same request with the process measure and CMI of the first ``count`` hospitals set to an extreme value in the given window years."""
    from scripts.training.models.common import Dataset

    marked = {str(990000 + number) for number in range(count)}
    rows = tuple(dict(row, process=value, cmi=value) if row["ccn"] in marked and row["window_year"] in years else row for row in source.data.rows)
    return replace(source, data=Dataset(rows, source.data.features, "HAI_1"))


def no_ownership_effect(rows: list[dict[str, Any]], label: str = "hai_1__sir__number") -> None:
    """Rewrite synthetic rows so the fixed-only residuals sum to zero in every ownership group, which puts the ML optimum at a zero ownership variance.

    Hospitals ``h`` and ``h + 6`` share an ownership group (the number modulo 6) and, window by window, the same predictors. Their outcomes are one linear
    function of those predictors plus noise of equal size and opposite sign, so the noise is orthogonal to every predictor and cancels inside each group."""
    rng = np.random.default_rng(1126)
    pairs: dict[tuple[int, int], list[dict[str, Any]]] = {}
    for row in rows:
        number = int(row["ccn"]) - 990000
        pairs.setdefault((number - 6 if number % 12 >= 6 else number, row["window_year"]), []).append(row)
    for pair in pairs.values():
        first, noise = pair[0], float(rng.normal(scale=0.5))
        for sign, row in zip((1.0, -1.0), pair, strict=True):
            row.update({name: first[name] for name in ("process", "cmi", "extra")})
            row[label] = float(2 + 0.4 * first["process"] + 0.25 * first["cmi"] + 0.6 * first["extra"] + sign * noise)


def mediation_panel(seed: int, path: float = 0.0, exposures: int = 40, hospitals: int = 300) -> tuple[Any, tuple[dict[str, Any], ...], tuple[str, ...]]:
    """One window of synthetic hospitals with correlated exposures: the data, the mediator rows and the exposure references.

    The mediator moves the outcome in every panel. Only ``exposure_07`` moves the mediator, by ``path``, so a path of zero makes every indirect effect zero.
    """
    from scripts.training.models.common import Dataset, Feature

    rng = np.random.default_rng(seed)
    values = np.sqrt(0.5) * (rng.normal(size=(hospitals, 1)) + rng.normal(size=(hospitals, exposures)))
    cmi = rng.normal(size=hospitals)
    mediator = path * values[:, 7] + 0.3 * cmi + rng.normal(size=hospitals)
    outcome = mediator + 0.2 * values[:, 0] + rng.normal(size=hospitals)
    names = [f"exposure_{index:02d}" for index in range(exposures)]
    references = tuple(f"feature_matrix_care_compare:{name}" for name in names)
    rows = tuple(
        {
            "spine_key": f"{990000 + index}:2020",
            "ccn": str(990000 + index),
            "window_year": 2020,
            "cmi": float(cmi[index]),
            "hai_1__sir__number": float(outcome[index]),
            **dict(zip(names, map(float, values[index]), strict=True)),
        }
        for index in range(hospitals)
    )
    features = (*(Feature(reference, "number") for reference in references), Feature("feature_matrix_hospital_window:cmi", "number"))
    aligned = {"alignment_status": "aligned", "period_end": date(2019, 12, 31)}
    mediators = tuple(
        {"spine_key": row["spine_key"], "measure": "PSI_90", "value_number": float(value), **aligned} for row, value in zip(rows, mediator, strict=True)
    )
    return Dataset(rows, features, "HAI_1"), mediators, references


def lm_tests(lag: tuple[float, float], error: tuple[float, float], robust_lag: tuple[float, float], robust_error: tuple[float, float]) -> Any:
    """A stand-in OLS with these plain and robust LM tests, each a statistic and its p-value."""

    class Diagnostics(SpatialOLS):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.lm_lag, self.lm_error, self.rlm_lag, self.rlm_error = lag, error, robust_lag, robust_error

    return Diagnostics


def ownership_class_request(class_effect: float, hospitals: int = 90) -> Any:
    """``request`` with the ten ownership codes, the class computed from each code, the cost report's own control code and a predictor that shares the
    class's missing rows, in every full list.

    The outcome differs by ``class_effect`` between the classes and by nothing else about ownership. Two hospitals have a code that belongs to no class. The
    cost report names the ownership code of its own year, which differs for one hospital in ten. ``shared_gap`` is another source with a gap of its own in the
    same rows, so its missing indicator stays: only the two ownership columns and the class leave the fixed part."""
    from scripts.training.models.common import Dataset, Feature

    base = request(hospitals=hospitals)
    classes = {"01": "nonprofit", "02": "nonprofit", "03": "nonprofit", "04": "for_profit", "09": "for_profit"}
    classes |= dict.fromkeys(("05", "06", "07", "08", "10"), "government")
    steps = {"nonprofit": -1.0, "for_profit": 1.0, "government": 0.0, None: 0.0}
    rng = np.random.default_rng(2412)
    rows = []
    for row in base.data.rows:
        number = int(row["ccn"]) - 990000
        code = "99" if number in (0, 1) else f"{number % 10 + 1:02d}"
        found = classes.get(code)
        outcome = 2 + 0.4 * row["process"] + 0.25 * row["cmi"] + 0.6 * row["extra"] + class_effect * steps[found] + rng.normal(scale=0.5)
        rows.append(
            {
                **row,
                "control_type_code": code,
                "ownership_class": found,
                "c002__value__category": code if number % 10 else "13",
                "shared_gap": None if found is None else float(rng.normal()),
                "hai_1__sir__number": float(outcome),
            }
        )
    extra = (
        Feature("feature_matrix_hospital_window:control_type_code", "category", family="hospital_window"),
        Feature("feature_matrix_hospital_window:ownership_class", "category", family="hospital_window"),
        Feature("feature_matrix_hospital:c002__value__category", "category", family="hospital"),
        Feature("feature_matrix_hospital:shared_gap", "number", family="hospital"),
    )
    features = (*base.data.features, *extra)
    references = tuple(feature.reference for feature in features)
    lists = {slot: listed if slot in ("m1_ols", "rq4_reduced") else references for slot, listed in base.feature_lists.items()}
    return replace(base, data=Dataset(tuple(rows), features, "HAI_1"), feature_lists=lists)


def hospital_panel_request(seed: int, effect: float, slope: float = 0.0, hospitals: int = 100, years: Sequence[int] = range(2020, 2024)) -> Any:
    """``request`` whose predictors are stable within a hospital and whose outcome holds a hospital effect of size ``effect`` that no predictor carries.

    ``slope`` is the true effect of the process measure and of the extra predictor. With a slope of zero every predictor is null."""
    from scripts.training.models.common import Dataset

    base = request(years=years, hospitals=hospitals)
    rng = np.random.default_rng(seed)
    level = rng.normal(size=(hospitals, 4))
    rows = []
    for row in base.data.rows:
        own = level[int(row["ccn"]) - 990000]
        found = {name: float(own[index] + 0.3 * rng.normal()) for index, name in enumerate(("process", "cmi", "extra"))}
        outcome = 1 + slope * (found["process"] + found["extra"]) + effect * own[3] + 0.5 * rng.normal()
        rows.append({**row, **found, "hai_1__sir__number": float(outcome)})
    return replace(base, data=Dataset(tuple(rows), base.data.features, "HAI_1"))


def wide_panel_request(seed: int, tested: int, slope: float = 0.0, hospitals: int = 100, columns: int = 25) -> Any:
    """Five window years of hospitals whose outcome holds a hospital effect that no predictor carries, with ``columns`` care measures that last in a hospital.

    The joint test of RQ1 tests the first ``tested`` measures beside the rest. The Mundlak test of RQ6 tests ``tested`` slopes: CMI and all but one of those
    measures. ``slope`` is the true effect of the first measure. With a slope of zero every column is null in both tests."""
    from scripts.training.models.common import Dataset, Feature

    base = request(years=range(2019, 2024), hospitals=hospitals)
    rng = np.random.default_rng(seed)
    names = [f"measure_{index:02d}" for index in range(columns)]
    features = tuple(Feature(f"feature_matrix_care_compare:{name}", "number", f"M{index:02d}", "care_compare") for index, name in enumerate(names))
    level, effect = rng.normal(size=(hospitals, columns)), rng.normal(size=hospitals)
    rows = []
    for row in base.data.rows:
        own = int(row["ccn"]) - 990000
        values = np.sqrt(0.7) * level[own] + np.sqrt(0.3) * rng.normal(size=columns)
        outcome = 1 + slope * values[0] + effect[own] + 0.5 * rng.normal()
        rows.append({**row, **dict(zip(names, map(float, values), strict=True)), "hai_1__sir__number": float(outcome)})
    references = tuple(feature.reference for feature in features)
    lists = {**base.feature_lists, "m1_ols": references, "m6_fixed_effects": (*references[: tested - 1], base.cmi_reference)}
    data = Dataset(tuple(rows), (*features, *base.data.features), "HAI_1")
    return replace(base, data=data, feature_lists=lists, process_references=references[:tested])


def noise_process_request() -> Any:
    """``flagged_request`` whose outcome depends on CMI alone, whose process measure is independent noise and whose CMI has extreme values.

    Two hospitals have one in a training year, which is fewer than the 1 percent that the 99th percentile passes over, and six have one in the holdout year."""
    from scripts.training.models.common import Dataset

    base = flagged_request()
    rng = np.random.default_rng(17)
    marked = {str(990000 + number) for number in range(6)}
    rows = tuple(
        {
            **row,
            "process": float(rng.normal()),
            "cmi": 1.0e4
            if (row["ccn"] in marked and row["window_year"] == 2023) or (row["ccn"] in {"990000", "990001"} and row["window_year"] == 2020)
            else row["cmi"],
            "hai_1__sir__number": float(2 + 0.5 * row["cmi"] + 0.05 * rng.normal()),
        }
        for row in base.data.rows
    )
    grid = {"alpha": [1.0e9], "l1_ratio": [0.5]}
    slots = {**base.config["slots"], "m2_elastic_net": {**base.config["slots"]["m2_elastic_net"], "grid": grid}}
    return replace(base, data=Dataset(rows, base.data.features, "HAI_1"), config={**base.config, "slots": slots})


def traced(call: Callable[[], Any]) -> tuple[Any, list[dict[str, Any]], list[tuple[frozenset[str], Any]]]:
    """Run a model call and return its result, every preprocessing fit in call order (its rows and its design of those rows) and every plain-row transform."""
    from scripts.training.models.preprocessing import FeatureBatch, FoldPreprocessor

    fits: list[dict[str, Any]] = []
    transforms: list[tuple[frozenset[str], Any]] = []
    fit, transform = FoldPreprocessor.fit, FoldPreprocessor.transform

    def tracked_fit(self: Any, values: Any, y: Any = None) -> Any:
        keys = frozenset(row["spine_key"] for row in getattr(values, "rows", values))
        fits.append({"keys": keys, "design": None})
        return fit(self, values, y)

    def tracked_transform(self: Any, values: Any) -> Any:
        design = transform(self, values)
        if isinstance(values, FeatureBatch):
            fits[-1]["design"] = design
        else:
            transforms.append((frozenset(row["spine_key"] for row in values), design))
        return design

    with patch.object(FoldPreprocessor, "fit", tracked_fit), patch.object(FoldPreprocessor, "transform", tracked_transform):
        return call(), fits, transforms


def panel_standin(y: Any, x: Any, entities: Any, years: Any, names: Any) -> Any:
    """Provide independently computed within slopes at the native panel-library boundary."""
    from scripts.training.models.panel import PanelFits

    unique = sorted(set(entities))
    centered_x = x.copy()
    centered_y = np.asarray(y).copy()
    for entity in unique:
        mask = np.asarray(entities) == entity
        centered_x[mask] -= np.mean(x[mask], axis=0)
        centered_y[mask] -= np.mean(np.asarray(y)[mask])
    slopes = np.linalg.lstsq(centered_x[:, 1:], centered_y, rcond=None)[0]
    beta = np.r_[np.mean(y) - np.mean(x[:, 1:], axis=0) @ slopes, slopes]
    beta[0] -= 0.4
    effects = {entity: float(np.mean(np.asarray(y)[np.asarray(entities) == entity] - x[np.asarray(entities) == entity] @ beta)) for entity in unique}
    return PanelFits(dict(zip(names, beta, strict=True)), effects)


EMPTY_LIST: dict[str, Any] = {"slot": None, "references": [], "columns": [], "fitted_slot": None, "kept_references": [], "kept_columns": []}


def written(folder: Path, name: str, document: Any) -> Path:
    """Write one JSON document under a scratch folder and return its path."""
    path = folder / name
    path.write_text(json.dumps(document) + "\n")
    return path


def serve_with_the_real_loader(document: Any, folder: Path, tags: dict[str, str] | None = None) -> tuple[Any, list[list[str]]]:
    """Load a version through the real serving loader, which reads data only: the feature list, the provenance, the saved prediction check and the model file.

    Only the transports are stand-ins: the MLflow registry record, the download call (the loader's ``fetch`` seam, writing each file at the local path the
    loader chooses), skops (it returns a model whose ``predict`` scores 0.5) and the pandas frame, a list of the row dicts, because the training environment has
    no pandas. The provenance holds the closure digest of the image's own record and one version for each of the four libraries, and the saved check holds one
    row of zeros that scores 0.5. Returns the loaded model and the column names of every frame the pipeline scored after the load.
    """
    mlflow_loader = importlib.import_module("scripts.serving.mlflow_loader")
    scored: list[list[str]] = []

    def predict(frame: Any) -> list[float]:
        scored.append(list(frame[0]))
        return [0.5]

    closure = mlflow_loader.MlflowLoader().closure
    references = document["references"]
    files = {
        "bundle/feature_list.json": document,
        "bundle/provenance.json": {"model_code_closure_sha256": closure, "resolved_versions": {name: "1" for name in mlflow_loader.LIBRARIES}},
        "bundle/self_check.json": {"schema": 1, "slot": "m1_ols", "references": references, "rows": [[0.0] * len(references)], "predictions": [0.5]},
        "model/model.skops": "stand-in",
    }

    def fetch(run_id: str, path: str, local_path: str, limit: int) -> str:
        Path(local_path).write_text(json.dumps(files[path]) + "\n")
        return local_path

    def model_version(name: str, number: str) -> SimpleNamespace:
        return SimpleNamespace(name=name, version=number, run_id="run1", tags={"feature_schema_sha256": "hash1", **(tags or {})}, source="runs:/run1/model")

    library = SimpleNamespace(MlflowClient=lambda: SimpleNamespace(get_model_version=model_version))
    skops = SimpleNamespace(load=lambda path, trusted=None: SimpleNamespace(predict=predict))
    modules = {"mlflow": library, "pandas": SimpleNamespace(DataFrame=list), "skops": skops, "skops.io": skops}
    with patch.dict(sys.modules, modules), patch.dict(os.environ), patch.object(mlflow_loader, "installed_version", lambda name: "1"):
        model = mlflow_loader.MlflowLoader(fetch=fetch).load("HAI_1", "1")
        scored.clear()
        return model, scored


def score_with_the_real_promotion_reader(
    document: Any,
    extract_columns: Sequence[str],
    folder: Path,
    *,
    raw: bytes | None = None,
    fetch: Callable[..., str] | None = None,
    loads: list[str] | None = None,
) -> dict[str, float]:
    """Run the real ``promotion_check.champion_predictions`` on a champion with this feature list. Only the store calls, the fetch and the model read are
    stand-ins.

    The fetch writes the champion's four files at the local path it is given: the provenance with the closure digest of the repository's own record, the feature
    list (``raw`` bytes instead of the document when given), a self-check of one row of zeros and a model token. ``fetch`` replaces it (a failing or a
    misbehaving transport) and each champion read is added to ``loads``.
    """
    from scripts import model_code
    from scripts.training import promotion_check

    root = Path(__file__).resolve().parents[2]
    references = document.get("references") if isinstance(document, dict) else None
    references = references if isinstance(references, list) and all(isinstance(item, str) for item in references) else []
    files: dict[str, Any] = {
        "bundle/provenance.json": {model_code.CLOSURE_KEY: model_code.closure_digest(root)},
        "bundle/feature_list.json": document,
        "bundle/self_check.json": {"schema": 1, "slot": "m1_ols", "references": references, "rows": [[0.0] * len(references)], "predictions": [0.5]},
        "model/model.skops": "champion",
    }

    def write(run_id: str, path: str, local_path: str, limit: int) -> str:
        data = raw if raw is not None and path == "bundle/feature_list.json" else (json.dumps(files[path]) + "\n").encode()
        Path(local_path).write_bytes(data)
        return local_path

    def routed(run_id: str, path: str, local_path: str, limit: int) -> str:
        """The ``fetch`` fault applies to the feature list only: the other three files are good."""
        return fetch(run_id, path, local_path, limit) if fetch is not None and path == "bundle/feature_list.json" else write(run_id, path, local_path, limit)

    store = SimpleNamespace(get_run=lambda run_id: SimpleNamespace(data=SimpleNamespace(tags={"newest_window": "2021"})))
    rows = [{"spine_key": "000001:2022"}, {"spine_key": "000002:2022"}]
    pipeline = SimpleNamespace(predict=lambda frame: [1.0, 2.0])
    trusted = json.loads((root / "data_contracts/training/model_contract.json").read_text())["serialization"]["trusted_types"]

    def load(path: str, found: Any) -> Any:
        if loads is not None:
            loads.append(path)
        return pipeline

    with patch.object(promotion_check, "load_pipeline", side_effect=load), patch.object(promotion_check, "fetch_file", create=True, side_effect=routed):
        return promotion_check.champion_predictions(
            store, SimpleNamespace(run_id="run1"), "hai_model_HAI_1", {"columns": list(extract_columns)}, rows, 2022, root, trusted
        )


def monitor_with_the_real_baseline_reader(document: Any, folder: Path) -> tuple[Any, list[str]]:
    """Run the real ``monitoring.baseline.fetch`` on a Production version with this feature list. The registry lookup, the artifact download and the DVC load
    of the training matrix are stand-ins. Returns the result and the written ``features.json``."""
    baseline = importlib.import_module("monitoring.baseline")
    dvc_baseline = importlib.import_module("scripts.training.dvc_baseline")
    artifacts = {
        "bundle/feature_list.json": document,
        "extract/manifest_HAI_1.json": {
            "hai_type": "HAI_1",
            "population": "primary",
            "model": "m1",
            "feature_list_sha256": "0" * 64,
            "newest_window_year": 2021,
        },
    }
    matrix = folder / "matrix.parquet"
    matrix.write_bytes(b"matrix")

    def download(run_id: str, path: str, dst_path: str) -> str:
        return str(written(folder, path.replace("/", "_"), artifacts[path]))

    store = SimpleNamespace(get_model_version_by_alias=lambda name, alias: SimpleNamespace(run_id="run1", version="1"), download_artifacts=download)
    out = folder / "baseline_out"
    with patch.object(dvc_baseline, "load", return_value=matrix):
        result = baseline.fetch(store, "HAI_1", out, project=folder)
    return result, json.loads((out / "features.json").read_text())


def must_be_read(label: str, call: Callable[[], Any]) -> Any:
    """Run one reader call on a list that the reader must accept; a named refusal of it fails the case instead of ending the runner."""
    from monitoring.drift_check import CheckError
    from scripts.training.job_failure import JobFailure

    try:
        return call()
    except (CheckError, JobFailure) as error:
        raise AssertionError(f"{label}: the reader refused the list: {error}") from None


def damaged_list(document: dict[str, Any], key: str, kind: str) -> dict[str, Any]:
    """Return a copy of the list with one key absent, empty, of a wrong type or holding a bad element, to see how a reader treats it."""
    names = list(document[key])
    changed = {name: value for name, value in document.items() if name != key}
    if kind == "absent":
        return changed
    damage = {
        "empty": [],
        "text": names[0],
        "null": None,
        "number": 5,
        "dict": dict.fromkeys(names, 1),
        "not_text": [names[0], 2, *names[2:]],
        "empty_name": ["", *names[1:]],
        "repeat": [names[0], names[0], *names[2:]],
        "unknown": [names[0], "no_such_column"],
    }
    return changed | {key: damage[kind]}


def serving_outcome(document: Any, folder: Path, references: Sequence[str]) -> str:
    """What the real serving loader does with this list: its refusal by exception, or whether the loaded model scores a row of the real references."""
    try:
        served, _ = serve_with_the_real_loader(document, folder)
    except (KeyError, TypeError, ValueError) as error:
        return f"refused {type(error).__name__}" + (f" {error.args[0]}" if isinstance(error, KeyError) else "")
    try:
        served.predict(dict.fromkeys(references, 1.0))
    except (KeyError, TypeError, ValueError) as error:
        return f"loaded, scoring fails {type(error).__name__}"
    return "served"


def promotion_outcome(document: Any, extract_columns: Sequence[str], folder: Path, **fault: Any) -> str:
    """What the real promotion reader does with this champion list: its named refusal with its detail, or whether it scores the holdout. A refusal after the
    champion was loaded says so, because a refused list must never reach the model load. ``fault`` is a raw file or a failing fetch."""
    from scripts.training.job_failure import JobFailure

    loads: list[str] = []
    try:
        score_with_the_real_promotion_reader(document, extract_columns, folder, loads=loads, **fault)
    except JobFailure as error:
        return f"refused {error.name}: {error.detail}" + ("; the champion was loaded" if loads else "")
    except Exception as error:
        return f"raised {type(error).__name__}"
    return "scored"


def refusing(error: Exception) -> Callable[..., str]:
    """A fetch that fails with this error."""

    def fetch(run_id: str, path: str, local_path: str, limit: int) -> str:
        raise error

    return fetch


def folder_instead_of_file(run_id: str, path: str, local_path: str, limit: int) -> str:
    """A fetch that leaves a folder where the file must be."""
    Path(local_path).mkdir()
    return local_path


def unreadable_champion_list(kind: str, folder: Path) -> dict[str, Any]:
    """The ``fault`` of one unreadable champion list file: its bytes, or a download that returns no file, a folder or an error."""
    faults: dict[str, dict[str, Any]] = {
        "truncated_json": {"raw": b'{"columns": ["process",'},
        "invalid_encoding": {"raw": b'{"columns": ["\xff\xfe"]}'},
        "empty_file": {"raw": b""},
        "missing_file": {"fetch": lambda run_id, path, local_path, limit: local_path},
        "unreadable_file": {"fetch": folder_instead_of_file},
        "download_missing": {"fetch": refusing(FileNotFoundError("secret-marker"))},
        "download_oserror": {"fetch": refusing(OSError("secret-marker"))},
        "download_error": {"fetch": refusing(RuntimeError("secret-marker"))},
    }
    return faults[kind]


def drift_outcome(document: Any, folder: Path) -> str:
    """What the real drift baseline reader does with this list: its named refusal and exit code, or the columns it monitors."""
    from monitoring.drift_check import CheckError

    try:
        _, features = monitor_with_the_real_baseline_reader(document, folder)
    except CheckError as error:
        return f"refused {error.name} {error.code}"
    return "monitors " + ("kept" if features == document.get("kept_columns") else "every column" if features == document.get("columns") else str(features))


# What each real reader does with the list of the real writer when one key it reads is damaged. Drift and promotion refuse every damaged list by name. The rows
# in ``KEY_LIMITS`` are serving's: it serves a list that it should refuse, or loads one that fails at every request. They pin today's behavior so that
# hardening the loader changes a named row on purpose.
CHAMPION_REFUSAL = "refused champion_feature_list_invalid: the champion's feature list "
CHAMPION_COLUMNS = CHAMPION_REFUSAL + "holds a bad columns key: "
CHAMPION_DOCUMENT = CHAMPION_REFUSAL + "is "
KEY_OUTCOMES: dict[str, str] = {
    "serving references absent": "refused KeyError references",
    "serving references empty": "refused ArtifactRefused",
    "serving references text": "refused ArtifactRefused",
    "serving references null": "refused TypeError",
    "serving references number": "refused TypeError",
    "serving references dict": "refused ArtifactRefused",
    "serving references not_text": "refused ArtifactRefused",
    "serving references empty_name": "refused ArtifactRefused",
    "serving columns absent": "refused ArtifactRefused",
    "serving columns empty": "refused ArtifactRefused",
    "serving columns text": "refused ArtifactRefused",
    "serving columns null": "refused ArtifactRefused",
    "serving columns number": "refused ArtifactRefused",
    "serving columns dict": "refused ArtifactRefused",
    "serving columns not_text": "refused ArtifactRefused",
    "serving columns empty_name": "served",
    "promotion columns absent": CHAMPION_COLUMNS + "absent",
    "promotion columns empty": CHAMPION_COLUMNS + "an empty list",
    "promotion columns text": CHAMPION_COLUMNS + "text, not a list",
    "promotion columns null": CHAMPION_COLUMNS + "null, not a list",
    "promotion columns number": CHAMPION_COLUMNS + "a number, not a list",
    "promotion columns dict": CHAMPION_COLUMNS + "an object, not a list",
    "promotion columns not_text": CHAMPION_COLUMNS + "element 1 is a number, not text",
    "promotion columns empty_name": CHAMPION_COLUMNS + "element 0 is an empty name",
    "promotion columns repeat": CHAMPION_COLUMNS + "element 1 repeats an earlier name",
    "promotion artifact truncated_json": CHAMPION_REFUSAL + "is not JSON: JSONDecodeError",
    "promotion artifact invalid_encoding": CHAMPION_REFUSAL + "is not JSON: UnicodeDecodeError",
    "promotion artifact empty_file": CHAMPION_REFUSAL + "is not JSON: JSONDecodeError",
    "promotion artifact missing_file": CHAMPION_REFUSAL + "was not fetched as one regular file",
    "promotion artifact download_missing": CHAMPION_REFUSAL + "could not be downloaded: FileNotFoundError",
    "promotion artifact unreadable_file": CHAMPION_REFUSAL + "was not fetched as one regular file",
    "promotion artifact download_oserror": CHAMPION_REFUSAL + "could not be downloaded: OSError",
    "promotion artifact download_error": CHAMPION_REFUSAL + "could not be downloaded: RuntimeError",
    "promotion document list": CHAMPION_DOCUMENT + "a list, not an object",
    "promotion document null": CHAMPION_DOCUMENT + "null, not an object",
    "promotion document text": CHAMPION_DOCUMENT + "text, not an object",
    "drift columns absent": "refused artifact_invalid 2",
    "drift columns empty": "refused no_features 4",
    "drift columns text": "refused artifact_invalid 2",
    "drift columns null": "refused artifact_invalid 2",
    "drift columns number": "refused artifact_invalid 2",
    "drift columns dict": "refused artifact_invalid 2",
    "drift columns not_text": "refused artifact_invalid 2",
    "drift columns empty_name": "refused artifact_invalid 2",
    "drift columns absent without a kept list": "refused artifact_invalid 2",
    "drift columns empty without a kept list": "refused no_features 4",
    "drift columns text without a kept list": "refused artifact_invalid 2",
    "drift columns null without a kept list": "refused artifact_invalid 2",
    "drift columns number without a kept list": "refused artifact_invalid 2",
    "drift columns dict without a kept list": "refused artifact_invalid 2",
    "drift columns not_text without a kept list": "refused artifact_invalid 2",
    "drift columns empty_name without a kept list": "refused artifact_invalid 2",
    "drift kept_columns absent": "refused artifact_invalid 2",
    "drift kept_columns empty": "refused no_features 4",
    "drift kept_columns text": "refused artifact_invalid 2",
    "drift kept_columns null": "refused artifact_invalid 2",
    "drift both kept lists absent": "monitors every column",
    "drift kept_columns number": "refused artifact_invalid 2",
    "drift kept_columns dict": "refused artifact_invalid 2",
    "drift kept_columns not_text": "refused artifact_invalid 2",
    "drift kept_columns empty_name": "refused artifact_invalid 2",
    "drift kept_columns repeat": "refused artifact_invalid 2",
    "drift kept_columns unknown": "refused artifact_invalid 2",
}
KEY_LIMITS = frozenset({"serving columns empty_name"})


def scenarios() -> list[tuple[str, Callable[[], None]]]:
    """Return the predeclared model and analysis scenarios for the light caller runner."""
    from scripts.training import hac_validation, mediation, research_tests
    from scripts.training.models import panel, spatial, suite
    from scripts.training.models.common import MODEL_SLOT, REGISTRABLE, SLOTS, Dataset, Deadline, Feature, SlotResult, seed_for
    from scripts.training.models.linear import OLSRegressor
    from scripts.training.models.preprocessing import FeatureBatch, FoldPreprocessor
    from scripts.training.models.trees import shap_values

    req = replace(request(), deadline=Deadline.after(1800))  # every case shares this request, so its limit covers the whole run
    prepared = FoldPreprocessor(req.data.features, forced=(req.cmi_reference,))

    def preprocessing() -> None:
        rows = [{"a": 1.0, "b": None}, {"a": None, "b": None}, {"a": 3.0, "b": 2.0}, {"a": None, "b": None}]
        features = (Feature("v:a", "number"), Feature("v:b", "number"))
        transform = FoldPreprocessor(features, native_missing=True).set_params(native_missing=False)
        fitting = transform.fit_transform(rows)
        require(transform.get_feature_names_out().tolist() == list(fitting.names), "preprocessing feature names differ from the fitted design")
        require(transform.kept_references_ == ("v:a",), "exactly half missing must be retained")
        output = transform.transform([{"a": None, "b": 500.0}])
        require(np.isfinite(output.matrix).all(), "linear missing values must be imputed")
        require(output.names == ("a", "a__missing"), "missing indicator is required")
        before = transform.medians_.copy()
        transform.transform([{"a": 50000.0, "b": 0.0}])
        require(transform.medians_ == before, "holdout changed the training median")
        rejects(lambda: FoldPreprocessor(features, forced=("v:b",)).fit(rows), "forced covariate")

    def unknown_category() -> None:
        transform = FoldPreprocessor((Feature("v:kind", "category"),)).fit([{"kind": "a"}, {"kind": "b"}])
        result = transform.transform([{"kind": "unseen"}])
        require(result.unknown_categories == 1 and np.isfinite(result.matrix).all(), "unseen category must be counted and encoded")

    def input_contract() -> None:
        rejects(lambda: replace(req.data, rows=(*req.data.rows, req.data.rows[0])), "duplicate")
        bad = dict(req.data.rows[0], hai_1__sir__number=float("nan"))
        rejects(lambda: replace(req.data, rows=(bad, *req.data.rows[1:])), "finite label")
        bad_feature = Feature("v:psi_90", "number", "C281")
        rejects(lambda: Dataset(tuple(dict(row, psi_90=0.2) for row in req.data.rows), (*req.data.features, bad_feature), "HAI_1"), "excluded")
        extra = tuple(dict(row, hac_flag=1) for row in req.data.rows)
        rejects(lambda: replace(req.data, rows=extra), "unexpected extract column")
        weighted = tuple(dict(row, hai_1__predicted__number=3.0) for row in req.data.rows)
        require(replace(req.data, rows=weighted).label == "hai_1__sir__number", "the declared weight column of the type must not change the dataset")
        other_weight = tuple(dict(row, hai_2__predicted__number=3.0) for row in req.data.rows)
        rejects(lambda: replace(req.data, rows=other_weight), "unexpected extract column")
        weight_feature = Feature("feature_matrix_hospital:hai_1__predicted__number", "number")
        rejects(lambda: Dataset(weighted, (*req.data.features, weight_feature), "HAI_1"), "weight")
        rejects(lambda: Dataset(weighted, (*req.data.features, Feature("label_hai_1:hai_1__predicted__number", "number")), "HAI_1"), "excluded")
        other_weight_feature = Feature("feature_matrix_hospital:hai_2__predicted__number", "number")
        both_weights = tuple(dict(row, hai_2__predicted__number=3.0) for row in weighted)
        rejects(lambda: Dataset(both_weights, (*req.data.features, other_weight_feature), "HAI_1"), "weight")

    def folds() -> None:
        training, _ = req.data.split()
        with libraries():
            folds = suite.folds_for(training, req.config, seed_for(42, "HAI_1", "folds"))
            repeated = suite.folds_for(training, req.config, seed_for(42, "HAI_1", "folds"))
        require(len(folds) == 3, "wrong hospital fold count")
        for left, right in folds:
            require(not ({training.rows[i]["ccn"] for i in left} & {training.rows[i]["ccn"] for i in right}), "hospital crosses a fold")
        require([(a.tolist(), b.tolist()) for a, b in folds] == [(a.tolist(), b.tolist()) for a, b in repeated], "folds changed for the same seed")
        for left, right in suite.time_folds(training):
            require(max(training.rows[i]["window_year"] for i in left) < min(training.rows[i]["window_year"] for i in right), "panel folds leak time")

    def years_of(keys: Any) -> set[int]:
        return {int(key.split(":")[1]) for key in keys}

    def hospitals_of(keys: Any) -> set[str]:
        return {key.split(":")[0] for key in keys}

    def elastic_net_tunes_on_forward_in_time_folds() -> None:
        wide = flagged_request()
        with libraries():
            result, fits, transforms = traced(lambda: suite.fit_slot(wide, "m2_elastic_net"))
            _, again, _ = traced(lambda: suite.fit_slot(wide, "m2_elastic_net"))
        require(result.status == "fitted", f"the Elastic Net did not fit: {result.status} {result.reason}")
        folds = fits[:-1]
        require(len(folds) == 4, f"training years 2018 to 2022 should give four forward folds, got {len(folds)}")
        for position, (fold, (validation, _)) in enumerate(zip(folds, transforms, strict=False)):
            fitting_years, validation_years = years_of(fold["keys"]), years_of(validation)
            require(validation_years == {2019 + position}, f"fold {position} validates {sorted(validation_years)}, not the next year")
            require(fitting_years == set(range(2018, 2019 + position)), f"fold {position} fits on {sorted(fitting_years)}, not every earlier year")
            require(max(fitting_years) < min(validation_years), f"fold {position} validates a year at or before a fitting year")
            require(hospitals_of(fold["keys"]) & hospitals_of(validation), f"fold {position} is grouped by hospital, not ordered in time")
        require(years_of(fits[-1]["keys"]) == set(range(2018, 2023)), "the final fit did not use every training year")
        require([sorted(fit["keys"]) for fit in again] == [sorted(fit["keys"]) for fit in fits], "the folds changed on a second run with the same seed")
        with libraries():
            _, boosted, boosted_transforms = traced(lambda: suite.fit_slot(wide, "m4_boosting"))
        grouped = boosted[:3]
        require(len(grouped) == 3, "gradient boosting no longer tunes on three hospital folds")
        for fold, (validation, _) in zip(grouped, boosted_transforms, strict=False):
            require(not hospitals_of(fold["keys"]) & hospitals_of(validation), "a gradient boosting fold shares a hospital between fitting and validation")
        training, _ = wide.data.split()
        require(
            set().union(*(validation for validation, _ in boosted_transforms[:3])) == set(training.keys),
            "gradient boosting folds no longer cover the training rows",
        )

    def elastic_net_without_a_validation_year_is_not_estimable() -> None:
        with libraries():
            one = suite.fit_slot(flagged_request(years=(2022, 2023)), "m2_elastic_net")
            two = suite.fit_slot(flagged_request(years=(2021, 2022, 2023)), "m2_elastic_net")
        require(one.status == "not_estimable" and "time-ordered validation fold" in one.reason, f"one training year was not refused: {one.status} {one.reason}")
        require(two.status == "fitted", f"two training years should give one fold: {two.status} {two.reason}")
        require([len(record["folds"]) for record in two.details["tuning"]] == [1] * 4, "two training years should tune on exactly one fold")

    def elastic_net_clips_at_fold_fitted_percentiles() -> None:
        plain = flagged_request()
        extreme = planted(plain, (2022,))
        with libraries():
            result, fits, transforms = traced(lambda: suite.fit_slot(extreme, "m2_elastic_net"))
        require(result.status == "fitted", f"the Elastic Net did not fit: {result.status} {result.reason}")
        fitting = [row for row in plain.data.rows if row["window_year"] < 2022]
        validation = [row for row in extreme.data.rows if row["window_year"] == 2022]
        last = fits[len(fits) - 2]["design"]
        for name in ("process", "cmi", "extra"):
            observed = np.asarray([row[name] for row in fitting if row[name] is not None])
            low, high = np.percentile(observed, (1, 99))
            clipped = np.clip(observed, low, high)
            absent = sum(row[name] is None for row in fitting)
            filled = np.r_[clipped, np.full(absent, np.median(clipped))]
            center, scale = float(filled.mean()), float(filled.std())
            require((absent > 0) == (name == "extra"), f"{name}: the fixture has the wrong missing values")
            fitted = last.matrix[:, last.names.index(name)]
            require(
                np.isclose(fitted.max(), (high - center) / scale) and np.isclose(fitted.min(), (low - center) / scale),
                f"{name} is not clipped on the fitting rows",
            )
            if name == "extra":
                continue
            scored = transforms[len(fits) - 2][1]
            values = scored.matrix[:, scored.names.index(name)]
            extremes = [index for index, row in enumerate(validation) if row[name] == 1.0e6]
            require(
                len(extremes) == 6 and np.allclose(values[extremes], (high - center) / scale),
                f"{name} is not clipped at the fold-fitted 99th percentile on validation rows",
            )

    def elastic_net_final_fit_clips_holdout_rows() -> None:
        plain = flagged_request()
        extreme = planted(plain, (2023,))
        with libraries():
            result, fits, _ = traced(lambda: suite.fit_slot(extreme, "m2_elastic_net"))
        holdout = [row for row in extreme.data.rows if row["window_year"] == 2023]
        require(all(not years_of(fit["keys"]) & {2023} for fit in fits), "the holdout year entered a preprocessing fit")
        training = [row for row in plain.data.rows if row["window_year"] < 2023]
        scored = result.pipeline.named_steps["prepare"].transform(holdout)
        for name in ("process", "cmi"):
            column = np.asarray([row[name] for row in training])
            low, high = np.percentile(column, (1, 99))
            clipped = np.clip(column, low, high)
            expected = (high - float(clipped.mean())) / float(clipped.std())
            values = scored.matrix[:, scored.names.index(name)]
            extremes = [index for index, row in enumerate(holdout) if row[name] == 1.0e6]
            require(len(extremes) == 6 and np.allclose(values[extremes], expected), f"{name} is not clipped at the training 99th percentile on holdout rows")

    def elastic_net_winsorizing_leaves_flags_and_categories() -> None:
        plain = flagged_request()
        with libraries():
            result, fits, _ = traced(lambda: suite.fit_slot(plain, "m2_elastic_net"))
        design = fits[-1]["design"]
        training = [row for row in plain.data.rows if row["window_year"] < 2023]
        flag = np.asarray([row["flag"] for row in training])
        require("flag" in design.names, "the rare flag was clipped to a constant and dropped")
        require(np.allclose(design.matrix[:, design.names.index("flag")], (flag - flag.mean()) / flag.std()), "the rare 0/1 flag was changed")
        kinds = [name for name in design.names if name.startswith("kind__")]
        require(kinds and all(set(np.unique(design.matrix[:, design.names.index(name)])) <= {0.0, 1.0} for name in kinds), "a category column was changed")
        absent = np.asarray([row["extra"] is None for row in training], dtype=np.float64)
        require(np.array_equal(design.matrix[:, design.names.index("extra__missing")], absent), "the missing-value flag was changed")
        require(result.status == "fitted", "the Elastic Net did not fit")

    def other_models_are_not_winsorized() -> None:
        extreme = planted(flagged_request(), (2022,))
        training, _ = extreme.data.split()
        old: dict[str, dict[str, Any]] = {
            "m1_ols": {"drop_dependent": True},
            "m3_mixed": {"forced": (extreme.cmi_reference,), "drop_dependent": True},
            "m4_boosting": {"forced": (extreme.cmi_reference,), "native_missing": True},
            "m5_spatial": {"forced": (extreme.cmi_reference,), "drop_dependent": True},
            "m6_fixed_effects": {"forced": (extreme.cmi_reference,), "drop_dependent": True},
        }
        for slot, arguments in old.items():
            features = extreme.features_for(slot)
            if slot == "m3_mixed":
                features = tuple(feature for feature in features if feature.name != "control_type_code")
            with libraries():
                before = FoldPreprocessor(features, **arguments).fit_transform(training.rows)
                after = suite._pipeline(extreme, slot, {}, False, features).named_steps["prepare"].fit_transform(training.rows)
            require(before.names == after.names and before.matrix.tobytes() == after.matrix.tobytes(), f"{slot}: the design matrix changed")
            raw = np.asarray([row["process"] for row in training.rows])
            unclipped = raw.max() if slot == "m4_boosting" else (raw.max() - raw.mean()) / raw.std()
            require(np.isclose(after.matrix[:, after.names.index("process")].max(), unclipped), f"{slot}: the planted extreme was clipped")

    def rq1_comparison_fits_process_measures_and_cmi_only() -> None:
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        process, cmi = wide.process_references[0], wide.cmi_reference
        seen: list[frozenset[str]] = []
        original = ElasticRegressor.fit

        def tracked(self: Any, design: Any, y: Any) -> Any:
            seen.append(frozenset(design.references))
            return original(self, design, y)

        with libraries(), patch.object(ElasticRegressor, "fit", tracked):
            output = suite.fit_model(wide, "m2")
        with libraries():
            reference = suite.fit_slot(replace(wide, feature_lists={**wide.feature_lists, "m2_elastic_net": (process, cmi)}), "m2_elastic_net")
        record = output.research["process_vs_intercept_cmi"]

        def rmse_of(result: Any) -> float:
            value = result.metrics["rmse"]
            return math.nan if value is None else value

        require(frozenset((process, cmi)) in seen, "no Elastic Net was fitted on the process measures and CMI alone")
        require(np.isclose(record["elastic_net_rmse"], rmse_of(reference)), "the comparison is not the process-and-CMI Elastic Net")
        require(record["status"] == "fitted" and list(record["elastic_net_references"]) == [process, cmi], f"the comparison names other columns: {record}")
        require(not np.isclose(record["elastic_net_rmse"], rmse_of(output.slots["m2_elastic_net"])), "the comparison is still the full Elastic Net")
        require(output.slots["m2_elastic_net"].status == "fitted", "the full Elastic Net of the run changed")

    def elastic_net_fits_each_fold_on_its_fitting_labels() -> None:
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        labels: list[Any] = []
        original = ElasticRegressor.fit

        def tracked(self: Any, design: Any, y: Any) -> Any:
            labels.append(np.array(y))
            return original(self, design, y)

        with libraries(), patch.object(ElasticRegressor, "fit", tracked):
            _, fits, _ = traced(lambda: suite.fit_slot(wide, "m2_elastic_net"))
        training, _ = wide.data.split()
        outcome = {row["spine_key"]: row[training.label] for row in training.rows}
        expected = [np.asarray([outcome[row["spine_key"]] for row in training.rows if row["spine_key"] in fit["keys"]]) for fit in fits]
        folds, options = len(fits) - 1, 4
        require(len(labels) == options * folds + 1, f"expected {options * folds + 1} estimator fits, got {len(labels)}")
        for call, seen in enumerate(labels):
            wanted = expected[-1] if call == len(labels) - 1 else expected[call % folds]
            require(seen.shape == wanted.shape and np.array_equal(seen, wanted), f"estimator fit {call} did not receive the labels of its fitting rows")

    def elastic_net_selects_the_lowest_validation_error() -> None:
        from scripts.training.models.common import seed_for
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        with libraries():
            result, fits, transforms = traced(lambda: suite.fit_slot(wide, "m2_elastic_net"))
            training, _ = wide.data.split()
            outcome = {row["spine_key"]: row[training.label] for row in training.rows}
            seed = seed_for(wide.config["master_seed"], "HAI_1", "m2_elastic_net")
            options, scores = [], []
            for alpha in wide.config["slots"]["m2_elastic_net"]["grid"]["alpha"]:
                for ratio in wide.config["slots"]["m2_elastic_net"]["grid"]["l1_ratio"]:
                    squared, count = 0.0, 0
                    for fit, (validation, design) in zip(fits[:-1], transforms, strict=False):
                        fitting_y = np.asarray([outcome[row["spine_key"]] for row in training.rows if row["spine_key"] in fit["keys"]])
                        validation_y = np.asarray([outcome[row["spine_key"]] for row in training.rows if row["spine_key"] in validation])
                        model = ElasticRegressor(alpha, ratio, (wide.cmi_reference,), seed).fit(fit["design"], fitting_y)
                        squared += float(np.sum((validation_y - np.asarray(model.predict(design))) ** 2))
                        count += len(validation_y)
                    options.append({"alpha": alpha, "l1_ratio": ratio})
                    scores.append(math.sqrt(squared / count))
        require(max(scores) > min(scores) * 1.001, f"the grid options do not differ in validation error: {scores}")
        require(result.details["selected_parameters"] == options[int(np.argmin(scores))], f"selected {result.details['selected_parameters']}, scores {scores}")

    def rq1_comparison_keeps_the_restricted_fits_status() -> None:
        from scripts.training.models.common import DeadlineExceeded, NotConverged, NotEstimable
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        restricted = frozenset((wide.process_references[0], wide.cmi_reference))
        original = ElasticRegressor.fit
        for error, status in (
            (NotConverged("slow path"), "not_converged"),
            (DeadlineExceeded("late"), "not_run"),
            (NotEstimable("singular design"), "not_estimable"),
        ):

            def failing(self: Any, design: Any, y: Any, error: Exception = error) -> Any:
                if frozenset(design.references) == restricted:
                    raise error
                return original(self, design, y)

            with libraries(), patch.object(ElasticRegressor, "fit", failing):
                output = suite.fit_model(wide, "m2")
            record = output.research["process_vs_intercept_cmi"]
            require(record["status"] == status and record.get("reason"), f"a {status} restricted fit was reported as {record}")
            require(status == "not_run" or str(error) in record["reason"], f"the reason of the {status} restricted fit was lost: {record}")
            require(output.slots["m2_elastic_net"].status == "fitted", "the full Elastic Net failed with the restricted one")

    def elastic_every_option_failing_keeps_the_option_reasons() -> None:
        """Every grid option fails in the tuning folds, so the final fit never runs: the result still carries each option's status and reason."""
        from scripts.training.models.common import NotConverged, NotEstimable
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        options = suite._grid(wide.config["slots"]["m2_elastic_net"]["grid"])
        for error, status in ((NotConverged("slow path"), "not_converged"), (NotEstimable("singular design"), "not_estimable")):

            def failing(self: Any, design: Any, y: Any, error: Exception = error) -> Any:
                raise error

            with libraries(), patch.object(ElasticRegressor, "fit", failing):
                result = suite.fit_slot(wide, "m2_elastic_net")
            require(result.status == status, f"every {status} option was reported as {result.status}: {result.reason}")
            tuning = result.details.get("tuning", [])
            require(len(tuning) == len(options), f"the {status} failure lost the tuning audit: {result.details}")
            require(all(record["status"] == status and str(error) in record["reason"] for record in tuning), f"an option lost its reason: {tuning}")
            require([record["parameters"] for record in tuning] == list(options), f"the options are not recorded in order: {tuning}")

    def rq1_comparison_runs_after_a_failed_full_fit() -> None:
        wide = flagged_request()
        full = tuple(reference for reference in wide.feature_lists["m2_elastic_net"] if reference != wide.cmi_reference)
        broken = replace(wide, feature_lists={**wide.feature_lists, "m2_elastic_net": full})
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            single = suite.fit_model(broken, "m2")
            every = suite.fit_models(replace(broken, deadline=Deadline.after(60)))
        for name, output in (("the m2 run", single), ("the six-model run", every)):
            require(output.slots["m2_elastic_net"].status == "not_estimable", f"{name}: the full Elastic Net should fail without forced CMI")
            record = output.research["process_vs_intercept_cmi"]
            require(record["status"] == "fitted" and "elastic_net_rmse" in record, f"{name}: RQ1 was skipped after the full fit failed: {record}")

    def rq1_baseline_clips_cmi_at_the_same_bounds() -> None:
        quiet = noise_process_request()
        with libraries():
            record, fits, transforms = traced(lambda: suite.process_cmi_comparison(quiet))
        require(record["status"] == "fitted", f"the comparison did not fit: {record}")
        training, holdout = quiet.data.split()
        observed = np.asarray([row["cmi"] for row in training.rows])
        low, high = np.percentile(observed, (1, 99))
        clipped = np.clip(observed, low, high)
        center, scale = float(clipped.mean()), float(clipped.std())
        require(observed.max() == 1.0e4 and high < 100, "the fixture has no extreme CMI to clip")
        elastic_train, baseline_train = fits[-2]["design"], fits[-1]["design"]
        elastic_holdout, baseline_holdout = transforms[-2][1], transforms[-1][1]
        require(set(fits[-2]["keys"]) == set(training.keys) == set(fits[-1]["keys"]), "the two sides did not fit CMI on the same training rows")
        expected_train = (clipped - center) / scale
        expected_holdout = (np.clip([row["cmi"] for row in holdout.rows], low, high) - center) / scale
        for name, design, expected in (
            ("elastic net training", elastic_train, expected_train),
            ("baseline training", baseline_train, expected_train),
            ("elastic net holdout", elastic_holdout, expected_holdout),
            ("baseline holdout", baseline_holdout, expected_holdout),
        ):
            require(
                np.allclose(design.matrix[:, design.names.index("cmi")], expected), f"the {name} CMI column is not the training-bounds clip of the CMI values"
            )
        require(
            np.array_equal(elastic_train.matrix[:, elastic_train.names.index("cmi")], baseline_train.matrix[:, baseline_train.names.index("cmi")]),
            "the training CMI columns differ",
        )
        require(abs(record["rmse_improvement"]) < 1e-6, f"with no process signal and equal CMI the two sides should score alike: {record['rmse_improvement']}")
        clipping = record["cmi_clipping"]
        require(
            clipping["both_sides"] is True
            and clipping["learned_on"] == "training_rows"
            and np.isclose(clipping["lower"], low)
            and np.isclose(clipping["upper"], high),
            f"the record does not state the bounds: {clipping}",
        )

    def other_intercept_cmi_models_keep_raw_cmi() -> None:
        quiet = noise_process_request()
        training, holdout = quiet.data.split()
        raw = np.asarray([row["cmi"] for row in training.rows])
        slope, intercept = np.polyfit(raw, training.y, 1)
        expected = intercept + slope * np.asarray([row["cmi"] for row in holdout.rows])
        with libraries():
            predicted = research_tests.intercept_cmi_predictions(quiet)
        require(np.allclose(predicted, expected, atol=1e-6), "the shared intercept-plus-CMI helper no longer fits the raw CMI")

    def rq1_result_always_states_the_cmi_clipping() -> None:
        from scripts.training.models.common import DeadlineExceeded, NotConverged, NotEstimable
        from scripts.training.models.elastic import ElasticRegressor

        wide = flagged_request()
        restricted = frozenset((wide.process_references[0], wide.cmi_reference))
        original = ElasticRegressor.fit

        def stated(record: Any, status: str, label: str) -> None:
            clipping = record.get("cmi_clipping")
            require(record["status"] == status and record.get("reason"), f"{label}: the refusal lost its status or reason: {record}")
            require(isinstance(clipping, dict), f"{label}: the {status} RQ1 result has no cmi_clipping record: {record}")
            require(clipping["both_sides"] is False and clipping["learned_on"] is None, f"{label}: a refusal claims verified bounds: {clipping}")
            require(clipping["lower"] is None and clipping["upper"] is None, f"{label}: a refusal states bounds: {clipping}")
            require(isinstance(clipping.get("reason"), str) and clipping["reason"], f"{label}: the record does not say why there are no bounds: {clipping}")

        for error, status in (
            (NotConverged("slow path"), "not_converged"),
            (DeadlineExceeded("late"), "not_run"),
            (NotEstimable("singular design"), "not_estimable"),
        ):

            def failing(self: Any, design: Any, y: Any, error: Exception = error) -> Any:
                if frozenset(design.references) == restricted:
                    raise error
                return original(self, design, y)

            with libraries(), patch.object(ElasticRegressor, "fit", failing):
                stated(suite.fit_model(wide, "m2").research["process_vs_intercept_cmi"], status, f"restricted fit {status}")
        with libraries():
            stated(suite.fit_model(replace(wide, process_references=()), "m2").research["process_vs_intercept_cmi"], "not_estimable", "no process measure")
            flat = Dataset(tuple(dict(row, cmi=1.0) for row in wide.data.rows), wide.data.features, "HAI_1")
            stated(suite.fit_model(replace(wide, data=flat), "m2").research["process_vs_intercept_cmi"], "not_estimable", "constant CMI")
        real = research_tests.intercept_cmi_fit

        def shifted(request: Any, winsorize: bool = False) -> Any:
            predictions, transform = real(request, winsorize)
            transform.bounds_ = {name: (low + 1.0, high) for name, (low, high) in transform.bounds_.items()}
            return predictions, transform

        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin), patch.object(research_tests, "intercept_cmi_fit", shifted):
            stated(suite.fit_model(wide, "m2").research["process_vs_intercept_cmi"], "not_estimable", "different bounds")
            every = suite.fit_models(replace(wide, deadline=Deadline.after(60)))
        stated(every.research["process_vs_intercept_cmi"], "not_estimable", "different bounds in the six-model run")
        with libraries():
            fitted = suite.fit_model(wide, "m2").research["process_vs_intercept_cmi"]
        require(fitted["status"] == "fitted" and fitted["cmi_clipping"]["both_sides"] is True, f"the fitted record lost its clipping record: {fitted}")

    def rq1_comparison_columns_in_the_real_lists() -> None:
        from scripts.training import job_inputs

        root = Path(__file__).resolve().parents[2]
        lists, known = job_inputs.feature_lists(root, "m2"), job_inputs.catalog(root)
        names = sorted({reference.split(":", 1)[1] for items in lists.values() for reference in items})
        values = {reference.split(":", 1)[1]: "a" if feature.kind == "category" else 1.0 for reference, feature in known.items()}
        rows = [
            {"spine_key": f"{990000 + hospital}:{year}", "ccn": str(990000 + hospital), "window_year": year, "hai_1__sir__number": 1.0}
            | {name: values[name] for name in names}
            for hospital in range(4)
            for year in (2022, 2023)
        ]
        built = job_inputs.model_request("HAI_1", rows, (), job_inputs.config_of(root), 60.0, root, "m2")
        references = suite.process_cmi_references(built)
        earlier = set(json.loads((root / "config/training/earlier_outcomes.json").read_text())["controls"])
        process = [
            reference
            for reference in json.loads((root / "config/training/feature_lists/m1_ols.json").read_text())["references"]
            if known[reference].family == "care_compare"
        ]
        require(references == (*process, built.cmi_reference), "the comparison columns are not the Care Compare process measures plus CMI")
        require(
            not any(known[reference].control.split(".", 1)[0] in earlier or reference.startswith("feature_matrix_history") for reference in references),
            "an earlier outcome is in the comparison",
        )

    # The published columns of the four controls that the source registry closed or keeps for linkage only.
    not_predictors = (
        ("feature_matrix_hospital:c043__none__number", "double", "C043"),
        ("feature_matrix_hospital:c118__none__number", "double", "C118"),
        ("feature_matrix_operations:c074__value__category", "varchar", "C074"),
        ("feature_matrix_operations:l005__value__category", "varchar", "L005"),
        ("feature_matrix_operations:l005__value__number", "double", "L005"),
    )

    def real_requests_leave_the_non_predictors_out() -> None:
        from scripts.training import job_inputs

        root = Path(__file__).resolve().parents[2]
        known = job_inputs.catalog(root)
        values = {reference.split(":", 1)[1]: "a" if feature.kind == "category" else 1.0 for reference, feature in known.items()}
        left_out = {reference for reference, _, _ in not_predictors}
        for model, slot in MODEL_SLOT.items():
            lists = job_inputs.feature_lists(root, model)
            names = sorted({reference.split(":", 1)[1] for items in lists.values() for reference in items})
            rows = [
                {"spine_key": f"{990000 + hospital}:{year}", "ccn": str(990000 + hospital), "window_year": year, "hai_1__sir__number": 1.0}
                | {name: values[name] for name in names}
                for hospital in range(4)
                for year in (2022, 2023)
            ]
            built = job_inputs.model_request("HAI_1", rows, (), job_inputs.config_of(root), 60.0, root, model)
            require(set(built.feature_lists) == set(lists), f"{model} lost a feature list")
            for name, listed in lists.items():
                used = [feature.reference for feature in built.features_for(name)]
                require(not left_out.intersection(used), f"{name} still uses {sorted(left_out.intersection(used))}")
                require(used == [reference for reference in listed if reference not in left_out], f"{name} lost another predictor or its order")
            if model != "m1":
                require(left_out.issubset(lists[slot]), f"the committed list of {slot} no longer holds the published columns")

    def no_fit_uses_a_non_predictor() -> None:
        """Every slot fits through the job's own request path, from lists that hold the four controls, and nothing of its record names one."""
        from scripts.training import bundle, job_inputs

        forced = req.cmi_reference
        columns = [(feature.reference, "double", feature.control, feature.family) for feature in req.data.features]
        columns += [(reference, kind, control, "hospital") for reference, kind, control in not_predictors]
        listed = [reference for reference, *_ in columns]
        tables: dict[str, Any] = {}
        for reference, kind, control, family in columns:
            view, name = reference.split(":", 1)
            column = {"name": name, "view": view, "role": "predictor", "type": kind, "pivot": {"match": {"measure_control": control} if control else {}}}
            tables.setdefault(view, {"family": family, "columns": []})["columns"].append(column)
        rows = []
        for index, row in enumerate(req.data.rows):
            added = {
                reference.split(":", 1)[1]: "ab"[index % 7 // 4] if kind == "varchar" else float(np.sin((place + 2) * index))
                for place, (reference, kind, _) in enumerate(not_predictors)
            }
            rows.append({**row, **added})
        config = {**req.config, "slots": {**req.config["slots"], "m2_elastic_net": {**req.config["slots"]["m2_elastic_net"], "forced_references": [forced]}}}
        planted_names = {reference.split(":", 1)[1] for reference, _, _ in not_predictors}
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "config/training/feature_lists").mkdir(parents=True)
            (root / "data_contracts/features").mkdir(parents=True)
            (root / "data_contracts/features/feature_schema.json").write_text(json.dumps({"schema": 1, "tables": tables}))
            for slot in (*MODEL_SLOT.values(), "rq4_reduced"):
                (root / f"config/training/feature_lists/{slot}.json").write_text(json.dumps({"references": listed}))
            for model, slot in MODEL_SLOT.items():
                built = job_inputs.model_request("HAI_1", rows, (), config, 60.0, root, model)
                for name in built.feature_lists:
                    kept = [feature.name for feature in built.features_for(name)]
                    require(kept == ["process", "cmi", "extra"], f"the {name} list of {model} holds {kept}")
                fitted = fitted_model_suite(model, built)
                result = fitted.slots[slot]
                require(result.status == "fitted", f"{model} did not fit: {result.reason}")
                require("feature_matrix_hospital:extra" in result.details["used_references"], f"{model} lost a predictor")
                record = json.dumps([result.details, bundle.feature_list_document(fitted), fitted.to_result()], default=str)
                named = sorted(name for name in planted_names if name in record)
                require(not named, f"the record of {model} names {named}")

    def complete_suite() -> None:
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(req)
            again = suite.fit_models(replace(req, deadline=Deadline.after(60)))
        require(set(output.slots) == set(SLOTS), "model result must contain six slots")
        for slot, result in output.slots.items():
            require(result.status in ("fitted", "not_converged", "not_estimable", "not_run"), "unrecognized model status")
            if result.status == "fitted":
                require(len(result.predictions) == 48, f"{slot} changed the holdout row set")
                require(set(result.metrics) >= {"rmse", "mae", "r2"}, "holdout metrics missing")
            else:
                require(bool(result.reason), "failed or omitted model lacks a reason")
        require(output.selected in SLOTS and output.candidate in ("m1_ols", "m2_elastic_net", "m4_boosting"), "selection or registration contract failed")
        require(output.to_result() == again.to_result(), "same synthetic input changed the reproducibility payload")
        require(output.shap["status"] == "fitted", "tree attribution did not run")
        require(
            bool(output.to_result()["p_values"]) and all(isinstance(value, float) and 0 <= value <= 1 for value in output.to_result()["p_values"].values()),
            "p-value bundle field contains nonnumeric results",
        )
        require(
            output.research["joint_process"]["status"] == "fitted" and output.research["joint_process"]["f_statistic"] > 5,
            "joint process test missed the planted effect",
        )
        require(output.research["ownership"]["icc"] > 0 and output.research["ownership"]["reml"] is False, "ownership inference contract failed")
        tree = output.slots["m4_boosting"]
        require(
            tree.pipeline.named_steps["model"].native_.parameters["random_state"] == seed_for(42, "HAI_1", "m4_boosting"),
            "tree passed another seed to its native estimator",
        )
        require(tree.pipeline.named_steps["model"].native_.parameters["n_jobs"] == 1, "tree ignored its thread allocation")
        require(tree.details["forest_check"]["registrable"] is False, "forest check became registrable")
        require(output.slots["m2_elastic_net"].details["grid_edge"] is True, "Elastic Net grid edge was hidden")
        with libraries() as replacements, patch.object(panel, "native_fits", side_effect=panel_standin):
            original = replacements["esda"].Moran

            def significant(*args: Any, **kwargs: Any) -> Any:
                statistic = original(*args, **kwargs)
                statistic.p_sim = 0.001
                return statistic

            replacements["esda"].Moran = significant
            for number in range(1, 7):
                label = f"hai_{number}__sir__number"
                rows = tuple({(label if name == req.data.label else name): value for name, value in row.items()} for row in req.data.rows)
                expanded = suite.fit_models(replace(req, data=Dataset(rows, req.data.features, f"HAI_{number}"), deadline=Deadline.after(60)))
                require(
                    all(result.status == "fitted" for result in expanded.slots.values()), "a six-type spatial-gated caller did not exercise all model bodies"
                )
                spatial_result = expanded.slots["m5_spatial"]
                _, holdout = expanded.request.data.split()
                design = spatial_result.pipeline.named_steps["prepare"].transform(holdout.rows)
                estimator = spatial_result.pipeline.named_steps["model"]
                weights = spatial.build_weights(holdout.rows, ()).native().full()[0]
                fixed = np.column_stack((np.ones(len(design.matrix)), design.matrix)) @ estimator.coefficients_
                expected = np.linalg.solve(np.eye(len(fixed)) - estimator.spatial_parameter_ * weights, fixed)
                require(np.allclose(spatial_result.predictions, expected), "spatial prediction used another graph or outcome values")
            replacements["spreg"].OLS = lm_tests((1.0, 0.4), (12.0, 0.001), (0.2, 0.7), (10.0, 0.002))
            error_suite = suite.fit_models(replace(req, deadline=Deadline.after(60)))
            spatial_result = error_suite.slots["m5_spatial"]
            require(spatial_result.status == "fitted" and spatial_result.details["kind"] == "error", "LM diagnostics did not choose the error model")
            _, holdout = req.data.split()
            design = spatial_result.pipeline.named_steps["prepare"].transform(holdout.rows)
            expected = np.column_stack((np.ones(len(design.matrix)), design.matrix)) @ spatial_result.pipeline.named_steps["model"].coefficients_
            require(np.allclose(spatial_result.predictions, expected), "spatial error prediction used holdout residuals")
            replacements["spreg"].OLS = lm_tests((30.0, 0.001), (29.0, 0.001), (10.0, 0.01), (9.0, 0.02))
            ambiguous = suite.fit_models(replace(req, deadline=Deadline.after(60))).slots["m5_spatial"]
            require(ambiguous.status == "fitted" and ambiguous.details["kind"] == "lag", "both significant LM tests did not choose the larger statistic")
        group = Feature("feature_matrix_hospital_window:provider_subtype_code", "category", "", "hospital_window")
        lists = {**req.feature_lists, "m3_mixed": (*req.feature_lists["m3_mixed"], group.reference)}
        with libraries():
            overlap = suite.fit_slot(
                replace(
                    req,
                    data=replace(
                        req.data,
                        rows=tuple(dict(row, provider_subtype_code=row["control_type_code"]) for row in req.data.rows),
                        features=(*req.data.features, group),
                    ),
                    feature_lists=lists,
                ),
                "m3_mixed",
            )
        require(overlap.status == "not_converged" and "fixed" in overlap.reason, "ownership fixed effects hid an unidentified random intercept")
        with libraries() as replacements:
            elastic = replacements["sklearn.linear_model"].ElasticNet
            original_elastic = elastic.fit

            def no_elastic_convergence(self: Any, *args: Any, **kwargs: Any) -> Any:
                fitted = original_elastic(self, *args, **kwargs)
                fitted.n_iter_ = 10000
                return fitted

            with patch.object(elastic, "fit", no_elastic_convergence):
                failed_elastic = suite.fit_slot(req, "m2_elastic_net")
            require(failed_elastic.status == "not_converged", "tuning hid Elastic Net nonconvergence")
            mixed = replacements["statsmodels.api"].MixedLM
            original_mixed = mixed.fit

            def no_mixed_convergence(self: Any, **kwargs: Any) -> Any:
                fitted = original_mixed(self, **kwargs)
                fitted.converged = False
                return fitted

            with patch.object(mixed, "fit", no_mixed_convergence):
                failed_mixed = suite.fit_slot(req, "m3_mixed")
            require(failed_mixed.status == "not_converged", "mixed-model nonconvergence was ignored")
            constant = replace(
                req.data,
                rows=tuple(
                    dict(row, process=float(int(row["ccn"]) % 7), cmi=float(int(row["ccn"]) % 9), extra=float(int(row["ccn"]) % 11)) for row in req.data.rows
                ),
            )
            failed_panel = suite.fit_slot(replace(req, data=constant), "m6_fixed_effects")
            require(failed_panel.status == "not_estimable" and "absorbed" in failed_panel.reason, "absorbed panel columns were hidden")

    def collinear_ols() -> None:
        data = replace(req.data, rows=tuple(dict(row, extra=row["process"]) for row in req.data.rows))
        changed = replace(req, data=data, feature_lists={**req.feature_lists, "m1_ols": tuple(feature.reference for feature in data.features)})
        with libraries():
            result = suite.fit_slot(changed, "m1_ols")
        require(
            result.status == "fitted" and [entry["name"] for entry in result.details["dependent_columns"]] == ["extra"],
            "collinear OLS did not drop and record the duplicate column",
        )
        training, _ = changed.data.split()
        design = FoldPreprocessor(changed.features_for("m1_ols")).fit_transform(training.rows)
        with libraries():
            rejects(lambda: OLSRegressor().fit(design, training.y), "rank")

    def dependent_request() -> Any:
        """The base panel plus an exact duplicate, an exact sum and a category level that mirrors a missing-value flag."""
        rows = []
        for row in req.data.rows:
            gap = int(row["ccn"]) % 16 == 0 and row["window_year"] % 2 == 0
            rows.append(
                dict(
                    row,
                    copy=row["process"],
                    total=row["process"] + row["extra"],
                    sparse=None if gap else row["extra"] * 0.5 + row["cmi"],
                    kind="gap" if gap else "full",
                )
            )
        added = (
            Feature("feature_matrix_county_context:copy", "number", "C177.01", "county_context"),
            Feature("feature_matrix_county_context:total", "number", "C177", "county_context"),
            Feature("feature_matrix_county_context:sparse", "number", "C200", "county_context"),
            Feature("feature_matrix_county_context:kind", "category", "C201", "county_context"),
        )
        features = (*req.data.features, *added)
        references = tuple(feature.reference for feature in features)
        lists = {**req.feature_lists, **{slot: references for slot in SLOTS if slot not in ("m1_ols", "rq4_reduced")}}
        return replace(req, data=Dataset(tuple(rows), features, "HAI_1"), feature_lists=lists)

    def dependent_columns_dropped_and_recorded() -> None:
        changed = dependent_request()
        for slot in ("m3_mixed", "m5_spatial", "m6_fixed_effects"):
            panel_slot = slot == "m6_fixed_effects"
            expected = {"copy", "total", "sparse"} if panel_slot else {"copy", "total", "kind__category_1"}
            with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
                result = suite.fit_slot(changed, slot)
            require(result.status == "fitted", f"{slot} with dependent columns is {result.status}: {result.reason}")
            dropped = {entry["name"] for entry in result.details["dependent_columns"]}
            require(dropped == expected, f"{slot} dropped {sorted(dropped)}, not the duplicate, the sum and the mirrored category level")
            require(result.details["dependent_column_count"] == len(expected), f"{slot} dependent column count is wrong")
            kinds = {entry["name"]: entry["kind"] for entry in result.details["dependent_columns"]}
            require(
                kinds
                == (
                    {"copy": "value", "total": "value", "sparse": "value"}
                    if panel_slot
                    else {"copy": "value", "total": "value", "kind__category_1": "category_level"}
                ),
                f"{slot} dependent column kinds are wrong",
            )
            names = result.pipeline.named_steps["prepare"].transform(changed.data.split()[1].rows).names
            kept = {"process", "extra", "cmi"} if panel_slot else {"process", "extra", "cmi", "sparse__missing"}
            require(not expected & set(names) and kept <= set(names), f"{slot} holdout design kept a dropped column")
            require(not panel_slot or not any(name.endswith("__missing") for name in names), "the panel design kept a missing-value flag")
            folds = [record for attempt in result.details["tuning"] for record in attempt.get("folds", [])]
            require(all("dependent_columns" in record for record in folds), f"{slot} tuning folds do not record their dependent columns")
        with libraries():
            nested = research_tests.nested_comparison(changed)
        require(nested["status"] == "fitted", "nested comparison with dependent columns did not fit")
        require({entry["name"] for entry in nested["dependent_columns"]} == {"copy", "total", "kind__category_1"}, "nested comparison dropped other columns")
        require(nested["reduced_references_fitted"] == sorted(changed.feature_lists["rq4_reduced"]), "nested comparison dropped a reduced-list column")

    def dependent_step_uses_fitting_rows_only() -> None:
        with libraries():
            dependent_step_on_rows(dependent_request())

    def dependent_step_on_rows(changed: Any) -> None:
        training, holdout = changed.data.split()
        features = changed.features_for("m3_mixed")
        transform = FoldPreprocessor(features, forced=(changed.cmi_reference,), drop_dependent=True)
        transform.fit_transform(training.rows)
        shifted = tuple(dict(row, copy=row["process"] + 1.0 + index % 3) for index, row in enumerate(holdout.rows))
        require("copy" not in transform.transform(shifted).names, "a column dropped on the fitting rows came back on other rows")
        independent = tuple(dict(row, copy=row["process"] * (1 + index % 2)) for index, row in enumerate(training.rows))
        fresh = FoldPreprocessor(features, forced=(changed.cmi_reference,), drop_dependent=True)
        fresh.fit_transform(independent)
        require("copy" not in {entry["name"] for entry in fresh.dependent_records_}, "the step dropped a column that is independent on the fitting rows")
        require("copy" in fresh.transform(holdout.rows).names, "a duplicate only in the holdout rows changed the fitted design")
        plain = FoldPreprocessor(features, forced=(changed.cmi_reference,))
        require("copy" in plain.fit_transform(training.rows).names, "the step ran on a model that did not ask for it")

    def wide_design_is_refused_not_raised() -> None:
        """A fitting matrix with no more rows than columns (intercept included) is reduced and refused, not indexed past its QR diagonal."""
        from scripts.training.models.common import full_rank, with_intercept

        def prepared_wide(rows: list[dict[str, float]], names: tuple[str, ...]) -> Any:
            transform = FoldPreprocessor(tuple(Feature(f"v:{name}", "number") for name in names), drop_dependent=True)
            try:
                with libraries():
                    return transform, transform.fit_transform(rows)
            except IndexError as error:
                raise AssertionError(f"the dependence step indexed past the QR diagonal of a wide design: {error}") from error

        square = [{"a": 1.0, "b": 2.0, "c": 0.5}, {"a": 2.0, "b": 1.0, "c": 3.0}, {"a": 4.0, "b": 0.0, "c": 1.0}]
        _, design = prepared_wide(square, ("a", "b", "c"))
        require(len(design.names) + 1 <= len(square), "the kept columns and the intercept exceed the rank of three rows")
        with libraries():
            rejects(lambda: full_rank(with_intercept(design.matrix)), "residual degrees of freedom")
        rows = [{"a": a, "copy": a, "b": b, "c": c} for a, b, c in ((1.0, 2.0, 0.5), (2.0, 1.0, 3.0), (4.0, 0.0, 1.0), (3.0, 5.0, 2.0))]
        transform, design = prepared_wide(rows, ("a", "copy", "b", "c"))
        dropped = [entry["name"] for entry in transform.dependent_records_]
        require(dropped == ["copy"], f"a wide design dropped {dropped}, not only the duplicate column")
        require(design.names == ("a", "b", "c"), f"a wide design kept {design.names}")

    def forced_elastic() -> None:
        from scripts.training.models.elastic import ElasticRegressor

        training, _ = req.data.split()
        design = prepared.fit_transform(training.rows)
        forced = design.references.index(req.cmi_reference)
        y = 7 + 2 * design.matrix[:, forced]
        with libraries():
            model = ElasticRegressor(100000.0, 0.5, (req.cmi_reference,), 73).fit(design, y)
        require(np.allclose(model.predict(design), y, atol=1e-9), "forced CMI was penalized")
        rows = tuple(dict(row, cmi=None, process=None) if int(row["ccn"]) % 6 == 0 else dict(row) for row in training.rows)
        median = float(np.median([row["cmi"] for row in rows if row["cmi"] is not None]))
        observed = np.asarray([7 + 2 * (median if row["cmi"] is None else row["cmi"]) + 3 * (row["cmi"] is None) for row in rows])
        design = FoldPreprocessor(training.features, forced=(req.cmi_reference,)).fit_transform(rows)
        with libraries():
            model = ElasticRegressor(100000.0, 0.5, (req.cmi_reference,), 73).fit(design, observed)
        require(np.allclose(model.predict(design), observed, atol=1e-9), "aliased forced CMI indicator was penalized")

    def ownership_singleton() -> None:
        changed = replace(req.data, rows=tuple(dict(row, control_type_code=row["ccn"]) for row in req.data.rows))
        with libraries():
            result = suite.fit_slot(replace(req, data=changed), "m3_mixed")
        require(result.status == "not_converged" and "hospital" in result.reason, "singleton ownership group was accepted")

    def tied_selection() -> None:
        from scripts.training.models.common import SlotResult

        rows = {slot: SlotResult(slot, "fitted", predictions=(1.0,), metrics={"rmse": 1.0}) for slot in SLOTS}
        require(suite.select(rows) == "m1_ols", "slot order must break equal RMSE")
        rows["m1_ols"] = SlotResult("m1_ols", "not_estimable", "rank", metrics={"rmse": 0.0})
        require(suite.select(rows) == "m2_elastic_net", "failed slot won selection")
        rows["m3_mixed"].metrics["rmse"] = 0.1
        require(suite.select(rows, registrable=True) == "m2_elastic_net", "research model became registrable")

    def expired() -> None:
        rejects(lambda: suite.fit_models(replace(req, deadline=Deadline(0.0))), "deadline")

    def nested_gain() -> None:
        with libraries():
            result = research_tests.nested_comparison(req)
        require(result["status"] == "fitted" and result["f_statistic"] > 50, "nested test missed the planted gain")
        require(result["rmse_improvement"] > 0.1 and result["interval"][0] > 0, "paired bootstrap missed the planted gain")
        require(result["bootstrap"]["unit"] == "hospital" and result["bootstrap"]["draws"] == 99, "bootstrap contract missing")

    def nested_invalid() -> None:
        changed = replace(req, feature_lists={**req.feature_lists, "rq4_reduced": ("v:missing",)})
        with libraries():
            rejects(lambda: research_tests.nested_comparison(changed), "nested")
        changed = replace(req, feature_lists={**req.feature_lists, "rq4_reduced": (req.cmi_reference,)})
        with libraries():
            rejects(lambda: research_tests.nested_comparison(changed), "CMS-only")

    def regularized_sides() -> dict[str, Any]:
        with libraries():
            fitted = suite.fit_model(req, "m2")
        return {name: dict(side) for name, side in fitted.sides.items() if name.startswith("rq4_regularized")}

    def rq4_regularized_sides_share_rows_folds_and_grid() -> None:
        with libraries():
            fitted = suite.fit_model(req, "m2")
        sides = {name: side for name, side in fitted.sides.items() if name.startswith("rq4_regularized")}
        require(set(sides) == {"rq4_regularized_reduced", "rq4_regularized_full"}, f"the m2 run holds the sides {sorted(fitted.sides)}")
        reduced, full = sides["rq4_regularized_reduced"], sides["rq4_regularized_full"]
        require(reduced["status"] == "fitted" and full["status"] == "fitted", f"a regularized side did not fit: {reduced.get('reason')} {full.get('reason')}")
        training, holdout = req.data.split()
        for side in (reduced, full):
            require(side["training_rows"] == len(training.rows) and [row["spine_key"] for row in side["holdout"]] == list(holdout.keys), "side rows differ")
            require(side["tuning_grid"] == req.config["slots"]["m2_elastic_net"]["grid"], f"the side tuned on {side['tuning_grid']}")
        require(reduced["tuning_folds"] == full["tuning_folds"] and full["tuning_folds"], "the two sides tuned on other folds or none")
        require(reduced["references"] == list(req.feature_lists["rq4_reduced"]), f"the reduced side fitted {reduced['references']}")
        require(reduced["forced_unpenalized"] == [] and full["forced_unpenalized"] == [req.cmi_reference], "CMI must be forced on the full side only")
        slot = fitted.slots["m2_elastic_net"]
        require(full["selected_parameters"] == slot.details["selected_parameters"], "the full side is not the m2 fit")
        require(
            np.allclose([row["predicted"] for row in full["holdout"]], slot.predictions) and all(set(row) >= {"ccn", "observed"} for row in full["holdout"]),
            "the full side holds other predictions than the m2 fit",
        )

    def rq4_regularized_comparison_refuses_mismatches() -> None:
        sides = regularized_sides()
        reduced, full = sides["rq4_regularized_reduced"], sides["rq4_regularized_full"]
        settings = req.config["bootstrap"]["nested_comparison"]
        seed = seed_for(req.config["master_seed"], req.data.hai_type, "nested_bootstrap")

        def compare(left: dict[str, Any], right: dict[str, Any]) -> dict[str, Any]:
            return research_tests.rq4_regularized_compare(left, right, settings, seed, Deadline.after(20))

        record = compare(reduced, full)
        require(record["status"] == "fitted" and record["comparison"] == "regularized_nested", f"the regularized comparison read {record}")
        require(record["reduced_model"] == "elastic_net_cms_only" and record["full_model"] == "elastic_net_all_sources", "the result is not labeled")
        require(np.isclose(record["rmse_improvement"], record["reduced_rmse"] - record["full_rmse"]), "the improvement is not reduced minus full")
        paired = research_tests.improvement_interval(
            np.asarray([row["observed"] for row in reduced["holdout"]]),
            np.asarray([row["predicted"] for row in reduced["holdout"]]),
            np.asarray([row["predicted"] for row in full["holdout"]]),
            tuple(row["ccn"] for row in reduced["holdout"]),
            settings["draws"],
            seed,
            settings["confidence_level"],
            Deadline.after(20),
        )
        require(
            record["interval"] == paired["interval"] and record["bootstrap"] == paired["bootstrap"],
            "the interval is not the planned test's paired hospital bootstrap",
        )
        require(record["reduced_selected"] == reduced["selected_parameters"] and record["full_selected"] == full["selected_parameters"], "tuning not recorded")
        rows = "other training rows or other holdout windows"
        rejects(lambda: compare(reduced, {**full, "training_rows": full["training_rows"] + 1}), rows)
        rejects(lambda: compare(reduced, {**full, "holdout": full["holdout"][1:]}), rows)
        rejects(lambda: compare(reduced, {**full, "holdout": [{**row, "observed": row["observed"] + 1} for row in full["holdout"]]}), rows)
        swapped = [{**full["holdout"][0], "spine_key": "000000:1999"}, *full["holdout"][1:]]
        require(len(swapped) == len(full["holdout"]), "the key case changed the row count")
        rejects(lambda: compare(reduced, {**full, "holdout": swapped}), rows)
        moved = {**reduced, "holdout": [{**reduced["holdout"][0], "ccn": "000000"}, *reduced["holdout"][1:]]}
        rejects(lambda: compare(moved, full), "other hospital IDs")
        moved = {**full, "holdout": [{**full["holdout"][0], "ccn": "000000"}, *full["holdout"][1:]]}
        rejects(lambda: compare(reduced, moved), "other hospital IDs")
        tuning = "another tuning grid or other tuning folds"
        rejects(lambda: compare(reduced, {**full, "tuning_grid": {"alpha": [0.5], "l1_ratio": [0.5]}}), tuning)
        rejects(lambda: compare(reduced, {**full, "tuning_folds": full["tuning_folds"][1:]}), tuning)
        skipped = compare({"status": "not_estimable", "reason": "no fold"}, full)
        require(
            skipped == {"status": "not_estimable", "reason": "reduced side not_estimable: no fold, full side fitted", "reason_code": "side_not_fitted"},
            f"unfitted side read {skipped}",
        )
        extra = compare(reduced, {**full, "references": [*reduced["references"][1:]]})
        require(extra["status"] == "not_estimable" and "reduced" in extra["reason"], f"reduced list outside the full list read {extra}")

    def nested_no_gain() -> None:
        rng = np.random.default_rng(199)
        data = replace(
            req.data,
            rows=tuple(dict(row, hai_1__sir__number=3 + 0.4 * row["process"] + float(rng.normal(scale=0.1))) for row in req.data.rows),
        )
        with libraries():
            result = research_tests.nested_comparison(replace(req, data=data))
        require(result["interval"][0] <= 0 <= result["interval"][1], "nested no-gain interval excludes zero")

    def spatial_order_and_islands() -> None:
        _, holdout = req.data.split()
        graph = spatial.build_weights(holdout.rows, ())
        require(graph.keys == tuple(row["spine_key"] for row in holdout.rows), "weights reordered hospital keys")
        require(not graph.islands, "same-county neighbors were missed")
        isolated = (*holdout.rows[:-1], dict(holdout.rows[-1], county_fips="99999"))
        graph = spatial.build_weights(isolated, ())
        require(len(graph.islands) == 1, "island count is wrong")
        with libraries():
            rejects(lambda: spatial.moran_test(np.arange(48, dtype=float), tuple(reversed(graph.keys)), graph, 42, 99, Deadline.after(10)), "order")

    def moran_signal() -> None:
        _, holdout = req.data.split()
        graph = spatial.build_weights(holdout.rows, ())
        signal = np.asarray([int(row["county_fips"]) % 2 for row in holdout.rows], dtype=float)
        with libraries() as replacements:
            original = replacements["esda"].Moran

            def seeded(*args: Any, **kwargs: Any) -> Any:
                require(
                    np.array_equal(np.random.get_state()[1], np.random.RandomState(731).get_state()[1]),
                    "global NumPy seed was not set immediately before Moran",
                )
                return original(*args, **kwargs)

            replacements["esda"].Moran = seeded
            first = spatial.moran_test(signal, graph.keys, graph, 731, 99, Deadline.after(10))
            second = spatial.moran_test(signal, graph.keys, graph, 731, 99, Deadline.after(10))
        require(first == second and first["p_value_name"] == "p_sim", "Moran permutations were not seeded or the gate p-value changed")
        require(first["statistic"] > 0.8 and first["p_value"] < 0.05, "spatial pattern was missed")

    def mundlak_panel(seed: int, hospitals: int = 300, correlation: float = 0.0, effect_scale: float = 1.0) -> tuple[Any, Any, Any, Any, Any]:
        """A balanced panel over four window years whose hospital effect is correlated with the first slope by the given amount."""
        rng = np.random.default_rng(seed)
        years = (2018, 2019, 2021, 2022)
        effect = rng.normal(scale=effect_scale, size=hospitals)
        first = correlation * effect[:, None] + rng.normal(size=(hospitals, len(years)))
        second = rng.normal(size=(hospitals, len(years)))
        level = np.asarray([0.0, 0.2, 0.5, 0.4])
        y = 1.0 + 0.5 * first + 0.3 * second + effect[:, None] + level + rng.normal(scale=0.5, size=(hospitals, len(years)))
        entities = np.repeat([f"H{index:04d}" for index in range(hospitals)], len(years))
        return y.reshape(-1), np.column_stack((first.reshape(-1), second.reshape(-1))), ("first", "second"), entities, np.tile(years, hospitals)

    def mundlak_design(slopes: Any, entities: Any, years: Any) -> Any:
        """The Mundlak regressors built with explicit loops: constant, slopes, hospital means of the slopes, later window-year dummies."""
        means = np.zeros_like(slopes)
        for entity in sorted(set(entities)):
            mask = entities == entity
            means[mask] = slopes[mask].mean(axis=0)
        later = sorted(set(years))[1:]
        dummies = np.column_stack([(years == year).astype(float) for year in later])
        return np.column_stack((np.ones(len(slopes)), slopes, means, dummies))

    def hand_wald(y: Any, design: Any, entities: Any, tested: Sequence[int]) -> tuple[float, float]:
        """Cluster-robust and unadjusted Wald statistics of the tested coefficients, one hospital at a time."""
        rows, columns = design.shape
        inverse = np.linalg.inv(design.T @ design)
        beta = inverse @ design.T @ y
        residual = y - design @ beta
        meat = np.zeros((columns, columns))
        labels = sorted(set(entities))
        for entity in labels:
            mask = entities == entity
            score = design[mask].T @ residual[mask]
            meat += np.outer(score, score)
        count = len(labels)
        clustered = count / (count - 1) * (rows - 1) / (rows - columns) * inverse @ meat @ inverse
        unadjusted = float(residual @ residual) / (rows - columns) * inverse
        gamma, index = beta[list(tested)], np.ix_(list(tested), list(tested))
        return float(gamma @ np.linalg.solve(clustered[index], gamma)), float(gamma @ np.linalg.solve(unadjusted[index], gamma))

    def bootstrap_of(operation: Any = None, **settings: Any) -> Any:
        """The wild cluster bootstrap of a request, with any of its settings changed."""
        operation = req if operation is None else operation
        found = research_tests.ClusterBootstrap.of(replace(operation, deadline=Deadline.after(60)), "mundlak_bootstrap")
        return replace(found, settings={**found.settings, **settings})

    def joint_test(operation: Any, fitted: Any, references: Sequence[str]) -> dict[str, Any]:
        """The H1 record of one fitted m1 pipeline."""
        bootstrap = research_tests.ClusterBootstrap.of(operation, "joint_process_bootstrap")
        return dict(research_tests.joint_significance(fitted.pipeline, references, operation.data.split()[0], bootstrap))

    def pooled_tests(operation: Any) -> tuple[Any, Any]:
        """The H1 record of the m1 fit and the H4 record of the two saved sides, with the exact F tail of the classic tests."""
        with libraries() as replacements:
            replacements["scipy.stats"].f = ExactF()
            fitted = suite.fit_slot(operation, "m1_ols")
            require(fitted.status == "fitted", f"m1 did not fit: {fitted.reason}")
            joint = joint_test(operation, fitted, operation.process_references)
            reduced, full = (research_tests.rq4_side(operation, side) for side in ("reduced", "full"))
            nested = research_tests.rq4_compare(reduced, full, {"draws": 199, "confidence_level": 0.95}, 7, Deadline.after(20))
        return joint, nested

    def main_tests_keep_their_size_under_a_hospital_effect() -> None:
        """In panels without a true effect the main tests of H1 and H4 reject near their level, while the classic tests reject far too often."""
        records = [pooled_tests(hospital_panel_request(seed, effect=1.0, years=range(2016, 2024))) for seed in range(300, 360)]
        for question, position, classic in (("H1", 0, "p_value"), ("H4", 1, "f_p_value")):
            wrong = sum(pair[position][classic] < 0.05 for pair in records)
            require(wrong >= 15, f"the panel does not show the {question} problem: the classic test rejects {wrong} of 60 null panels")
        found = sum(pair[0]["clustered_p_value"] <= 0.05 for pair in records)
        require(found <= 9, f"the clustered H1 test rejects {found} of 60 null panels at the 0.05 level (limit 9 for a size near 0.05)")
        require(all("improvement_p_value" in pair[1] for pair in records), "H4 has no held-out p-value")
        found = sum(pair[1]["improvement_p_value"] <= 0.05 and pair[1]["rmse_improvement"] > 0 for pair in records)
        require(found <= 6, f"the held-out H4 test finds a gain in {found} of 60 null panels")

    def clustered_tests_keep_their_size_at_the_limit_of_tested_columns() -> None:
        """Twenty tested columns on 100 hospitals, the largest share that gets a p-value: 40 null panels through the m1 and the m6 run reject near the level."""
        for question, model, name, key in (("H1", "m1", "joint_process", "clustered_p_value"), ("RQ6", "m6", "hospital_effects", "p_value")):
            values = []
            for seed in range(40):
                with libraries() as replacements, patch.object(panel, "native_fits", side_effect=panel_standin):
                    replacements["scipy.stats"].f = ExactF()
                    record = suite.fit_model(wide_panel_request(seed, 20), model).research[name]
                require(key in record, f"{question} has no p-value at 20 tested columns on 100 hospitals: {record}")
                values.append(record[key])
            found = sum(value <= 0.05 for value in values)
            require(found <= 6, f"the clustered {question} test rejects {found} of 40 null panels at the 0.05 level (limit 6)")

    def one_draw_equals_the_wald_of_its_sample() -> None:
        """The fast statistic of a draw is the clustered Wald statistic of the outcome that the draw makes: the fit without the tested columns plus its
        residuals, with one sign for each hospital. Hospitals have one to five rows, and their rows are mixed."""
        rng = np.random.default_rng(77)
        entities = np.repeat([f"H{index:02d}" for index in range(60)], rng.integers(1, 6, size=60))
        entities = entities[rng.permutation(len(entities))]
        labels = sorted(set(entities.tolist()))
        design = rng.normal(size=(len(entities), 14))
        design[:, 0], design[:, 3] = 1.0, design[:, 3] > 1
        y = np.exp(rng.normal(size=len(entities))) + 0.5 * design[:, 5]
        tested = [2, 3, 5, 7, 8, 11]
        rest = np.delete(design, tested, axis=1)
        fitted = rest @ np.linalg.lstsq(rest, y, rcond=None)[0]
        signs = np.vstack([np.ones(60), rng.choice([-1.0, 1.0], size=(3, 60))])
        found, _ = research_tests.null_imposed_wald(y, design, tested, entities.tolist())(signs)
        require(found.shape == (4,), f"one statistic for each draw: {found.shape}")
        for row, statistic in zip(signs, found, strict=True):
            own = np.asarray([row[labels.index(entity)] for entity in entities])
            sample = fitted + own * (y - fitted)
            require(math.isclose(statistic, hand_wald(sample, design, entities, tested)[0], rel_tol=1e-8), "a draw is not the Wald statistic of its sample")
            require(math.isclose(statistic, research_tests.clustered_wald(sample, design, tested, entities.tolist())[0], rel_tol=1e-8), "a draw is not W")

    def bootstrap_p_value_counts_every_draw() -> None:
        """The p-value is (1 + draws at or above W) / (draws + 1), and a draw whose covariance is singular counts."""
        rng = np.random.default_rng(78)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 4)
        design = np.column_stack((np.ones(200), rng.normal(size=(200, 4))))
        y = design @ np.asarray([1.0, 0.5, 0.0, 0.3, 0.0]) + np.repeat(rng.normal(size=50), 4) + rng.normal(size=200)
        settings = bootstrap_of(draws=299)
        held: list[Any] = []
        original = research_tests.null_imposed_wald

        def kept(*args: Any) -> Any:
            draw = original(*args)

            def recorded(signs: Any) -> Any:
                found, bounds = draw(signs)
                held.append(found)
                return found, bounds

            return recorded

        with patch.object(research_tests, "null_imposed_wald", side_effect=kept):
            research_tests.wild_cluster_test((1.0, 0.0), y, design, [1, 2], entities.tolist(), settings)
        draws = np.sort(np.concatenate(held))
        require(len(draws) == 299 and len(held) == 2, f"299 draws came in {len(held)} blocks of {[len(part) for part in held]}")
        for count in (1, 2, 15, 298, 299):
            between = float(draws[-count] + (draws[-count - 1] if count < 299 else 0.0)) / 2
            record = research_tests.wild_cluster_test((between, 0.0), y, design, [1, 2], entities.tolist(), settings)
            require(record["bootstrap"]["exceeding"] == count, f"W just below {count} draws counts {record['bootstrap']['exceeding']}")
            require(record["p_value"] == (1 + count) / 300, f"{count} draws above W give p {record['p_value']}")
        above = research_tests.wild_cluster_test((float(draws[-1]) * 2, 0.0), y, design, [1, 2], entities.tolist(), settings)
        require(above["p_value"] == 1 / 300, f"a statistic above every draw has p {above['p_value']}")

        # Two hospitals alone hold the first tested column. When their signs differ, it fits both without error and the covariance loses its rank.
        flag = np.isin(np.arange(200), (0, 4)).astype(float)
        other = np.where(flag == 1, 0.0, rng.normal(size=200))
        design = np.column_stack((1 - flag, flag, other))
        y = np.where(flag == 1, 0.0, rng.normal(size=200))
        y[0], y[4] = 1.0, -1.0
        signs = np.ones((3, 50))
        signs[1, 0] = signs[2, 7] = -1.0
        statistics, _ = research_tests.null_imposed_wald(y, design, [1, 2], entities.tolist())(signs)
        require(np.isinf(statistics).tolist() == [False, True, False], f"the draw without a full-rank covariance: {statistics}")
        with patch.object(research_tests, "null_imposed_wald", side_effect=kept):
            held.clear()
            record = research_tests.wild_cluster_test((1e6, 0.0), y, design, [1, 2], entities.tolist(), settings)
        lost = int(sum(np.isinf(part).sum() for part in held))
        require(100 < lost < 200, f"{lost} of 299 draws have a singular covariance, not about half")
        require(record["bootstrap"]["singular_draws"] == record["bootstrap"]["exceeding"] == lost, f"singular draws are not counted: {record}")
        require(record["p_value"] == (1 + lost) / 300, f"singular draws do not count as at or above W: {record}")

    def sign_blocks(seed: int, draws: int, clusters: int) -> Any:
        """The signs of the wild cluster bootstrap in the order it draws them: blocks of at most 256 draws from one seeded generator."""
        rng = np.random.default_rng(seed)
        return np.vstack([2.0 * rng.integers(0, 2, size=(min(256, draws - start), clusters)) - 1 for start in range(0, draws, 256)])

    def reached_by_hand(y: Any, design: Any, tested: Sequence[int], entities: Any, signs: Any, informative: int) -> tuple[int, int]:
        """The draws at or above W, counted with one hand-computed Wald statistic for each sign pattern of the first ``informative`` hospitals, which alone
        carry the tested columns. A draw that gives them one sign is the observed sample or its mirror image and is reached without a calculation. Returns
        the count and how many of its draws are such copies."""
        rest = np.delete(design, list(tested), axis=1)
        fitted = rest @ np.linalg.lstsq(rest, y, rcond=None)[0]
        position = np.unique(entities, return_inverse=True)[1]
        wald = hand_wald(y, design, entities, tested)[0]
        reached = copies = 0
        patterns: dict[tuple[float, ...], bool] = {}
        for row in signs:
            pattern = tuple(row[:informative])
            if len(set(pattern)) == 1:
                copies += 1
            elif pattern not in patterns:
                ratio = hand_wald(fitted + row[position] * (y - fitted), design, entities, tested)[0] / wald
                require(abs(ratio - 1) > 1e-6, f"the pattern {pattern} is no copy of the sample and has {ratio} times its W, too near to decide by hand")
                patterns[pattern] = ratio > 1
            reached += len(set(pattern)) == 1 or patterns[pattern]
        return reached, copies

    def draws_equal_to_the_statistic_count_as_reached() -> None:
        """Few hospitals carry the tested columns, so a draw that gives them one sign is the observed sample again, or its mirror image, and has the
        observed W. Rounding puts such a draw a few last digits above or below W, and each one counts as reached, in a test of one column and of three. The
        three columns are once whole numbers that sum to zero in each hospital, so the ties are exact for the numbers that the test gets, and once values near
        60,000 with their hospital mean taken out, whose rounding puts the ties about 1e-14 of W apart."""
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 2)
        column = np.zeros(100)
        column[:8] = np.tile([-1.0, 1.0], 4)
        design = np.column_stack((np.ones(100), column))
        signs = sign_blocks(42, 1999, 50)
        mixed = signs[:6].copy()
        mixed[:3, :4], mixed[3:, :4] = 1.0, -1.0
        copies = np.vstack([np.ones(50), -np.ones(50), mixed])
        for direction in (1.0, -1.0):
            y = 2 + direction * column * (np.repeat(np.arange(50), 2) + 1) / 10
            expected, same = reached_by_hand(y, design, (1,), entities, signs, 4)
            require((expected, same) == (238, 238), f"the panel has {same} copies of the sample among {expected} reached draws, not 238 of each")
            record = research_tests.clustered_test(y, design, [1], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            wald = record["clustered_statistic"]
            require(math.isclose(wald, hand_wald(y, design, entities, (1,))[0], rel_tol=1e-9), f"direction {direction}: W {wald} is not the hand value")
            found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"], record["clustered_bootstrap_singular_draws"])
            require(found == (238, 0.1195, 0), f"direction {direction}: 238 draws equal W, so p is 0.1195: found {found}")
            drawn, _ = research_tests.null_imposed_wald(y, design, [1], entities.tolist())(copies)
            require(bool(np.all(np.abs(drawn / wald - 1) < 1e-9)), f"direction {direction}: copies of the sample have {drawn / wald - 1} beside W")
            # Two nearly equal columns that are not tested make the copies differ from W by much more than on a good design.
            nuisance = np.where(np.arange(100) < 8, 0.0, np.random.default_rng(2).normal(size=(3, 100)))
            noisy = y + nuisance[2]
            apart, near = (np.column_stack((np.ones(100), nuisance[0], second, column)) for second in (nuisance[1], nuisance[0] + 1e-7 * nuisance[1]))
            expected, same = reached_by_hand(noisy, apart, (3,), entities, signs, 4)
            require((expected, same) == (238, 238), f"beside other columns the panel has {same} copies among {expected} reached draws")
            record = research_tests.clustered_test(noisy, near, [3], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            require(record["clustered_p_value"] == 0.1195, f"direction {direction}, beside two nearly equal columns: {record}")
        rng = np.random.default_rng(79)
        entities = np.repeat([f"H{index:02d}" for index in range(60)], 3)
        whole = np.zeros((180, 3))
        whole[:18] = rng.integers(-50, 51, size=(18, 3))
        whole[2:18:3] = -(whole[:18:3] + whole[1:18:3])
        level = 60000 + 30 * rng.normal(size=(18, 3))
        centred = np.zeros((180, 3))
        centred[:18] = level - np.repeat(level.reshape(6, 3, 3).mean(axis=1), 3, axis=0)
        noise = np.repeat(rng.normal(size=60), 3) + rng.normal(size=180)
        for columns, constant in ((whole, 0), (whole, 1), (centred, 0), (centred, 1)):
            design = np.column_stack((np.ones(180), columns))
            y = constant + 0.01 * columns[:, 0] + noise
            expected, same = reached_by_hand(y, design, (1, 2, 3), entities, sign_blocks(42, 1999, 60), 6)
            require(same >= 40 and expected > same, f"the three-column panel has {same} copies among {expected} reached draws, too few to show a lost draw")
            record = research_tests.clustered_test(y, design, [1, 2, 3], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            count, p_value = record["clustered_bootstrap_exceeding"], record["clustered_p_value"]
            require(count == expected, f"three tested columns with a constant of {constant}: {count} draws, by hand {expected}")
            require(p_value == (1 + expected) / 2000, f"three tested columns with a constant of {constant}: p {p_value}, by hand {(1 + expected) / 2000}")

    def a_draw_that_is_truly_below_the_statistic_does_not_count() -> None:
        """Six hospitals carry the tested column, the last one with a slope of 1e-9. W rises strictly with the size of the signed sum of the slopes, so only a
        draw that gives the six one sign reaches it. A draw that turns the last one alone is below W by 8e-9 of W, a true difference and not rounding."""
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 2)
        column = np.zeros(100)
        column[:12] = np.tile([-1.0, 1.0], 6)
        slopes = np.zeros(50)
        slopes[:6] = (0.1, 0.2, 0.3, 0.4, 0.5, 1e-9)
        design = np.column_stack((np.ones(100), column))
        signs = sign_blocks(42, 1999, 50)
        expected = int(np.sum(np.all(signs[:, :6] == signs[:, :1], axis=1)))
        turned = int(np.sum(np.all(signs[:, :5] == signs[:, :1], axis=1))) - expected
        require((expected, turned) == (56, 59), f"{expected} draws give the six hospitals one sign and {turned} turn the last one alone, not 56 and 59")
        for direction in (1.0, -1.0):
            y = 2 + direction * column * np.repeat(slopes, 2)
            record = research_tests.clustered_test(y, design, [1], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            require(math.isclose(record["clustered_statistic"], 12.472727324993983, rel_tol=1e-12), f"direction {direction}: W {record}")
            found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"])
            require(found == (56, 0.0285), f"direction {direction}: 56 draws reach W, so p is 0.0285: found {found}")

    def nearly_equal_tested_columns_give_the_test_of_their_space() -> None:
        """A flag beside the flag plus a small part of a second column spans the space of the two columns, so W and the p-value are theirs, however small the
        part is. Only a tested column that others give again in double precision is refused, for the rank of the design and not for the covariance."""
        rng = np.random.default_rng(17)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], rng.integers(1, 6, size=50))
        entities = entities[rng.permutation(len(entities))]
        z, u, y = (rng.standard_normal(len(entities)) for _ in range(3))
        flag, one = (u > 1).astype(float), np.ones(len(entities))
        settings = replace(bootstrap_of(draws=1999), seed=42)
        by_hand = hand_wald(y, np.column_stack((one, z, flag, u)), entities, (2, 3))[0]
        for direction in (1.0, -1.0):
            for part in (1.0, 1 / 60000, 1 / 1000000, 1 / 100000000):
                design = np.column_stack((one, z, flag, flag + u * part))
                record = research_tests.clustered_test(direction * y, design, [2, 3], entities.tolist(), settings)
                require(record["clustered_status"] == "fitted", f"a part of {part} in direction {direction}: {record}")
                require(math.isclose(record["clustered_statistic"], by_hand, rel_tol=1e-15 / part + 1e-9), f"a part of {part}: {record}, by hand {by_hand}")
                found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"], record["clustered_bootstrap_singular_draws"])
                require(found == (636, 0.3185, 0), f"a part of {part} in direction {direction}: {found}")
        units = research_tests.clustered_test(y, np.column_stack((one, z, flag * 1e-9, u * 1e6)), [2, 3], entities.tolist(), settings)
        require(units.get("clustered_p_value") == 0.3185, f"columns in far different units: {units}")
        copies = (
            ("an exact copy", (flag, flag)),
            ("a copy in other units", (u, u * 1e6)),
            ("a copy but for the last digits", (u, np.nextafter(u, math.inf))),
            ("a copy of a column that is not tested", (u, z)),
            ("a sum of the other columns", (u, 2 * u - 3 * z + 1)),
            ("a column of zeros", (u, 0 * u)),
        )
        for name, columns in copies:
            record = research_tests.clustered_test(y, np.column_stack((one, z, *columns)), [2, 3], entities.tolist(), settings)
            require(record.get("clustered_reason_code") == "rank_deficient_design" and "rank" in record["clustered_reason"], f"{name}: {record}")
            require("clustered_statistic" not in record and "clustered_p_value" not in record, f"{name} has a result: {record}")

    def a_statistic_without_an_exact_digit_is_refused() -> None:
        """When the bound of the rounding error reaches W, every draw would count and p would be 1.0, which reads as no effect. The test has no value then."""
        rng = np.random.default_rng(17)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 4)
        z, u, noise = (rng.standard_normal(200) for _ in range(3))
        one, settings = np.ones(200), replace(bootstrap_of(draws=1999), seed=42)
        panels = {
            "an outcome that the columns explain but for the last digits": lambda part: (1 + u + noise * part, np.column_stack((one, z, u)), [2]),
            "two tested columns that are equal but for the last digits": lambda part: (noise, np.column_stack((one, z, u, u + z**2 * part)), [2, 3]),
        }
        for name, made in panels.items():
            for part, exact in ((1e-6, True), (2e-13, False)):
                y, design, tested = made(part)
                record = research_tests.clustered_test(y, design, tested, entities.tolist(), settings)
                if exact:
                    require(record["clustered_status"] == "fitted" and record["clustered_p_value"] < 1, f"{name}, a part of {part}: {record}")
                    continue
                require(record.get("clustered_reason_code") == "inexact_clustered_statistic", f"{name}, a part of {part}: {record}")
                require(record["clustered_status"] == "not_estimable" and "clustered_p_value" not in record, f"{name} has a p-value: {record}")

    def copies_of_the_sample_are_reached_up_to_the_singular_limit() -> None:
        """Three hospitals carry two tested columns, the third at a small scale, so the hospital scores are nearly of rank one. Just inside the limit where
        the covariance counts as singular, W keeps enough digits that every copy of the sample is reached. Just past it, one rule refuses the statistic
        and counts those draws as singular."""
        rng = np.random.default_rng(84)
        entities = np.repeat([f"H{index:02d}" for index in range(60)], 4)
        columns = np.where(np.arange(240)[:, None] < 12, rng.normal(size=(240, 2)), 0.0)
        columns[:12] -= np.repeat(columns[:12].reshape(3, 4, 2).mean(axis=1), 4, axis=0)
        y = 2 + np.repeat(rng.normal(size=60), 4) + rng.normal(size=240)
        signs = sign_blocks(42, 1999, 60)
        copies = signs[np.all(signs[:, :3] == signs[:, :1], axis=1)]
        require(len(copies) > 400, f"{len(copies)} of 1,999 draws give the three hospitals one sign, not about a quarter")
        for scale, singular in ((4e-5, False), (3e-5, True)):
            design = np.column_stack((np.ones(240), columns))
            design[8:12, 1:] *= scale
            record = research_tests.clustered_test(y, design, [1, 2], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            drawn, bounds = research_tests.null_imposed_wald(y, design, [1, 2], entities.tolist())(copies)
            if singular:
                require(record.get("clustered_reason_code") == "singular_cluster_covariance", f"a third hospital at {scale} is past the limit: {record}")
                require(bool(np.isinf(drawn).all()), f"past the limit {int(np.isfinite(drawn).sum())} copies of the sample have a statistic")
                continue
            require(record["clustered_status"] == "fitted", f"a third hospital at {scale} is inside the limit: {record}")
            wald = record["clustered_statistic"]
            require(math.isclose(wald, hand_wald(y, design, entities, (1, 2))[0], rel_tol=1e-4), f"W {wald} near the limit is not the hand value")
            lost = int(np.sum(drawn < wald - 2 * bounds))
            require(lost == 0, f"{lost} of {len(copies)} copies of the sample are below W near the limit, by up to {np.max(1 - drawn / wald)} of W")
            require(record["clustered_bootstrap_exceeding"] >= len(copies), f"the test counts fewer draws than the {len(copies)} copies: {record}")

    def informative_panel(hospitals: int, slopes: Sequence[int], unit: int) -> tuple[Any, Any, int, int]:
        """Two rows for each hospital and a tested column of (-1, 1) in the first hospitals, one for each of ``slopes`` in parts of ``unit``, and zero in the
        rest. Beside an intercept and other columns that are constant in each hospital, W rises strictly with the size of the signed sum of the slopes, so
        whole numbers tell which of 1,999 draws reach it. Returns the column, the column times its slopes, the draws that reach W and those that give the
        slopes but the last one, which is too small to change the order otherwise, one sign."""
        column = np.zeros(2 * hospitals)
        column[: 2 * len(slopes)] = np.tile([-1.0, 1.0], len(slopes))
        effect = column.copy()
        effect[: 2 * len(slopes)] *= np.repeat([slope / unit for slope in slopes], 2)
        signs = sign_blocks(42, 1999, hospitals)[:, : len(slopes)].astype(int).tolist()
        sums = [abs(sum(sign * slope for sign, slope in zip(row, slopes, strict=True))) for row in signs]
        return column, effect, sum(value >= abs(sum(slopes)) for value in sums), sum(len(set(row[:-1])) == 1 for row in signs)

    def a_constant_in_the_outcome_keeps_the_p_value() -> None:
        """1,600 hospitals and 70 columns. One draw pattern is below W by a true difference of 6e-9 of W, and a constant in the outcome makes the bound of the
        rounding error wider than that. The constant changes no exact statistic, so the count stays."""
        slopes, unit = (*(value * 2**27 for value in range(1, 6)), 1), 2**37
        column, effect, reached, near = informative_panel(1600, slopes, unit)
        require((reached, near) == (58, 123), f"{reached} draws reach W and {near} are near it, not 58 and 123")
        others = np.repeat(np.random.default_rng(7).normal(size=(1600, 68)), 2, axis=0)
        design, entities = np.column_stack((np.ones(3200), others, column)), np.repeat([f"H{index:04d}" for index in range(1600)], 2)
        patient = replace(bootstrap_of(draws=1999), seed=42, seconds=600.0, deadline=Deadline.after(1200))  # a busy machine decides no count
        for constant in (0, 2):
            record = research_tests.clustered_test(constant + effect, design, [69], entities.tolist(), patient)
            require(math.isclose(record["clustered_statistic"], 12.571961701378083, rel_tol=1e-9), f"a constant of {constant}: W {record}")
            found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"])
            require(found == (58, 0.0295), f"a constant of {constant}: 58 draws reach W, so p is 0.0295: found {found}")

    def one_limit_decides_a_draw_in_doubles_and_in_high_precision() -> None:
        """The last of six slopes moves W by 7.6e-13 of W, less than the share within which a draw reaches W. Without a constant the bounds of the rounding
        error are narrower than that, so doubles decide the draw. A constant widens them, so high precision decides it. Both count the same draws."""
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 2)
        column, effect, reached, near = informative_panel(50, (*(value * 2**40 for value in range(1, 6)), 1), 2**50)
        require((reached, near) == (56, 115), f"{reached} draws are at or above W and {near} are near it, not 56 and 115")
        design = np.column_stack((np.ones(100), column))
        for constant in (0, 2):
            record = research_tests.clustered_test(constant + effect, design, [1], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
            found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"])
            require(found == (115, 0.058), f"a constant of {constant}: 115 draws reach W, so p is 0.058: found {found}")

    def a_true_difference_inside_the_bound_decides_a_draw() -> None:
        """The last of six slopes is so small that turning it moves W by less than the bound of the rounding error. Turning a positive one puts the draw below
        W and turning a negative one puts it above. Each is decided by the true difference, and only the draws near W are computed again."""
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 2)
        for last, count in ((1, 56), (-1, 115)):
            column, effect, reached, near = informative_panel(50, (*(value * 2**36 for value in range(1, 6)), last), 2**46)
            require((reached, near) == (count, 115), f"a last slope of {last}: {reached} draws reach W and {near} are near it")
            for direction in (1.0, -1.0):
                design = np.column_stack((np.ones(100), column))
                record = research_tests.clustered_test(2 + direction * effect, design, [1], entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
                found = (record["clustered_bootstrap_exceeding"], record["clustered_p_value"])
                require(found == (count, (1 + count) / 2000), f"a last slope of {last} in direction {direction}: {count} draws reach W: found {found}")
                again = record["clustered_bootstrap_recomputed_draws"]
                require(again == near, f"a last slope of {last} in direction {direction}: {again} draws computed again, not the {near} near W")

    def only_a_draw_inside_the_bounds_is_computed_again() -> None:
        """The limit is W less one part in 10 to the power 12. Doubles decide a draw that differs from it by more than the bounds of the rounding error of the
        two together. Every other draw gets the answer of the high precision comparison, whatever the doubles say. A singular covariance is never compared."""
        rng = np.random.default_rng(80)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 4)
        design = np.column_stack((np.ones(200), rng.normal(size=(200, 2))))
        y, statistic = rng.normal(size=200), 8.0
        limit = statistic * (1 - 1e-12)
        low, high = limit - 0.75, limit + 0.75
        values: tuple[tuple[float, float, float, bool | None, str], ...] = (
            (0.25, 0.5, low, None, "both bounds below the limit"),
            (0.25, 0.5, float(np.nextafter(low, 0.0)), False, "the next number below both bounds"),
            (0.25, 0.5, high, None, "both bounds above the limit"),
            (0.25, 0.5, float(np.nextafter(high, 9.0)), True, "the next number above both bounds"),
            (0.5, 0.0, limit - 0.5, None, "the bound of W below the limit"),
            (0.0, 0.5, limit - 0.5, None, "its own bound below the limit"),
            (0.0, 0.0, limit, None, "the limit"),
            (0.0, 0.0, float(np.nextafter(limit, 0.0)), False, "the next number below the limit, both without an error"),
            (0.0, 0.0, float(np.nextafter(limit, 9.0)), True, "the next number above the limit, both without an error"),
            (0.0, 0.0, statistic, True, "W, both without an error"),
            (0.0, 0.0, math.inf, True, "a singular covariance"),
        )
        for error, bound, value, decided, name in values:
            drawn = (np.full(5, value), np.full(5, bound))
            for answer in (True, False):
                with (
                    patch.object(research_tests, "null_imposed_wald", return_value=lambda signs, drawn=drawn: drawn),
                    patch.object(research_tests, "null_imposed_comparison", return_value=lambda signs, answer=answer: answer) as setup,
                ):
                    record = research_tests.wild_cluster_test((statistic, error), y, design, [1, 2], entities.tolist(), bootstrap_of(draws=5))
                counts = answer if decided is None else decided
                found = (record["bootstrap"]["exceeding"], record["bootstrap"]["recomputed_draws"], record["p_value"], setup.call_count)
                expected = (5 * counts, 5 * (decided is None), (1 + 5 * counts) / 6, int(decided is None))
                require(found == expected, f"draws at {name} with the answer {answer}: {found}, not {expected}")

    def the_high_precision_comparison_agrees_with_the_hand_calculation() -> None:
        """Hospitals of one to five mixed rows, three tested columns between others and no draw near W: each answer is that of the hand-computed statistic."""
        rng = np.random.default_rng(81)
        entities = np.repeat([f"H{index:02d}" for index in range(30)], rng.integers(1, 6, size=30))
        entities = entities[rng.permutation(len(entities))]
        design, tested = np.column_stack((np.ones(len(entities)), rng.normal(size=(len(entities), 6)))), [4, 1, 5]
        y = 2 + design @ rng.normal(scale=0.3, size=7) + rng.normal(size=30)[np.unique(entities, return_inverse=True)[1]] + rng.normal(size=len(entities))
        rest, position = np.delete(design, tested, axis=1), np.unique(entities, return_inverse=True)[1]
        fitted, wald = rest @ np.linalg.lstsq(rest, y, rcond=None)[0], hand_wald(y, design, entities, tested)[0]
        reaches = research_tests.null_imposed_comparison(y, design, tested, entities.tolist(), Deadline.after(30))
        answers = []
        for signs in sign_blocks(5, 120, 30):
            ratio = hand_wald(fitted + signs[position] * (y - fitted), design, entities, tested)[0] / wald
            require(abs(ratio - 1) > 1e-9, f"a draw has {ratio} times W, too near to decide by hand")
            answers.append(reaches(signs))
            require(answers[-1] == (ratio > 1), f"a draw with {ratio} times W gets the answer {answers[-1]}")
        require(20 < sum(answers) < 100, f"{sum(answers)} of 120 draws reach W, too few on one side to show a wrong answer")

    def a_panel_of_full_size_needs_no_high_precision() -> None:
        """On 800 hospitals with 3,360 rows and 70 columns no draw is near W, so the slow comparison never starts."""
        rng = np.random.default_rng(3)
        entities = np.concatenate([np.arange(800), rng.integers(0, 800, size=2560)])
        design = np.column_stack((np.ones(3360), rng.normal(size=(3360, 69))))
        y = 3 + rng.normal(size=3360) + rng.normal(size=800)[entities]
        with patch.object(research_tests, "null_imposed_comparison", side_effect=AssertionError("the high precision comparison started")) as setup:
            record = research_tests.clustered_test(y, design, list(range(30, 70)), entities.tolist(), replace(bootstrap_of(draws=1999), seed=42))
        require(setup.call_count == 0 and record["clustered_status"] == "fitted", f"{setup.call_count} starts: {record}")
        require(record["clustered_bootstrap_recomputed_draws"] == 0 < record["clustered_bootstrap_exceeding"], f"{record}")

    def the_high_precision_part_ends_with_its_allowance() -> None:
        """On a clock that the case moves, the time runs out in the setup of the high precision comparison or after its third draw. No other draw is compared,
        and the test has no p-value but the reason of an expired time."""
        import time

        column, effect, _, near = informative_panel(50, (1, 2, 3, 4, 5, 6), 1024)
        require(near > 3, f"only {near} draws are near W")
        entities, design = [f"H{index:02d}" for index in range(50) for _ in range(2)], np.column_stack((np.ones(100), column))
        built, clock, compared = research_tests.null_imposed_comparison, [1000.0], [0]

        def slow(setup: float, draw: float) -> Any:
            def build(*args: Any) -> Any:
                clock[0] += setup
                reaches = built(*args)

                def compare(signs: Any) -> bool:
                    compared[0] += 1
                    answer = bool(reaches(signs))
                    clock[0] += draw
                    return answer

                return compare

            return build

        with patch.object(time, "monotonic", side_effect=lambda: clock[0]):
            for setup, draw, count in ((11.0, 0.0, 0), (0.0, 4.0, 3), (0.0, 0.0, None)):
                clock[0], compared[0] = 1000.0, 0
                settings = replace(bootstrap_of(draws=1999), seconds=10, deadline=Deadline(2000.0))
                with patch.object(research_tests, "null_imposed_comparison", side_effect=slow(setup, draw)):
                    record = research_tests.clustered_test(2 + effect, design, [1], entities, settings)
                if count is None:
                    require(record["clustered_status"] == "fitted" and compared[0] > 3, f"a comparison in time has no result: {record}")
                    continue
                require(compared[0] == count, f"{setup} seconds of setup and {draw} for each draw with 10 allowed: {compared[0]} draws, not {count}")
                require(record.get("clustered_reason_code") == "deadline" and "clustered_p_value" not in record, f"{setup}, {draw}: {record}")

    def draws_share_the_rule_of_the_statistic_for_a_singular_covariance() -> None:
        """Two tested columns that are nearly one column: the fast draws give the singular count and the p-value of a direct fit without the tested columns
        and one full statistic for each draw. The same two columns written apart, also in other units, span the same space and give the same test."""
        from scripts.training.models.refusal import Refusal

        rng = np.random.default_rng(17)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], rng.integers(1, 6, size=50))
        entities = entities[rng.permutation(len(entities))]
        z, u, y = (rng.standard_normal(len(entities)) for _ in range(3))
        flag = (u > 1).astype(float)
        joined = flag + u / 60000
        near = np.column_stack((np.ones(len(y)), z, (joined - joined.mean()) / joined.std(), flag))
        apart = np.column_stack((np.ones(len(y)), z, u, flag))
        units = apart * np.asarray([1.0, 1.0, 1e-7, 1e5])
        labels, position = entities.tolist(), np.unique(entities, return_inverse=True)[1]
        signs = sign_blocks(42, 1999, 50)
        fitted = near[:, :2] @ np.linalg.lstsq(near[:, :2], y, rcond=None)[0]

        def refit(sample: Any, design: Any) -> float:
            try:
                return float(research_tests.clustered_wald(sample, design, [2, 3], labels)[0])
            except Refusal as error:
                require(error.code == "singular_cluster_covariance", f"a refit of a draw was refused for {error.code}")
                return math.inf

        by_hand = hand_wald(y, apart, entities, (2, 3))[0]
        reached = sum(hand_wald(fitted + row[position] * (y - fitted), apart, entities, (2, 3))[0] >= by_hand for row in signs)
        records = []
        for name, design in (("nearly one column", near), ("written apart", apart), ("written apart in other units", units)):
            record = research_tests.clustered_test(y, design, [2, 3], labels, replace(bootstrap_of(draws=1999), seed=42))
            require(record["clustered_status"] == "fitted", f"{name}: {record}")
            direct = np.asarray([refit(fitted + row[position] * (y - fitted), design) for row in signs])
            found = (record["clustered_bootstrap_singular_draws"], record["clustered_bootstrap_exceeding"])
            refits = (int(np.isinf(direct).sum()), int((direct >= refit(y, design)).sum()))
            require(found == refits, f"{name}: the draws have (singular, reached) {found} and one full statistic for each draw has {refits}")
            require(found == (0, reached), f"{name}: (singular, reached) is {found}, and by hand on the columns written apart (0, {reached})")
            require(math.isclose(record["clustered_statistic"], by_hand, rel_tol=1e-9), f"{name}: W {record['clustered_statistic']}, by hand {by_hand}")
            records.append(record["clustered_p_value"])
        require(set(records) == {(1 + reached) / 2000}, f"one space has the p-values {records}, by hand {(1 + reached) / 2000}")

    def bootstrap_checks_its_allowance_after_every_block() -> None:
        """Eight blocks of one second each on a clock that the case moves: with 7.5 seconds allowed, the last block ends too late and no p-value is given.
        The statistic stays. When the time of the whole operation ends inside a block, the run ends."""
        import time

        from scripts.training.models.common import DeadlineExceeded

        data, clock = mundlak_panel(12, hospitals=60), [1000.0]
        built = research_tests.null_imposed_wald

        def slow(seconds: float) -> Any:
            def build(*args: Any) -> Any:
                real = built(*args)

                def statistics(signs: Any) -> Any:
                    clock[0] += seconds if len(signs) > 1 else 0.0
                    return real(signs)

                return statistics

            return build

        with patch.object(time, "monotonic", side_effect=lambda: clock[0]):
            for seconds, left, ends in ((1.0, 15.0, False), (0.9, 15.0, False), (1.0, 16.5, False), (20.0, 15.0, True)):
                clock[0] = 1000.0
                over = replace(bootstrap_of(draws=1999), seconds=1200, deadline=Deadline(1000.0 + left))
                try:
                    with patch.object(research_tests, "null_imposed_wald", side_effect=slow(seconds)):
                        record = research_tests.mundlak(*data, over)
                except DeadlineExceeded:
                    require(ends, f"blocks of {seconds} seconds with {left} seconds left ended the run")
                    continue
                require(not ends, f"the time of the whole operation ended inside a block and a result was given: {record}")
                late = 8 * seconds > left / 2
                require(("p_value" not in record) == late, f"blocks of {seconds} seconds with {left} seconds left, of which half is allowed: {record}")
                require(record["statistic"] > 0 and record.get("reason_code") == ("deadline" if late else None), f"{seconds} of {left}: {record}")

    def main_tests_find_a_true_effect() -> None:
        joint, nested = pooled_tests(hospital_panel_request(5, 1.0, slope=0.8))
        require(joint["p_value"] < 1e-3 and joint["clustered_p_value"] <= 0.01, f"H1 missed a true effect: {joint}")
        require(nested["f_p_value"] < 1e-3 and nested["improvement_p_value"] <= 0.01 and nested["rmse_improvement"] > 0, f"H4 missed a true effect: {nested}")
        with libraries():
            wide = suite.fit_model(wide_panel_request(3, 20, slope=0.8), "m1").research["joint_process"]
        require(wide.get("clustered_p_value", 1) <= 0.01, f"H1 missed one true effect among 20 tested columns: {wide}")

    def clustered_test_agrees_with_the_classic_one_for_one_row_per_hospital() -> None:
        operation = hospital_panel_request(8, 1.0, slope=0.1, hospitals=800, years=(2022, 2023))
        clustered = {**operation.config["bootstrap"]["clustered_test"], "draws": 1999}
        operation = replace(operation, config={**operation.config, "bootstrap": {**operation.config["bootstrap"], "clustered_test": clustered}})
        record, _ = pooled_tests(operation)
        ratio = record["clustered_statistic"] / record["numerator_degrees_of_freedom"] / record["f_statistic"]
        require(0.85 < ratio < 1.15, f"the clustered statistic is {ratio:.3f} times the classic one with one row for each hospital")
        require(abs(record["clustered_p_value"] - record["p_value"]) < 0.05, f"the p-values differ: {record}")

    def clustered_h1_record_can_be_computed_again_from_its_fields() -> None:
        """The recorded seed, draws and count give the p-value again with one full Wald statistic for each draw, computed by hand."""
        operation = hospital_panel_request(9, 1.0, slope=0.05)
        training, _ = operation.data.split()
        entities = np.asarray([row["ccn"] for row in training.rows])
        design = np.column_stack((np.ones(len(entities)), [row["process"] for row in training.rows]))
        joint, _ = pooled_tests(operation)
        again, _ = pooled_tests(operation)
        require(joint == again, f"the same data and seed gave another record: {joint} {again}")
        wald, _ = hand_wald(training.y, design, entities, (1,))
        seed = seed_for(42, "HAI_1", "joint_process_bootstrap")
        signs = 2 * np.random.default_rng(seed).integers(0, 2, size=(199, 100)) - 1
        rest = training.y - np.mean(training.y)
        position = np.unique(entities, return_inverse=True)[1]
        exceeding = sum(hand_wald(np.mean(training.y) + own[position] * rest, design, entities, (1,))[0] >= wald for own in signs)
        expected = {
            "main_test": "hospital_wild_cluster_bootstrap",
            "clustered_status": "fitted",
            "clustered_covariance": "cluster_robust_cr1",
            "clustered_numerator_degrees_of_freedom": 1,
            "clustered_tested_per_cluster": 0.01,
            "clustered_tested_per_cluster_limit": 0.2,
            "clustered_p_value": (1 + exceeding) / 200,
            "clustered_p_value_method": "wild_cluster_bootstrap_null_imposed",
            "clustered_bootstrap_draws": 199,
            "clustered_bootstrap_seed": seed,
            "clustered_bootstrap_weights": "rademacher",
            "clustered_bootstrap_exceeding": exceeding,
            "clustered_bootstrap_singular_draws": 0,
            "clustered_bootstrap_recomputed_draws": 0,
            "clusters": 100,
        }
        found = {key: value for key, value in joint.items() if key.startswith("cluster") or key == "main_test"}
        require(math.isclose(found.pop("clustered_statistic"), wald, rel_tol=1e-8), "the statistic is not the hand-computed Wald statistic")
        require(found == expected, f"clustered fields: {found}, expected {expected}")
        other = replace(operation, config={**operation.config, "master_seed": 43})
        require(pooled_tests(other)[0]["clustered_bootstrap_seed"] == seed_for(43, "HAI_1", "joint_process_bootstrap"), "the master seed does not reach it")
        with libraries():
            seeds = suite.fit_model(operation, "m1").to_result()["seeds"]
        require(seeds["joint_process_bootstrap"] == seed and "mundlak_bootstrap" in seeds, f"the run result does not list the bootstrap seeds: {seeds}")

    def clustered_tests_give_no_p_value_above_the_limit() -> None:
        """At 0.20 tested columns for each hospital the tests have a p-value. Above it they keep the statistic, say why and give none."""
        for tested in (25, 21, 20):
            operation = wide_panel_request(4, tested)
            training, _ = operation.data.split()
            entities = np.asarray([row["ccn"] for row in training.rows])
            values = np.asarray([[row[name.split(":")[1]] for name in operation.feature_lists["m1_ols"]] for row in training.rows])
            wald, _ = hand_wald(training.y, np.column_stack((np.ones(len(values)), values)), entities, range(1, tested + 1))
            with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
                joint = suite.fit_model(operation, "m1").research["joint_process"]
                output = suite.fit_model(operation, "m6")
            effects = output.research["hospital_effects"]
            require(output.slots["m6_fixed_effects"].status == "fitted" and effects["numerator_degrees_of_freedom"] == tested, f"RQ6 tests {effects}")
            held = [record[key] for record, key in ((joint, "clustered_p_value"), (effects, "p_value")) if key in record]
            require(len(held) == (2 if tested == 20 else 0), f"{tested} tested columns on 100 hospitals have the p-values {held}")
            require(math.isclose(joint["clustered_statistic"], wald, rel_tol=1e-8), f"H1 lost its statistic at {tested} tested columns: {joint}")
            require(joint["clustered_tested_per_cluster"] == effects["tested_per_cluster"] == tested / 100, f"the share of {tested}: {joint} {effects}")
            require(joint["clustered_tested_per_cluster_limit"] == effects["tested_per_cluster_limit"] == 0.2, f"the limit: {joint} {effects}")
            require(joint["status"] == "fitted" and 0 <= joint["p_value"] <= 1 and effects["statistic"] > 0, f"{tested}: {joint} {effects}")
            if tested == 20:
                require(joint["clustered_status"] == effects["status"] == "fitted", f"0.20 is within the limit: {joint} {effects}")
                require(0 < joint["clustered_p_value"] <= 1 and 0 < effects["p_value"] <= 1, f"0.20 has no p-value: {joint} {effects}")
                continue
            require(joint["clustered_status"] == "not_given" and effects["status"] == "not_estimable", f"above the limit: {joint} {effects}")
            require(joint["clustered_reason_code"] == effects["reason_code"] == "too_many_tested_coefficients", f"the reason: {joint} {effects}")
            require(str(tested) in joint["clustered_reason"] and joint["clustered_reason"] == effects["reason"], f"the reason: {joint} {effects}")
            left = [key for key in (*joint, *effects) if "bootstrap" in key or key in ("clustered_p_value_method", "reference_distribution")]
            require(not left, f"a test above the limit still holds {left}: {joint} {effects}")

    def h4_is_decided_by_the_held_out_difference() -> None:
        """H4's p-value is the two-sided share of the hospital bootstrap draws, counted by hand, and no in-sample clustered p-value stands beside it."""
        operation = hospital_panel_request(9, 1.0, slope=0.05)
        settings = {"draws": 199, "confidence_level": 0.95}
        with libraries():
            reduced, full = (research_tests.rq4_side(operation, side) for side in ("reduced", "full"))
            require(not [key for key in full if key.startswith("cluster") or key == "main_test"], f"the full side holds a clustered field: {sorted(full)}")
            forward = research_tests.rq4_compare(reduced, full, settings, 7, Deadline.after(20))
            swapped = [{**row, "predicted": other["predicted"]} for row, other in zip(reduced["holdout"], full["holdout"], strict=True)]
            back = [{**row, "predicted": other["predicted"]} for row, other in zip(full["holdout"], reduced["holdout"], strict=True)]
            backward = research_tests.rq4_compare({**reduced, "holdout": swapped}, {**full, "holdout": back}, settings, 7, Deadline.after(20))
            equal = research_tests.rq4_compare(reduced, {**full, "holdout": reduced["holdout"]}, settings, 7, Deadline.after(20))
            together = research_tests.nested_comparison(operation)
        pairs = [
            (row["ccn"], (row["observed"] - row["predicted"]) ** 2, (row["observed"] - other["predicted"]) ** 2)
            for row, other in zip(reduced["holdout"], full["holdout"], strict=True)
        ]
        by_hospital = {ccn: (left, right) for ccn, left, right in pairs}
        labels, rng, differences = sorted(by_hospital), np.random.default_rng(7), []
        for _ in range(199):
            drawn = [by_hospital[labels[index]] for index in rng.integers(0, len(labels), size=len(labels))]
            differences.append(math.sqrt(sum(left for left, _ in drawn) / len(drawn)) - math.sqrt(sum(right for _, right in drawn) / len(drawn)))
        low, high = sum(value <= 0 for value in differences), sum(value >= 0 for value in differences)
        expected = min(1.0, 2 * min((1 + low) / 200, (1 + high) / 200))
        require(0.01 < expected < 1, f"the panel does not separate a one-sided p-value from a two-sided one: {expected}")
        require(forward.get("improvement_p_value") == expected, f"H4 p-value {forward.get('improvement_p_value')}, by hand {expected}")
        require(backward["improvement_p_value"] == expected, f"the other direction has p {backward['improvement_p_value']}, not {expected}")
        require(equal["improvement_p_value"] == 1.0, f"two equal predictions have p {equal['improvement_p_value']}")
        for record in (forward, backward, equal, together):
            named = {key: record.get(key) for key in ("main_test", "clustered_status", "clustered_reason_code")}
            decided = {"main_test": "holdout_rmse_hospital_bootstrap", "clustered_status": "not_given", "clustered_reason_code": "too_many_tested_coefficients"}
            require(named == decided and record["clustered_reason"], f"H4 names {named}")
            left = {key for key in record if key.startswith("cluster")} - {"clustered_status", "clustered_reason", "clustered_reason_code"}
            require(not left and 0 <= record["f_p_value"] <= 1 and 0 <= record["likelihood_ratio_p_value"] <= 1, f"H4 fields {left}: {record}")
            require(record["bootstrap"]["p_value_method"] == "two_sided_share_of_draws", f"the method of the p-value: {record['bootstrap']}")

    def clustered_test_without_a_value_keeps_the_classic_one() -> None:
        record, _ = pooled_tests(req)
        require(record["status"] == "fitted" and 0 <= record["p_value"] <= 1, f"48 hospitals stopped the classic test: {record}")
        require(
            record["main_test"] == "hospital_wild_cluster_bootstrap"
            and record["clustered_status"] == "not_estimable"
            and record["clustered_reason_code"] == "too_few_clusters"
            and "at least 50 hospital clusters, found 48" in record["clustered_reason"]
            and record["clusters"] == 48
            and "clustered_p_value" not in record,
            f"48 hospitals: {record}",
        )

    def clustered_tests_refuse_as_many_tested_coefficients_as_hospitals() -> None:
        """With q tested coefficients on G hospitals, q of G or more has no clustered covariance of full rank, so every test refuses before it solves."""
        rng = np.random.default_rng(0)
        entities = np.repeat([f"H{index:02d}" for index in range(50)], 4)
        design = rng.normal(size=(200, 53))
        design[:, 0] = 1.0
        design[:, 1] = design[:, 2] + 1e-5 * design[:, 1]
        y = rng.normal(size=200)
        code = "too_many_tested_coefficients"
        with patch.object(np.linalg, "qr", side_effect=AssertionError("a test over the limit was solved")):
            record = research_tests.clustered_test(y, design, list(range(3, 53)), entities.tolist(), bootstrap_of())
        require(record["clustered_status"] == "not_given" and record["clustered_reason_code"] == code, f"50 coefficients on 50 hospitals: {record}")
        require("50 coefficients" in record["clustered_reason"] and "50 hospital clusters" in record["clustered_reason"], f"the reason: {record}")
        require("clustered_statistic" not in record, f"50 coefficients on 50 hospitals have a statistic: {record}")
        slopes = rng.normal(size=(400, 50))
        labels, years = [f"H{index:02d}" for index in range(50) for _ in range(8)], [*range(2016, 2024)] * 50
        with patch.object(np.linalg, "matrix_rank", side_effect=AssertionError("a test over the limit was solved")):
            names = tuple(f"slope_{index}" for index in range(50))
            panel_record = research_tests.mundlak(rng.normal(size=400), slopes, names, labels, years, bootstrap_of())
        require(panel_record["status"] == "not_estimable" and panel_record["reason_code"] == code, f"RQ6: {panel_record}")
        require(panel_record["tested_per_cluster"] == 1 and "50 coefficients on 50 hospital clusters" in panel_record["reason"], f"RQ6: {panel_record}")
        require(panel_record["clusters"] == 50 and len(panel_record["tested_columns"]) == 50, f"RQ6 lost a field: {panel_record}")

    def clustered_tests_are_exact_beside_nearly_dependent_columns() -> None:
        """Two nearly equal columns that are not tested leave the statistic as it is with their difference as a column, which spans the same space."""
        rng = np.random.default_rng(1)
        entities = np.repeat([f"H{index:02d}" for index in range(80)], 4).tolist()
        first, gap = rng.normal(size=(2, 320))
        tested = rng.normal(size=(320, 5)) + first[:, None]
        y = tested[:, 0] + rng.normal(size=320)
        near, apart = (np.column_stack((np.ones(320), first, column, tested)) for column in (first + 1e-7 * gap, gap))
        found, expected = (research_tests.clustered_test(y, design, range(3, 8), entities, bootstrap_of()) for design in (near, apart))
        require(found["clustered_status"] == expected["clustered_status"] == "fitted", f"not fitted: {found} {expected}")
        ratio = found["clustered_statistic"] / expected["clustered_statistic"]
        require(abs(ratio - 1) < 1e-6, f"the statistic is {ratio} times the one of the same space")
        require(found["clustered_p_value"] == expected["clustered_p_value"], f"the same space has another p-value: {found} {expected}")
        single = np.zeros((320, 10))
        single[np.arange(40), np.arange(40) // 4] = 1.0
        flat = research_tests.clustered_test(y, np.column_stack((np.ones(320), first, single)), range(2, 12), entities, bootstrap_of())
        require(flat.get("clustered_reason_code") == "singular_cluster_covariance", f"ten effects that each belong to one hospital: {flat}")

    def clustered_tests_that_fail_keep_every_other_result() -> None:
        """An error, a refusal or an expired time inside the clustered test stays in its own fields: the classic test and the m6 fit remain, and so does the
        statistic when only the bootstrap failed."""
        from scripts.training.models.common import DeadlineExceeded, NotEstimable

        operation = hospital_panel_request(9, 1.0, slope=0.05)
        complete, _ = pooled_tests(operation)
        sixty = request(years=(2019, 2020, 2021, 2022), hospitals=60)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            fitted_panel = suite.fit_model(sixty, "m6").slots["m6_fixed_effects"]

        built = research_tests.null_imposed_wald

        def in_the_draws(fault: Any) -> Any:
            """``null_imposed_wald`` whose blocks of draws end with ``fault``, an error or a value, while the draw of the observed statistic stays."""

            def build(*args: Any) -> Any:
                real = built(*args)

                def statistics(signs: Any) -> Any:
                    if len(signs) == 1:
                        return real(signs)
                    if isinstance(fault, Exception):
                        raise fault
                    return np.full(len(signs), fault), np.zeros(len(signs))

                return statistics

            return build

        failed, refused = "clustered_calculation_failed", "nonfinite_clustered_statistic"
        faults: tuple[tuple[str, dict[str, Any], str], ...] = (
            ("clustered_wald", {"side_effect": np.linalg.LinAlgError("Singular matrix")}, failed),
            ("clustered_wald", {"side_effect": NotEstimable("a synthetic refusal")}, failed),
            ("clustered_wald", {"return_value": (float("nan"), 0.0)}, refused),
            ("null_imposed_wald", {"side_effect": np.linalg.LinAlgError("SVD did not converge")}, failed),
            ("null_imposed_wald", {"side_effect": in_the_draws(np.linalg.LinAlgError("SVD did not converge"))}, failed),
            ("clustered_wald", {"side_effect": FloatingPointError("overflow")}, failed),
            ("null_imposed_wald", {"side_effect": in_the_draws(ZeroDivisionError("division by zero"))}, failed),
            ("null_imposed_wald", {"side_effect": in_the_draws(np.nan)}, refused),
            ("null_imposed_wald", {"side_effect": in_the_draws(DeadlineExceeded("operation deadline expired"))}, "deadline"),
        )
        for name, fault, code in faults:
            only_draws = name == "null_imposed_wald" and not isinstance(fault["side_effect"], Exception)
            with patch.object(research_tests, name, **fault):
                broken, _ = pooled_tests(operation)
                with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
                    whole = suite.fit_model(operation, "m1").research["joint_process"]
                    output = suite.fit_model(sixty, "m6")
            kept = {key: value for key, value in complete.items() if not key.startswith("clustered_")}
            require({key: value for key, value in broken.items() if not key.startswith("clustered_")} == kept, f"{name} {code}: H1 lost a field: {broken}")
            slot, effects = output.slots["m6_fixed_effects"], output.research["hospital_effects"]
            require(slot.status == "fitted" and slot.predictions == fitted_panel.predictions, f"a failed RQ6 test took the m6 fit: {slot.status} {slot.reason}")
            require(effects["status"] == "not_estimable" and effects["reason_code"] == code and effects["clusters"] == 60, f"{name} {code}: RQ6: {effects}")
            for record in (broken, whole):
                require(record["clustered_status"] == "not_estimable" and record["clustered_reason_code"] == code, f"{name} {code}: {record}")
                require(record["status"] == "fitted" and record["clustered_reason"] and "clustered_p_value" not in record, f"{name} {code}: {record}")
                require(("clustered_statistic" in record) == only_draws, f"{name} {code}: the statistic: {record}")
            require(("statistic" in effects) == only_draws and "p_value" not in effects, f"{name} {code}: RQ6: {effects}")
        with patch.object(np.linalg, "matrix_rank", side_effect=np.linalg.LinAlgError("SVD did not converge")):
            unranked = research_tests.mundlak(*mundlak_panel(33, hospitals=60), bootstrap_of())
        require(unranked["reason_code"] == failed and unranked["clusters"] == 60, f"a rank check that fails: {unranked}")

    def bootstrap_leaves_time_for_the_results_around_it() -> None:
        """The bootstrap takes its own budget or half of the time that is left, whichever is shorter, checks it for each block and runs once in an m6 run."""
        import time

        from scripts.training.models.common import DeadlineExceeded

        for seconds, left, longest in ((20, 1000, 20), (1200, 100, 50)):
            allowance = replace(bootstrap_of(), seconds=seconds, deadline=Deadline.after(left)).allowance().expires - time.monotonic()
            require(longest - 5 < allowance <= longest, f"{left} seconds left and a budget of {seconds}: the bootstrap may take {allowance}")
        data = mundlak_panel(12, hospitals=60)
        with patch.object(Deadline, "check", side_effect=[None, None, None, DeadlineExceeded("operation deadline expired"), None]) as checks:
            stopped = research_tests.mundlak(*data, bootstrap_of(draws=1999))
        require(checks.call_count == 5 and stopped["reason_code"] == "deadline", f"{checks.call_count} checks of the time: {stopped}")
        require(stopped["statistic"] > 0 and "p_value" not in stopped, f"an expired bootstrap: {stopped}")
        sixty = request(years=(2018, 2019, 2020, 2021, 2022), hospitals=60)
        with (
            libraries(),
            patch.object(panel, "native_fits", side_effect=panel_standin) as fits,
            patch.object(research_tests, "wild_cluster_test", wraps=research_tests.wild_cluster_test) as tests,
        ):
            output = suite.fit_model(sixty, "m6")
        require(fits.call_count == 2 and tests.call_count == 1, f"{fits.call_count} fits of m6 with its folds ran {tests.call_count} bootstrap tests")
        require(output.research["hospital_effects"]["status"] == "fitted", f"RQ6: {output.research['hospital_effects']}")
        over = replace(bootstrap_of(), deadline=Deadline(time.monotonic() - 1))
        try:
            ended = research_tests.mundlak(*data, over)
        except DeadlineExceeded:
            pass
        else:
            raise AssertionError(f"the expired time of the whole operation was recorded as a result: {ended}")

    def exact_f_tail() -> None:
        for critical, numerator, denominator in ((4.9646, 1, 10), (4.1028, 2, 10), (2.7109, 5, 20), (2.9223, 3, 30), (2.5252, 4, 60), (3.0718, 2, 120)):
            require(
                abs(upper_f_tail(critical, numerator, denominator) - 0.05) < 2e-5,
                f"F tail is wrong at ({numerator}, {denominator}) degrees of freedom",
            )
        for denominator in (3, 49, 299):
            for value in (0.1, 1.0, 7.3):
                require(
                    math.isclose(upper_f_tail(value, 2, denominator), (1 + 2 * value / denominator) ** (-denominator / 2), rel_tol=1e-10),
                    f"F tail is wrong for two numerator degrees of freedom at {denominator}",
                )
        for numerator in (4, 6):
            require(
                math.isclose(upper_f_tail(1.7, numerator, 2), 1 - (numerator * 1.7 / (2 + numerator * 1.7)) ** (numerator / 2), rel_tol=1e-12),
                f"F tail is wrong for two denominator degrees of freedom at {numerator}",
            )
        require(upper_f_tail(0.0, 3, 5) == 1.0, "F tail is not one at zero")

    def mundlak_rejects_correlated_effect() -> None:
        result = research_tests.mundlak(*mundlak_panel(11, correlation=0.8), bootstrap_of())
        require(result["status"] == "fitted", f"correlated panel was not estimable: {result}")
        require(result["p_value"] == 1 / 200, f"Mundlak test missed a hospital effect correlated with a regressor: {result}")
        require(result["clusters"] == 300 and result["rows"] == 1200, "Mundlak record has the wrong size fields")
        expected = {
            "tested_columns": ["first", "second"],
            "numerator_degrees_of_freedom": 2,
            "covariance": "cluster_robust_cr1",
            "reference_distribution": "wild_cluster_bootstrap_null_imposed",
            "bootstrap": {
                "draws": 199,
                "seed": seed_for(42, "HAI_1", "mundlak_bootstrap"),
                "weights": "rademacher",
                "exceeding": 0,
                "singular_draws": 0,
                "recomputed_draws": 0,
            },
            "tested_per_cluster": 2 / 300,
            "tested_per_cluster_limit": 0.2,
        }
        require({key: result.get(key) for key in expected} == expected, f"Mundlak record has the wrong test fields: {result}")
        gone = {"f_statistic", "denominator_degrees_of_freedom", "degrees_of_freedom", "p_value_method"} & set(result)
        require(not gone, f"Mundlak record keeps fields of another test: {gone}")

    def mundlak_keeps_null_without_correlation() -> None:
        single = research_tests.mundlak(*mundlak_panel(12, correlation=0.0), bootstrap_of())
        p_values = [research_tests.mundlak(*mundlak_panel(seed, correlation=0.0), bootstrap_of())["p_value"] for seed in range(100, 160)]
        require(single["status"] == "fitted" and single["p_value"] > 0.05, f"Mundlak test rejected an uncorrelated hospital effect at seed 12: {single}")
        rejections = sum(value <= 0.05 for value in p_values)
        require(rejections <= 9, f"Mundlak test rejected {rejections} of 60 uncorrelated panels at the 0.05 level (limit 9 for a size near 0.05)")

    def mundlak_clustered_errors_differ_from_unadjusted() -> None:
        y, slopes, names, entities, years = mundlak_panel(21, correlation=0.0, effect_scale=1.0)
        design = mundlak_design(slopes, entities, years)

        def error_ratio(outcome: Any, columns: Any, hospitals: Any) -> Any:
            """The clustered standard error of each hospital mean over its unadjusted one: the square root of the unadjusted statistic over the clustered."""
            plain = [hand_wald(outcome, columns, hospitals, (place,))[1] for place in (3, 4)]
            return np.sqrt([value / research_tests.clustered_wald(outcome, columns, [place], hospitals)[0] for place, value in zip((3, 4), plain, strict=True)])

        ratio = error_ratio(y, design, entities)
        require(bool(np.all((ratio > 1.5) & (ratio < 2.3))), f"clustered errors do not exceed unadjusted errors under within-hospital correlation: {ratio}")
        flat_y, flat_slopes, _, flat_entities, flat_years = mundlak_panel(21, correlation=0.0, effect_scale=0.0)
        flat_ratio = error_ratio(flat_y, mundlak_design(flat_slopes, flat_entities, flat_years), flat_entities)
        require(
            bool(np.all((flat_ratio > 0.85) & (flat_ratio < 1.15))),
            f"clustered errors differ from unadjusted ones without within-hospital correlation: {flat_ratio}",
        )
        records = [research_tests.mundlak(*mundlak_panel(21, correlation=correlation), bootstrap_of()) for correlation in (0.0, 0.8)]
        for record, correlation in zip(records, (0.0, 0.8), strict=True):
            panel_data = mundlak_panel(21, correlation=correlation)
            expected, unadjusted_statistic = hand_wald(panel_data[0], mundlak_design(panel_data[1], panel_data[3], panel_data[4]), panel_data[3], (3, 4))
            require(math.isclose(record["statistic"], expected, rel_tol=1e-9), "Mundlak statistic differs from the hand-computed cluster-robust Wald statistic")
            require(record["statistic"] < 0.9 * unadjusted_statistic, "Mundlak statistic did not use clustered errors")
            if correlation == 0.0:
                require(
                    record["statistic"] < 0.5 * unadjusted_statistic,
                    "clustered Wald statistic is not far below the unadjusted one under hospital-level error correlation",
                )

    def mundlak_numerator_follows_the_tested_slopes() -> None:
        y, slopes, names, entities, years = mundlak_panel(42, hospitals=80, correlation=0.4)
        third = np.random.default_rng(43).normal(size=len(y))
        three = np.column_stack((slopes, third))
        wald, _ = hand_wald(y, mundlak_design(three, entities, years), entities, (4, 5, 6))
        record = research_tests.mundlak(y, three, (*names, "third"), entities, years, bootstrap_of())
        require(record["status"] == "fitted" and record["tested_columns"] == ["first", "second", "third"], f"three-slope Mundlak test failed: {record}")
        require(record["numerator_degrees_of_freedom"] == 3 and record["tested_per_cluster"] == 3 / 80, f"wrong number of tested slopes: {record}")
        require(math.isclose(record["statistic"], wald, rel_tol=1e-9), "three-slope Wald statistic differs from the hand computation")

    def mundlak_refuses_few_clusters() -> None:
        few = research_tests.mundlak(*mundlak_panel(31, hospitals=49), bootstrap_of())
        enough = research_tests.mundlak(*mundlak_panel(31, hospitals=50), bootstrap_of())
        require(
            few["status"] == "not_estimable" and "at least 50 hospital clusters" in few["reason"] and few["clusters"] == 49,
            f"few clusters were not refused: {few}",
        )
        require(enough["status"] == "fitted" and enough["clusters"] == 50, "the cluster minimum is not exactly 50")

    def mundlak_refuses_unidentified_design() -> None:
        y, slopes, names, entities, years = mundlak_panel(32)
        duplicated = research_tests.mundlak(y, np.column_stack((slopes, slopes[:, 0])), (*names, "copy"), entities, years, bootstrap_of())
        require(duplicated["status"] == "not_estimable" and "rank" in duplicated["reason"], f"a duplicated slope was not refused: {duplicated}")

    def mundlak_gives_every_refusal_a_fixed_reason_code() -> None:
        y, slopes, names, entities, years = mundlak_panel(33, hospitals=60)
        nonfinite = slopes.copy()
        nonfinite[0, 0] = np.nan
        noise = np.random.default_rng(5).normal(size=len(y))
        near, apart = (np.column_stack((slopes[:, 0], second)) for second in (slopes[:, 0] + 1e-6 * noise, noise))
        # Each slope is other than zero in one hospital only, so the scores of the ten hospital means leave the covariance without full rank.
        single = np.where(entities[:, None] == np.unique(entities)[:10], noise[:, None], 0.0)
        records = {
            "too_few_clusters": research_tests.mundlak(*mundlak_panel(31, hospitals=49), bootstrap_of()),
            "nonfinite": research_tests.mundlak(y, nonfinite, names, entities, years, bootstrap_of()),
            "rank_deficient_or_no_residual_df": research_tests.mundlak(
                y, np.column_stack((slopes, slopes[:, 0])), (*names, "copy"), entities, years, bootstrap_of()
            ),
            "singular_cluster_covariance": research_tests.mundlak(y, single, tuple(f"slope_{index}" for index in range(10)), entities, years, bootstrap_of()),
        }
        fitted = research_tests.mundlak(y, slopes, names, entities, years, bootstrap_of())
        for code, record in records.items():
            require(
                record["status"] == "not_estimable" and record.get("reason_code") == code, f"the {code} refusal carries {record.get('reason_code')}: {record}"
            )
            require(record["reason"] and record["clusters"] and record["tested_columns"], f"the {code} refusal lost an existing field: {record}")
        require(fitted["status"] == "fitted" and "reason_code" not in fitted, f"a fitted Mundlak record names a refusal code: {fitted}")
        found, expected = (research_tests.mundlak(y, columns, names, entities, years, bootstrap_of()) for columns in (near, apart))
        require(found["status"] == "fitted" and found["p_value"] == expected["p_value"], f"two nearly equal slopes: {found}, their space: {expected}")
        require(math.isclose(found["statistic"], expected["statistic"], rel_tol=1e-6), f"two nearly equal slopes: {found}, their space: {expected}")

    def time_folds_keep_three_fitting_years() -> None:
        wide = request(years=(2018, 2019, 2021, 2022, 2023), hospitals=60)
        training, _ = wide.data.split()
        folds = suite.time_folds(training)
        require(len(folds) == 1, f"five training years should give one fold, got {len(folds)}")
        for left, right in folds:
            require(len({training.rows[i]["window_year"] for i in left}) >= 3, "a time fold fits on fewer than three years")
            require({training.rows[i]["window_year"] for i in right} == {2022}, "the first validated year is not the fourth training year")

    def panel_refuses_fewer_than_three_fitting_years() -> None:
        from scripts.training.models.common import NotEstimable

        few = request(years=(2020, 2021, 2022), hospitals=60)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(few, "m6_fixed_effects")
            enough = suite.fit_slot(request(years=(2019, 2020, 2021, 2022), hospitals=60), "m6_fixed_effects")
        require(
            result.status == "not_estimable" and "at least three fitting years" in result.reason,
            f"two fitting years were not refused: {result.status} {result.reason}",
        )
        require(enough.status == "fitted", "three fitting years were refused")
        training, _ = few.data.split()
        design = FoldPreprocessor(training.features).fit_transform(training.rows)
        try:
            panel.PanelRegressor().fit(design, training.y)
        except NotEstimable as error:
            require("at least three fitting years" in str(error), f"wrong refusal reason: {error}")
        else:
            raise AssertionError("the panel regressor accepted two fitting years")

    def one_model_run_of_m6_carries_mundlak() -> None:
        """The per-model path (``fit_model(request, "m6")``, one model per run) keeps the full Mundlak record as the RQ6 result, not only its status."""
        sixty = request(years=(2019, 2020, 2021, 2022), hospitals=60)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_model(sixty, "m6")
        record = output.research["hospital_effects"]
        require(record.get("status") == "fitted" and record.get("test") == "mundlak", f"the m6 run's RQ6 record is not a Mundlak record: {record}")
        require(
            {"statistic", "p_value", "bootstrap", "clusters", "tested_columns"} <= set(record),
            f"the m6 run's RQ6 record lacks a Mundlak field: {sorted(record)}",
        )

    def panel_record_carries_mundlak() -> None:
        sixty = request(years=(2019, 2020, 2021, 2022), hospitals=60)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(sixty)
        record = output.research["hospital_effects"]
        require(record["status"] == "fitted" and record["test"] == "mundlak", f"RQ6 record is not a Mundlak record: {record}")
        require({"statistic", "numerator_degrees_of_freedom", "p_value", "bootstrap", "clusters"} <= set(record), "RQ6 record lacks a Mundlak field")
        require(record["reference_distribution"] == "wild_cluster_bootstrap_null_imposed", f"RQ6 record has the wrong reference: {record}")
        require(record["numerator_degrees_of_freedom"] == len(record["tested_columns"]), f"RQ6 record has the wrong number of tested slopes: {record}")
        require(record["clusters"] == 60 and record["covariance"] == "cluster_robust_cr1", "RQ6 record has the wrong cluster count or covariance")
        require(
            "mundlak" in output.slots["m6_fixed_effects"].details and "hausman" not in output.slots["m6_fixed_effects"].details, "m6 details keep the Hausman"
        )
        require("hausman" not in json.dumps(output.to_result(), sort_keys=True).lower(), "the result payload still names the Hausman test")
        require("hospital_effects.p_value" in output.to_result()["p_values"], "the RQ6 p-value is missing from the p-value bundle")

    def panel_fits_complete_cases() -> None:
        data = request(years=(2019, 2020, 2021, 2022), hospitals=60)
        rows = [dict(row) for row in data.data.rows]
        training_rows = [index for index, row in enumerate(rows) if row["window_year"] < 2022]
        for position in training_rows[0:18:3]:
            rows[position]["process"] = None
        first_hospital = [index for index in training_rows if rows[index]["ccn"] == rows[training_rows[40]]["ccn"]]
        for position in first_hospital[:2]:
            rows[position]["process"] = None
        holdout_position = next(index for index, row in enumerate(rows) if row["window_year"] == 2022)
        rows[holdout_position]["cmi"] = None
        incomplete = sum(row["process"] is None or row["cmi"] is None for row in rows)
        changed = replace(data, data=replace(data.data, rows=tuple(rows)))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(changed, "m6_fixed_effects")
        require(result.status == "fitted", f"complete-case panel failed: {result.status} {result.reason}")
        require(result.details["dropped_incomplete_row_count"] == incomplete - 1, "incomplete training rows were not counted")
        require(result.details["dropped_singleton_hospital_count"] == 1, "the hospital left with one complete window was not dropped")
        require(all(value == 0.0 for value in result.details["training_missing_fraction"].values()), "the fitting rows still hold missing values")
        _, holdout = changed.data.split()
        names = result.pipeline.named_steps["prepare"].transform(holdout.rows).names
        require(not any(name.endswith("__missing") for name in names), "m6 kept a missing-value flag")
        singleton = rows[training_rows[40]]["ccn"]
        scored = {holdout.rows[index]["spine_key"] for index in result.holdout_positions}
        require(
            scored == {row["spine_key"] for row in holdout.rows if row["ccn"] != singleton} and np.isfinite(result.predictions).all(),
            "a seen hospital's row was left out",
        )
        require(rows[holdout_position]["spine_key"] in scored, "a holdout row with a missing predictor was not scored")

    def panel_unbalanced_and_unseen() -> None:
        rows = tuple(row for row in req.data.rows if row["ccn"] != "990000" or row["window_year"] in (2020, 2023))
        changed = replace(req, data=replace(req.data, rows=rows))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(changed, "m6_fixed_effects")
        require(result.status == "fitted", "unbalanced panel failed")
        require(
            result.details["unseen_holdout_hospitals"] == 1 and result.details["dropped_singleton_hospital_count"] == 1,
            "panel singleton or unseen-effect count is wrong",
        )
        _, holdout = changed.data.split()
        unseen_index = next(index for index, row in enumerate(holdout.rows) if row["ccn"] == "990000")
        require(unseen_index not in result.holdout_positions and len(result.predictions) == len(holdout.rows) - 1, "the unseen hospital was scored")
        require("990000" not in result.pipeline.named_steps["model"].effects_, "the unseen hospital has an estimated effect")

    def unseen_panel() -> Any:
        """Four years of 60 hospitals where five appear only in the holdout year and two have one earlier window, so seven holdout hospitals are unseen.

        Their outcome is far from every other row, so a score that includes them shows at once."""
        base = request(years=(2019, 2020, 2021, 2022), hospitals=60)
        fresh, single = {str(990000 + number) for number in range(5)}, {"990005", "990006"}
        rows = []
        for row in base.data.rows:
            if (row["ccn"] in fresh and row["window_year"] != 2022) or (row["ccn"] in single and row["window_year"] not in (2021, 2022)):
                continue
            rows.append(dict(row, hai_1__sir__number=50.0) if row["ccn"] in fresh | single and row["window_year"] == 2022 else row)
        return replace(base, data=replace(base.data, rows=tuple(rows)))

    UNSEEN = {str(990000 + number) for number in range(7)}

    def seen_rows(holdout: Any) -> list[int]:
        return [index for index, row in enumerate(holdout.rows) if row["ccn"] not in UNSEEN]

    def value(score: float | None) -> float:
        """A score that the case needs to exist."""
        require(score is not None, "a score is missing")
        return float(score or 0.0)

    def panel_scores_the_holdout_on_seen_hospitals_only() -> None:
        data = unseen_panel()
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(data, "m6_fixed_effects")
        require(result.status == "fitted", f"the panel with unseen holdout hospitals failed: {result.status} {result.reason}")
        _, holdout = data.data.split()
        seen = seen_rows(holdout)
        require(len(holdout.rows) == 60 and len(seen) == 53, "the fixture does not hold 53 seen and 7 unseen holdout rows")
        require(list(result.holdout_positions) == seen and len(result.predictions) == 53, "m6 predicted a holdout row of an unseen hospital")
        error = holdout.y[seen] - np.asarray(result.predictions)
        expected_r2 = 1 - float(np.sum(error**2)) / float(np.sum((holdout.y[seen] - np.mean(holdout.y[seen])) ** 2))
        require(math.isclose(value(result.metrics["rmse"]), float(np.sqrt(np.mean(error**2)))), "the m6 holdout RMSE is not the seen-row RMSE")
        require(math.isclose(value(result.metrics["r2"]), expected_r2), "the m6 holdout R squared is not the seen-row R squared")
        require(value(result.metrics["rmse"]) < 1.0, "an unseen hospital's row reached the m6 holdout score")
        details = result.details
        counts = (details["seen_holdout_hospitals"], details["unseen_holdout_hospitals"], details["seen_holdout_rows"], details["unseen_holdout_rows"])
        require(counts == (53, 7, 53, 7), f"the seen and unseen hospital and row counts are wrong: {counts}")
        require(details["holdout_scope"] == "seen_hospitals_only", "m6 does not state that its holdout is seen hospitals only")
        require("unseen_effect" not in details, "m6 still records a mean effect for unseen hospitals")

    def panel_refuses_to_predict_an_unseen_hospital() -> None:
        data = unseen_panel()
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(data, "m6_fixed_effects")
        _, holdout = data.data.split()
        design = result.pipeline.named_steps["prepare"].transform(holdout.rows)
        rejects(lambda: result.pipeline.named_steps["model"].predict(design), "no hospital effect")
        require(not hasattr(result.pipeline.named_steps["model"], "mean_effect_"), "the panel still keeps a mean hospital effect to predict with")

    def panel_hospital_seen_in_training_keeps_its_effect() -> None:
        data = unseen_panel()
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            result = suite.fit_slot(data, "m6_fixed_effects")
        _, holdout = data.data.split()
        model = result.pipeline.named_steps["model"]
        design = result.pipeline.named_steps["prepare"].transform(holdout.rows)
        for position, index in enumerate(result.holdout_positions):
            ccn = holdout.rows[index]["ccn"]
            expected = np.r_[1.0, design.matrix[index, model.kept_indices_]] @ model.coefficients_ + model.effects_[ccn]
            require(math.isclose(result.predictions[position], expected), f"hospital {ccn} did not receive its own estimated effect")
        mean_effect = sum(model.effects_.values()) / len(model.effects_)
        require(len({round(model.effects_[holdout.rows[index]["ccn"]], 9) for index in result.holdout_positions}) > 10, "the seen hospitals share one effect")
        require(
            all(abs(model.effects_[holdout.rows[index]["ccn"]] - mean_effect) > 1e-9 for index in result.holdout_positions[:5]), "a seen hospital got the mean"
        )

    def seen_only_metrics_of(result: Any, holdout: Any, seen: list[int]) -> dict[str, float]:
        rows = [index for index in result.holdout_positions if index in set(seen)]
        by_row = dict(zip(result.holdout_positions, result.predictions, strict=True))
        error = holdout.y[rows] - np.asarray([by_row[index] for index in rows])
        return {
            "rmse": float(np.sqrt(np.mean(error**2))),
            "r2": 1 - float(np.sum(error**2)) / float(np.sum((holdout.y[rows] - np.mean(holdout.y[rows])) ** 2)),
            "rows": float(len(rows)),
        }

    def models_report_seen_only_metrics_on_the_panel_seen_rows() -> None:
        data = unseen_panel()
        _, holdout = data.data.split()
        seen = seen_rows(holdout)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(data)
            single = {model: suite.fit_model(data, model).slots[slot] for model, slot in (("m1", "m1_ols"), ("m6", "m6_fixed_effects"))}
            spatial_slot = suite.fit_slot(data, "m5_spatial")
        fitted = {slot: result for slot, result in output.slots.items() if result.status == "fitted"}
        require({"m1_ols", "m2_elastic_net", "m3_mixed", "m4_boosting", "m6_fixed_effects"} <= set(fitted), f"a model did not fit: {sorted(fitted)}")
        fitted["m5_spatial"] = spatial_slot
        for slot, result in [*fitted.items(), ("single_m1", single["m1"]), ("single_m6", single["m6"])]:
            require(result.status == "fitted", f"{slot} did not fit")
            expected = seen_only_metrics_of(result, holdout, seen)
            require(math.isclose(value(result.metrics["seen_only_rmse"]), expected["rmse"]), f"{slot} seen-only RMSE is not the RMSE on the m6 seen rows")
            require(math.isclose(value(result.metrics["seen_only_r2"]), expected["r2"]), f"{slot} seen-only R squared is not the R squared on the m6 seen rows")
            require(result.details["seen_only_rows"] == expected["rows"] == 53.0, f"{slot} seen-only row count is wrong")
            if slot in ("m6_fixed_effects", "single_m6"):
                continue
            allrows = result.metrics
            by_row = dict(zip(result.holdout_positions, result.predictions, strict=True))
            error = holdout.y[list(by_row)] - np.asarray(list(by_row.values()))
            require(math.isclose(value(allrows["rmse"]), float(np.sqrt(np.mean(error**2)))), f"{slot} all-row RMSE changed")
            require(
                len(result.predictions) == 60 and value(allrows["rmse"]) > 5 * value(result.metrics["seen_only_rmse"]),
                f"{slot} did not keep scoring the unseen rows",
            )
        require(fitted["m6_fixed_effects"].metrics["seen_only_r2"] == fitted["m6_fixed_effects"].metrics["r2"], "m6 seen-only R squared differs from its own")

    def run_without_the_panel_list_claims_no_seen_only_score() -> None:
        """A per-model run holds only its own feature lists, so it cannot tell which hospitals the panel fits and must not invent a seen-only score."""
        data = unseen_panel()
        own = replace(data, feature_lists={name: data.feature_lists[name] for name in ("m1_ols", "rq4_reduced")})
        with libraries():
            output = suite.fit_model(own, "m1")
        result = output.slots["m1_ols"]
        require(result.status == "fitted" and len(result.predictions) == 60, f"the m1 run did not score every holdout row: {result.status}")
        require(not any("seen_only" in name for name in result.metrics) and "seen_only_rows" not in result.details, "an m1 run claims a seen-only score")
        require("fixed-effects predictor list" in result.details["seen_only_reason"], f"the run does not say why: {result.details}")
        require(output.to_result()["selection"]["seen_only_rmse"] == {}, "the comparison holds a seen-only RMSE the run cannot compute")

    def seen_only_comparison_scores_the_models_on_the_m6_rows() -> None:
        keys = [f"{990000 + number}:2022" for number in range(10)]
        observed = [2.0 + 0.3 * number for number in range(10)]
        unseen = {0, 1, 2, 3}
        ols = [value + (5.0 if number in unseen else 0.2 * (-1) ** number) for number, value in enumerate(observed)]
        mixed = [None if number == 2 else value + 0.4 * (-1) ** number for number, value in enumerate(observed)]
        late = [None if number == 7 else value + 0.3 * (-1) ** number for number, value in enumerate(observed)]

        def table(predictions: Sequence[float | None], shift: float = 0.0) -> dict[str, tuple[float, float | None]]:
            return {key: (value + shift, predicted) for key, value, predicted in zip(keys, observed, predictions, strict=True)}

        holdouts = {
            "m1": table(ols),
            "m3": table(mixed),
            "m4": table(late),
            "m5": table([None] * 10),
            "m2": table(ols, shift=1.0),
            "m6": table([None if number in unseen else value + 0.1 * (-1) ** number for number, value in enumerate(observed)]),
        }
        record = research_tests.seen_only_comparison(holdouts)
        require(record["status"] == "fitted", f"the seen-only comparison did not fit: {record}")
        require(
            (record["holdout_rows"], record["seen_rows"], record["unseen_rows"], record["seen_hospitals"], record["unseen_hospitals"]) == (10, 6, 4, 6, 4),
            f"the m6 seen and unseen counts are wrong: {record}",
        )
        seen = [number for number in range(10) if number not in unseen]

        def expected(predictions: Sequence[float | None], rows: list[int]) -> tuple[float, float]:
            error = np.asarray([observed[number] - float(predictions[number] or 0.0) for number in rows])
            spread = np.asarray([observed[number] for number in rows])
            return float(np.sqrt(np.mean(error**2))), 1 - float(np.sum(error**2)) / float(np.sum((spread - spread.mean()) ** 2))

        models = record["models"]
        for model, predictions in (("m1", ols), ("m3", mixed)):
            rows = [number for number in seen if predictions[number] is not None]
            every = [number for number in range(10) if predictions[number] is not None]
            seen_rmse, seen_r2 = expected(predictions, rows)
            all_rmse, all_r2 = expected(predictions, every)
            entry = models[model]
            require(entry["seen_rows"] == len(rows) and entry["all_rows"] == len(every), f"{model} row counts: {entry}")
            require(math.isclose(entry["seen_rmse"], seen_rmse) and math.isclose(entry["seen_r2"], seen_r2), f"{model} seen-only scores: {entry}")
            require(math.isclose(entry["all_rmse"], all_rmse) and math.isclose(entry["all_r2"], all_r2), f"{model} all-row scores: {entry}")
        require(models["m1"]["all_rmse"] > 2 * models["m1"]["seen_rmse"], "the unseen rows did not show in the all-row score only")
        require(models["m3"]["seen_rows"] == 6 and models["m3"]["all_rows"] == 9, f"m3 without an unseen-row prediction: {models['m3']}")
        require(
            models["m4"] == {"status": "not_comparable", "reason": models["m4"].get("reason"), "reason_code": "seen_rows_missing", "missing_seen_rows": 1},
            f"m4 without a prediction for one m6 seen row was scored on fewer rows: {models['m4']}",
        )
        require(models["m5"]["status"] == "not_run" and models["m5"]["reason_code"] == "no_predictions", f"m5 without predictions: {models['m5']}")
        require(models["m2"]["status"] == "not_comparable" and models["m2"]["reason_code"] == "rows_differ", f"m2 on other outcomes: {models['m2']}")
        require(models["m6"]["seen_rows"] == 6 and models["m6"]["all_rows"] == 6, f"m6 is scored on other rows than its own: {models['m6']}")
        without = research_tests.seen_only_comparison({name: rows for name, rows in holdouts.items() if name != "m6"})
        require(without["status"] == "not_run" and without["reason_code"] == "m6_missing", f"a comparison without m6: {without}")
        empty = research_tests.seen_only_comparison({**holdouts, "m6": table([None] * 10)})
        require(empty["status"] == "not_run" and empty["reason_code"] == "m6_no_predictions", f"an m6 with no seen rows: {empty}")

    def six_in_one_seen_only_scores_share_the_m6_rows() -> None:
        """One seen holdout row has no ownership value, so the mixed model cannot predict it: it gets no seen-only score; every other score uses m6's rows."""
        base = unseen_panel()
        _, before = base.data.split()
        target = next(row["spine_key"] for row in before.rows if row["ccn"] not in UNSEEN)
        rows = tuple(dict(row, control_type_code=None) if row["spine_key"] == target else row for row in base.data.rows)
        data = replace(base, data=replace(base.data, rows=rows))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(data)
            alone = suite.fit_slot(data, "m3_mixed")
        _, holdout = data.data.split()
        reference = list(output.slots["m6_fixed_effects"].holdout_positions)
        require(len(reference) == 53, f"m6 scored {len(reference)} rows, not the 53 seen rows")
        selection = output.to_result()["selection"]
        fitted = {slot for slot, result in output.slots.items() if result.status == "fitted"}
        require("m3_mixed" in fitted and set(selection["seen_only_rmse"]) == fitted - {"m3_mixed"}, f"seen-only slots: {sorted(selection['seen_only_rmse'])}")
        require(selection["seen_only_not_comparable"] == {"m3_mixed": 1}, f"the mixed model is not named as missing one seen row: {selection}")
        for slot, score in selection["seen_only_rmse"].items():
            by_row = dict(zip(output.slots[slot].holdout_positions, output.slots[slot].predictions, strict=True))
            error = holdout.y[reference] - np.asarray([by_row[index] for index in reference])
            require(math.isclose(score, float(np.sqrt(np.mean(error**2)))), f"{slot} seen-only RMSE is not on the m6 rows")
        for name, result in (("suite m3", output.slots["m3_mixed"]), ("single m3", alone)):
            require(result.status == "fitted" and len(result.predictions) == 59, f"{name} did not fit on its ownership rows: {result.status}")
            require(not any("seen_only" in metric for metric in result.metrics), f"{name} kept a seen-only score on fewer rows: {result.metrics}")
            require(result.details.get("seen_only_missing_rows") == 1 and "seen_only_rows" not in result.details, f"{name} details: {result.details}")

    def panel_with_no_seen_holdout_keeps_its_counts_and_training_rq6() -> None:
        """Every holdout hospital is new, so m6 scores nothing; its counts and its training-panel Mundlak test stay those of the unchanged training panel."""
        base = unseen_panel()
        newest = max(row["window_year"] for row in base.data.rows)

        def renamed(row: dict[str, Any]) -> dict[str, Any]:
            ccn = str(int(row["ccn"]) - 10000)
            return dict(row, ccn=ccn, spine_key=f"{ccn}:{row['window_year']}")

        rows = tuple(renamed(row) if row["window_year"] == newest else row for row in base.data.rows)
        fresh = replace(base, data=replace(base.data, rows=rows))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            overlap, none = suite.fit_model(base, "m6"), suite.fit_model(fresh, "m6")
        slot, seen = none.slots["m6_fixed_effects"], overlap.slots["m6_fixed_effects"]
        require(seen.status == "fitted" and overlap.research["hospital_effects"]["status"] == "fitted", "the overlapping panel does not fit its Mundlak test")
        require(
            slot.status == "not_estimable" and slot.details.get("reason_code") == "no_seen_holdout_rows", f"m6 with no seen row: {slot.status} {slot.details}"
        )
        counts = tuple(slot.details.get(name) for name in ("seen_holdout_hospitals", "unseen_holdout_hospitals", "seen_holdout_rows", "unseen_holdout_rows"))
        require(counts == (0, 60, 0, 60), f"the seen and unseen counts are lost: {counts}")
        for name in ("dropped_singleton_hospital_count", "dropped_incomplete_row_count", "panel_fitting_rows", "holdout_scope"):
            require(slot.details.get(name) == seen.details[name], f"{name} differs from the same training panel's: {slot.details.get(name)}")
        require(none.research["hospital_effects"] == overlap.research["hospital_effects"], f"RQ6 depends on the holdout: {none.research['hospital_effects']}")
        status = none.to_result()["statuses"]["m6_fixed_effects"]
        require(status["status"] == "not_estimable" and status["reason_code"] == "no_seen_holdout_rows", f"the run result: {status}")

    def six_in_one_comparison_keeps_its_all_row_meaning() -> None:
        data = unseen_panel()
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(data)
        _, holdout = data.data.split()
        payload = output.to_result()
        selection = payload["selection"]
        require(selection["comparison_holdout_rows"] == 60, f"m6 shrank the all-row comparison to {selection['comparison_holdout_rows']} rows")
        require("m6_fixed_effects" not in selection["comparison_rmse"], "the all-row comparison holds the seen-only m6 score")
        for slot in selection["comparison_rmse"]:
            require(
                math.isclose(selection["comparison_rmse"][slot], value(output.slots[slot].metrics["rmse"])), f"{slot} comparison RMSE is not its all-row RMSE"
            )
        require("m6_fixed_effects" in selection["seen_only_rmse"], "the seen-only fields lack m6")
        cheat = dict(output.slots)
        cheat["m6_fixed_effects"] = replace(cheat["m6_fixed_effects"], metrics={"rmse": 0.0, "mae": 0.0, "r2": 1.0})
        require(suite.select(cheat, observed=holdout.y) != "m6_fixed_effects", "a seen-only score was chosen as the best of the all-row comparison")
        require(suite.select(cheat) != "m6_fixed_effects", "a seen-only score was chosen without a matched holdout")
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            alone = suite.fit_model(data, "m6")
        require(alone.to_result()["selection"]["comparison_rmse"] == {} and alone.selected is None, "an m6 run states an all-row comparison score")

    def reason_codes_of_the_research_refusals() -> None:
        from types import SimpleNamespace

        from scripts.training.models.refusal import Refusal

        settings = req.config["bootstrap"]["nested_comparison"]
        seed = seed_for(req.config["master_seed"], req.data.hai_type, "nested_bootstrap")
        with libraries():
            reduced, full = research_tests.rq4_side(req, "reduced"), research_tests.rq4_side(req, "full")
            sides = regularized_sides()
            fitted_m1 = suite.fit_slot(replace(req, feature_lists={**req.feature_lists, "m1_ols": req.feature_lists["m2_elastic_net"]}), "m1_ols")

            def compare(left: Any, right: Any) -> Any:
                return research_tests.rq4_compare(left, right, settings, seed, Deadline.after(20))

            def regular(left: Any, right: Any) -> Any:
                return research_tests.rq4_regularized_compare(left, right, settings, seed, Deadline.after(20))

            records = {
                "side_not_fitted": compare({"status": "not_estimable"}, full),
                "reduced_not_in_full": compare(reduced, {**full, "references_fitted": []}),
                "no_extra_coefficients_or_zero_variance": compare(reduced, {**full, "columns": reduced["columns"]}),
            }
            for code, record in records.items():
                require(record["status"] == "not_estimable" and record["reason_code"] == code and record["reason"], f"rq4_compare {code}: {record}")
            regularized = {
                "side_not_fitted": regular({"status": "not_estimable", "reason": "no fold"}, sides["rq4_regularized_full"]),
                "reduced_not_in_full": regular(sides["rq4_regularized_reduced"], {**sides["rq4_regularized_full"], "references": []}),
            }
            for code, record in regularized.items():
                require(record["status"] == "not_estimable" and record["reason_code"] == code, f"rq4_regularized_compare {code}: {record}")

            def raised(call: Callable[[], Any]) -> str:
                try:
                    call()
                except Refusal as error:
                    return str(error.code)
                raise AssertionError("the refusal was not raised")

            no_process = joint_test(req, fitted_m1, ("v:absent",))
            require(no_process["status"] == "not_estimable" and no_process["reason_code"] == "no_process_coefficients", f"joint without columns: {no_process}")
            model = fitted_m1.pipeline.named_steps["model"]
            kept = fitted_m1.pipeline.named_steps["model"].covariance_
            model.covariance_ = np.zeros_like(kept)
            require(
                raised(lambda: joint_test(req, fitted_m1, req.process_references)) == "singular_joint_covariance",
                "singular joint code",
            )
            model.covariance_ = kept
            coefficients = model.coefficients_
            model.coefficients_ = np.full_like(coefficients, np.inf)
            require(
                raised(lambda: joint_test(req, fitted_m1, req.process_references)) == "nonfinite_joint_statistic",
                "nonfinite joint code",
            )
            model.coefficients_ = coefficients

            class Flat:
                def fit(self, design: Any, y: Any) -> Any:
                    return SimpleNamespace(ssr_=0.0, residual_df_=1, log_likelihood_=0.0)

            with patch.object(research_tests, "OLSRegressor", Flat):
                require(raised(lambda: research_tests.nested_comparison(req)) == "no_extra_coefficients_or_zero_variance", "nested comparison code")
                recorded = suite._optional_analysis(lambda: research_tests.nested_comparison(req))
            require(
                recorded["status"] == "not_estimable" and recorded["reason_code"] == "no_extra_coefficients_or_zero_variance", f"optional record: {recorded}"
            )

    def reason_codes_of_the_moran_and_spatial_refusals() -> None:
        from types import SimpleNamespace

        from scripts.training.models.refusal import Refusal

        _, holdout = req.data.split()
        rows = holdout.rows
        graph = spatial.build_weights(rows, ())
        few = spatial.build_weights(rows[:2], ())
        run = Deadline.after(10)
        with libraries() as replacements:
            small = spatial.moran_test(np.zeros(2), few.keys, few, 1, 9, run)
            flat = spatial.moran_test(np.zeros(len(rows)), graph.keys, graph, 1, 9, run)
            replacements["esda"].Moran = lambda *args, **kwargs: SimpleNamespace(I=float("nan"), p_sim=0.5, sim=[0.0])
            try:
                spatial.moran_test(np.random.default_rng(3).normal(size=len(rows)), graph.keys, graph, 1, 9, run)
            except Refusal as error:
                nonfinite = str(error.code)
            else:
                raise AssertionError("a nonfinite Moran statistic was accepted")
        require(small["reason_code"] == "too_few_non_island_hospitals" and flat["reason_code"] == "residuals_nonfinite_or_constant", f"{small} {flat}")
        require(nonfinite == "moran_nonfinite", f"nonfinite Moran code {nonfinite}")
        refusals = (
            (((1.0, 0.05), (2.0, 0.5), (8.0, 0.01), (0.2, 0.7)), "no_significant_lm"),
            (((30.0, 0.001), (30.0, 0.001), (8.0, 0.01), (8.0, 0.01)), "equal_robust_lm_statistics"),
            (((5.0, 0.03), (5.0, 0.03), (1.0, 0.3), (1.0, 0.3)), "equal_lm_statistics"),
            (((float("nan"), 0.01), (8.0, 0.01), (8.0, 0.01), (0.2, 0.7)), "lm_diagnostic_nonfinite"),
        )
        for tests, code in refusals:
            with libraries() as replacements:
                replacements["spreg"].OLS = lm_tests(*tests)
                result = suite.fit_slot(req, "m5_spatial")
            require(
                result.status == "not_estimable" and result.details.get("reason_code", "") == code,
                f"LM refusal {code}: {result.details.get('reason_code', '')}",
            )
            if code == "no_significant_lm":
                slots = {name: SlotResult(name, "not_run", "not part of this test") for name in SLOTS} | {"m5_spatial": result}
                statuses = suite.ModelSuite(req, slots, None, None, {}, {}).to_result()["statuses"]
                require(statuses["m5_spatial"]["reason_code"] == code, f"the result file does not carry the slot's reason code: {statuses['m5_spatial']}")
                require("reason_code" not in statuses["m1_ols"], "a slot that was not run names a refusal")
        with libraries():
            require(suite.fit_slot(req, "m1_ols").details.get("reason_code", "") == "", "a fitted slot names a refusal")
        isolated = replace(req, data=replace(req.data, rows=tuple(dict(row, county_fips=str(10000 + number)) for number, row in enumerate(req.data.rows))))
        with libraries():
            alone = suite.fit_slot(isolated, "m5_spatial")
        require(
            alone.status == "not_estimable" and alone.details.get("reason_code", "") == "no_training_neighbors",
            f"a graph without neighbors: {alone.details.get('reason_code', '')}",
        )

        class BadBetas(SpatialLag):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.betas = self.betas * np.nan

        class WideParameter(SpatialLag):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.betas = np.r_[self.betas[:-1], [[1.5]]]

        for native, code in ((BadBetas, "spatial_estimates_invalid"), (WideParameter, "spatial_dependence_out_of_range")):
            with libraries() as replacements:
                replacements["spreg"].ML_Lag = native
                replacements["spreg"].ML_Error = native
                result = suite.fit_slot(req, "m5_spatial")
            require(
                result.status == "not_estimable" and result.details.get("reason_code", "") == code,
                f"spatial fit refusal {code}: {result.status} {result.details.get('reason_code', '')}",
            )

    def panel_refusals_carry_a_reason_code() -> None:
        from scripts.training.models.refusal import Refusal

        training, _ = req.data.split()
        single = training.subset([index for index, row in enumerate(training.rows) if row["window_year"] == 2020])
        for name, rows in (("no fitting rows", training.subset([])), ("one window per hospital", single)):
            try:
                suite._panel_rows(req, rows)
            except Refusal as error:
                require(error.code == "no_repeated_hospitals", f"{name}: {error.code}")
            else:
                raise AssertionError(f"{name}: the panel accepted rows without a repeated hospital")

    def seen_only_slot_does_not_change_the_registry_comparison() -> None:
        data = unseen_panel()
        _, holdout = data.data.split()
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(data)
        payload = output.to_result()
        require(payload["selection"]["registry_holdout_rows"] == 60, "m6's seen rows shrank the comparison that promotion reads")
        require(REGISTRABLE == ("m1_ols", "m2_elastic_net", "m4_boosting"), "the registrable slots changed")
        require(payload["selection"]["registry_candidate"] in REGISTRABLE, "the registry candidate is not a registrable slot")
        cheat = dict(output.slots)
        cheat["m6_fixed_effects"] = replace(cheat["m6_fixed_effects"], metrics={"rmse": 0.0, "mae": 0.0, "r2": 1.0})
        require(suite.select(cheat, registrable=True, observed=holdout.y) == output.candidate, "a better m6 score changed the registry candidate")
        require(payload["selection"]["holdout_scope"]["m6_fixed_effects"] == "seen_hospitals_only", "the comparison does not mark m6 as seen hospitals only")
        require(
            all(scope == "all_rows" for slot, scope in payload["selection"]["holdout_scope"].items() if slot != "m6_fixed_effects"),
            "the comparison marks another slot as seen only",
        )
        require(
            set(payload["selection"]["seen_only_rmse"]) == {slot for slot, result in output.slots.items() if result.status == "fitted"},
            "the comparison lacks a seen-only RMSE for a fitted slot",
        )

    def panel_tuning_scores_validation_rows_of_seen_hospitals_only() -> None:
        base = request(years=(2018, 2019, 2020, 2021, 2022), hospitals=60)
        fresh = {str(990000 + number) for number in range(5)}
        rows = [
            dict(row, hai_1__sir__number=50.0) if row["ccn"] in fresh and row["window_year"] == 2021 else row
            for row in base.data.rows
            if row["ccn"] not in fresh or row["window_year"] >= 2021
        ]
        data = replace(base, data=replace(base.data, rows=tuple(rows)))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            fitted = suite.fit_slot(data, "m6_fixed_effects")
        require(fitted.status == "fitted", f"the tuned panel failed: {fitted.status} {fitted.reason}")
        option = next(option for option in fitted.details["tuning"] if option["status"] == "fitted")
        fold = option["folds"][0]
        require(fold["validation_rows"] == 60 and fold["validation_seen_rows"] == 55, f"the tuning fold did not record its seen validation rows: {fold}")
        require(option["rmse"] < 1.0, f"a validation row of a hospital absent from the fitting rows reached the tuning score: {option['rmse']}")

    def panel_with(years: Sequence[int], hospitals: int, **columns: Callable[[Any], Any]) -> Any:
        """The synthetic panel plus extra m6 predictors named C202 and up, each valued by ``columns[name](row)``, where None marks a missing value."""
        base = request(years=years, hospitals=hospitals)
        added = tuple(Feature(f"feature_matrix_county_context:{name}", "number", f"C{202 + index}", "county_context") for index, name in enumerate(columns))
        rows = tuple(dict(row, **{name: call(row) for name, call in columns.items()}) for row in base.data.rows)
        lists = {**base.feature_lists, "m6_fixed_effects": (*base.feature_lists["m6_fixed_effects"], *(feature.reference for feature in added))}
        return replace(base, data=Dataset(rows, (*base.data.features, *added), "HAI_1"), feature_lists=lists)

    def value_of(row: Any) -> float:
        """A deterministic predictor value that no other synthetic column explains."""
        return float((int(row["ccn"]) * 7 + row["window_year"] * 13) % 17)

    def fit_m6(changed: Any) -> Any:
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            return suite.fit_slot(changed, "m6_fixed_effects")

    def panel_fits_with_an_entirely_missing_predictor() -> None:
        """The reviewer's reproduction: one predictor with no value in any row used to leave no complete row, so m6 fitted nothing."""
        changed = panel_with(range(2019, 2023), 60, late=lambda row: None)
        result = fit_m6(changed)
        require(result.status == "fitted", f"m6 with one entirely missing predictor is {result.status}: {result.reason}")
        selection = result.details["panel_selection"]
        require(selection["learned_on"] == "fitting_rows", f"the selection does not say what it was learned on: {selection}")
        require(
            selection["dropped"] == [{"reference": "feature_matrix_county_context:late", "missing_fraction": 1.0}], f"wrong dropped predictors: {selection}"
        )
        require("feature_matrix_county_context:late" not in selection["kept_references"], "the missing predictor stayed in the kept set")
        prepare = result.pipeline.named_steps["prepare"]
        require(tuple(selection["kept_references"]) == prepare.kept_references_, "the recorded kept set is not the fitted design's kept set")
        require(result.details["dropped_incomplete_row_count"] == 0, "rows were dropped for a predictor that was left out")
        require(result.details["panel_fitting_rows"] == 180, f"panel rows: {result.details['panel_fitting_rows']}")
        _, holdout = changed.data.split()
        require("late" not in prepare.transform(holdout.rows).names, "the dropped predictor is in the design")
        record = result.details["mundlak"]
        require(record["status"] == "fitted" and "late" not in record["tested_columns"], f"the Mundlak test used the dropped predictor: {record}")
        require(record["numerator_degrees_of_freedom"] == len(record["tested_columns"]) > 0, f"q is not the number of tested slopes: {record}")

    def panel_drops_a_mostly_missing_predictor() -> None:
        changed = panel_with(range(2019, 2023), 60, late=lambda row: None if row["window_year"] < 2021 else value_of(row))
        result = fit_m6(changed)
        require(result.status == "fitted", f"m6 with a mostly missing predictor is {result.status}: {result.reason}")
        (dropped,) = result.details["panel_selection"]["dropped"]
        require(dropped["reference"].endswith(":late") and math.isclose(dropped["missing_fraction"], 2 / 3), f"wrong dropped record: {dropped}")
        require(result.details["panel_fitting_rows"] == 180 and result.details["dropped_incomplete_row_count"] == 0, "rows were lost to a dropped predictor")

    def sparse_panel(years: Sequence[int] = range(2019, 2023)) -> Any:
        """Five predictors, each missing for 12 of the 60 hospitals (20 percent of every year's rows), which together leave only the last three complete."""

        def column(index: int, start: int) -> Callable[[Any], Any]:
            def value(row: Any) -> Any:
                if start <= int(row["ccn"]) - 990000 < start + 12:
                    return None
                return float(np.random.default_rng([int(row["ccn"]), row["window_year"], index]).normal())

            return value

        return panel_with(years, 60, **{f"sparse_{index}": column(index, start) for index, start in enumerate((0, 12, 24, 36, 45))})

    def panel_learns_its_own_missing_threshold() -> None:
        """The live failure: at the shared half-missing threshold all five stay and complete cases leave no residual degree of freedom."""
        changed = sparse_panel()
        result = fit_m6(changed)
        require(result.status == "fitted", f"sparse predictors left m6 {result.status}: {result.reason}")
        selection = result.details["panel_selection"]
        declared = json.loads((Path(__file__).resolve().parents[2] / "config/training/models.json").read_text())["thresholds"]
        require(
            selection["maximum_missing_fraction"] == 0.05 == declared.get("panel_max_missing_fraction"), f"wrong recorded threshold: {selection} {declared}"
        )
        require(
            [(entry["reference"].rsplit(":", 1)[1], entry["missing_fraction"]) for entry in selection["dropped"]] == [(f"sparse_{n}", 0.2) for n in range(5)],
            f"wrong dropped predictors: {selection['dropped']}",
        )
        require(result.details["panel_fitting_rows"] == 180 and result.details["dropped_incomplete_row_count"] == 0, "rows were lost to a dropped predictor")

    def panel_threshold_keeps_exactly_five_percent() -> None:
        """Of 180 fitting rows, 9 missing is exactly 5 percent and stays, while 10 missing is above it and leaves."""

        def lacks(count: int) -> Callable[[Any], Any]:
            return lambda row: None if row["window_year"] == 2019 and int(row["ccn"]) - 990000 < count else value_of(row) + count * (int(row["ccn"]) % 5)

        result = fit_m6(panel_with(range(2019, 2023), 60, at=lacks(9), above=lacks(10)))
        require(result.status == "fitted", f"the boundary panel is {result.status}: {result.reason}")
        selection = result.details["panel_selection"]
        require([entry["reference"].rsplit(":", 1)[1] for entry in selection["dropped"]] == ["above"], f"wrong dropped predictors: {selection['dropped']}")
        require("feature_matrix_county_context:at" in selection["kept_references"], "a predictor missing exactly 5 percent was dropped")
        require(result.details["dropped_incomplete_row_count"] == 9, f"complete cases are wrong: {result.details['dropped_incomplete_row_count']}")

    def without_cmi(changed: Any, absent: Callable[[Any], bool]) -> Any:
        """``changed`` with CMI missing in the rows that ``absent`` picks."""
        rows = tuple(dict(row, cmi=None) if absent(row) else row for row in changed.data.rows)
        return replace(changed, data=replace(changed.data, rows=rows))

    def panel_holds_forced_cmi_to_the_shared_threshold() -> None:
        """Of 180 fitting rows, CMI and another predictor each lack 18 different ones: the predictor leaves, while CMI stays and filters complete cases."""

        def gappy(row: Any) -> float | None:
            return None if row["window_year"] == 2020 and int(row["ccn"]) - 990000 < 18 else value_of(row)

        changed = without_cmi(panel_with(range(2019, 2023), 60, gappy=gappy), lambda row: row["window_year"] == 2019 and int(row["ccn"]) - 990000 < 18)
        result = fit_m6(changed)
        require(result.status == "fitted", f"CMI missing in 10 percent left m6 {result.status}: {result.reason}")
        selection = result.details["panel_selection"]
        cmi = "feature_matrix_hospital_window:cmi"
        require({entry["reference"]: entry["missing_fraction"] for entry in selection["kept"]}.get(cmi) == 0.1, f"CMI is not kept at 10 percent: {selection}")
        require(selection["dropped"] == [{"reference": "feature_matrix_county_context:gappy", "missing_fraction": 0.1}], f"wrong dropped: {selection}")
        require((selection["maximum_missing_fraction"], selection.get("forced_maximum_missing_fraction")) == (0.05, 0.5), f"wrong thresholds: {selection}")
        require(selection.get("forced_references") == [cmi], f"the record does not name the forced covariate: {selection}")
        counts = result.details["dropped_incomplete_row_count"], result.details["panel_fitting_rows"]
        require(counts == (18, 162), f"CMI left the complete-case filter or the other predictor stayed in it: {counts}")
        require("cmi" in result.details["coefficients"], f"CMI is not in the fitted panel: {result.details['coefficients']}")

    def panel_refuses_a_forced_covariate_above_the_shared_threshold() -> None:
        """CMI missing in 91 of 180 fitting rows is above half, so the forced-covariate refusal fires and names that threshold."""
        base = request(range(2019, 2023), 60)
        result = fit_m6(without_cmi(base, lambda row: row["window_year"] == 2019 or row["window_year"] == 2020 and int(row["ccn"]) - 990000 < 31))
        require(result.status == "not_estimable" and "forced covariate" in result.reason, f"mostly missing forced CMI: {result.status} {result.reason}")
        require("half-missing" in result.reason, f"the refusal does not name the shared threshold: {result.reason}")

    def other_models_keep_the_half_missing_threshold() -> None:
        """The control: the same 20 percent predictors stay in the Elastic Net, and only a predictor missing in more than half of the rows leaves it."""
        changed = sparse_panel()
        references = changed.feature_lists["m6_fixed_effects"]
        late = Feature("feature_matrix_county_context:late", "number", "C207", "county_context")
        rows = tuple(dict(row, late=None if row["window_year"] < 2021 else value_of(row)) for row in changed.data.rows)
        data = Dataset(rows, (*changed.data.features, late), "HAI_1")
        changed = replace(changed, data=data, feature_lists={**changed.feature_lists, "m2_elastic_net": (*references, late.reference)})
        with libraries():
            result = suite.fit_slot(changed, "m2_elastic_net")
        require(result.status == "fitted", f"the Elastic Net control is {result.status}: {result.reason}")
        require(result.details["selected_references"] == list(references), f"the Elastic Net selection changed: {result.details['selected_references']}")
        fractions = result.details["training_missing_fraction"]
        require(all(fractions[f"feature_matrix_county_context:sparse_{n}"] == 0.2 for n in range(5)), f"wrong fractions: {fractions}")
        require(math.isclose(fractions[late.reference], 2 / 3), f"the mostly missing predictor has the wrong fraction: {fractions}")

    def panel_final_fit_selects_before_complete_cases() -> None:
        """Rows missing the sparse predictor are the rows that hold the other one, so complete cases on the full list leave nothing."""
        changed = panel_with(
            range(2019, 2023),
            60,
            sparse=lambda row: None if int(row["ccn"]) % 60 >= 2 else value_of(row),
            part=lambda row: None if int(row["ccn"]) % 60 < 2 else value_of(row) + 1.0,
        )
        training, _ = changed.data.split()
        result = fit_m6(changed)
        require(result.status == "fitted", f"the final fit did not select before complete cases: {result.status} {result.reason}")
        selection = result.details["panel_selection"]
        require([entry["reference"] for entry in selection["dropped"]] == ["feature_matrix_county_context:sparse"], f"wrong dropped predictors: {selection}")
        require("feature_matrix_county_context:part" in selection["kept_references"], "the kept predictor was dropped")
        part = "feature_matrix_county_context:part"
        original = sum(row["part"] is None for row in training.rows) / len(training.rows)
        require(0 < original <= 0.05, f"the fixture does not hold a kept predictor with a nonzero original missing share: {original}")
        kept_fractions = {entry["reference"]: entry["missing_fraction"] for entry in selection["kept"]}
        require(list(kept_fractions) == list(selection["kept_references"]), f"the kept fractions do not follow the kept references: {selection}")
        require(math.isclose(kept_fractions[part], original), f"a kept predictor lost its original missing fraction: {kept_fractions[part]} != {original}")
        require(selection["dropped"][0]["missing_fraction"] > 0.05 >= max(kept_fractions.values()), "kept and dropped fractions do not meet at the threshold")
        require(result.details["training_missing_fraction"][part] == 0.0, "the complete-row fraction is not recorded separately from the original one")
        left = sum(row["part"] is not None for row in training.rows)
        require(result.details["panel_fitting_rows"] == left, f"complete cases were not kept on the kept set: {result.details['panel_fitting_rows']} != {left}")
        require(result.details["dropped_incomplete_row_count"] == len(training.rows) - left, "the incomplete row count is wrong")
        require("part" in result.details["mundlak"]["tested_columns"], "the Mundlak test lost the kept predictor")

    def panel_fold_selection_ignores_validation_rows() -> None:
        """Fold fitting rows 2018 to 2020: 12 of 180 missing drops the predictor, while counting the 60 complete 2021 validation rows would keep it."""

        def tuned(late: Callable[[Any], Any]) -> list[dict[str, Any]]:
            changed = panel_with(range(2018, 2023), 60, late=late)
            training, _ = changed.data.split()
            with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
                _, audit = suite._tune(changed, "m6_fixed_effects", False, training)
            require(audit and audit[0]["status"] == "fitted", f"the m6 tuning did not fit: {audit}")
            return audit[0]["folds"]

        def early_gap(row: Any) -> bool:
            return row["window_year"] < 2021 and int(row["ccn"]) < 990004

        present = tuned(lambda row: None if early_gap(row) else value_of(row))
        absent = tuned(lambda row: None if early_gap(row) or row["window_year"] == 2021 else value_of(row))
        for folds in (present, absent):
            require(len(folds) == 1 and folds[0]["fitting_rows"] == 180, f"unexpected folds: {folds}")
            require(
                not any(reference.endswith(":late") for reference in folds[0]["selected_references"]), "validation rows kept a predictor the fitting rows drop"
            )
        kept = tuned(lambda row: None if row["window_year"] == 2021 else value_of(row))
        require(any(reference.endswith(":late") for reference in kept[0]["selected_references"]), "validation rows removed a predictor the fitting rows keep")
        require(kept[0]["fitting_rows"] == 180, "validation rows changed which fitting rows are complete")

    def thin_first_year(years: Sequence[int]) -> Any:
        """Only six hospitals have a 2018 window and each lacks one predictor there: under 5 percent of every fitting set, so the selection keeps it and
        complete cases remove the whole year."""
        changed = panel_with(years, 60, early=lambda row: None if row["window_year"] == 2018 else value_of(row))
        rows = tuple(row for row in changed.data.rows if row["window_year"] != 2018 or int(row["ccn"]) < 990006)
        return replace(changed, data=replace(changed.data, rows=rows))

    def panel_tuning_drops_a_fold_that_loses_a_fitting_year() -> None:
        """Training years 2018 to 2022: the 2021 fold fits on 2018 to 2020, and complete cases remove 2018, leaving two years; the 2022 fold keeps three."""
        changed = thin_first_year(range(2018, 2024))
        result = fit_m6(changed)
        require(result.status == "fitted", f"a short first fold stopped the m6 tuning: {result.status} {result.reason}")
        tuning = result.details["tuning"]
        fitted = [record for record in tuning if record["status"] == "fitted"]
        require(len(fitted) == 1 and [fold["fitting_rows"] for fold in fitted[0]["folds"]] == [180], f"the later fold did not tune: {tuning}")
        (dropped,) = [record for record in tuning if record["status"] == "fold_dropped"]
        require(dropped["validation_year"] == 2021 and dropped["fitting_years"] == 2, f"the dropped fold is not recorded with its year and count: {dropped}")
        require("at least 3 fitting years" in dropped["reason"], f"the dropped fold does not give its reason: {dropped}")

    def panel_tuning_with_every_fold_short_takes_the_first_option() -> None:
        """Training years 2018 to 2021 give one fold, and it loses 2018: the first option stands with a not_estimable record, and the final fit still runs."""
        changed = thin_first_year(range(2018, 2023))
        result = fit_m6(changed)
        require(result.status == "fitted", f"every short fold stopped the m6 fit: {result.status} {result.reason}")
        tuning = result.details["tuning"]
        require(tuning[0]["status"] == "not_estimable" and "no time-ordered validation fold" in tuning[0]["reason"], f"wrong first tuning record: {tuning}")
        (dropped,) = [record for record in tuning if record["status"] == "fold_dropped"]
        require(dropped["validation_year"] == 2021 and dropped["fitting_years"] == 2, f"the dropped fold is not recorded: {dropped}")

    def panel_tuning_skips_a_fold_with_no_repeated_hospital() -> None:
        """The reviewer's reproduction: before 2021 every hospital has one window, so the 2021 fold keeps no row; the 2022 fold still tunes."""
        base = request(range(2018, 2024), 60)
        rows = tuple(row for row in base.data.rows if row["window_year"] >= 2021 or row["window_year"] == 2018 + int(row["ccn"]) % 3)
        result = fit_m6(replace(base, data=replace(base.data, rows=rows)))
        require(result.status == "fitted", f"an empty fold stopped the m6 tuning: {result.status} {result.reason}")
        dropped = [record for record in result.details["tuning"] if record["status"] == "fold_dropped"]
        require([record["fitting_years"] for record in dropped] == [0], f"the empty fold is not recorded with zero years: {dropped}")

    def panel_failure_keeps_the_tuning_audit() -> None:
        """The reviewer's reproduction: CMI missing in 2018 and 2021 drops the fold and then fails the final fit; the failure keeps the dropped-fold record."""
        base = request(range(2018, 2023), 60)
        rows = tuple(dict(row, cmi=None) if row["window_year"] in {2018, 2021} else row for row in base.data.rows)
        result = fit_m6(replace(base, data=replace(base.data, rows=rows)))
        require(result.status == "not_estimable", f"the final fit was expected to fail: {result.status} {result.reason}")
        tuning = result.details.get("tuning", [])
        require(any(record["status"] == "fold_dropped" for record in tuning), f"the failure lost the tuning audit: {result.details}")

    def panel_every_option_failing_keeps_the_option_reasons() -> None:
        """Every grid option fails in the tuning folds, so the final fit never runs: the result still carries each option's reason in its tuning audit."""
        from scripts.training.models.common import NotEstimable

        changed = request(range(2018, 2023), 60)
        options = suite._grid(changed.config["slots"]["m6_fixed_effects"]["grid"])
        with libraries(), patch.object(panel, "native_fits", side_effect=NotEstimable("singular within design")):
            result = suite.fit_slot(changed, "m6_fixed_effects")
        require(result.status == "not_estimable", f"every failing option was expected to leave m6 not estimable: {result.status} {result.reason}")
        tuning = result.details.get("tuning", [])
        require(len(tuning) == len(options), f"the failure lost the tuning audit: {result.details}")
        require(
            all(record["status"] == "not_estimable" and "singular within design" in record["reason"] for record in tuning),
            f"an option lost its reason: {tuning}",
        )
        require([record["parameters"] for record in tuning] == list(options), f"the options are not recorded in order: {tuning}")

    def panel_every_option_failing_after_a_dropped_fold_keeps_the_dropped_fold() -> None:
        """Training years 2018 to 2022: the 2021 fold loses 2018 to the panel filters and is dropped, and every option fails on the 2022 fold. The failure keeps
        each option's reason and the dropped fold with its validation year, fitting-year count and reason."""
        from scripts.training.models.common import NotEstimable

        changed = thin_first_year(range(2018, 2024))
        options = suite._grid(changed.config["slots"]["m6_fixed_effects"]["grid"])
        with libraries(), patch.object(panel, "native_fits", side_effect=NotEstimable("singular within design")):
            result = suite.fit_slot(changed, "m6_fixed_effects")
        require(result.status == "not_estimable", f"every option failing was expected to leave m6 not estimable: {result.status} {result.reason}")
        tuning = result.details.get("tuning", [])
        failed = [record for record in tuning if record["status"] == "not_estimable"]
        require([record["parameters"] for record in failed] == list(options), f"the failed options are not recorded in order: {tuning}")
        require(all("singular within design" in record["reason"] for record in failed), f"an option lost its reason: {failed}")
        folds = [record for record in tuning if record["status"] == "fold_dropped"]
        require(len(folds) == 1, f"the failure lost the dropped fold: {tuning}")
        (dropped,) = folds
        require(dropped["validation_year"] == 2021 and dropped["fitting_years"] == 2, f"the dropped fold lost its year or count: {dropped}")
        require("at least 3 fitting years" in dropped["reason"], f"the dropped fold lost its reason: {dropped}")
        require(len(tuning) == len(options) + 1, f"the audit holds more than the options and the dropped fold: {tuning}")

    def panel_with_few_clusters_reports_the_tested_slopes() -> None:
        changed = panel_with(range(2019, 2023), 40, late=lambda row: None)
        result = fit_m6(changed)
        record = result.details["mundlak"]
        require(result.status == "fitted", f"fewer than 50 hospitals stopped the fit: {result.status} {result.reason}")
        require(
            record["status"] == "not_estimable" and "at least 50 hospital clusters" in record["reason"] and record["clusters"] == 40, f"wrong refusal: {record}"
        )
        require(record["tested_columns"] and "late" not in record["tested_columns"], f"the refusal does not name the tested slopes: {record}")
        require(record["numerator_degrees_of_freedom"] == len(record["tested_columns"]), f"the refusal does not report q: {record}")

    def panel_selection_is_in_the_run_result() -> None:
        changed = panel_with(range(2019, 2023), 60, late=lambda row: None)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_model(changed, "m6")
        payload = output.to_result()
        require(payload["fitted_parameters"]["m6_fixed_effects"]["panel_selection"]["dropped"], "the kept set is not in the result")
        record = output.research["hospital_effects"]
        require(record["status"] == "fitted" and "late" not in record["tested_columns"], f"the RQ6 record used the dropped predictor: {record}")
        json.dumps(payload, sort_keys=True, allow_nan=False)

    def panel_without_repeated_hospitals_stays_not_estimable() -> None:
        base = request(years=range(2019, 2023), hospitals=120)
        rows = tuple(row for row in base.data.rows if row["window_year"] == 2022 or row["window_year"] == 2019 + int(row["ccn"]) % 3)
        single = replace(base, data=replace(base.data, rows=rows))
        result = fit_m6(single)
        require(
            result.status == "not_estimable" and "no complete repeated training hospitals" in result.reason,
            f"a panel with no repeated hospital: {result.status} {result.reason}",
        )
        no_cmi = panel_with(range(2019, 2023), 60, late=value_of)
        absent = replace(no_cmi, data=replace(no_cmi.data, rows=tuple(dict(row, cmi=None) for row in no_cmi.data.rows)))
        result = fit_m6(absent)
        require(result.status == "not_estimable" and "forced covariate" in result.reason, f"a missing forced covariate: {result.status} {result.reason}")

    def shap_failure() -> None:
        from scripts.training.model_test_support import TreeExplainer

        with libraries():
            fitted = suite.fit_slot(req, "m4_boosting")
            _, holdout = req.data.split()
            original = TreeExplainer.shap_values

            def wrong(self: Any, x: Any, *, check_additivity: bool) -> Any:
                return original(self, x, check_additivity=check_additivity) + 1.0

            with patch.object(TreeExplainer, "shap_values", wrong):
                rejects(lambda: shap_values(fitted.pipeline, holdout.rows, 12, 8, Deadline.after(10)), "additivity")

    def mediation_separation() -> None:
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": measure,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "alignment_status": "aligned",
                "period_end": date(row["window_year"] - 1, 12, 31),
            }
            for row in req.data.rows
            for measure in ("PSI_90", "PSI_13")
        )
        resample = mediation.hospital_resamples

        def hospital_blocks(entities: Any, draws: int, seed: int) -> Any:
            for positions in resample(entities, draws, seed):
                counts = np.bincount(positions, minlength=len(entities))
                for entity in set(entities):
                    require(len(set(counts[[index for index, value in enumerate(entities) if value == entity]])) == 1, "bootstrap split a hospital's windows")
                yield positions

        with libraries(), patch.object(mediation, "hospital_resamples", side_effect=hospital_blocks):
            output = mediation.analyze_mediation(req.data, mediator_rows, req.process_references, (req.cmi_reference,), req.config, Deadline.after(30))
        require(set(output["mediators"]) == {"PSI_90", "PSI_13"}, "both owner-authorized mediators must be analyzed")
        require(all(value["status"] == "fitted" for value in output["mediators"].values()), "mediation did not estimate its association")
        require(all(value["interpretation"] == "associational" for value in output["mediators"].values()), "mediation claims causation")
        require(
            all(effect["interval"][0] < effect["interval"][1] for value in output["mediators"].values() for effect in value["effects"].values()),
            "mediation bootstrap did not refit resampled hospitals",
        )
        future = (dict(mediator_rows[0], period_end=date(2020, 1, 1)), *mediator_rows[1:])
        with libraries():
            rejects(
                lambda: mediation.analyze_mediation(req.data, future, req.process_references, (req.cmi_reference,), req.config, Deadline.after(30)),
                "before the outcome",
            )

    def hac_join() -> None:
        plan = hac_validation.HacPlan(2023, 2025, 2021, (2023,))
        predictions = tuple({"spine_key": f"{990000 + i}:2023", "predicted": float(i), "observed": 0.0} for i in range(8))
        flags = tuple({"spine_key": f"{990000 + i}:2023", "fiscal_year": 2025, "value_number": int(i >= 6), "alignment_status": "aligned"} for i in range(7))
        output = hac_validation.validate_hac(predictions, flags, plan, Deadline.after(10))
        require(output["status"] == "fitted", "explicit HAC program-year mapping was not used")
        require(output["missing_flags"] == 1 and output["matched_hospitals"] == 7, "missing HAC flags became negative flags")
        require(output["auc"] == 1.0 and output["top_quartile_flagged_share"] == 0.5, "HAC ranking or quartile is wrong")
        require(hac_validation.validate_hac(predictions, (), plan, Deadline.after(10))["status"] == "not_run", "missing HAC source must not fail training")
        other = hac_validation.HacPlan(2023, 2024, 2021, (2023,))
        require(hac_validation.validate_hac(predictions, flags, other, Deadline.after(10))["status"] == "not_run", "wrong program year joined")
        rejects(lambda: hac_validation.validate_hac(predictions, (*flags, flags[0]), plan, Deadline.after(10)), "duplicate HAC")
        # The extract keeps the hospital-windows that HAC did not publish or whose period did not match: they carry no fiscal year and no flag.
        unaligned = (
            {"spine_key": "990007:2023", "fiscal_year": None, "value_number": None, "alignment_status": "not_in_source"},
            {"spine_key": "990007:2022", "fiscal_year": None, "value_number": None, "alignment_status": "not_in_source"},
            {"spine_key": "990008:2023", "fiscal_year": None, "value_number": None, "alignment_status": "no_matching_period"},
            # Veterans Affairs CCNs end in a letter; HAC does not publish them.
            {"spine_key": "99001F:2023", "fiscal_year": None, "value_number": None, "alignment_status": "not_in_source"},
        )
        kept = hac_validation.validate_hac(predictions, (*flags, *unaligned), plan, Deadline.after(10))
        compared = ("status", "matched_hospitals", "missing_flags", "auc", "top_quartile_flagged_share")
        require({key: kept[key] for key in compared} == {key: output[key] for key in compared}, "unaligned HAC rows without a fiscal year changed the result")
        aligned_without_year = {"spine_key": "990007:2023", "fiscal_year": None, "value_number": 1, "alignment_status": "aligned"}
        rejects(lambda: hac_validation.validate_hac(predictions, (*flags, aligned_without_year), plan, Deadline.after(10)), "lacks a program fiscal year")
        rejects(lambda: hac_validation.plan_validation({2023: 8, 2022: 8, 2021: 8}, {}, {2025: (2022, 2023)}), "year mapping")

    def shared_missing_indicators() -> None:
        changed_rows = tuple(dict(row, process=None, extra=None) if int(row["ccn"]) % 6 == 0 else dict(row) for row in req.data.rows)
        data = replace(req.data, rows=changed_rows)
        lists = {**req.feature_lists, "m1_ols": tuple(feature.reference for feature in data.features)}
        changed = replace(req, data=data, feature_lists=lists)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            results = {}
            for slot in SLOTS:
                results[slot] = suite.fit_slot(changed, slot)
                require(results[slot].status == "fitted", f"shared missing indicators made {slot} non-estimable: {results[slot].reason}")
            nested = research_tests.nested_comparison(changed)
        require(nested["status"] == "fitted", "shared missing indicators prevented the nested test")
        training, holdout = data.split()
        transform = FoldPreprocessor(data.features).fit(training.rows)
        design = transform.transform(holdout.rows)
        require(design.names.count("process__missing") == 1 and "extra__missing" not in design.names, "duplicate indicator was retained")
        require(transform.indicator_aliases_ == {"extra__missing": "process__missing"}, "indicator aliases were not recorded")
        require(results["m5_spatial"].details["indicator_aliases"] == transform.indicator_aliases_, "result lost the indicator mapping")
        require(results["m6_fixed_effects"].details["indicator_aliases"] == {}, "the panel model kept missing-value indicators")
        masked = np.asarray([row["extra"] is None for row in training.rows], dtype=float)
        learned = transform.transform(training.rows)
        require(np.array_equal(masked, learned.matrix[:, learned.names.index("process__missing")]), "indicator deduplication lost fitting-row information")
        constant_rows = tuple(dict(row, extra=3.0) for row in training.rows)
        constant = FoldPreprocessor(data.features).fit_transform(constant_rows)
        require("extra" not in constant.names, "constant numeric predictor was retained")
        transform = FoldPreprocessor(data.features).fit(constant_rows)
        require(transform.constant_columns_ == {"extra": 3.0}, "constant predictor value was not recorded")
        rejects(
            lambda: FoldPreprocessor(data.features, forced=(req.cmi_reference,)).fit(tuple(dict(row, cmi=1.0) for row in training.rows)), "forced covariate"
        )

        rng = np.random.default_rng(1593)
        categories = (
            Feature("feature_matrix_care_compare:kind_a", "category", family="care_compare"),
            Feature("feature_matrix_care_compare:kind_b", "category", family="care_compare"),
        )
        category_rows = tuple(
            dict(
                row, kind_a=None if int(row["ccn"]) % 6 == 0 else str(rng.integers(0, 3)), kind_b=None if int(row["ccn"]) % 6 == 0 else str(rng.integers(0, 4))
            )
            for row in req.data.rows
        )
        for category_count, numeric_missing in ((2, False), (1, True), (2, True)):
            features = (
                *categories[:category_count],
                *req.data.features[:2],
                replace(req.data.features[2], reference="feature_matrix_care_compare:extra", family="care_compare", control="C120"),
            )
            rows = tuple(dict(row, extra=None) if numeric_missing and int(row["ccn"]) % 6 == 0 else dict(row) for row in category_rows)
            if category_count == 1:
                rows = tuple({key: value for key, value in row.items() if key != "kind_b"} for row in rows)
            data = replace(req.data, rows=rows, features=features)
            references = tuple(feature.reference for feature in features)
            changed = replace(req, data=data, feature_lists={**req.feature_lists, **dict.fromkeys(SLOTS, references)})
            with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
                for slot in SLOTS:
                    fitted = suite.fit_slot(changed, slot)
                    require(fitted.status == "fitted", f"categorical shared missing indicators made {slot} non-estimable: {fitted.reason}")
                require(research_tests.nested_comparison(changed)["status"] == "fitted", "categorical shared missingness prevented nesting")
                if numeric_missing:
                    extra_reference = features[-1].reference
                    fitted = suite.fit_slot(changed, "m1_ols")
                    joint = joint_test(changed, fitted, (extra_reference,))
                    nested_alias = research_tests.nested_comparison(
                        replace(changed, feature_lists={**changed.feature_lists, "rq4_reduced": (extra_reference,)})
                    )
                    require(joint["numerator_degrees_of_freedom"] == 2, "joint test lost a categorical canonical missing indicator")
                    require(
                        nested_alias["extra_degrees_of_freedom"] == (4 if category_count == 1 else 7),
                        "nested test lost a categorical canonical missing indicator",
                    )
            training, holdout = data.split()
            transform = FoldPreprocessor(features).fit(training.rows)
            learned, scored = transform.transform(training.rows), transform.transform(holdout.rows)
            aliases = {"kind_b__missing": "kind_a__missing"} if category_count == 2 else {}
            if numeric_missing:
                aliases["extra__missing"] = "kind_a__missing"
            require(transform.indicator_aliases_ == aliases, "categorical indicator aliases were not recorded")
            require(all(reference in transform.kept_references_ for reference in references), "categorical repair silently dropped a predictor")
            null_index = learned.names.index("kind_a__missing")
            require(np.array_equal(learned.matrix[:, null_index], [row["kind_a"] is None for row in training.rows]), "categorical null indicator changed")
            require(np.array_equal(scored.matrix[:, null_index], [row["kind_a"] is None for row in holdout.rows]), "scoring changed categorical null coding")
            for feature in features[:category_count]:
                counts = {value: sum(row[feature.name] == value for row in training.rows) for value in ("0", "1", "2", "3")}
                expected = min(counts, key=lambda value: (-counts[value], value))
                require(transform.categories_[feature.reference][0] == expected, "categorical reference is not the fitting-row non-null mode")
                require(null_index in learned.columns_for((feature.reference,)), "categorical indicator alias lost source ownership")
            if numeric_missing:
                require(null_index in learned.columns_for((features[-1].reference,)), "numeric indicator alias lost categorical canonical ownership")
            reversed_design = FoldPreprocessor(tuple(reversed(features))).fit_transform(training.rows)
            require(
                np.linalg.matrix_rank(np.column_stack((np.ones(len(training.rows)), reversed_design.matrix))) == reversed_design.matrix.shape[1] + 1,
                "shared indicator repair depends on predictor order",
            )
        from scripts.training.models.elastic import ElasticRegressor

        features = (categories[0], *req.data.features)
        rows = tuple(
            {key: (None if key == "cmi" and row["kind_a"] is None else value) for key, value in row.items() if key != "kind_b"} for row in category_rows
        )
        median = float(np.median([row["cmi"] for row in rows if row["cmi"] is not None]))
        observed = np.asarray([7 + 2 * (median if row["cmi"] is None else row["cmi"]) + 3 * (row["cmi"] is None) for row in rows])
        design = FoldPreprocessor(features, forced=(req.cmi_reference,)).fit_transform(rows)
        with libraries():
            elastic = ElasticRegressor(100000.0, 0.5, (req.cmi_reference,), 73).fit(design, observed)
        require(np.allclose(elastic.predict(design), observed, atol=1e-9), "categorical canonical indicator penalized forced CMI")

    def nested_indicator_alias_ownership() -> None:
        features = (req.data.features[2], req.data.features[0], req.data.features[1])
        rows = tuple(dict(row, process=None, extra=None) if int(row["ccn"]) % 6 == 0 else dict(row) for row in req.data.rows)
        references = tuple(feature.reference for feature in features)
        changed = replace(
            req, data=replace(req.data, rows=rows, features=features), feature_lists={**req.feature_lists, "m1_ols": references, "m2_elastic_net": references}
        )
        with libraries():
            result = research_tests.nested_comparison(changed)
            fitted = suite.fit_slot(changed, "m1_ols")
            joint = joint_test(changed, fitted, req.process_references)
        require(result["extra_degrees_of_freedom"] == 2, "nested reduced design lost an aliased missing indicator")
        require(joint["numerator_degrees_of_freedom"] == 2, "joint process test lost an aliased missing indicator")

    def tuning_prepares_each_fold_once() -> None:
        calls: list[frozenset[str]] = []
        original = FoldPreprocessor.fit

        def tracked(self: Any, values: Any, y: Any = None) -> Any:
            calls.append(frozenset(row["spine_key"] for row in getattr(values, "rows", values)))
            return original(self, values, y)

        with libraries(), patch.object(FoldPreprocessor, "fit", tracked):
            result = suite.fit_slot(req, "m2_elastic_net")
        require(result.status == "fitted", "cached-fold tuning did not fit")
        training, holdout = req.data.split()
        folds = len({row["window_year"] for row in training.rows}) - 1
        require(len(calls) == folds + 1, "tuning refitted preprocessing for each grid option")
        require(calls[-1] == frozenset(training.keys), "final preprocessing did not refit all training rows")
        require(all(not (keys & set(holdout.keys)) for keys in calls), "holdout entered cached preprocessing")

    def excluded_controls_from_column_names() -> None:
        for column in ("c281__value__number", "c283__lower_limits__number", "e038__value__number"):
            for declared in ("", "C119"):
                feature = Feature("feature_matrix_hac:" + column, "number", declared)
                rows = tuple(dict(row, **{column: 0.1}) for row in req.data.rows)
                rejects(partial(Dataset, rows, (*req.data.features, feature), "HAI_1"), "excluded")

    def panel_effect_normalization() -> None:
        from types import SimpleNamespace

        training, _ = req.data.split()
        prepared_panel = FoldPreprocessor(training.features).fit_transform(training.rows)
        entities = tuple(row["ccn"] for row in training.rows)
        years = tuple(row["window_year"] for row in training.rows)
        names = ("intercept", *prepared_panel.names)
        matrix = np.column_stack((np.ones(len(training.rows)), prepared_panel.matrix))
        reference = panel_standin(training.y, matrix, entities, years, names)

        class Series:
            def __init__(self, values: Any, **kwargs: Any) -> None:
                self.values = values
                self.index = tuple(values) if isinstance(values, dict) else ()

            def to_dict(self) -> Any:
                return dict(self.values)

        class Effects:
            @property
            def iloc(self) -> Any:
                return self

            def __getitem__(self, key: Any) -> Any:
                return self

            def groupby(self, **kwargs: Any) -> Any:
                return self

            def mean(self) -> Any:
                return self

            def to_dict(self) -> Any:
                return {entity: reference.effects[entity] + reference.fixed["intercept"] for entity in set(entities)}

        class Native:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            def fit(self, **kwargs: Any) -> Any:
                return SimpleNamespace(nobs=len(training.rows), params=Series(reference.fixed), estimated_effects=Effects(), loglik=-10.0)

        fixture_effects = Effects().iloc[:, 0].groupby(level="ccn").mean().to_dict()
        require(set(fixture_effects) == set(entities), "panel effect fixture lost its native indexing interface")
        fake_pandas = SimpleNamespace(MultiIndex=SimpleNamespace(from_arrays=lambda *args, **kwargs: None), DataFrame=Series, Series=Series)
        fake_panel = SimpleNamespace(PanelOLS=Native, RandomEffects=Native)
        original_import = panel.importlib.import_module

        def load(name: str, package: Any = None) -> Any:
            return {"pandas": fake_pandas, "linearmodels.panel": fake_panel}.get(name) or original_import(name, package)

        with patch.object(panel.importlib, "import_module", side_effect=load):
            result = panel.native_fits(training.y, matrix, entities, years, names)
        beta = np.asarray([result.fixed[name] for name in names])
        predicted = matrix @ beta + np.asarray([result.effects[entity] for entity in entities])
        require(abs(float(np.mean(training.y - predicted))) < 1e-10, "panel hospital effects double-counted the intercept")
        with libraries(), patch.object(panel, "native_fits", return_value=result):
            fitted = panel.PanelRegressor().fit(prepared_panel, training.y)
        require(abs(float(np.mean(training.y - fitted.predict(prepared_panel)))) < 1e-10, "panel fitted residual mean is not zero")

    def result_has_aggregate_panel_counts() -> None:
        rows = tuple(row for row in req.data.rows if row["ccn"] != "990000" or row["window_year"] in (2020, 2023))
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(replace(req, data=replace(req.data, rows=rows)))
        payload = output.to_result()
        text = json.dumps(payload, sort_keys=True)
        require(all(row["ccn"] not in text for row in req.data.rows), "canonical result contains hospital identifiers")
        details = payload["fitted_parameters"]["m6_fixed_effects"]
        require(details["training_hospitals_by_window_count"] == {"3": 47}, "panel window histogram is wrong")
        require(details["dropped_singleton_hospital_count"] == 1, "panel singleton aggregate is wrong")

    def nested_and_joint_values() -> None:
        references = tuple(feature.reference for feature in req.data.features)
        changed = replace(
            req,
            feature_lists={**req.feature_lists, "m1_ols": references, "rq4_reduced": (req.process_references[0],)},
            process_references=(references[0], references[2]),
        )
        training, _ = changed.data.split()
        y = training.y
        columns = np.asarray([[1.0, row["process"], row["cmi"], row["extra"]] for row in training.rows])
        reduced = columns[:, [0, 1]]
        joint_reduced = columns[:, [0, 2]]
        full_error = y - columns @ np.linalg.lstsq(columns, y, rcond=None)[0]
        reduced_error = y - reduced @ np.linalg.lstsq(reduced, y, rcond=None)[0]
        full_ssr, reduced_ssr = float(full_error @ full_error), float(reduced_error @ reduced_error)
        degrees = len(y) - columns.shape[1]
        expected_f = ((reduced_ssr - full_ssr) / 2) / (full_ssr / degrees)
        expected_lr = len(y) * math.log(reduced_ssr / full_ssr)
        joint_error = y - joint_reduced @ np.linalg.lstsq(joint_reduced, y, rcond=None)[0]
        expected_joint_f = ((float(joint_error @ joint_error) - full_ssr) / 2) / (full_ssr / degrees)
        with libraries() as replacements:
            result = research_tests.nested_comparison(changed)
            fitted = suite.fit_slot(changed, "m1_ols")
            joint = joint_test(changed, fitted, changed.process_references)
        require(math.isclose(result["f_statistic"], expected_f, rel_tol=1e-10), "nested F differs from the independent sums of squares")
        require(math.isclose(result["likelihood_ratio"], expected_lr, rel_tol=1e-10), "nested likelihood ratio differs from the Gaussian likelihood")
        require(result["extra_degrees_of_freedom"] == 2, "nested numerator degrees of freedom changed")
        require(math.isclose(joint["f_statistic"], expected_joint_f, rel_tol=1e-10), "joint F differs from the independent sums of squares")
        require(joint["numerator_degrees_of_freedom"] == 2 and joint["denominator_degrees_of_freedom"] == degrees, "joint F degrees of freedom changed")
        require(
            replacements["scipy.stats"].f.calls == [(result["f_statistic"], 2, degrees), (joint["f_statistic"], 2, degrees)],
            "F tails received wrong numerator or residual degrees of freedom",
        )
        require(replacements["scipy.stats"].chi2.calls == [(result["likelihood_ratio"], 2)], "nested likelihood tail received wrong degrees of freedom")

    def mixed_values_and_unresolved_ownership() -> None:
        training, _ = req.data.split()
        matrix = np.asarray([[1.0, row["process"], row["cmi"], row["extra"]] for row in training.rows])
        residual = training.y - matrix @ np.linalg.lstsq(matrix, training.y, rcond=None)[0]
        ownership = np.asarray([row["control_type_code"] for row in training.rows])
        variance = max(float(np.var([np.mean(residual[ownership == group]) for group in sorted(set(ownership))])), 0.01)
        residual_variance = float(residual @ residual) / (len(residual) - matrix.shape[1])
        with libraries() as replacements:
            replacements["scipy.stats"].chi2 = type("Tail", (), {"sf": staticmethod(lambda statistic, df: 0.2 if statistic == 6 and df == 1 else -1)})
            result = suite.fit_slot(req, "m3_mixed")
        require(result.status == "fitted" and result.details["likelihood_ratio"] == 6.0, "mixed likelihood ratio differs from the supplied log likelihoods")
        require(math.isclose(result.details["icc"], variance / (variance + residual_variance), rel_tol=1e-10), "mixed ICC differs from the variance ratio")
        require(result.details["p_value"] == 0.1, "mixed likelihood test lost its half chi-squared boundary weight")
        with libraries():
            absent = replace(req.data, rows=(dict(req.data.rows[0], control_type_code=None), *req.data.rows[1:]))
            failed = suite.fit_slot(replace(req, data=absent), "m3_mixed")
        require(
            failed.status == "fitted" and failed.details["excluded_missing_ownership"] == {"training": 1, "holdout": 0, "total": 1},
            "missing ownership exclusion or count is wrong",
        )
        with libraries() as replacements:
            mixed = replacements["statsmodels.api"].MixedLM
            original_fit = mixed.fit

            def zero_variance(self: Any, **kwargs: Any) -> Any:
                fitted = original_fit(self, **kwargs)
                fitted.cov_re = np.asarray([[0.0]])
                return fitted

            with patch.object(mixed, "fit", zero_variance):
                boundary = suite.fit_slot(req, "m3_mixed")
        require(boundary.status == "not_converged" and "singular variance" in boundary.reason, "zero ownership variance changed an unresolved rule")

    def boundary_request() -> Any:
        rows = [dict(row) for row in req.data.rows]
        no_ownership_effect(rows)
        return replace(req, data=replace(req.data, rows=tuple(rows)))

    def boundary_slot(operation: Any, script: dict[str, str]) -> tuple[Any, list[str]]:
        calls: list[str] = []
        with libraries() as replacements, patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit(script, calls)):
            return suite.fit_slot(operation, "m3_mixed"), calls

    # The four results of the live fit, as statsmodels gives them when the optimum is the zero variance.
    at_boundary = {"lbfgs": "broken", "bfgs": "below", "powell": "boundary", "nm": "boundary"}

    def fixed_only(operation: Any) -> tuple[Any, float, int, int]:
        """The fixed-only predictions on the holdout, the residual sum of squares, rows and coefficient count of the training fit, from plain least squares."""
        training, holdout = operation.data.split()
        parts = [np.asarray([[1.0, row["process"], row["cmi"], row["extra"]] for row in part.rows]) for part in (training, holdout)]
        beta = np.linalg.lstsq(parts[0], training.y, rcond=None)[0]
        residual = training.y - parts[0] @ beta
        groups = np.asarray([row["control_type_code"] for row in training.rows])
        require(max(abs(float(residual[groups == group].sum())) for group in set(groups)) < 1e-8, "the synthetic data still has an ownership effect")
        return parts[1] @ beta, float(residual @ residual), len(residual), parts[0].shape[1]

    def mixed_boundary_fit() -> None:
        operation = boundary_request()
        predictions, ssr, rows, width = fixed_only(operation)
        result, calls = boundary_slot(operation, at_boundary)
        require(result.status == "fitted", f"a zero-boundary fit was not counted as fitted: {result.status} {result.reason}")
        require(calls == ["lbfgs", "bfgs", "powell", "nm"], f"a boundary fit was accepted before every optimizer was tried: {calls}")
        found = result.details
        expected = {"boundary": True, "ownership_variance": 0.0, "icc": 0.0, "likelihood_ratio": 0.0, "p_value": 1.0, "optimizer": "powell", "reml": False}
        require(all(found.get(key) == value for key, value in expected.items()), f"boundary details: { {key: found.get(key) for key in expected} }")
        require(found["null_distribution"] == "half_point_mass_zero_half_chi_squared_1", "the boundary-aware likelihood test lost its null distribution")
        require(bool(found["boundary_reason"]), "a boundary fit gives no reason")
        outcomes = found["optimizer_outcomes"]
        require(
            [text.split(":")[0] for text in outcomes] == calls and "Random effects covariance is singular" in outcomes[0],
            f"the optimizer outcomes are not kept: {outcomes}",
        )
        log_likelihood = -rows / 2 * (math.log(2 * math.pi) + 1 + math.log(ssr / rows))
        require(math.isclose(found["residual_variance"], ssr / rows, rel_tol=1e-9), "the boundary residual variance is not the ML fixed-only one")
        require(math.isclose(found["aic"], -2 * log_likelihood + 2 * (width + 2), rel_tol=1e-9), "the boundary AIC does not count the ownership variance")
        require(math.isclose(found["bic"], -2 * log_likelihood + math.log(rows) * (width + 2), rel_tol=1e-9), "the boundary BIC differs")
        require(np.allclose(result.predictions, predictions, rtol=0, atol=1e-8), "boundary predictions are not those of the fixed-only design")
        model = result.pipeline.named_steps["model"]
        require(set(model.effects_) == {str(number) for number in range(6)} and set(model.effects_.values()) == {0.0}, f"effects: {model.effects_}")
        require(len(found["coefficients"]) == width, "boundary coefficients are incomplete")
        # A later optimizer is enough, and a clean attempt whose variance is exactly zero is a boundary fit too, with no further attempt.
        late, _calls = boundary_slot(operation, {"lbfgs": "linalg", "bfgs": "below", "powell": "boundary_unconverged", "nm": "boundary"})
        require(late.status == "fitted" and late.details.get("optimizer") == "nm" and late.details.get("boundary") is True, f"late witness: {late.reason}")
        clean, calls = boundary_slot(operation, {"lbfgs": "clean_zero"})
        require(clean.status == "fitted" and clean.details.get("boundary") is True and calls == ["lbfgs"], f"a clean zero variance: {clean.reason}")
        calls = []
        with libraries() as replacements, patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit(at_boundary, calls)):
            output = suite.fit_model(operation, "m3").to_result()
        require(output["test_statistics"]["ownership"].get("boundary") is True, "the ownership result does not say it is a boundary fit")
        require(output["p_values"] == {"ownership.p_value": 1.0}, f"the boundary p value is not reported: {output['p_values']}")
        require(output["selection"]["selected"] == "m3_mixed", "a boundary fit was left out of the holdout selection")
        with libraries():
            interior = suite.fit_slot(req, "m3_mixed")
        require(
            interior.status == "fitted" and not {"boundary", "boundary_reason", "optimizer_outcomes"} & set(interior.details),
            f"an interior fit changed: {sorted(interior.details)}",
        )

    def mixed_boundary_refusals() -> None:
        clean_data = boundary_request()
        refusals = (
            ("an ownership effect that every attempt missed", req, at_boundary, "a positive ownership variance is better"),
            ("an unconverged attempt above the fixed-only fit", clean_data, {**at_boundary, "bfgs": "above_unconverged"}, "above the fixed-only likelihood"),
            ("only linear-algebra errors", clean_data, dict.fromkeys(at_boundary, "linalg"), "no attempt converged at the zero-variance boundary"),
            (
                "a boundary point that did not converge",
                clean_data,
                {"lbfgs": "linalg", "bfgs": "below", "powell": "boundary_unconverged", "nm": "below"},
                "no attempt converged at the zero-variance boundary",
            ),
            (
                "an infinite likelihood alone",
                clean_data,
                {"lbfgs": "broken", "bfgs": "below", "powell": "below", "nm": "below"},
                "no attempt converged at the zero-variance boundary",
            ),
            (
                "a flagged variance that is not zero and does not beat the fixed-only fit",
                clean_data,
                {"lbfgs": "broken", "bfgs": "below", "powell": "flat_away_from_zero", "nm": "flat_away_from_zero"},
                "no attempt converged at the zero-variance boundary",
            ),
        )
        for label, operation, script, text in refusals:
            result, calls = boundary_slot(operation, script)
            require(result.status == "not_converged" and len(calls) == 4, f"{label} was counted as fitted: {result.status} {result.details} {calls}")
            require("did not converge with any of the optimizers" in result.reason and text in result.reason, f"{label} gives no named reason: {result.reason}")

    def small_effect_request() -> Any:
        """``boundary_request`` with a small offset added to each ownership group, so the ML optimum is a small positive variance."""
        base = boundary_request()
        rows = tuple(dict(row, hai_1__sir__number=row["hai_1__sir__number"] + 0.07 * (int(row["control_type_code"]) - 2.5)) for row in base.data.rows)
        return replace(base, data=replace(base.data, rows=rows))

    def mixed_boundary_warning_fit() -> None:
        operation = small_effect_request()
        training, _ = operation.data.split()
        matrix = np.asarray([[1.0, row["process"], row["cmi"], row["extra"]] for row in training.rows])
        ratio, gain = dense_profile_peak(training.y, matrix, [row["control_type_code"] for row in training.rows])
        require(gain > 0.2, f"the synthetic data has no clear positive optimum: {ratio} {gain}")
        # The attempt at the peak is kept wherever it stands among the optimizers.
        for script, expected in (
            ({"lbfgs": "broken", "bfgs": "below", "powell": "peak", "nm": "short_of_peak"}, "powell"),
            ({"lbfgs": "linalg", "bfgs": "below", "powell": "short_of_peak", "nm": "peak"}, "nm"),
        ):
            calls: list[str] = []
            with libraries() as replacements, patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit(script, calls)):
                result = suite.fit_slot(operation, "m3_mixed")
                tails = replacements["scipy.stats"].chi2.calls
                pooled = replacements["statsmodels.api"].OLS(training.y, matrix).fit()
            require(result.status == "fitted", f"a small positive variance flagged only by the boundary warning was not counted: {result.reason}")
            require(calls == ["lbfgs", "bfgs", "powell", "nm"], f"a flagged attempt was accepted before every optimizer was tried: {calls}")
            found = result.details
            model = result.pipeline.named_steps["model"]
            variance = ratio * pooled.ssr / len(training.y)
            require(found["optimizer"] == expected, f"the attempt at the profile peak was not kept: {found['optimizer']}")
            require(math.isclose(found["ownership_variance"], variance, rel_tol=1e-9), f"the positive variance is not the attempt's: {found}")
            require(math.isclose(found["icc"], variance / (variance + found["residual_variance"]), rel_tol=1e-12) and found["icc"] > 0, f"ICC: {found}")
            require(math.isclose(found["likelihood_ratio"], 2 * gain, rel_tol=1e-6), f"the likelihood ratio: {found['likelihood_ratio']}")
            require(tails == [(found["likelihood_ratio"], 1)], f"the p value did not use one chi-squared tail with one degree of freedom: {tails}")
            require(math.isclose(found["p_value"], 0.5 * math.exp(-found["likelihood_ratio"]), rel_tol=1e-12), f"p value: {found['p_value']}")
            require(math.isclose(found["aic"], pooled.aic - 2 * gain, rel_tol=1e-9), "the AIC is not the attempt's")
            require(math.isclose(found["bic"], pooled.bic - 2 * gain, rel_tol=1e-9), "the BIC is not the attempt's")
            wanted = {str(number): ratio * (number + 1) for number in range(6)}
            require(model.effects_ == wanted, f"the ownership effects are not the accepted attempt's: {model.effects_}")
            require(
                not {"boundary", "boundary_reason", "optimizer_outcomes"} & set(found),
                f"a positive-variance fit was flagged as a boundary fit: {sorted(found)}",
            )
        with libraries():
            interior = suite.fit_slot(req, "m3_mixed")
        require(set(found) == set(interior.details), f"the fit does not carry the fields of a normal fit: {sorted(found)}")
        # The profile only tells zero from positive: the highest flagged attempt above the fixed-only fit counts without being at the profile peak.
        short, _calls = boundary_slot(operation, dict.fromkeys(at_boundary, "short_of_peak"))
        require(short.status == "fitted" and short.details.get("optimizer") == "lbfgs" and "boundary" not in short.details, f"short: {short.reason}")
        calls = []
        with libraries() as replacements, patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit(script, calls)):
            output = suite.fit_model(operation, "m3").to_result()
        require("boundary" not in output["test_statistics"]["ownership"], "the ownership result calls a positive-variance fit a boundary fit")
        require(output["p_values"] == {"ownership.p_value": found["p_value"]}, f"the p value is not reported: {output['p_values']}")
        # A clean attempt still ends the sequence, even below an earlier flagged one.
        clean, calls = boundary_slot(operation, {"lbfgs": "above", "bfgs": "clean_positive"})
        require(clean.status == "fitted" and clean.details["optimizer"] == "bfgs" and calls == ["lbfgs", "bfgs"], f"a clean attempt: {clean.details}")
        # A clean zero variance ends the sequence; an earlier flagged attempt at the profile peak still stands.
        earlier, calls = boundary_slot(operation, {"lbfgs": "peak", "bfgs": "clean_zero"})
        require(earlier.status == "fitted" and earlier.details["optimizer"] == "lbfgs" and "boundary" not in earlier.details, f"earlier: {earlier.reason}")
        require(calls == ["lbfgs", "bfgs"], f"a clean zero variance did not end the sequence: {calls}")

    def mixed_boundary_warning_refusals() -> None:
        operation = small_effect_request()
        # Neither an attempt that anything else spoils nor one that stopped at the zero boundary is counted.
        for outcome in (
            "peak_unconverged",
            "peak_and_hessian",
            "peak_and_singular",
            "peak_and_numeric",
            "peak_other_text",
            "peak_other_class",
            "peak_singular_class",
            "stalled_at_zero",
        ):
            result, calls = boundary_slot(operation, dict.fromkeys(at_boundary, outcome))
            require(result.status == "not_converged" and len(calls) == 4, f"{outcome} was counted as fitted: {result.status} {result.details}")
            require("a positive ownership variance is better" in result.reason, f"{outcome} gives no named reason: {result.reason}")
        # An attempt at the peak below another attempt's finite likelihood is not counted, whatever keeps the higher one out.
        for higher in ("past_peak_unconverged", "past_peak_and_hessian"):
            result, _calls = boundary_slot(operation, {"lbfgs": "linalg", "bfgs": higher, "powell": "peak", "nm": "peak"})
            require(result.status == "not_converged", f"an attempt below {higher} was counted: {result.details}")
        # Level with the fixed-only fit falls to the zero-boundary rule; any likelihood above it, where no positive variance is better, refuses both.
        clean_data = boundary_request()
        level, _calls = boundary_slot(clean_data, dict.fromkeys(at_boundary, "level_at_zero"))
        require(level.status == "fitted" and level.details.get("boundary") is True, f"level with the fixed-only fit: {level.status} {level.reason}")
        above, _calls = boundary_slot(clean_data, dict.fromkeys(at_boundary, "zero_above"))
        require(above.status == "not_converged" and "above the fixed-only likelihood" in above.reason, f"above with no variance: {above.details}")

    def fit_replay(design: Any, y: Any, script: dict[str, Any]) -> Any:
        """Fit the mixed regressor on one design with each optimizer replaying a recorded result; the refusal text stands for a refused fit."""
        from scripts.training.models.common import NotConverged
        from scripts.training.models.mixed import MixedRegressor

        with libraries() as replacements, patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit(script, [])):
            try:
                return MixedRegressor().fit(design, y).details_
            except NotConverged as error:
                return str(error)

    def replay_design(x: Any, groups: Any) -> Any:
        from scripts.training.models.common import Prepared

        rows = tuple({"ccn": str(number), "control_type_code": str(group)} for number, group in enumerate(groups))
        return Prepared(x, ("x1", "x2", "x3"), ("a", "b", "c"), rows)

    unconverged = (False, 0.0014144, -0.19377, ((ON_BOUNDARY[0], "Maximum Likelihood optimization failed to converge. Check mle_retvals"),))

    def weak_peak(m: int, k: int, within: float, scale: float = 1.0, offset: float = 0.0) -> tuple[Any, Any]:
        """Six groups of sizes m, m, k, k, 20 and 20: the likelihood falls as the variance leaves zero and peaks again at a ratio near 0.01, by an amount
        that ``within``, the within-group energy, sets. The outcome is ``offset`` plus ``scale`` times the base outcome."""
        sizes = (m, m, k, k, 20, 20)
        groups = np.repeat(np.arange(6), sizes)
        noise = np.zeros(len(groups))
        noise[:2] = [math.sqrt(within / 2), -math.sqrt(within / 2)]
        noise[2 * m : 2 * m + k] = 1 / math.sqrt(2 * k)
        noise[2 * m + k : 2 * m + 2 * k] = -1 / math.sqrt(2 * k)
        x = np.zeros((len(groups), 3))
        for column in range(3):
            x[2 + 2 * column, column] = 1
            x[3 + 2 * column, column] = -1
        return replay_design(x, groups), offset + scale * (2 + x @ [0.4, 0.7, 0.2] + noise)

    def mixed_profile_unequal_groups() -> None:
        # Group sizes 900, 900, 100, 100, 20 and 20: the likelihood falls as the variance leaves zero and still peaks 0.004 higher at a ratio near 0.0105.
        design, y = weak_peak(900, 100, 159.5599661424388)
        # The attempts as statsmodels 0.15.0 returned them on these rows.
        at_zero = (True, 1.1927e-10, -4.5885e-8, (ON_BOUNDARY,))
        at_peak = (True, 0.0105544, 0.0039998465, (ON_BOUNDARY,))
        script = {"lbfgs": (True, 2.36e-33, -0.0806295, (SINGULAR_ATTEMPT,)), "bfgs": unconverged, "powell": at_zero, "nm": at_peak}
        found = fit_replay(design, y, script)
        require(isinstance(found, dict) and "boundary" not in found, f"a better positive variance was reported as a boundary fit or refused: {found}")
        require(found["optimizer"] == "nm" and 0.0103 < found["icc"] < 0.0106, f"the positive fit: {found}")
        require(math.isclose(found["likelihood_ratio"], 0.008, rel_tol=1e-3), f"the likelihood ratio: {found['likelihood_ratio']}")
        for label, last in (("no attempt at the peak", at_zero), ("an unconverged peak", (False, *at_peak[1:]))):
            refused = fit_replay(design, y, {**script, "nm": last})
            require(isinstance(refused, str) and "a positive ownership variance is better" in refused, f"{label}: {refused}")

    def mixed_profile_integer_zero_score() -> None:
        # Six groups of eight rows whose residual sum of squares and squared group residual totals are both exactly 128: the score is zero and the optimum is
        # the zero variance. With statsmodels, rounding leaves the computed score a little above zero; the second input puts it there on any numpy build.
        groups = np.repeat(np.arange(6), 8)
        residual = np.zeros(48)
        residual[:2] = [7, -7]
        for index in range(1, 8):
            residual[2 * index : 2 * index + 2] = [1, -1]
        pairs = np.random.default_rng(1127).integers(-32, 32, size=(6, 4, 3))
        pairs[:, -1, :] = -pairs[:, :-1, :].sum(axis=1)
        x = np.repeat(pairs.reshape(-1, 3), 2, axis=0).astype(float)
        design = replay_design(x, groups)
        script = {
            "lbfgs": (True, 0.0061376, -0.00298, (SINGULAR_ATTEMPT,)),
            "bfgs": (True, 1.0276e-4, -8.86e-7, (ON_BOUNDARY,)),
            "powell": (True, 6.827e-10, 5.684e-14, (ON_BOUNDARY,)),
            "nm": (True, 3.815e-8, -8.527e-14, (ON_BOUNDARY,)),
        }
        for label, shift in (("exact", 0.0), ("a score rounded above zero", 1e-12)):
            shifted = residual.copy()
            shifted[16:24], shifted[24:32] = 1 + shift, -1 - shift
            found = fit_replay(design, 10 + x @ (4, 7, 2) + shifted, script)
            require(isinstance(found, dict) and found.get("boundary") is True, f"{label}: a true zero-boundary fit was refused or called positive: {found}")
            require(found["optimizer"] == "powell" and found["ownership_variance"] == 0.0 and found["p_value"] == 1.0, f"{label}: {found}")

    hessian = (ConvergenceWarning, "The Hessian matrix at the estimated parameter values is not positive definite.")
    on_zero = (SINGULAR_ATTEMPT, ON_BOUNDARY, hessian)

    def weak_script(zero_ratio: float, bfgs: tuple[float, float], zero: tuple[float, float], nm: tuple[float, float]) -> dict[str, Any]:
        """The four attempts as statsmodels 0.15.0 returned them: each pair is a variance ratio and a gain over the fixed-only fit."""
        return {
            "lbfgs": (True, zero_ratio, -0.080531, on_zero),
            "bfgs": (False, *bfgs, unconverged[3]),
            "powell": (True, *zero, (ON_BOUNDARY, hessian)),
            "nm": (True, *nm, (ON_BOUNDARY,)),
        }

    def mixed_profile_weak_peak() -> None:
        # The first grid does not rise above zero near this peak (its best sample there is -0.0006), so every sampled local maximum has to be narrowed.
        small = weak_peak(900, 100, 159.75671052146487)
        larger = weak_peak(900, 100, 159.75622252199412)
        zero = (1.1592e-10, -4.4687e-8)
        script = weak_script(3.29e-33, (0.01003199, -0.000538), zero, (0.0105142593, -4.3186e-8))
        silent = dict.fromkeys(script, "linalg") | {"powell": script["powell"]}
        for label, attempts in (("a gain of 1e-7", script), ("a gain of 1e-7 with no attempt near the peak", silent)):
            refused = fit_replay(*small, attempts)
            require(
                isinstance(refused, str) and "a positive ownership variance is better" in refused and "ratio of 0.0105" in refused,
                f"{label} was reported as a zero-boundary fit or lost the peak: {refused}",
            )
        script = weak_script(4.54e-33, (0.01002839, -0.000537), (1.1602e-10, -4.4725e-8), (0.010514259338379107, 9.860395266514388e-6))
        found = fit_replay(*larger, script)
        require(isinstance(found, dict) and "boundary" not in found and found["optimizer"] == "nm", f"a gain of 1e-5 was not a positive fit: {found}")
        require(0.0103 < found["icc"] < 0.0106 and math.isclose(found["likelihood_ratio"], 1.972e-5, rel_tol=1e-3), f"the weak positive fit: {found}")

    def mixed_profile_probes() -> None:
        # A grid too coarse to bracket the peak: only the ratio of an optimizer attempt shows it.
        design, y = weak_peak(900, 100, 159.5599661424388)
        script = {**dict.fromkeys(("lbfgs", "bfgs"), "linalg"), "powell": (True, 1.1927e-10, -4.5885e-8, (ON_BOUNDARY,))}
        with patch("scripts.training.models.mixed.PROFILE_RATIOS", np.asarray([1e-10, 0.1, 1e8])):
            found = fit_replay(design, y, {**script, "nm": (True, 0.0105544, 0.0039998465, (ON_BOUNDARY,))})
        require(isinstance(found, dict) and found.get("optimizer") == "nm" and "boundary" not in found, f"an attempt's ratio was not probed: {found}")

    def mixed_flagged_fit_near_weak_peak() -> None:
        # nm is within 0.1 % of the maximizing ratio while its gain is 2 % short of the peak's gain of 1e-5.
        script = weak_script(2.21e-33, (0.00141538, -0.184988), (1.0038e-10, -3.7566e-8), (0.010019540786743358, 9.772825933396234e-6))
        found = fit_replay(*weak_peak(898, 103, 161.6018121586906), script)
        require(isinstance(found, dict) and "boundary" not in found and found["optimizer"] == "nm", f"a qualifying attempt was refused: {found}")
        require(math.isclose(found["icc"], 0.010019540786743358 / 1.010019540786743358, rel_tol=1e-9), f"the ICC: {found['icc']}")

    def mixed_flagged_fit_rescaled() -> None:
        # The unequal-group outcome as 1 + s y: the same variance ratio, with ownership variances of 8.3e-10 and 8.3e-12.
        fits = []
        for scale, lbfgs, powell, nm in (
            (0.001, (0.010546130800, 0.00400000371), (0.010546076680, 0.00400000370), (0.010554351807, 0.00399984650)),
            (0.0001, (0.010546130768, 0.00400000379), (0.010546076682, 0.00400000378), (0.010554351807, 0.00399984658)),
        ):
            script = {
                "lbfgs": (True, *lbfgs, (SINGULAR_ATTEMPT, ON_BOUNDARY)),
                "bfgs": (False, 0.0014143982, -0.1937704, unconverged[3]),
                "powell": (True, *powell, (ON_BOUNDARY,)),
                "nm": (True, *nm, (ON_BOUNDARY,)),
            }
            found = fit_replay(*weak_peak(900, 100, 159.5599661424388, scale, 1.0), script)
            require(isinstance(found, dict) and found.get("optimizer") == "powell", f"the rescaled outcome at {scale} was not fitted: {found}")
            require("boundary" not in found and 0 < found["ownership_variance"] < 1e-9, f"the rescaled variance: {found}")
            fits.append(found)
        for key in ("icc", "likelihood_ratio", "p_value"):
            require(math.isclose(fits[0][key], fits[1][key], rel_tol=1e-4), f"{key} changed with the outcome's scale: {fits[0][key]} {fits[1][key]}")

    def mixed_flagged_fit_extra_warning() -> None:
        # Any further warning from the optimizer call, whatever library raises it, takes the boundary exception away.
        design, y = weak_peak(900, 100, 159.5599661424388)
        diagnostic = type("OptimizeWarning", (UserWarning,), {"__module__": "scipy.optimize"})
        zero = (True, 1.1927e-10, -4.5885e-8, (ON_BOUNDARY,))
        script = {"lbfgs": "linalg", "bfgs": "linalg", "powell": zero}
        for extra in (diagnostic, DeprecationWarning):
            refused = fit_replay(design, y, {**script, "nm": (True, 0.0105544, 0.0039998465, (ON_BOUNDARY, (extra, "Synthetic diagnostic")))})
            require(isinstance(refused, str) and "a positive ownership variance is better" in refused, f"{extra.__name__} was ignored: {refused}")
        # The clean-fit filter is unchanged: without a statsmodels or numerical warning the attempt is a clean fit.
        found = fit_replay(design, y, {"lbfgs": (True, 0.0105544, 0.0039998465, ((diagnostic, "Synthetic diagnostic"),))})
        require(isinstance(found, dict) and found.get("optimizer") == "lbfgs", f"the clean-fit filter changed: {found}")

    def mixed_profile_unresolved() -> None:
        # Outcomes that the ownership groups explain almost completely: the profile still rises at the largest variance ratio searched.
        groups = np.repeat(np.arange(6), 8)
        rng = np.random.default_rng(1128)
        x = rng.normal(size=(48, 3))
        y = 2 + x @ [0.4, 0.7, 0.2] + (groups - 2.5) + 1e-9 * rng.normal(size=48)
        silent = dict.fromkeys(("lbfgs", "bfgs", "powell", "nm"), "linalg")
        rising = fit_replay(replay_design(x, groups), y, silent)
        require(isinstance(rising, str) and "still rising at the largest variance ratio" in rising, f"an endpoint maximum was resolved: {rising}")
        # A search that starts above the peak finds its highest value, better than zero, at the smallest ratio: the maximizer lies below the ratios searched.
        design, y = weak_peak(900, 100, 159.5599661424388)
        with patch("scripts.training.models.mixed.PROFILE_RATIOS", np.asarray([0.0108, 1.0, 1e8])):
            low = fit_replay(design, y, silent)
        require(isinstance(low, str) and "highest at the smallest variance ratio" in low, f"a maximum at the smallest ratio was resolved: {low}")
        # A true zero-boundary fit is refused when the evaluations are too ill-conditioned to show that zero wins.
        with patch.object(np.linalg, "cond", lambda *args, **kwargs: 1e300):
            result, _calls = boundary_slot(boundary_request(), at_boundary)
        require(result.status == "not_converged" and "ill-conditioned" in result.reason, f"an ill-conditioned comparison was resolved: {result.reason}")

    def balanced_design(size: int, ratio: float, scale: float) -> tuple[Any, Any]:
        """Six groups of ``size`` rows, fixed columns centred within each group and group effects of one magnitude, so the ML maximum is at ``ratio``."""
        groups = np.repeat(np.arange(6), size)
        rng = np.random.default_rng(1127)
        x = rng.uniform(-1, 1, size=(len(groups), 3))
        x -= np.repeat(x.reshape(6, size, 3).mean(axis=1), size, axis=0)
        noise = rng.uniform(-1, 1, size=len(groups))
        noise -= np.repeat(noise.reshape(6, size).mean(axis=1), size)
        noise -= x @ np.linalg.lstsq(x, noise, rcond=None)[0]
        noise *= math.sqrt(len(groups) / float(noise @ noise))
        shift = np.repeat(np.tile((-1.0, 1.0), 3), size) * math.sqrt((1 + size * ratio) / (size - 1))
        return replay_design(x, groups), scale * (5 + x @ [0.4, 0.7, 0.2] + noise + shift)

    def mixed_flagged_fit_near_zero() -> None:
        # Six groups of 3,000 rows with the ML maximum at a variance ratio of 9e-7: powell stops inside the zero-boundary tolerance, 1.1e-5 above zero.
        design, y = balanced_design(3000, 9e-7, 0.1)
        script = {
            "lbfgs": (False, 0.0010621472517234527, -2.0056980565132108, (SINGULAR_ATTEMPT, unconverged[3][0])),
            "bfgs": (True, 2.049958291858346e-06, -6.757705705240369e-06, (ON_BOUNDARY,)),
            "powell": (True, 9.338989242600132e-07, 1.089628494810313e-05, (ON_BOUNDARY,)),
            "nm": (True, 9.536743164079864e-07, 1.0873045539483428e-05, (ON_BOUNDARY,)),
        }
        found = fit_replay(design, y, script)
        require(isinstance(found, dict) and "boundary" not in found and found.get("optimizer") == "powell", f"a near-zero positive fit was refused: {found}")
        require(math.isclose(found["icc"], 9.338989242600132e-07 / (1 + 9.338989242600132e-07), rel_tol=1e-9), f"the near-zero ICC: {found['icc']}")
        require(found["ownership_variance"] > 0 and math.isclose(found["likelihood_ratio"], 2.1793e-5, rel_tol=1e-3), f"the near-zero fit: {found}")

    def mixed_flagged_fit_near_upper_grid() -> None:
        # Six groups of eight rows with the ML maximum at a variance ratio of 9.5e7, past the grid's last step but one: the last two grid samples still rise.
        ratio = 9.5e7
        design, y = balanced_design(8, ratio, 0.02 / math.sqrt((1 + 8 * ratio) / 7))
        script = {
            "lbfgs": (True, 59821803.84899638, 379.2040088086966, (ON_BOUNDARY,)),
            "bfgs": (True, 57185790.492934234, 379.1355009523729, (ON_BOUNDARY,)),
            "powell": (True, 94979958.0021969, 379.51881233848974, (ON_BOUNDARY,)),
            "nm": (True, 95010862.4829715, 379.5188123255133, (ON_BOUNDARY,)),
        }
        found = fit_replay(design, y, script)
        require(isinstance(found, dict) and "boundary" not in found and found.get("optimizer") == "powell", f"a resolved positive optimum: {found}")
        require(math.isclose(found["icc"], 94979958.0021969 / 94979959.0021969, rel_tol=1e-12), f"the ICC near one: {found['icc']}")
        # The search needs no attempt past the grid's last step but one to find the maximum inside that step.
        silent = dict.fromkeys(script, "linalg")
        refused = fit_replay(design, y, silent)
        require(isinstance(refused, str) and "a positive ownership variance is better" in refused and "ratio of 9.5e+07" in refused, f"no attempt: {refused}")
        early = fit_replay(design, y, {**silent, "lbfgs": script["lbfgs"]})
        require(isinstance(early, dict) and early.get("optimizer") == "lbfgs", f"an attempt below the last grid step was refused: {early}")

    def mixed_profile_endpoint_slope() -> None:
        # A later peak that stays below zero (at a ratio near 0.0105), so zero stands unless the profile still rises where the search ends.
        design, y = weak_peak(900, 100, 160.0)
        script = dict.fromkeys(("lbfgs", "bfgs", "powell", "nm"), (True, 1.1927e-10, -4.5885e-8, (ON_BOUNDARY,)))
        # The last step rises from one end to the other and the profile falls where it ends: nothing past the search can change the decision.
        with patch("scripts.training.models.mixed.PROFILE_RATIOS", np.asarray([1e-10, 0.002, 0.012])):
            found = fit_replay(design, y, script)
        require(isinstance(found, dict) and found.get("boundary") is True, f"a profile falling at its end was left unresolved: {found}")
        # The last step falls from one end to the other and the profile rises where it ends: zero depends on the ratios that were not searched.
        with patch("scripts.training.models.mixed.PROFILE_RATIOS", np.asarray([1e-10, 1e-5, 0.005])):
            refused = fit_replay(design, y, script)
        require(isinstance(refused, str) and "still rising at the largest variance ratio" in refused, f"a profile rising at its end gave zero: {refused}")
        # The same grid with an attempt at the positive peak past its end: a gain above zero settles the comparison whatever the profile does there.
        positive = {**script, "nm": (True, 0.0105544, 0.0039998465, (ON_BOUNDARY,))}
        with patch("scripts.training.models.mixed.PROFILE_RATIOS", np.asarray([1e-10, 1e-5, 0.005])):
            kept = fit_replay(*weak_peak(900, 100, 159.5599661424388), positive)
        require(isinstance(kept, dict) and kept.get("optimizer") == "nm" and "boundary" not in kept, f"a resolved positive gain was left open: {kept}")

    convergence_warning = type("ConvergenceWarning", (UserWarning,), {})
    singular_warning = type("SingularMatrixWarning", (UserWarning,), {})
    unrelated_warning = type("UnrelatedNotice", (UserWarning,), {})
    scripted_warnings = {
        "warning": ("Retrying MixedLM optimization", convergence_warning),
        "both": ("Retrying MixedLM optimization", convergence_warning),
        "singular": ("Retrying MixedLM optimization", convergence_warning),
        "numeric": ("overflow in the likelihood", RuntimeWarning),
        "singularwarn": ("Covariance of the parameter estimates is singular", singular_warning),
        "unrelated": ("an unrelated notice", unrelated_warning),
        "future": ("an option was renamed", FutureWarning),
    }

    plain_sources = {
        "plain_statsmodels": ("/env/lib/python3.13/site-packages/statsmodels/regression/mixed_linear_model.py", "statsmodels.regression.mixed_linear_model"),
        "plain_other": ("/env/lib/python3.13/site-packages/other_library/thing.py", "other_library.thing"),
        "plain_project": ("/work/statsmodels/project/warning_fixture.py", "project.warning_fixture"),
    }

    def scripted_mixed(
        outcomes: dict[str, str], operation: Any = None, clock: list[float] | None = None, slow_build: bool = False
    ) -> tuple[Any, list[tuple[str, bool]]]:
        """Fit the mixed slot with one scripted outcome per optimizer; a "+late" suffix moves the controlled clock past every deadline."""
        calls: list[tuple[str, bool]] = []
        with libraries() as replacements:
            mixed = replacements["statsmodels.api"].MixedLM
            original_fit = mixed.fit

            def scripted(self: Any, **kwargs: Any) -> Any:
                calls.append((kwargs["method"], kwargs["reml"]))
                fitted = original_fit(self, **kwargs)
                outcome = outcomes[kwargs["method"]]
                late = outcome.endswith("+late")
                outcome = outcome.removesuffix("+late")
                fitted.converged = outcome not in ("unconverged", "both", "singular")
                if outcome in scripted_warnings:
                    warnings.warn(*scripted_warnings[outcome], stacklevel=2)
                if outcome in plain_sources:
                    # A plain UserWarning told apart only by the file and module it was recorded with.
                    warnings.warn_explicit("a plain notice", UserWarning, plain_sources[outcome][0], 1830, module=plain_sources[outcome][1])
                if late and clock is not None:
                    clock[0] += 10_000.0
                if outcome == "singular":
                    raise np.linalg.LinAlgError("Singular matrix")
                return fitted

            original_init = mixed.__init__

            def slow_init(self: Any, *args: Any, **kwargs: Any) -> None:
                original_init(self, *args, **kwargs)
                if slow_build and clock is not None:
                    clock[0] += 10_000.0

            with patch.object(mixed, "fit", scripted), patch.object(mixed, "__init__", slow_init):
                return suite.fit_slot(req if operation is None else operation, "m3_mixed"), calls

    def unclean_converged_attempts() -> None:
        # A fit that reports convergence but warned during the attempt (statsmodels' own warning classes or a RuntimeWarning) is not accepted.
        for outcome in ("singularwarn", "numeric", "warning"):
            moved, calls = scripted_mixed({"lbfgs": outcome, "bfgs": "clean"})
            require(
                moved.status == "fitted" and moved.details["optimizer"] == "bfgs" and [name for name, _ in calls] == ["lbfgs", "bfgs"],
                f"a converged lbfgs fit that warned ({outcome}) was accepted without trying bfgs: {moved.details.get('optimizer')} {calls}",
            )
        sourced, calls = scripted_mixed({"lbfgs": "plain_statsmodels", "bfgs": "clean"})
        require(
            sourced.status == "fitted" and sourced.details["optimizer"] == "bfgs" and len(calls) == 2,
            f"a plain UserWarning recorded from statsmodels made no attempt unclean: {sourced.details.get('optimizer')} {calls}",
        )
        stuck, calls = scripted_mixed({"lbfgs": "singularwarn", "bfgs": "numeric", "powell": "warning", "nm": "singularwarn"})
        require(stuck.status == "not_converged" and len(calls) == 4, f"four warned attempts were accepted or cut short: {stuck.status} {calls}")
        require(
            all(
                text in stuck.reason
                for text in (
                    "lbfgs: Covariance of the parameter estimates is singular",
                    "bfgs: overflow in the likelihood",
                    "powell: Retrying MixedLM optimization",
                    "nm: Covariance of the parameter estimates is singular",
                )
            ),
            f"the reason does not carry each attempt's first warning: {stuck.reason}",
        )
        for outcome in ("unrelated", "future", "plain_other", "plain_project"):
            kept, calls = scripted_mixed({"lbfgs": outcome})
            require(
                kept.status == "fitted" and kept.details["optimizer"] == "lbfgs" and len(calls) == 1,
                f"a warning from another library made a converged attempt unclean ({outcome}): {kept.status} {calls}",
            )

    def caller_warning_filters() -> None:
        # Recording warnings leaves the caller's own filters in force, whatever the category.
        for outcome, category in (("unrelated", unrelated_warning), ("future", FutureWarning), ("numeric", RuntimeWarning)):
            raised = False
            with warnings.catch_warnings():
                warnings.simplefilter("error", category)
                try:
                    scripted_mixed({"lbfgs": outcome, "bfgs": "clean"})
                except Warning as caught:
                    raised = isinstance(caught, category)
            require(raised, f"a {category.__name__} the caller made an error did not reach the caller")
        # A caller's ignore filter hides a warning from the caller, not from the optimizer classification.
        for outcome in ("singularwarn", "numeric", "warning", "plain_statsmodels"):
            for category in (Warning, scripted_warnings.get(outcome, ("", UserWarning))[1]):
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", category)
                    moved, calls = scripted_mixed({"lbfgs": outcome, "bfgs": "clean"})
                require(
                    moved.status == "fitted" and moved.details["optimizer"] == "bfgs" and len(calls) == 2,
                    f"a caller's ignore filter on {category.__name__} let a warned lbfgs fit ({outcome}) be accepted: {moved.details.get('optimizer')} {calls}",
                )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kept, calls = scripted_mixed({"lbfgs": "unrelated"})
        require(kept.status == "fitted" and len(calls) == 1, f"an ignored unrelated warning changed the sequence: {kept.status} {calls}")

    def mixed_optimizer_sequence() -> None:
        first, calls = scripted_mixed({"lbfgs": "clean"})
        require(first.status == "fitted" and first.details["optimizer"] == "lbfgs", "a clean first optimizer was not recorded")
        require(calls == [("lbfgs", False)], f"a converged first optimizer still tried others: {calls}")
        require(first.details["reml"] is False, "the mixed model left maximum likelihood")
        unchanged = {key: value for key, value in first.details.items() if key != "optimizer"}
        later_plans = {
            "bfgs": {"lbfgs": "unconverged", "bfgs": "clean"},
            "powell": {"lbfgs": "warning", "bfgs": "both", "powell": "clean"},
            "nm": {"lbfgs": "both", "bfgs": "unconverged", "powell": "warning", "nm": "clean"},
        }
        for optimizer, plan in later_plans.items():
            result, calls = scripted_mixed(plan)
            require(
                result.status == "fitted" and result.details["optimizer"] == optimizer, f"{optimizer} was not accepted after earlier failed attempts: {result}"
            )
            require(calls == [(name, False) for name in list(plan)], f"optimizers ran out of order or in ML mode: {calls}")
            require(
                {key: value for key, value in result.details.items() if key != "optimizer"} == unchanged,
                "the likelihood-ratio, ICC and variance details changed with the optimizer",
            )
        failed, calls = scripted_mixed({"lbfgs": "both", "bfgs": "warning", "powell": "unconverged", "nm": "both"})
        require(failed.status == "not_converged", "a mixed model with every optimizer failing was accepted")
        require(all(name in failed.reason for name in ("lbfgs", "bfgs", "powell", "nm")), f"the reason does not name the optimizers tried: {failed.reason}")
        require(
            "bfgs: Retrying MixedLM optimization" in failed.reason and "powell: not converged" in failed.reason,
            f"the reason does not tell a warned attempt from an unconverged one: {failed.reason}",
        )
        require([name for name, _ in calls] == ["lbfgs", "bfgs", "powell", "nm"], f"not every optimizer was tried once: {calls}")
        rescued, calls = scripted_mixed({"lbfgs": "singular", "bfgs": "clean"})
        require(
            rescued.status == "fitted" and rescued.details["optimizer"] == "bfgs",
            f"a singular matrix in one optimizer stopped the sequence before a clean fit: {rescued}",
        )
        stuck, _calls = scripted_mixed({"lbfgs": "singular", "bfgs": "singular", "powell": "singular", "nm": "singular"})
        require(
            stuck.status == "not_converged" and "lbfgs: Retrying MixedLM optimization" in stuck.reason,
            f"a singular matrix in every optimizer is not reported with each attempt's warning: {stuck}",
        )
        require(
            stuck.reason.count("LinAlgError: Singular matrix") == 4,
            f"the exception text that follows a warning is missing from an attempt's reason: {stuck.reason}",
        )
        unclean_converged_attempts()
        caller_warning_filters()

    def mixed_optimizer_deadline() -> None:
        from scripts.training.models import common

        def run(plan: dict[str, str], before_first: bool = False, slow_build: bool = False) -> tuple[Any, list[tuple[str, bool]]]:
            clock = [1000.0]
            operation = replace(req, deadline=Deadline(clock[0] + 600.0))
            original = FoldPreprocessor.fit_transform

            def slow(self: Any, *args: Any, **kwargs: Any) -> Any:
                design = original(self, *args, **kwargs)
                clock[0] += 10_000.0 if before_first else 0.0
                return design

            with patch.object(common.time, "monotonic", lambda: clock[0]), patch.object(FoldPreprocessor, "fit_transform", slow):
                return scripted_mixed(plan, operation, clock, slow_build)

        within, calls = run({"lbfgs": "clean", "bfgs": "clean"})
        require(within.status == "fitted" and calls == [("lbfgs", False)], f"a fit inside its deadline changed: {within.status} {calls}")
        for name, plan, expected in (
            ("an exception that ends after the deadline", {"lbfgs": "singular+late", "bfgs": "clean"}, ["lbfgs"]),
            ("an unconverged attempt that ends after the deadline", {"lbfgs": "unconverged+late", "bfgs": "clean"}, ["lbfgs"]),
            ("a warned attempt that ends after the deadline", {"lbfgs": "singularwarn+late", "bfgs": "clean"}, ["lbfgs"]),
            (
                "an exception from the last optimizer that ends after the deadline",
                {"lbfgs": "unconverged", "bfgs": "unconverged", "powell": "unconverged", "nm": "singular+late"},
                ["lbfgs", "bfgs", "powell", "nm"],
            ),
        ):
            late, calls = run(plan)
            require(late.status == "not_run" and late.reason == "deadline", f"{name} was not reported as not_run: {late.status} {late.reason}")
            require([method for method, _ in calls] == expected, f"{name} still started another optimizer: {calls}")
        built, calls = run({"lbfgs": "clean"}, slow_build=True)
        require(
            built.status == "not_run" and built.reason == "deadline" and calls == [],
            f"a fit started after the deadline passed during model construction: {built.status} {calls}",
        )
        expired, calls = run({"lbfgs": "clean"}, before_first=True)
        require(expired.status == "not_run" and calls == [], f"an optimizer started after the deadline had expired: {expired.status} {calls}")

    def mediation_known_values() -> None:
        x = np.asarray([row["process"] for row in req.data.rows])
        cmi = np.asarray([row["cmi"] for row in req.data.rows])
        base = np.column_stack((np.ones(len(x)), x, cmi))
        rng = np.random.default_rng(538)
        noise = rng.normal(size=len(x))
        noise -= base @ np.linalg.lstsq(base, noise, rcond=None)[0]
        mediator_values = 0.8 * x + 0.2 * cmi + noise * 0.3
        augmented = np.column_stack((base, mediator_values))
        noise = rng.normal(size=len(x))
        noise -= augmented @ np.linalg.lstsq(augmented, noise, rcond=None)[0]
        outcome = 1.7 + 0.3 * x + 0.4 * cmi + 1.5 * mediator_values + noise * 0.05
        data = replace(req.data, rows=tuple(dict(row, **{req.data.label: float(value)}) for row, value in zip(req.data.rows, outcome, strict=True)))
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": float(value),
                "alignment_status": "aligned",
                "period_end": date(row["window_year"] - 1, 12, 31),
            }
            for row, value in zip(data.rows, mediator_values, strict=True)
            for name in ("PSI_90", "PSI_13")
        )
        with libraries():
            result = mediation.analyze_mediation(data, mediator_rows, req.process_references, (req.cmi_reference,), req.config, Deadline.after(30))
        for fitted in result["mediators"].values():
            effect = fitted["effects"]["process"]
            for name, expected in (("indirect_effect", 1.2), ("direct_effect", 0.3), ("total_effect", 1.5)):
                require(math.isclose(effect[name], expected, abs_tol=1e-9), f"mediation {name} differs from its planted coefficient product")
            require(effect["interval"][0] < 1.2 < effect["interval"][1], "mediation interval missed its planted indirect effect")

    def moran_island_values_and_work() -> None:
        _, holdout = req.data.split()
        rows = (*holdout.rows[:-1], dict(holdout.rows[-1], county_fips="99999"))
        graph = spatial.build_weights(rows, ())
        values = np.asarray([int(row["county_fips"]) % 2 for row in rows], dtype=float)
        active_rows = rows[:-1]
        weights = np.asarray(
            [[float(i != j and left["county_fips"] == right["county_fips"]) for j, right in enumerate(active_rows)] for i, left in enumerate(active_rows)]
        )
        weights /= weights.sum(axis=1, keepdims=True)
        centered = values[:-1] - np.mean(values[:-1])
        expected = float(centered @ weights @ centered / (centered @ centered))
        calls = 0
        original = vars(spatial.Weights)["islands"].fget

        def counted(self: Any) -> Any:
            nonlocal calls
            calls += 1
            return original(self)

        with libraries(), patch.object(spatial.Weights, "islands", property(counted)):
            result = spatial.moran_test(values, graph.keys, graph, 731, 99, Deadline.after(10))
        require(result["included_hospitals"] == 47 and result["islands"] == 1, "Moran included an island")
        require(math.isclose(result["statistic"], expected, abs_tol=1e-12), "Moran with islands differs from the dense reference")
        require(result["p_value"] == 0.01, "Moran permutation tail differs from the seeded island pattern")
        require(calls <= 2, "Moran recomputed the island set per hospital")
        random = np.random.default_rng(224).normal(size=len(rows))
        with libraries():
            null = spatial.moran_test(random, graph.keys, graph, 19, 999, Deadline.after(10))
        require(null["p_value"] > 0.05, "random spatial residuals falsely passed the gate")

    def optional_analysis_failures() -> None:
        from scripts.training.models.common import DeadlineExceeded, NotEstimable

        for owner, name, key in (
            (research_tests, "joint_significance", "joint_process"),
            (research_tests, "intercept_cmi_comparison", "process_vs_intercept_cmi"),
            (suite, "shap_values", "shap"),
        ):
            with (
                libraries(),
                patch.object(panel, "native_fits", side_effect=panel_standin),
                patch.object(owner, name, side_effect=NotEstimable("synthetic optional failure")),
            ):
                result = suite.fit_models(req)
            report = result.shap if key == "shap" else result.research[key]
            require(
                report["status"] == "not_estimable" and "synthetic optional failure" in report["reason"], "optional analysis failure discarded the fitted slots"
            )
            require(result.slots["m1_ols"].status == "fitted" and result.candidate is not None, "optional failure lost the fitted candidate")
            with (
                libraries(),
                patch.object(panel, "native_fits", side_effect=panel_standin),
                patch.object(owner, name, side_effect=DeadlineExceeded("synthetic deadline")),
            ):
                rejects(lambda: suite.fit_models(req), "synthetic deadline")

    def mediation_prepares_source_once() -> None:
        from scripts.training.models import preprocessing as preparation

        rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "alignment_status": "aligned",
                "period_end": date(row["window_year"] - 1, 12, 31),
            }
            for row in req.data.rows
            for name in ("PSI_90", "PSI_13")
        )
        calls = 0
        original = preparation.records

        def counted(value: Any) -> Any:
            nonlocal calls
            calls += 1
            return original(value)

        sizes = []
        tolerances = []
        original_solve = np.linalg.lstsq

        def solve(matrix: Any, responses: Any, **kwargs: Any) -> Any:
            sizes.append(len(matrix))
            tolerances.append(kwargs["rcond"])
            return original_solve(matrix, responses, **kwargs)

        with libraries(), patch.object(preparation, "records", counted), patch.object(np.linalg, "lstsq", solve):
            output = mediation.analyze_mediation(req.data, rows, req.process_references, (req.cmi_reference,), req.config, Deadline.after(30))
        require(all(result["status"] == "fitted" for result in output["mediators"].values()), "cached mediation did not fit")
        require(1 <= calls <= 2, "mediation repeated source conversion in bootstrap draws")
        require(len(sizes) == 2 * (req.config["bootstrap"]["mediation"]["draws"] + 1), "mediation changed its bootstrap draw count")
        require(sum(size == len(req.data.rows) for size in sizes) == 2, "mediation repeated duplicate bootstrap rows in its solver")
        require(all(value == np.finfo(np.float64).eps * len(req.data.rows) for value in tolerances), "mediation compression changed the rank cutoff")
        original_products = mediation._products

        def repeated_rows(*args: Any) -> Any:
            return original_products(args[0], args[1], args[2], args[3], args[4], args[5], None, args[7], *args[8:])

        with patch.object(mediation, "_products", repeated_rows):
            reference = mediation.analyze_mediation(req.data, rows, req.process_references, (req.cmi_reference,), req.config, Deadline.after(30))
        for name in ("PSI_90", "PSI_13"):
            actual, expected = output["mediators"][name], reference["mediators"][name]
            require(actual["bootstrap"] == expected["bootstrap"], "mediation compression changed resampling metadata")
            require(actual["status"] == expected["status"], "mediation compression changed estimability")
            for key in actual["effects"]:
                for field in ("indirect_effect", "direct_effect", "total_effect", "interval"):
                    require(
                        np.allclose(actual["effects"][key][field], expected["effects"][key][field], rtol=1e-11, atol=1e-12),
                        "mediation compression changed an estimate or interval",
                    )

    def kept_scenario(model: str) -> tuple[Any, tuple[str, ...], dict[str, Feature]]:
        """A request whose ``model`` list holds a complete constant, an exact duplicate, two predictors with one missing pattern (one constant where
        present), an all-missing one, a 60 % missing one and the ownership column. The fixed-effects model fits complete cases, so its list leaves out the two
        predictors that are missing in most or all rows, and its twins share a pattern in 4 percent of the rows, under its 5 percent threshold."""
        gap = 25 if model == "m6" else 5
        names = ("constant", "duplicate", "twin_a", "twin_b", "dead", "sparse")
        found = {name: Feature(f"feature_matrix_hospital:{name}", "number") for name in names}
        found["group"] = Feature("feature_matrix_hospital_window:control_type_code", "category", family="hospital_window")
        rows = tuple(
            dict(
                row,
                constant=7.0,
                duplicate=row["process"],
                twin_a=None if index % gap == 0 else 0.5 * row["extra"] + float(np.sin(index)),
                twin_b=None if index % gap == 0 else 7.0,
                dead=None,
                sparse=None if index % 5 < 3 else 1.0 + index % 7,
            )
            for index, row in enumerate(req.data.rows)
        )
        data = replace(req.data, rows=rows, features=(*req.data.features, *found.values()))
        base = tuple(feature.reference for feature in req.data.features)
        middle = ("constant", "duplicate", "twin_a", "twin_b") + (("dead", "sparse") if model != "m6" else ())
        listed = (*base, *(found[name].reference for name in middle), found["group"].reference)
        slot = MODEL_SLOT[model]
        return replace(req, data=data, feature_lists={**req.feature_lists, slot: listed}), listed, found

    def fitted_model_suite(model: str, changed: Any) -> Any:
        """Run the real per-model fit. The spatial test is a declared stand-in (significant) so that m5 reaches its fit; native libraries are stand-ins."""
        significant = {"status": "fitted", "p_value": 0.01, "statistic": 0.0, "islands": 0}
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin), patch.object(suite, "moran_test", return_value=significant):
            return suite.fit_model(changed, model)

    def bundle_feature_list_follows_the_fitted_design() -> None:
        from scripts.training import bundle

        for model in MODEL_SLOT:
            slot = MODEL_SLOT[model]
            changed, listed, found = kept_scenario(model)
            fitted = fitted_model_suite(model, changed)
            result = fitted.slots[slot]
            require(result.status == "fitted", f"{model} did not fit: {result.reason}")
            document = bundle.feature_list_document(fitted)
            kept = document["kept_references"]
            # The expectation comes from the fitted transform: the columns it still emits, and the sources of the missing indicators they share.
            design = result.pipeline.named_steps["prepare"].transform(changed.data.split()[0].rows)
            shared = {reference for name, aliases in design.reference_aliases.items() if name in design.names for reference in aliases}
            expected = {reference for reference in listed if reference in design.references or reference in shared}
            if model == "m6":
                panel_columns = set(result.pipeline.named_steps["model"].kept_indices_)
                expected = {reference for reference in expected if panel_columns.intersection(design.columns_for([reference]))}
            if model == "m3":
                expected.add(found["group"].reference)
            require(kept == [reference for reference in listed if reference in expected], f"{model}: the kept list is not the fitted design's sources: {kept}")
            require(document["kept_columns"] == [reference.split(":", 1)[-1] for reference in kept], f"{model}: kept_columns do not follow kept_references")
            require(document["fitted_slot"] == slot, f"{model}: the fitted slot is {document['fitted_slot']}")
            require(
                (document["slot"], document["references"]) == ((slot, list(listed)) if slot in REGISTRABLE else (None, [])),
                f"{model}: the registry keys changed",
            )
            require(document["columns"] == ([reference.split(":", 1)[-1] for reference in listed] if slot in REGISTRABLE else []), f"{model}: columns changed")
            require(found["constant"].reference not in kept, f"{model}: a complete constant predictor is in the kept list")
            require((found["duplicate"].reference in kept) == (model not in ("m1", "m3", "m5", "m6")), f"{model}: an exact duplicate is listed wrongly")
            require(
                (found["twin_b"].reference in kept) == (model != "m6"),
                f"{model}: a predictor that survives only through a shared missing indicator is listed wrongly",
            )
            require(found["twin_a"].reference in kept, f"{model}: a used predictor is missing from the kept list")
            require(
                (found["group"].reference in kept) == (model != "m6"),
                f"{model}: the ownership column is listed wrongly (the hospital effects of m6 absorb it, so its panel does not use it)",
            )
            if model == "m6":
                require(any(name.startswith("control_type_code") for name in result.details["absorbed_columns"]), "m6: the ownership column was not absorbed")
            if model != "m6":
                require(found["dead"].reference not in kept and found["sparse"].reference not in kept, f"{model}: a dropped predictor is in the kept list")
            require(
                set(result.details["selected_references"]) >= set(kept) - {found["group"].reference},
                f"{model}: the kept list holds a source the selector dropped",
            )

    def an_unfitted_run_writes_no_kept_list() -> None:
        from scripts.training import bundle

        # A fixed-effects run with no repeated hospital ends not_estimable. The run is unfitted, which the bundle must say apart from a fitted model that is
        # not registrable.
        base = request(years=range(2019, 2023), hospitals=120)
        single = replace(
            base,
            data=replace(
                base.data, rows=tuple(row for row in base.data.rows if row["window_year"] == 2022 or row["window_year"] == 2019 + int(row["ccn"]) % 3)
            ),
        )
        fitted = fitted_model_suite("m6", single)
        require(fitted.slots["m6_fixed_effects"].status == "not_estimable", f"expected an unfitted m6, got {fitted.slots['m6_fixed_effects'].status}")
        require(bundle.feature_list_document(fitted) == EMPTY_LIST, f"an unfitted run lists {bundle.feature_list_document(fitted)}")
        spatial_run = replace(req, adjacency=())
        with libraries(), patch.object(suite, "moran_test", return_value={"status": "not_estimable", "reason": "stand-in", "islands": 0}):
            unfitted_spatial = suite.fit_model(spatial_run, "m5")
        require(bundle.feature_list_document(unfitted_spatial) == EMPTY_LIST, "an m5 run whose spatial test is not significant lists features")
        require(bundle.feature_list_document(suite.ModelSuite(req, {}, None, None, {}, {})) == EMPTY_LIST, "a suite with no slots lists features")

    def mediation_frozen_category_contrasts() -> None:
        rng = np.random.default_rng(61827)
        categories = np.asarray(["A"] * 480 + ["B"] * 480 + ["C"] * 480 + [None] * 160, dtype=object)
        rng.shuffle(categories)
        numeric = rng.normal(size=(1600, 3))
        features = (Feature("synthetic:exposure", "category"), Feature("synthetic:adjustment", "number"))
        rows = tuple(
            {
                "spine_key": f"{990000 + index // 4}:{2020 + index % 4}",
                "ccn": str(990000 + index // 4),
                "window_year": 2020 + index % 4,
                "exposure": value,
                "adjustment": None if index % 9 == 0 else float(numeric[index, 0]),
                "hai_1__sir__number": float(0.6 * (value == "B") - 0.4 * (value == "C") + numeric[index, 0] + numeric[index, 2]),
            }
            for index, value in enumerate(categories)
        )
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": float(0.8 * (row["exposure"] == "B") - 0.5 * (row["exposure"] == "C") + numeric[index, 1]),
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for index, row in enumerate(rows)
            for name in ("PSI_90", "PSI_13")
        )
        encodings = []
        medians = []
        original_fit = FoldPreprocessor.fit

        def recorded_fit(self: Any, values: Any, y: Any = None) -> Any:
            result = original_fit(self, values, y)
            encodings.append(dict(self.categories_))
            medians.append(self.medians_[features[1].reference])
            return result

        with patch.object(FoldPreprocessor, "fit", recorded_fit):
            output = mediation.analyze_mediation(
                Dataset(rows, features, "HAI_1"), mediator_rows, (features[0].reference,), (features[1].reference,), req.config, Deadline.after(30)
            )
        require(all(result["status"] == "fitted" for result in output["mediators"].values()), "categorical mediation did not fit")
        require(len(encodings) >= 2 * (req.config["bootstrap"]["mediation"]["draws"] + 1), "categorical bootstrap did not refit numeric preprocessing")
        require(all(value == encodings[0] for value in encodings), "mediation categorical reference or level set changed across draws")
        require(len(set(medians)) > 2, "mediation froze numeric imputation across draws")

        def uncached(self: FeatureBatch, levels: Any) -> FeatureBatch:
            return FeatureBatch(self.rows, self.columns)

        with patch.object(FeatureBatch, "encode_categories", uncached):
            uncached_output = mediation.analyze_mediation(
                Dataset(rows, features, "HAI_1"), mediator_rows, (features[0].reference,), (features[1].reference,), req.config, Deadline.after(30)
            )
        require(output == uncached_output, "frozen category codes changed a mediation estimate or interval")
        reference = FoldPreprocessor(features, forced=(features[1].reference,)).fit(rows)
        names = reference.transform(rows).names
        for omitted in ("A", "B", "C", None):
            sample = tuple(row for row in rows if row["exposure"] != omitted)
            fitted = FoldPreprocessor(features, forced=(features[1].reference,), category_levels=reference.categories_)
            design = fitted.fit_transform(sample)
            require(fitted.categories_ == reference.categories_, "absent categorical level changed the frozen encoding")
            require(design.names == names, "absent categorical level removed a frozen column")
            for index, category in enumerate(reference.categories_[features[0].reference][1:], 1):
                column = "exposure__missing" if category is None else f"exposure__category_{index}"
                expected = np.asarray([row["exposure"] == category for row in sample], dtype=float)
                require(np.array_equal(design.matrix[:, design.names.index(column)], expected), "frozen category column changed its level identity")

        for kinds in (("category", "category"), ("category", "number"), ("number", "category")):
            shared_features = tuple(
                Feature(f"synthetic:shared_{index}", "category") if kind == "category" else Feature(f"synthetic:shared_{index}", "number")
                for index, kind in enumerate(kinds)
            )
            shared_rows = tuple(
                {
                    feature.name: None if index % 10 == 0 else str((index // (column + 1)) % 3) if feature.kind == "category" else float(index % 17)
                    for column, feature in enumerate(shared_features)
                }
                for index in range(120)
            )
            full = FoldPreprocessor(shared_features).fit(shared_rows)
            expected_names = full.transform(shared_rows).names
            no_nulls = tuple(row for row in shared_rows if row[shared_features[0].name] is not None)
            shared_design = FoldPreprocessor(shared_features, category_levels=full.categories_, indicator_aliases=full.indicator_aliases_).fit_transform(
                no_nulls
            )
            require(shared_design.names == expected_names, "absent null level changed frozen shared indicator columns")

    def model_action_budgets() -> None:
        from orchestration.training_contract import ACTION_SECONDS, PROMOTION_STEPS, TRAINING_STEPS, action_environment, parameters_for

        parameters = {"features_run": "latest", "population": "primary", "hai_types": ["HAI_1"], "trigger": "manual", "mlflow": "local", "model": "m2"}
        require(parameters_for("training_dag", parameters) == parameters, "local analysis parameters changed at the action boundary")
        for action in ("mediation", "hac_validate"):
            require(action in TRAINING_STEPS and action not in PROMOTION_STEPS, "analysis action belongs to another workflow")
            require(action_environment("training_job", action, "real") == "offline", "analysis action lost its offline execution boundary")
        require(ACTION_SECONDS["mediation"] == 3000, "mediation step budget must be 3000 seconds")
        require(ACTION_SECONDS["hac_validate"] == 1800, "HAC step budget must stay 1800 seconds")
        configuration = json.loads((Path(__file__).resolve().parents[2] / "config/training/models.json").read_bytes())
        require(configuration["bootstrap"]["mediation"]["draws"] == 5000, "mediation production draw count changed")

    def mediation_attempted_drop_counts() -> None:
        covariate = Feature("synthetic:rare_group", "category")
        exposure = Feature("synthetic:exposure", "category")
        rows = tuple(
            dict(
                row,
                rare_group="Y" if index < 4 else "Z" if index < 8 else "A" if index % 2 else "B",
                exposure="Z" if 8 <= index < 12 else "A" if (index // 4) % 2 else "B",
            )
            for index, row in enumerate(req.data.rows)
        )
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for row in rows
            for name in mediation.MEDIATORS
        )
        for rare_process in (False, True):
            features = (*req.data.features, covariate, exposure)
            processes = (*req.process_references, exposure.reference) if rare_process else req.process_references
            data = replace(req.data, rows=rows, features=features)
            output = mediation.analyze_mediation(data, mediator_rows, processes, (req.cmi_reference, covariate.reference), req.config, Deadline.after(30))
            for name, result in output["mediators"].items():
                draws = req.config["bootstrap"]["mediation"]["draws"]
                seed = seed_for(req.config["master_seed"], data.hai_type, "mediation_" + name)
                omitted = [
                    (not np.any(positions < 4), not np.any((positions >= 4) & (positions < 8)), not np.any((positions >= 8) & (positions < 12)))
                    for positions in research_tests.hospital_resamples(tuple(row["ccn"] for row in rows), draws, seed)
                ]
                expected_dropped = sum(left or right for left, right, _ in omitted)
                require(sum(left and right for left, right, _ in omitted) > 0, "counter fixture never dropped two covariate columns")
                expected_invalid = sum(process for _, _, process in omitted) if rare_process else 0
                require(
                    result["status"] == "fitted" and result["bootstrap"]["invalid_draws"] == expected_invalid, "counter fixture has unexpected invalid draws"
                )
                if rare_process:
                    require(
                        sum((left or right) and process for left, right, process in omitted) > 0, "counter fixture never dropped a column in an invalid draw"
                    )
                require(
                    result["bootstrap"]["draws_with_dropped_covariate_columns"] == expected_dropped,
                    "dropped-covariate counter must count attempted draws rather than columns or valid draws",
                )

    def nullable_ownership_stub() -> None:
        with patch.dict(sys.modules, {"pandas": SimpleNamespace(NA=object())}):
            missing_ownership_policy()

    def mediation_rare_covariate_levels() -> None:
        covariate = Feature("synthetic:rare_group", "category")
        for rare in ("Z", None):
            rows = tuple(dict(row, rare_group=rare if index < 4 else "A" if index % 2 else "B") for index, row in enumerate(req.data.rows))
            data = replace(req.data, rows=rows, features=(*req.data.features, covariate))
            mediator_rows = tuple(
                {
                    "spine_key": row["spine_key"],
                    "measure": name,
                    "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                    "period_end": date(row["window_year"] - 1, 12, 31),
                    "alignment_status": "aligned",
                }
                for row in rows
                for name in mediation.MEDIATORS
            )
            output = mediation.analyze_mediation(
                data, mediator_rows, req.process_references, (req.cmi_reference, covariate.reference), req.config, Deadline.after(30)
            )
            for name, result in output["mediators"].items():
                seed = seed_for(req.config["master_seed"], data.hai_type, "mediation_" + name)
                draws = req.config["bootstrap"]["mediation"]["draws"]
                absent = sum(not np.any(positions < 4) for positions in research_tests.hospital_resamples(tuple(row["ccn"] for row in rows), draws, seed))
                require(result["status"] == "fitted" and result["bootstrap"]["invalid_draws"] == 0, "absent covariate level invalidated a mediation draw")
                require(0 < absent < draws, "rare-covariate fixture did not exercise both hospital draws")
                require(result["bootstrap"]["draws_with_dropped_covariate_columns"] == absent, "dropped-covariate draw count is wrong")
                require(set(result["effects"]) == {"process"}, "covariate removal changed process coefficient identity")
                matrix = np.column_stack(
                    (
                        np.ones(len(rows)),
                        [row["process"] for row in rows],
                        [row["cmi"] for row in rows],
                        [row["rare_group"] == "B" for row in rows],
                        [index < 4 for index in range(len(rows))],
                    )
                )
                mediator = np.asarray([row["value_number"] for row in mediator_rows if row["measure"] == name])
                coefficients = np.linalg.lstsq(matrix, np.column_stack((mediator, data.y)), rcond=None)[0]
                residuals = np.column_stack((mediator, data.y)) - matrix @ coefficients
                b = residuals[:, 0] @ residuals[:, 1] / (residuals[:, 0] @ residuals[:, 0])
                expected = coefficients[1, 0] * b
                require(
                    np.isclose(result["effects"]["process"]["indirect_effect"], expected, rtol=1e-11, atol=1e-12),
                    "covariate removal shifted a process coefficient",
                )

    def mediation_missing_process_level() -> None:
        exposure = Feature("synthetic:exposure", "category")
        widths: list[int] = []
        original_solve = np.linalg.lstsq

        def recorded_solve(matrix: Any, responses: Any, **kwargs: Any) -> Any:
            widths.append(matrix.shape[1])
            return original_solve(matrix, responses, **kwargs)

        for rare in ("Z", None):
            rows = tuple(dict(row, exposure=rare if index < 4 else "A" if index % 2 else "B") for index, row in enumerate(req.data.rows))
            data = replace(req.data, rows=rows, features=(*req.data.features, exposure))
            mediator_rows = tuple(
                {
                    "spine_key": row["spine_key"],
                    "measure": name,
                    "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                    "period_end": date(row["window_year"] - 1, 12, 31),
                    "alignment_status": "aligned",
                }
                for row in rows
                for name in mediation.MEDIATORS
            )
            widths.clear()
            with patch.object(np.linalg, "lstsq", recorded_solve):
                output = mediation.analyze_mediation(data, mediator_rows, (exposure.reference,), (req.cmi_reference,), req.config, Deadline.after(30))
            require(set(widths) == {4}, "absent process level was removed from the frozen design")
            for name, result in output["mediators"].items():
                seed = seed_for(req.config["master_seed"], data.hai_type, "mediation_" + name)
                draws = req.config["bootstrap"]["mediation"]["draws"]
                absent = sum(not np.any(positions < 4) for positions in research_tests.hospital_resamples(tuple(row["ccn"] for row in rows), draws, seed))
                require(
                    result["status"] == "fitted" and result["bootstrap"]["invalid_draws"] == absent,
                    "absent process level was dropped instead of invalidating its draw",
                )
                require(result["bootstrap"]["draws_with_dropped_covariate_columns"] == 0, "process column was counted as a dropped covariate")

    def mediation_half_missing_exposures() -> None:
        sparse = Feature("synthetic:sparse_exposure", "number")
        other = Feature("synthetic:other_sparse_exposure", "number")
        rows = tuple(
            dict(
                row,
                sparse_exposure=row["extra"] if index % 5 == 0 else None,
                other_sparse_exposure=row["cmi"] if index % 4 == 0 else None,
            )
            for index, row in enumerate(req.data.rows)
        )
        data = replace(req.data, rows=rows, features=(*req.data.features, sparse, other))
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for row in rows
            for name in mediation.MEDIATORS
        )

        def run(processes: tuple[str, ...]) -> Any:
            return mediation.analyze_mediation(data, mediator_rows, processes, (req.cmi_reference,), req.config, Deadline.after(30))

        kept_only = run(req.process_references)
        mixed = run((*req.process_references, sparse.reference))
        for name, result in mixed["mediators"].items():
            require(result["status"] == "fitted", f"{name}: the kept exposure was not estimated: {result}")
            require(result["dropped_exposures"] == [sparse.reference], f"{name}: the dropped exposure is not recorded by reference: {result}")
            require(set(result["effects"]) == {"process"}, f"{name}: effects name a dropped exposure: {sorted(result['effects'])}")
            expected = kept_only["mediators"][name]
            require(
                result["effects"] == expected["effects"] and result["bootstrap"] == expected["bootstrap"],
                f"{name}: a dropped exposure changed the effects or the bootstrap of the kept ones",
            )
            require(
                (result["included_rows"], result["excluded_rows"]) == (expected["included_rows"], expected["excluded_rows"]),
                f"{name}: a dropped exposure changed the row counts",
            )
            require(expected["dropped_exposures"] == [], f"{name}: nothing was dropped yet a name is recorded")
        require(json.dumps(run((*req.process_references, sparse.reference)), sort_keys=True) == json.dumps(mixed, sort_keys=True), "a rerun changed the result")
        every = run((sparse.reference, other.reference))
        for name, result in every["mediators"].items():
            require(result["status"] == "not_estimable" and result["dropped_exposures"] == [sparse.reference, other.reference], f"{name}: {result}")
            require("no process exposure" in result["reason"] and "half-missing" in result["reason"], f"{name}: the reason is not named: {result['reason']}")
            require("effects" not in result and result["included_rows"] > 0, f"{name}: a not estimable result kept effects or lost its rows: {result}")
        require(json.dumps(run((sparse.reference, other.reference)), sort_keys=True) == json.dumps(every, sort_keys=True), "a rerun changed the refusal")

    def mediate(data: Any, mediator_rows: Any, processes: tuple[str, ...]) -> Any:
        return mediation.analyze_mediation(data, mediator_rows, processes, (req.cmi_reference,), req.config, Deadline.after(60))

    def mediation_joint_test_keeps_its_size() -> None:
        """Without any indirect effect a separate interval excludes zero in most panels of 40 exposures, and the joint test rejects near 5 percent of them."""
        seeds, separate, joint = 40, 0, 0
        for seed in range(seeds):
            output = mediate(*mediation_panel(seed))
            effects = output["mediators"]["PSI_90"]["effects"].values()
            separate += any(effect["interval"][0] > 0 or effect["interval"][1] < 0 for effect in effects)
            joint += output["joint"]["p_value"] <= 0.05
        require(separate >= 30, f"the panels do not show the fault: a separate interval excludes zero in {separate} of {seeds}")
        require(joint <= 5, f"the joint test rejects {joint} of {seeds} panels without an indirect effect")

    def mediation_joint_test_names_the_planted_path() -> None:
        """One true path is found and named, whatever the order of the exposures."""
        data, mediators, references = mediation_panel(5, path=0.6, exposures=12)
        first, reverse = mediate(data, mediators, references), mediate(replace(data, features=data.features[::-1]), mediators, references[::-1])
        joint = first["joint"]
        require(joint["status"] == "fitted" and joint["hypothesis"] == "H3" and joint["main_test"] == "joint_indirect_effect", f"joint record: {joint}")
        require(joint["p_value"] == 0.01 and joint["largest_effect"] == "exposure_07", f"the planted path was not found: {joint}")
        require(joint["significant_effects"] == ["exposure_07"], f"effects outside the band: {joint['significant_effects']}")
        for key in ("statistic", "critical_value"):
            require(math.isclose(joint[key], reverse["joint"][key], rel_tol=1e-9), f"the order of the exposures changed the {key}")
        for key in ("p_value", "largest_effect", "significant_effects", "family_size", "valid_draws"):
            require(joint[key] == reverse["joint"][key], f"the order of the exposures changed the {key}")

    def mediation_joint_test_follows_its_definition() -> None:
        """The statistic, the p-value and the band of each mediator are the hand-computed ones over its own valid draws."""
        exposure = Feature("synthetic:exposure", "category")
        rows = tuple(dict(row, exposure="Z" if index < 4 else "A" if index % 2 else "B") for index, row in enumerate(req.data.rows))
        data = replace(req.data, rows=rows, features=(*req.data.features, exposure))
        aligned = {"alignment_status": "aligned"}
        noise = np.random.default_rng(91).normal(size=(len(rows), 2))
        mediator_rows = tuple(
            {"spine_key": row["spine_key"], "measure": name, "value_number": 0.1 * row["process"] + float(noise[index, place]), **aligned}
            | {"period_end": date(row["window_year"] - 1, 12, 31)}
            for index, row in enumerate(rows)
            for place, name in enumerate(mediation.MEDIATORS)
        )
        found: list[Any] = []
        original = mediation._products

        def recorded(*args: Any) -> Any:
            found.append(None)
            found[-1] = original(*args)
            return found[-1]

        with patch.object(mediation, "_products", recorded):
            output = mediate(data, mediator_rows, (*req.process_references, exposure.reference))
        draws = req.config["bootstrap"]["mediation"]["draws"]
        halves = [found[: draws + 1], found[draws + 1 :]]
        require(all(sum(item is None for item in half) > 0 for half in halves), "the fixture loses no draw of a mediator")
        for name, test, half in zip(mediation.MEDIATORS, ("joint", "joint_exploratory"), halves, strict=True):
            valid = [effects for effects in half[1:] if effects is not None]
            estimates = np.asarray([effect["indirect_effect"] for effect in half[0].values()])
            drawn = np.asarray([[effects[key]["indirect_effect"] for key in half[0]] for effects in valid])
            errors = drawn.std(axis=0, ddof=1)
            largest = np.sort(np.max(np.abs(drawn - estimates) / errors, axis=1))
            statistic = float(np.max(np.abs(estimates) / errors))
            joint, fitted = output[test], output["mediators"][name]
            counted = (joint["mediator"], joint["draws"], joint["valid_draws"], joint["family_size"])
            require(counted == (name, draws, fitted["bootstrap"]["valid_draws"], len(half[0])), f"{name}: the family or the draws differ: {joint}")
            require(math.isclose(joint["statistic"], statistic, rel_tol=1e-9), f"{name}: the statistic is not the largest standardized indirect effect")
            require(math.isclose(joint["p_value"], (1 + int(np.sum(largest >= statistic))) / (1 + len(valid)), rel_tol=1e-12), f"{name}: another p-value")
            require(0.05 < joint["p_value"] < 1, f"{name}: the fixture has no p-value inside its range: {joint['p_value']}")
            critical = float(largest[math.ceil(0.95 * (len(valid) + 1)) - 1])
            require(math.isclose(joint["critical_value"], critical, rel_tol=1e-9), f"{name}: the band does not use the 95 percent quantile")
            bands = [effect["joint_interval"] for effect in fitted["effects"].values()]
            expected = np.column_stack((estimates - critical * errors, estimates + critical * errors))
            require(np.allclose(bands, expected, rtol=1e-9), f"{name}: the band is not the estimate plus and minus the critical value times the standard error")

    def mediation_joint_band_agrees_with_the_p_value() -> None:
        """The band leaves out zero for some effect exactly when the p-value is at most 0.05, also when the statistic ties with the critical value."""
        data, mediators, references = mediation_panel(5, exposures=8, hospitals=60)
        config = {**req.config, "bootstrap": {"mediation": {"draws": 19, "confidence_level": 0.95}}}
        decisions = set()
        for effect in (0.237, -0.237, *(sign * 0.013 * step for step in range(1, 31) for sign in (1, -1))):
            for first in (0.0, 0.5):
                drawn = [[(index + first) * effect / 18, 0.001 * (index % 3)] for index in range(19)]
                calls = iter([[effect, 0.001], *drawn])

                def planned(*_: Any, calls: Any = calls) -> Any:
                    return {f"exposure_0{place}": {"indirect_effect": value} for place, value in enumerate(next(calls))}

                with patch.object(mediation, "_products", planned):
                    output = mediation.analyze_mediation(data, mediators, references, (req.cmi_reference,), config, Deadline.after(20))
                joint, effects = output["joint"], output["mediators"]["PSI_90"]["effects"]
                outside = sorted(name for name, item in effects.items() if item["joint_interval"][0] > 0 or item["joint_interval"][1] < 0)
                where = f"effect {effect} with draws from step {first}: p {joint['p_value']}, band {effects['exposure_00']['joint_interval']}"
                require(outside == joint["significant_effects"], f"the band and the named effects differ for {where}")
                require(bool(outside) == (joint["p_value"] <= 0.05), f"the band and the p-value differ for {where}")
                decisions.add((first, joint["p_value"]))
        require(decisions == {(0.0, 0.1), (0.5, 0.05)}, f"the fixture does not hold the tie and the smallest p-value: {sorted(decisions)}")

    def mediation_h3_reads_psi_90_only() -> None:
        """An effect through PSI-13 alone shows in the exploratory test and leaves H3 not rejected, and PSI-13 cannot change or replace the PSI-90 result."""
        data, through, references = mediation_panel(5, path=0.6, exposures=12)
        noise = np.random.default_rng(77).normal(size=(2, len(through)))
        silent, other = (tuple(dict(row, value_number=float(value)) for row, value in zip(through, values, strict=True)) for values in noise)
        psi_13, other_13 = (tuple(dict(row, measure="PSI_13") for row in rows) for rows in (through, other))
        output = mediate(data, (*silent, *psi_13), references)
        joint = output["joint"]
        require(joint["status"] == "fitted" and joint["p_value"] > 0.05 and not joint["significant_effects"], f"an effect through PSI-13 rejected H3: {joint}")
        exploratory = output["joint_exploratory"]
        named = {key: joint.get(key) for key in ("mediator", "hypothesis", "main_test", "exploratory", "family_size")}
        expected = {"mediator": "PSI_90", "hypothesis": "H3", "main_test": "joint_indirect_effect", "exploratory": False, "family_size": 12}
        require(named == expected, f"the H3 record: {named}")
        require(
            exploratory["p_value"] == 0.01 and exploratory["significant_effects"] == ["exposure_07"], f"the exploratory test missed the path: {exploratory}"
        )
        require(exploratory["mediator"] == "PSI_13" and exploratory["exploratory"] is True, f"the test through PSI-13 is not marked exploratory: {exploratory}")
        require("hypothesis" not in exploratory and "main_test" not in exploratory, f"the exploratory test names a hypothesis: {exploratory}")
        for name, rows in (("other PSI-13 values", (*silent, *other_13)), ("no PSI-13 value", silent)):
            changed = mediate(data, rows, references)
            require(changed["joint"] == joint and changed["mediators"]["PSI_90"] == output["mediators"]["PSI_90"], f"{name} changed the PSI-90 result")
            require(changed["joint_exploratory"] != exploratory, f"{name} left the exploratory test as it was")
        alone = mediate(data, psi_13, references)
        require(alone["joint_exploratory"]["significant_effects"] == ["exposure_07"], f"PSI-13 alone: {alone['joint_exploratory']}")
        refused = alone["joint"]
        require(refused["status"] == "not_estimable" and refused["reason_code"] == "no_indirect_effect" and "p_value" not in refused, f"no PSI-90: {refused}")
        require("PSI_90" in refused["reason"] and "no aligned finite mediator values" in refused["reason"], f"the reason of PSI-90 is lost: {refused}")
        require(refused["hypothesis"] == "H3" and len(refused["left_out"]) == 12, f"no PSI-90: {refused}")

    def mediation_joint_test_names_what_it_leaves_out() -> None:
        """An exposure over half missing and one that does not vary are named with their reason, and none counts as a zero effect."""
        extra = tuple(Feature(f"synthetic:{name}", "number") for name in ("sparse", "constant"))
        data, mediators, references = mediation_panel(5, path=0.6, exposures=12)
        rows = tuple(dict(row, sparse=row["cmi"] if index % 5 == 0 else None, constant=1.0) for index, row in enumerate(data.rows))
        wide = replace(data, rows=rows, features=(*data.features, *extra))
        output, plain = mediate(wide, mediators, (*references, *(feature.reference for feature in extra))), mediate(data, mediators, references)
        joint = output["joint"]
        left = joint["left_out"]
        require("half" in left.get("sparse", "") and "vary" in left.get("constant", ""), f"left out: {left}")
        require(output["joint_exploratory"]["left_out"].get("exposure_00") == "no aligned finite mediator values", f"PSI-13: {output['joint_exploratory']}")
        require(len(left) == 2 and joint["family_size"] == 12, f"the family counts an effect that was left out: {joint}")
        same = {key: value for key, value in joint.items() if key != "left_out"}
        require(same == {key: value for key, value in plain["joint"].items() if key != "left_out"}, "an exposure that was left out changed the joint test")
        original = mediation._products

        def fixed(*args: Any) -> Any:
            effects = original(*args)
            effects["exposure_03"]["indirect_effect"] = 0.25
            return effects

        with patch.object(mediation, "_products", fixed):
            still = mediate(data, mediators, references)
        require("spread" in still["joint"]["left_out"].get("exposure_03", ""), f"an effect without a spread is not named: {still['joint']}")
        require(
            still["joint"]["family_size"] == 11 and "joint_interval" not in still["mediators"]["PSI_90"]["effects"]["exposure_03"], "it stayed in the family"
        )
        nothing = mediate(data, (), references)["joint"]
        require(nothing["status"] == "not_estimable" and "p_value" not in nothing and len(nothing["left_out"]) == 12, f"no mediator: {nothing}")
        few = {**req.config, "bootstrap": {"mediation": {"draws": 18, "confidence_level": 0.95}}}
        short = mediation.analyze_mediation(data, mediators, references, (req.cmi_reference,), few, Deadline.after(60))["joint"]
        require(short["status"] == "not_estimable" and short["reason_code"] == "too_few_valid_draws" and "p_value" not in short, f"18 draws: {short}")

    def mediation_records_dropped_exposures_when_the_covariate_fails() -> None:
        sparse = Feature("synthetic:sparse_exposure", "number")
        rows = tuple(dict(row, cmi=None, sparse_exposure=row["extra"] if index % 5 == 0 else None) for index, row in enumerate(req.data.rows))
        data = replace(req.data, rows=rows, features=(*req.data.features, sparse))
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for row in rows
            for name in mediation.MEDIATORS
        )
        output = mediation.analyze_mediation(
            data, mediator_rows, (*req.process_references, sparse.reference), (req.cmi_reference,), req.config, Deadline.after(30)
        )
        for name, result in output["mediators"].items():
            require(result["status"] == "not_estimable" and "forced covariate" in result["reason"], f"{name}: the covariate refusal is not named: {result}")
            require(
                result["dropped_exposures"] == [sparse.reference],
                f"{name}: the over-half-missing exposure was not recorded before the covariate refusal: {result}",
            )

    def mediation_names_the_covariate_when_no_exposure_survives() -> None:
        sparse = Feature("synthetic:sparse_exposure", "number")
        rows = tuple(dict(row, cmi=None, sparse_exposure=row["extra"] if index % 5 == 0 else None) for index, row in enumerate(req.data.rows))
        data = replace(req.data, rows=rows, features=(*req.data.features, sparse))
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + row["extra"] * 0.2,
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for row in rows
            for name in mediation.MEDIATORS
        )
        output = mediation.analyze_mediation(data, mediator_rows, (sparse.reference,), (req.cmi_reference,), req.config, Deadline.after(30))
        for name, result in output["mediators"].items():
            require(result["status"] == "not_estimable" and "forced covariate" in result["reason"], f"{name}: the covariate refusal is not named: {result}")
            require(result["dropped_exposures"] == [sparse.reference], f"{name}: the dropped exposure was not recorded: {result}")

    def mediation_frozen_indicator_aliases() -> None:
        rows = tuple(dict(row, cmi=None, extra=None) if index < 4 else row for index, row in enumerate(req.data.rows))
        data = replace(req.data, rows=rows)
        mediator_rows = tuple(
            {
                "spine_key": row["spine_key"],
                "measure": name,
                "value_number": row["process"] * 0.8 + req.data.rows[index]["extra"] * 0.2 + 0.1 * np.sin(index),
                "period_end": date(row["window_year"] - 1, 12, 31),
                "alignment_status": "aligned",
            }
            for index, row in enumerate(rows)
            for name in mediation.MEDIATORS
        )
        aliases = []
        original = FoldPreprocessor.fit

        def recorded(self: Any, values: Any, y: Any = None) -> Any:
            result = original(self, values, y)
            aliases.append(dict(self.indicator_aliases_))
            return result

        with patch.object(FoldPreprocessor, "fit", recorded):
            output = mediation.analyze_mediation(
                data, mediator_rows, req.process_references, (req.cmi_reference, req.data.features[2].reference), req.config, Deadline.after(30)
            )
        require(
            len(aliases) == 2 * (req.config["bootstrap"]["mediation"]["draws"] + 2) and all(value == {"extra__missing": "cmi__missing"} for value in aliases),
            "mediation did not freeze shared indicator aliases across draws",
        )
        require(
            all(result["status"] == "fitted" and result["bootstrap"]["invalid_draws"] == 0 for result in output["mediators"].values()),
            "frozen shared-indicator mediation did not fit every draw",
        )

    def native_shap_failure() -> None:
        class ExplainerFailure(Exception):
            pass

        try:
            with (
                libraries() as replacements,
                patch.object(panel, "native_fits", side_effect=panel_standin),
                patch.object(replacements["shap.utils._exceptions"], "ExplainerError", ExplainerFailure),
                patch.object(replacements["shap"], "TreeExplainer", side_effect=ExplainerFailure("synthetic explainer failure")),
            ):
                output = suite.fit_models(req)
        except ExplainerFailure as error:
            raise AssertionError("native SHAP failure discarded the fitted slots") from error
        require(output.shap["status"] == "not_estimable" and output.candidate is not None, "native SHAP failure lost its explicit status or candidate")

    def configured_shap_sample() -> None:
        config = {**req.config, "shap": {"sample_cap": 7}}
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            output = suite.fit_models(replace(req, config=config))
        require(output.shap["sample_count"] == 7 and output.shap["sample_cap"] == 7, "SHAP ignored the configured sample cap")

    def approved_nested_policy() -> None:
        changed = replace(req, feature_lists={**req.feature_lists, "rq4_reduced": (req.process_references[0],)})
        with libraries():
            result = research_tests.nested_comparison(changed)
        require(result["status"] == "fitted" and result["cmi_in_reduced"] is False, "CMS-only nested comparison did not fit without CMI")
        require(req.cmi_reference in result["full_references"], "nested full model lost CMI")
        invalid = [req.data.features[1], req.data.features[2]]
        invalid.extend(
            Feature(f"feature_matrix_hospital_window:{name}", "number", family="hospital_window") for name in ("cmi_cases", "has_cmi", "is_cmi_held")
        )
        invalid.extend(
            (Feature("feature_matrix_cost_report:cost", "number", family="cost_report"), Feature("feature_matrix_county:svi", "number", family="county"))
        )
        for feature in invalid:
            extra = () if feature.reference in {item.reference for item in req.data.features} else (feature,)
            rows = tuple(dict(row, **{feature.name: 1.0}) for row in req.data.rows) if extra else req.data.rows
            data = replace(req.data, rows=rows, features=(*req.data.features, *extra))
            lists = {
                **changed.feature_lists,
                "rq4_reduced": (req.process_references[0], feature.reference),
                "m2_elastic_net": (*req.feature_lists["m2_elastic_net"], *(item.reference for item in extra)),
            }
            with libraries():
                rejects(partial(research_tests.nested_comparison, replace(changed, data=data, feature_lists=lists)), "CMS-only")
        lists = {
            **changed.feature_lists,
            "m2_elastic_net": tuple(reference for reference in req.feature_lists["m2_elastic_net"] if reference != req.cmi_reference),
        }
        with libraries():
            rejects(lambda: research_tests.nested_comparison(replace(changed, feature_lists=lists)), "full list omits CMI")

        designated = Feature("feature_matrix_hospital_window:declared_case_mix", "number", family="hospital_window")
        renamed = replace(
            changed,
            cmi_reference=designated.reference,
            data=replace(
                req.data,
                features=(req.data.features[0], designated, req.data.features[2]),
                rows=tuple({**{key: value for key, value in row.items() if key != "cmi"}, designated.name: row["cmi"]} for row in req.data.rows),
            ),
            feature_lists={
                **{
                    slot: tuple(designated.reference if reference == req.cmi_reference else reference for reference in references)
                    for slot, references in changed.feature_lists.items()
                },
                "rq4_reduced": (req.process_references[0], designated.reference),
            },
        )
        with libraries():
            rejects(lambda: research_tests.nested_comparison(renamed), "CMS-only")

    def ownership_fixed_part_policy() -> None:
        group = Feature("feature_matrix_hospital_window:control_type_code", "category", family="hospital_window")
        lists = {**req.feature_lists, **{slot: (*req.feature_lists[slot], group.reference) for slot in SLOTS}}
        changed = replace(req, data=replace(req.data, features=(*req.data.features, group)), feature_lists=lists)
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            for slot in SLOTS:
                result = suite.fit_slot(changed, slot)
                require(result.status == "fitted", f"ownership fixed-part policy prevented {slot}: {result.reason}")
                kept = result.details["selected_references"]
                require((group.reference in kept) == (slot != "m3_mixed"), f"ownership fixed-part policy is wrong for {slot}")
                if slot == "m3_mixed":
                    require(
                        not any(name.startswith("control_type_code") for name in result.details["coefficients"]), "mixed fixed coefficients contain ownership"
                    )
        require(changed.feature_lists == lists, "mixed ownership exclusion mutated the caller's feature lists")

    def mixed_likelihood_fit(operation: Any) -> Any:
        """Fit m3 with the ownership variance at the peak of the exact likelihood and the exact tail of the likelihood-ratio test."""
        exact = SimpleNamespace(sf=lambda statistic, degrees: math.erfc(math.sqrt(statistic / 2)))
        with libraries() as replacements:
            replacements["scipy.stats"].chi2 = exact
            with patch.object(replacements["statsmodels.api"].MixedLM, "fit", near_boundary_fit({"lbfgs": (True, None, 0.0, ())}, [])):
                return suite.fit_slot(operation, "m3_mixed")

    def mixed_finds_an_effect_of_the_ownership_class() -> None:
        found = mixed_likelihood_fit(ownership_class_request(0.6))
        require(found.status == "fitted", f"m3 did not fit: {found.reason}")
        require(
            found.details["icc"] > 0.2 and found.details["p_value"] < 0.05,
            f"m3 missed an effect of the ownership class: ICC {found.details['icc']:.4f}, p {found.details['p_value']:.3g}",
        )
        none = mixed_likelihood_fit(ownership_class_request(0.0))
        require(none.status == "fitted", f"m3 did not fit without an ownership effect: {none.reason}")
        require(
            none.details["icc"] < 0.02 and none.details["p_value"] > 0.05,
            f"m3 reports an ownership effect that is not there: ICC {none.details['icc']:.4f}, p {none.details['p_value']:.3g}",
        )

    def mixed_leaves_every_form_of_the_ownership_class_out() -> None:
        from scripts.training import bundle

        changed = ownership_class_request(0.6)
        group, owner_class = (f"feature_matrix_hospital_window:{name}" for name in ("control_type_code", "ownership_class"))
        report_code = "feature_matrix_hospital:c002__value__category"
        fitted = fitted_model_suite("m3", changed)
        mixed = fitted.slots["m3_mixed"]
        require(mixed.status == "fitted", f"m3 did not fit: {mixed.reason}")
        details = mixed.details
        fixed = ["intercept", "process", "cmi", "extra", "shared_gap", "shared_gap__missing"]
        require(list(details["coefficients"]) == fixed, f"the fixed columns of m3: {list(details['coefficients'])}")
        recorded = {key: value for key, value in details.items() if key != "excluded_fixed_references"}
        for column in ("ownership_class", "c002__value__category"):
            require(column not in json.dumps(recorded), f"the run record of m3 still uses {column}")
        require(details["excluded_fixed_references"] == [group, owner_class, report_code], f"excluded columns: {details['excluded_fixed_references']}")
        kept = bundle.feature_list_document(fitted)["kept_references"]
        require(group in kept and not {owner_class, report_code} & set(kept), f"the kept list must hold the grouping column and no other form of it: {kept}")
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            for slot in ("m2_elastic_net", "m4_boosting", "m5_spatial", "m6_fixed_effects"):
                other = suite.fit_slot(changed, slot)
                selected = set(other.details["selected_references"]) if other.status == "fitted" else set()
                require({owner_class, report_code} <= selected, f"{slot} lost an ownership column: {other.reason}")
                require("excluded_fixed_references" not in other.details, f"{slot} records an excluded column")

    def missing_ownership_policy() -> None:
        nullable = getattr(sys.modules.get("pandas"), "NA", None)
        nulls = (None, float("nan"), np.float64("nan"), np.float32("nan"))
        for null in (*nulls, nullable) if nullable is not None else nulls:
            missing_ownership_value(null)

    def missing_ownership_value(null: Any) -> None:
        missing = {0, 3, 5, 11}
        rows = tuple(
            dict(row, control_type_code=null, process=10000.0 if row["window_year"] < 2023 else row["process"]) if index in missing else row
            for index, row in enumerate(req.data.rows)
        )
        changed = replace(req, data=replace(req.data, rows=rows), feature_lists={**req.feature_lists, "rq4_reduced": (req.process_references[0],)})
        with libraries(), patch.object(panel, "native_fits", side_effect=panel_standin):
            training, _ = changed.data.split()
            design = FoldPreprocessor(changed.data.features).fit_transform(training.rows)
            rejects(lambda: suite.MixedRegressor().fit(design, training.y), "ownership group is missing")
            result = suite.fit_slot(changed, "m3_mixed")
            require(result.status == "fitted" and len(result.predictions) == 46, "mixed model did not exclude only missing-ownership windows")
            require(result.details["excluded_missing_ownership"] == {"training": 2, "holdout": 2, "total": 4}, "missing-ownership counts are wrong")
            require(result.details["training_rows"] == 142 and result.details["holdout_rows"] == 46, "mixed eligible row counts are wrong")
            require(result.holdout_positions == tuple(index for index in range(48) if index not in (0, 2)), "mixed predictions lost their holdout positions")
            training, _ = changed.data.split()
            expected_median = float(np.median([row["process"] for row in training.rows if isinstance(row["control_type_code"], str)]))
            require(
                result.pipeline.named_steps["prepare"].medians_[req.process_references[0]] == expected_median,
                "excluded ownership rows changed mixed preprocessing",
            )
            original_moran = suite.moran_test
            _, full_holdout = changed.data.split()
            eligible = full_holdout.subset(result.holdout_positions)

            def checked_moran(residuals: Any, keys: Any, *args: Any, **kwargs: Any) -> Any:
                require(
                    keys == eligible.keys and np.allclose(residuals, eligible.y - np.asarray(result.predictions)),
                    "Moran residuals do not match the eligible mixed holdout rows",
                )
                return original_moran(residuals, keys, *args, **kwargs)

            with patch.object(suite, "moran_test", side_effect=checked_moran):
                output = suite.fit_models(changed)
            repeated = suite.fit_models(replace(changed, deadline=Deadline.after(60)))
            for slot in ("m1_ols", "m2_elastic_net", "m4_boosting", "m6_fixed_effects"):
                require(output.slots[slot].status == "fitted" and len(output.slots[slot].predictions) == 48, f"missing ownership removed rows from {slot}")
                require(output.slots[slot].details["training_rows"] == 144, f"missing ownership removed training rows from {slot}")
            payload = output.to_result()
            require(payload == repeated.to_result(), "missing-ownership results changed on rerun")
            mixed = output.slots["m3_mixed"]
            for changed_mixed in (
                replace(mixed, predictions=(mixed.predictions[0] + 0.1, *mixed.predictions[1:])),
                replace(mixed, holdout_positions=(0, *mixed.holdout_positions[1:])),
            ):
                changed_output = replace(output, slots={**output.slots, "m3_mixed": changed_mixed})
                require(
                    changed_output.to_result()["holdout_predictions_content_sha256"] != payload["holdout_predictions_content_sha256"],
                    "canonical prediction hash lost a mixed prediction or its row identity",
                )
            require(payload["counts"]["training"] == 144 and payload["counts"]["holdout"] == 48, "mixed filtering changed global split counts")
            require(payload["selection"]["comparison_holdout_rows"] == 46, "model selection used unmatched holdout cohorts")
            require(payload["selection"]["registry_holdout_rows"] == 48, "mixed exclusions changed the registry cohort")
            require(
                output.research["spatial"]["residual_model"] == "m3_mixed" and output.research["spatial"]["included_hospitals"] == 46,
                "Moran residuals lost the mixed model's eligible row alignment",
            )
            _, holdout = changed.data.split()
            tree_predictions = dict(zip(holdout.keys, output.slots["m4_boosting"].predictions, strict=True))
            stressed_rows = tuple(
                dict(row, **{changed.data.label: tree_predictions[row["spine_key"]] if isinstance(row["control_type_code"], str) else 10000.0})
                if row["window_year"] == 2023
                else row
                for row in changed.data.rows
            )
            stressed = suite.fit_models(replace(changed, data=replace(changed.data, rows=stressed_rows), deadline=Deadline.after(60)))
            require(stressed.selected == "m4_boosting" and stressed.candidate == "m4_boosting", "model selection ranked different holdout cohorts")
            require(stressed.to_result()["selection"]["comparison_rmse"]["m4_boosting"] == 0.0, "comparison RMSE used excluded mixed holdout windows")
            for split in ("training", "holdout"):
                empty_rows = tuple(
                    dict(row, control_type_code=null) if ((row["window_year"] < 2023) == (split == "training")) else row for row in req.data.rows
                )
                failed = suite.fit_slot(replace(changed, data=replace(req.data, rows=empty_rows)), "m3_mixed")
                require(failed.status == "not_estimable" and "ownership" in failed.reason, f"empty mixed {split} split did not produce its intended status")
                require(
                    failed.details["excluded_missing_ownership"][split] == (144 if split == "training" else 48), "failed mixed model lost its exclusion count"
                )

    def robust_spatial_choice_policy() -> None:
        """The plain LM tests decide when one of them is significant. The robust ones decide only between two significant plain ones."""
        names = ("lm_lag", "lm_error", "rlm_lag", "rlm_error")
        strong, medium, none = (30.0, 0.001), (29.0, 0.001), (1.0, 0.4)
        plain, one_robust = "one_significant_plain_alternative", "one_significant_robust_alternative"
        both_robust, neither_robust = "both_significant_larger_robust_statistic", "neither_robust_significant_larger_plain_statistic"
        choices = (
            ((strong, none, (1.0, 0.3), (0.1, 0.8)), "lag", plain),
            ((none, strong, (0.1, 0.8), (1.0, 0.3)), "error", plain),
            ((strong, none, none, strong), "lag", plain),
            ((none, strong, strong, none), "error", plain),
            ((strong, medium, (8.0, 0.01), (20.0, 0.5)), "lag", one_robust),
            ((strong, medium, (20.0, 0.5), (8.0, 0.01)), "error", one_robust),
            ((medium, strong, (10.0, 0.02), (9.0, 0.001)), "lag", both_robust),
            ((strong, medium, (9.0, 0.001), (10.0, 0.02)), "error", both_robust),
            ((strong, medium, (2.0, 0.16), (1.0, 0.3)), "lag", neither_robust),
            ((medium, strong, (1.0, 0.3), (2.0, 0.05)), "error", neither_robust),
        )
        for tests, expected, rule in choices:
            with libraries() as replacements:
                replacements["spreg"].OLS = lm_tests(*tests)
                result = suite.fit_slot(req, "m5_spatial")
            found = (result.status, result.details.get("kind"), result.details.get("lm_selection"))
            require(found == ("fitted", expected, rule), f"LM tests {tests}: {found}, expected {expected} by {rule}: {result.reason}")
            require(result.details["lm_diagnostics"] == dict(zip(names, map(list, tests), strict=True)), "the record lacks an LM statistic or p-value")
        for tests, reason in (
            (((3.0, 0.05), (2.0, 0.5), strong, strong), "significant"),
            ((strong, strong, (8.0, 0.01), (8.0, 0.01)), "equal"),
            ((strong, strong, none, none), "equal"),
            (((float("nan"), 0.01), strong, strong, none), "finite"),
            ((strong, strong, (float("nan"), 0.01), none), "finite"),
        ):
            with libraries() as replacements:
                replacements["spreg"].OLS = lm_tests(*tests)
                result = suite.fit_slot(req, "m5_spatial")
            require(result.status == "not_estimable" and reason in result.reason, f"unresolved LM tests {tests}: {result.status} {result.reason}")
            kept = result.details.get("lm_diagnostics")
            require(reason == "finite" or kept == dict(zip(names, map(list, tests), strict=True)), f"the refusal lost its LM tests: {result.details}")
            slots = {name: SlotResult(name, "not_run", "not part of this test") for name in SLOTS} | {"m5_spatial": result}
            suite.ModelSuite(req, slots, None, None, {}, {}).to_result()

    def robust_lm_tests_count_only_between_two_significant_plain_ones() -> None:
        """A robust LM value that is not finite does not stop a choice that the plain tests make alone, and the record holds a null in its place."""
        strong, none, broken = (30.0, 0.001), (1.0, 0.4), (float("nan"), float("inf"))
        for tests, kind in (((strong, none, broken, none), "lag"), ((none, strong, none, broken), "error"), ((strong, none, broken, broken), "lag")):
            with libraries() as replacements:
                replacements["spreg"].OLS = lm_tests(*tests)
                result = suite.fit_slot(req, "m5_spatial")
            found = (result.status, result.details.get("kind"), result.details.get("lm_selection"))
            require(found == ("fitted", kind, "one_significant_plain_alternative"), f"LM tests {tests}: {found}: {result.reason}")
            kept = result.details["lm_diagnostics"]
            require(kept["lm_lag"] == list(tests[0]) and kept["lm_error"] == list(tests[1]), f"the plain tests changed: {kept}")
            require([None, None] in (kept["rlm_lag"], kept["rlm_error"]), f"a value that is not finite is not null: {kept}")
            slots = {name: SlotResult(name, "not_run", "not part of this test") for name in SLOTS} | {"m5_spatial": result}
            suite.ModelSuite(req, slots, None, None, {}, {}).to_result()
        with libraries() as replacements:
            replacements["spreg"].OLS = lm_tests(none, (3.0, 0.08), broken, broken)
            quiet = suite.fit_slot(req, "m5_spatial")
        require(quiet.details.get("reason_code") == "no_significant_lm", f"robust values that are not finite hid two quiet plain tests: {quiet.reason}")

    def spatial_refusals_keep_the_finite_diagnostics() -> None:
        """Every refusal after the LM tests keeps their finite values, and every refusal after the choice keeps the choice and its rule."""
        strong, none = (30.0, 0.001), (1.0, 0.4)

        def estimator(parameter: float = 0.2, intercept: float = 1.0, error: Exception | None = None) -> Any:
            def fit(y: Any, matrix: Any, *_: Any, **__: Any) -> Any:
                if error is not None:
                    raise error
                return SimpleNamespace(betas=np.array([intercept, *np.zeros(matrix.shape[1]), parameter]), aic=1.0, schwarz=1.0)

            return fit

        chosen = {"kind": "lag", "lm_selection": "one_significant_plain_alternative"}
        nan = float("nan")
        refusals: tuple[tuple[tuple[Any, ...], Any, str, dict[str, Any]], ...] = (
            (((nan, 0.01), strong, none, none), estimator(), "lm_diagnostic_nonfinite", {}),
            ((strong, (29.0, 1.5), none, none), estimator(), "lm_diagnostic_nonfinite", {}),
            ((strong, strong, (8.0, nan), none), estimator(), "lm_diagnostic_nonfinite", {}),
            ((none, none, none, none), estimator(), "no_significant_lm", {}),
            ((strong, none, none, (nan, nan)), estimator(intercept=nan), "spatial_estimates_invalid", chosen),
            ((strong, none, none, none), estimator(parameter=1.25), "spatial_dependence_out_of_range", {**chosen, "spatial_parameter": 1.25}),
            ((strong, none, none, none), estimator(error=np.linalg.LinAlgError("Singular matrix")), "spatial_fit_failed", chosen),
        )
        for tests, fit, code, expected in refusals:
            with libraries() as replacements:
                replacements["spreg"].OLS, replacements["spreg"].ML_Lag = lm_tests(*tests), fit
                result = suite.fit_slot(req, "m5_spatial")
            require(result.status == "not_estimable" and result.details.get("reason_code") == code, f"{code}: {result.status} {result.reason} {result.details}")
            finite = [[value if math.isfinite(value) else None for value in pair] for pair in tests]
            kept = dict(zip(("lm_lag", "lm_error", "rlm_lag", "rlm_error"), finite, strict=True))
            require(result.details.get("lm_diagnostics") == kept, f"{code} lost a finite LM value: {result.details}")
            found = {key: result.details[key] for key in ("kind", "lm_selection", "spatial_parameter") if key in result.details}
            require(found == expected, f"{code} lost the choice of the model: {found}")
            slots = {name: SlotResult(name, "not_run", "not part of this test") for name in SLOTS} | {"m5_spatial": result}
            suite.ModelSuite(req, slots, None, None, {}, {}).to_result()

    def a_refused_spatial_prediction_keeps_the_choice() -> None:
        """A prediction that fails after a completed spatial fit keeps the LM tests, the model and its rule, in the holdout and the validation fit."""
        tests = ((30.0, 0.001), (1.0, 0.4), (float("nan"), 0.01), (1.0, 0.4))
        kept = {"lm_lag": [30.0, 0.001], "lm_error": [1.0, 0.4], "rlm_lag": [None, 0.01], "rlm_error": [1.0, 0.4]}
        small = replace(req, config={**req.config, "minimum_rows": {"training": 90, "holdout": 40}})
        for error in (np.linalg.LinAlgError("Singular matrix"), FloatingPointError("overflow")):
            for label, call in (
                ("holdout", lambda: suite.fit_slot(req, "m5_spatial")),
                ("validation", lambda: suite.fit_validation(small, "m5_spatial", 2021, (2022,))),
            ):
                with libraries() as replacements:
                    replacements["spreg"].OLS = lm_tests(*tests)
                    replacements["spreg.sputils"].inverse_prod = MagicMock(side_effect=error)
                    result = call()
                found = (result.status, result.reason, result.details.get("reason_code"), result.predictions)
                require(found == ("not_estimable", str(error), "prediction_failed", ()), f"{label}: {found}")
                chosen = {key: result.details.get(key) for key in ("kind", "lm_selection", "lm_diagnostics")}
                expected = {"kind": "lag", "lm_selection": "one_significant_plain_alternative", "lm_diagnostics": kept}
                require(chosen == expected, f"{label}: the refused prediction lost the completed fit: {chosen}")
                require("tuning" in result.details and "selected_parameters" in result.details, f"{label}: the tuning record is lost: {result.details}")
                slots = {name: SlotResult(name, "not_run", "not part of this test") for name in SLOTS} | {"m5_spatial": result}
                suite.ModelSuite(req, slots, None, None, {}, {}).to_result()

    def feature_list_reaches_the_real_readers() -> None:
        """The real writer's list, with and without the keys of the kept list, through the three real readers: serving and promotion read the whole reviewed
        list, drift reads the kept columns when it has them and every column when it has not. A reader that took a key it must not read, or required a key
        that an older list lacks, fails here. Two older shapes are sent: the legacy list (``slot``, ``references``, ``columns``, which every writer from the
        first fit bundle to ``de30648~1`` wrote, so version 4 holds it) and the two keys the readers read, with no ``slot``."""
        from scripts.training import bundle
        from scripts.training.job_failure import JobFailure

        for model in ("m1", "m2", "m4"):
            changed, _, _ = kept_scenario(model)
            document = bundle.feature_list_document(fitted_model_suite(model, changed))
            legacy = {key: document[key] for key in ("slot", "references", "columns")}
            read_keys = {key: document[key] for key in ("references", "columns")}
            require(document["slot"] in REGISTRABLE and document["references"], f"{model}: the writer's list is not a registry list: {document}")
            require(
                0 < len(document["kept_columns"]) < len(document["columns"]) and set(document["kept_columns"]) <= set(document["columns"]),
                f"{model}: the fixture must keep fewer columns than it lists so that a reader of the wrong key shows: {document}",
            )
            dropped = sorted(set(document["columns"]) - set(document["kept_columns"]))[0]
            with tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                for label, shape in (("legacy three-key", legacy), ("reader two-key", read_keys), ("six-key", document)):
                    served, frames = serve_with_the_real_loader(shape, folder)
                    require(served.references == tuple(document["references"]), f"{model} {label}: serving references {served.references}")
                    row = {reference: float(index) for index, reference in enumerate(document["references"])}
                    require(served.predict(row) == 0.5 and frames == [document["columns"]], f"{model} {label}: serving scored the columns {frames}")
                    scored = must_be_read(f"{model} {label}: promotion", partial(score_with_the_real_promotion_reader, shape, document["columns"], folder))
                    require(scored == {"000001:2022": 1.0, "000002:2022": 2.0}, f"{model} {label}: promotion scored {scored}")
                    try:
                        score_with_the_real_promotion_reader(shape, [name for name in document["columns"] if name != dropped], folder)
                    except JobFailure as error:
                        require(error.name == "champion_features" and dropped in str(error), f"{model} {label}: promotion named {error}")
                    else:
                        raise AssertionError(f"{model} {label}: promotion accepted an extract that lacks the listed column {dropped}")
                    result, features = must_be_read(f"{model} {label}: drift", partial(monitor_with_the_real_baseline_reader, shape, folder))
                    expected = document["kept_columns"] if shape is document else document["columns"]
                    require(features == expected and result.features == expected, f"{model} {label}: drift monitors {features}, expected {expected}")

    def feature_list_keys_absent_empty_or_of_a_wrong_type() -> None:
        """Each key a real reader reads (serving: references, columns; promotion: columns; drift: columns, kept_columns), taken from the real writer's list
        and made absent, empty, null, a number, a text, a dict, or a list with a non-text or an empty name. Drift's kept list also gets a repeat and an unknown
        column, and drift's columns are also damaged with no kept list, where the kept list cannot mask the damage. Each reader's outcome is the one in
        ``KEY_OUTCOMES``; the rows in ``KEY_LIMITS`` are serving's accepted-but-wrong behavior, listed so that they cannot change unseen. An absent key never
        serves: serving and promotion refuse it, and drift refuses an absent ``columns`` and one kept list without the other. An older list without
        both kept lists is monitored on every column."""
        from scripts.training import bundle

        changed, _, _ = kept_scenario("m1")
        document = bundle.feature_list_document(fitted_model_suite("m1", changed))
        require(0 < len(document["kept_columns"]) < len(document["columns"]) and len(document["columns"]) > 3, f"the fixture list is too short: {document}")
        shared = ("absent", "empty", "text", "null", "number", "dict", "not_text", "empty_name")
        found: dict[str, str] = {}
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)

            def fresh(label: str) -> Path:
                path = folder / label.replace(" ", "_")
                path.mkdir()
                return path

            for kind in shared:
                for key in ("references", "columns"):
                    label = f"serving {key} {kind}"
                    found[label] = serving_outcome(damaged_list(document, key, kind), fresh(label), document["references"])
                label = f"promotion columns {kind}"
                found[label] = promotion_outcome(damaged_list(document, "columns", kind), document["columns"], fresh(label))
            for kind, value in (("list", ["columns"]), ("null", None), ("text", "columns")):
                label = f"promotion document {kind}"
                found[label] = promotion_outcome(value, document["columns"], fresh(label))
            label = "promotion columns repeat"
            found[label] = promotion_outcome(damaged_list(document, "columns", "repeat"), document["columns"], fresh(label))
            for kind in (
                "truncated_json",
                "invalid_encoding",
                "empty_file",
                "missing_file",
                "unreadable_file",
                "download_missing",
                "download_oserror",
                "download_error",
            ):
                label = f"promotion artifact {kind}"
                found[label] = promotion_outcome(document, document["columns"], fresh(label), **unreadable_champion_list(kind, folder))
            for key, kinds in (("columns", shared), ("kept_columns", (*shared, "repeat", "unknown"))):
                for kind in kinds:
                    label = f"drift {key} {kind}"
                    found[label] = drift_outcome(damaged_list(document, key, kind), fresh(label))
            legacy = {key: value for key, value in document.items() if not key.startswith("kept_")}
            found["drift both kept lists absent"] = drift_outcome(legacy, fresh("drift both kept lists absent"))
            for kind in shared:
                label = f"drift columns {kind} without a kept list"
                found[label] = drift_outcome(damaged_list(legacy, "columns", kind), fresh(label))
        different = [
            f"{label}: {found.get(label)!r}, expected {KEY_OUTCOMES.get(label)!r}"
            for label in sorted({*found, *KEY_OUTCOMES})
            if found.get(label) != KEY_OUTCOMES.get(label)
        ]
        require(not different, "a reader treats a damaged key differently: " + "; ".join(different))
        require(set(KEY_OUTCOMES) >= KEY_LIMITS, "a limit row names no outcome")
        require(not [label for label in KEY_LIMITS if KEY_OUTCOMES[label].startswith("refused")], "a refusal is listed as a limit")

    def non_registrable_lists_are_refused_by_the_readers_that_need_features() -> None:
        """m3, m5 and m6 are fitted but never registered: their list has an empty registry part and a kept list (the ownership column is left out of m6's).
        An unfitted run's list is empty. No version can carry them to a reader; if one did, drift has nothing to monitor and a set-tagged load refuses."""
        from monitoring.drift_check import CheckError
        from scripts.training import bundle

        documents = {"unfitted": EMPTY_LIST}
        for model in ("m3", "m5", "m6"):
            changed, _, _ = kept_scenario(model)
            documents[model] = bundle.feature_list_document(fitted_model_suite(model, changed))
            require(
                documents[model]["slot"] is None and documents[model]["references"] == [] and documents[model]["kept_columns"],
                f"{model}: expected an empty registry part and a kept list: {documents[model]}",
            )
        with tempfile.TemporaryDirectory() as scratch:
            for name, document in documents.items():
                try:
                    monitor_with_the_real_baseline_reader(document, Path(scratch))
                except CheckError as error:
                    require(error.name == "no_features" and error.code == 4, f"{name}: drift refused with {error}")
                else:
                    raise AssertionError(f"{name}: drift monitored a list that has no registry columns")
                try:
                    serve_with_the_real_loader(document, Path(scratch), {"feature_set": "m2", "feature_set_schema_sha256": "digest"})
                except ValueError as error:
                    require("no references" in str(error), f"{name}: serving refused with {error}")
                else:
                    raise AssertionError(f"{name}: serving loaded a set model that lists no reference")

    return [
        ("model_action_budgets", model_action_budgets),
        ("mediation_attempted_drop_counts", mediation_attempted_drop_counts),
        ("nullable_ownership_stub", nullable_ownership_stub),
        ("mediation_rare_covariate_levels", mediation_rare_covariate_levels),
        ("mediation_missing_process_level", mediation_missing_process_level),
        ("mediation_half_missing_exposures", mediation_half_missing_exposures),
        ("mediation_records_dropped_exposures_when_the_covariate_fails", mediation_records_dropped_exposures_when_the_covariate_fails),
        ("mediation_names_the_covariate_when_no_exposure_survives", mediation_names_the_covariate_when_no_exposure_survives),
        ("mediation_frozen_indicator_aliases", mediation_frozen_indicator_aliases),
        ("approved_nested_policy", approved_nested_policy),
        ("ownership_fixed_part_policy", ownership_fixed_part_policy),
        ("mixed_finds_an_effect_of_the_ownership_class", mixed_finds_an_effect_of_the_ownership_class),
        ("mixed_leaves_every_form_of_the_ownership_class_out", mixed_leaves_every_form_of_the_ownership_class_out),
        ("missing_ownership_policy", missing_ownership_policy),
        ("robust_spatial_choice_policy", robust_spatial_choice_policy),
        ("robust_lm_tests_count_only_between_two_significant_plain_ones", robust_lm_tests_count_only_between_two_significant_plain_ones),
        ("spatial_refusals_keep_the_finite_diagnostics", spatial_refusals_keep_the_finite_diagnostics),
        ("a_refused_spatial_prediction_keeps_the_choice", a_refused_spatial_prediction_keeps_the_choice),
        ("fold_local_missingness", preprocessing),
        ("unseen_category", unknown_category),
        ("extract_input_contract", input_contract),
        ("seeded_hospital_and_time_folds", folds),
        ("elastic_net_tunes_on_forward_in_time_folds", elastic_net_tunes_on_forward_in_time_folds),
        ("elastic_net_without_a_validation_year_is_not_estimable", elastic_net_without_a_validation_year_is_not_estimable),
        ("elastic_net_clips_at_fold_fitted_percentiles", elastic_net_clips_at_fold_fitted_percentiles),
        ("elastic_net_final_fit_clips_holdout_rows", elastic_net_final_fit_clips_holdout_rows),
        ("elastic_net_winsorizing_leaves_flags_and_categories", elastic_net_winsorizing_leaves_flags_and_categories),
        ("other_models_are_not_winsorized", other_models_are_not_winsorized),
        ("rq1_comparison_fits_process_measures_and_cmi_only", rq1_comparison_fits_process_measures_and_cmi_only),
        ("rq1_comparison_columns_in_the_real_lists", rq1_comparison_columns_in_the_real_lists),
        ("real_requests_leave_the_non_predictors_out", real_requests_leave_the_non_predictors_out),
        ("no_fit_uses_a_non_predictor", no_fit_uses_a_non_predictor),
        ("rq1_result_always_states_the_cmi_clipping", rq1_result_always_states_the_cmi_clipping),
        ("rq1_baseline_clips_cmi_at_the_same_bounds", rq1_baseline_clips_cmi_at_the_same_bounds),
        ("other_intercept_cmi_models_keep_raw_cmi", other_intercept_cmi_models_keep_raw_cmi),
        ("elastic_net_fits_each_fold_on_its_fitting_labels", elastic_net_fits_each_fold_on_its_fitting_labels),
        ("elastic_net_selects_the_lowest_validation_error", elastic_net_selects_the_lowest_validation_error),
        ("rq1_comparison_keeps_the_restricted_fits_status", rq1_comparison_keeps_the_restricted_fits_status),
        ("elastic_every_option_failing_keeps_the_option_reasons", elastic_every_option_failing_keeps_the_option_reasons),
        ("rq1_comparison_runs_after_a_failed_full_fit", rq1_comparison_runs_after_a_failed_full_fit),
        ("six_slot_caller_and_repeatability", complete_suite),
        ("rank_deficient_ols", collinear_ols),
        ("dependent_columns_dropped_and_recorded", dependent_columns_dropped_and_recorded),
        ("dependent_step_uses_fitting_rows_only", dependent_step_uses_fitting_rows_only),
        ("wide_design_is_refused_not_raised", wide_design_is_refused_not_raised),
        ("unpenalized_cmi", forced_elastic),
        ("singleton_ownership", ownership_singleton),
        ("rmse_selection_and_registration", tied_selection),
        ("operation_deadline", expired),
        ("nested_gain", nested_gain),
        ("invalid_nesting", nested_invalid),
        ("nested_no_gain", nested_no_gain),
        ("rq4_regularized_sides_share_rows_folds_and_grid", rq4_regularized_sides_share_rows_folds_and_grid),
        ("rq4_regularized_comparison_refuses_mismatches", rq4_regularized_comparison_refuses_mismatches),
        ("spatial_order_and_islands", spatial_order_and_islands),
        ("seeded_moran_pattern", moran_signal),
        ("exact_f_tail", exact_f_tail),
        ("mundlak_rejects_correlated_effect", mundlak_rejects_correlated_effect),
        ("mundlak_keeps_null_without_correlation", mundlak_keeps_null_without_correlation),
        ("mundlak_clustered_errors_differ_from_unadjusted", mundlak_clustered_errors_differ_from_unadjusted),
        ("main_tests_keep_their_size_under_a_hospital_effect", main_tests_keep_their_size_under_a_hospital_effect),
        ("clustered_tests_keep_their_size_at_the_limit_of_tested_columns", clustered_tests_keep_their_size_at_the_limit_of_tested_columns),
        ("one_draw_equals_the_wald_of_its_sample", one_draw_equals_the_wald_of_its_sample),
        ("bootstrap_p_value_counts_every_draw", bootstrap_p_value_counts_every_draw),
        ("draws_equal_to_the_statistic_count_as_reached", draws_equal_to_the_statistic_count_as_reached),
        ("a_draw_that_is_truly_below_the_statistic_does_not_count", a_draw_that_is_truly_below_the_statistic_does_not_count),
        ("nearly_equal_tested_columns_give_the_test_of_their_space", nearly_equal_tested_columns_give_the_test_of_their_space),
        ("a_statistic_without_an_exact_digit_is_refused", a_statistic_without_an_exact_digit_is_refused),
        ("copies_of_the_sample_are_reached_up_to_the_singular_limit", copies_of_the_sample_are_reached_up_to_the_singular_limit),
        ("a_constant_in_the_outcome_keeps_the_p_value", a_constant_in_the_outcome_keeps_the_p_value),
        ("one_limit_decides_a_draw_in_doubles_and_in_high_precision", one_limit_decides_a_draw_in_doubles_and_in_high_precision),
        ("a_true_difference_inside_the_bound_decides_a_draw", a_true_difference_inside_the_bound_decides_a_draw),
        ("only_a_draw_inside_the_bounds_is_computed_again", only_a_draw_inside_the_bounds_is_computed_again),
        ("the_high_precision_comparison_agrees_with_the_hand_calculation", the_high_precision_comparison_agrees_with_the_hand_calculation),
        ("a_panel_of_full_size_needs_no_high_precision", a_panel_of_full_size_needs_no_high_precision),
        ("the_high_precision_part_ends_with_its_allowance", the_high_precision_part_ends_with_its_allowance),
        ("draws_share_the_rule_of_the_statistic_for_a_singular_covariance", draws_share_the_rule_of_the_statistic_for_a_singular_covariance),
        ("bootstrap_checks_its_allowance_after_every_block", bootstrap_checks_its_allowance_after_every_block),
        ("main_tests_find_a_true_effect", main_tests_find_a_true_effect),
        ("clustered_test_agrees_with_the_classic_one_for_one_row_per_hospital", clustered_test_agrees_with_the_classic_one_for_one_row_per_hospital),
        ("clustered_h1_record_can_be_computed_again_from_its_fields", clustered_h1_record_can_be_computed_again_from_its_fields),
        ("clustered_tests_give_no_p_value_above_the_limit", clustered_tests_give_no_p_value_above_the_limit),
        ("h4_is_decided_by_the_held_out_difference", h4_is_decided_by_the_held_out_difference),
        ("clustered_test_without_a_value_keeps_the_classic_one", clustered_test_without_a_value_keeps_the_classic_one),
        ("clustered_tests_refuse_as_many_tested_coefficients_as_hospitals", clustered_tests_refuse_as_many_tested_coefficients_as_hospitals),
        ("clustered_tests_are_exact_beside_nearly_dependent_columns", clustered_tests_are_exact_beside_nearly_dependent_columns),
        ("clustered_tests_that_fail_keep_every_other_result", clustered_tests_that_fail_keep_every_other_result),
        ("bootstrap_leaves_time_for_the_results_around_it", bootstrap_leaves_time_for_the_results_around_it),
        ("mundlak_numerator_follows_the_tested_slopes", mundlak_numerator_follows_the_tested_slopes),
        ("mundlak_refuses_few_clusters", mundlak_refuses_few_clusters),
        ("mundlak_refuses_unidentified_design", mundlak_refuses_unidentified_design),
        ("mundlak_gives_every_refusal_a_fixed_reason_code", mundlak_gives_every_refusal_a_fixed_reason_code),
        ("time_folds_keep_three_fitting_years", time_folds_keep_three_fitting_years),
        ("panel_refuses_fewer_than_three_fitting_years", panel_refuses_fewer_than_three_fitting_years),
        ("panel_record_carries_mundlak", panel_record_carries_mundlak),
        ("one_model_run_of_m6_carries_mundlak", one_model_run_of_m6_carries_mundlak),
        ("panel_fits_complete_cases", panel_fits_complete_cases),
        ("panel_fits_with_an_entirely_missing_predictor", panel_fits_with_an_entirely_missing_predictor),
        ("panel_drops_a_mostly_missing_predictor", panel_drops_a_mostly_missing_predictor),
        ("panel_learns_its_own_missing_threshold", panel_learns_its_own_missing_threshold),
        ("panel_threshold_keeps_exactly_five_percent", panel_threshold_keeps_exactly_five_percent),
        ("panel_holds_forced_cmi_to_the_shared_threshold", panel_holds_forced_cmi_to_the_shared_threshold),
        ("panel_refuses_a_forced_covariate_above_the_shared_threshold", panel_refuses_a_forced_covariate_above_the_shared_threshold),
        ("other_models_keep_the_half_missing_threshold", other_models_keep_the_half_missing_threshold),
        ("panel_final_fit_selects_before_complete_cases", panel_final_fit_selects_before_complete_cases),
        ("panel_fold_selection_ignores_validation_rows", panel_fold_selection_ignores_validation_rows),
        ("panel_tuning_drops_a_fold_that_loses_a_fitting_year", panel_tuning_drops_a_fold_that_loses_a_fitting_year),
        ("panel_tuning_with_every_fold_short_takes_the_first_option", panel_tuning_with_every_fold_short_takes_the_first_option),
        ("panel_tuning_skips_a_fold_with_no_repeated_hospital", panel_tuning_skips_a_fold_with_no_repeated_hospital),
        ("panel_failure_keeps_the_tuning_audit", panel_failure_keeps_the_tuning_audit),
        ("panel_every_option_failing_keeps_the_option_reasons", panel_every_option_failing_keeps_the_option_reasons),
        (
            "panel_every_option_failing_after_a_dropped_fold_keeps_the_dropped_fold",
            panel_every_option_failing_after_a_dropped_fold_keeps_the_dropped_fold,
        ),
        ("panel_with_few_clusters_reports_the_tested_slopes", panel_with_few_clusters_reports_the_tested_slopes),
        ("panel_selection_is_in_the_run_result", panel_selection_is_in_the_run_result),
        ("panel_without_repeated_hospitals_stays_not_estimable", panel_without_repeated_hospitals_stays_not_estimable),
        ("unbalanced_panel_and_unseen_effect", panel_unbalanced_and_unseen),
        ("panel_scores_the_holdout_on_seen_hospitals_only", panel_scores_the_holdout_on_seen_hospitals_only),
        ("panel_refuses_to_predict_an_unseen_hospital", panel_refuses_to_predict_an_unseen_hospital),
        ("panel_hospital_seen_in_training_keeps_its_effect", panel_hospital_seen_in_training_keeps_its_effect),
        ("models_report_seen_only_metrics_on_the_panel_seen_rows", models_report_seen_only_metrics_on_the_panel_seen_rows),
        ("run_without_the_panel_list_claims_no_seen_only_score", run_without_the_panel_list_claims_no_seen_only_score),
        ("seen_only_slot_does_not_change_the_registry_comparison", seen_only_slot_does_not_change_the_registry_comparison),
        ("panel_refusals_carry_a_reason_code", panel_refusals_carry_a_reason_code),
        ("seen_only_comparison_scores_the_models_on_the_m6_rows", seen_only_comparison_scores_the_models_on_the_m6_rows),
        ("six_in_one_comparison_keeps_its_all_row_meaning", six_in_one_comparison_keeps_its_all_row_meaning),
        ("six_in_one_seen_only_scores_share_the_m6_rows", six_in_one_seen_only_scores_share_the_m6_rows),
        ("panel_with_no_seen_holdout_keeps_its_counts_and_training_rq6", panel_with_no_seen_holdout_keeps_its_counts_and_training_rq6),
        ("reason_codes_of_the_research_refusals", reason_codes_of_the_research_refusals),
        ("reason_codes_of_the_moran_and_spatial_refusals", reason_codes_of_the_moran_and_spatial_refusals),
        ("panel_tuning_scores_validation_rows_of_seen_hospitals_only", panel_tuning_scores_validation_rows_of_seen_hospitals_only),
        ("shap_additivity_refusal", shap_failure),
        ("separated_mediation", mediation_separation),
        ("hac_year_join_and_missingness", hac_join),
        ("shared_missing_indicators", shared_missing_indicators),
        ("tuning_prepares_each_fold_once", tuning_prepares_each_fold_once),
        ("nested_indicator_alias_ownership", nested_indicator_alias_ownership),
        ("excluded_controls_from_column_names", excluded_controls_from_column_names),
        ("panel_effect_normalization", panel_effect_normalization),
        ("aggregate_panel_counts", result_has_aggregate_panel_counts),
        ("nested_and_joint_values", nested_and_joint_values),
        ("mixed_values_and_ownership_hold", mixed_values_and_unresolved_ownership),
        ("mixed_boundary_fit", mixed_boundary_fit),
        ("mixed_boundary_refusals", mixed_boundary_refusals),
        ("mixed_boundary_warning_fit", mixed_boundary_warning_fit),
        ("mixed_boundary_warning_refusals", mixed_boundary_warning_refusals),
        ("mixed_profile_unequal_groups", mixed_profile_unequal_groups),
        ("mixed_profile_integer_zero_score", mixed_profile_integer_zero_score),
        ("mixed_profile_weak_peak", mixed_profile_weak_peak),
        ("mixed_profile_probes", mixed_profile_probes),
        ("mixed_profile_unresolved", mixed_profile_unresolved),
        ("mixed_flagged_fit_near_weak_peak", mixed_flagged_fit_near_weak_peak),
        ("mixed_flagged_fit_rescaled", mixed_flagged_fit_rescaled),
        ("mixed_flagged_fit_extra_warning", mixed_flagged_fit_extra_warning),
        ("mixed_flagged_fit_near_zero", mixed_flagged_fit_near_zero),
        ("mixed_flagged_fit_near_upper_grid", mixed_flagged_fit_near_upper_grid),
        ("mixed_profile_endpoint_slope", mixed_profile_endpoint_slope),
        ("mixed_optimizer_sequence", mixed_optimizer_sequence),
        ("mixed_optimizer_deadline", mixed_optimizer_deadline),
        ("mediation_known_values", mediation_known_values),
        ("mediation_joint_test_keeps_its_size", mediation_joint_test_keeps_its_size),
        ("mediation_joint_test_names_the_planted_path", mediation_joint_test_names_the_planted_path),
        ("mediation_joint_test_follows_its_definition", mediation_joint_test_follows_its_definition),
        ("mediation_joint_test_names_what_it_leaves_out", mediation_joint_test_names_what_it_leaves_out),
        ("mediation_joint_band_agrees_with_the_p_value", mediation_joint_band_agrees_with_the_p_value),
        ("mediation_h3_reads_psi_90_only", mediation_h3_reads_psi_90_only),
        ("moran_island_values_and_work", moran_island_values_and_work),
        ("optional_analysis_failures", optional_analysis_failures),
        ("configured_shap_sample", configured_shap_sample),
        ("native_shap_failure", native_shap_failure),
        ("mediation_prepares_source_once", mediation_prepares_source_once),
        ("mediation_frozen_category_contrasts", mediation_frozen_category_contrasts),
        ("bundle_feature_list_follows_the_fitted_design", bundle_feature_list_follows_the_fitted_design),
        ("bundle_feature_list_of_an_unfitted_run_is_empty", an_unfitted_run_writes_no_kept_list),
        ("feature_list_reaches_the_real_readers", feature_list_reaches_the_real_readers),
        ("feature_list_keys_absent_empty_or_of_a_wrong_type", feature_list_keys_absent_empty_or_of_a_wrong_type),
        ("non_registrable_lists_are_refused_by_the_readers_that_need_features", non_registrable_lists_are_refused_by_the_readers_that_need_features),
    ]


def source_paths(root: Path) -> list[Path]:
    """Name only model implementation and caller-check sources for bounded evidence hashing."""
    return sorted(
        [
            *root.joinpath("scripts/training/models").glob("*.py"),
            root / "orchestration/training_contract.py",
            root / "config/training/models.json",
            root / "data_contracts/training/models.schema.json",
            *[
                root / f"scripts/training/{name}.py"
                for name in ("research_tests", "mediation", "hac_validation", "model_cases", "model_test_support", "run_model_checks")
            ],
        ]
    )
