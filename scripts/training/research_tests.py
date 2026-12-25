"""Joint, nested and panel research statistics on explicitly matched samples."""

from __future__ import annotations

import importlib
import math
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np

from scripts.training.guards import CMI_COLUMNS
from scripts.training.models.common import Array, Dataset, Deadline, DeadlineExceeded, ModelError, ModelRequest, metrics, seed_for, with_intercept
from scripts.training.models.linear import OLSRegressor
from scripts.training.models.preprocessing import FoldPreprocessor
from scripts.training.models.refusal import Refusal


def hospital_resamples(entities: Sequence[str], draws: int, seed: int) -> Any:
    """Yield paired row positions from fixed-count seeded hospital bootstrap draws."""
    if draws < 1 or not entities:
        raise ModelError("hospital bootstrap requires rows and positive draws")
    positions: dict[str, list[int]] = {}
    for index, entity in enumerate(entities):
        positions.setdefault(entity, []).append(index)
    groups = {entity: np.asarray(values, dtype=np.intp) for entity, values in sorted(positions.items())}
    names = sorted(groups)
    rng = np.random.default_rng(seed)
    for _ in range(draws):
        yield np.concatenate([groups[names[int(index)]] for index in rng.integers(0, len(names), size=len(names))])


def improvement_interval(
    observed: Array, reduced: Array, full: Array, entities: Sequence[str], draws: int, seed: int, confidence: float, deadline: Deadline
) -> dict[str, Any]:
    """Compare paired holdout RMSEs with a hospital-level percentile bootstrap interval."""
    if not 0 < confidence < 1 or len(entities) != len(observed):
        raise ModelError("paired bootstrap rows or confidence level differ")
    metrics(observed, reduced)
    metrics(observed, full)
    values = []
    for positions in hospital_resamples(entities, draws, seed):
        deadline.check()
        reduced_error = observed[positions] - reduced[positions]
        full_error = observed[positions] - full[positions]
        values.append(float(np.sqrt(np.mean(reduced_error**2)) - np.sqrt(np.mean(full_error**2))))
    tail = (1 - confidence) / 2
    interval = np.quantile(values, [tail, 1 - tail], method="linear").tolist()
    return {
        "interval": interval,
        "bootstrap": {
            "unit": "hospital",
            "paired": True,
            "draws": draws,
            "seed": seed,
            "generator": "numpy.random.default_rng",
            "interval_method": "percentile",
            "confidence_level": confidence,
        },
    }


def joint_significance(pipeline: Any, process_references: Sequence[str], training: Dataset) -> dict[str, Any]:
    """Test all retained process and structure columns jointly in the fitted baseline OLS.

    ``training`` holds the rows the pipeline was fitted on. The classic F test treats them as independent. The main test is the hospital-clustered one
    (``clustered_test``), which stands beside it.
    """
    prepare, model = pipeline.named_steps["prepare"], pipeline.named_steps["model"]
    indices = [index + 1 for index, references in enumerate(model.column_references_) if set(references).intersection(process_references)]
    if not indices:
        return {"status": "not_estimable", "reason": "no retained process or structure coefficients", "reason_code": "no_process_coefficients"}
    restrictions = np.zeros((len(indices), len(prepare.output_names_) + 1))
    restrictions[np.arange(len(indices)), indices] = 1.0
    covariance = restrictions @ model.covariance_ @ restrictions.T
    if np.linalg.matrix_rank(covariance) != len(indices):
        raise Refusal("joint F test covariance is singular", "singular_joint_covariance")
    delta = restrictions @ model.coefficients_
    statistic = float(delta @ np.linalg.solve(covariance, delta) / len(indices))
    p_value = float(importlib.import_module("scipy.stats").f.sf(statistic, len(indices), model.residual_df_))
    if not math.isfinite(statistic) or not math.isfinite(p_value):
        raise Refusal("joint F test is not finite", "nonfinite_joint_statistic")
    return {
        "status": "fitted",
        "f_statistic": statistic,
        "p_value": p_value,
        "numerator_degrees_of_freedom": len(indices),
        "denominator_degrees_of_freedom": model.residual_df_,
        **clustered_test(training.y, with_intercept(prepare.transform(training.rows).matrix), indices, [row["ccn"] for row in training.rows]),
    }


def intercept_cmi_fit(request: ModelRequest, winsorize: bool = False) -> tuple[Array, FoldPreprocessor]:
    """Fit the intercept-plus-CMI model on the training years and predict the newest-year holdout rows, in their extract order.

    With ``winsorize`` the CMI is clipped at the 1st and 99th percentiles of the training rows, as the Elastic Net does, and the same bounds clip the holdout
    rows. Returns the predictions and the fitted preprocessor, which holds the bounds when CMI was clipped.
    """
    training, holdout = request.data.split()
    features = tuple(feature for feature in request.data.features if feature.reference == request.cmi_reference)
    if len(features) != 1:
        raise ModelError("intercept comparison requires one registered CMI reference")
    transform = FoldPreprocessor(features, forced=(request.cmi_reference,), winsorize=winsorize)
    design = transform.fit_transform(training.rows)
    baseline = OLSRegressor().fit(design, training.y)
    request.deadline.check()
    return np.asarray(baseline.predict(transform.transform(holdout.rows)), dtype=np.float64).reshape(-1), transform


def intercept_cmi_predictions(request: ModelRequest) -> Array:
    """The intercept-plus-CMI predictions on the raw CMI, as the promotion check scores them."""
    return intercept_cmi_fit(request)[0]


def intercept_cmi_comparison(
    request: ModelRequest,
    elastic_predictions: tuple[float, ...],
    references: Sequence[str],
    parameters: Mapping[str, Any],
    elastic_bounds: Mapping[str, tuple[float, float]],
) -> dict[str, Any]:
    """Score an Elastic Net over the process measures and CMI alone against an intercept-plus-CMI model on the same holdout rows.

    ``elastic_predictions`` come from the fit on the declared ``references`` with the tuned ``parameters``. The record lists the declared inputs, and the fit's
    missing-value selection can still drop some. Both sides clip CMI at the same bounds, learned on the training rows: ``elastic_bounds`` are the cut points
    of the Elastic Net's final fit, and the baseline learns its own from the same rows with the same code. The comparison refuses if the two differ. The record
    states the bounds, or that there are none when CMI has two or fewer distinct observed values.
    """
    holdout = request.data.split()[1]
    baseline, transform = intercept_cmi_fit(request, winsorize=True)
    bounds = transform.bounds_.get(request.cmi_reference)
    if bounds != elastic_bounds.get(request.cmi_reference):
        raise ModelError("the two sides of the RQ1 comparison clip CMI at different bounds")
    baseline_metric = metrics(holdout.y, baseline)["rmse"]
    expanded_metric = metrics(holdout.y, np.asarray(elastic_predictions))["rmse"]
    return {
        "status": "fitted",
        "intercept_cmi_rmse": baseline_metric,
        "elastic_net_rmse": expanded_metric,
        "rmse_improvement": float(baseline_metric) - float(expanded_metric),
        "holdout_rows": len(holdout.rows),
        "elastic_net_references": list(references),
        "elastic_net_alpha": float(parameters["alpha"]),
        "elastic_net_l1_ratio": float(parameters["l1_ratio"]),
        "cmi_clipping": {
            "both_sides": True,
            "learned_on": "training_rows",
            "lower": None if bounds is None else bounds[0],
            "upper": None if bounds is None else bounds[1],
        },
    }


def nested_comparison(request: ModelRequest) -> dict[str, Any]:
    """Fit nested OLS designs from one fold-fitted matrix and compare matched holdout predictions."""
    request.deadline.check()
    reduced = request.feature_lists["rq4_reduced"]
    full = request.feature_lists["m2_elastic_net"]
    if not set(reduced).issubset(full):
        raise ModelError("reduced predictor list is not nested in the full predictor list")
    if request.cmi_reference not in full:
        raise ModelError("nested full list omits CMI")
    if any(
        feature.reference == request.cmi_reference
        or feature.family not in ("care_compare", "hospital_window")
        or feature.family == "hospital_window"
        and feature.name in CMI_COLUMNS
        for feature in request.features_for("rq4_reduced")
    ):
        raise ModelError("nested reduced list must be CMS-only without CMI or other full-model additions")
    training, holdout = request.data.split()
    transform = FoldPreprocessor(request.features_for("m2_elastic_net"), forced=(request.cmi_reference,), drop_dependent=True, protected=tuple(reduced))
    full_design = transform.fit_transform(training.rows)
    full_holdout = transform.transform(holdout.rows)
    selected = list(full_design.columns_for(reduced))
    reduced_design = type(full_design)(
        full_design.matrix[:, selected],
        tuple(full_design.names[index] for index in selected),
        tuple(full_design.references[index] for index in selected),
        full_design.rows,
    )
    reduced_holdout = type(full_holdout)(full_holdout.matrix[:, selected], reduced_design.names, reduced_design.references, full_holdout.rows)
    left, right = OLSRegressor().fit(reduced_design, training.y), OLSRegressor().fit(full_design, training.y)
    request.deadline.check()
    difference = len(full_design.names) - len(reduced_design.names)
    if difference <= 0 or right.ssr_ <= 0:
        raise Refusal("nested models have no extra estimable coefficients or positive residual variance", "no_extra_coefficients_or_zero_variance")
    f_statistic = max(0.0, float((left.ssr_ - right.ssr_) / difference / (right.ssr_ / right.residual_df_)))
    lr_statistic = max(0.0, 2 * float(right.log_likelihood_ - left.log_likelihood_))
    distribution = importlib.import_module("scipy.stats")
    left_prediction, right_prediction = np.asarray(left.predict(reduced_holdout)), np.asarray(right.predict(full_holdout))
    left_metrics, right_metrics = metrics(holdout.y, left_prediction), metrics(holdout.y, right_prediction)
    settings = request.config["bootstrap"]["nested_comparison"]
    extra = [index + 1 for index in range(len(full_design.names)) if index not in selected]
    clustered = clustered_test(training.y, with_intercept(full_design.matrix), extra, [row["ccn"] for row in training.rows])
    interval = improvement_interval(
        holdout.y,
        left_prediction,
        right_prediction,
        tuple(row["ccn"] for row in holdout.rows),
        settings["draws"],
        seed_for(request.config["master_seed"], request.data.hai_type, "nested_bootstrap"),
        settings["confidence_level"],
        request.deadline.within(request.config["budgets"]["bootstrap_seconds"]),
    )
    return {
        "status": "fitted",
        "f_statistic": f_statistic,
        "f_p_value": float(distribution.f.sf(f_statistic, difference, right.residual_df_)),
        "likelihood_ratio": lr_statistic,
        "likelihood_ratio_p_value": float(distribution.chi2.sf(lr_statistic, difference)),
        "extra_degrees_of_freedom": difference,
        **clustered,
        "training_rows": len(training.rows),
        "holdout_rows": len(holdout.rows),
        "reduced_references": list(reduced),
        "full_references": list(full),
        "reduced_references_fitted": sorted(set(reduced_design.references)),
        "dependent_columns": list(transform.dependent_records_),
        "dependent_column_count": len(transform.dependent_records_),
        "cmi_in_reduced": False,
        "reduced_rmse": left_metrics["rmse"],
        "full_rmse": right_metrics["rmse"],
        "rmse_improvement": float(left_metrics["rmse"]) - float(right_metrics["rmse"]),
        **interval,
    }


def rq4_side(request: ModelRequest, side: str) -> dict[str, Any]:
    """Fit one side of the nested RQ4 comparison as an OLS on the training years and keep what the research job needs to compare it with the other side.

    The reduced side takes the CMS-only list. The full side takes the Elastic Net list with CMI forced in and the reduced columns protected from the
    dependent-column drop. Both fit the same training rows, so the two sides run in different model runs and still compare. The full side also holds the
    hospital-clustered test of its extra columns (``clustered_test``), because the clustered covariance needs the rows of the full fit.
    """
    request.deadline.check()
    reduced = request.feature_lists["rq4_reduced"]
    if side == "reduced":
        transform = FoldPreprocessor(request.features_for("rq4_reduced"), drop_dependent=True)
    elif side == "full":
        full = request.feature_lists["m2_elastic_net"]
        if not set(reduced).issubset(full) or request.cmi_reference not in full:
            raise ModelError("the full list must contain the reduced list and CMI")
        transform = FoldPreprocessor(request.features_for("m2_elastic_net"), forced=(request.cmi_reference,), drop_dependent=True, protected=tuple(reduced))
    else:
        raise ModelError("unknown RQ4 side")
    training, holdout = request.data.split()
    design = transform.fit_transform(training.rows)
    fitted = OLSRegressor().fit(design, training.y)
    request.deadline.check()
    prediction = np.asarray(fitted.predict(transform.transform(holdout.rows)), dtype=np.float64)
    clustered: dict[str, Any] = {}
    if side == "full":
        own = set(design.columns_for(reduced))
        extra = [index + 1 for index in range(len(design.names)) if index not in own]
        clustered = clustered_test(training.y, with_intercept(design.matrix), extra, [row["ccn"] for row in training.rows])
    return {
        "status": "fitted",
        "side": side,
        "training_rows": len(training.rows),
        "holdout_rows": len(holdout.rows),
        "columns": len(design.names),
        "ssr": fitted.ssr_,
        "residual_degrees_of_freedom": fitted.residual_df_,
        "log_likelihood": fitted.log_likelihood_,
        "references_fitted": sorted(set(design.references)),
        "dependent_column_count": len(transform.dependent_records_),
        **clustered,
        "holdout": [
            {"spine_key": key, "ccn": row["ccn"], "observed": float(observed), "predicted": float(value)}
            for key, row, observed, value in zip(holdout.keys, holdout.rows, holdout.y, prediction, strict=True)
        ],
    }


def rq4_compare(reduced: Mapping[str, Any], full: Mapping[str, Any], settings: Mapping[str, Any], seed: int, deadline: Deadline) -> dict[str, Any]:
    """Compare the reduced and the full RQ4 fit of two model runs: in-sample F and likelihood-ratio tests and the holdout RMSE difference with its interval.

    The main in-sample test is the hospital-clustered one that the full side holds. The classic F and likelihood-ratio tests treat the rows as independent.
    Both sides must hold the same training rows and the same holdout windows, and the reduced columns must be among the full columns.
    """
    deadline.check()
    if reduced.get("status") != "fitted" or full.get("status") != "fitted":
        return {"status": "not_estimable", "reason": f"reduced side {reduced.get('status')}, full side {full.get('status')}", "reason_code": "side_not_fitted"}
    keys = [row["spine_key"] for row in reduced["holdout"]]
    if reduced["training_rows"] != full["training_rows"] or keys != [row["spine_key"] for row in full["holdout"]]:
        raise ModelError("the two sides of RQ4 hold other training rows or other holdout windows")
    if not set(reduced["references_fitted"]).issubset(full["references_fitted"]):
        return {"status": "not_estimable", "reason": "the reduced columns are not among the full columns", "reason_code": "reduced_not_in_full"}
    difference = full["columns"] - reduced["columns"]
    if difference <= 0 or full["ssr"] <= 0:
        return {
            "status": "not_estimable",
            "reason": "nested models have no extra estimable coefficients or positive residual variance",
            "reason_code": "no_extra_coefficients_or_zero_variance",
        }
    f_statistic = max(0.0, float((reduced["ssr"] - full["ssr"]) / difference / (full["ssr"] / full["residual_degrees_of_freedom"])))
    lr_statistic = max(0.0, 2 * float(full["log_likelihood"] - reduced["log_likelihood"]))
    distribution = importlib.import_module("scipy.stats")
    observed = np.asarray([row["observed"] for row in reduced["holdout"]], dtype=np.float64)
    left, right = (np.asarray([row["predicted"] for row in side["holdout"]], dtype=np.float64) for side in (reduced, full))
    left_metrics, right_metrics = metrics(observed, left), metrics(observed, right)
    interval = improvement_interval(
        observed, left, right, tuple(row["ccn"] for row in reduced["holdout"]), settings["draws"], seed, settings["confidence_level"], deadline
    )
    return {
        "status": "fitted",
        "f_statistic": f_statistic,
        "f_p_value": float(distribution.f.sf(f_statistic, difference, full["residual_degrees_of_freedom"])),
        "likelihood_ratio": lr_statistic,
        "likelihood_ratio_p_value": float(distribution.chi2.sf(lr_statistic, difference)),
        "extra_degrees_of_freedom": difference,
        **clustered_fields(full, difference),
        "training_rows": reduced["training_rows"],
        "holdout_rows": len(keys),
        "reduced_rmse": left_metrics["rmse"],
        "full_rmse": right_metrics["rmse"],
        "rmse_improvement": float(left_metrics["rmse"]) - float(right_metrics["rmse"]),
        **interval,
    }


def rq4_regularized_compare(reduced: Mapping[str, Any], full: Mapping[str, Any], settings: Mapping[str, Any], seed: int, deadline: Deadline) -> dict[str, Any]:
    """Compare the two Elastic Net sides of the regularized RQ4 result: the holdout RMSE of each, the improvement and its paired hospital bootstrap interval.

    This result is separate from the planned unregularized comparison (``rq4_compare``) and carries its own label. The interval uses the same draws,
    confidence level and seed rule. Both sides must hold the same training rows, holdout windows and outcomes, the same tuning grid and the same validation
    folds, or the comparison refuses by name; the reduced references must be among the full references.
    """
    deadline.check()
    if reduced.get("status") != "fitted" or full.get("status") != "fitted":
        return {"status": "not_estimable", "reason": f"reduced side {_side_state(reduced)}, full side {_side_state(full)}", "reason_code": "side_not_fitted"}
    keys = [row["spine_key"] for row in reduced["holdout"]]
    outcomes = [row["observed"] for row in reduced["holdout"]]
    if (
        reduced["training_rows"] != full["training_rows"]
        or keys != [row["spine_key"] for row in full["holdout"]]
        or outcomes != [row["observed"] for row in full["holdout"]]
    ):
        raise ModelError("the two sides of the regularized RQ4 hold other training rows or other holdout windows")
    if any(row["ccn"] != str(row["spine_key"]).split(":", 1)[0] for side in (reduced, full) for row in side["holdout"]):
        raise ModelError("a side of the regularized RQ4 holds other hospital IDs than its holdout keys")
    if reduced["tuning_grid"] != full["tuning_grid"] or reduced["tuning_folds"] != full["tuning_folds"]:
        raise ModelError("the two sides of the regularized RQ4 used another tuning grid or other tuning folds")
    if not set(reduced["references"]).issubset(full["references"]):
        return {"status": "not_estimable", "reason": "the reduced references are not among the full references", "reason_code": "reduced_not_in_full"}
    observed = np.asarray(outcomes, dtype=np.float64)
    left, right = (np.asarray([row["predicted"] for row in side["holdout"]], dtype=np.float64) for side in (reduced, full))
    left_metrics, right_metrics = metrics(observed, left), metrics(observed, right)
    interval = improvement_interval(
        observed, left, right, tuple(row["ccn"] for row in reduced["holdout"]), settings["draws"], seed, settings["confidence_level"], deadline
    )
    return {
        "status": "fitted",
        "comparison": "regularized_nested",
        "reduced_model": "elastic_net_cms_only",
        "full_model": "elastic_net_all_sources",
        "training_rows": reduced["training_rows"],
        "holdout_rows": len(keys),
        "reduced_references": list(reduced["references"]),
        "full_references": list(full["references"]),
        "reduced_selected": dict(reduced["selected_parameters"]),
        "full_selected": dict(full["selected_parameters"]),
        "reduced_grid_edge": reduced["grid_edge"],
        "full_grid_edge": full["grid_edge"],
        "tuning_grid": reduced["tuning_grid"],
        "tuning_fold_count": len(reduced["tuning_folds"]),
        "reduced_rmse": left_metrics["rmse"],
        "full_rmse": right_metrics["rmse"],
        "rmse_improvement": float(left_metrics["rmse"]) - float(right_metrics["rmse"]),
        **interval,
    }


def _side_state(side: Mapping[str, Any]) -> str:
    """A side's status with its reason, for a not-estimable record."""
    return f"{side.get('status')}: {side['reason']}" if side.get("reason") else str(side.get("status"))


SEEN_ONLY_MODEL = "m6"


def seen_only_comparison(
    holdouts: Mapping[str, Mapping[str, tuple[float, float | None]]], absent: Mapping[str, tuple[str, str]] | None = None
) -> dict[str, Any]:
    """Score every model's saved holdout predictions on the rows where the fixed-effects model (m6) predicted, which are the holdout rows of hospitals it saw.

    ``holdouts`` maps a model to its holdout table, ``spine_key`` to (observed outcome, prediction or None). A model that predicted a row has a number there,
    and m6 has None for each hospital it never saw. Each model gets its all-row scores beside its seen-only scores, with the row counts. Every seen-only score
    uses exactly the m6 seen rows: a model without a prediction for one of them is ``not_comparable`` with the count it lacks, never scored on fewer rows. A
    model whose table holds other rows or other outcomes than the m6 table, or no prediction, is named as such and scored on nothing. ``absent`` names a model
    with no run or an unreadable table as (reason, reason code): m6 there is ``m6_missing``, or ``m6_unreadable`` for its unreadable table. The record counts
    the m6 holdout rows, hospitals and rows of seen and unseen hospitals, where a key reads ``<ccn>:<year>``.
    """
    reference = holdouts.get(SEEN_ONLY_MODEL)
    reason, code = (absent or {}).get(SEEN_ONLY_MODEL, ("", ""))
    if reference is None and code == "table_unreadable":
        return {
            "status": "not_run",
            "reason": f"the m6 holdout table cannot be read, so the seen hospitals are unknown ({reason})",
            "reason_code": "m6_unreadable",
        }
    if reference is None:
        return {"status": "not_run", "reason": "no finished m6 run, so the seen hospitals are unknown", "reason_code": "m6_missing"}
    seen = {key for key, (_, predicted) in reference.items() if predicted is not None}
    if not seen:
        return {"status": "not_run", "reason": "the m6 holdout table holds no prediction", "reason_code": "m6_no_predictions"}
    unseen = set(reference) - seen
    models: dict[str, dict[str, Any]] = {name: {"status": "not_run", "reason": reason, "reason_code": code} for name, (reason, code) in (absent or {}).items()}
    for model in sorted(holdouts):
        rows = holdouts[model]
        if set(rows) != set(reference) or any(rows[key][0] != reference[key][0] for key in rows):
            models[model] = {
                "status": "not_comparable",
                "reason": "the holdout table holds other rows or other outcomes than the m6 table",
                "reason_code": "rows_differ",
            }
            continue
        scored = sorted(key for key, (_, predicted) in rows.items() if predicted is not None)
        if not scored:
            models[model] = {"status": "not_run", "reason": "the model predicted no row", "reason_code": "no_predictions"}
            continue
        lacking = len(seen.difference(scored))
        if lacking:
            models[model] = {
                "status": "not_comparable",
                "reason": "the model has no prediction for some holdout rows of hospitals m6 saw, so it cannot be scored on the m6 rows",
                "reason_code": "seen_rows_missing",
                "missing_seen_rows": lacking,
            }
            continue
        scored_seen = sorted(seen)
        every = metrics(np.asarray([rows[key][0] for key in scored]), np.asarray([rows[key][1] for key in scored]))
        only = metrics(np.asarray([rows[key][0] for key in scored_seen]), np.asarray([rows[key][1] for key in scored_seen]))
        models[model] = {
            "status": "fitted",
            "all_rows": len(scored),
            "all_rmse": every["rmse"],
            "all_r2": every["r2"],
            "seen_rows": len(scored_seen),
            "seen_rmse": only["rmse"],
            "seen_r2": only["r2"],
        }
    return {
        "status": "fitted",
        "basis": "holdout rows of the hospitals the m6 fixed-effects model saw in training",
        "holdout_rows": len(reference),
        "seen_rows": len(seen),
        "unseen_rows": len(unseen),
        "seen_hospitals": len({key.split(":", 1)[0] for key in seen}),
        "unseen_hospitals": len({key.split(":", 1)[0] for key in unseen}),
        "models": dict(sorted(models.items())),
    }


MINIMUM_CLUSTERS = 50
MAIN_POOLED_TEST = "hospital_clustered_f"
YEAR_EFFECT_PREFIX = "window_year__"


def cluster_covariances(y: Array, x: Array, groups: Array | Sequence[str]) -> tuple[Array, Array, Array]:
    """OLS coefficients with a root of the hospital-clustered (CR1) covariance and, beside it, the unadjusted covariance of the same fit.

    The clustered covariance is (X'X)^-1 (sum over hospitals of X_g'u_g u_g'X_g) (X'X)^-1 times G/(G-1) * (N-1)/(N-K).
    It lets the windows of one hospital be correlated. The root holds one row for each hospital and root'root is the covariance. It comes from the QR
    decomposition of X, so nearly dependent columns do not enter squared, as they do in an inverse of X'X.
    """
    y, x = np.asarray(y, dtype=np.float64), np.asarray(x, dtype=np.float64)
    rows, columns = x.shape
    labels, positions = np.unique(np.asarray(groups), return_inverse=True)
    if y.shape != (rows,) or len(positions) != rows or len(labels) < 2 or rows <= columns:
        raise ModelError("clustered covariance needs matching rows, two hospitals and residual degrees of freedom")
    basis, triangle = np.linalg.qr(x)
    beta = np.linalg.solve(triangle, basis.T @ y)
    residual = y - x @ beta
    scores = np.zeros((len(labels), columns))
    np.add.at(scores, positions, basis * residual[:, None])
    correction = len(labels) / (len(labels) - 1) * (rows - 1) / (rows - columns)
    root = math.sqrt(correction) * np.linalg.solve(triangle, scores.T).T
    inverse = np.linalg.solve(triangle, np.eye(columns))
    unadjusted = float(residual @ residual) / (rows - columns) * inverse @ inverse.T
    return beta, root, unadjusted


def check_tested_count(tested: int, clusters: int) -> None:
    """Refuse a clustered test of as many coefficients as hospitals, or more.

    The scores of an OLS fit sum to zero over the hospitals, so their covariance has a rank of at most the number of hospitals minus one.
    """
    if tested >= clusters:
        reason = f"the clustered test of {tested} coefficients needs more than {tested} hospital clusters, found {clusters} hospital clusters"
        raise Refusal(reason, "too_many_tested_coefficients")


def clustered_wald(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str]) -> float:
    """The joint Wald statistic W that the ``tested`` coefficients are zero under the clustered covariance.

    Refuses by name when the number of tested coefficients or the estimated covariance leaves that covariance block without full rank.
    """
    check_tested_count(len(tested), len(set(entities)))
    beta, root, _ = cluster_covariances(y, design, entities)
    _, singular, directions = np.linalg.svd(root[:, tested], full_matrices=False)
    if not len(tested) or not np.isfinite(singular).all() or singular[-1] <= 1e-5 * singular[0]:
        reason = "the clustered covariance of the tested coefficients is singular or indefinite, or no coefficient is tested"
        raise Refusal(reason, "singular_cluster_covariance")
    return float(np.sum((directions @ beta[tested] / singular) ** 2))


def clustered_tail(statistic: float, tested: int, clusters: int) -> tuple[float, float]:
    """F = W / q and its p-value on q and G - 1 degrees of freedom, with q the number of tested coefficients and G the number of hospitals."""
    f_statistic = statistic / tested
    return f_statistic, float(importlib.import_module("scipy.stats").f.sf(f_statistic, tested, clusters - 1))


def refusal_fields(error: Exception) -> dict[str, str]:
    """The fields of a clustered test that ended with ``error``: a refusal names itself by its code and any other error is a failed calculation."""
    return {"status": "not_estimable", "reason": str(error), "reason_code": getattr(error, "code", "clustered_calculation_failed")}


def clustered_result(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str]) -> dict[str, Any]:
    """The clustered test of the ``tested`` coefficients as W, F = W / q and its p-value, or its reason and reason code.

    It never raises for the numbers it gets, so a caller keeps its other results when this test has no value. A passed deadline still ends the run.
    """
    try:
        statistic = clustered_wald(y, design, tested, entities)
        f_statistic, p_value = clustered_tail(statistic, len(tested), len(set(entities)))
        if not all(map(math.isfinite, (statistic, f_statistic, p_value))):
            raise Refusal("the clustered statistic or its p-value is not finite", "nonfinite_clustered_statistic")
    except DeadlineExceeded:
        raise
    except (ModelError, np.linalg.LinAlgError, ArithmeticError) as error:
        return refusal_fields(error)
    return {"status": "fitted", "statistic": statistic, "f_statistic": f_statistic, "p_value": p_value}


def clustered_test(y: Array, design: Array, tested: Sequence[int], entities: Sequence[str]) -> dict[str, Any]:
    """The hospital-clustered test that the ``tested`` coefficients of a pooled OLS are zero, as fields that stand beside those of the classic test.

    It is the main test of its question (``main_test``), because the windows of one hospital are correlated and the classic test treats them as independent.
    It follows the rules of the Mundlak test: the CR1 covariance, F = W / q on q and G - 1 degrees of freedom and at least ``MINIMUM_CLUSTERS`` hospitals.
    Without a value it gives its reason, stays the main test and leaves the classic test as it is, also when the calculation fails with an error.
    The F reference holds its size only when q is small against G: with q above about a twentieth of G the test rejects too often, so read its p-value
    with ``clusters`` and the numerator degrees of freedom.
    """
    clusters = len(set(entities))
    base = {"main_test": MAIN_POOLED_TEST, "clusters": clusters, "clustered_numerator_degrees_of_freedom": len(tested)}
    if clusters < MINIMUM_CLUSTERS:
        reason = f"the clustered test needs at least {MINIMUM_CLUSTERS} hospital clusters, found {clusters}"
        return {**base, "clustered_status": "not_estimable", "clustered_reason": reason, "clustered_reason_code": "too_few_clusters"}
    result = {f"clustered_{name}": value for name, value in clustered_result(y, design, tested, entities).items()}
    if result["clustered_status"] == "fitted":
        result |= {"clustered_denominator_degrees_of_freedom": clusters - 1, "clustered_covariance": "cluster_robust_cr1"}
    return {**base, **result}


def clustered_fields(record: Mapping[str, Any], tested: int | None = None) -> dict[str, Any]:
    """The clustered-test fields that a finished run saved in ``record``, or the reason that it holds none for ``tested`` coefficients."""
    if "clustered_status" not in record:
        reason = "the model run holds no clustered test, so it finished before the test was added"
        return {"main_test": MAIN_POOLED_TEST, "clustered_status": "not_run", "clustered_reason": reason}
    if tested is not None and record["clustered_numerator_degrees_of_freedom"] != tested:
        reason = f"the clustered test covers {record['clustered_numerator_degrees_of_freedom']} coefficients and the comparison adds {tested}"
        return {
            "main_test": MAIN_POOLED_TEST,
            "clustered_status": "not_estimable",
            "clustered_reason": reason,
            "clustered_reason_code": "tested_columns_differ",
        }
    return {key: value for key, value in record.items() if key in ("main_test", "clusters") or key.startswith("clustered_")}


def mundlak(y: Array, slopes: Array, names: Sequence[str], entities: Sequence[str], years: Sequence[int]) -> dict[str, Any]:
    """Mundlak test: do the hospital means of the time-varying slopes explain the outcome beyond the slopes themselves?

    The outcome is regressed on a constant, the time-varying predictors, their hospital means and a dummy for every window year after the earliest.
    The test is the joint Wald test W that the coefficients of the hospital means are zero, with hospital-clustered errors.
    Its reference is F = W / q on q and G - 1 degrees of freedom, with q the number of tested slopes and G the number of hospitals.
    A hospital effect correlated with a regressor makes it reject.
    Year-effect columns of the design are replaced by the dummies built here.
    """
    y, entity_labels, year_values = np.asarray(y, dtype=np.float64), np.asarray(entities), np.asarray(years)
    keep = [position for position, name in enumerate(names) if not name.startswith(YEAR_EFFECT_PREFIX)]
    slopes = np.asarray(slopes, dtype=np.float64)[:, keep]
    tested = [names[position] for position in keep]
    clusters = len(set(entity_labels.tolist()))
    if not tested or slopes.shape[0] != len(y) or len(entity_labels) != len(y) or len(year_values) != len(y):
        raise ModelError("Mundlak test needs time-varying slopes with matching rows, hospitals and years")
    base = {"clusters": clusters, "tested_columns": tested, "numerator_degrees_of_freedom": len(tested)}
    if clusters < MINIMUM_CLUSTERS:
        return {
            "status": "not_estimable",
            "reason": f"Mundlak test needs at least {MINIMUM_CLUSTERS} hospital clusters, found {clusters}",
            "reason_code": "too_few_clusters",
            **base,
        }
    means = np.zeros_like(slopes)
    for label in sorted(set(entity_labels.tolist())):
        mask = entity_labels == label
        means[mask] = slopes[mask].mean(axis=0)
    later_years = sorted(set(year_values.tolist()))[1:]
    dummies = np.column_stack([(year_values == year).astype(np.float64) for year in later_years]) if later_years else np.empty((len(y), 0))
    design = np.column_stack((np.ones(len(y)), slopes, means, dummies))
    block = list(range(1 + len(tested), 1 + 2 * len(tested)))
    if not np.isfinite(design).all() or not np.isfinite(y).all():
        return {"status": "not_estimable", "reason": "Mundlak design contains a nonfinite value", "reason_code": "nonfinite", **base}
    try:
        check_tested_count(len(tested), clusters)
        unidentified = design.shape[0] <= design.shape[1] or np.linalg.matrix_rank(design) != design.shape[1]
    except (Refusal, np.linalg.LinAlgError, ArithmeticError) as error:
        return {**refusal_fields(error), **base}
    if unidentified:
        return {
            "status": "not_estimable",
            "reason": "Mundlak design is rank deficient or has no residual degrees of freedom",
            "reason_code": "rank_deficient_or_no_residual_df",
            **base,
        }
    result = clustered_result(y, design, block, entity_labels.tolist())
    if result["status"] != "fitted":
        return {**result, **base}
    return {
        **result,
        "test": "mundlak",
        "numerator_degrees_of_freedom": len(tested),
        "denominator_degrees_of_freedom": clusters - 1,
        "clusters": clusters,
        "rows": len(y),
        "tested_columns": tested,
        "year_effect_years": later_years,
        "covariance": "cluster_robust_cr1",
        "reference_distribution": "f",
    }
