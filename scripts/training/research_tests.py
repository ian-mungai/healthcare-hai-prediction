"""Joint, nested and panel research statistics on explicitly matched samples."""

from __future__ import annotations

import decimal
import importlib
import math
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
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
    """Compare paired holdout RMSEs with a hospital-level percentile bootstrap interval and a two-sided p-value from the same draws.

    The p-value is twice the smaller of the two shares of draws at or below zero and at or above zero, each with one added to its count and to the draws. It
    tests that the two fitted models have the same error in new samples of these hospitals.
    """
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
    against = 1 + min(sum(value <= 0 for value in values), sum(value >= 0 for value in values))
    tail = (1 - confidence) / 2
    interval = np.quantile(values, [tail, 1 - tail], method="linear").tolist()
    return {
        "interval": interval,
        "improvement_p_value": min(1.0, 2 * against / (draws + 1)),
        "bootstrap": {
            "unit": "hospital",
            "paired": True,
            "draws": draws,
            "seed": seed,
            "generator": "numpy.random.default_rng",
            "interval_method": "percentile",
            "confidence_level": confidence,
            "p_value_method": "two_sided_share_of_draws",
        },
    }


@dataclass(frozen=True)
class ClusterBootstrap:
    """The settings, the seed and the time of the wild cluster bootstrap behind one hospital-clustered test."""

    settings: Mapping[str, Any]
    seed: int
    deadline: Deadline
    seconds: float

    @classmethod
    def of(cls, request: ModelRequest, purpose: str) -> ClusterBootstrap:
        """The bootstrap that the configuration of ``request`` sets, with the seed of its HAI type for ``purpose``."""
        config = request.config
        seed = seed_for(config["master_seed"], request.data.hai_type, purpose)
        return cls(config["bootstrap"]["clustered_test"], seed, request.deadline, config["budgets"]["bootstrap_seconds"])

    def allowance(self) -> Deadline:
        """The bootstrap budget, but at most half of the time that is left, so a slow bootstrap never takes the time of the results around it."""
        return self.deadline.within(min(self.seconds, (self.deadline.expires - time.monotonic()) / 2))


def joint_significance(pipeline: Any, process_references: Sequence[str], training: Dataset, bootstrap: ClusterBootstrap) -> dict[str, Any]:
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
        **clustered_test(training.y, with_intercept(prepare.transform(training.rows).matrix), indices, [row["ccn"] for row in training.rows], bootstrap),
    }


# H4 asks for a better out-of-sample fit, so the holdout difference decides it. Its fit adds hundreds of columns, too many for a clustered in-sample p-value.
HELD_OUT_TEST = {
    "main_test": "holdout_rmse_hospital_bootstrap",
    "clustered_status": "not_given",
    "clustered_reason": "the comparison adds too many columns for its number of hospitals, so no in-sample clustered p-value is given and the holdout decides",
    "clustered_reason_code": "too_many_tested_coefficients",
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
    """Fit nested OLS designs from one fold-fitted matrix and compare matched holdout predictions, which is the main test (``HELD_OUT_TEST``)."""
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
        **HELD_OUT_TEST,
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
    dependent-column drop. Both fit the same training rows, so the two sides run in different model runs and still compare.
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
        "holdout": [
            {"spine_key": key, "ccn": row["ccn"], "observed": float(observed), "predicted": float(value)}
            for key, row, observed, value in zip(holdout.keys, holdout.rows, holdout.y, prediction, strict=True)
        ],
    }


def rq4_compare(reduced: Mapping[str, Any], full: Mapping[str, Any], settings: Mapping[str, Any], seed: int, deadline: Deadline) -> dict[str, Any]:
    """Compare the reduced and the full RQ4 fit of two model runs: in-sample F and likelihood-ratio tests and the holdout RMSE difference with its interval.

    The main test is the holdout difference with its hospital bootstrap p-value (``HELD_OUT_TEST``). The classic tests treat the rows as independent.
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
        **HELD_OUT_TEST,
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
MAIN_JOINT_TEST = "hospital_wild_cluster_bootstrap"
BOOTSTRAP_REFERENCE = "wild_cluster_bootstrap_null_imposed"
DRAWS_PER_BLOCK = 256
SINGULAR_RATIO = 1e-5
DECIMAL_DIGITS = 120
ZERO_SHARE = decimal.Decimal("1e-60")
EQUAL_SHARE = decimal.Decimal("1e-12")  # a draw reaches W when it is not below W by more than this share of W, in doubles and in high precision
YEAR_EFFECT_PREFIX = "window_year__"


def check_tested_count(tested: int, clusters: int) -> None:
    """Refuse a clustered test of as many coefficients as hospitals, or more.

    The scores of an OLS fit sum to zero over the hospitals, so their covariance has a rank of at most the number of hospitals minus one.
    """
    if tested >= clusters:
        reason = f"the clustered test of {tested} coefficients needs more than {tested} hospital clusters, found {clusters} hospital clusters"
        raise Refusal(reason, "too_many_tested_coefficients")


def clustered_wald(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str]) -> tuple[float, float]:
    """The joint Wald statistic W that the ``tested`` coefficients are zero under the hospital-clustered (CR1) covariance, and the bound of its rounding error.

    It is the statistic of ``null_imposed_wald`` for the draw that gives every hospital the sign +1, which is the observed outcome. So W and the draws of the
    bootstrap come from one calculation with one rule for a singular covariance. Refuses by name a design without full rank, a covariance without full rank,
    from its estimate or from the number of tested coefficients, and a W that is not above the bound of its rounding error: every draw would reach it, and
    a p-value of 1 would read as no effect where nothing is known.
    """
    clusters = len(set(entities))
    check_tested_count(len(tested), clusters)
    statistic, error = null_imposed_wald(y, design, tested, entities)(np.ones((1, clusters))) if len(tested) else (np.full(1, np.inf), np.zeros(1))
    if np.isinf(statistic[0]):
        raise Refusal("the clustered covariance of the tested coefficients is singular, or no coefficient is tested", "singular_cluster_covariance")
    if statistic[0] <= error[0]:
        raise Refusal("the rounding error of the clustered statistic is as large as the statistic", "inexact_clustered_statistic")
    return float(statistic[0]), float(error[0])


def hospital_blocks(entities: Array | Sequence[str]) -> tuple[Any, Any, Any]:
    """The row order that puts the hospitals one after the other in sorted order, the hospital number of each row in it and the first row of each hospital."""
    positions = np.unique(np.asarray(entities), return_inverse=True)[1]
    order = np.argsort(positions, kind="stable")
    return order, positions[order], np.flatnonzero(np.diff(positions[order], prepend=-1))


def null_imposed_wald(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str]) -> Callable[[Array], tuple[Array, Array]]:
    """The function that gives the clustered Wald statistic W of the ``tested`` coefficients for the outcomes that the wild cluster bootstrap draws, and
    a bound of the rounding error of each W.

    It takes signs of +1 or -1 with one row for each draw and one column for each hospital, in sorted order. The outcome of a draw is the fit of ``y`` without
    the tested columns plus its residuals, each times the sign of its hospital, so the tested coefficients are zero in it. The draw with every sign +1 is
    ``y`` itself.

    W is b'V^-1 b for the tested coefficients b and their covariance V. V is the block of (X'X)^-1 (sum over hospitals of X_g'u_g u_g'X_g) (X'X)^-1 times
    G/(G-1) * (N-1)/(N-K), which lets the windows of one hospital be correlated. The design is factored once. In its QR basis with the tested columns last, a
    draw needs only products with that basis and the scores of the hospitals, one row for each hospital, and W is the same number as in the coefficients.

    The covariance is singular, and W infinite, when the smallest singular value of the scores is at most ``SINGULAR_RATIO`` times the largest. In this basis
    the rule gives the same answer when a tested column is scaled or mixed with another one. In the coefficients it does not. The singular values come
    from the scores and not from their squared products, so W keeps its digits up to that limit.

    The bound only selects the draws that doubles cannot decide (``wild_cluster_test``). It grows with |y| and can be far wider than the true error, so a
    difference inside it says nothing about a draw.

    It follows the first-order error of W = |z|^2 / correction, where z is b in the directions of the scores, each part over its singular value. With the
    double precision unit eps, rounding moves b and the scores by the order of eps * condition * |y|. The condition is that of the whole design with columns
    of unit length. It counts the columns that are not tested too, because their rounding moves the space that the tested columns are measured against. So W
    moves by at most 2 * |z| * (1 + |z|) / (smallest singular value) / correction times that. The factor sqrt(rows * columns) covers the sums: independent
    rounding of n terms adds up as sqrt(n), and each of the columns has its own sum over the rows.

    A design without full numerical rank is refused by the usual rule: the smallest singular value, with columns of unit length, is at most the largest one
    times eps times the longer side. Between that rule and a good design W has fewer exact digits, and the bound grows with the condition.
    """
    y, design = np.asarray(y, dtype=np.float64), np.asarray(design, dtype=np.float64)
    rows, columns = design.shape
    order, positions, starts = hospital_blocks(entities)
    if y.shape != (rows,) or len(positions) != rows or len(starts) < 2 or rows <= columns:
        raise ModelError("clustered covariance needs matching rows, two hospitals and residual degrees of freedom")
    y = y[order]
    others = [index for index in range(columns) if index not in set(tested)]
    basis, triangle = np.linalg.qr(design[np.ix_(order, [*others, *tested])])
    lengths, unit = np.linalg.norm(triangle, axis=0), np.finfo(np.float64).eps
    scales = np.linalg.svd(triangle / np.where(lengths > 0, lengths, 1.0), compute_uv=False)
    if not scales[-1] > scales[0] * rows * unit:
        raise Refusal("the design of the clustered test does not have full numerical rank", "rank_deficient_design")
    kept, added = basis[:, : len(others)], basis[:, len(others) :]
    residual = y - kept @ (kept.T @ y)
    correction = len(starts) / (len(starts) - 1) * (rows - 1) / (rows - columns)
    rounding = 2 * math.sqrt(rows * columns) * unit / scales[-1] * np.linalg.norm(y) / correction

    def statistics(signs: Array) -> tuple[Array, Array]:
        outcomes = residual[:, None] * signs.T[positions]
        outcomes -= kept @ (kept.T @ outcomes)
        coefficients = added.T @ outcomes
        errors = outcomes - added @ coefficients
        found, bounds = np.full(len(signs), np.inf), np.zeros(len(signs))
        for draw in range(len(signs)):
            scores = np.add.reduceat(added * errors[:, draw, None], starts, axis=0)
            _, singular, directions = np.linalg.svd(np.linalg.qr(scores, mode="r"), full_matrices=False)
            if not singular[-1] <= SINGULAR_RATIO * singular[0]:
                squared = np.sum((directions @ coefficients[:, draw] / singular) ** 2)
                found[draw] = squared / correction
                bounds[draw] = rounding / singular[-1] * (np.sqrt(squared) + squared)
        return found, bounds

    return statistics


def decimal_product(left: Any, right: Any, deadline: Deadline) -> Any:
    """The matrix product of two arrays of decimals, with the time checked after each column."""
    product = np.empty((left.shape[0], right.shape[1]), dtype=object)
    for column in range(right.shape[1]):
        product[:, column] = left @ right[:, column]
        deadline.check()
    return product


def decimal_solution(matrix: Any, right: Any, deadline: Deadline) -> Any:
    """The solution of a symmetric positive definite system of decimals, with the time checked after each column. Refuses a matrix without full rank."""
    size = len(matrix)
    table = np.concatenate((matrix, right), axis=1)
    for place in range(size):
        if table[place, place] <= ZERO_SHARE * matrix[place, place]:
            raise np.linalg.LinAlgError("a matrix of the high precision comparison does not have full rank")
        table[place] = table[place] / table[place, place]
        others = np.arange(size) != place
        table[others, place:] -= np.outer(table[others, place], table[place, place:])
        deadline.check()
    return table[:, size:]


def null_imposed_comparison(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str], deadline: Deadline) -> Callable[[Array], bool]:
    """The function that says whether the signs of one draw give a W that reaches the W of ``y``, for a draw that doubles cannot decide.

    It calculates the W of ``null_imposed_wald`` from the same input numbers in decimal arithmetic with ``DECIMAL_DIGITS`` digits, through the normal
    equations, and without the correction factor that both sides share. The limit is W less ``EQUAL_SHARE`` of W, the same as in ``wild_cluster_test``. The
    setup is done once. It takes seconds, so the time is checked inside it too.
    """
    context = decimal.Context(prec=DECIMAL_DIGITS)
    exact: Callable[[Any], Any] = np.frompyfunc(decimal.Decimal, 1, 1)
    order, positions, starts = hospital_blocks(entities)
    chosen = list(tested)
    with decimal.localcontext(context):
        columns, outcome = (exact(np.asarray(values, dtype=np.float64)[order]) for values in (design, y))
        inverse = decimal_solution(decimal_product(columns.T, columns, deadline), exact(np.eye(columns.shape[1])), deadline)
        weights = decimal_product(columns, inverse[:, chosen], deadline)
        fitted = inverse @ (columns.T @ outcome)
        removed = decimal_solution(inverse[np.ix_(chosen, chosen)], fitted[chosen, None], deadline)[:, 0]
        residual = outcome - columns @ fitted + weights @ removed
        moments = np.add.reduceat(columns * residual[:, None], starts, axis=0)

    def wald(signs: Array) -> decimal.Decimal:
        flips = exact(signs)
        coefficients = inverse @ (flips @ moments)
        errors = flips[positions] * residual - columns @ coefficients
        scores = np.add.reduceat(weights * errors[:, None], starts, axis=0)
        found: decimal.Decimal = (
            coefficients[chosen] @ decimal_solution(decimal_product(scores.T, scores, deadline), coefficients[chosen, None], deadline)[:, 0]
        )
        return found

    with decimal.localcontext(context):
        limit = wald(np.ones(len(starts))) * (1 - EQUAL_SHARE)

    def reaches(signs: Array) -> bool:
        with decimal.localcontext(context):
            return wald(signs) >= limit

    return reaches


def wild_cluster_test(
    observed: tuple[float, float], y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str], bootstrap: ClusterBootstrap
) -> dict[str, Any]:
    """The p-value of the ``observed`` W, given with the bound of its rounding error, from the wild cluster bootstrap with the null imposed (Cameron, Gelbach
    and Miller 2008).

    Each draw gives every hospital one random sign. The p-value is (1 + the draws that reach W) / (draws + 1). One limit decides every draw: it reaches W
    when it is not below W by more than ``EQUAL_SHARE`` of W. A sample and its mirror image have one W, but the inputs come rounded to doubles, for example
    after their hospital mean was taken out, and that rounding puts such a pair about 1e-14 of W apart. The limit lies below W because many draws can lie
    exactly at W and hardly any lies at the limit. Doubles decide a draw that differs from the limit by more than the error bounds of the two together
    (``null_imposed_wald``). Every other draw is computed again in high precision and held against the same limit (``null_imposed_comparison``), so the
    size of the bounds, which a constant in the outcome widens, decides no draw. A draw that gives one sign to all hospitals that carry the tested
    columns equals W and counts as reached. A draw with a covariance that is singular in doubles also counts, which can only raise the p-value. The time
    allowance is checked after each block, in the setup of the high precision part and after each of its draws, so no result is given after it ends.
    """
    deadline = bootstrap.allowance()
    draws, clusters = bootstrap.settings["draws"], len(set(entities))
    statistics = null_imposed_wald(y, design, tested, entities)
    rng = np.random.default_rng(bootstrap.seed)
    statistic, error = observed
    limit = statistic * (1 - float(EQUAL_SHARE))
    exceeding = singular = recomputed = 0
    reaches: Callable[[Array], bool] | None = None
    for start in range(0, draws, DRAWS_PER_BLOCK):
        signs = 2.0 * rng.integers(0, 2, size=(min(DRAWS_PER_BLOCK, draws - start), clusters)) - 1
        found, bounds = statistics(signs)
        deadline.check()
        if np.isnan(found).any():
            raise Refusal("the clustered statistic of a bootstrap draw is not a number", "nonfinite_clustered_statistic")
        above = np.isinf(found) | (found > limit + (error + bounds))
        undecided = signs[~above & ~(found < limit - (error + bounds))]
        exceeding += int(np.sum(above))
        singular += int(np.sum(np.isinf(found)))
        recomputed += len(undecided)
        for draw in undecided:
            reaches = reaches or null_imposed_comparison(y, design, tested, entities, deadline)
            exceeding += reaches(draw)
            deadline.check()
    return {
        "p_value": (1 + exceeding) / (draws + 1),
        "bootstrap": {
            "draws": draws,
            "seed": bootstrap.seed,
            "weights": bootstrap.settings["weights"],
            "exceeding": exceeding,
            "singular_draws": singular,
            "recomputed_draws": recomputed,
        },
    }


def refusal_fields(error: Exception) -> dict[str, str]:
    """The fields of a clustered test that ended with ``error``: an expired time and a refusal have a code and any other error is a failed calculation."""
    code = "deadline" if isinstance(error, DeadlineExceeded) else getattr(error, "code", "clustered_calculation_failed")
    return {"status": "not_estimable", "reason": str(error), "reason_code": code}


def clustered_result(y: Array, design: Array, tested: Sequence[int], entities: Array | Sequence[str], bootstrap: ClusterBootstrap) -> dict[str, Any]:
    """The clustered test of the ``tested`` coefficients: W with its bootstrap p-value, or the reason and the reason code that it has none.

    The p-value is given up to a fixed number of tested coefficients for each hospital. Above it the bootstrap rejects a true null too often, so the test is
    ``not_given`` and W stands for information. It never raises for the numbers it gets, so a caller keeps its other results when this test has no value.
    An expired time of the bootstrap alone is such a reason. An expired time of the whole operation still ends the run.
    """
    clusters, limit = len(set(entities)), bootstrap.settings["maximum_tested_per_cluster"]
    record: dict[str, Any] = {"tested_per_cluster": len(tested) / clusters, "tested_per_cluster_limit": limit}
    above = record["tested_per_cluster"] > limit
    try:
        observed = clustered_wald(y, design, tested, entities)
        if not math.isfinite(observed[0]):
            raise Refusal("the clustered statistic is not finite", "nonfinite_clustered_statistic")
        record |= {"statistic": observed[0], "covariance": "cluster_robust_cr1"}
        if not above:
            return {"status": "fitted", **record, **wild_cluster_test(observed, y, design, tested, entities, bootstrap)}
    except (ModelError, np.linalg.LinAlgError, ArithmeticError) as error:
        bootstrap.deadline.check()
        if not above:
            return {**record, **refusal_fields(error)}
    reason = f"the clustered test of {len(tested)} coefficients on {clusters} hospital clusters is above the limit of {limit} coefficients for each cluster"
    return {**record, "status": "not_given", "reason": reason, "reason_code": "too_many_tested_coefficients"}


def clustered_test(y: Array, design: Array, tested: Sequence[int], entities: Sequence[str], bootstrap: ClusterBootstrap) -> dict[str, Any]:
    """The hospital-clustered test that the ``tested`` coefficients of a pooled OLS are zero, as fields that stand beside those of the classic test.

    It is the main test of its question (``main_test``), because the windows of one hospital are correlated and the classic test treats them as independent.
    Its statistic is the Wald statistic under the CR1 covariance, its p-value comes from the wild cluster bootstrap and it needs ``MINIMUM_CLUSTERS``
    hospitals. Without a value it gives its reason, stays the main test and leaves the classic test as it is, also when the calculation fails with an error.
    """
    clusters = len(set(entities))
    base = {"main_test": MAIN_JOINT_TEST, "clusters": clusters, "clustered_numerator_degrees_of_freedom": len(tested)}
    if clusters < MINIMUM_CLUSTERS:
        reason = f"the clustered test needs at least {MINIMUM_CLUSTERS} hospital clusters, found {clusters}"
        return {**base, "clustered_status": "not_estimable", "clustered_reason": reason, "clustered_reason_code": "too_few_clusters"}
    result = clustered_result(y, design, tested, entities, bootstrap)
    if result["status"] == "fitted":
        result |= {"p_value_method": BOOTSTRAP_REFERENCE, **{f"bootstrap_{name}": value for name, value in result.pop("bootstrap").items()}}
    return {**base, **{f"clustered_{name}": value for name, value in result.items()}}


def clustered_fields(record: Mapping[str, Any]) -> dict[str, Any]:
    """The fields that say why ``record``, the RQ1 test of a finished run, holds no clustered test, or nothing when it holds one."""
    if "clustered_status" in record:
        return {}
    reason = "the model run holds no clustered test, so it finished before the test was added"
    return {"main_test": MAIN_JOINT_TEST, "clustered_status": "not_run", "clustered_reason": reason}


def mundlak(y: Array, slopes: Array, names: Sequence[str], entities: Sequence[str], years: Sequence[int], bootstrap: ClusterBootstrap) -> dict[str, Any]:
    """Mundlak test: do the hospital means of the time-varying slopes explain the outcome beyond the slopes themselves?

    The outcome is regressed on a constant, the time-varying predictors, their hospital means and a dummy for every window year after the earliest.
    The test is the joint Wald test W that the coefficients of the hospital means are zero, with hospital-clustered errors.
    Its p-value comes from the wild cluster bootstrap with the null imposed, up to the limit of tested slopes for each hospital (``clustered_result``).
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
        unidentified = len(tested) < clusters and (design.shape[0] <= design.shape[1] or np.linalg.matrix_rank(design) != design.shape[1])
    except (np.linalg.LinAlgError, ArithmeticError) as error:
        return {**refusal_fields(error), **base}
    if unidentified:
        return {
            "status": "not_estimable",
            "reason": "Mundlak design is rank deficient or has no residual degrees of freedom",
            "reason_code": "rank_deficient_or_no_residual_df",
            **base,
        }
    result = clustered_result(y, design, block, entity_labels.tolist(), bootstrap)
    if result["status"] != "fitted":
        return {**result, "status": "not_estimable", **base}
    return {
        **result,
        "test": "mundlak",
        "numerator_degrees_of_freedom": len(tested),
        "clusters": clusters,
        "rows": len(y),
        "tested_columns": tested,
        "year_effect_years": later_years,
        "reference_distribution": BOOTSTRAP_REFERENCE,
    }
