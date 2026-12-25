"""Separate associational mediation analyses for PSI-90 and PSI-13."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime
from typing import Any

import numpy as np

from scripts.training.models.common import Dataset, Deadline, Feature, ModelError, NotEstimable, seed_for
from scripts.training.models.preprocessing import FeatureBatch, FoldPreprocessor, missing_masks, select_by_missing
from scripts.training.research_tests import hospital_resamples

MEDIATORS = ("PSI_90", "PSI_13")
H3_MEDIATOR = "PSI_90"


def _period_end(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as error:
            raise ModelError("mediator period end is not a calendar date") from error
    raise ModelError("mediator period end is missing")


def _products(
    batch: FeatureBatch,
    features: tuple[Feature, ...],
    processes: tuple[str, ...],
    covariates: tuple[str, ...],
    outcome: np.ndarray[Any, Any],
    mediator: np.ndarray[Any, Any],
    positions: np.ndarray[Any, Any] | None = None,
    encoding: FoldPreprocessor | None = None,
    dropped_covariates: list[str] | None = None,
) -> dict[str, dict[str, Any]]:
    prepare = FoldPreprocessor(
        features,
        forced=covariates,
        category_levels=None if encoding is None else encoding.categories_,
        indicator_aliases=None if encoding is None else encoding.indicator_aliases_,
    )
    design = prepare.fit_transform(batch)
    if not set(processes).issubset(prepare.kept_references_):
        raise NotEstimable("a process exposure exceeds the half-missing threshold in the mediation sample")
    retained = tuple(index for index, reference in enumerate(design.references) if reference in processes or np.any(design.matrix[:, index]))
    if len(retained) != len(design.names):
        if dropped_covariates is not None:
            dropped_covariates.extend(name for index, name in enumerate(design.names) if index not in retained)
        design = replace(
            design,
            matrix=design.matrix[:, retained],
            names=tuple(design.names[index] for index in retained),
            references=tuple(design.references[index] for index in retained),
        )
    matrix = np.column_stack((np.ones(len(outcome)), design.matrix))
    if len(outcome) <= matrix.shape[1] + 1:
        raise NotEstimable("mediation residual degrees of freedom are exhausted")
    responses = np.column_stack((mediator, outcome))
    sample_shape = matrix.shape
    if positions is not None:
        _, first, counts = np.unique(positions, return_index=True, return_counts=True)
        weights = np.sqrt(counts)[:, None]
        matrix, responses = matrix[first] * weights, responses[first] * weights
    coefficients, _, rank, singular = np.linalg.lstsq(matrix, responses, rcond=np.finfo(np.float64).eps * max(sample_shape))
    if rank != matrix.shape[1]:
        raise NotEstimable("mediation design rank is deficient")
    residuals = responses - matrix @ coefficients
    mediator_residual = residuals[:, 0]
    tolerance = np.finfo(np.float64).eps * max(sample_shape) * max(float(singular[0]), float(np.linalg.norm(mediator)))
    if float(np.linalg.norm(mediator_residual)) <= tolerance:
        raise NotEstimable("mediator is fully represented by the process and covariate design")
    b = float(mediator_residual @ residuals[:, 1] / (mediator_residual @ mediator_residual))
    effects = {}
    for index, (name, reference) in enumerate(zip(design.names, design.references, strict=True)):
        if reference not in processes or name.endswith("__missing"):
            continue
        scale = prepare.scales_.get(reference, 1.0)
        indirect = float(coefficients[index + 1, 0]) / scale * b
        total = float(coefficients[index + 1, 1]) / scale
        effects[name] = {"indirect_effect": indirect, "direct_effect": total - indirect, "total_effect": total}
    if not effects:
        raise NotEstimable("mediation has no retained process exposure contrasts")
    return effects


def _left_out(result: Mapping[str, Any], feature: Feature) -> str:
    """Return why a process exposure has no indirect effect on this mediator, or nothing when it has one."""
    if feature.reference in result.get("dropped_exposures", ()):
        return "missing in more than half of the mediation sample"
    if result["status"] != "fitted":
        return str(result["reason"])
    if not any(name == feature.name or name.startswith(feature.name + "__category_") for name in result["effects"]):
        return "does not vary in the mediation sample"
    return ""


def joint_test(
    name: str, result: dict[str, Any], drawn: Sequence[Sequence[float]], exposures: Sequence[Feature], draws: int, confidence: float
) -> dict[str, Any]:
    """Test every indirect effect through one mediator at once. The test through ``H3_MEDIATOR`` decides H3 and the one through another mediator is exploratory.

    The family is every process exposure (every contrast of a categorical one) with the mediator ``name``. The joint null hypothesis is that all of these
    indirect effects are zero. ``drawn`` holds the effects of each valid bootstrap draw, which are the draws of the separate intervals.

    - The standard error of an effect is the standard deviation of its bootstrap draws. The statistic is the largest absolute effect over its standard error.
    - A draw gives one value of the null distribution: the largest absolute difference between the drawn and the estimated effect over the standard error.
    - ``p_value`` = (1 + draws with a value at or above the statistic) / (1 + valid draws).
    - ``joint_interval`` of an effect is the estimate plus and minus ``critical_value`` standard errors. The critical value is the order statistic of the null
      distribution at the confidence level, counted on 1 + valid draws. An interval therefore excludes zero for some effect exactly when the p-value is at
      most 1 minus the confidence level. The end of an interval next to zero is computed from the same difference, the standardized effect minus the critical
      value, that names the significant effects, so rounding cannot separate the two.

    An effect that cannot be estimated or has no spread over the draws is named in ``left_out`` with the reason. It never counts as a zero effect.
    """
    left_out = {feature.name: reason for feature in exposures if (reason := _left_out(result, feature))}
    decides = name == H3_MEDIATOR
    record: dict[str, Any] = {
        "mediator": name,
        "family": f"every process exposure through {name}",
        "exploratory": not decides,
        **({"main_test": "joint_indirect_effect", "hypothesis": "H3"} if decides else {}),
        "draws": draws,
        "valid_draws": len(drawn),
        "confidence_level": confidence,
        "left_out": left_out,
    }
    if result["status"] != "fitted":
        reason = f"no indirect effect through {name} can be estimated: {result['reason']}"
        return record | {"status": "not_estimable", "reason": reason, "reason_code": "no_indirect_effect"}
    rank = math.ceil(round(confidence * (len(drawn) + 1), 9))
    if rank > len(drawn):
        reason = f"{len(drawn)} valid bootstrap draws are too few for a joint band at the {confidence} confidence level"
        return record | {"status": "not_estimable", "reason": reason, "reason_code": "too_few_valid_draws"}
    values = np.asarray(drawn, dtype=np.float64)
    errors = np.std(values, axis=0, ddof=1)
    spread = errors > 1e-12 * np.max(np.abs(values), axis=0)
    left_out |= {key: "no spread over the bootstrap draws" for key, varies in zip(result["effects"], spread, strict=True) if not varies}
    family = [key for key, varies in zip(result["effects"], spread, strict=True) if varies]
    if not family:
        reason = f"no indirect effect through {name} has a spread over the bootstrap draws"
        return record | {"status": "not_estimable", "reason": reason, "reason_code": "no_indirect_effect"}
    values, errors = values[:, spread], errors[spread]
    estimates = np.asarray([result["effects"][key]["indirect_effect"] for key in family])
    standardized = np.abs(estimates) / errors
    largest = np.sort(np.max(np.abs(values - estimates) / errors, axis=1))
    statistic, critical = float(np.max(standardized)), float(largest[rank - 1])
    beyond = standardized - critical
    for key, estimate, error, size, margin in zip(family, estimates, errors, standardized, beyond, strict=True):
        near, far = float(margin * error), float((size + critical) * error)
        result["effects"][key]["joint_interval"] = [near, far] if estimate >= 0 else [-far, -near]
    return record | {
        "status": "fitted",
        "family_size": len(family),
        "statistic": statistic,
        "critical_value": critical,
        "p_value": (1 + int(np.count_nonzero(largest >= statistic))) / (1 + len(drawn)),
        "largest_effect": family[int(np.argmax(standardized))],
        "significant_effects": sorted(key for key, margin in zip(family, beyond, strict=True) if margin > 0),
    }


def analyze_mediation(
    data: Dataset,
    mediator_rows: Sequence[Mapping[str, Any]],
    process_references: tuple[str, ...],
    covariate_references: tuple[str, ...],
    config: Mapping[str, Any],
    deadline: Deadline,
) -> dict[str, Any]:
    """Estimate separate product-of-coefficients associations using only aligned prior-period mediators.

    Each bootstrap draw resamples whole hospitals and refits numeric preprocessing with the full-sample categorical encoding.
    ``interval`` of an effect is its separate percentile interval. ``joint`` holds the test of all indirect effects through PSI-90 at once (``joint_test``),
    which decides H3. ``joint_exploratory`` holds the same test through PSI-13 on its own draws. It names no hypothesis and never decides H3.
    This function neither imports the model selector nor returns predictors.
    """
    deadline.check()
    catalog = {feature.reference: feature for feature in data.features}
    references = (*process_references, *covariate_references)
    if not process_references or len(set(references)) != len(references) or not set(references).issubset(catalog):
        raise ModelError("mediation requires distinct registered process and covariate references")
    features = tuple(catalog[reference] for reference in references)
    outcomes = {row["spine_key"]: row for row in data.rows}
    aligned: dict[str, dict[str, float]] = {name: {} for name in MEDIATORS}
    missing = dict.fromkeys(MEDIATORS, 0)
    seen: set[tuple[str, str]] = set()
    for row in mediator_rows:
        deadline.check()
        name, key = row.get("measure"), row.get("spine_key")
        if name not in MEDIATORS or not isinstance(key, str):
            raise ModelError("mediator input contains another measure or a missing key")
        identity = key, name
        if identity in seen:
            raise ModelError("duplicate mediator hospital-window and measure")
        seen.add(identity)
        if key not in outcomes:
            continue
        value = row.get("value_number")
        if row.get("alignment_status") != "aligned" or not isinstance(value, int | float) or isinstance(value, bool) or not math.isfinite(value):
            missing[name] += 1
            continue
        if _period_end(row.get("period_end")) >= date(outcomes[key]["window_year"], 1, 1):
            raise ModelError("mediator period must end before the outcome window")
        aligned[name][key] = float(value)
    results: dict[str, Any] = {}
    drawn: dict[str, list[list[float]]] = {name: [] for name in MEDIATORS}
    exposures = tuple(catalog[reference] for reference in process_references)
    settings = config["bootstrap"]["mediation"]
    for name in MEDIATORS:
        deadline.check()
        selected = tuple(row for row in data.rows if row["spine_key"] in aligned[name])
        excluded = len(data.rows) - len(selected)
        if not selected:
            results[name] = {"status": "not_run", "reason": "no aligned finite mediator values", "included_rows": 0, "excluded_rows": excluded}
            continue
        mediator = np.asarray([aligned[name][row["spine_key"]] for row in selected], dtype=np.float64)
        batch = FeatureBatch.from_records(selected, features)
        outcome = np.asarray([row[data.label] for row in selected], dtype=np.float64)
        # The analysis plan's half-missing rule drops a process exposure on the aligned sample, as in the main models; nothing is imputed for it.
        # It is recorded before any fit so that a control that cannot be estimated still reports which exposures were over half missing.
        survivors, _ = select_by_missing(missing_masks(batch, exposures), exposures)
        kept = tuple(reference for reference in process_references if reference in survivors)
        dropped = [reference for reference in process_references if reference not in survivors]
        fitted = tuple(feature for feature in features if feature.reference not in dropped)
        try:
            # The forced covariates are fitted first, so a control that cannot be estimated is named even when no exposure survives.
            encoding = FoldPreprocessor(fitted, forced=covariate_references).fit(batch)
            if not kept:
                raise NotEstimable("no process exposure survives the half-missing threshold in the mediation sample: " + ", ".join(dropped))
            batch = batch.encode_categories(encoding.categories_)
            effects = _products(batch, fitted, kept, covariate_references, outcome, mediator, None, encoding)
        except (NotEstimable, np.linalg.LinAlgError) as error:
            results[name] = {
                "status": "not_estimable",
                "reason": str(error),
                "dropped_exposures": dropped,
                "included_rows": len(selected),
                "excluded_rows": excluded,
            }
            continue
        seed = seed_for(config["master_seed"], data.hai_type, "mediation_" + name)
        valid = drawn[name]
        invalid = 0
        draws_with_dropped_covariate_columns = 0
        budget = deadline.within(config["budgets"]["bootstrap_seconds"])
        for positions in hospital_resamples(tuple(row["ccn"] for row in selected), settings["draws"], seed):
            budget.check()
            sample = batch.subset(positions)
            dropped_columns: list[str] = []
            try:
                replicate = _products(sample, fitted, kept, covariate_references, outcome[positions], mediator[positions], positions, encoding, dropped_columns)
                if set(replicate) != set(effects):
                    raise NotEstimable("bootstrap process contrast identity changed")
            except (NotEstimable, np.linalg.LinAlgError):
                invalid += 1
                continue
            finally:
                draws_with_dropped_covariate_columns += bool(dropped_columns)
            valid.append([replicate[key]["indirect_effect"] for key in effects])
        budget.check()
        confidence = float(settings["confidence_level"])
        tail = (1 - confidence) / 2
        for place, key in enumerate(effects):
            separate = [values[place] for values in valid]
            effects[key]["interval"] = np.quantile(separate, [tail, 1 - tail], method="linear").tolist() if len(separate) >= 2 else None
        results[name] = {
            "status": "fitted" if settings["draws"] - invalid >= 2 else "not_estimable",
            "reason": "" if settings["draws"] - invalid >= 2 else "fewer than two estimable bootstrap resamples",
            "interpretation": "associational",
            "effect_unit": "original_numeric_exposure_unit_or_categorical_contrast",
            "included_rows": len(selected),
            "excluded_rows": excluded,
            "dropped_exposures": dropped,
            "invalid_mediator_rows": missing[name],
            "effects": effects,
            "bootstrap": {
                "draws": settings["draws"],
                "valid_draws": settings["draws"] - invalid,
                "invalid_draws": invalid,
                "draws_with_dropped_covariate_columns": draws_with_dropped_covariate_columns,
                "seed": seed,
                "unit": "hospital",
                "paired": True,
                "generator": "numpy.random.default_rng",
                "interval_method": "percentile",
                "confidence_level": confidence,
            },
        }
    deadline.check()
    joint = {name: joint_test(name, results[name], drawn[name], exposures, settings["draws"], float(settings["confidence_level"])) for name in MEDIATORS}
    return {"hai_type": data.hai_type, "mediators": results, "joint": joint[H3_MEDIATOR], "joint_exploratory": joint["PSI_13"]}
