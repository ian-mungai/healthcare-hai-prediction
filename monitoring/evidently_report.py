"""The only module that imports Evidently: one dataset drift report over two frames, read back as one result per feature.

The report is Evidently's ``DataDriftPreset`` from its ``legacy`` namespace, whose result layout (``drift_by_columns``) is documented and stable in the pinned
release. It gets one numeric and one categorical test of this module, so the report, its HTML and the drift record give one verdict. A feature drifted when
both of these hold:

- the test (Kolmogorov-Smirnov or chi-square, Evidently's own functions) says that the difference is more than chance;
- the size of the change reaches the configured size. For numbers it is the Wasserstein distance over the reference's standard deviation. Evidently's own
  measure divides by at least 0.001, so it understates every change of a feature with a smaller deviation. A reference that holds one value only has no
  deviation: the size is then the share of the current rows with another value, and it is named so. For categories it is Evidently's Jensen-Shannon distance.

An infinity is no value. Evidently drops it only from a column that also holds a missing value, so the infinities become missing values before the report.

With thousands of rows the test alone rejects a very small change, and with a hundred rows the size alone is large by chance. Evidently adds up categories in
the order of a set, and the order of a set of texts differs between two processes. The categories are therefore numbered in their sorted order first, so a
rerun gives the same digits.
"""

from __future__ import annotations

import importlib
import importlib.metadata
from collections.abc import Callable, Mapping, Sequence
from typing import Any


class DependencyMissing(Exception):
    """A package the report needs is not installed in this environment."""


def ensure() -> None:
    """Fail with the missing package's name before any data is read into memory."""
    try:
        importlib.import_module("pandas")
        importlib.import_module("evidently.legacy.report")
    except ImportError as error:
        raise DependencyMissing(f"a package the report needs is not installed in this environment: {error}") from None


CHANGED_ROWS = "share of changed rows"


def finite(frame: Any, numerical: Sequence[str]) -> Any:
    """A copy of ``frame`` whose ``numerical`` columns are floating-point numbers with a missing value in place of each infinity."""
    infinity = float("inf")
    return frame.assign(**{name: frame[name].astype(float).replace([infinity, -infinity], float("nan")) for name in numerical})


def changed_rows(reference: Any, current: Any) -> float:
    """The share of the current rows whose value is not the one value of the reference."""
    return float((current != reference.iloc[0]).mean())


def deviations(reference: Any, current: Any) -> float:
    """The Wasserstein distance over the reference's standard deviation."""
    distance = importlib.import_module("scipy.stats").wasserstein_distance(reference, current)
    return float(distance / reference.std(ddof=0))


def combined_test(kind: str, config: Mapping[str, Any], measured: dict[str, dict[str, Any]], one_value: bool = False) -> Any:
    """An Evidently test for the ``kind`` of column (``numerical`` or ``categorical``): its score is the configured test's, and it detects a drift when that
    test rejects and the size of the change reaches the configured size. ``one_value`` is for a number whose reference holds one value only. Each call leaves
    the names and the size under the column's name in ``measured``."""
    registry = importlib.import_module("evidently.legacy.calculations.stattests.registry")
    column_type = importlib.import_module("evidently.legacy.core").ColumnType(kind[:3])
    prefix = "numeric" if kind == "numerical" else "categorical"
    test = registry.get_registered_stattest(config[f"{prefix}_test"], column_type)
    measure = registry.get_registered_stattest(config[f"{prefix}_size_measure"], column_type)
    named = CHANGED_ROWS if one_value else measure.display_name
    limit = float(config["size_threshold"])

    def compare(reference: Any, current: Any, feature_type: Any, threshold: float) -> tuple[float, bool]:
        name = str(reference.name)
        numbers: dict[Any, int] = {}
        if kind == "numerical":
            size = (changed_rows if one_value else deviations)(reference, current)
        else:
            numbers = {value: number for number, value in enumerate(sorted({*reference.unique(), *current.unique()}, key=str))}
            reference, current = reference.map(numbers).astype(int), current.map(numbers).astype(int)
            size = float(measure.func(reference, current, feature_type, limit)[0])
        # A category on its own on both sides leaves the chi-square test without a degree of freedom, and its score is then no number: nothing changed.
        alone = len(numbers) == 1
        score, rejects = (1.0, False) if alone else test.func(reference, current, feature_type, threshold)
        measured[name] = {"test": test.display_name, "size_measure": named, "size_threshold": limit, "size": size}
        return float(score), bool(rejects) and size >= limit

    combined = registry.StatTest(
        name=f"hai_{'one_value' if one_value else prefix}_drift",
        display_name=f"{test.display_name}, and {named} >= {limit:g}",
        allowed_feature_types=[column_type],
    )
    registry.register_stattest(combined, compare)
    return combined


def run(
    reference: Any,
    current: Any,
    numerical: Sequence[str],
    categorical: Sequence[str],
    config: Mapping[str, Any],
    on_report: Callable[[Any], None] | None = None,
) -> tuple[str, dict[str, dict[str, Any]]]:
    """Return the Evidently version and, for each feature, its column type, the name, threshold and result of its test and of the size of its change, and its
    drift flag. ``on_report`` gets the finished report, for a caller that saves its HTML or adds it to a workspace."""
    try:
        preset = importlib.import_module("evidently.legacy.metric_preset").DataDriftPreset
        mapping = importlib.import_module("evidently.legacy.pipeline.column_mapping").ColumnMapping
        report_class = importlib.import_module("evidently.legacy.report").Report
        version = importlib.metadata.version("evidently")
    except (ImportError, importlib.metadata.PackageNotFoundError) as error:
        raise DependencyMissing(f"evidently is not installed in this environment: {error}") from None
    measured: dict[str, dict[str, Any]] = {}
    reference, current = finite(reference, numerical), finite(current, numerical)
    of_one_value = [name for name in numerical if reference[name].nunique() == 1]
    report = report_class(
        metrics=[
            preset(
                columns=[*numerical, *categorical],
                drift_share=float(config["drift_share"]),
                per_column_stattest=dict.fromkeys(of_one_value, combined_test("numerical", config, measured, one_value=True)),
                num_stattest=combined_test("numerical", config, measured),
                cat_stattest=combined_test("categorical", config, measured),
                per_column_stattest_threshold=dict.fromkeys(of_one_value, float(config["test_threshold"])),
                num_stattest_threshold=float(config["test_threshold"]),
                cat_stattest_threshold=float(config["test_threshold"]),
            )
        ]
    )
    report.run(
        reference_data=reference, current_data=current, column_mapping=mapping(numerical_features=list(numerical), categorical_features=list(categorical))
    )
    if on_report is not None:
        on_report(report)
    tables = [item["result"]["drift_by_columns"] for item in report.as_dict()["metrics"] if "drift_by_columns" in item["result"]]
    if len(tables) != 1:
        raise RuntimeError(f"the report holds {len(tables)} drift tables, expected one")
    found: dict[str, dict[str, Any]] = {}
    for name, entry in tables[0].items():
        found[name] = {
            "column_type": "numerical" if name in numerical else "categorical",
            "threshold": float(entry["stattest_threshold"]),
            "score": float(entry["drift_score"]),
            "drifted": bool(entry["drift_detected"]),
            **measured[name],
        }
    return version, found
