"""The words of the Streamlit page, kept apart from Streamlit so the cases can check them.

The page claims no model performance: it shows only what the API returned for the hospital-window, with the model version the API gave.
"""

from __future__ import annotations

from dataclasses import dataclass

from scripts.streamlit_app.client import CCN_PATTERN, MAX_WAIT_SECONDS, YEAR_MAX, YEAR_MIN, Failure, Prediction
from scripts.streamlit_app.ops import Reading, Row, utc

TITLE = "HAI prediction demonstration"

LIMITS: tuple[str, ...] = (
    "This is a portfolio demonstration on public data. It is not clinical guidance and not a clinical validation.",
    "Do not use a prediction for any care or safety decision. The page holds no patient data.",
    "The hospital data come from public Centers for Medicare & Medicaid Services (CMS) hospital reports.",
)

INTRO = (
    "The page asks the model API for the predicted standardized infection ratio (SIR) of one hospital in one year window. "
    "An SIR is the number of infections a hospital reports divided by the number expected from national baseline data for hospitals like it. "
    "The page does not show how well the model performs. It shows only what the API returns for the hospital-window you enter."
)

TABS = ("Prediction", "Operations")

CCN_HELP = "Enter the six character CMS Certification Number (CCN) of the hospital, letters and digits only."


@dataclass(frozen=True)
class Notice:
    level: str
    title: str
    text: str


def seconds(value: float) -> str:
    return f"{str(value).removesuffix('.0')} second" + ("" if value == 1 else "s")


def retry_hint(wait: float | None) -> str:
    """The wait that the API asked for. The client cuts it to the longest wait, so that one is a lower limit."""
    if wait is None:
        return "Try again later."
    return f"Try again in {'at least ' if wait >= MAX_WAIT_SECONDS else ''}{seconds(wait)}."


def notice(failure: Failure) -> Notice:
    """The visible notice for one failure. Every kind has its own title, and the request id is there for the owner's log search."""
    status = failure.status
    reference = f" Request id: {failure.request_id}." if failure.request_id else ""
    kinds = {
        "unauthorized": (
            "error",
            "The API refused the app's key",
            f"The API answered {status}. The key this app holds is missing, wrong or retired. Ask the owner to check the app's key. Nothing was predicted.",
        ),
        "too_large": (
            "error",
            "The request was too large",
            f"The API answered {status}: the request was over its size limit. The page sends only three short fields, so report this. Nothing was predicted.",
        ),
        "rate_limited": (
            "warning",
            "Too many requests",
            f"The API answered {status}: this app is over its request rate. {retry_hint(failure.retry_after)}",
        ),
        "unavailable": (
            "warning",
            "The API cannot serve the request now",
            f"The API answered {status}. This infection type may have no deployed model yet, the feature store may be loading or the service may be busy. "
            f"{retry_hint(failure.retry_after)}",
        ),
        "timeout": (
            "error",
            "The API did not answer in time",
            f"The API did not answer within {seconds(failure.deadline_seconds)}. The page shows no prediction. Try again later.",
        ),
        "unreachable": (
            "error",
            "No usable connection to the API",
            "The page could not open a connection to the model API, or the connection gave no usable answer. Check that the API service is running. "
            "The page shows no prediction.",
        ),
        "not_found": (
            "warning",
            "No data for this hospital and year",
            f"The API answered {status}: its online store holds no row for this hospital-window. Check the CCN and the year.",
        ),
        "invalid_request": (
            "error",
            "The API refused the request",
            f"The API answered {status}: the request was not valid. Check the CCN and the year.",
        ),
        "bad_answer": (
            "error",
            "The answer could not be used",
            "The API answered, but not in the documented form, so the page shows nothing from it.",
        ),
    }
    level, title, text = kinds.get(
        failure.kind, ("error", "Unexpected answer from the API", f"The API answered with status {status}. The page shows no prediction.")
    )
    return Notice(level, title, text + reference)


def value_text(prediction: Prediction) -> str:
    """The ratio to three decimals, with words that say so. A ratio that is not zero but would read as zero is given by its bounds."""
    rounded = f"{prediction.value:z.3f}"
    if prediction.value and rounded == "0.000":
        return "above 0, under 0.001" if prediction.value > 0 else "under 0, above -0.001"
    return f"{rounded} (rounded to three decimals)"


def prediction_lines(prediction: Prediction) -> list[str]:
    """The lines under the prediction: the model version the API returned first, then which model answered and the data date."""
    answered = f"Answered by the {prediction.served_by} model" + (" (fell back from the canary model)" if prediction.fallback else "")
    return [
        f"Predicted standardized infection ratio: {value_text(prediction)}",
        f"Model version: {prediction.model_version}",
        answered,
        f"HAI type: {prediction.hai_type}, hospital (CCN): {prediction.ccn}, window year: {prediction.window_year}",
        f"Features as of: {prediction.features_as_of}",
        f"Feature schema hash (first 12 characters): {prediction.feature_schema_sha256[:12]}",
        f"Request id: {prediction.request_id}",
    ]


def input_problem(ccn: str, window_year: int) -> str | None:
    """The reason the input cannot be sent, or None. The API checks again."""
    if not CCN_PATTERN.fullmatch(ccn):
        return CCN_HELP
    if not YEAR_MIN <= window_year <= YEAR_MAX:
        return f"The window year must be from {YEAR_MIN} to {YEAR_MAX}."
    return None


def reading_line(reading: Reading) -> str:
    """The line above the operational state: when it was read and how to read it."""
    return (
        f"Read at {utc(reading.at)}. The source is Prometheus. A value that is missing, old or unreadable is unknown. "
        "Shares, sizes, seconds and times are cut, not rounded up. This list gives no overall verdict."
    )


def table(rows: tuple[Row, ...]) -> list[dict[str, str]]:
    return [{"Name": row.name, "State": row.state, "Detail": row.detail} for row in rows]
