"""A refusal that names itself by a short fixed code, for the not-estimable results that the run records beside their reason text."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from scripts.training.models.common import NotEstimable


class Refusal(NotEstimable):
    """The sample cannot identify the requested parameters; ``code`` is the fixed name of the refusal, which the run logs as a tag.

    ``record`` holds the finite diagnostics behind the refusal. A model slot keeps them in its details.
    """

    def __init__(self, message: str, code: str, record: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.record = dict(record or {})
