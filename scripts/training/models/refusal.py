"""A refusal that names itself by a short fixed code, for the not-estimable results that the run records beside their reason text."""

from __future__ import annotations

from scripts.training.models.common import NotEstimable


class Refusal(NotEstimable):
    """The sample cannot identify the requested parameters; ``code`` is the fixed name of the refusal, which the run logs as a tag."""

    def __init__(self, message: str, code: str) -> None:
        super().__init__(message)
        self.code = code
