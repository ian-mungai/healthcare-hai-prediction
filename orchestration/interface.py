"""Version 2 caller identity and fixed launch selection for the host broker.

Requests identify their DAG run and task without supplying datasets or overriding a launch specification.
A silver pin request may also name the committed producer run whose silver it pins.
Repeating a request returns the same handle. Reusing its key with different caller identity is refused.

It also holds the one rule that names the Glue databases and the Athena workgroup of a set of this project, because Airflow, every job and the commands of
``scripts`` can import this module. An account holds each of these names once in a region. ``config/lakehouse/athena_mirror.json`` and
``config/metadata/ingestion`` hold the short names, for example ``gold`` and ``hai_mirror``. ``glue_name_format`` gives the form of a set,
``<project>_%s_<environment>``, which puts the short name in the place of ``%s``. The renderers pass it to the stacks as the input ``glue_name_format``, and the
stacks pass it to the containers as ``HAI_GLUE_NAME_FORMAT``. A set that was made with the short names keeps them (``GLUE_SHORT_NAMES=true`` in ``.env``): it
has no such input and no such variable.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

MODES = ("fixture", "publish_fixture", "real")
GLUE_NAME_VARIABLE = "HAI_GLUE_NAME_FORMAT"
GLUE_NAME_INPUT = "glue_name_format"
PLACE = "%s"


def glue_name_format(project: str, environment: str) -> str:
    """The form of the Glue and Athena names of a set."""
    return f"{project}_{PLACE}_{environment}"


def glue_name(short: str, environ: Mapping[str, str] | None = None) -> str:
    """The name that this set gives the Glue database or the workgroup with the committed name ``short``."""
    form = (os.environ if environ is None else environ).get(GLUE_NAME_VARIABLE, PLACE)
    if form.count(PLACE) != 1:
        raise ValueError(f"{GLUE_NAME_VARIABLE} must hold {PLACE} once")
    return form.replace(PLACE, short)


def rendered_glue_names(inputs: Path) -> dict[str, str]:
    """The setting of ``glue_name`` for a command on the owner's computer: the shell's own, else the one in the rendered inputs of the IAM stack."""
    if GLUE_NAME_VARIABLE in os.environ:
        return {GLUE_NAME_VARIABLE: os.environ[GLUE_NAME_VARIABLE]}
    rendered = json.loads(inputs.read_text(encoding="utf-8")) if inputs.is_file() else {}
    return {GLUE_NAME_VARIABLE: str(rendered[GLUE_NAME_INPUT])} if GLUE_NAME_INPUT in rendered else {}


class SubmissionRefused(Exception):
    """The request is malformed, names an unknown template or a mode the template does not support."""


class State(StrEnum):
    """A submission's state, read from its ledger lines."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    NO_OP = "no_op"
    FAILED_CLOSED = "failed_closed"


@dataclass(frozen=True)
class SubmissionRequest:
    """What a caller may send: nothing that changes the launch specification."""

    template: str
    run_id: str
    mode: str
    attempt: int
    dag_id: str
    task_id: str
    dag_run_id: str
    input_run_id: str | None = None
    target: str | None = None
    training: dict[str, Any] | None = None
    publisher: dict[str, Any] | None = None

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> SubmissionRequest:
        """Recover a v2 caller request from its validated persisted fields."""
        if record.get("request_version") != 2:
            raise SubmissionRefused("request version 2 with caller identity is required")
        if "target" in record and record["target"] not in ("auto", "docker"):
            raise SubmissionRefused("target must be auto or docker")
        try:
            return cls(
                record["template"],
                record["run_id"],
                record["mode"],
                record["attempt"],
                record["dag_id"],
                record["task_id"],
                record["dag_run_id"],
                record.get("input_run_id"),
                record.get("target"),
                record.get("training"),
                record.get("publisher"),
            )
        except KeyError:
            raise SubmissionRefused("request version 2 is missing caller identity") from None

    def identity(self) -> dict[str, str]:
        """Return the three caller identifiers carried by this request."""
        return {"dag_id": self.dag_id, "task_id": self.task_id, "dag_run_id": self.dag_run_id}

    @property
    def submission_id(self) -> str:
        """The idempotency key: one launch per template, run, mode and attempt."""
        key = f"{self.run_id}:{self.template}:{self.mode}:{self.attempt}"
        return f"{key}:{self.input_run_id}" if self.input_run_id is not None else key

    @property
    def container_name(self) -> str:
        """The deterministic container name, so a second create of one submission fails instead of duplicating it."""
        return f"hai-{self.run_id}-{self.template}-{self.attempt}"

    def as_dict(self) -> dict[str, Any]:
        """The request as the submission request schema reads it."""
        body: dict[str, Any] = {
            "request_version": 2,
            "template": self.template,
            "run_id": self.run_id,
            "mode": self.mode,
            "attempt": self.attempt,
            **self.identity(),
        }
        if self.input_run_id is not None:
            body["input_run_id"] = self.input_run_id
        if self.target is not None:
            body["target"] = self.target
        if self.training is not None:
            body["training"] = dict(self.training)
        if self.publisher is not None:
            body["publisher"] = dict(self.publisher)
        return body


@dataclass(frozen=True)
class Handle:
    """What submit returns; the same request always returns an equal handle."""

    submission_id: str
    container_name: str


@dataclass(frozen=True)
class Status:
    """A submission's state with its exit code and record, once finished."""

    handle: Handle
    state: State
    exit_code: int | None
    record_path: str | None
    execution: dict[str, Any] | None = None


class Submissions(Protocol):
    """The five operations a task may call."""

    def submit(self, request: SubmissionRequest) -> Handle:
        """Write the intent, then launch once; a repeated request returns the existing handle."""
        ...

    def status(self, handle: Handle) -> Status:
        """The submission's current state from the ledger."""
        ...

    def cancel(self, handle: Handle) -> Status:
        """Stop the submission's container with its template's signal and grace period; a finished one is unchanged."""
        ...

    def logs(self, handle: Handle, tail: int = 200) -> str:
        """The last ``tail`` lines of the container's output, with secrets redacted."""
        ...

    def record(self, handle: Handle) -> dict[str, Any]:
        """The submission's finished ledger line; refused while it has not finished."""
        ...
