"""The MLflow model registry calls of the promotion check: find or create a registered model and one version per source run, and read the champion alias.

A create is sent once and never resent. Before ``create_model_version`` the call writes a pending marker, a registered model tag ``pending_create.<identity>``
whose value is the step key. The same identity travels in the create as the version tag ``create_identity``. A later try that finds a marker for its step key
searches the versions for that identity and adopts the one it finds. When it finds none, it creates nothing and fails with ``pending_create``.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from scripts.training.mlflow_alias_read import INVALID, missing_alias_message
from scripts.training.run_tracking import TrackingError

PENDING = "pending_create."
CHAMPION_ALIAS = "production"
RESULT_TAG = "promotion_result"  # on a judged version: the whole result of its promotion check, one tag of canonical JSON (``result_text``)
NO_CHAMPION = "none"
VERSION_NUMBER = r"[1-9][0-9]{0,18}"
RESULT_FORMS = {"verdict": r"[a-z][a-z0-9_:,]*", "champion": rf"{NO_CHAMPION}|{VERSION_NUMBER}", "comparison_sha256": r"[a-f0-9]{64}"}
PASS_FORMS = {"pass": VERSION_NUMBER, "pass_baseline": NO_CHAMPION}  # the only champion of each passing verdict of ``promotion.REFERENCES``
CHALLENGER_ALIAS = "challenger"


class RegistryStore(Protocol):
    """The MLflow client calls this module makes."""

    def get_registered_model(self, name: str) -> Any: ...

    def create_registered_model(self, name: str) -> Any: ...

    def search_model_versions(self, filter_string: str = "") -> Sequence[Any]: ...

    def create_model_version(self, name: str, source: str, run_id: str | None = None, tags: dict[str, str] | None = None) -> Any: ...

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None: ...

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None: ...

    def get_model_version_by_alias(self, name: str, alias: str) -> Any: ...

    def set_registered_model_tag(self, name: str, key: str, value: str) -> None: ...

    def delete_registered_model_tag(self, name: str, key: str) -> None: ...


def contradicts(verdict: str, champion: str) -> bool:
    """Whether a passing verdict stands beside a champion it cannot have: ``pass`` needs the version it beat and ``pass_baseline`` needs ``none``."""
    return verdict in PASS_FORMS and not re.fullmatch(PASS_FORMS[verdict], champion)


def result_text(verdict: str, champion: str | None, comparison: bytes) -> str:
    """The result of a promotion check as its one tag holds it: the verdict, the version it was computed against and the hash of the comparison record. One tag
    is written in one call, so a verdict never stands beside the champion of another check. A passing verdict with the wrong champion is refused."""
    if contradicts(verdict, champion or NO_CHAMPION):
        raise TrackingError("promotion_result_contradicts", f"the verdict {verdict} cannot stand beside the champion {champion or NO_CHAMPION}")
    document = {"verdict": verdict, "champion": champion or NO_CHAMPION, "comparison_sha256": hashlib.sha256(comparison).hexdigest()}
    return json.dumps(document, sort_keys=True, separators=(",", ":"))


def result_of(version: Any) -> tuple[str, str] | None:
    """The verdict of a version and the champion it was computed against, or None when the version holds no result that ``result_text`` writes."""
    text = dict(getattr(version, "tags", {}) or {}).get(RESULT_TAG)
    try:
        document = json.loads(text) if isinstance(text, str) else None
    except ValueError:
        return None
    if not isinstance(document, dict) or set(document) != set(RESULT_FORMS) or json.dumps(document, sort_keys=True, separators=(",", ":")) != text:
        return None
    if any(not isinstance(document[key], str) or not re.fullmatch(form, document[key]) for key, form in RESULT_FORMS.items()):
        return None
    if contradicts(document["verdict"], document["champion"]):
        return None
    return document["verdict"], document["champion"]


def absent(error: Exception) -> bool:
    """Tell a missing registry entity from any other failure by MLflow's error code."""
    return getattr(error, "error_code", "") == "RESOURCE_DOES_NOT_EXIST"


def alias_unset(error: Exception, alias: str) -> bool:
    """Tell the answer for an alias that is not set on an existing registered model from any other failure.

    MLflow 3.18.0 answers HTTP 400 with the code ``INVALID_PARAMETER_VALUE`` and the message ``Registered model alias <alias> not found.``. The REST client
    keeps the code as a prefix of the message. Another message with the same code (an invalid alias name) is a failure.
    """
    message = missing_alias_message(alias)
    return getattr(error, "error_code", "") == INVALID and getattr(error, "message", "") in {message, f"{INVALID}: {message}"}


def ensure_model(store: RegistryStore, name: str) -> Any:
    """Return the registered model, creating it once when it does not exist."""
    try:
        return store.get_registered_model(name)
    except Exception as error:
        if not absent(error):
            raise
    try:
        return store.create_registered_model(name)
    except Exception as error:
        if "already exists" not in str(error).lower() and getattr(error, "error_code", "") != "RESOURCE_ALREADY_EXISTS":
            raise
        return store.get_registered_model(name)


def versions_of(store: RegistryStore, name: str) -> list[Any]:
    """Return every version of a registered model."""
    return list(store.search_model_versions(f"name='{name}'"))


def champion(store: RegistryStore, name: str) -> Any | None:
    """Return the version the ``production`` alias names, or None when the registered model does not exist or the alias is not set."""
    try:
        return store.get_model_version_by_alias(name, CHAMPION_ALIAS)
    except Exception as error:
        if absent(error) or alias_unset(error, CHAMPION_ALIAS):
            return None
        raise


def register(store: RegistryStore, name: str, source_run: str, step_key: str, tags: Mapping[str, str]) -> Any:
    """Return the one version of a source run, creating it once under a pending marker; a version with another bundle hash fails."""
    model = ensure_model(store, name)
    found = [version for version in versions_of(store, name) if version.run_id == source_run]
    markers = {key: value for key, value in dict(getattr(model, "tags", {}) or {}).items() if key.startswith(PENDING) and value == step_key}
    if len(found) > 1:
        raise TrackingError("model_version_conflict", f"{len(found)} versions of {name} come from the run {source_run}")
    if found:
        if found[0].tags.get("bundle_sha256") != tags["bundle_sha256"]:
            raise TrackingError("model_version_conflict", f"version {found[0].version} of {name} carries another bundle hash")
        for key in markers:
            store.delete_registered_model_tag(name, key)
        return found[0]
    if markers:
        identity = next(iter(markers)).removeprefix(PENDING)
        raise TrackingError("pending_create", f"an earlier create of {name} for {step_key} has no version yet (identity {identity}), so nothing was created")
    identity = uuid.uuid4().hex
    marker = PENDING + identity
    store.set_registered_model_tag(name, marker, step_key)
    version = store.create_model_version(name, f"runs:/{source_run}/model", run_id=source_run, tags={**tags, "create_identity": identity})
    store.delete_registered_model_tag(name, marker)
    return version
