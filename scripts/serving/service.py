"""The model API's core: authenticate, limit, validate, route, read features under the serving contract, predict and record.

It knows no web framework. The FastAPI adapter (``api.py``) passes the key header, the request id header and the parsed body here and sends the reply
back. One process holds, for each HAI type, the stable model and at most one canary model. Each version has its own state, so a version that fails to
load or keeps failing affects only itself. A canary that fails three requests in a row is ejected until the next deployment. Its requests fall back to
the stable model, and the row records both versions.

No request reads a deployment record or loads a model: the caller runs ``refresh`` in a thread of its own, again and again while the process serves
(main.py), so a new deployment is taken without traffic. A pass loads one model at a time while the last good deployment answers. The new deployment replaces
it when the loads ended, also when one failed: that version is ``failed`` and the next pass tries it again. A request and a pass share no lock, so no request
waits for a load.

The first load of every version (the stable and the canary model of every served type) can run after the web server started: ``defer_first_load``
leaves the constructor without a load. The service is first ready when a pass read the record of every listed type, at least one type has a deployment and
the stable model of every deployed type is loaded. A type without a deployment holds no other type back: its predictions are refused with ``no_deployment``
and each pass reads its record again. Until the first readiness, /v1/live answers 200, /v1/health answers 503, and every prediction is refused at once
with ``starting``, for every type and between the passes as well. /v1/live fails (503) in three cases only, so that the container is replaced: at any time,
a refresh pass that outlives ``first_load_seconds``; and before the first readiness, a stable model that did not load, when a pass ended, and a deployment
record that cannot be read or parsed for longer than ``dependency_seconds``, also while a pass loads the model of another type (one failed read is retried,
and the error type is in /v1/health). A service with no deployment record stays live and not ready, as it waits for the first deployment. The first
readiness logs one "model API ready" line with the stable version of every type, or ``no deployment``, because the container health check sees only
/v1/live.
"""

from __future__ import annotations

import logging
import math
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, Literal, Protocol

from scripts.features import serving_contract_client as contract
from scripts.serving import canary
from scripts.serving.keys import KeyRing
from scripts.serving.limiter import RateLimiter
from scripts.serving.manifests import ManifestStore
from scripts.serving.metrics import Metrics
from scripts.serving.predictions import RETRY_AFTER_SECONDS, BufferFull, PredictionBuffer

LOG = logging.getLogger(__name__)
SAFE_REQUEST_ID = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
FIELDS = frozenset(("hai_type", "ccn", "window_year"))
Model = Callable[[Mapping[str, Any]], float]


@dataclass(frozen=True)
class LoadedModel:
    version: str
    references: tuple[str, ...]
    schema_hash: str
    predict: Model
    feature_set: str = ""


class ModelLoader(Protocol):
    def load(self, hai_type: str, version: str) -> LoadedModel: ...

    def release(self, model: LoadedModel) -> None: ...


@dataclass(frozen=True)
class Reply:
    status: int
    body: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Admitted:
    """A request whose key was accepted and whose rate limit was taken. It carries the key identifier and the time the request started."""

    key_id: str
    started: float


@dataclass
class Slot:
    version: str
    model: LoadedModel | None
    state: Literal["loaded", "failed", "ejected"]
    failures: int = 0
    reason: str = ""  # the type of the error that made a load fail, never its text


@dataclass(frozen=True)
class Active:
    deployment: canary.Deployment
    token: str
    stable: Slot
    candidate: Slot | None


def describe(error: contract.ServingError) -> str:
    """The cause of a refusal for a log line: ``" cause=<error type or Redis step>"`` when a store call failed, otherwise nothing."""
    return "" if error.cause is None else f" cause={error.cause}"


def refusal(status: int, error: str, **extra: Any) -> Reply:
    return Reply(status, {"error": error, **extra})


class ModelService:
    def __init__(
        self,
        *,
        keys: KeyRing,
        limiter: RateLimiter,
        read_marker: contract.MarkerReader,
        read_features: contract.FeatureReader,
        manifests: ManifestStore,
        loader: ModelLoader,
        buffer: PredictionBuffer,
        clock: Callable[[], float],
        new_id: Callable[[], str],
        hai_types: Sequence[str],
        failure_limit: int,
        metrics: Metrics | None = None,
        wall: Callable[[], float] = time.time,
        set_readers: contract.SetReaders | None = None,
        defer_first_load: bool = False,
        first_load_seconds: float = 1800.0,
        dependency_seconds: float = 300.0,
    ) -> None:
        self.keys, self.limiter, self.buffer = keys, limiter, buffer
        self.metrics = metrics if metrics is not None else Metrics()
        self._read_marker, self._read_features, self._set_readers = read_marker, read_features, set_readers
        self._manifests, self._loader, self._clock, self._new_id = manifests, loader, clock, new_id
        self._wall = wall  # the epoch clock a canary's expiry is read against; ``clock`` is monotonic and has no date
        self._hai_types, self._failure_limit = tuple(hai_types), failure_limit
        self._active: dict[str, Active] = {}
        self._refresh_lock = threading.Lock()  # one pass, and so one model load, at a time
        self._failures_lock = threading.Lock()
        self._stopped = threading.Event()
        self._first_load_seconds, self._dependency_seconds, self._created = first_load_seconds, dependency_seconds, clock()
        self._deferred = defer_first_load
        self._first_pass_done, self._ever_ready, self._refreshing, self._pass_started = False, False, False, clock()
        self._record_errors: dict[str, tuple[str, float]] = {}  # the error type of a deployment record that cannot be read, and when the errors began
        if not defer_first_load:
            self.refresh()

    def deployment(self, hai_type: str) -> canary.Deployment:
        return self._active[hai_type].deployment

    def stop(self) -> None:
        """End the refresh passes: the load that runs ends, no other begins and a deployment whose models are not all loaded is not taken."""
        self._stopped.set()

    def refresh(self) -> None:
        """Read each active deployment and load or release models to match. A record that cannot be read or parsed leaves the last good deployment serving.

        A pass is not the first readiness: ``ready`` and the liveness route tell the result."""
        with self._refresh_lock:
            self._pass_started = self._clock()
            self._refreshing = True
            try:
                for hai_type in self._hai_types:
                    if self._stopped.is_set():
                        break
                    try:
                        self._refresh_one(hai_type)
                        self._record_errors.pop(hai_type, None)
                    except Exception as error:
                        self._record_errors[hai_type] = (type(error).__name__, self._record_errors.get(hai_type, ("", self._clock()))[1])
                        LOG.warning("deployment refresh failed for %s (%s); the last good deployment keeps serving", hai_type, type(error).__name__)
            finally:
                self._refreshing = False
                self._first_pass_done = True
                every_record_read = not self._stopped.is_set() and not self._record_errors
                if not self._ever_ready and every_record_read and self._stables_loaded():
                    self._ever_ready = True
                    versions = {hai_type: active.stable.version for hai_type, active in self._active.items()}
                    LOG.info("model API ready: %s", ", ".join(f"{hai_type}={versions.get(hai_type, 'no deployment')}" for hai_type in self._hai_types))

    def ready(self) -> bool:
        """True after the first readiness, while every deployed type has its stable model loaded."""
        return self._ever_ready and self._stables_loaded()

    def _stables_loaded(self) -> bool:
        """True when at least one type is deployed and every deployed type has its stable model."""
        deployed = [active for active in map(self._active.get, self._hai_types) if active is not None]
        return bool(deployed) and all(active.stable.state == "loaded" for active in deployed)

    def _refresh_one(self, hai_type: str) -> None:
        stored = self._manifests.read_active(hai_type)
        before = self._active.get(hai_type)
        if stored is None:
            return
        if before is not None and before.token == stored.token:
            self._retry_failed(hai_type, before)
            return
        deployment = canary.Deployment.parse(stored.body)
        if deployment.hai_type != hai_type:
            raise canary.DeploymentInvalid("the record belongs to another HAI type")
        held = {} if before is None else {slot.version: slot for slot in (before.stable, before.candidate) if slot is not None}

        def slot_for(version: str) -> Slot:
            """A slot of the new deployment's own, so that a failure counted for the one it replaces, while the pass still loads, never reaches it."""
            if version in held and held[version].state == "loaded":
                return Slot(version, held[version].model, "loaded")
            if self._stopped.is_set():
                return Slot(version, None, "failed", reason="stopped")
            try:
                return Slot(version, self._loader.load(hai_type, version), "loaded")
            except Exception as error:
                LOG.warning("model version %s of %s did not load (%s)", version, hai_type, type(error).__name__)
                return Slot(version, None, "failed", reason=type(error).__name__)

        stable = slot_for(deployment.stable_version)
        candidate = None if deployment.candidate_version is None else slot_for(deployment.candidate_version)
        if self._stopped.is_set():
            return
        self._active[hai_type] = Active(deployment, stored.token, stable, candidate)
        kept = {slot.version for slot in (stable, candidate) if slot is not None}
        for version, slot in held.items():
            if version not in kept and slot.model is not None:
                self._loader.release(slot.model)

    def _retry_failed(self, hai_type: str, active: Active) -> None:
        """Load again each model that failed to load, once per refresh. A loaded model stays, and an ejected one stays out until the next deployment."""
        for slot in (active.stable, active.candidate):
            if slot is None or slot.state != "failed" or self._stopped.is_set():
                continue
            try:
                slot.model = self._loader.load(hai_type, slot.version)
            except Exception as error:
                slot.reason = type(error).__name__
                LOG.warning("model version %s of %s still did not load (%s)", slot.version, hai_type, type(error).__name__)
                continue
            slot.failures = 0
            slot.reason = ""
            slot.state = "loaded"
            LOG.info("model version %s of %s loaded on retry", slot.version, hai_type)

    def live(self) -> Reply:
        """Answer 200 while the process serves, whatever the models. The container health check asks this route; /v1/health stays the readiness signal.

        It answers 503 in three cases only: a pass that outlived its deadline (no other pass can begin, so only a new container takes the next deployment) and,
        before the service was ever ready, a pass that ended with a stable model that did not load (the process would serve nothing, and the container is better
        replaced: a release whose models cannot load then rolls back) and a deployment record that stayed unreadable for longer than its bound. A service with
        no deployment record stays live."""
        started = self._clock()
        failure = self._live_failure()
        reply = Reply(200, {"status": "alive"}) if failure is None else Reply(503, {"status": failure})
        self.metrics.observe("/v1/live", "GET", str(reply.status), self._clock() - started)
        return reply

    def _live_failure(self) -> str | None:
        now = self._clock()
        began = self._pass_started if self._refreshing else (None if self._first_pass_done else self._created)
        if began is not None and now - began > self._first_load_seconds:
            return "load_timeout"
        if self._ever_ready:
            return None
        expired = any(now - since > self._dependency_seconds for _, since in list(self._record_errors.values()))
        if self._refreshing or not self._first_pass_done:
            return "dependency_failed" if expired else None
        if any(active is not None and active.stable.state == "failed" for active in map(self._active.get, self._hai_types)):
            return "load_failed"
        return "dependency_failed" if expired else None

    def health(self) -> Reply:
        started = self._clock()
        reply = self._health()
        self.metrics.observe("/v1/health", "GET", str(reply.status), self._clock() - started)
        return reply

    def _health(self) -> Reply:
        body: dict[str, Any] = {}
        for hai_type in self._hai_types:
            active = self._active.get(hai_type)
            if active is None or (not self._ever_ready and hai_type in self._record_errors):
                error = self._record_errors.get(hai_type, ("", 0.0))[0]
                loading = not self._first_pass_done or (self._refreshing and not self._ever_ready)
                stable = "retrying" if error else ("loading" if loading else None)
                body[hai_type] = {"deployment_id": None, "stable": stable, "candidate": None} | ({"reason": error} if error else {})
                continue
            body[hai_type] = {
                "deployment_id": active.deployment.deployment_id,
                "stable": active.stable.version if active.stable.state == "loaded" else active.stable.state,
                "candidate": None if active.candidate is None else (active.candidate.version if active.candidate.state == "loaded" else active.candidate.state),
            } | ({"reason": active.stable.reason} if active.stable.state != "loaded" and active.stable.reason else {})
        return Reply(200 if self.ready() else 503, body)

    def admit(self, api_key: str | None) -> Admitted | Reply:
        """Check the key and take one token of its rate limit, before the body is read. A refusal is counted and returned as the reply."""
        started = self._clock()
        try:
            key_id = self.keys.identify(api_key)
            if key_id is None:
                return self._count(refusal(401, "unauthorized"), started)
            wait = self.limiter.check(key_id)
        except BaseException:
            self.metrics.observe("/v1/predict", "POST", "500", self._clock() - started)
            raise
        if wait is not None:
            return self._count(Reply(429, {"error": "rate_limited"}, {"Retry-After": str(int(wait))}), started)
        return Admitted(key_id, started)

    def reject_body(self, admitted: Admitted, status: int, error: str) -> Reply:
        """Answer a body the adapter refused to read (too large, too slow or malformed) and count the request."""
        return self._count(refusal(status, error), admitted.started)

    def finish(self, admitted: Admitted, request_id: str | None, payload: Any) -> Reply:
        """Answer an admitted request and count it with its duration. A failure no rule expected is counted as 500 and raised."""
        try:
            reply = self._predict(admitted.key_id, request_id, payload)
        except BaseException:
            self.metrics.observe("/v1/predict", "POST", "500", self._clock() - admitted.started)
            raise
        return self._count(reply, admitted.started)

    def predict(self, api_key: str | None, request_id: str | None, payload: Any) -> Reply:
        """Admit and finish one request whose body is already read."""
        admitted = self.admit(api_key)
        return admitted if isinstance(admitted, Reply) else self.finish(admitted, request_id, payload)

    def _count(self, reply: Reply, started: float) -> Reply:
        self.metrics.observe("/v1/predict", "POST", str(reply.status), self._clock() - started)
        return reply

    def _predict(self, key_id: str, request_id: str | None, payload: Any) -> Reply:
        parsed = self._parse(payload)
        if isinstance(parsed, Reply):
            return parsed
        hai_type, ccn, window_year = parsed
        try:
            self.buffer.reserve()
        except BufferFull:
            return Reply(503, {"error": "predictions_backlog"}, {"Retry-After": str(RETRY_AFTER_SECONDS)})
        try:
            reply, row = self._serve(key_id, request_id, hai_type, ccn, window_year)
        except BaseException:
            self.buffer.release()
            raise
        if row is None:
            self.buffer.release()
        else:
            self.buffer.add(row)
        return reply

    def _serve(self, key_id: str, request_id: str | None, hai_type: str, ccn: str, window_year: int) -> tuple[Reply, dict[str, Any] | None]:
        """Route, read the features and predict. The row is returned with a 200 reply and is None for every other reply."""
        rid = request_id if request_id is not None and SAFE_REQUEST_ID.fullmatch(request_id) else self._new_id()
        if self._deferred and not self._ever_ready:
            return refusal(503, "starting", request_id=rid), None
        active = self._active.get(hai_type)
        if active is None:
            return refusal(503, "no_deployment", request_id=rid), None
        routed = canary.route(active.deployment, ccn, window_year, self._wall())
        slot, fallback = active.stable, False
        if routed == "canary":
            if active.candidate is not None and active.candidate.state == "loaded":
                slot = active.candidate
            else:
                fallback = True
        try:
            answered = self._answer(active, slot, ccn, window_year)
            if answered is None and routed == "canary" and slot is not active.stable:
                slot, fallback = active.stable, True
                answered = self._answer(active, slot, ccn, window_year)
        except contract.NotFound:
            self.metrics.refusal("hospital_window_not_found")
            return refusal(404, "hospital_window_not_found", request_id=rid), None
        except contract.ServingError as error:
            self.metrics.refusal(error.reason)
            LOG.warning("request %s: features unavailable for %s (reason=%s%s)", rid, hai_type, error.reason, describe(error))
            return refusal(503, "features_unavailable", request_id=rid), None
        if answered is None:
            return refusal(503, "model_unavailable", request_id=rid), None
        value, served = answered
        candidate_version = active.candidate.version if active.candidate is not None else None
        routed_version = candidate_version if routed == "canary" and candidate_version is not None else active.stable.version
        served_by = "canary" if slot is active.candidate else "stable"
        row = {
            "request_id": rid,
            "predicted_at": datetime.now(UTC),
            "hai_type": hai_type,
            "ccn": ccn,
            "window_year": window_year,
            "prediction": value,
            "model_version": slot.version,
            "routed_version": routed_version,
            "served_by": served_by,
            "fallback": fallback,
            "deployment_id": active.deployment.deployment_id,
            "api_key_id": key_id,
            "feature_schema_sha256": served.feature_schema_hash,
            "features_as_of": date.fromisoformat(served.features_as_of),
        }
        LOG.info("request %s answered by %s version %s for key %s", rid, served_by, slot.version, key_id)
        body = {
            "request_id": rid,
            "hai_type": hai_type,
            "ccn": ccn,
            "window_year": window_year,
            "prediction": value,
            "model_version": slot.version,
            "served_by": served_by,
            "fallback": fallback,
            "features_as_of": served.features_as_of,
            "feature_schema_sha256": served.feature_schema_hash,
        }
        return Reply(200, body, {"X-Request-ID": rid}), row

    def _answer(self, active: Active, slot: Slot, ccn: str, window_year: int) -> tuple[float, contract.Served] | None:
        """Read the features for the slot's model and predict. None when the slot cannot predict.

        Store errors propagate as serving errors. A feature error that belongs to a canary model counts as that model's failure.
        """
        if slot.model is None or slot.state != "loaded":
            return None
        feature_set = slot.model.feature_set
        try:
            read_marker, read_features = self._readers(feature_set)
            served = contract.serve(
                read_marker,
                read_features,
                references=slot.model.references,
                schema_hash=slot.model.schema_hash,
                ccn=ccn,
                window_year=window_year,
                feature_set=feature_set,
            )
        except contract.ModelMismatch as error:
            self._failed(active, slot, error)
            if slot is active.stable:
                raise
            return None
        try:
            value = float(slot.model.predict(served.values))
            if not math.isfinite(value):
                raise ValueError("the model returned a number that is not finite")
        except Exception as error:
            self._failed(active, slot, error)
            return None
        with self._failures_lock:
            slot.failures = 0
        return value, served

    def _readers(self, feature_set: str) -> tuple[contract.MarkerReader, contract.FeatureReader]:
        """The readers of the model's layout: the single path's with no feature set, else the set's."""
        if not feature_set:
            return self._watched(feature_set, self._read_marker), self._read_features
        if self._set_readers is None:
            raise contract.Unavailable("the service has no readers for model sets", reason="set_readers_missing")
        read_marker, read_features = self._set_readers(feature_set)
        return self._watched(feature_set, read_marker), read_features

    def _watched(self, feature_set: str, read_marker: contract.MarkerReader) -> contract.MarkerReader:
        """The marker reader that also keeps what each read shows (state, materialization time, entities, read time) for the metrics. A read that raises is the
        ``unreadable`` state and raises again unchanged, and a problem in the bookkeeping never changes the answer."""

        def read() -> Mapping[str, str]:
            try:
                marker = read_marker()
            except Exception:
                self._keep_marker(feature_set, "unreadable", {})
                raise
            self._keep_marker(feature_set, str(marker.get("state") or "absent"), marker)
            return marker

        return read

    def _keep_marker(self, feature_set: str, state: str, marker: Mapping[str, str]) -> None:
        try:
            stamp = datetime.fromisoformat(marker["materialized_at"]).timestamp() if "materialized_at" in marker else None
            entities = int(marker["entity_count"]) if str(marker.get("entity_count", "")).isdecimal() else None
            self.metrics.marker_read(feature_set, state, stamp, entities, self._wall())
        except Exception:
            return

    def _failed(self, active: Active, slot: Slot, error: Exception) -> None:
        with self._failures_lock:
            slot.failures += 1
            kind = f"{type(error).__name__}, {error.reason}" if isinstance(error, contract.ServingError) else type(error).__name__
            LOG.warning("model version %s failed a prediction (%s), %d in a row", slot.version, kind, slot.failures)
            if slot.failures >= self._failure_limit and slot is not active.stable:
                slot.state = "ejected"

    def _parse(self, payload: Any) -> tuple[str, str, int] | Reply:
        if not isinstance(payload, dict) or set(payload) != FIELDS:
            return refusal(422, "invalid_request", detail="the body must hold hai_type, ccn and window_year only")
        hai_type, ccn, year = payload["hai_type"], payload["ccn"], payload["window_year"]
        if hai_type not in canary.HAI_TYPES:
            return refusal(422, "invalid_request", detail="unsupported hai_type")
        try:
            contract.spine_key(str(ccn) if isinstance(ccn, str) else "", year)
        except ValueError:
            return refusal(422, "invalid_request", detail="ccn or window_year is not valid")
        return hai_type, ccn, year
