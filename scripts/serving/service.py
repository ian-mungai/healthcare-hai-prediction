"""The model API's core: authenticate, limit, validate, route, read features under the serving contract, predict and record.

It knows no web framework. The FastAPI adapter (``api.py``) passes the key header, the request id header and the parsed body here and sends the reply
back. One process holds, for each HAI type, the stable model and at most one canary model. Each version has its own state, so a version that fails to
load or keeps failing affects only itself. A canary that fails three requests in a row is ejected until the next deployment. Its requests fall back to
the stable model, and the row records both versions. A canary whose features are unavailable (its store is loading, say) also sends its requests to the
stable model, but it is not ejected and answers again once its store is ready.

Each loaded model is one ``Instance``. A deployment's roles (``Slot``) point to instances, and a request holds the instances of the deployment that it began
under until it ends. The failures in a row are counted on the instance, whoever asked it, so a request that ends after a promotion counts for the model that
is now stable. An instance at the failure limit leaves the canary role at once. In the stable role it is still asked, because no other model can answer,
while /v1/health and the version metric tell that it does not answer, and the next pass loads the version again. An instance at the limit that left its
role predicts no more. An instance is released once, when no deployment serves it and no request holds it.

An ejection belongs to the deployment. The service keeps one record of the ejected versions by HAI type and deployment id, and it only adds to it. Every
choice of a role's instance, every load and every answer about a role reads that record then, so a pass that began before an ejection cannot bring the canary
back. The next deployment has another id, so it begins with no ejection.

No request reads a deployment record or loads a model: the caller runs ``refresh`` in a thread of its own, again and again while the process serves
(main.py), so a new deployment is taken without traffic. A pass loads one model at a time while the last good deployment answers. The new deployment replaces
it when the loads ended, also when one failed: that version is ``failed`` and the next pass tries it again. The pass chooses the instances under the lock,
in the same step as the replacement: an instance that serves and is below the failure limit, else the one that the pass loaded. When a version has neither,
the pass loads it and chooses again, so it loads each version once at most. A pass holds the lock that a request needs only for the choice and for the
replacement, so no request waits for a load.

The service has no stop. After the web server has ended, the process sends the waiting rows until the sink took them or 35 s passed, waits for an append
that still runs until 38 s after the server ended, and ends. The rows of an append that needs longer can be lost, and a process that still runs 39.5 s after
the server is ended with a failure (main.py). Nothing in that path waits for, locks against or tells the background refresh; the end of the process ends it.
Until then a pass may still load a model or take a deployment that nobody can use.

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
from dataclasses import dataclass, field, replace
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


class LoadRefused(ValueError):
    """The loader refused a model. The text is the loader's own and holds no value of an answer or a file, so the log shows it."""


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


@dataclass(eq=False)
class Instance:
    """One loaded model. The deployments that serve it and the requests that hold it share this object, and the service's lock guards its fields."""

    model: LoadedModel
    limit: int
    failures: int = 0  # failed predictions in a row, whoever asked
    users: int = 0  # requests that hold it now
    serving: bool = False  # the active deployment points to it
    released: bool = False

    @property
    def worn(self) -> bool:
        """True at the failure limit."""
        return self.failures >= self.limit


@dataclass(frozen=True)
class Slot:
    """A role of one deployment: the version and the instance that answers in the role. It has no instance when the load failed or the canary was ejected.
    ``ModelService._state`` tells which."""

    version: str
    instance: Instance | None
    reason: str = ""  # the type of the error that made a load fail, never its text


@dataclass(frozen=True)
class Active:
    deployment: canary.Deployment
    stable: Slot
    candidate: Slot | None = None

    @property
    def slots(self) -> tuple[Slot, ...]:
        return (self.stable,) if self.candidate is None else (self.stable, self.candidate)

    @property
    def instances(self) -> tuple[Instance, ...]:
        return tuple(slot.instance for slot in self.slots if slot.instance is not None)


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
        self._ejected: set[tuple[str, str, str]] = set()  # HAI type, deployment id and version of each ejected canary; an entry is never removed
        self._refresh_lock = threading.Lock()  # one pass, and so one model load, at a time
        self._lock = threading.Lock()  # guards the active deployments, the ejections and the fields of every instance; held for these only
        self.metrics.served_versions = lambda: {hai_type: self._versions(hai_type) for hai_type in self._hai_types}
        self._first_load_seconds, self._dependency_seconds, self._created = first_load_seconds, dependency_seconds, clock()
        self._deferred = defer_first_load
        self._first_pass_done, self._ever_ready, self._refreshing, self._pass_started = False, False, False, clock()
        self._record_errors: dict[str, tuple[str, float]] = {}  # the error type of a deployment record that cannot be read, and when the errors began
        if not defer_first_load:
            self.refresh()

    def deployment(self, hai_type: str) -> canary.Deployment:
        return self._active[hai_type].deployment

    def refresh(self) -> None:
        """Read each active deployment and load or release models to match. A record that cannot be read or parsed leaves the last good deployment serving.

        A pass is not the first readiness: ``ready`` and the liveness route tell the result."""
        with self._refresh_lock:
            self._pass_started = self._clock()
            self._refreshing = True
            try:
                for hai_type in self._hai_types:
                    try:
                        self._refresh_one(hai_type)
                        self._record_errors.pop(hai_type, None)
                        self.metrics.deployment_refreshed(hai_type, failed=False)
                    except Exception as error:
                        self._record_errors[hai_type] = (type(error).__name__, self._record_errors.get(hai_type, ("", self._clock()))[1])
                        LOG.warning("deployment refresh failed for %s (%s); the last good deployment keeps serving", hai_type, type(error).__name__)
                        self.metrics.deployment_refreshed(hai_type, failed=True)
            finally:
                self._refreshing = False
                self._first_pass_done = True
                if not self._ever_ready and not self._record_errors and self._stables_loaded():
                    self._ever_ready = True
                    versions = {hai_type: active.stable.version for hai_type, active in self._active.items()}
                    LOG.info("model API ready: %s", ", ".join(f"{hai_type}={versions.get(hai_type, 'no deployment')}" for hai_type in self._hai_types))

    def _versions(self, hai_type: str) -> dict[str, int]:
        """The version that would answer now in each role of the HAI type, for the metrics. It is 0 for a model that is not loaded or was ejected, for a
        candidate past its expiry and for every role while the service still answers ``starting``."""
        active, starting = self._active.get(hai_type), self._starting()
        if active is None:
            return {"stable": 0}
        found = {"stable": int(active.stable.version) if self._state(active, active.stable) == "loaded" and not starting else 0}
        if active.candidate is not None:
            answers = self._state(active, active.candidate) == "loaded" and active.deployment.live(self._wall()) and not starting
            found["candidate"] = int(active.candidate.version) if answers else 0
        return found

    def _starting(self) -> bool:
        """True while every prediction is refused with ``starting``: the first load is deferred and the service was not ready yet."""
        return self._deferred and not self._ever_ready

    def ready(self) -> bool:
        """True after the first readiness, while every deployed type has its stable model loaded."""
        return self._ever_ready and self._stables_loaded()

    def _stables_loaded(self) -> bool:
        """True when at least one type is deployed and every deployed type has its stable model."""
        deployed = [active for active in map(self._active.get, self._hai_types) if active is not None]
        return bool(deployed) and all(self._state(active, active.stable) == "loaded" for active in deployed)

    def _is_ejected(self, deployment: canary.Deployment, version: str) -> bool:
        return (deployment.hai_type, deployment.deployment_id, version) in self._ejected

    def _state(self, active: Active, slot: Slot) -> Literal["loaded", "failed", "ejected"]:
        """What the role can do now. ``ejected`` also names a stable model at the failure limit, which keeps its role until a pass replaces it."""
        if self._is_ejected(active.deployment, slot.version):
            return "ejected"
        if slot.instance is None:
            return "failed"
        return "ejected" if slot.instance.worn else "loaded"

    def _refresh_one(self, hai_type: str) -> None:
        stored = self._manifests.read_active(hai_type)
        if stored is None:
            return
        deployment = canary.Deployment.parse(stored.body)
        if deployment.hai_type != hai_type:
            raise canary.DeploymentInvalid("the record belongs to another HAI type")
        versions = [version for version in (deployment.stable_version, deployment.candidate_version) if version is not None]
        mine: dict[str, Slot] = {}  # what this pass loaded or failed to load, by version
        left: tuple[Instance, ...] = ()
        try:
            while True:  # one load for each version at most, because ``_choose`` finds what this pass loaded
                with self._lock:
                    chosen = {version: slot for version in versions if (slot := self._choose(deployment, version, mine)) is not None}
                    missing = [version for version in versions if version not in chosen]
                    if not missing:
                        left = self._switch(hai_type, Active(deployment, *chosen.values()))
                        break
                mine[missing[0]] = self._load(hai_type, missing[0])
        finally:
            self._release(*(slot.instance for slot in mine.values() if slot.instance is not None), *left)

    def _choose(self, deployment: canary.Deployment, version: str, mine: Mapping[str, Slot]) -> Slot | None:
        """The slot that the version has in the deployment now, or None when a pass must load it first. The caller holds the lock."""
        if self._is_ejected(deployment, version):
            return Slot(version, None)
        if version in mine:
            return mine[version]
        active = self._active.get(deployment.hai_type)
        serving = [slot for slot in active.slots if slot.version == version] if active is not None else []
        return next((slot for slot in serving if slot.instance is not None and not slot.instance.worn), None)

    def _load(self, hai_type: str, version: str) -> Slot:
        try:
            return Slot(version, Instance(self._loader.load(hai_type, version), self._failure_limit))
        except Exception as error:
            detail = f": {error}" if isinstance(error, LoadRefused) else ""
            LOG.warning("model version %s of %s did not load (%s%s)", version, hai_type, type(error).__name__, detail)
            return Slot(version, None, type(error).__name__)

    def _switch(self, hai_type: str, active: Active) -> tuple[Instance, ...]:
        """Make ``active`` the deployment that answers and return the instances that it serves no more. The caller holds the lock."""
        before = self._active.get(hai_type)
        self._active[hai_type] = active
        left = tuple(old for old in (before.instances if before is not None else ()) if all(old is not kept for kept in active.instances))
        for instance in active.instances:
            instance.serving = True
        for instance in left:
            instance.serving = False
        return left

    def _release(self, *instances: Instance, ended: bool = False) -> None:
        """Release each instance that no deployment serves and no request holds, once. ``ended`` first counts the end of a request that held them."""
        with self._lock:
            for instance in instances if ended else ():
                instance.users -= 1
            unused = [instance for instance in instances if not (instance.serving or instance.users or instance.released)]
            for instance in unused:
                instance.released = True
        for instance in unused:
            self._loader.release(instance.model)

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
        if any(active is not None and self._state(active, active.stable) == "failed" for active in map(self._active.get, self._hai_types)):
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
            shown = [slot.version if (state := self._state(active, slot)) == "loaded" else state for slot in active.slots]
            body[hai_type] = {
                "deployment_id": active.deployment.deployment_id,
                "stable": shown[0],
                "candidate": shown[1] if active.candidate is not None else None,
            } | ({"reason": active.stable.reason} if active.stable.reason else {})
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
        """Answer under the deployment that is active now. The request holds the instances of that deployment until it ends, so none is released before."""
        rid = request_id if request_id is not None and SAFE_REQUEST_ID.fullmatch(request_id) else self._new_id()
        if self._starting():
            return refusal(503, "starting", request_id=rid), None
        with self._lock:
            active = self._active.get(hai_type)
            for instance in active.instances if active is not None else ():
                instance.users += 1
        if active is None:
            return refusal(503, "no_deployment", request_id=rid), None
        try:
            return self._routed(active, key_id, rid, ccn, window_year)
        finally:
            self._release(*active.instances, ended=True)

    def _routed(self, active: Active, key_id: str, rid: str, ccn: str, window_year: int) -> tuple[Reply, dict[str, Any] | None]:
        """Route, read the features and predict. The row is returned with a 200 reply and is None for every other reply."""
        hai_type = active.deployment.hai_type
        routed = canary.route(active.deployment, ccn, window_year, self._wall())
        slot, fallback = active.stable, False
        if routed == "canary":
            if active.candidate is not None and self._state(active, active.candidate) == "loaded":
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
            "answer_id": self._new_id(),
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

        A store error of the stable model propagates as a serving error. A canary's is logged and counts no failure, because the store recovers without a new
        deployment. A feature error that belongs to a canary model counts as that model's failure.
        """
        instance = slot.instance
        if instance is None or self._spent(instance):
            return None
        feature_set = instance.model.feature_set
        try:
            read_marker, read_features = self._readers(feature_set)
            served = contract.serve(
                read_marker,
                read_features,
                references=instance.model.references,
                schema_hash=instance.model.schema_hash,
                ccn=ccn,
                window_year=window_year,
                feature_set=feature_set,
            )
        except contract.ModelMismatch as error:
            self._failed(active.deployment.hai_type, instance, error)
            if slot is active.stable:
                raise
            return None
        except contract.Unavailable as error:
            if slot is active.stable:
                raise
            LOG.warning("model version %s has no features, so the stable model answers (reason=%s%s)", slot.version, error.reason, describe(error))
            return None
        if self._spent(instance):
            return None
        try:
            value = float(instance.model.predict(served.values))
            if not math.isfinite(value):
                raise ValueError("the model returned a number that is not finite")
        except Exception as error:
            self._failed(active.deployment.hai_type, instance, error)
            return None
        with self._lock:
            if instance.serving or not instance.worn:  # an answer that comes after the instance left its role at the limit does not bring it back
                instance.failures = 0
        return value, served

    def _spent(self, instance: Instance) -> bool:
        """True for an instance that predicts no more, for good: it is at the failure limit and the active deployment does not serve it. A stable one at the
        limit is served, and so asked, until a pass replaces it."""
        with self._lock:
            return instance.worn and not instance.serving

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

    def _failed(self, hai_type: str, instance: Instance, error: Exception) -> None:
        """Count the failure on the instance. At the limit it leaves the canary role of the deployment that is active now, whichever one the request began
        under, which records the ejection, and it is released when the last request that holds it ends."""
        with self._lock:
            instance.failures += 1
            failures = instance.failures
            active = self._active.get(hai_type)
            if instance.worn and active is not None and active.candidate is not None and active.candidate.instance is instance:
                version = active.candidate.version
                self._ejected.add((hai_type, active.deployment.deployment_id, version))
                self._switch(hai_type, replace(active, candidate=Slot(version, None)))
        kind = f"{type(error).__name__}, {error.reason}" if isinstance(error, contract.ServingError) else type(error).__name__
        LOG.warning("model version %s failed a prediction (%s), %d in a row", instance.model.version, kind, failures)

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
