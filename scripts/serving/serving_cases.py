"""End-to-end cases of the model API, driven through the service entry point over the project's Redis stand-in, the real writer protocol and file
manifests.

The model, the registry and the prediction sink are explicit stand-ins. FastAPI, the MLflow loader, the PyIceberg sink and the S3 manifest store run
only in the serving image and are not exercised here. Canary proof is replayed requests, never live traffic.
"""

from __future__ import annotations

import ast
import atexit
import contextlib
import hashlib
import http.client
import importlib
import importlib.util
import io
import json
import logging
import math
import multiprocessing
import os
import re
import signal
import socket
import ssl
import sys
import tempfile
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, tzinfo
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from orchestration.training_contract import NoAnswer, chain_run_id
from scripts import data_key
from scripts.features import feast_aws_cases, online_cases
from scripts.features import online_protocol as online
from scripts.features.feast_harness import Checker, run_cases, settle_threads, stop_worker, thread_crashes
from scripts.infrastructure import push_images, secret_store
from scripts.orchestration.ecs_launch_fake import STAND_IN_DATA_KEY
from scripts.serving import body, canary, deploy, deploy_job, iceberg_sink, keys, limiter, loader_cases, manifests, metrics, predictions, replay, service

ROOT = Path(__file__).resolve().parents[2]
HAI = "HAI_1"
KEY_A = "sk-test-0123456789-do-not-log"
KEY_B = "sk-test-other-key"
RUN_1 = "serving_aaaaaaa1"
RUN_2 = "serving_aaaaaaa2"
RUN_3 = "serving_aaaaaaa3"
RESEARCH = "research_bbbbbbb1"
PRODUCTION, CANDIDATE = "3", "4"
# A synthetic Docker ID and token secret name: a plan prints the sign-in command and reads no secret.
DHI_LOGIN = push_images.DhiLogin(docker_id="exampleowner", credential_id="dhi_token")
# The wall clock the serving worlds start at (epoch seconds) and the canary lifetime the deploys of these cases ask for.
NOW = 1_800_000_000
TTL_HOURS = 2
# The manifest address of the serve job and the data key that its writes to that bucket name (synthetic).
MANIFEST_STORE = {"MODEL_API_MANIFEST_URI": "s3://example-bucket/serving/deployments", data_key.VARIABLE: STAND_IN_DATA_KEY}
CONTRACT = json.loads((ROOT / "data_contracts/serving/predictions.json").read_text())


PLANNED = "a failure that the case wants"


def planned[E: BaseException](error: E) -> E:
    """Mark a failure that a stand-in raises on purpose. Every other exception of a stand-in is a crash, which fails the case (``Crashes``)."""
    error.add_note(PLANNED)
    return error


class Crashes:
    """The crashes of the functions of a case that the service calls. The service takes an exception there for a failure of a model, of a store or of a pass,
    which the case may expect or accept, so each crash is kept here and ``check`` fails the case. ``world`` and ``startup_world`` build it in. A crash that ends
    a thread is not its work: the runner of the cases sees that (``thread_crashes``)."""

    def __init__(self) -> None:
        self.found: list[BaseException] = []

    def guard[**P, R](self, call: Callable[P, R]) -> Callable[P, R]:
        """``call`` for the service: its crash is kept and raised again."""

        def run(*args: P.args, **options: P.kwargs) -> R:
            try:
                return call(*args, **options)
            except BaseException as error:
                if PLANNED not in getattr(error, "__notes__", ()):
                    self.found.append(error)
                raise

        return run

    def stand_in(self, target: Any, *names: str) -> Any:
        """The named methods of ``target``, guarded, for the service. Each call looks the method up, so a case can still replace it on ``target``."""

        def method(name: str) -> Callable[..., Any]:
            return self.guard(lambda *args: getattr(target, name)(*args))

        return SimpleNamespace(**{name: method(name) for name in names})

    def check(self) -> None:
        """Raise when a function crashed."""
        if self.found:
            first = self.found[0]
            raise AssertionError(f"a function of the case that the service called crashed with {type(first).__name__}: {first}") from first


class NotFound(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


class Registry:
    """A stand-in for the MLflow registry client with the two read calls deploy may make. ``alias_writes`` must stay zero."""

    def __init__(self, production: str | None = PRODUCTION, versions: Sequence[str] = (PRODUCTION, CANDIDATE, "5"), hai_type: str = HAI) -> None:
        self.hai_type = hai_type
        self.aliases = {} if production is None else {"production": production}
        self.versions = {version: {"bundle_sha256": "f" * 64} for version in versions}
        self.alias_writes = 0

    def search_model_versions(self, filter_string: str = "") -> list[Any]:
        return [
            SimpleNamespace(name=f"hai_model_{self.hai_type}", version=version, run_id=f"run{version}", tags=dict(tags))
            for version, tags in self.versions.items()
        ]

    def get_model_version_by_alias(self, name: str, alias: str) -> Any:
        if alias not in self.aliases:
            raise NotFound(alias)
        return SimpleNamespace(name=name, version=self.aliases[alias], tags={})

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self.alias_writes += 1


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Loader:
    """Stub models: the version sets the base of the prediction, so a response names the model that answered. A ``broken`` version raises on predict."""

    def __init__(self) -> None:
        self.crashes = Crashes()
        self.broken: set[str] = set()
        self.cost = 0.0
        self.nonfinite: dict[str, float] = {}
        self.schema_hashes: dict[str, str] = {}
        self.extra_references: dict[str, tuple[str, ...]] = {}
        self.set_models: dict[str, str] = {}
        self.calls = 0
        self.rows: list[Mapping[str, Any]] = []
        self.clock: Clock | None = None
        self.unloadable: set[str] = set()
        self.loaded: list[str] = []
        self.attempts: list[str] = []
        self.released: list[str] = []
        self.broken_loads: set[int] = set()  # positions in ``loaded`` whose model fails for good; another load of the same version works
        self.given: list[service.LoadedModel] = []
        self.returned: list[service.LoadedModel] = []
        self.began: list[int] = []  # each prediction as it begins: the position of its model in ``loaded``
        self.during: Callable[[], object] | None = None  # runs while a model predicts
        self.asked: list[tuple[int, bool]] = []  # each prediction as it ends: the position of its model and whether it failed
        self.asked_late: list[int] = []  # the positions of the models that were released before one of their predictions ended

    def load(self, hai_type: str, version: str) -> service.LoadedModel:
        self.attempts.append(version)
        if version in self.unloadable:
            raise planned(RuntimeError(f"synthetic load failure for version {version}"))
        number = len(self.loaded)
        self.loaded.append(version)

        def predict(row: Mapping[str, Any]) -> float:
            self.calls += 1
            self.rows.append(dict(row))
            if self.clock is not None:
                self.clock.now += self.cost
            self.began.append(number)
            if self.during is not None:
                self.during()
            failed = version in self.broken or number in self.broken_loads
            self.asked.append((number, failed))
            if any(model is self.given[number] for model in self.returned):
                self.asked_late.append(number)
            if failed:
                raise planned(RuntimeError("synthetic prediction failure"))
            if version in self.nonfinite:
                return self.nonfinite[version]
            return float(version) + sum(len(str(value)) for value in row.values()) / 10000

        feature_set = self.set_models.get(version, "")
        base = online_cases.SET_MODEL if feature_set else online_cases.REFERENCES
        default_hash = online_cases.SET_HASH if feature_set else online_cases.SCHEMA_HASH
        references = (*base, *self.extra_references.get(version, ()))
        self.given.append(service.LoadedModel(version, references, self.schema_hashes.get(version, default_hash), self.crashes.guard(predict), feature_set))
        return self.given[-1]

    def release(self, model: service.LoadedModel) -> None:
        self.released.append(model.version)
        self.returned.append(model)


class Sink:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.fail = False
        self.timeouts: list[float] = []

    def append(self, rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        self.timeouts.append(timeout)
        if self.fail:
            raise planned(TimeoutError("synthetic sink timeout"))
        self.rows.extend(dict(row) for row in rows)


@dataclass
class World:
    server: Any
    registry: Registry
    store: manifests.FileManifestStore
    loader: Loader
    sink: Sink
    clock: Clock
    api: service.ModelService
    reads: list[str] = field(default_factory=list)
    logs: io.StringIO = field(default_factory=io.StringIO)
    wall: Clock = field(default_factory=Clock)
    refresh_at: float = 0.0

    @property
    def crashes(self) -> Crashes:
        return self.loader.crashes

    def pause(self, seconds: float) -> None:
        """Let both clocks run for ``seconds`` and then run the refresh pass that the thread of main() has done by then: one each 30 seconds."""
        self.clock.now += seconds
        self.wall.now += seconds
        if self.clock.now >= self.refresh_at:
            self.api.refresh()
            self.refresh_at = self.clock.now + 30.0


def hospital_keys(count: int) -> list[str]:
    return [f"H{number:05d}:2022" for number in range(1, count + 1)]


@contextlib.contextmanager
def world(count: int = 4, rate: int = 600, burst: int = 1000, deployment: bool = True, **options: Any) -> Iterator[World]:
    """A clean serving world: Redis stand-in loaded by the real writer protocol, a deployment written by the real deploy action, a service built over both.
    A crash of a stand-in inside the service fails the case when the world ends."""
    server = online_cases.FakeServer()
    names = hospital_keys(count) if count != 4 else list(online_cases.KEYS)
    if options.pop("single", True):
        online_cases.load(server, online_cases.Hooks(server, "v1", names), online_cases.plan_for(count=len(names)))
    for feature_set in options.pop("sets", ()):
        online_cases.model_set_load(server, online_cases.ModelSetHooks(server, "s1", feature_set, names), online_cases.SET_HASH, feature_set)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        store = manifests.FileManifestStore(Path(folder))
        registry, loader, sink, clock, wall = Registry(), Loader(), Sink(), Clock(), Clock()
        crashes = loader.crashes
        wall.now = float(NOW)
        if "configure" in options:
            options.pop("configure")(loader)
        if deployment:
            deploy.run(
                registry=registry,
                manifests=store,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                percent=options.pop("percent", 20),
                mode="canary",
                canary_ttl_hours=TTL_HOURS,
                research_run=RESEARCH,
                now=NOW,
                deployment_id=RUN_1,
            )
        read_features = options.pop("wrap", lambda inner: inner)(online_cases.reader(server))
        read_marker = options.pop("wrap_marker", lambda inner: inner)(online_cases.markers(server))
        counted: list[str] = []

        def reading(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            counted.append(key)
            return read_features(references, key)

        api = service.ModelService(
            keys=keys.KeyRing.from_hashes({"ops": keys.hash_key(KEY_A), "other": keys.hash_key(KEY_B)}),
            limiter=options.pop("limiter", None) or limiter.RateLimiter(rate_per_minute=rate, burst=burst, clock=clock),
            read_marker=crashes.guard(read_marker),
            read_features=crashes.guard(reading),
            set_readers=options.pop("wrap_sets", lambda inner: inner)(online_cases.set_readers(server)),
            manifests=crashes.stand_in(store, "read_active"),
            loader=crashes.stand_in(loader, "load", "release"),
            buffer=predictions.PredictionBuffer(
                crashes.stand_in(sink, "append"),
                columns=CONTRACT["columns"],
                capacity=options.get("capacity", 1000),
                batch=50,
                deadline_seconds=5.0,
                clock=clock,
            ),
            clock=clock,
            wall=crashes.guard(wall),
            new_id=iter(f"req{number:04d}" for number in range(10_000)).__next__,
            hai_types=(HAI,),
            failure_limit=3,
        )
        loader.clock = clock
        world_ = World(server, registry, store, loader, sink, clock, api, counted, wall=wall, refresh_at=clock.now + 30.0)
        yield world_
        crashes.check()


def ask(w: World, key: str = online_cases.KEYS[0], presented: str | None = KEY_A, **body: Any) -> service.Reply:
    ccn, _, year = key.partition(":")
    return w.api.predict(presented, None, {"hai_type": HAI, "ccn": ccn, "window_year": int(year)} | body)


def refreshed(w: World, seconds: float = 31.0) -> None:
    """Let ``seconds`` pass and run the refresh pass that the thread of main() runs by then, with no request."""
    w.clock.now += seconds
    w.api.refresh()


@contextlib.contextmanager
def captured_logs() -> Iterator[io.StringIO]:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setLevel(logging.DEBUG)
    root = logging.getLogger()
    previous = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        yield stream
    finally:
        root.removeHandler(handler)
        root.setLevel(previous)


def rows_of(w: World) -> list[dict[str, Any]]:
    w.api.buffer.flush()
    return w.sink.rows


def case_ok(c: Checker) -> None:
    """200: a valid key and a stored hospital-window answer with the stable or canary model, and one prediction row that follows the contract."""
    with world() as w:
        reply = ask(w)
        c.check("a valid request answers 200", reply.status == 200)
        body = reply.body
        c.check(
            "the answer names the model version and where it was routed",
            body.get("model_version") in (PRODUCTION, CANDIDATE) and body.get("served_by") in ("stable", "canary"),
        )
        c.check(
            "the answer carries the features date and the schema hash of the contract",
            body.get("features_as_of") == "2022-01-01" and body.get("feature_schema_sha256") == online_cases.SCHEMA_HASH,
        )
        c.check("the prediction is a number", isinstance(body.get("prediction"), float))
        c.check("the request id is echoed in a header", reply.headers.get("X-Request-ID") == body.get("request_id"))
        rows = rows_of(w)
        c.check("one row was appended", len(rows) == 1)
        row = rows[0] if rows else {}
        c.check("the row has exactly the contract columns", set(row) == set(CONTRACT["columns"]))
        c.check("the row names the key by identifier and never holds the key", row.get("api_key_id") == "ops" and KEY_A not in json.dumps(row, default=str))
        c.check("the row matches the answer", row.get("prediction") == body.get("prediction") and row.get("model_version") == body.get("model_version"))
        c.check("health reports the loaded versions", w.api.health().body.get(HAI, {}).get("stable") == PRODUCTION)


def case_unauthorized(c: Checker) -> None:
    """401: a missing, empty or wrong key is refused alike, before any feature read, and no key reaches a log or an answer."""
    with captured_logs() as logs, world() as w:
        answers = [ask(w, presented=None), ask(w, presented=""), ask(w, presented="sk-test-wrong-key-12345")]
        c.check("a missing, empty and wrong key all answer 401", [a.status for a in answers] == [401, 401, 401])
        c.check("the three refusals are identical", len({json.dumps(a.body, sort_keys=True) for a in answers}) == 1)
        c.check("a refused request reads no feature", w.reads == [])
        c.check("a refused request leaves no row", rows_of(w) == [])
        ask(w)
        text = logs.getvalue() + json.dumps([a.body for a in answers])
        c.check("no key appears in a log line or an answer", KEY_A not in text and "sk-test-wrong-key-12345" not in text and keys.hash_key(KEY_A) not in text)
        c.check("the key ring does not print a key or a hash", KEY_A not in repr(w.api.keys) and keys.hash_key(KEY_A) not in repr(w.api.keys))


def case_rate_limit(c: Checker) -> None:
    """429: a key past its burst is refused with a retry time, other keys are not, and the bucket refills with time."""
    with world(rate=60, burst=3) as w:
        first = [ask(w).status for _ in range(4)]
        c.check("three requests pass and the fourth is limited", first == [200, 200, 200, 429])
        limited = ask(w)
        c.check("the refusal carries a retry time", limited.status == 429 and float(limited.headers.get("Retry-After", "0")) >= 1)
        c.check("another key is not limited", ask(w, presented=KEY_B).status == 200)
        w.clock.now += 1.0
        c.check("one second refills one token at 60 a minute", ask(w).status == 200 and ask(w).status == 429)
        before = len(w.reads)
        ask(w)
        c.check("a limited request reads no feature", len(w.reads) == before)
        unknown_before = w.api.limiter.tracked()
        for index in range(50):
            ask(w, presented=f"sk-test-unknown-{index}")
        c.check("unknown keys create no bucket", w.api.limiter.tracked() == unknown_before)


def case_validation_and_unknown_hospital(c: Checker) -> None:
    """422 for a malformed request, 404 for a hospital-window the store does not hold, and neither leaves a row."""
    with world() as w:
        c.check("an unknown hospital answers 404", ask(w, "ZZZ999:2022").status == 404)
        c.check("a year the store does not hold answers 404", ask(w, "AAA001:2023").status == 404)
        c.check("a malformed ccn answers 422", ask(w, "AAA:2022").status == 422)
        c.check("a boolean year answers 422", w.api.predict(KEY_A, None, {"hai_type": HAI, "ccn": "AAA001", "window_year": True}).status == 422)
        c.check("an unsupported HAI type answers 422", ask(w, hai_type="HAI_9").status == 422)
        c.check("an extra field answers 422", ask(w, surprise=1).status == 422)
        c.check("a body that is not an object answers 422", w.api.predict(KEY_A, None, ["AAA001"]).status == 422)
        c.check(
            "a request id that is not safe text is replaced",
            w.api.predict(KEY_A, "bad id\n", {"hai_type": HAI, "ccn": "AAA001", "window_year": 2022}).body.get("request_id") != "bad id\n",
        )
        c.check("the refusals left one row at most (the valid request)", len(rows_of(w)) == 1)


def case_missing_feature(c: Checker) -> None:
    """503: a feature the store does not answer, a store that is not ready or a changed schema gives no partial prediction and no row."""
    dropped = online_cases.REFERENCES[1]

    def without(inner: Any) -> Any:
        def read(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            answer = dict(inner(references, key))
            answer.pop(dropped.replace(":", "__", 1), None)
            return answer

        return read

    with world(wrap=without) as w:
        reply = ask(w)
        c.check("a feature missing from the answer gives 503", reply.status == 503 and "prediction" not in reply.body)
        c.check("a missing feature leaves no row", rows_of(w) == [])
    with world() as w:
        w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"state": "loading"})
        c.check("a store that is loading gives 503", ask(w).status == 503)
        w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"state": "ready", "load_id": "x", "feature_schema_sha256": online_cases.OTHER_HASH})
        c.check("a store with another feature schema gives 503", ask(w).status == 503)
        c.check("no row was written for either", rows_of(w) == [])


def case_split(c: Checker) -> None:
    """The split is a function of the deployment and the hospital-window: pinned values, repeats, two processes and a replayed corpus agree."""
    c.check("the bucket of one key is pinned", canary.bucket("dep1", HAI, "H00001", 2022) == 5291 and canary.bucket("dep1", HAI, "H00002", 2022) == 5788)
    wide = canary.Deployment(HAI, "dep1", PRODUCTION, CANDIDATE, 20, written_at=NOW, expires_at=NOW + 3600)
    c.check(
        "the pinned bucket routes by the percent", canary.route(wide, "H00001", 2022, NOW) == "stable" and canary.route(wide, "H00002", 2022, NOW) == "stable"
    )
    corpus = [(f"H{number:05d}", 2022) for number in range(1, 10_001)]
    share = sum(canary.route(wide, ccn, year, NOW) == "canary" for ccn, year in corpus)
    c.check("a replayed corpus of 10,000 keys sends 1,998 to the canary at 20 percent", share == 1998)
    c.check(
        "zero candidate means no canary",
        all(canary.route(canary.Deployment(HAI, "dep1", PRODUCTION, None, 0), ccn, year, NOW) == "stable" for ccn, year in corpus[:500]),
    )
    with world(count=200, percent=20) as w:
        seen = {}
        for key in hospital_keys(200):
            seen[key] = ask(w, key).body
        counts = sum(body.get("served_by") == "canary" for body in seen.values())
        c.check("200 replayed requests through the service split between 23 and 57 to the canary", 23 <= counts <= 57)
        again = {key: ask(w, key).body.get("model_version") for key in hospital_keys(200)}
        c.check("a second replay gives every hospital the same version", again == {key: body["model_version"] for key, body in seen.items()})
        with world(count=200, percent=20) as other:
            c.check(
                "a second process gives every hospital the same version", {key: ask(other, key).body["model_version"] for key in hospital_keys(200)} == again
            )
        c.check(
            "the answer routes as the router does",
            all(body["served_by"] == canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key, body in seen.items()),
        )


def case_version_failure(c: Checker) -> None:
    """One version failing never takes the other down: a failing canary falls back and is ejected, a failing stable fails only its own requests."""
    keys_ = hospital_keys(40)
    with world(count=40, percent=50) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        stable_keys = [key for key, kind in routed.items() if kind == "stable"]
        c.check("the corpus holds both kinds", len(canary_keys) >= 5 and len(stable_keys) >= 5)
        w.loader.broken.add(CANDIDATE)
        first = ask(w, canary_keys[0])
        c.check(
            "a failing canary falls back to the stable model with 200",
            first.status == 200 and first.body["model_version"] == PRODUCTION and first.body["fallback"] is True,
        )
        for key in canary_keys[1:4]:
            ask(w, key)
        c.check("three failures eject the canary", w.api.health().body[HAI]["candidate"] == "ejected")
        before = len(w.loader.loaded)
        after = ask(w, canary_keys[4])
        c.check("an ejected canary is not asked again", after.status == 200 and after.body["fallback"] is True and after.body["served_by"] == "stable")
        c.check("every stable request still answers 200 with the stable model", all(ask(w, key).body["model_version"] == PRODUCTION for key in stable_keys))
        c.check(
            "the fallback rows record the routed version and the served one",
            any(row["routed_version"] == CANDIDATE and row["model_version"] == PRODUCTION and row["fallback"] for row in rows_of(w)),
        )
        c.check("no model was loaded again by failing", len(w.loader.loaded) == before)
    with world(count=40, percent=50) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        w.loader.broken.add(PRODUCTION)
        stable_failed = [ask(w, key) for key, kind in routed.items() if kind == "stable"]
        canary_served = [ask(w, key) for key, kind in routed.items() if kind == "canary"]
        c.check("a failing stable model gives 503 for its own requests", bool(stable_failed) and all(r.status == 503 for r in stable_failed))
        c.check(
            "the canary still answers its own requests",
            bool(canary_served) and all(r.status == 200 and r.body["model_version"] == CANDIDATE for r in canary_served),
        )
        c.check("a failed answer leaves no prediction row", all(row["model_version"] == CANDIDATE for row in rows_of(w)))
    with world(count=40, percent=50, deployment=False) as w:
        w.loader.unloadable.add(CANDIDATE)
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=50,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        w.api.refresh()
        statuses = {ask(w, key).status for key in keys_}
        c.check(
            "a canary that cannot load leaves the stable model serving every request", statuses == {200} and w.api.health().body[HAI]["candidate"] == "failed"
        )


def case_recovered_model(c: Checker) -> None:
    """A model that failed to load while a dependency was down loads on a later refresh. An ejected canary stays ejected until a new deployment."""
    keys_ = hospital_keys(40)
    with world(count=40, percent=50, deployment=False) as w:
        w.loader.unloadable.add(CANDIDATE)
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=50,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        w.api.refresh()
        c.check("a canary that cannot load is failed", w.api.health().body[HAI]["candidate"] == "failed")
        w.loader.unloadable.discard(CANDIDATE)
        w.clock.now += 5.0
        ask(w, keys_[0])
        c.check("a request retries no load", w.loader.attempts.count(CANDIDATE) == 1 and w.api.health().body[HAI]["candidate"] == "failed")
        refreshed(w)
        c.check("the next refresh loads the recovered canary", w.api.health().body[HAI]["candidate"] == CANDIDATE)
        c.check("and the canary then serves its share", "canary" in {ask(w, key).body["served_by"] for key in keys_})
        attempts = len(w.loader.attempts)
        refreshed(w)
        c.check("a loaded model is not loaded again by a later refresh", len(w.loader.attempts) == attempts)
        w.loader.unloadable.add(CANDIDATE)
        w.loader.unloadable.add("5")
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version="5",
            percent=30,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_2,
        )
        refreshed(w)
        c.check("a new candidate that cannot load is failed while the stable model serves", w.api.health().body[HAI]["candidate"] == "failed")
        refreshed(w)
        c.check("a failing load is tried once per refresh", w.loader.attempts.count("5") == 2)
    with world(count=40, percent=50, deployment=False) as w:
        w.loader.unloadable.add(PRODUCTION)
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=50,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        w.api.refresh()
        c.check("a stable model that cannot load makes the service unready", w.api.health().status == 503)
        w.loader.unloadable.discard(PRODUCTION)
        refreshed(w)
        c.check("the recovered stable model makes the service ready", w.api.health().status == 200 and w.api.health().body[HAI]["stable"] == PRODUCTION)
    with world(count=40, percent=50, deployment=False) as w:
        w.loader.unloadable.add(CANDIDATE)
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=50,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        w.api.refresh()
        w.loader.unloadable.discard(CANDIDATE)
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=40,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_2,
        )
        refreshed(w)
        c.check("a new deployment of the same failed version loads it", w.api.health().body[HAI]["candidate"] == CANDIDATE)
    with world(count=40, percent=50) as w:
        canary_keys = [key for key in keys_ if canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) == "canary"]
        w.loader.broken.add(CANDIDATE)
        for key in canary_keys[:4]:
            ask(w, key)
        c.check("three failed predictions eject the canary", w.api.health().body[HAI]["candidate"] == "ejected")
        w.loader.broken.discard(CANDIDATE)
        attempts = w.loader.attempts.count(CANDIDATE)
        refreshed(w)
        c.check(
            "an ejected canary is not loaded again by a refresh",
            w.api.health().body[HAI]["candidate"] == "ejected" and w.loader.attempts.count(CANDIDATE) == attempts,
        )
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=40,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_2,
        )
        refreshed(w)
        c.check("the next deployment gives the ejected canary a fresh load", w.api.health().body[HAI]["candidate"] == CANDIDATE)


def case_rollback(c: Checker) -> None:
    """A rollback deployment removes the canary after the next refresh, releases its model and leaves the production alias untouched."""
    with world(count=40, percent=50) as w:
        c.check("the canary serves before the rollback", {ask(w, key).body["served_by"] for key in hospital_keys(40)} == {"stable", "canary"})
        outcome = deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_2)
        c.check("the rollback writes a deployment with no candidate", outcome.status == "written" and outcome.deployment.candidate_version is None)
        c.check(
            "a request before the next refresh still sees the old deployment",
            {ask(w, key).body["served_by"] for key in hospital_keys(40)} == {"stable", "canary"},
        )
        refreshed(w)
        replies = [ask(w, key) for key in hospital_keys(40)]
        c.check(
            "after the refresh every request is served by the stable model",
            all(r.status == 200 and r.body["served_by"] == "stable" and r.body["model_version"] == PRODUCTION for r in replies),
        )
        c.check("the canary model was released", w.loader.released == [CANDIDATE] and w.api.health().body[HAI]["candidate"] is None)
        c.check("the deployment id of the answers is the rollback's", {row["deployment_id"] for row in rows_of(w)[-40:]} == {RUN_2})
        c.check("the production alias was never written", w.registry.alias_writes == 0)
    with world() as w:
        current = w.store.read_active(HAI)
        w.store.replace_active(HAI, b"{ not json", None if current is None else current.token)
        refreshed(w)
        c.check("an unreadable deployment keeps the last good one", ask(w).status == 200 and w.api.health().body[HAI]["deployment_id"] == RUN_1)


def case_deploy(c: Checker) -> None:
    """Deploy reads the production alias and never moves it, retries have no second effect and every refusal writes nothing."""
    with world(deployment=False) as w:
        first = deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        c.check("the first deploy writes", first.status == "written" and first.deployment.stable_version == PRODUCTION)
        stored = w.store.read_active(HAI)
        again = deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        c.check("a retry changes nothing", again.status == "unchanged" and w.store.read_active(HAI) == stored and w.store.writes == 3)
        c.check(
            "a retry under the same id with other parameters is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version=CANDIDATE,
                    percent=30,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_1,
                )
            ),
        )
        c.check("the refused retry changed nothing", w.store.read_active(HAI) == stored)
        c.check(
            "the candidate must differ from production",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version=PRODUCTION,
                    percent=10,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_2,
                )
            ),
        )
        c.check(
            "an unknown version is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version="99",
                    percent=10,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_2,
                )
            ),
        )
        w.registry.versions["5"] = {}
        c.check(
            "a version without a completed bundle is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version="5",
                    percent=10,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_2,
                )
            ),
        )
        for percent in (0, 51, -1):
            c.check(f"a canary percent of {percent} is refused", refused(partial(canary_deploy, w, percent)))
        c.check(
            "a rollback with a candidate is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=CANDIDATE, percent=0, mode="stable", deployment_id=RUN_2
                )
            ),
        )
        other = "hai_model_HAI_2"
        with mock.patch.object(w.registry, "get_model_version_by_alias", lambda name, alias: SimpleNamespace(name=other, version=PRODUCTION, tags={})):
            text = refusal_text(partial(canary_deploy, w, 10))
        c.check(f"a production answer for another registered model is refused without its name ({text!r})", "another name" in text and other not in text)
        with mock.patch.object(w.registry, "hai_type", "HAI_2"):
            text = refusal_text(partial(canary_deploy, w, 10))
        c.check(f"a candidate answer for another registered model is refused without its name ({text!r})", "another name" in text and other not in text)
        with mock.patch.dict(w.registry.versions):
            del w.registry.versions[CANDIDATE]
            text = refusal_text(partial(canary_deploy, w, 10))
        c.check(f"a version that the registered model does not have is still named as missing ({text!r})", f"has no version {CANDIDATE}" in text)
        w.registry.aliases.clear()
        c.check(
            "a deploy with no production model is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version=CANDIDATE,
                    percent=10,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_3,
                )
            ),
        )
        c.check("the refusals changed nothing and the alias was never written", w.store.read_active(HAI) == stored and w.registry.alias_writes == 0)
        w.registry.aliases["production"] = PRODUCTION
        c.check(
            "a deployment id that is not a run id is refused",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version=CANDIDATE,
                    percent=10,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id="../x",
                )
            ),
        )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        store = manifests.FileManifestStore(Path(folder))
        store.put_history(HAI, RUN_1, b"a")
        c.check("history refuses other content under an existing id", refused(lambda: store.put_history(HAI, RUN_1, b"b")))
        store.replace_active(HAI, b"a", None)
        c.check("a replace with a stale token is refused", refused(lambda: store.replace_active(HAI, b"b", "stale")))


class StoredObject:
    """The body of an object the S3 stand-in returns."""

    def __init__(self, data: bytes) -> None:
        self.data = data

    def read(self) -> bytes:
        return self.data


def s3_error(code: str, operation: str = "PutObject") -> Exception:
    """The error that a client raises when S3 answers a call with this code."""
    from botocore.exceptions import ClientError

    return ClientError({"Error": {"Code": code, "Message": "synthetic"}}, operation)


class S3Client:
    """A stand-in for the boto3 S3 client with the conditional writes the manifest store uses: ETag matches and create-only writes."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[str, bytes]] = {}
        self.puts = 0

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        key = arguments["Key"]
        if key not in self.objects:
            raise s3_error("NoSuchKey", "GetObject")
        etag, data = self.objects[key]
        return {"ETag": etag, "Body": StoredObject(data)}

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        names = [{"Key": key} for key in sorted(self.objects) if key.startswith(arguments["Prefix"])]
        return {"KeyCount": len(names), "Contents": names, "IsTruncated": False}

    def put_object(self, **arguments: Any) -> None:
        key, create_only, match = arguments["Key"], arguments.get("IfNoneMatch"), arguments.get("IfMatch")
        failed = (create_only == "*" and key in self.objects) or (match is not None and (key not in self.objects or self.objects[key][0] != match))
        if failed:
            raise s3_error("PreconditionFailed")
        self.puts += 1
        self.objects[key] = (f'"etag{self.puts}"', bytes(arguments["Body"]))


def run_deploy_job(client: S3Client, registry: Registry, run: str, environment: Mapping[str, str], arguments: Sequence[str] = ()) -> tuple[int, str, str]:
    """The ``serve_deploy`` entry point as the task starts it: its arguments and environment, with the cloud clients replaced."""
    out, err = io.StringIO(), io.StringIO()
    modules = {
        "boto3": SimpleNamespace(client=lambda name, config=None: client),
        "botocore.config": SimpleNamespace(Config=lambda **settings: settings),
        "mlflow": SimpleNamespace(MlflowClient=lambda: registry),
    }
    with (
        mock.patch.dict(sys.modules, modules),
        mock.patch.dict("os.environ", dict(environment), clear=True),
        mock.patch.object(sys, "argv", ["deploy_job", "--run", run, *arguments]),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        try:
            code = deploy_job.main()
        except SystemExit as stop:
            code = int(str(stop.code))
    return code, out.getvalue(), err.getvalue()


def case_deploy_job(c: Checker) -> None:
    """The serve job as the task runs it: the checked request arrives in the environment, records go to the one fixed prefix and a refusal writes nothing."""
    request = {"hai_type": HAI, "candidate_version": CANDIDATE, "percent": 10, "deploy_mode": "canary", "canary_ttl_hours": TTL_HOURS, "research_run": RESEARCH}
    environment = {"SERVING_REQUEST": json.dumps(request), **MANIFEST_STORE}
    client, registry = S3Client(), Registry()
    code, out, err = run_deploy_job(client, registry, RUN_1, environment)
    printed = json.loads(out) if out.strip() else {}
    c.check("the job deploys and prints the result", code == 0 and printed.get("status") == "written" and printed.get("candidate_version") == CANDIDATE)
    c.check(
        "the records are under the fixed prefix and nowhere else",
        sorted(client.objects)
        == [
            f"serving/deployments/active/{HAI}.json",
            f"serving/deployments/canaries/{HAI}/{RESEARCH}-{CANDIDATE}.json",
            f"serving/deployments/history/{HAI}/{RUN_1}.json",
        ],
    )
    before = dict(client.objects)
    code, out, err = run_deploy_job(client, registry, RUN_1, environment)
    c.check("a retry changes nothing", code == 0 and json.loads(out or "{}").get("status") == "unchanged" and client.objects == before)
    refusals = {
        "no request": {k: v for k, v in environment.items() if k != "SERVING_REQUEST"},
        "a request that is not JSON": {**environment, "SERVING_REQUEST": "{"},
        "a request with a field too many": {**environment, "SERVING_REQUEST": json.dumps({**request, "extra": 1})},
        "a percent above the limit": {**environment, "SERVING_REQUEST": json.dumps({**request, "percent": 90})},
        "a manifest address that is not S3": {**environment, "MODEL_API_MANIFEST_URI": "records/folder"},
        "no manifest address": {k: v for k, v in environment.items() if k != "MODEL_API_MANIFEST_URI"},
    }
    for label, changed in refusals.items():
        fresh = S3Client()
        code, out, err = run_deploy_job(fresh, registry, RUN_2, changed)
        c.check(f"{label} exits 2 with the refusal message and writes nothing", code == 2 and "serve_deploy refused" in err and not fresh.objects and not out)
    fresh = S3Client()
    try:
        run_deploy_job(fresh, registry, RUN_2, {name: value for name, value in environment.items() if name != data_key.VARIABLE})
        refusal = ""
    except data_key.DataKeyError as error:
        refusal = str(error)
    c.check("a task without the data key is refused by name and writes nothing", data_key.VARIABLE in refusal and not fresh.objects)
    code, _, err = run_deploy_job(client, registry, RUN_1, {**environment, "SERVING_REQUEST": json.dumps({**request, "percent": 30})})
    c.check("a retry under the same id with another request is refused", code == 2 and "serve_deploy refused" in err and client.objects == before)
    stable = {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None}
    fresh = S3Client()
    code, out, err = run_deploy_job(fresh, registry, RUN_3, environment | {"SERVING_REQUEST": json.dumps(stable)})
    printed = json.loads(out) if out.strip() else {}
    c.check(
        "a stable request writes the production version alone",
        code == 0 and printed.get("stable_version") == PRODUCTION and printed.get("candidate_version") is None and printed.get("percent") == 0,
    )
    code, out, err = run_deploy_job(fresh, registry, RUN_3, environment | {"SERVING_REQUEST": json.dumps(stable)}, ["--request", "request.json"])
    c.check("the job takes no request file", code == 2 and "unrecognized arguments" in err and not out)
    c.check("no run moved the production alias", registry.alias_writes == 0)


class LostWrite(manifests.FileManifestStore):
    """A manifest store whose active write is acknowledged and never lands, as a lost write the deploy has to notice."""

    def replace_active(self, hai_type: str, body: bytes, token: str | None) -> Any:
        return None


class AlteredWrite(manifests.FileManifestStore):
    """A manifest store that persists the active record with one field changed, as a write the service would refuse or misread."""

    def __init__(self, folder: Path, field: str, value: Any) -> None:
        super().__init__(folder)
        self.field, self.value = field, value

    def replace_active(self, hai_type: str, body: bytes, token: str | None) -> Any:
        altered = json.loads(body) | {self.field: self.value}
        return super().replace_active(hai_type, json.dumps(altered).encode(), token)


def case_deploy_verifies_the_active_version(c: Checker) -> None:
    """A deploy reports success only when the active deployment read back is the one it wrote, with the production version as stable and no candidate."""
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        store = LostWrite(Path(folder))
        refused = rejected(
            lambda: deploy.run(registry=Registry(), manifests=store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_1)
        )
        c.check("a stable deploy whose active write did not land is refused", refused and store.read_active(HAI) is None)
    for changed, value in (("hai_type", "HAI_2"), ("sequence", 9)):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            altered = AlteredWrite(Path(folder), changed, value)
            refused = rejected(
                lambda altered=altered: deploy.run(
                    registry=Registry(), manifests=altered, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_1
                )
            )
            c.check(f"a stable deploy whose active record has another {changed} is refused", refused)
            retry = rejected(
                lambda folder=folder: deploy.run(
                    registry=Registry(),
                    manifests=manifests.FileManifestStore(Path(folder)),
                    hai_type=HAI,
                    candidate_version=None,
                    percent=0,
                    mode="stable",
                    deployment_id=RUN_1,
                )
            )
            c.check(f"the retry of that deploy keeps refusing the record with another {changed}", retry)
    with world(deployment=False) as w:
        outcome = deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_1)
        active = w.store.read_active(HAI)
        read_back = canary.Deployment.parse(active.body) if active is not None else None
        c.check(
            "a stable deploy leaves the production version active with no candidate",
            outcome.status == "written"
            and read_back is not None
            and (read_back.stable_version, read_back.candidate_version, read_back.percent) == (PRODUCTION, None, 0),
        )


def active_body(store: Any) -> bytes:
    """The body of the active deployment record of the test type, which the case has written."""
    stored = store.read_active(HAI)
    if stored is None:
        raise AssertionError("no active deployment is written")
    return bytes(stored.body)


def traffic_of(w: World, count: int = 200) -> dict[str, int]:
    """How many of the first ``count`` hospital-windows each model version answers, after the API refreshed."""
    refreshed(w)
    counts: dict[str, int] = {}
    for key in hospital_keys(count):
        version = str(ask(w, key).body.get("model_version"))
        counts[version] = counts.get(version, 0) + 1
    return counts


def case_canary_expiry(c: Checker) -> None:
    """The API serves a canary's share only while the wall clock is inside its recorded lifetime. After it, before it began, or on a record whose lifetime is
    missing, malformed or beyond the bound, it serves the stable version alone, with no step and no refresh in between. A stable deployment has no expiry."""
    with world(count=200, percent=10, rate=10**6, burst=10**6, capacity=10**6) as w:
        written = canary.Deployment.parse(active_body(w.store))
        c.check(
            "a canary deployment carries its write time and its expiry, a fixed number of hours later",
            (written.written_at, written.expires_at) == (NOW, NOW + TTL_HOURS * 3600),
        )
        c.check("before its expiry the canary serves its share", set(traffic_of(w)) == {PRODUCTION, CANDIDATE})
        w.wall.now = NOW + TTL_HOURS * 3600 - 1
        c.check("one second before its expiry it still does", CANDIDATE in traffic_of(w))
        w.wall.now = NOW + TTL_HOURS * 3600
        c.check("at its expiry it serves nothing, with no refresh and no later step", traffic_of(w) == {PRODUCTION: 200})
        w.wall.now = NOW + 365 * 86_400
        c.check("and a year later still nothing", traffic_of(w) == {PRODUCTION: 200})
        w.wall.now = NOW - 1
        c.check("a clock behind the write time (skew) serves the stable version alone", traffic_of(w) == {PRODUCTION: 200})
        w.wall.now = NOW + 60
        c.check("a clock inside the lifetime serves the canary again", CANDIDATE in traffic_of(w))
    base = {"version": 1, "hai_type": HAI, "deployment_id": RUN_1, "stable_version": PRODUCTION, "candidate_version": CANDIDATE, "percent": 10, "sequence": 1}
    ttl = TTL_HOURS * 3600
    variants: dict[str, dict[str, Any]] = {
        "no written time and no expiry": {},
        "no expiry": {"written_at": NOW},
        "no written time": {"expires_at": NOW + ttl},
        "an expiry that is text": {"written_at": NOW, "expires_at": str(NOW + ttl)},
        "a written time that is text": {"written_at": str(NOW), "expires_at": NOW + ttl},
        "a boolean expiry": {"written_at": NOW, "expires_at": True},
        "a fractional expiry": {"written_at": NOW, "expires_at": NOW + ttl + 0.5},
        "an expiry that is null": {"written_at": NOW, "expires_at": None},
        "an expiry before the write": {"written_at": NOW, "expires_at": NOW - 10},
        "an expiry equal to the write": {"written_at": NOW, "expires_at": NOW},
        "a negative lifetime": {"written_at": NOW + ttl, "expires_at": NOW},
        "a lifetime beyond the bound": {"written_at": NOW, "expires_at": NOW + canary.MAX_TTL_HOURS * 3600 + 1},
        "an expiry far in the future": {"written_at": NOW, "expires_at": NOW + 10 * 365 * 86_400},
    }
    for label, fields in variants.items():
        with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
            record = json.dumps(base | fields).encode()
            w.store.replace_active(HAI, record, None)
            c.check(f"a canary record with {label} serves the stable version alone", traffic_of(w) == {PRODUCTION: 200})
    with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
        w.store.replace_active(HAI, json.dumps(base | {"written_at": NOW, "expires_at": NOW + ttl}).encode(), None)
        c.check("the same record with a good lifetime serves its share", CANDIDATE in traffic_of(w))
    with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
        deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_1)
        document = json.loads(active_body(w.store))
        w.wall.now = NOW + 365 * 86_400
        c.check(
            "a stable deployment carries no expiry and serves for ever",
            "written_at" not in document and "expires_at" not in document and traffic_of(w) == {PRODUCTION: 200},
        )
    c.check(
        "a stable deployment cannot be given an expiry",
        rejected(lambda: canary.Deployment(HAI, RUN_1, PRODUCTION, None, 0, written_at=NOW, expires_at=NOW + ttl)),
    )
    with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
        deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        w.registry.aliases["production"] = CANDIDATE
        deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_2)
        c.check(
            "only a promotion turns a canary into stable: the stable deployment replaces the canary and serves the promoted version",
            traffic_of(w) == {CANDIDATE: 200},
        )


def case_deploy_expiry(c: Checker) -> None:
    """A canary deploy needs a lifetime within the bound and a write time, writes both, and a retry never extends them. A stable deploy takes none."""

    def run(mode: str = "canary", ttl: Any = TTL_HOURS, now: Any = NOW, run_id: str = RUN_1, folder: Any = None, research: Any = RESEARCH) -> deploy.Outcome:
        return deploy.run(
            registry=Registry(),
            manifests=manifests.FileManifestStore(folder),
            hai_type=HAI,
            candidate_version=CANDIDATE if mode == "canary" else None,
            percent=10 if mode == "canary" else 0,
            mode=mode,
            deployment_id=run_id,
            canary_ttl_hours=ttl,
            now=now,
            research_run=research if mode == "canary" else None,
        )

    for label, arguments in (
        ("no lifetime", {"ttl": None}),
        ("a lifetime of zero", {"ttl": 0}),
        ("a negative lifetime", {"ttl": -1}),
        ("a lifetime beyond the bound", {"ttl": canary.MAX_TTL_HOURS + 1}),
        ("a boolean lifetime", {"ttl": True}),
        ("a fractional lifetime", {"ttl": 1.5}),
        ("no write time", {"now": None}),
        ("a boolean write time", {"now": True}),
        ("a zero write time", {"now": 0}),
    ):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            c.check(
                f"a canary deploy with {label} is refused and writes nothing",
                rejected(lambda folder=folder, arguments=arguments: run(folder=Path(folder), **arguments)) and not list(Path(folder).rglob("*.json")),
            )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        c.check("a stable deploy with a lifetime is refused", rejected(lambda: run("stable", folder=Path(folder))))
        c.check("a stable deploy with a lifetime and no write time is refused", rejected(lambda: run("stable", now=None, folder=Path(folder))))
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        written = run(ttl=canary.MAX_TTL_HOURS, folder=Path(folder)).deployment
        c.check("the longest lifetime is allowed", written.expires_at == NOW + canary.MAX_TTL_HOURS * 3600)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        first = run(folder=Path(folder)).deployment
        again = run(now=NOW + 3600, folder=Path(folder))
        document = json.loads(active_body(manifests.FileManifestStore(Path(folder))))
        c.check(
            "a retry of the same deployment later changes nothing and does not extend the expiry",
            again.status == "unchanged"
            and (again.deployment.written_at, again.deployment.expires_at) == (first.written_at, first.expires_at)
            and document["expires_at"] == NOW + TTL_HOURS * 3600,
        )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        run(folder=Path(folder))
        later = run(now=NOW + 3600, run_id=RUN_2, folder=Path(folder)).deployment
        c.check(
            "a new run id for the same research canary is a new deployment that keeps the first write time and expiry",
            (later.written_at, later.expires_at) == (NOW, NOW + TTL_HOURS * 3600) and later.sequence == 2 and later.deployment_id == RUN_2,
        )
        ended = NOW + TTL_HOURS * 3600
        before = sorted(path.name for path in Path(folder).rglob("*.json"))
        c.check(
            "a new run id for the same research canary at or after its expiry is refused and writes nothing",
            all(rejected(lambda at=at: run(now=at, run_id=RUN_3, folder=Path(folder))) for at in (ended, ended + 3600))
            and sorted(path.name for path in Path(folder).rglob("*.json")) == before,
        )
        again = run(now=ended + 3600, run_id=RUN_2, folder=Path(folder))
        c.check("a retry of the deployment that is active after the expiry is unchanged", again.status == "unchanged" and again.deployment.expires_at == ended)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        run(folder=Path(folder))
        c.check(
            "another research canary is refused a lifetime of the candidate while the deployment of the first holds one that it cannot be shown to own",
            rejected(lambda: run(now=NOW + 3600, run_id=RUN_2, folder=Path(folder), research="research_bbbbbbb2")),
        )
        deploy.run(
            registry=Registry(),
            manifests=manifests.FileManifestStore(Path(folder)),
            hai_type=HAI,
            candidate_version=None,
            percent=0,
            mode="stable",
            deployment_id=RUN_3,
        )
        other = run(now=NOW + 3600, run_id=RUN_2, folder=Path(folder), research="research_bbbbbbb2").deployment
        c.check(
            "another research canary has a lifetime of its own once the first is replaced",
            other.written_at == NOW + 3600 and other.expires_at == NOW + 3600 + TTL_HOURS * 3600 and other.sequence == 3,
        )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        crashing = CrashingStore(Path(folder))
        crashing.crash_next_replace = True
        with contextlib.suppress(OSError):
            deploy.run(
                registry=Registry(),
                manifests=crashing,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                percent=10,
                mode="canary",
                deployment_id=RUN_1,
                canary_ttl_hours=TTL_HOURS,
                now=NOW,
                research_run=RESEARCH,
            )
        finished = run(now=NOW + 3600, folder=Path(folder)).deployment
        c.check("a deploy that stopped after its binding finishes on its retry with the first expiry", finished.expires_at == NOW + TTL_HOURS * 3600)
    for label, research_arguments in (
        ("no research run", {"research": None}),
        ("a malformed research run", {"research": "latest"}),
    ):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            c.check(
                f"a canary deploy with {label} is refused and writes nothing",
                rejected(lambda folder=folder, research_arguments=research_arguments: run(folder=Path(folder), **research_arguments))
                and not list(Path(folder).rglob("*.json")),
            )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        c.check(
            "a stable deploy with a research run is refused",
            rejected(
                lambda: deploy.run(
                    registry=Registry(),
                    manifests=manifests.FileManifestStore(Path(folder)),
                    hai_type=HAI,
                    candidate_version=None,
                    percent=0,
                    mode="stable",
                    deployment_id=RUN_1,
                    research_run=RESEARCH,
                )
            ),
        )


def case_manual_run_cannot_renew(c: Checker) -> None:
    """The shipped serve form, the launch preflight and the deploy job against the manifest store: a canary has the lifetime of its first deployment, and a
    manual run under another run id for the same research canary neither renews it nor opens a new traffic window after a stored hold."""
    from orchestration import training_contract
    from scripts.orchestration import airflow_mode_cases as air

    challenger = {"model": "m2", "version": CANDIDATE, "verdict": "pass", "source_run": "mlrun4"}
    first_expiry = NOW + TTL_HOURS * 3600
    active_key = f"serving/deployments/active/{HAI}.json"

    def submit(rig: Any, client: S3Client, registry: Registry, run_id: str, now: int) -> tuple[bool, int, dict[str, Any]]:
        """Submit the form of one run, then run the job it launched at ``now``: whether the form passed, the job's exit code and the active record."""
        rig.stage_runs(run_id)
        with (
            mock.patch.dict(os.environ, {data_key.VARIABLE: STAND_IN_DATA_KEY}),
            air.world(rig, "serving_deploy_dag", air.SERVE_CANARY | {"run_id": run_id}) as current,
        ):
            current.strict_enum = True
            before = rig.tasks_started()
            states = current.run_dag("serving_deploy_dag.py")
            launched = rig.tasks_started() > before
            code = 0
            if launched:
                environment = rig.environment(before)["serve"] | MANIFEST_STORE
                with mock.patch.object(deploy_job.time, "time", return_value=float(now)):
                    code, _, _ = run_deploy_job(client, registry, run_id, environment)
        stored = client.objects.get(active_key)
        return set(states.values()) == {"success"}, code, json.loads(stored[1]) if stored else {}

    def traffic_at(client: S3Client, when: float) -> dict[str, int]:
        with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
            w.store.replace_active(HAI, client.objects[active_key][1], None)
            w.wall.now = when
            return traffic_of(w)

    def fresh() -> tuple[Any, S3Client, Registry]:
        rig = air.Rig()
        air.research_record_of(rig, challenger)
        return rig, S3Client(), Registry()

    rig, client, registry = fresh()
    passed, code, first = submit(rig, client, registry, RUN_1, NOW)
    c.check("the first form deploys the canary with its lifetime", passed and code == 0 and first.get("expires_at") == first_expiry)
    passed, code, again = submit(rig, client, registry, RUN_1, NOW + 3600)
    c.check("the same form again changes nothing", passed and code == 0 and again == first)
    c.check("the canary serves its share before the expiry", CANDIDATE in traffic_at(client, first_expiry - 1))

    rig, client, registry = fresh()
    submit(rig, client, registry, RUN_1, NOW)
    passed, code, second = submit(rig, client, registry, RUN_2, NOW + 3600)
    c.check(
        "a manual run under another run id keeps the first expiry and write time and mints no new lifetime",
        passed and code == 0 and second.get("deployment_id") == RUN_2 and second.get("sequence") == 2 and second.get("expires_at") == first_expiry,
    )
    c.check("the canary of the second run stops getting traffic at the first expiry", traffic_at(client, first_expiry + 3600) == {PRODUCTION: 200})
    c.check("the second run is also served only before the first expiry", CANDIDATE in traffic_at(client, first_expiry - 1))
    c.check("no run moved the production alias", registry.alias_writes == 0)
    before = dict(client.objects)
    passed, code, _ = submit(rig, client, registry, "serving_aaaaaaa4", first_expiry + 3600)
    c.check("a manual run under another run id after the expiry opens no new window and writes nothing", code == 2 and client.objects == before)
    c.check("the expired canary still serves the stable version alone", traffic_at(client, first_expiry + 7200) == {PRODUCTION: 200})

    rig, client, registry = fresh()
    submit(rig, client, registry, RUN_1, NOW)
    hold = {
        "schema": 1,
        "research_run": air.SERVE_RESEARCH,
        "hai_type": HAI,
        "model": "m2",
        "version": CANDIDATE,
        "decision": "hold",
        "failed": ["requests_answered"],
    }
    rig.stage.objects[air.record_key("canary", air.SERVE_RESEARCH, HAI)] = json.dumps(hold).encode()
    before = dict(client.objects)
    started = rig.tasks_started()
    passed, code, held = submit(rig, client, registry, RUN_2, NOW + 3600)
    c.check(
        "a manual run after a stored hold is refused before any task starts and writes nothing",
        not passed and rig.tasks_started() == started and client.objects == before and held.get("deployment_id") == RUN_1,
    )
    c.check("the held canary stops getting traffic at its first expiry", traffic_at(client, first_expiry + 3600) == {PRODUCTION: 200})
    for label, changed in (
        ("a result of another candidate", hold | {"version": "5"}),
        ("a result with no decision", {k: v for k, v in hold.items() if k != "decision"}),
    ):
        rig.stage.objects[air.record_key("canary", air.SERVE_RESEARCH, HAI)] = json.dumps(changed).encode()
        passed, code, _ = submit(rig, client, registry, RUN_2, NOW + 3600)
        c.check(f"a manual run after {label} is refused and writes nothing", not passed and client.objects == before)

    rig, client, registry = fresh()
    chain_id = training_contract.chain_run_id(air.SERVE_RESEARCH, HAI, "canary_deploy")
    old_record = canary.Deployment(HAI, chain_id, PRODUCTION, CANDIDATE, 10, 1, NOW, first_expiry).dump()
    client.objects[f"serving/deployments/history/{HAI}/{chain_id}.json"] = ('"old1"', old_record)
    client.objects[active_key] = ('"old2"', old_record)
    before = dict(client.objects)
    passed, code, _ = submit(rig, client, registry, RUN_2, first_expiry + 3600)
    c.check(
        "a manual run after the expiry over a deployment written before the binding existed opens no new window and writes nothing",
        code == 2 and client.objects == before,
    )
    c.check("that expired canary serves the stable version alone", traffic_at(client, first_expiry + 3600) == {PRODUCTION: 200})
    passed, code, kept = submit(rig, client, registry, RUN_3, first_expiry - 3600)
    c.check(
        "a manual run before that expiry keeps the first expiry", passed and code == 0 and kept.get("expires_at") == first_expiry and kept.get("sequence") == 2
    )


def case_canary_upgrade_state(c: Checker) -> None:
    """Canary deployments written before the binding existed keep their lifetime: the first deployment of a research canary is found by its deterministic
    chain id and its times carry into the new binding, a lifetime whose research canary cannot be established refuses the deploy, and nothing is written."""
    from orchestration import training_contract

    chain_id = training_contract.chain_run_id(RESEARCH, HAI, "canary_deploy")
    first_expiry = NOW + TTL_HOURS * 3600

    def old_record(deployment_id: str, written: Any, expires: Any, candidate: str = CANDIDATE, sequence: int = 1) -> bytes:
        return canary.Deployment(HAI, deployment_id, PRODUCTION, candidate, 10, sequence, written, expires).dump()

    def old_state(folder: str, history: bytes | None, active: bytes | None) -> manifests.FileManifestStore:
        store = manifests.FileManifestStore(Path(folder))
        if history is not None:
            store.put_history(HAI, json.loads(history)["deployment_id"], history)
        if active is not None:
            store.replace_active(HAI, active, None)
        return store

    def go(folder: str, run_id: str, now: int, research: str = RESEARCH) -> deploy.Outcome:
        return deploy.run(
            registry=Registry(),
            manifests=manifests.FileManifestStore(Path(folder)),
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            deployment_id=run_id,
            canary_ttl_hours=TTL_HOURS,
            now=now,
            research_run=research,
        )

    def files(folder: str) -> dict[str, bytes]:
        return {str(path.relative_to(folder)): path.read_bytes() for path in sorted(Path(folder).rglob("*.json"))}

    chain = old_record(chain_id, NOW, first_expiry)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        old_state(folder, chain, chain)
        before = files(folder)
        c.check(
            "a fresh run after the expiry of a deployment that has no binding is refused and writes nothing",
            all(rejected(lambda at=at: go(folder, RUN_2, at)) for at in (first_expiry, first_expiry + 3600)) and files(folder) == before,
        )
        kept = go(folder, RUN_2, NOW + 3600).deployment
        binding = json.loads(files(folder)[f"canaries/{HAI}/{RESEARCH}-{CANDIDATE}.json"])
        c.check(
            "a fresh run before the expiry carries the first write time and expiry into the binding and the new deployment",
            (kept.written_at, kept.expires_at, kept.sequence) == (NOW, first_expiry, 2)
            and (binding["written_at"], binding["expires_at"], binding["deployment_id"]) == (NOW, first_expiry, chain_id),
        )
        c.check("the carried lifetime then ends the canary like any bound one", rejected(lambda: go(folder, RUN_3, first_expiry + 1)))
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        renewed = old_record(RUN_1, NOW + 30 * 3600, NOW + 54 * 3600, sequence=2)
        old_state(folder, chain, None)
        old_state(folder, renewed, renewed)
        before = files(folder)
        c.check(
            "a deployment renewed before the binding existed does not hide the first lifetime of the chain deployment",
            rejected(lambda: go(folder, RUN_2, NOW + 31 * 3600)) and files(folder) == before,
        )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        old_state(folder, chain, chain)
        before = files(folder)
        again = go(folder, chain_id, first_expiry + 3600)
        c.check(
            "a retry of the chain deployment that has no binding is unchanged after the expiry and writes nothing",
            again.status == "unchanged" and (again.deployment.written_at, again.deployment.expires_at) == (NOW, first_expiry) and files(folder) == before,
        )
    for label, record in (
        ("a deployment under a manual run id", old_record(RUN_1, NOW, first_expiry)),
        ("a deployment of the candidate with a malformed expiry", old_record(RUN_1, NOW, "never")),
    ):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            old_state(folder, record, record)
            before = files(folder)
            c.check(
                f"a run over {label} that has no binding and no chain deployment is refused, as its lifetime cannot be established, and writes nothing",
                all(rejected(lambda at=at: go(folder, RUN_2, at)) for at in (NOW + 3600, first_expiry + 3600)) and files(folder) == before,
            )
            c.check(
                f"a retry of {label} that has no binding is refused and writes nothing",
                rejected(lambda: go(folder, RUN_1, NOW + 3600)) and files(folder) == before,
            )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        unclocked = old_record(RUN_1, None, None)
        old_state(folder, unclocked, unclocked)
        c.check("a retry of that unclocked deployment is unchanged", go(folder, RUN_1, NOW + 7200).status == "unchanged")
        fresh = go(folder, RUN_2, NOW + 3600).deployment
        c.check(
            "a deployment from before any expiry holds no lifetime, so the research canary gets its own",
            (fresh.written_at, fresh.expires_at, fresh.sequence) == (NOW + 3600, NOW + 3600 + TTL_HOURS * 3600, 2),
        )
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        stable = canary.Deployment(HAI, RUN_1, PRODUCTION, None, 0).dump()
        old_state(folder, stable, stable)
        fresh = go(folder, RUN_2, NOW + 3600).deployment
        c.check("a stable deployment holds no lifetime either", fresh.written_at == NOW + 3600 and fresh.sequence == 2)


def case_canary_retry_identity(c: Checker) -> None:
    """A deploy-job retry names its research canary: the saved deployment must belong to that canary's binding and keep its times, or the retry is refused."""
    other = "research_bbbbbbb2"
    request = {"hai_type": HAI, "candidate_version": CANDIDATE, "percent": 10, "deploy_mode": "canary", "canary_ttl_hours": TTL_HOURS, "research_run": RESEARCH}
    stable = {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None}
    client, registry = S3Client(), Registry()

    def job(run: str, body: dict[str, Any], now: int) -> tuple[int, dict[str, Any]]:
        environment = {"SERVING_REQUEST": json.dumps(body), **MANIFEST_STORE}
        with mock.patch.object(deploy_job.time, "time", return_value=float(now)):
            code, out, _ = run_deploy_job(client, registry, run, environment)
        return code, json.loads(out) if out.strip() else {}

    first_expiry = NOW + TTL_HOURS * 3600
    c.check("research A deploys its canary", job(RUN_1, request, NOW)[0] == 0)
    c.check("a stable deploy replaces it", job(RUN_3, stable, NOW + 3600)[0] == 0)
    later = first_expiry + 3600
    c.check("research B deploys the same candidate with a lifetime of its own after A ended", job(RUN_2, request | {"research_run": other}, later)[0] == 0)
    saved = json.loads(client.objects[f"serving/deployments/active/{HAI}.json"][1])
    c.check("B's deployment holds B's times", (saved["written_at"], saved["expires_at"]) == (later, later + TTL_HOURS * 3600))
    before = dict(client.objects)
    code, printed = job(RUN_2, request | {"research_run": other}, later + 3600)
    c.check("the retry naming B is unchanged", code == 0 and printed.get("status") == "unchanged" and client.objects == before)
    code, printed = job(RUN_2, request, later + 3600)
    c.check("the retry naming A over B's deployment is refused and writes nothing", code == 2 and not printed and client.objects == before)
    code, printed = job(RUN_1, request, later + 3600)
    c.check("the retry of A's replaced deployment is still refused as replaced", code == 2 and client.objects == before)


def case_expiry_is_not_requestable(c: Checker) -> None:
    """No request field sets, extends or removes an expiry: the closed request has the type and the mode only, the lifetime comes from the job table, the job
    refuses a lifetime outside the bound, and the job table schema bounds it."""
    from jsonschema import Draft202012Validator

    from orchestration import training_contract

    ok = {"hai_type": HAI, "deploy_mode": "canary"}
    for name in ("expires_at", "written_at", "canary_ttl_hours", "ttl", "expiry"):
        c.check(f"a closed request with {name} is refused", rejected(training_contract.serving_parameters_for, ok | {name: 99}))
    environment = MANIFEST_STORE
    request = {"hai_type": HAI, "candidate_version": CANDIDATE, "percent": 10, "deploy_mode": "canary", "canary_ttl_hours": TTL_HOURS, "research_run": RESEARCH}
    with mock.patch.object(deploy_job.time, "time", return_value=float(NOW)):
        client, registry = S3Client(), Registry()
        code, out, err = run_deploy_job(client, registry, RUN_1, environment | {"SERVING_REQUEST": json.dumps(request)})
        active = json.loads(client.objects[f"serving/deployments/active/{HAI}.json"][1]) if code == 0 else {}
        c.check(
            "the job stamps the write time from its clock and the expiry from the derived lifetime",
            (active.get("written_at"), active.get("expires_at")) == (NOW, NOW + TTL_HOURS * 3600),
        )
        for label, changed in (
            ("no lifetime", {k: v for k, v in request.items() if k != "canary_ttl_hours"}),
            ("a lifetime beyond the bound", request | {"canary_ttl_hours": canary.MAX_TTL_HOURS + 1}),
            ("a lifetime of zero", request | {"canary_ttl_hours": 0}),
            ("a stable request with a lifetime", {**request, "deploy_mode": "stable", "candidate_version": None, "percent": 0}),
            ("an expiry field", request | {"expires_at": NOW + 10**9}),
        ):
            fresh = S3Client()
            code, out, err = run_deploy_job(fresh, registry, RUN_2, environment | {"SERVING_REQUEST": json.dumps(changed)})
            c.check(f"the job refuses {label} and writes nothing", code == 2 and "serve_deploy refused" in err and not fresh.objects)
    table = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.json").read_text())
    schema = json.loads((ROOT / "config/orchestration/ecs_broker_jobs.schema.json").read_text())
    validator = Draft202012Validator(schema)
    c.check(
        "the shipped job table holds the lifetime of the serve job",
        table["jobs"]["serve"].get("canary_ttl_hours") == TTL_HOURS and not list(validator.iter_errors(table)),
    )
    for label, value in (("zero", 0), ("beyond the bound", canary.MAX_TTL_HOURS + 1), ("text", "24"), ("a boolean", True), ("a fraction", 1.5)):
        changed = json.loads(json.dumps(table))
        changed["jobs"]["serve"]["canary_ttl_hours"] = value
        c.check(f"the job table schema refuses a lifetime of {label}", bool(list(validator.iter_errors(changed))))
    missing = json.loads(json.dumps(table))
    del missing["jobs"]["serve"]["canary_ttl_hours"]
    c.check("the job table schema refuses a serve job with no lifetime", bool(list(validator.iter_errors(missing))))


def case_chain_rollout(c: Checker) -> None:
    """The promotion chain against the real deployment action, manifest store and API refresh: the canary is live before the check, a passed canary ends as
    the one stable version after the API refreshes, a held canary and one whose deployment or check failed end with the stable deployment, a canary whose
    stable deployment failed stops getting traffic at its expiry, and the notice says only what happened."""
    from orchestration import ecs_preflight, promotion_chain, training_contract
    from scripts.orchestration import research_chain_cases as chain

    keys_ = hospital_keys(200)

    def health(w: World) -> tuple[Any, ...]:
        refreshed(w)
        body = w.api.health().body[HAI]
        return (body["stable"], body["candidate"])

    def traffic(w: World) -> set[Any]:
        """The model versions that answer 200 hospital-windows, after the API refreshed."""
        refreshed(w)
        return {ask(w, key).body.get("model_version") for key in keys_}

    def recorder_for(research: str, challenger: dict[str, Any], decision: str | None = "promote") -> Any:
        """A recorder whose bucket holds the research record of the research run, and whose canary result, when there is one, is stored when the check runs."""
        recorder = chain.Recorder({})
        recorder.objects[training_contract.record_key("research", research, HAI)] = chain.research_record(HAI, challenger)
        if decision is not None:
            recorder.pending[training_contract.record_key("canary", research, HAI)] = chain.canary_record(
                HAI, decision, challenger=challenger, changes={"research_run": research}
            )
        return recorder

    def run_chain(
        w: World,
        recorder: Any,
        research: str = chain.RESEARCH,
        fail: tuple[str, str] | None = None,
        after_write: bool = False,
        release_fails: bool = False,
        check_fails: bool = False,
    ) -> tuple[chain.Passes, list[tuple[Any, ...]], dict[str, Any]]:
        """Run the chain of the research run against the world's registry, manifest store and API, then read what the API serves at the end of the chain and
        after the canary's lifetime, with no step in between."""
        seen: dict[str, Any] = {}

        def launch(step: str, run: str, params: dict[str, Any]) -> None:
            recorder.calls.append((step, params["hai_type"], run, params))
            if step == "canary_check":
                seen["at_the_check"] = health(w)
                if check_fails:
                    raise promotion_chain.StepFailed("the canary check task failed")
                recorder.objects.update(recorder.pending)
            if step == "serve_deploy":
                if fail == (step, params["deploy_mode"]) and not after_write:
                    raise promotion_chain.StepFailed(f"{step} {params['deploy_mode']} failed")
                values = ecs_preflight.serving_values(params, research, 10, recorder.read, TTL_HOURS)
                request = json.loads(values["SERVING_REQUEST"])
                deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=request["hai_type"],
                    candidate_version=request["candidate_version"],
                    percent=request["percent"],
                    mode=request["deploy_mode"],
                    deployment_id=run,
                    canary_ttl_hours=request["canary_ttl_hours"],
                    now=int(w.wall.now),
                    research_run=request["research_run"],
                )
                if fail == (step, params["deploy_mode"]):
                    raise promotion_chain.StepFailed(f"{step} {params['deploy_mode']} timed out after its write")
            if step == "promote":
                w.registry.aliases["production"] = params["model_version"]
            if step == "release_online" and release_fails:
                raise promotion_chain.StepFailed("the release task failed")

        failures = chain.run_chain(research, [HAI], launch, recorder.read)
        seen["after"] = health(w)
        seen["alias"] = w.registry.aliases["production"]
        seen["live"] = traffic(w)
        w.wall.now += TTL_HOURS * 3600
        seen["expired"] = traffic(w)
        return failures, recorder.calls, seen

    def scenario(decision: str | None = "promote", **options: Any) -> tuple[chain.Passes, list[tuple[Any, ...]], dict[str, Any]]:
        with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
            return run_chain(w, recorder_for(chain.RESEARCH, chain.CHALLENGER, decision), **options)

    def names(calls: list[tuple[Any, ...]]) -> list[str]:
        return [f"{call[0]}:{call[3]['deploy_mode']}" if call[0] == "serve_deploy" else str(call[0]) for call in calls]

    both, stable_only, promoted = {PRODUCTION, CANDIDATE}, {PRODUCTION}, {CANDIDATE}
    failures, calls, seen = scenario()
    c.check(
        "a passed canary is deployed first, checked, promoted, released, rolled out stable-only and then announced",
        failures == chain.CLEAN and names(calls) == ["serve_deploy:canary", "canary_check", "promote", "release_online", "serve_deploy:stable", "owner_notice"],
    )
    c.check("the API serves the canary when the check runs", seen["at_the_check"] == (PRODUCTION, CANDIDATE))
    c.check(
        "after the rollout the API serves the promoted version alone, and the stable deployment does not expire",
        seen["after"] == (CANDIDATE, None) and seen["alias"] == CANDIDATE and seen["live"] == promoted and seen["expired"] == promoted,
    )
    c.check("the notice says promoted", calls[-1][3]["outcome"] == "promoted")
    failures, calls, seen = scenario(release_fails=True)
    c.check(
        "a failed release is reported, nothing is rolled out and the notice says the promotion did not roll out",
        chain.reported(failures, ["release"], ["release"])
        and "serve_deploy:stable" not in names(calls)
        and calls[-1][3]["outcome"] == "promoted_not_rolled_out",
    )
    c.check(
        "the earlier deployment serves its canary share until it expires and then the stable version alone",
        seen["after"] == (PRODUCTION, CANDIDATE) and seen["alias"] == CANDIDATE and seen["live"] == both and seen["expired"] == stable_only,
    )
    failures, calls, seen = scenario(fail=("serve_deploy", "stable"))
    c.check(
        "a failed rollout is reported, the notice says the promotion did not roll out and the canary expires",
        chain.reported(failures, ["rollout"], ["rollout"])
        and calls[-1][3]["outcome"] == "promoted_not_rolled_out"
        and seen["live"] == both
        and seen["expired"] == stable_only,
    )
    failures, calls, seen = scenario("hold")
    c.check(
        "a stored hold rolls out the stable version alone, so the canary answers nothing from then on, and is announced held",
        failures == chain.CLEAN
        and names(calls) == ["serve_deploy:canary", "canary_check", "serve_deploy:stable", "owner_notice"]
        and calls[-1][3]["outcome"] == "held"
        and seen["at_the_check"] == (PRODUCTION, CANDIDATE)
        and seen["after"] == (PRODUCTION, None)
        and seen["alias"] == PRODUCTION
        and seen["live"] == stable_only
        and seen["expired"] == stable_only,
    )
    failures, calls, seen = scenario("hold", fail=("serve_deploy", "stable"))
    c.check(
        "a hold whose stable deploy failed is a failure, its notice says the canary did not end, and the canary serves its share until its expiry",
        chain.reported(failures, [], ["stable deploy"])
        and calls[-1][3]["outcome"] == "held_canary_not_ended"
        and seen["alias"] == PRODUCTION
        and seen["live"] == both
        and seen["expired"] == stable_only,
    )
    ended = ["serve_deploy:canary", "canary_check", "serve_deploy:stable", "owner_notice"]
    for label, decision, options in (
        ("a missing canary result", None, {}),
        ("a failed canary check", "promote", {"check_fails": True}),
    ):
        failures, calls, seen = scenario(decision, **options)
        c.check(
            f"{label} is a failure, and the stable deployment ends the canary at once, so it answers nothing from then on",
            chain.reported(failures, ["canary check"], ["canary check"])
            and names(calls) == ended
            and calls[-1][3]["outcome"] == "held"
            and seen["alias"] == PRODUCTION
            and seen["after"] == (PRODUCTION, None)
            and seen["live"] == stable_only
            and seen["expired"] == stable_only,
        )
    failures, calls, seen = scenario(fail=("serve_deploy", "canary"))
    c.check(
        "a canary deploy that failed before it wrote is checked by nobody, and the stable version is deployed alone",
        chain.reported(failures, ["canary deploy"], ["canary deploy"])
        and names(calls) == ["serve_deploy:canary", "serve_deploy:stable", "owner_notice"]
        and calls[-1][3]["outcome"] == "held"
        and seen["alias"] == PRODUCTION
        and seen["after"] == (PRODUCTION, None),
    )
    failures, calls, seen = scenario(fail=("serve_deploy", "canary"), after_write=True)
    c.check(
        "a canary deploy that timed out after it wrote is reported, and the stable deployment ends its canary at once",
        chain.reported(failures, ["canary deploy"], ["canary deploy"])
        and names(calls) == ["serve_deploy:canary", "serve_deploy:stable", "owner_notice"]
        and calls[-1][3]["outcome"] == "held"
        and seen["live"] == stable_only
        and seen["expired"] == stable_only,
    )
    with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
        w.registry.aliases.pop("production", None)
        recorder = recorder_for(chain.RESEARCH, chain.CHALLENGER, None)
        recorder.objects[training_contract.record_key("research", chain.RESEARCH, HAI)] = chain.research_record(HAI, chain.CHALLENGER, production=None)
        failures, calls, seen = run_chain(w, recorder)
        c.check(
            "with no Production model the first champion is promoted with no canary, rolled out stable-only by the real deploy action and announced",
            failures == chain.CLEAN
            and names(calls) == ["promote", "serve_deploy:stable", "owner_notice"]
            and calls[-1][3]["outcome"] == "promoted"
            and seen["alias"] == CANDIDATE
            and seen["after"] == (CANDIDATE, None)
            and seen["live"] == promoted
            and seen["expired"] == promoted,
        )
    other_research = training_contract.research_run_id("features_b45e0002")
    newer = {**chain.CHALLENGER, "version": "5"}
    with world(count=200, deployment=False, rate=10**6, burst=10**6, capacity=10**6) as w:
        first = run_chain(w, recorder_for(chain.RESEARCH, chain.CHALLENGER), release_fails=True)
        failures, calls, seen = run_chain(w, recorder_for(other_research, newer, "hold"), research=other_research, fail=("serve_deploy", "canary"))
        c.check(
            "after a promotion whose release failed, a failed next canary ends with a deployment of the version that production names",
            first[2]["after"] == (PRODUCTION, CANDIDATE)
            and first[2]["alias"] == CANDIDATE
            and seen["alias"] == CANDIDATE
            and names(calls) == ["serve_deploy:canary", "serve_deploy:stable", "owner_notice"]
            and calls[-1][3]["outcome"] == "held"
            and chain.reported(failures, ["canary deploy"], ["canary deploy"])
            and seen["after"] == (CANDIDATE, None)
            and seen["expired"] == promoted,
        )


def case_images(c: Checker) -> None:
    """The image list names the model API and page images, builds each from its own Dockerfile with the repository as context, and the platform stack
    gets their repositories behind one flag."""
    config = push_images.load_config()
    c.check("the image list is valid", push_images.check(config) == [])
    urls = {name: f"111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project_{name}_dev" for name in config["images"]}
    for name in ("model_api", "streamlit"):
        entry = config["images"].get(name, {})
        c.check(f"{name} is a build with its Dockerfile named", entry.get("kind") == "build" and entry.get("dockerfile") == f"services/{name}/Dockerfile")
        c.check(f"{name} runs only behind its flag", f"{name}_enabled" in str(entry.get("runs_as", "")))
        lines = push_images.plan(config, urls, "example_profile", "us-west-2", [name], DHI_LOGIN) if name in config["images"] else []
        c.check(
            f"the plan builds {name} from the repository root with its Dockerfile",
            any(line.startswith("docker build") and f"-f services/{name}/Dockerfile ." in line for line in lines),
        )
        signs_in = [index for index, line in enumerate(lines) if "docker login dhi.io --username exampleowner --password-stdin" in line]
        builds = [index for index, line in enumerate(lines) if line.startswith("docker build")]
        c.check(f"the plan of {name} signs in to dhi.io before it builds", len(signs_in) == 1 and bool(builds) and signs_in[0] < builds[0])
    platform = (ROOT / "infra/platform/main.tf").read_text()
    c.check(
        "the platform stack keeps the serving group of images.json only behind serving_enabled",
        'name if group == "serving"' in platform
        and "var.serving_enabled ? toset([]) : local.serving_images" in platform
        and {name for name, image in config["images"].items() if image.get("repository_group") == "serving"} == {"model_api", "streamlit"},
    )


def case_parameter_names(c: Checker) -> None:
    """The services stack injects the six parameters under the names the IAM stack lets the execution role read: one default per name on both sides."""
    iam: dict[str, str] = {}
    for name in ("variables.tf", "model_api_variables.tf"):
        iam |= secret_store.terraform_variables(ROOT / "infra/iam" / name)
    services: dict[str, str] = {}
    for name in ("model_api.tf", "streamlit.tf"):
        services |= secret_store.terraform_variables(ROOT / "infra/services" / name)
    pairs = {
        "model_api_key_hashes_name": "model_api_key_hashes_name",
        "model_api_writer_client_id_name": "aws_polaris_serving_client_id_name",
        "model_api_writer_client_credential_name": "aws_polaris_serving_client_secret_name",
        "model_api_mlflow_user_name": "model_api_mlflow_user_name",
        "model_api_mlflow_credential_name": "model_api_mlflow_credential_name",
        "streamlit_api_key_name": "streamlit_model_api_key_name",
    }
    for service_variable, iam_variable in pairs.items():
        found = services.get(service_variable)
        c.check(f"{service_variable} has the default of {iam_variable}", found is not None and found == iam.get(iam_variable))
    c.check("the six names are distinct", len({services.get(name) for name in pairs}) == len(pairs))
    pair_ids = [iam.get(f"aws_polaris_serving_client_{part}_name", "") for part in ("id", "secret")]
    c.check(
        "the serving pair names are the leaf names the catalog setup requires",
        [Path(name).name for name in pair_ids] == ["aws_polaris_serving_client_id", "aws_polaris_serving_client_secret"],
    )


def canary_deploy(w: World, percent: int) -> deploy.Outcome:
    return deploy.run(
        registry=w.registry,
        manifests=w.store,
        hai_type=HAI,
        candidate_version=CANDIDATE,
        percent=percent,
        mode="canary",
        canary_ttl_hours=TTL_HOURS,
        research_run=RESEARCH,
        now=NOW,
        deployment_id=RUN_2,
    )


class CrashingStore(manifests.FileManifestStore):
    """A file store whose next replace of the active record fails, as a deploy that stopped between its two writes."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.crash_next_replace = False

    def replace_active(self, hai_type: str, body: bytes, expected_token: str | None) -> None:
        if self.crash_next_replace:
            self.crash_next_replace = False
            raise OSError("synthetic stop between the history write and the active write")
        super().replace_active(hai_type, body, expected_token)


def case_deploy_order(c: Checker) -> None:
    """An older deploy that is retried never replaces a later deployment, and a deploy that stopped between its writes finishes on its retry."""
    with world(deployment=False) as w:

        def canary_run(run: str, version: str = CANDIDATE, percent: int = 10) -> deploy.Outcome:
            return deploy.run(
                registry=w.registry,
                manifests=w.store,
                hai_type=HAI,
                candidate_version=version,
                percent=percent,
                mode="canary",
                canary_ttl_hours=TTL_HOURS,
                research_run=RESEARCH,
                now=NOW,
                deployment_id=run,
            )

        def rollback_run(run: str) -> deploy.Outcome:
            return deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=run)

        canary_run(RUN_1)
        rollback_run(RUN_2)
        after_rollback = w.store.read_active(HAI)
        c.check("the rollback is active", after_rollback is not None and canary.Deployment.parse(after_rollback.body).candidate_version is None)
        c.check("a retry of the older canary deploy is refused", refused(lambda: canary_run(RUN_1)))
        c.check("and the refusal names the active one", refusal_text(lambda: canary_run(RUN_1)).startswith("another deployment is active in place of this one"))
        c.check("the refused retry left the rollback active", w.store.read_active(HAI) == after_rollback)
        c.check("a retry of the rollback changes nothing", rollback_run(RUN_2).status == "unchanged" and w.store.read_active(HAI) == after_rollback)
        later = canary_run(RUN_3, "5", 20)
        c.check("a new run still deploys after the refusal", later.status == "written" and later.deployment.candidate_version == "5")
        newest = w.store.read_active(HAI)
        c.check("each deployment is numbered one above the one it replaced", newest is not None and canary.Deployment.parse(newest.body).sequence == 3)
        c.check("a retry of the oldest deploy is still refused", refused(lambda: canary_run(RUN_1)))
        c.check("the production alias was never written", w.registry.alias_writes == 0)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        store = CrashingStore(Path(folder))
        registry = Registry()
        store.crash_next_replace = True
        stopped = False
        try:
            deploy.run(
                registry=registry,
                manifests=store,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                percent=10,
                mode="canary",
                canary_ttl_hours=TTL_HOURS,
                research_run=RESEARCH,
                now=NOW,
                deployment_id=RUN_1,
            )
        except OSError:
            stopped = True
        c.check("a deploy that stops between its writes leaves no active record", stopped and store.read_active(HAI) is None)
        finished = deploy.run(
            registry=registry,
            manifests=store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        active = store.read_active(HAI)
        c.check(
            "its retry finishes the same deployment",
            finished.status == "written" and active is not None and canary.Deployment.parse(active.body).deployment_id == RUN_1,
        )
        registry.aliases["production"] = "5"
        text = refusal_text(
            lambda: deploy.run(
                registry=registry,
                manifests=store,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                percent=10,
                mode="canary",
                canary_ttl_hours=TTL_HOURS,
                research_run=RESEARCH,
                now=NOW,
                deployment_id=RUN_1,
            )
        )
        c.check("a retry after the production alias moved is refused and names both versions", f"version {PRODUCTION}" in text and "version 5" in text)
        c.check("the refused retry left the recorded deployment active", store.read_active(HAI) == active)


class MovingRegistry(Registry):
    """A registry whose production alias changes after ``reads`` reads of it: it names version ``to``, as a promotion that ends while a deploy runs, it names no
    version when ``to`` is None, or the read raises the error ``to``."""

    def __init__(self, reads: int, to: str | Exception | None) -> None:
        super().__init__()
        self.reads, self.to = reads, to

    def get_model_version_by_alias(self, name: str, alias: str) -> Any:
        if self.reads == 0:
            if isinstance(self.to, Exception):
                raise self.to
            self.aliases = {} if self.to is None else {alias: self.to}
        self.reads -= 1
        return super().get_model_version_by_alias(name, alias)


class HookedStore(CrashingStore):
    """A file store that runs a step of another run: once right before the active record is read or right after it is replaced, and one of ``before_replace``
    right before each replace, in order. ``replaces`` counts the replaces that were tried."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.before_read: Callable[[], object] | None = None
        self.before_replace: list[Callable[[], object]] = []
        self.after_replace: Callable[[], object] | None = None
        self.replaces = 0

    def read_active(self, hai_type: str) -> manifests.Stored | None:
        step, self.before_read = self.before_read, None
        if step is not None:
            step()
        return super().read_active(hai_type)

    def replace_active(self, hai_type: str, body: bytes, expected_token: str | None) -> None:
        self.replaces += 1
        if self.before_replace:
            self.before_replace.pop(0)()
        super().replace_active(hai_type, body, expected_token)
        step, self.after_replace = self.after_replace, None
        if step is not None:
            step()


def stable(registry: Registry, store: Any, run: str) -> deploy.Outcome:
    """Deploy the production version alone under ``run``."""
    return deploy.run(registry=registry, manifests=store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=run)


def named(store: Any) -> str:
    """The stable version of the active record."""
    return canary.Deployment.parse(active_body(store)).stable_version


def served(w: World) -> tuple[int, str, str]:
    """What the service answers with after a refresh: the status, its deployment and the version of the model."""
    w.api.refresh()
    answer = ask(w)
    return answer.status, w.api.deployment(HAI).deployment_id, str(answer.body.get("model_version"))


def case_deploy_targets_production_now(c: Checker) -> None:
    """A deploy writes the active record only while production names the version it deploys. An alias that moves before that write, or cannot be read, refuses
    the run and leaves the active record and the served deployment as they were. A new run then deploys what production names. An alias that moves after the
    write refuses nothing: the deployment of the next run replaces this one."""

    for name, earlier in (("no earlier deployment", False), ("an earlier deployment", True)):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            store, registry = CrashingStore(Path(folder)), Registry()
            if earlier:
                stable(registry, store, RUN_2)
            before = store.read_active(HAI)
            store.crash_next_replace = True
            with contextlib.suppress(OSError):
                stable(registry, store, RUN_1)
            registry.aliases["production"] = "5"
            c.check(f"with {name}, an unfinished deploy is refused after the alias moved", refused(partial(stable, registry, store, RUN_1)))
            c.check(f"with {name}, the refused retry wrote nothing", store.read_active(HAI) == before)
            c.check(f"with {name}, a new run deploys the version of now", stable(registry, store, RUN_3).status == "written" and named(store) == "5")
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        store, registry = CrashingStore(Path(folder)), Registry()
        stable(registry, store, RUN_1)
        c.check("a retry with the same alias changes nothing", stable(registry, store, RUN_1).status == "unchanged")
        registry.aliases["production"] = "5"
        c.check("a retry of the active deploy is refused after the alias moved", refused(lambda: stable(registry, store, RUN_1)))

    changes: dict[str, str | Exception | None] = {"moves": "5", "is gone": None, "cannot be read": ConnectionError("synthetic: the registry does not answer")}
    for name, crash in (("a first try", False), ("the retry of an unfinished deploy", True)):
        for change, to in changes.items():
            with world(deployment=False) as w:
                stable(Registry(), w.store, RUN_2)
                w.api.refresh()
                store = CrashingStore(w.store.root)
                if crash:
                    store.crash_next_replace = True
                    with contextlib.suppress(OSError):
                        stable(Registry(), store, RUN_1)
                earlier_body, moving, error = active_body(store), MovingRegistry(1, to), ""
                try:
                    stable(moving, store, RUN_1)
                except (deploy.DeployRefused, ConnectionError) as refusal:
                    error = str(refusal)
                wanted = {"moves": f"deploys version {PRODUCTION} and production names version 5 now", "is gone": "no production version"}
                c.check(f"{name} fails when the alias {change} before the active write", wanted.get(change, "the registry does not answer") in error)
                c.check(f"{name} that fails because the alias {change} leaves the active record as it was", active_body(store) == earlier_body)
                c.check(f"after {name} that fails because the alias {change}, the service keeps the earlier deployment", served(w) == (200, RUN_2, PRODUCTION))
                if change == "moves":
                    c.check(f"after {name}, a new run repairs the deployment", stable(moving, store, RUN_3).status == "written" and named(store) == "5")
    with world(deployment=False) as w:
        registry, hooked = Registry(), HookedStore(w.store.root)
        stable(registry, w.store, RUN_2)

        def promotion_and_its_rollout() -> None:
            registry.aliases["production"] = "5"
            stable(registry, w.store, RUN_3)

        hooked.before_read = promotion_and_its_rollout
        c.check(
            "a deploy that read the alias before a promotion and its rollout is refused",
            "version 5 now" in refusal_text(partial(stable, registry, hooked, RUN_1)),
        )
        c.check("the refused deploy leaves the rollout active", canary.Deployment.parse(active_body(w.store)).deployment_id == RUN_3)
        c.check("and the service answers with the version of the rollout", served(w) == (200, RUN_3, "5"))
    for name, crash in (("a first try", False), ("the retry of an unfinished deploy", True)):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            registry, hooked = Registry(), HookedStore(Path(folder))
            if crash:
                hooked.crash_next_replace = True
                with contextlib.suppress(OSError):
                    stable(registry, hooked, RUN_1)
            hooked.after_replace = partial(registry.aliases.update, production="5")
            text = refusal_text(partial(stable, registry, hooked, RUN_1))
            first = canary.Deployment.parse(active_body(hooked))
            c.check(f"{name} succeeds when the alias moves after the active write", text == "" and first.stable_version == PRODUCTION)
            c.check(f"after {name} and a later move, a new run deploys the version of now", stable(registry, hooked, RUN_2).status == "written")
            later = canary.Deployment.parse(active_body(hooked))
            c.check(f"and the deployment after {name} has the next sequence", (later.stable_version, later.sequence) == ("5", first.sequence + 1))
    client, request = (
        S3Client(),
        {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None},
    )
    environment, key = {"SERVING_REQUEST": json.dumps(request), **MANIFEST_STORE}, f"serving/deployments/active/{HAI}.json"
    c.check("the job deploys the production version", run_deploy_job(client, Registry(), RUN_2, environment)[0] == 0)
    stored = client.objects[key]
    code, _, error = run_deploy_job(client, MovingRegistry(1, "5"), RUN_1, environment)
    c.check("the job exits 2 when the alias moves before the active write", code == 2 and "production names version 5 now" in error)
    c.check("and it leaves the stored active record", client.objects[key] == stored)


class ConflictingClient(S3Client):
    """An S3 stand-in that refuses the next writes of the active record. Each entry of ``refusals`` is an error code, or the error itself, and the record that
    lands right before that write, or None when nothing that can be read has changed. ``tries`` counts the writes of the active record. ``failing`` holds
    what the next calls of an operation on a key raise, in order: the operation (``get`` or ``put``) and the key, then an error or None for a call that goes."""

    def __init__(self, active_key: str) -> None:
        super().__init__()
        self.active_key, self.tries = active_key, 0
        self.refusals: list[tuple[str | Exception, bytes | None]] = []
        self.failing: dict[tuple[str, str], list[Exception | None]] = {}

    def fail(self, operation: str, key: str) -> None:
        waiting = self.failing.get((operation, key))
        error = waiting.pop(0) if waiting else None
        if error is not None:
            raise error

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        self.fail("get", arguments["Key"])
        return super().get_object(**arguments)

    def put_object(self, **arguments: Any) -> None:
        self.tries += arguments["Key"] == self.active_key
        self.fail("put", arguments["Key"])
        if arguments["Key"] != self.active_key or not self.refusals:
            super().put_object(**arguments)
            return
        code, winner = self.refusals.pop(0)
        if winner is not None:
            self.puts += 1
            self.objects[self.active_key] = (f'"etag{self.puts}"', winner)
        raise code if isinstance(code, Exception) else s3_error(code)


def case_concurrent_deploys(c: Checker) -> None:
    """Deploys that read one active record at the same time. A run whose active write is lost reads the active record and then the alias again, and writes once
    more when the winner has its own sequence. So the active record ends on the version that production names, whichever run writes first, and a run whose
    version production does not name any more writes nothing. A winner with a higher sequence or a second lost write refuses the run. A refusal after which the
    record is unchanged is tried again, and the third refusal of any kind refuses the run.

    The earlier run read the alias before a promotion moved it, so it has a registry of its own that still names the version of then."""
    moved, earlier, later, third = "5", RUN_1, RUN_3, "serving_aaaaaaa4"

    def canaried(registry: Registry, store: Any, run: str) -> deploy.Outcome:
        return deploy.run(
            registry=registry,
            manifests=store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=run,
        )

    def active(store: Any) -> tuple[str, str, int]:
        found = canary.Deployment.parse(active_body(store))
        return found.deployment_id, found.stable_version, found.sequence

    def lands(store: Any, run: str, version: str, sequence: int) -> None:
        """The active write of another run, which it makes on the token of now."""
        manifests.FileManifestStore(store.root).replace_active(HAI, canary.Deployment(HAI, run, version, None, 0, sequence).dump(), store_token(store))

    def store_token(store: Any) -> str:
        stored = manifests.FileManifestStore(store.root).read_active(HAI)
        return "" if stored is None else stored.token

    @contextlib.contextmanager
    def raced() -> Iterator[tuple[HookedStore, manifests.FileManifestStore]]:
        """The store of the run under test and the store of the other runs, over one folder where an earlier deployment is active."""
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            other = manifests.FileManifestStore(Path(folder))
            stable(Registry(), other, RUN_2)
            yield HookedStore(Path(folder)), other

    def outcome_of(run: Callable[[], deploy.Outcome]) -> str:
        """``written``, ``unchanged`` or the text of the refusal."""
        try:
            return run().status
        except deploy.DeployRefused as error:
            return str(error)

    with world(deployment=False) as w:
        stable(Registry(), w.store, RUN_2)
        hooked = HookedStore(w.store.root)
        hooked.before_replace = [partial(stable, Registry(), w.store, earlier)]
        said = outcome_of(partial(stable, Registry(moved), hooked, later))
        c.check("a rollout that loses its write to a deploy of the version of before is written", said == "written")
        c.check("and the active record names the version of now with the sequence of the winner", active(w.store) == (later, moved, 2))
        c.check("and the service answers with the version of now", served(w) == (200, later, moved))
        c.check("a rerun of that rollout changes nothing", outcome_of(partial(stable, Registry(moved), w.store, later)) == "unchanged")
        said = outcome_of(partial(stable, Registry(), w.store, earlier))
        c.check("a retry of the deploy that was replaced is refused by the sequence", said.startswith("another deployment is active in place of this one"))
        c.check("and it leaves the rollout active", active(w.store) == (later, moved, 2))

    for name, loser, winner in (("a canary and a stable deploy", canaried, stable), ("a stable and a canary deploy", stable, canaried)):
        with raced() as (hooked, other):
            hooked.before_replace = [partial(winner, Registry(), other, earlier)]
            said = outcome_of(partial(loser, Registry(), hooked, later))
            c.check(f"with one alias, both of {name} are written, the one that lost its write last", said == "written")
            c.check(f"and of {name} the later write is active", active(other) == (later, PRODUCTION, 2) and hooked.replaces == 2)

    with raced() as (hooked, other):
        second = HookedStore(hooked.root)
        second.before_replace = [partial(stable, Registry(), other, earlier)]
        said_second: list[str] = []
        hooked.before_replace = [lambda: said_second.append(outcome_of(partial(stable, Registry(moved), second, third)))]
        said = outcome_of(partial(stable, Registry(moved), hooked, later))
        c.check("of three deploys on one record, both that read the alias after the move are written", (said, said_second) == ("written", ["written"]))
        c.check("and the active record names the version of now after two tries each", active(other) == (later, moved, 2))
        c.check("and no run tried more than twice", (hooked.replaces, second.replaces) == (2, 2))

    with raced() as (hooked, other):
        hooked.before_replace = [partial(stable, Registry(), other, earlier), partial(lands, hooked, third, moved, 2)]
        said = outcome_of(partial(stable, Registry(moved), hooked, later))
        c.check("a second lost write refuses the run", "the active deployment changed since it was read" in said)
        c.check("after exactly two tries, and the version of now is active", hooked.replaces == 2 and active(other) == (third, moved, 2))

    def no_reply() -> None:
        raise manifests.ManifestConflict("the active deployment changed since it was read")

    with raced() as (hooked, other):
        hooked.after_replace = no_reply
        said = outcome_of(partial(stable, Registry(), hooked, later))
        c.check("a deploy whose own write landed and was answered with a conflict is written", said == "written")
        c.check("and it writes the active record once", hooked.replaces == 1 and active(other) == (later, PRODUCTION, 2))

    with raced() as (hooked, other):
        hooked.before_replace, hooked.after_replace = [partial(stable, Registry(), other, earlier)], no_reply
        said = outcome_of(partial(stable, Registry(moved), hooked, later))
        c.check("a deploy whose second write landed and was answered with a conflict is written", said == "written" and active(other) == (later, moved, 2))

    with raced() as (hooked, other):
        hooked.crash_next_replace = True
        with contextlib.suppress(OSError):
            stable(Registry(), hooked, later)
        hooked.before_replace, hooked.replaces = [partial(stable, Registry(), other, earlier)], 0
        said = outcome_of(partial(stable, Registry(), hooked, later))
        c.check("the retry of an unfinished deploy that loses its write is written", said == "written")
        c.check("and its recorded deployment is active", active(other) == (later, PRODUCTION, 2) and hooked.replaces == 2)

    with raced() as (hooked, other):
        registry = Registry()

        def promotion_and_its_rollout() -> None:
            registry.aliases["production"] = moved
            stable(Registry(moved), other, later)

        hooked.before_replace = [promotion_and_its_rollout]
        said = outcome_of(partial(stable, registry, hooked, earlier))
        c.check("a deploy that loses its write to the rollout of a promotion is refused by the version", "production names version 5 now" in said)
        c.check("and the rollout stays active after one try of the refused deploy", active(other) == (later, moved, 2) and hooked.replaces == 1)

    with raced() as (hooked, other):
        registry = Registry(moved)

        def earlier_deploy_and_another_promotion() -> None:
            stable(Registry(), other, earlier)
            registry.aliases["production"] = CANDIDATE

        hooked.before_replace = [earlier_deploy_and_another_promotion]
        said = outcome_of(partial(stable, registry, hooked, later))
        c.check("a rollout that loses its write and whose alias moves again is refused by the version", f"production names version {CANDIDATE} now" in said)
        c.check("and it writes nothing", active(other) == (earlier, PRODUCTION, 2) and hooked.replaces == 1)
        c.check("and the rollout of that move writes the version of now", stable(registry, other, third).status == "written" and named(other) == CANDIDATE)

    with raced() as (hooked, other):

        def two_deploys() -> None:
            stable(Registry(), other, earlier)
            stable(Registry(moved), other, third)

        hooked.before_replace = [two_deploys]
        said = outcome_of(partial(stable, Registry(moved), hooked, later))
        c.check("a deploy that loses its write to a record of a higher sequence is refused", "sequence 3" in said)
        c.check("and it writes nothing over that record", active(other) == (third, moved, 3) and hooked.replaces == 1)

    with raced() as (hooked, other):

        def stops() -> None:
            raise OSError("synthetic stop before the second try")

        hooked.before_replace = [partial(stable, Registry(), other, earlier), stops]
        with contextlib.suppress(OSError, deploy.DeployRefused):
            stable(Registry(moved), hooked, later)
        c.check("a rollout stops before its second try", hooked.replaces == 2 and active(other) == (earlier, PRODUCTION, 2))
        said = outcome_of(partial(stable, Registry(moved), other, later))
        c.check("the retry of a rollout that stopped before its second try is refused", said.startswith("another deployment is active in place of this one"))
        c.check("and a new run deploys the version of now", stable(Registry(moved), other, third).status == "written" and active(other) == (third, moved, 3))

    request = {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None}
    environment, key = {"SERVING_REQUEST": json.dumps(request), **MANIFEST_STORE}, f"serving/deployments/active/{HAI}.json"
    lost, conflict, landed = "PreconditionFailed", "ConditionalRequestConflict", canary.Deployment(HAI, earlier, PRODUCTION, None, 0, 2).dump()

    def refused_by_s3(refusals: Sequence[tuple[str, bytes | None]]) -> tuple[int, str, ConflictingClient]:
        """The exit code, the error and the client of a rollout whose active writes S3 refuses this way."""
        client = ConflictingClient(key)
        run_deploy_job(client, Registry(), RUN_2, environment)
        client.refusals, client.tries = list(refusals), 0
        status, _, error = run_deploy_job(client, Registry(moved), later, environment)
        return status, error, client

    for name, refusals in (
        (f"once with {lost}", [(lost, landed)]),
        (f"once with {conflict}", [(conflict, landed)]),
        ("before the other write can be read and again when it has landed", [(conflict, None), (lost, landed)]),
        ("when the other write has landed and again with no change", [(lost, landed), (conflict, None)]),
    ):
        status, error, client = refused_by_s3(refusals)
        c.check(f"the job exits 0 when S3 refuses its active write {name}", status == 0 and not error and client.tries == len(refusals) + 1)
        found = canary.Deployment.parse(client.objects[key][1])
        c.check(f"and its record is active after a refusal {name}", (found.deployment_id, found.stable_version, found.sequence) == (later, moved, 2))

    status, error, client = refused_by_s3([(conflict, None)] * 50)
    c.check(
        "the job exits 2 when S3 refuses every active write and the record never changes",
        status == 2 and "the active deployment did not change and the store refused 3 writes of it" in error,
    )
    c.check("after exactly three tries", client.tries == 3)
    c.check("and it leaves the active record as it was", canary.Deployment.parse(client.objects[key][1]).deployment_id == RUN_2)


def case_deploy_store_errors(c: Checker) -> None:
    """A store that fails on the way to the active deployment: the job exits 2 with a refusal that names the failed call and says what this try knows of its own
    active write. Before the first one it made none, one that fails may have landed, and so may a refused one that cannot be read again. A read back that fails
    leaves the record written. No error of the store escapes the job."""
    from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError

    moved, later = "5", RUN_3
    request = {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None}
    environment, key = {"SERVING_REQUEST": json.dumps(request), **MANIFEST_STORE}, f"serving/deployments/active/{HAI}.json"
    history, conflict = f"serving/deployments/history/{HAI}/{later}.json", "ConditionalRequestConflict"
    own = canary.Deployment(HAI, later, moved, None, 0, 2).dump()

    def unreachable() -> Exception:
        return EndpointConnectionError(endpoint_url="https://s3.example")

    def rollout(refusals: Sequence[tuple[str | Exception, bytes | None]] = (), /, **failing: Sequence[Exception | None]) -> tuple[int, str, ConflictingClient]:
        """The exit code, the error and the client of a rollout over a store that fails. An error that escapes the job has no exit code: -1 and its type."""
        client = ConflictingClient(key)
        run_deploy_job(client, Registry(), RUN_2, environment)
        client.refusals, client.tries = list(refusals), 0
        client.failing = {(name.split("_")[0], history if name.endswith("history") else key): list(errors) for name, errors in failing.items()}
        try:
            status, _, error = run_deploy_job(client, Registry(moved), later, environment)
        except (ClientError, BotoCoreError) as escaped:
            return -1, f"escaped: {type(escaped).__name__}", client
        return status, error, client

    def active_run(client: ConflictingClient) -> str:
        return canary.Deployment.parse(client.objects[key][1]).deployment_id

    for name, refusals, tries, where, landed in (
        ("its first active write fails with SlowDown", [("SlowDown", None)], 1, "PutObject (SlowDown)", RUN_2),
        (f"its second active write fails with SlowDown after {conflict}", [(conflict, None), ("SlowDown", None)], 2, "PutObject (SlowDown)", RUN_2),
        (
            "its third active write fails after two refusals",
            [(conflict, None), (conflict, None), ("InternalError", None)],
            3,
            "PutObject (InternalError)",
            RUN_2,
        ),
        ("the connection breaks during an active write that landed", [(unreachable(), own)], 1, "PutObject (EndpointConnectionError)", later),
    ):
        status, error, client = rollout(refusals)
        c.check(f"the job exits 2 when {name}", status == 2 and "serve_deploy refused" in error and where in error)
        c.check(f"and it says that the write may have landed when {name}", "the active write of this try may have landed" in error and client.tries == tries)
        c.check(f"and the active record is the one that the store holds when {name}", active_run(client) == landed)
    status, error, client = rollout([(conflict, None)], get_active=[None, s3_error("SlowDown", "GetObject")])
    c.check("the job exits 2 when the active record cannot be read after a refused write", status == 2 and "GetObject (SlowDown)" in error)
    c.check("and it says that the refused write may have landed", "the active write of this try may have landed" in error and client.tries == 1)
    for name, failing, where in (
        ("the first read of the active record fails", {"get_active": [s3_error("SlowDown", "GetObject")]}, "GetObject (SlowDown)"),
        ("the history record cannot be read", {"get_history": [unreachable()]}, "GetObject (EndpointConnectionError)"),
        ("the history record cannot be written", {"put_history": [s3_error("SlowDown")]}, "PutObject (SlowDown)"),
    ):
        status, error, client = rollout(**failing)
        c.check(f"the job exits 2 when {name}", status == 2 and "serve_deploy refused" in error and where in error)
        c.check(f"and it says that this try made no active write when {name}", "this try made no active write" in error)
        c.check(f"and it made no active write when {name}", client.tries == 0 and active_run(client) == RUN_2)
    status, error, client = rollout(get_active=[None, s3_error("SlowDown", "GetObject")])
    c.check("the job exits 2 when the active record cannot be read back after its write", status == 2 and "GetObject (SlowDown)" in error)
    c.check("and it says that this try wrote and did not read back", "this try wrote the active deployment and did not read it back" in error)
    c.check("and the record of the run is active", client.tries == 1 and active_run(client) == later)
    c.check("a store that works deploys", rollout()[0] == 0)


class WireBody(io.BytesIO):
    """The raw body of an answer, as the HTTP library gives it to botocore."""

    def stream(self, *_: Any, **__: Any) -> Iterator[bytes]:
        yield self.read()


class BrokenTls(io.BytesIO):
    """The stream of an answer whose encrypted connection breaks while the body is read: an error that the client does not wrap."""

    def stream(self, *_: Any, **__: Any) -> Any:
        raise ssl.SSLError("synthetic: the connection broke in the body")

    def read(self, *_: Any, **__: Any) -> bytes:
        raise ssl.SSLError("synthetic: the connection broke in the body")


class WireStore:
    """An S3 behind the real botocore client: each call goes through its request builder, its response parser and its error classes, and each request is
    answered here, so none leaves the process. ``plan`` gives a call of the job, by its number from 1, one fault:

    - ``refused``: S3 answers with the error ``code`` and does nothing;
    - ``silent``: S3 does what was asked and no answer arrives;
    - ``malformed``: S3 does what was asked and its answer is unusable: a read without an ETag, or a write whose answer holds a size that is no number;
    - ``garbled``: S3 does what was asked and its answer to a write holds a body that is no XML, which botocore takes for a 500;
    - ``cut``: S3 does what was asked and the body of its answer ends early;
    - ``tls``: S3 does what was asked and the encrypted connection breaks while the body of its answer is read, through the HTTP library's own response;
    - ``dated``: S3 does what was asked and its answer to a read holds a date that no clock can show;
    - ``nested``: S3 does nothing and answers with an error whose code is no text;
    - ``crashed``: S3 does what was asked and the client fails with an error that is no AWS error;
    - ``landed``: ``landing`` lands first, then S3 does what was asked: another writer got in before this call;
    - ``conflict``: S3 refuses the write because another write is in progress;
    - ``late``: the same, and that other write is ``landing``, which has landed when the record is read again.

    The role may not list, so a listing is refused and is no numbered call.
    ``calls`` holds the operation, the key and whether S3 accepted the call in an answer that arrived whole. ``broken`` says whether a fault hit an answer: an
    answer that finds nothing has nothing to lack, and one to a write has no body to cut."""

    def __init__(self, landing: tuple[str, bytes]) -> None:
        import botocore.session
        from botocore import UNSIGNED
        from botocore.config import Config

        self.client = botocore.session.Session().create_client(
            "s3",
            region_name="us-west-2",
            config=Config(signature_version=UNSIGNED, retries={"total_max_attempts": 1}, s3={"addressing_style": "path"}),
        )
        self.client.meta.events.register("before-send.s3", self.answer)
        self.landing, self.code = landing, "SlowDown"
        self.objects: dict[str, bytes] = {}
        self.plan: dict[int, str] = {}
        self.calls: list[tuple[str, str, bool]] = []
        self.broken = False

    def answer(self, request: Any, **_: Any) -> Any:
        from botocore.awsrequest import AWSResponse
        from botocore.compat import HTTPHeaders
        from botocore.exceptions import ReadTimeoutError

        address = urllib.parse.urlsplit(request.url)
        if "list-type" in urllib.parse.parse_qs(address.query):
            status, _, content = self.error(403, "AccessDenied")
            return AWSResponse(request.url, status, HTTPHeaders(), WireBody(content))
        key = urllib.parse.unquote(address.path).split("/", 2)[2]
        fault = self.plan.get(len(self.calls) + 1)
        status, headers, content = self.act(request, key, fault)
        if fault == "malformed" and status == 200:
            headers = {} if request.method == "GET" else {**headers, "x-amz-object-size": "none"}
        if fault == "dated" and status == 200 and request.method == "GET":
            headers = {**headers, "Last-Modified": "1e30"}
        if fault == "garbled" and request.method == "PUT":
            content = b"no XML"
        broken_by = {"malformed": ("GET", "PUT"), "cut": ("GET",), "garbled": ("PUT",), "tls": ("GET",), "dated": ("GET",)}
        hit = fault in ("refused", "silent", "nested", "crashed") or (status == 200 and request.method in broken_by.get(fault or "", ()))
        self.calls.append((request.method, key, status == 200 and not hit))
        self.broken |= hit
        if fault == "silent":
            raise ReadTimeoutError(endpoint_url=request.url)
        if fault == "crashed":
            raise RuntimeError("synthetic: the client failed")
        sent = HTTPHeaders()
        for name, value in {**headers, "Content-Length": str(len(content) + (fault == "cut"))}.items():
            sent[name] = value
        if fault == "tls" and status == 200 and request.method == "GET":
            return AWSResponse(request.url, status, sent, BrokenTls(content))
        return AWSResponse(request.url, status, sent, WireBody(content))

    def act(self, request: Any, key: str, fault: str | None) -> tuple[int, dict[str, str], bytes]:
        """What S3 does with a request: the status, the headers and the body of its answer."""
        self.objects.update([self.landing] if fault == "landed" else [])
        found = self.objects.get(key)
        if fault == "refused":
            return self.error(503, self.code)
        if fault == "nested":
            return 503, {}, b"<Error><Code><Code>SlowDown</Code></Code><Message>synthetic</Message></Error>"
        if fault in ("conflict", "late"):
            self.objects.update([self.landing] if fault == "late" else [])
            return self.error(409, "ConditionalRequestConflict")
        if request.method == "GET":
            return self.error(404, "NoSuchKey") if found is None else (200, {"ETag": manifests.token_of(found)}, found)
        wanted = request.headers.get("If-Match")
        if (found is not None) if wanted is None else (found is None or manifests.token_of(found).encode() != wanted):
            return self.error(412, "PreconditionFailed")
        self.objects[key] = request.body if isinstance(request.body, bytes) else request.body.read()
        return 200, {"ETag": manifests.token_of(self.objects[key])}, b""

    @staticmethod
    def error(status: int, code: str) -> tuple[int, dict[str, str], bytes]:
        return status, {}, f"<Error><Code>{code}</Code><Message>synthetic</Message></Error>".encode()


STABLE_REQUEST = {"hai_type": HAI, "candidate_version": None, "percent": 0, "deploy_mode": "stable", "canary_ttl_hours": None, "research_run": None}
ACTIVE_KEY = f"serving/deployments/active/{HAI}.json"
TRY_TEXTS = (
    "this try made no active write",
    "the active write of this try may have landed",
    "this try wrote the active deployment and did not read it back",
)


def wire_try(store: WireStore, plan: Mapping[int, str], version: str, run: str = RUN_3) -> tuple[int, str]:
    """The exit code and the error of one try of a rollout of ``version`` over the store with these faults. An error that escapes the job has no exit code: -1
    and its type."""
    store.plan, store.calls, store.broken = dict(plan), [], False
    environment = {"SERVING_REQUEST": json.dumps(STABLE_REQUEST), **MANIFEST_STORE}
    try:
        status, _, error = run_deploy_job(cast(S3Client, store.client), Registry(version), run, environment)
    except Exception as escaped:
        return -1, type(escaped).__name__
    return status, error


def case_deploy_refusals_are_true(c: Checker) -> None:
    """After every sequence of earlier tries of one run, and with a fault at each store call of the next try, the job deploys or exits 2 with one of three
    texts, which is true for that try alone: it made no active write, its active write may have landed, or it wrote the active deployment and did not read it
    back. What the earlier tries left in the store, or a late write of one of them, changes no text."""
    moved, history = "5", f"serving/deployments/history/{HAI}/{RUN_3}.json"
    own = canary.Deployment(HAI, RUN_3, moved, None, 0, 2).dump()
    before = canary.Deployment(HAI, RUN_2, PRODUCTION, None, 0).dump()
    store = WireStore((ACTIVE_KEY, own))
    faults, others = ("refused", "silent", "malformed", "garbled", "cut", "tls", "dated", "nested", "crashed"), ("conflict", "late")

    def true_text() -> str:
        """The one text that is true for the calls of the last try."""
        writes = [accepted for operation, key, accepted in store.calls if (operation, key) == ("PUT", ACTIVE_KEY)]
        return TRY_TEXTS[0] if not writes else TRY_TEXTS[2 if writes[-1] else 1]

    earlier: dict[str, tuple[dict[int, str], ...]] = {
        "no earlier try": (),
        "a try that deployed": ({},),
        "a try whose history record landed without an answer": ({3: "silent"},),
        "a try whose active write was refused": ({4: "refused"},),
        "a try whose active write landed without an answer": ({4: "silent"},),
        "a try that did not read back and one that failed at its first read": ({5: "refused"}, {1: "refused"}),
    }
    for name, tries in earlier.items():
        wrong, seen = [], set()
        store.objects = {ACTIVE_KEY: before}
        for plan in tries:
            wire_try(store, plan, moved)
        found = dict(store.objects)
        write = 0 if found[ACTIVE_KEY] == own else 3 if history in found else 4
        plans: list[dict[int, str]] = [{call: fault} for call in range(1, 6) for fault in faults]
        plans += [{write: other, later: fault} for other in others[: write + 1] for later in range(write + 1, write + 4) for fault in faults if write]
        for plan in plans:
            store.objects = dict(found)
            status, error = wire_try(store, plan, moved)
            shown = [text for text in TRY_TEXTS if text in error]
            seen |= set(shown)
            if (status, shown) != ((2, [true_text()]) if store.broken else (0, [])):
                wrong.append(f"{plan} gave exit {status} and {error.strip()!r}, not {true_text() if store.broken else 'a deployment'}")
        c.check(f"after {name} each refusal is true for its own try{''.join(f': {line}' for line in wrong[:2])}", not wrong)
        c.check(f"after {name} the faults reach each text that a try can give", seen == set(TRY_TEXTS if write else TRY_TEXTS[:1]))


def case_deploy_malformed_store_answers(c: Checker) -> None:
    """An answer of S3 that lacks what the store needs, or that botocore cannot parse, is a named refusal of the job, and so is every other failure of the
    client or of the connection while the call or the read of its body runs. An error code is shown only when it is a short identifier: another one is text
    of the network, so the type of the error stands in its place and the refusal stays one line."""
    store = WireStore((ACTIVE_KEY, b""))
    before = canary.Deployment(HAI, RUN_2, PRODUCTION, None, 0).dump()
    for call, fault, named in (
        (5, "malformed", "GetObject (no ETag)"),
        (5, "cut", "GetObject (IncompleteReadError)"),
        (5, "tls", "GetObject (SSLError)"),
        (5, "dated", "GetObject (RuntimeError)"),
        (1, "nested", "GetObject (TypeError)"),
        (4, "nested", "PutObject (TypeError)"),
        (4, "crashed", "PutObject (RuntimeError)"),
        (4, "malformed", "PutObject (ValueError)"),
        (4, "garbled", "PutObject (500)"),
    ):
        store.objects = {ACTIVE_KEY: before}
        status, error = wire_try(store, {call: fault}, "5")
        lines = [line for line in error.splitlines() if not line.startswith("phase_failure: ")]
        c.check(
            f"the job refuses a {fault} answer of {named} by name{''.join(f': {line}' for line in lines[:1])}",
            status == 2 and len(lines) == 1 and f"serve_deploy refused: the call {named} failed: " in lines[0] and "synthetic" not in error,
        )
    for code, shown in (
        ("SlowDown", "SlowDown"),
        ("AWS.Simple.404", "AWS.Simple.404"),
        ("Slow\nserve_deploy refused: the active deployment was written", "ClientError"),
        ("Slow Down", "ClientError"),
        ("A" * 65, "ClientError"),
        ("", "ClientError"),
    ):
        for call, operation in ((1, "GetObject"), (4, "PutObject")):
            store.objects, store.code = {ACTIVE_KEY: before}, code
            status, error = wire_try(store, {call: "refused"}, "5")
            lines = [line for line in error.splitlines() if not line.startswith("phase_failure: ")]
            c.check(
                f"the error code {code[:12]!r} of {operation} is shown as {shown}", status == 2 and len(lines) == 1 and f"{operation} ({shown})" in lines[0]
            )
    for name, reply in (
        ("no field", {}),
        ("no ETag", {"Body": io.BytesIO(before)}),
        ("an empty ETag", {"ETag": "", "Body": io.BytesIO(before)}),
        ("no body", {"ETag": '"etag"'}),
    ):
        direct = manifests.S3ManifestStore(SimpleNamespace(get_object=lambda reply=reply, **_: reply), "example-bucket", "serving/deployments")
        reads: dict[str, Callable[[], object]] = {
            "the active record": partial(direct.read_active, HAI),
            "a history record": partial(direct.read_history, HAI, RUN_1),
            "a canary binding": partial(direct.read_canary, HAI, RESEARCH, "4"),
        }
        for record, read in reads.items():
            c.check(f"a reply with {name} is a failed read of {record}", "GetObject" in store_failure(read))

    class NoSuchKey(ValueError):
        """An error of the client that only has the name of the code for an absent key: S3 did not answer it."""

    def unanswered(**_: Any) -> Any:
        raise NoSuchKey("synthetic")

    direct = manifests.S3ManifestStore(SimpleNamespace(get_object=unanswered), "example-bucket", "serving/deployments")
    said = store_failure(partial(direct.read_active, HAI))
    c.check("an error that S3 did not answer is a failed read and never an absent record", "GetObject (NoSuchKey)" in said)


class GuardedStore(WireStore):
    """An S3 whose reads tell a missing key and a forbidden one apart only through a listing: a read of a key that is not there answers 403, as S3 answers
    a role whose list grant does not cover the read. ``denied`` holds keys whose read is refused although they are there, ``lost`` holds keys whose read gets
    no answer, ``listable`` says whether the role may list and ``silent`` whether a listing gets no answer. ``listed`` holds the prefix of each listing."""

    def __init__(self) -> None:
        super().__init__((ACTIVE_KEY, b""))
        self.denied: set[str] = set()
        self.lost: set[str] = set()
        self.listed: list[str] = []
        self.listable = True
        self.silent = False

    def answer(self, request: Any, **settings: Any) -> Any:
        from botocore.awsrequest import AWSResponse
        from botocore.compat import HTTPHeaders
        from botocore.exceptions import ReadTimeoutError

        address = urllib.parse.urlsplit(request.url)
        query = urllib.parse.parse_qs(address.query)
        if "list-type" not in query:
            if request.method == "GET" and urllib.parse.unquote(address.path).split("/", 2)[2] in self.lost:
                raise ReadTimeoutError(endpoint_url=request.url)
            return super().answer(request, **settings)
        self.listed.append(query["prefix"][0])
        if self.silent:
            raise ReadTimeoutError(endpoint_url=request.url)
        names = sorted(key for key in self.objects if key.startswith(self.listed[-1]))
        status, _, content = self.error(403, "AccessDenied")
        if self.listable:
            entries = "".join(f"<Contents><Key>{name}</Key></Contents>" for name in names)
            status, content = 200, f"<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>{len(names)}</KeyCount>{entries}</ListBucketResult>".encode()
        return AWSResponse(request.url, status, HTTPHeaders(), WireBody(content))

    def act(self, request: Any, key: str, fault: str | None) -> tuple[int, dict[str, str], bytes]:
        if request.method == "GET" and (key not in self.objects or key in self.denied):
            return self.error(403, "AccessDenied")
        return super().act(request, key, fault)


def case_deploy_refused_reads(c: Checker) -> None:
    """S3 answers the read of a missing record with a refusal when the role may not list it by that read. A record is missing only when a listing of its exact
    key does not name it: a refused read of a record that is there, a refused listing, a lost answer and a damaged record each refuse the run before it
    writes anything."""
    request = {"hai_type": HAI, "candidate_version": CANDIDATE, "percent": 10, "deploy_mode": "canary", "canary_ttl_hours": TTL_HOURS, "research_run": RESEARCH}
    environment = {"SERVING_REQUEST": json.dumps(request), **MANIFEST_STORE}
    binding = f"serving/deployments/canaries/{HAI}/{RESEARCH}-{CANDIDATE}.json"

    def deployed(store: GuardedStore) -> tuple[int, str]:
        status, _, error = run_deploy_job(cast(S3Client, store.client), Registry(), RUN_1, environment)
        return status, error

    first = GuardedStore()
    status, error = deployed(first)
    c.check(f"the first canary deploys when a missing record answers a refusal: exit {status} {error.strip()[:200]}", status == 0 and binding in first.objects)
    c.check("the listing asks for the exact key of the binding", binding in first.listed and all(prefix.endswith(".json") for prefix in first.listed))
    longer = GuardedStore()
    longer.objects = {f"{binding}.old": b"{}"}
    c.check("a key that only starts like the binding is not the binding", deployed(longer)[0] == 0 and binding in longer.objects)

    stored = first.objects.get(binding, b"{}")
    for name, record, settings, said in (
        ("a refused read of a binding that is there", stored, {"denied": {binding}}, "GetObject (AccessDenied)"),
        ("a refused read and a refused listing", None, {"listable": False}, "GetObject (AccessDenied)"),
        ("a refused read and a listing without an answer", None, {"silent": True}, "ListObjectsV2 (ReadTimeoutError)"),
        ("a binding whose read got no answer", stored, {"lost": {binding}}, "GetObject (ReadTimeoutError)"),
        ("a missing binding whose read got no answer", None, {"lost": {binding}}, "GetObject (ReadTimeoutError)"),
        ("a damaged binding", b"{", {}, "malformed"),
    ):
        store = GuardedStore()
        store.objects = {} if record is None else {binding: record}
        before = dict(store.objects)
        for setting, value in settings.items():
            setattr(store, setting, value)
        status, error = deployed(store)
        c.check(f"{name} refuses the run by name: exit {status} {error.strip()[:200]}", status == 2 and said in error)
        c.check(f"{name} writes nothing", store.objects == before and not [call for call in store.calls if call[0] == "PUT" and call[2]])
        c.check(f"{name} shows no bucket name", "example-bucket" not in error)


def store_failure(call: Callable[[], object]) -> str:
    """The text of the failure that a call of the store ended in, or nothing when it gave an answer."""
    try:
        call()
    except NoAnswer as error:
        return str(error)
    return ""


def case_deploy_refusals_say_what_is_known(c: Checker) -> None:
    """A refusal of a deployment id seen before says what the run read and no more: a history record that cannot be read holds no other parameters, a deployment
    that never was active was not replaced, a retry of a deployment that landed is no proof that nothing was written, and a lifetime that has not ended did
    not end."""
    store = WireStore((ACTIVE_KEY, b""))
    history = f"serving/deployments/history/{HAI}/{RUN_3}.json"
    before = canary.Deployment(HAI, RUN_2, PRODUCTION, None, 0).dump()
    store.objects = {ACTIVE_KEY: before, history: b"{"}
    status, error = wire_try(store, {}, "5")
    c.check("an unreadable history record is refused as unreadable", status == 2 and "cannot be read" in error and "other parameters" not in error)
    store.objects = {ACTIVE_KEY: before}
    status, error = wire_try(store, {3: "conflict"}, "5")
    c.check("a refused history record that nobody stored holds no other content", status == 2 and "holds none" in error and "other content" not in error)
    store.objects = {ACTIVE_KEY: before}
    c.check("a first try deploys", wire_try(store, {}, "5")[0] == 0)
    status, error = wire_try(store, {}, "6")
    c.check("a retry after production moved says that this try wrote nothing", status == 2 and "This try wrote nothing" in error)
    c.check("and it does not say that no try wrote", "so nothing was written" not in error)
    store.objects = {ACTIVE_KEY: before}
    wire_try(store, {4: "refused"}, "5")
    c.check("another run deploys after a try that stopped", wire_try(store, {}, "5", RUN_1)[0] == 0)
    status, error = wire_try(store, {}, "5")
    c.check("the retry of the try that stopped names the active deployment", status == 2 and "another deployment is active in place of this one" in error)
    c.check("and it does not say that it was replaced", "replaced this one" not in error)
    with tempfile.TemporaryDirectory(prefix="serving_") as folder:
        files = manifests.FileManifestStore(Path(folder))
        go = partial(
            deploy.run,
            registry=Registry(),
            manifests=files,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=10,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
        )
        go(deployment_id=RUN_1, now=NOW)
        files.put_history(HAI, RUN_2, canary.Deployment(HAI, RUN_2, PRODUCTION, CANDIDATE, 10, 2, NOW + 60, NOW + 3660).dump())
        said = refusal_text(partial(go, deployment_id=RUN_2, now=NOW + 120))
        c.check("a deployment with other times than its running canary is refused", "does not hold the lifetime" in said)
        c.check("and the refusal says when that lifetime ends, not that it ended", "ends at" in said and "ended" not in said)


def case_deploy_unreadable_records(c: Checker) -> None:
    """An active record has three states: no record, a deployment, and a record that is stored and is no deployment. Only no record starts at sequence 1. A
    record that cannot be read as a deployment refuses the run before it writes anything, and the refusal says so and names the way on. It is never taken for
    no record: not at the first read, not after a refused write and not at the read back."""
    ninth = canary.Deployment(HAI, RUN_2, PRODUCTION, None, 0, 9).dump()
    store = WireStore((ACTIVE_KEY, b""))
    for name, unreadable in (
        ("an empty record", b""),
        ("a record that is cut off", ninth[: len(ninth) // 2]),
        ("a record that is no object", b"null"),
        ("a record whose id is a number", ninth.replace(b'"deployment_id":"' + RUN_2.encode() + b'"', b'"deployment_id":5')),
        ("a record that is nested too deep for the parser", b"[" * 200_000),
    ):
        store.objects = {ACTIVE_KEY: unreadable}
        status, error = wire_try(store, {}, "5")
        c.check(f"{name} in place of sequence 9 refuses the run: exit {status} {error.strip()[:200]}", status == 2 and "serve_deploy refused" in error)
        c.check(f"the refusal of {name} names the active record as stored and unreadable", "active deployment" in error and "cannot be read" in error)
        c.check(f"the refusal of {name} says what this try wrote and how to go on", TRY_TEXTS[0] in error and "an earlier version" in error)
        c.check(
            f"{name} is left as it is and nothing is written",
            store.objects == {ACTIVE_KEY: unreadable} and not [call for call in store.calls if call[0] == "PUT"],
        )
    store.objects = {ACTIVE_KEY: ninth}
    status, error = wire_try(store, {}, "5")
    c.check("a readable record of sequence 9 is followed by sequence 10", status == 0 and canary.Deployment.parse(store.objects[ACTIVE_KEY]).sequence == 10)
    store.objects = {}
    status, error = wire_try(store, {}, "5")
    c.check("no record is followed by sequence 1", status == 0 and canary.Deployment.parse(store.objects[ACTIVE_KEY]).sequence == 1)
    for name, plan in (("after a refused write", {4: "late"}), ("at the read back", {5: "landed"})):
        store.objects, store.landing = {ACTIVE_KEY: ninth}, (ACTIVE_KEY, ninth[: len(ninth) // 2])
        status, error = wire_try(store, plan, "5")
        c.check(f"a record that cannot be read {name} refuses the run: exit {status} {error.strip()[:200]}", status == 2 and "cannot be read" in error)
        c.check(f"and it is not taken for no record {name}", "sequence none" not in error and "None" not in error)


def case_deploy_records_belong_to_their_key(c: Checker) -> None:
    """A stored record is the record of the key it lies under. A history record that names another type or another deployment id, the first deployment of a
    research canary that names another type or id and an active record that names another type are stored and cannot be read as the record of their key. Each
    refuses the run before it writes anything, so a retry never finishes the deployment of another key."""
    history = f"serving/deployments/history/{HAI}/{RUN_3}.json"
    before = canary.Deployment(HAI, RUN_2, PRODUCTION, None, 0).dump()
    store = WireStore((ACTIVE_KEY, b""))

    def unwritten(objects: dict[str, bytes]) -> bool:
        return store.objects == objects and not [call for call in store.calls if call[0] == "PUT"]

    for name, record in (
        ("another type", canary.Deployment("HAI_2", RUN_3, "5", None, 0, 2).dump()),
        ("another deployment id", canary.Deployment(HAI, RUN_1, "5", None, 0, 2).dump()),
        ("another type and deployment id", canary.Deployment("HAI_2", RUN_1, "5", None, 0, 2).dump()),
    ):
        store.objects = {ACTIVE_KEY: before, history: record}
        status, error = wire_try(store, {}, "5")
        c.check(
            f"a history record of {name} refuses the retry: exit {status} {error.strip()[:200]}",
            status == 2 and "history record of this deployment id cannot be read" in error and TRY_TEXTS[0] in error,
        )
        c.check(f"a history record of {name} leaves the store as it was", unwritten({ACTIVE_KEY: before, history: record}))
    other = canary.Deployment("HAI_2", RUN_2, PRODUCTION, None, 0, 9).dump()
    store.objects = {ACTIVE_KEY: other}
    status, error = wire_try(store, {}, "5")
    c.check(
        f"an active record of another type refuses the run: exit {status} {error.strip()[:200]}",
        status == 2 and "active deployment" in error and "cannot be read" in error and TRY_TEXTS[0] in error and "an earlier version" in error,
    )
    c.check("an active record of another type is left as it is and nothing is written", unwritten({ACTIVE_KEY: other}))
    own = canary.Deployment(HAI, RUN_3, "5", None, 0, 2).dump()
    store.objects = {ACTIVE_KEY: before, history: own}
    status, error = wire_try(store, {}, "5")
    c.check(f"a history record of its own key is finished: exit {status} {error.strip()[:200]}", status == 0 and store.objects[ACTIVE_KEY] == own)
    chain_id = chain_run_id(RESEARCH, HAI, "canary_deploy")
    for name, first in (
        ("another type", canary.Deployment("HAI_2", chain_id, PRODUCTION, CANDIDATE, 10, 1, NOW, NOW + 3600)),
        ("another deployment id", canary.Deployment(HAI, RUN_2, PRODUCTION, CANDIDATE, 10, 1, NOW, NOW + 3600)),
    ):
        with tempfile.TemporaryDirectory(prefix="serving_") as folder:
            files = manifests.FileManifestStore(Path(folder))
            files.put_history(HAI, chain_id, first.dump())
            go = partial(
                deploy.run,
                registry=Registry(),
                manifests=files,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                percent=10,
                mode="canary",
                canary_ttl_hours=TTL_HOURS,
                research_run=RESEARCH,
                deployment_id=RUN_1,
                now=NOW + 60,
            )
            said = refusal_text(go)
            c.check(
                f"a first deployment of the research canary that names {name} gives no lifetime: {said[:200]}",
                "first deployment of this research canary cannot be read" in said,
            )
            c.check(
                f"and that run ({name}) writes no deployment and no binding",
                files.read_active(HAI) is None and files.read_history(HAI, RUN_1) is None and files.read_canary(HAI, RESEARCH, CANDIDATE) is None,
            )


def with_view(reference: str, value: Any, stamp: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """A reader wrapper that answers one reference with the given value and event time, as Feast does for a view row that is absent or published as null."""

    def wrap(inner: Callable[..., Any]) -> Callable[..., Any]:
        def read(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            answer = dict(inner(references, key))
            name = reference.replace(":", "__", 1)
            answer[name] = [value]
            answer[name + "__ts"] = [stamp]
            return answer

        return read

    return wrap


def case_feature_refusals_are_logged(c: Checker) -> None:
    """A 503 features_unavailable logs one fixed reason code, so the cause is visible. The log never holds a hospital, a key, a value or an error message."""
    dropped = online_cases.REFERENCES[1].replace(":", "__", 1)

    def stale(inner: Any) -> Any:
        def read(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            answer = dict(inner(references, key))
            answer.pop(dropped, None)
            return answer

        return read

    def failing(inner: Any) -> Any:
        def read(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            raise planned(RuntimeError("synthetic feature store failure with secret-detail"))

        return read

    def moving(inner: Any) -> Any:
        reads = []

        def read() -> Mapping[str, str]:
            reads.append(1)
            marker = dict(inner())
            return marker if len(reads) == 1 else marker | {"load_id": "another-load"}

        return read

    def unreachable(inner: Any) -> Any:
        def read() -> Mapping[str, str]:
            raise planned(online.OnlineError("Redis failed at marker read (ConnectionError)"))

        return read

    def refusal(label: str, expected: str, prepare: Callable[[World], None] | None = None, **options: Any) -> str:
        with world(**options) as w:
            if prepare is not None:
                prepare(w)
            with captured_logs() as stream:
                reply = ask(w)
            logged = stream.getvalue()
            c.check(f"{label} answers 503 features_unavailable", reply.status == 503 and reply.body.get("error") == "features_unavailable")
            c.check(f"{label} logs reason={expected} once", logged.count(f"reason={expected}") == 1)
            c.check(f"{label} logs the request id", reply.body.get("request_id", "-") in logged)
            c.check(f"{label} logs no hospital, key or value", "AAA001" not in logged and KEY_A not in logged and "secret-detail" not in logged)
            return logged

    refusal("a restarted store with no marker", "marker_absent", lambda w: w.server.restart())
    refusal("a store that is loading", "marker_loading", lambda w: w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"state": "loading"}))
    refusal(
        "a store with another feature schema",
        "schema_hash_mismatch",
        lambda w: w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"feature_schema_sha256": online_cases.OTHER_HASH}),
    )
    refusal("an answer without a requested feature", "features_missing", wrap=stale)
    refusal("an absent view row", "view_row_absent", wrap=with_view(online_cases.REFERENCES[1], None, 0))
    logged = refusal("a feature read that raises", "feature_read_failed", wrap=failing)
    c.check("a failed feature read logs the error type", "cause=RuntimeError" in logged)
    with world() as w:
        with captured_logs() as stream:
            reply = ask(w, "ZZZ999:2022")
        c.check("a hospital-window the store does not hold answers 404", reply.status == 404)
        c.check("and logs no features refusal", "reason=" not in stream.getvalue())
        with captured_logs() as stream:
            ok = ask(w)
        c.check("an answered request logs no features refusal", ok.status == 200 and "reason=" not in stream.getvalue())
    logged = refusal("an unreachable marker store", "marker_read_failed", wrap_marker=unreachable)
    c.check("a failed marker read logs the step and its error type", "ConnectionError" in logged)
    refusal("a marker that changed during the read", "marker_changed", wrap_marker=moving)


def on_set(feature_set: str) -> Callable[[Loader], None]:
    """Configure every loaded version as a model trained on the set."""

    def configure(loader: Loader) -> None:
        loader.set_models.update({PRODUCTION: feature_set, CANDIDATE: feature_set, "5": feature_set})

    return configure


def recorded_reads(asked: list[list[str]], inner: Callable[[str], Any]) -> Callable[[str], Any]:
    """The readers of the model sets, which keep the references of each feature read in ``asked``."""

    def readers(feature_set: str) -> Any:
        read_marker, read_features = inner(feature_set)

        def reading(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
            asked.append(list(references))
            return read_features(references, key)

        return read_marker, reading

    return readers


def case_set_model_served(c: Checker) -> None:
    """A model trained on a model set is served from that set's marker, database and view, and a refused set names its reason in the log."""
    with world(single=False, sets=("m2",), configure=on_set("m2")) as w:
        c.check(
            "the store holds the m2 set and no single-path load", w.server.read_hash(online.CONTROL_DB, online.MARKER_KEY) == {} and w.server.marker() == {}
        )
        reply = ask(w)
        c.check("a model of the m2 set is served with 200", reply.status == 200 and reply.body["model_version"] == PRODUCTION)
        c.check("the response names the set's schema hash", reply.body["feature_schema_sha256"] == online_cases.SET_HASH)
        c.check("the model received the values under the references it lists", w.loader.calls == 1 and set(w.loader.rows[0]) == set(online_cases.SET_MODEL))
        c.check("the values are the set's own load", all(str(value).startswith("s1|") for value in w.loader.rows[0].values()))
        c.check("the row of the prediction holds the set's hash", [row["feature_schema_sha256"] for row in rows_of(w)] == [online_cases.SET_HASH])
        c.check("a hospital-window the set does not hold answers 404", ask(w, "ZZZ999:2022").status == 404)

    def refusal(label: str, expected: str, prepare: Callable[[World], None], **options: Any) -> None:
        with world(**{"single": False, "sets": ("m2",), "configure": on_set("m2"), **options}) as w:
            prepare(w)
            with captured_logs() as stream:
                reply = ask(w)
            c.check(f"{label} answers 503 features_unavailable", reply.status == 503 and reply.body.get("error") == "features_unavailable")
            c.check(f"{label} logs reason={expected} once", stream.getvalue().count(f"reason={expected}") == 1)
            c.check(f"{label} runs no prediction", w.loader.calls == 0)

    marker = online_cases.SET_MARKER
    refusal("a set that is loading", "marker_loading", lambda w: w.server.write_hash(online.CONTROL_DB, marker, {"state": "loading"}))
    refusal("a set with another state", "marker_not_ready", lambda w: w.server.write_hash(online.CONTROL_DB, marker, {"state": "failed"}))
    refusal(
        "a set with another schema",
        "schema_hash_mismatch",
        lambda w: w.server.write_hash(online.CONTROL_DB, marker, {"feature_schema_sha256": online_cases.OTHER_HASH}),
    )
    older = online_cases.OTHER_HASH

    def covering(*hashes: str) -> Callable[[World], None]:
        return lambda w: w.server.write_hash(online.CONTROL_DB, marker, {"covers_schema_sha256": ",".join(hashes)})

    def on_older(loader: Loader) -> None:
        on_set("m2")(loader)
        loader.schema_hashes.update({PRODUCTION: older, CANDIDATE: older})

    for label, covered in (("the one covered schema", (older,)), ("one of two covered schemas", (older, "e" * 64))):
        asked: list[list[str]] = []
        with world(single=False, sets=("m2",), configure=on_older, wrap_sets=partial(recorded_reads, asked)) as w:
            covering(*covered)(w)
            reply = ask(w)
            c.check(f"a model trained on {label} is served with 200", reply.status == 200)
            c.check(f"{label}: the response names the model's own schema hash", reply.body.get("feature_schema_sha256") == older)
            c.check(f"{label}: the store is asked for the model's own references only", asked == [online_cases.SET_SERVED])
    with world(single=False, sets=("m2",), configure=on_set("m2")) as w:
        covering(older)(w)
        c.check("a model on the marker's own schema is served beside a covered one", ask(w).status == 200)
    for label, covered in (
        ("a schema that the list does not name", ("e" * 64,)),
        ("a schema under an empty list", ("",)),
        ("a schema that the list holds only as a part of a longer text", (older + "0",)),
    ):
        refusal(label, "schema_hash_mismatch", covering(*covered), configure=on_older)
    refusal(
        "a model with an empty schema hash under an empty list",
        "schema_hash_mismatch",
        covering(""),
        configure=lambda loader: (on_set("m2")(loader), loader.schema_hashes.update({PRODUCTION: "", CANDIDATE: ""})),
    )
    refusal(
        "a covered schema of a set that is loading",
        "marker_loading",
        lambda w: w.server.write_hash(online.CONTROL_DB, marker, {"state": "loading", "covers_schema_sha256": older}),
        configure=on_older,
    )
    refusal("a restarted store with no set marker", "marker_absent", lambda w: w.server.restart())
    refusal("a set that was never loaded", "marker_absent", lambda w: None, sets=())
    with world(single=False, sets=("m2",), configure=lambda loader: loader.set_models.update({PRODUCTION: "m3", CANDIDATE: "m3", "5": "m3"})) as w:
        with captured_logs() as stream:
            reply = ask(w)
        c.check(
            "a model of a set with no online database answers 503 and logs set_not_online",
            reply.status == 503 and stream.getvalue().count("reason=set_not_online") == 1,
        )
    with world(configure=on_set("m2")) as w:
        with captured_logs() as stream:
            reply = ask(w)
        c.check("a set model is not served from the single path alone", reply.status == 503 and stream.getvalue().count("reason=marker_absent") == 1)
    with world(sets=("m2",)) as w:
        c.check(
            "a model with no set is still served from the single path next to a loaded set",
            ask(w).status == 200 and w.loader.rows[0].keys() == set(online_cases.REFERENCES),
        )


def case_absent_row(c: Checker) -> None:
    """A view row that is absent gives 503 and no prediction. A value published as null still reaches the model."""
    view_reference = online_cases.REFERENCES[1]
    for label, stamp in (("an event time of zero", 0), ("no event time", None)):
        with world(wrap=with_view(view_reference, None, stamp)) as w:
            reply = ask(w)
            c.check(f"an absent row with {label} gives 503", reply.status == 503 and "prediction" not in reply.body)
            c.check(f"the model was not asked for {label}", w.loader.calls == 0)
            c.check(f"no row was written for {label}", rows_of(w) == [])
    with world(wrap=with_view(view_reference, None, online_cases.WINDOW_SECONDS)) as w:
        reply = ask(w)
        c.check("a value published as null answers 200", reply.status == 200)
        c.check("the model received the null for its own preprocessing", w.loader.calls == 1 and w.loader.rows[0][view_reference] is None)
    with world(wrap=with_view(view_reference, "v1|AAA001:2022|x", online_cases.WINDOW_SECONDS)) as w:
        c.check("a present row answers 200", ask(w).status == 200)


def candidate_trouble(loader: Loader) -> None:
    loader.schema_hashes[CANDIDATE] = online_cases.OTHER_HASH


def case_candidate_feature_errors(c: Checker) -> None:
    """A feature error that belongs to the canary model sends its requests to the stable model and ejects the canary. A store that is not ready sends them to
    the stable model too, but does not eject the canary, which answers again once its store is ready. A store that both models read gives 503."""
    keys_ = hospital_keys(40)
    with world(count=40, percent=50, configure=candidate_trouble) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        stable_keys = [key for key, kind in routed.items() if kind == "stable"]
        first = ask(w, canary_keys[0])
        c.check(
            "a canary with another feature schema falls back to the stable model with 200",
            first.status == 200 and first.body["model_version"] == PRODUCTION and first.body["fallback"] is True,
        )
        for key in canary_keys[1:3]:
            ask(w, key)
        c.check("three such failures eject the canary", w.api.health().body[HAI]["candidate"] == "ejected")
        c.check("every stable request still answers 200 from the stable model", all(ask(w, key).body["model_version"] == PRODUCTION for key in stable_keys))
        c.check("the fallback rows name the canary as the routed version", any(row["routed_version"] == CANDIDATE and row["fallback"] for row in rows_of(w)))
    absent = "feature_matrix_extra:x"
    with world(count=40, percent=50, wrap=with_view(absent, None, 0), configure=lambda loader: loader.extra_references.update({CANDIDATE: (absent,)})) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        replies = [ask(w, key) for key in canary_keys[:4]]
        c.check(
            "a canary that needs an absent view row falls back to the stable model",
            all(r.status == 200 and r.body["model_version"] == PRODUCTION for r in replies),
        )
        c.check("and is ejected", w.api.health().body[HAI]["candidate"] == "ejected")
    with world(count=40, percent=50) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"state": "loading"})
        outage = [ask(w, key).status for key in canary_keys[:5]]
        c.check("a store that is loading for both models gives 503 for canary requests", outage == [503] * 5)
        c.check("a store outage does not eject the canary", w.api.health().body[HAI]["candidate"] == CANDIDATE)
    with world(percent=50, sets=("m2",), configure=lambda loader: loader.set_models.update({CANDIDATE: "m2"})) as w:
        canary_keys = [key for key in online_cases.KEYS if canary.route(w.api.deployment(HAI), key.split(":")[0], int(key.split(":")[1]), NOW) == "canary"]
        c.check("a canary whose own store is ready answers its share", ask(w, canary_keys[0]).body.get("model_version") == CANDIDATE)
        w.server.write_hash(online.CONTROL_DB, online_cases.SET_MARKER, {"state": "loading"})
        with captured_logs() as stream:
            waiting = [ask(w, canary_keys[0]) for _ in range(5)]
        c.check(
            "a canary whose own store is not ready falls back to the stable model with 200",
            all(reply.status == 200 and reply.body["model_version"] == PRODUCTION and reply.body["fallback"] is True for reply in waiting),
        )
        c.check("each fallback logs the reason of the canary's store", stream.getvalue().count("reason=marker_loading") == 5)
        w.server.write_hash(online.CONTROL_DB, online_cases.SET_MARKER, {"state": "ready"})
        c.check("the canary answers its share again once its store is ready", ask(w, canary_keys[0]).body.get("model_version") == CANDIDATE)


class SlowWriter:
    """A stand-in for the PyIceberg append: it waits for ``release`` and then commits, as a slow commit does after the caller gave up."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.started = threading.Event()
        self.committed: list[str] = []
        self.calls = 0
        self.fail: Exception | None = None
        self.blocking = True

    def __call__(self, rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        self.calls += 1
        self.started.set()
        if self.blocking:
            self.release.wait(10)
        if self.fail is not None:
            raise self.fail
        self.committed.extend(str(row["answer_id"]) for row in rows)


def sink_rows(*names: str) -> list[dict[str, Any]]:
    return [{"answer_id": name} for name in names]


# The data key every write of the sink names (the bucket policy denies one that does not); the sink refuses to start without it.
SINK_DATA_KEY = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
SINK_ENVIRONMENT = {
    "POLARIS_URI": "http://127.0.0.1:1/api/catalog",
    "POLARIS_CLIENT_ID": "writer",
    "POLARIS_CLIENT_SECRET": "x",
    "DATA_KEY_ARN": SINK_DATA_KEY,
}


def late_commits(c: Checker, w: World) -> None:
    crashes, writer = w.crashes, SlowWriter()
    sink = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=crashes.guard(writer))
    timed_out = False
    try:
        sink.append(sink_rows("a", "b", "c"), 0.2)
    except TimeoutError:
        timed_out = True
    c.check("a slow commit ends in a timeout for the caller", timed_out and writer.started.is_set())
    second = False
    try:
        sink.append(sink_rows("a", "b", "c", "d"), 0.2)
    except TimeoutError:
        second = True
    c.check("a second append is refused while the first still runs, with no second writer", second and writer.calls == 1)
    writer.release.set()
    c.check("the late commit finishes within a deadline", sink.wait_idle(5.0))
    sink.append(sink_rows("a", "b", "c", "d"), 1.0)
    c.check("the retry sends only the row the late commit did not cover", writer.committed == ["a", "b", "c", "d"] and writer.calls == 2)
    sink.append(sink_rows("e"), 1.0)
    c.check("a later append sends only its own rows", writer.committed == ["a", "b", "c", "d", "e"])
    failing = SlowWriter()
    failing.blocking = False
    failing.fail = planned(OSError("synthetic commit failure"))
    other = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=crashes.guard(failing))
    raised = False
    try:
        other.append(sink_rows("x"), 1.0)
    except OSError:
        raised = True
    failing.fail = None
    other.append(sink_rows("x"), 1.0)
    c.check("a failed commit is raised and its rows are sent again", raised and failing.committed == ["x"])
    c.check("close reports a clean stop when nothing runs", sink.close(1.0) is True)
    closed = False
    try:
        sink.append(sink_rows("f"), 1.0)
    except RuntimeError:
        closed = True
    c.check("a closed sink refuses new appends", closed)
    stuck = SlowWriter()
    hanging = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=crashes.guard(stuck))
    with contextlib.suppress(TimeoutError):
        hanging.append(sink_rows("g"), 0.1)
    c.check("close reports a worker that does not stop within its deadline", hanging.close(0.2) is False)
    c.check("a stuck worker is a daemon thread, so it cannot hold the process open", hanging.worker_is_daemon())
    stuck.release.set()
    c.check("the stuck worker ends once released", hanging.wait_idle(5.0))
    kept: list[dict[str, Any]] = []
    slow = SlowWriter()

    def write(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        slow(rows, timeout)
        kept.extend(dict(row) for row in rows)

    shared = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=crashes.guard(write))

    def ask_as(request_id: str, key: str) -> service.Reply:
        ccn, _, year = key.partition(":")
        return w.api.predict(KEY_A, request_id, {"hai_type": HAI, "ccn": ccn, "window_year": int(year)})

    buffer = predictions.PredictionBuffer(shared, columns=CONTRACT["columns"], capacity=10, batch=1, deadline_seconds=0.2, clock=w.clock)
    w.api.buffer = buffer
    first = ask_as("chosen-by-the-caller", online_cases.KEYS[0])
    c.check("the append of the first request passes its deadline", first.status == 200 and buffer.flush() == 0)
    slow.release.set()
    c.check("its late commit ends", shared.wait_idle(5.0))
    repeat = ask_as("chosen-by-the-caller", online_cases.KEYS[1])
    c.check("both answers carry the ID that the caller chose", first.body["request_id"] == repeat.body["request_id"] == "chosen-by-the-caller")
    buffer.flush()
    c.check(
        "a request that repeats the ID of a late committed row keeps its own row, and the late row is not sent again",
        [row["ccn"] for row in kept] == [first.body["ccn"], repeat.body["ccn"]] and buffer.pending() == 0,
    )


def case_sink_late_commit(c: Checker) -> None:
    """After an append timeout the one worker keeps its place, a late commit is remembered and not sent again, and the worker has an owned shutdown."""
    with world() as w:
        late_commits(c, w)


class SameMoment(datetime):
    """A clock that stands still, so that two answers can be equal in every column that the service does not make itself."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> SameMoment:
        return cls(2026, 1, 1, tzinfo=tz)


def case_answer_identity(c: Checker) -> None:
    """Each answer has an ID that the server made, so a reader tells an answer that was sent twice from two equal answers, whatever the append reported."""
    table: list[dict[str, Any]] = []
    replies_lost = iter((True,))

    def commit(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        table.extend(dict(row) for row in rows)
        if next(replies_lost, False):
            raise planned(TimeoutError("synthetic: the commit happened and its reply was lost"))

    with world() as w, mock.patch.object(service, "datetime", SameMoment):
        sink = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=w.crashes.guard(commit))
        buffer = predictions.PredictionBuffer(sink, columns=CONTRACT["columns"], capacity=10, batch=1, deadline_seconds=5.0, clock=w.clock)
        w.api.buffer = buffer
        ccn, _, year = online_cases.KEYS[0].partition(":")
        same = partial(w.api.predict, KEY_A, "chosen-by-the-caller", {"hai_type": HAI, "ccn": ccn, "window_year": int(year)})
        replies = [same()]
        c.check("an append whose reply was lost keeps its row for the retry", buffer.flush() == 0 and buffer.pending() == 1 and len(table) == 1)
        replies.append(same())
        c.check("the retry sends both rows", buffer.flush() == 2 and buffer.pending() == 0)
        c.check("the sink closes", sink.close(1.0))
    c.check("the caller sees two equal answers and no server ID", replies[0] == replies[1] and "answer_id" not in replies[0].body)
    answers = [row.get("answer_id") for row in table]
    others = [{name: value for name, value in row.items() if name != "answer_id"} for row in table]
    c.check("the table holds three rows that are equal in every other column", len(others) == 3 and others[0] == others[1] == others[2])
    c.check("and the two answers once repeats are removed by answer_id alone", None not in answers and len(set(answers)) == 2)
    c.check("the retry kept the ID of the first answer", answers[0] == answers[1])


class SchemaStandIn:
    """The parts of a PyIceberg schema that the sink uses."""

    def __init__(self, *fields: SimpleNamespace) -> None:
        self.fields = fields

    def as_arrow(self) -> list[str]:
        return [item.name for item in self.fields]


class TableStandIn:
    """A stand-in for the PyIceberg 0.12.0 table: ``update_schema`` adds optional columns at the end with the next field ID, and commits when its block ends."""

    def __init__(self, schema: SchemaStandIn) -> None:
        self.history = [schema]
        self.rows: list[dict[str, Any]] = []

    def schema(self) -> SchemaStandIn:
        return self.history[-1]

    @contextlib.contextmanager
    def update_schema(self) -> Iterator[Any]:
        fields = list(self.schema().fields)

        def add_column(path: str, field_type: str) -> None:
            fields.append(SimpleNamespace(field_id=max(item.field_id for item in fields) + 1, name=path, field_type=field_type, required=False))

        yield SimpleNamespace(add_column=add_column)
        self.history.append(SchemaStandIn(*fields))

    def append(self, rows: list[dict[str, Any]]) -> None:
        self.rows.extend(rows)


class CatalogStandIn:
    def __init__(self) -> None:
        self.tables: dict[str, TableStandIn] = {}

    def create_namespace_if_not_exists(self, namespace: str) -> None:
        del namespace

    def create_table_if_not_exists(self, identifier: str, schema: SchemaStandIn) -> TableStandIn:
        return self.tables.setdefault(identifier, TableStandIn(schema))

    def load_table(self, identifier: str) -> TableStandIn:
        return self.tables[identifier]


def catalog_modules(folder: Path) -> tuple[str, Callable[[str], Any]]:
    """The name of the client and the import function that gives the sink a local catalog: the real PyIceberg over SQLite where it is installed (the serving
    image), else stand-ins. The stand-in for PyArrow drops a value whose column the schema lacks, as ``Table.from_pylist`` does."""
    if all(importlib.util.find_spec(name) is not None for name in ("pyiceberg", "pyarrow", "sqlalchemy")):
        catalog = importlib.import_module("pyiceberg.catalog.sql").SqlCatalog("hai", uri=f"sqlite:///{folder / 'catalog.db'}", warehouse=folder.as_uri())
        installed = {
            "pyiceberg.catalog": SimpleNamespace(load_catalog=lambda _name, **_properties: catalog),
            "pyiceberg.schema": importlib.import_module("pyiceberg.schema"),
            "pyiceberg.types": importlib.import_module("pyiceberg.types"),
            "pyarrow": importlib.import_module("pyarrow"),
        }
        return f"PyIceberg {importlib.import_module('pyiceberg').__version__} over SQLite", installed.__getitem__
    stand_in = CatalogStandIn()
    modules = {
        "pyiceberg.catalog": SimpleNamespace(load_catalog=lambda _name, **_properties: stand_in),
        "pyiceberg.schema": SimpleNamespace(Schema=SchemaStandIn),
        "pyiceberg.types": SimpleNamespace(
            NestedField=lambda field_id, name, field_type, required: SimpleNamespace(field_id=field_id, name=name, field_type=field_type, required=required),
            **{kind: partial(str, kind) for kind in iceberg_sink.TYPES.values()},
        ),
        "pyarrow": SimpleNamespace(
            Table=SimpleNamespace(from_pylist=lambda rows, schema: [{name: row.get(name) for name in schema} for row in rows]),
        ),
    }
    return "the PyIceberg 0.12.0 table stand-in", modules.__getitem__


def case_table_follows_the_contract(c: Checker) -> None:
    """The owner's table creation adds the columns that an older table lacks and stops at any other difference. The sink refuses a table that lacks a column."""
    environ = {"POLARIS_URI": "http://127.0.0.1:1/api/catalog", "POLARIS_CLIENT_ID": "admin", "POLARIS_CLIENT_SECRET": "x", "DATA_KEY_ARN": SINK_DATA_KEY}
    names = list(CONTRACT["columns"])
    identifier = f"{CONTRACT['namespace']}.{CONTRACT['table']}"
    older = {name: kind for name, kind in CONTRACT["columns"].items() if name != "answer_id"}
    c.check("the new column is the last one of the contract", names == [*older, "answer_id"])
    row = {name: None for name in names} | {"request_id": "chosen-by-the-caller", "answer_id": "answer0"}
    with tempfile.TemporaryDirectory(prefix="serving_table_") as name, contextlib.ExitStack() as stack:
        folder = Path(name)

        def catalog_for(label: str) -> tuple[str, Any, Callable[[Mapping[str, str]], None]]:
            """A new catalog, and a call that runs the table creation of the module with the given columns as its contract."""
            place = folder / label
            place.mkdir()
            client, import_module = catalog_modules(place)

            def create(columns: Mapping[str, str]) -> None:
                contract = place / "contract.json"
                contract.write_text(json.dumps(CONTRACT | {"columns": columns}))
                with mock.patch.object(iceberg_sink, "CONTRACT", contract):
                    iceberg_sink.create_table(environ)

            stack.enter_context(mock.patch.object(iceberg_sink, "importlib", SimpleNamespace(import_module=import_module)))
            return client, import_module("pyiceberg.catalog").load_catalog("hai"), create

        def fields(catalog: Any) -> list[tuple[int, str, str, bool]]:
            return [(item.field_id, item.name, str(item.field_type), item.required) for item in catalog.load_table(identifier).schema().fields]

        def error_of(call: Callable[[], object]) -> str:
            try:
                call()
            except Exception as error:
                return f"{type(error).__name__}: {error}"
            return ""

        stack.enter_context(mock.patch.object(iceberg_sink.reads, "polaris_token", return_value=feast_aws_cases.ISSUED))
        client, catalog, create = catalog_for("older")
        create(older)
        before = fields(catalog)
        c.check(f"an older table holds the older columns ({client})", [item[1] for item in before] == list(older))
        sink = iceberg_sink.IcebergSink(environ)
        refusal = error_of(lambda: sink.append([row], 20.0))
        c.check(
            f"the sink refuses a table without the column, and says which one and what to do ({refusal})", "answer_id" in refusal and "create_table" in refusal
        )
        buffer = predictions.PredictionBuffer(sink, columns=CONTRACT["columns"], capacity=1, batch=1, deadline_seconds=20.0, clock=Clock())
        buffer.reserve()
        buffer.add(row)
        with captured_logs() as logs:
            buffer.flush()
        told = [line for line in logs.getvalue().splitlines() if "prediction append failed" in line]
        c.check(f"the log of the flush says it too ({told})", len(told) == 1 and "answer_id" in told[0] and "create_table" in told[0])
        with blocked_log() as (came, _gate):
            line = in_thread(partial(logging.getLogger("another_thread").warning, "a line that blocks the log"), "blocked_line")
            c.check("another thread blocks the log", came.wait(START_DEADLINE))
            refusal = error_of(lambda: sink.append([row], 5.0))
            c.check(f"a blocked log does not hold that refusal ({refusal})", refusal.startswith("TableDiffers"))
        line.join(START_DEADLINE)
        c.check("the append that was refused has ended", sink.wait_idle(START_DEADLINE))
        create(CONTRACT["columns"])
        after = fields(catalog)
        text = before[0][2]  # the type of request_id, a string column
        c.check("the creation adds the column at the end, optional, and keeps every field ID", after == [*before, (len(before) + 1, "answer_id", text, False)])
        schemas = catalog.load_table(identifier).history if isinstance(catalog, CatalogStandIn) else catalog.load_table(identifier).schemas()
        create(CONTRACT["columns"])
        again = catalog.load_table(identifier).history if isinstance(catalog, CatalogStandIn) else catalog.load_table(identifier).schemas()
        c.check("a second run changes nothing", fields(catalog) == after and len(schemas) == len(again) == 2)
        c.check("the sink then appends the row", error_of(lambda: sink.append([row], 20.0)) == "")
        table = catalog.load_table(identifier)
        rows = table.rows if isinstance(table, TableStandIn) else table.scan().to_arrow().to_pylist()
        c.check("the row in the table holds its answer ID", [item["answer_id"] for item in rows] == ["answer0"])
        c.check("the sink closes", sink.close(5.0))
        different = {
            "another type": older | {"window_year": "string"},
            "a column that the contract lacks": older | {"note": "string"},
            "another order": {name: older[name] for name in reversed(older)},
            "a column missing between two others": {name: kind for name, kind in CONTRACT["columns"].items() if name != "ccn"},
        }
        for label, columns in different.items():
            _, catalog, create = catalog_for(label.replace(" ", "_"))
            create(columns)
            before = fields(catalog)
            refusal = error_of(partial(create, CONTRACT["columns"]))
            c.check(f"the creation stops at {label} and changes nothing ({refusal})", "differs from the contract" in refusal and fields(catalog) == before)


SINK_CLOSE_SECONDS = 5.0


def check_sink_header(c: Checker, deadline: float, stalled: bool) -> None:
    """Append one row through the sink against the REST catalog stand-in and check the table request, with a stalled table reply when ``stalled``."""
    real = importlib.util.find_spec("pyiceberg") is not None
    client = f"PyIceberg {importlib.import_module('pyiceberg').__version__}" if real else "the PyIceberg 0.12.0 header stand-in"
    standin = SimpleNamespace(import_module=lambda _name: SimpleNamespace(load_catalog=feast_aws_cases.RestClientStandIn))
    outcome: dict[str, str] = {}
    before = set(threading.enumerate())
    with feast_aws_cases.rest_catalog_server() as server:
        endpoint = f"http://127.0.0.1:{server.server_port}/api/catalog"
        environ = {"POLARIS_URI": endpoint, "POLARIS_CLIENT_ID": "writer", "POLARIS_CLIENT_SECRET": "x", "DATA_KEY_ARN": SINK_DATA_KEY}
        sink = iceberg_sink.IcebergSink(environ)
        if stalled:
            server.table_gate.clear()

        def append() -> None:
            try:
                sink.append(sink_rows("a"), deadline)
            except Exception as error:
                outcome["error"] = f"{type(error).__name__}: {error}"

        patches: list[Any] = [mock.patch.object(iceberg_sink.reads, "polaris_token", return_value=feast_aws_cases.ISSUED)]
        if not real:
            patches.append(mock.patch.object(iceberg_sink, "importlib", standin))
        owned = set(threading.enumerate())
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            worker = in_thread(append, "sink_append")
            try:
                stop_worker(c, f"the sink append ({client})", worker, server.abort_connections, 20)
                if stalled:
                    c.check(
                        "the table reply was held past the caller's deadline",
                        server.table_held.is_set() and outcome.get("error", "").startswith("TimeoutError"),
                    )
                    c.check("the sink's own client was still waiting when the caller gave up", any(t.name == "iceberg_append" for t in threading.enumerate()))
            finally:
                # The caller may have ended at its deadline while the sink's own client still waits, so stop_worker never aborts it: abort here, always.
                server.abort_connections()
                c.check(f"the sink closes within {SINK_CLOSE_SECONDS:g} s ({client})", sink.close(SINK_CLOSE_SECONDS))
                server.table_gate.set()
                worker.join(SINK_CLOSE_SECONDS)
                settle_threads(c, f"the sink client ({client}) before the patches end", owned)
        paths = [request["path"] for request in server.requests]
        c.check("the client asked for the catalog config", any(path.endswith("/v1/config") for path in paths))
        c.check("the client asked for the predictions table", any(path.endswith(f"/tables/{CONTRACT['table']}") for path in paths))
        delegated = [request["path"] for request in server.requests if feast_aws_cases.DELEGATION_HEADER.lower() in request["headers"]]
        c.check(f"no request carries the {feast_aws_cases.DELEGATION_HEADER} header", delegated == [])
        refused = [request["path"] for request in server.requests if request["status"] == 400]
        c.check("no table load is refused for credential vending", refused == [])
    settle_threads(c, f"the sink header case ({client})", before)


def case_sink_names_its_region(c: Checker) -> None:
    """The sink names the task's region to PyIceberg, so its S3 file writer never asks the bucket for its region (HeadBucket)."""
    seen: list[dict[str, Any]] = []

    def load_catalog(name: str, **properties: Any) -> object:
        seen.append({"name": name, **properties})
        return object()

    standin = SimpleNamespace(import_module=lambda _name: SimpleNamespace(load_catalog=load_catalog))
    environ = {
        "POLARIS_URI": "http://10.0.0.5:8181/api/catalog",
        "POLARIS_CLIENT_ID": "writer",
        "POLARIS_CLIENT_SECRET": "x",
        "AWS_REGION": "us-west-2",
        "DATA_KEY_ARN": SINK_DATA_KEY,
    }
    sink = iceberg_sink.IcebergSink(environ)
    with mock.patch.object(iceberg_sink.reads, "polaris_token", return_value=feast_aws_cases.ISSUED), mock.patch.object(iceberg_sink, "importlib", standin):
        sink._catalog(10.0)
    c.check("the sink opens catalog hai once", [item["name"] for item in seen] == ["hai"])
    c.check("the sink names the task's region", bool(seen) and seen[0].get("s3.region") == "us-west-2")
    c.check("the sink still asks for no vended credentials", bool(seen) and iceberg_sink.reads.ACCESS_DELEGATION_PROPERTY in seen[0])
    c.check("the sink closes", sink.close(1.0))


def case_sink_requests_no_vended_credentials(c: Checker) -> None:
    """The sink opens the REST catalog without asking Polaris for vended credentials, so no table load carries the access delegation header."""
    check_sink_header(c, 10.0, stalled=False)


def case_sink_stalled_reply_leaves_no_client(c: Checker) -> None:
    """A table reply that outlasts the caller deadline ends the caller with a timeout, and the case closes the sink client and leaves no thread."""
    check_sink_header(c, 2.0, stalled=True)


def case_create_table_requests_no_vended_credentials(c: Checker) -> None:
    """The owner's table creation opens the REST catalog without asking Polaris for vended credentials, so no namespace or table creation carries the header."""
    real = importlib.util.find_spec("pyiceberg") is not None
    client = f"PyIceberg {importlib.import_module('pyiceberg').__version__}" if real else "the PyIceberg 0.12.0 header stand-in"
    types = SimpleNamespace(
        NestedField=lambda index, name, kind, required: (index, name, kind), **{kind: (lambda kind=kind: kind) for kind in iceberg_sink.TYPES.values()}
    )
    modules = {
        "pyiceberg.catalog": SimpleNamespace(load_catalog=feast_aws_cases.RestClientStandIn),
        "pyiceberg.types": types,
        "pyiceberg.schema": SimpleNamespace(Schema=lambda *fields: list(fields)),
    }
    standin = SimpleNamespace(import_module=lambda name: modules[name])
    with feast_aws_cases.rest_catalog_server() as server:
        endpoint = f"http://127.0.0.1:{server.server_port}/api/catalog"
        environ = {"POLARIS_URI": endpoint, "POLARIS_CLIENT_ID": "admin", "POLARIS_CLIENT_SECRET": "x", "DATA_KEY_ARN": SINK_DATA_KEY}

        def create() -> None:
            with contextlib.suppress(Exception):
                iceberg_sink.create_table(environ)

        patches: list[Any] = [mock.patch.object(iceberg_sink.reads, "polaris_token", return_value=feast_aws_cases.ISSUED)]
        if not real:
            patches.append(mock.patch.object(iceberg_sink, "importlib", standin))
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            worker = in_thread(create, "table_creation")
            stop_worker(c, f"the table creation ({client})", worker, server.abort_connections, 20)
        posts = [request["path"] for request in server.requests if request["method"] == "POST"]
        c.check("the client created the serving namespace", any(path.endswith("/v1/namespaces") for path in posts))
        c.check(f"the client created the {CONTRACT['table']} table", any(path.endswith(f"/namespaces/{CONTRACT['namespace']}/tables") for path in posts))
        delegated = [request["path"] for request in server.requests if feast_aws_cases.DELEGATION_HEADER.lower() in request["headers"]]
        c.check(f"no request carries the {feast_aws_cases.DELEGATION_HEADER} header", delegated == [])
        refused = [request["path"] for request in server.requests if request["status"] == 400]
        c.check("no creation is refused for credential vending", refused == [])


def case_nonfinite(c: Checker) -> None:
    """A prediction that is not a finite number is a model failure: it triggers fallback and ejection, and it is never returned or recorded."""
    keys_ = hospital_keys(40)
    with world(count=40, percent=50) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        w.loader.nonfinite[CANDIDATE] = math.nan
        first = ask(w, canary_keys[0])
        c.check(
            "a NaN from the canary falls back to the stable model with 200",
            first.status == 200 and first.body["model_version"] == PRODUCTION and first.body["fallback"] is True,
        )
        for key in canary_keys[1:3]:
            ask(w, key)
        c.check("three nonfinite answers eject the canary", w.api.health().body[HAI]["candidate"] == "ejected")
        w.loader.nonfinite[CANDIDATE] = math.inf
        c.check("an infinite answer is handled alike", ask(w, canary_keys[3]).body["model_version"] == PRODUCTION)
        c.check("no recorded prediction is nonfinite", all(math.isfinite(row["prediction"]) for row in rows_of(w)))
    with world(count=40, percent=50) as w:
        routed = {key: canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) for key in keys_}
        stable_keys = [key for key, kind in routed.items() if kind == "stable"]
        canary_keys = [key for key, kind in routed.items() if kind == "canary"]
        w.loader.nonfinite[PRODUCTION] = -math.inf
        refused_ = [ask(w, key) for key in stable_keys[:5]]
        c.check("a nonfinite stable answer gives 503 with no prediction", all(r.status == 503 and "prediction" not in r.body for r in refused_))
        c.check("the canary still answers its own requests", all(ask(w, key).status == 200 for key in canary_keys[:3]))
        c.check("no row holds the nonfinite value", all(math.isfinite(row["prediction"]) for row in rows_of(w)))
        reply = ask(w, stable_keys[0])
        c.check("the refusal body is valid JSON", json.loads(json.dumps(reply.body, allow_nan=False)) == reply.body)


def case_admit_before_body(c: Checker) -> None:
    """The key check and the rate limit come before the body is read, every refusal is counted once, and the streamed body has a size and a time limit."""
    with world(rate=600, burst=3) as w:
        refused_ = w.api.admit(None)
        c.check("a missing key is refused at admission with 401, before any body", isinstance(refused_, service.Reply) and refused_.status == 401)
        c.check("a wrong key is refused alike", isinstance(w.api.admit("sk-test-wrong-key-12345"), service.Reply))
        admitted = [w.api.admit(KEY_A) for _ in range(3)]
        c.check("a valid key is admitted until its burst is used", all(isinstance(item, service.Admitted) for item in admitted))
        limited = w.api.admit(KEY_A)
        c.check("the burst ends in 429 at admission", isinstance(limited, service.Reply) and limited.status == 429 and "Retry-After" in limited.headers)
        _, samples = scrape(w.api.metrics.render())
        c.check(
            "admission refusals are counted once each",
            series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="401") == [2.0]
            and series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="429") == [1.0],
        )
        c.check("a refused admission read no feature and reserved no room", w.reads == [] and w.api.buffer.pending() == 0)
        granted = [item for item in admitted if isinstance(item, service.Admitted)]
        if len(granted) != 3:
            return
        first, second = granted[0], granted[1]
        reply = w.api.finish(first, None, {"hai_type": HAI, "ccn": "AAA001", "window_year": 2022})
        c.check("an admitted request finishes with the same answer predict gives", reply.status == 200 and isinstance(reply.body.get("prediction"), float))
        _, samples = scrape(w.api.metrics.render())
        c.check(
            "admission and finish count the request once", series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="200") == [1.0]
        )
        cut = w.api.reject_body(second, 413, "body_too_large")
        c.check("a refused body answers its status and is counted", cut.status == 413 and cut.body == {"error": "body_too_large"})
        _, samples = scrape(w.api.metrics.render())
        c.check("the refused body shows in the counter", series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="413") == [1.0])
    budget = body.BodyBudget(limit=10, seconds=5.0, clock=Clock())
    budget.add(b"123456")
    budget.add(b"7890")
    c.check("a body of exactly the limit is accepted", budget.total == 10)
    c.check("one more byte is refused as too large", raised_body(lambda: budget.add(b"x"), body.BodyTooLarge, 413))
    c.check(
        "a declared length over the limit is refused before any read",
        raised_body(lambda: body.BodyBudget(limit=10, seconds=5.0, clock=Clock()).declare("11"), body.BodyTooLarge, 413),
    )
    c.check(
        "a declared length that is not a number is refused",
        raised_body(lambda: body.BodyBudget(limit=10, seconds=5.0, clock=Clock()).declare("1e3"), body.BodyInvalid, 400),
    )
    clock = Clock()
    slow = body.BodyBudget(limit=100, seconds=5.0, clock=clock)
    slow.add(b"a")
    clock.now += 6
    c.check("a chunk that arrives after the deadline is refused as too slow", raised_body(lambda: slow.add(b"b"), body.BodyTooSlow, 408))
    c.check("the remaining time is clamped to the deadline", abs(body.BodyBudget(limit=1, seconds=5.0, clock=Clock()).remaining() - 5.0) < 1e-9)
    c.check("no time left is refused too", raised_body(slow.remaining, body.BodyTooSlow, 408))


def raised_body(call: Callable[[], object], kind: type[body.BodyRefused], status: int) -> bool:
    try:
        call()
    except body.BodyRefused as error:
        return isinstance(error, kind) and error.status == status
    return False


def case_key_tool(c: Checker) -> None:
    """The documented way to make a key gives a hash of exactly the bytes a caller presents, and the key is never printed."""
    with tempfile.TemporaryDirectory(prefix="serving_keys_") as folder:
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = keys.main(["new", "--id", "ops", "--output", folder])
        key_file = Path(folder) / "api_key"
        raw = key_file.read_bytes() if key_file.exists() else b""
        c.check("the tool succeeds and writes the key file", code == 0 and bool(raw))
        c.check("the key file holds the key and no trailing whitespace", raw == raw.strip() and len(raw) == 48)
        c.check("the key file is private to its owner", key_file.exists() and (key_file.stat().st_mode & 0o777) == 0o600)
        printed = output.getvalue()
        entry = json.loads(printed.splitlines()[-1]) if printed.strip() else {}
        c.check("what the tool prints is the hash entry for the key identifier", list(entry) == ["ops"])
        c.check("the key ring made from that entry accepts exactly the key file's text", keys.KeyRing.from_hashes(entry).identify(raw.decode()) == "ops")
        c.check("the key ring refuses the key with a newline added", keys.KeyRing.from_hashes(entry).identify(raw.decode() + "\n") is None)
        c.check("the tool never prints the key", raw.decode() not in printed)
        again = io.StringIO()
        with contextlib.redirect_stdout(again), contextlib.redirect_stderr(again):
            second = keys.main(["new", "--id", "ops", "--output", folder])
        c.check("a second run does not overwrite the key file", second != 0 and key_file.read_bytes() == raw)
        bad = io.StringIO()
        with contextlib.redirect_stdout(bad), contextlib.redirect_stderr(bad):
            wrong = keys.main(["new", "--id", "Not A Key Id", "--output", folder])
        c.check("a key identifier that the ring refuses is refused at creation", wrong != 0)


def refusal_text(call: Callable[[], object]) -> str:
    try:
        call()
    except deploy.DeployRefused as error:
        return str(error)
    return ""


def refused(call: Callable[[], object]) -> bool:
    try:
        call()
    except (deploy.DeployRefused, manifests.ManifestConflict):
        return True
    except Exception:
        return False
    return False


def previous_record(deployment_id: str, candidate: str | None, percent: int) -> bytes:
    """A deployment record as the first release wrote it: the same format version and no sequence field."""
    document = {"version": 1, "hai_type": HAI, "deployment_id": deployment_id, "stable_version": PRODUCTION, "candidate_version": candidate, "percent": percent}
    return (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()


def case_previous_record_format(c: Checker) -> None:
    """A record written before the sequence field still reads as the first deployment, serves after a cold start and numbers the next deploy one above it."""
    old = previous_record(RUN_1, CANDIDATE, 20)
    c.check("a record without a sequence parses as sequence 1", canary.Deployment.parse(old).sequence == 1)
    try:
        canary.Deployment.parse(old.replace(b'"percent"', b'"extra":1,"percent"'))
        unknown_refused = False
    except canary.DeploymentInvalid:
        unknown_refused = True
    c.check("a record with another unknown field is still refused", unknown_refused)
    with world(deployment=False) as w:
        w.store.put_history(HAI, RUN_1, old)
        w.store.replace_active(HAI, old, None)
        refreshed(w)
        reply = ask(w)
        c.check("a fresh service serves from a previous-format active record", reply.status == 200 and w.api.health().status == 200)
        later = deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_2)
        c.check("a deploy over it is numbered 2 and writes the current format", later.status == "written" and later.deployment.sequence == 2)
        c.check(
            "a retry of the previous-format deployment is refused as replaced",
            refused(
                lambda: deploy.run(
                    registry=w.registry,
                    manifests=w.store,
                    hai_type=HAI,
                    candidate_version=CANDIDATE,
                    percent=20,
                    mode="canary",
                    canary_ttl_hours=TTL_HOURS,
                    research_run=RESEARCH,
                    now=NOW,
                    deployment_id=RUN_1,
                )
            ),
        )
        again = deploy.run(registry=w.registry, manifests=w.store, hai_type=HAI, candidate_version=None, percent=0, mode="stable", deployment_id=RUN_2)
        c.check("a retry of the new deployment changes nothing", again.status == "unchanged")
    with world(deployment=False) as w:
        w.store.put_history(HAI, RUN_1, old)
        finished = deploy.run(
            registry=w.registry,
            manifests=w.store,
            hai_type=HAI,
            candidate_version=CANDIDATE,
            percent=20,
            mode="canary",
            canary_ttl_hours=TTL_HOURS,
            research_run=RESEARCH,
            now=NOW,
            deployment_id=RUN_1,
        )
        c.check("a previous-format history record with no active record finishes on retry", finished.status == "written" and finished.deployment.sequence == 1)


def case_predictions(c: Checker) -> None:
    """The append never fails a request, retries without duplicates and has a deadline. A full buffer refuses new requests and drops no acknowledged row."""
    with world(capacity=5) as w:
        w.sink.fail = True
        replies = [ask(w, key) for key in list(online_cases.KEYS) * 2]
        accepted = [reply for reply in replies if reply.status == 200]
        refused_ = [reply for reply in replies if reply.status == 503]
        c.check("a failing sink does not fail a request that has room", len(accepted) == 5)
        c.check(
            "the three requests over the capacity are refused with 503 and a retry time",
            len(refused_) == 3 and all(int(r.headers.get("Retry-After", "0")) >= 1 for r in refused_),
        )
        c.check("a refused request names the backlog", all(r.body.get("error") == "predictions_backlog" for r in refused_))
        calls, reads = w.loader.calls, len(w.reads)
        ask(w)
        c.check("a refused request reads no feature and asks no model", w.loader.calls == calls and len(w.reads) == reads)
        with captured_logs() as logs:
            w.api.buffer.flush()
        c.check("the failed flush kept every acknowledged row", w.api.buffer.pending() == 5)
        c.check("the log tells the failed append once", logs.getvalue().count("prediction append failed (TimeoutError); 5 rows kept") == 1)
        c.check("the flush passed its deadline to the sink", w.sink.timeouts == [5.0])
        w.sink.fail = False
        w.api.buffer.flush()
        sent = {row["request_id"] for row in w.sink.rows}
        c.check("the next flush appends each acknowledged row once", len(w.sink.rows) == 5 and sent == {r.body["request_id"] for r in accepted})
        w.api.buffer.flush()
        c.check("a flush with nothing pending appends nothing", len(w.sink.rows) == 5)
        c.check("the room is back after the flush", ask(w).status == 200)
        _, samples = scrape(w.api.metrics.render())
        c.check("the refusals are counted as 503 answers", series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="503") == [4.0])
    with world(capacity=2) as w:
        for _ in range(5):
            ask(w, "ZZZ999:2022")
            ask(w, "AAA:2022")
        c.check("requests that end without a row give their room back", ask(w).status == 200 and ask(w).status == 200 and ask(w).status == 503)
    c.check("a row with another column set is refused before it reaches the sink", refused_row())


def refused_row() -> bool:
    buffer = predictions.PredictionBuffer(Sink(), columns=CONTRACT["columns"], capacity=3, batch=1, deadline_seconds=1.0, clock=Clock())
    try:
        buffer.add({"request_id": "x", "api_key": KEY_A})
    except predictions.RowRefused:
        return True
    return False


def case_dag(c: Checker) -> None:
    """serving_deploy_dag: a closed request of the HAI type and the mode alone, one job chain and no way to name a version, a share or the AWS route."""
    from orchestration import graph, training_contract

    ok = {"hai_type": HAI, "deploy_mode": "canary"}
    c.check("a closed request is accepted", training_contract.serving_parameters_for(ok) == ok)
    c.check("a stable request is accepted", training_contract.serving_parameters_for(ok | {"deploy_mode": "stable"})["deploy_mode"] == "stable")
    c.check("the closed request and the manual form offer canary and stable only", training_contract.SERVE_MODES == ("canary", "stable"))
    for name, bad in {
        "a candidate version": ok | {"candidate_version": CANDIDATE},
        "a percent": ok | {"percent": 10},
        "a version and a percent": ok | {"candidate_version": CANDIDATE, "percent": 10},
        "an extra parameter": ok | {"alias": "production"},
        "a missing mode": {"hai_type": HAI},
        "a missing type": {"deploy_mode": "canary"},
        "an unknown HAI type": ok | {"hai_type": "HAI_9"},
        "the retired rollback mode": ok | {"deploy_mode": "rollback"},
        "an unknown mode": ok | {"deploy_mode": "promote"},
        "a list": [ok],
    }.items():
        c.check(f"{name} is refused", rejected(training_contract.serving_parameters_for, bad))
    c.check(
        "the graph rules know the DAG as one job chain",
        "serving_deploy_dag" in graph.COLLAPSED_DAGS and "serving_deploy_dag" not in graph.PIPELINE_CHAINS,
    )
    source = ast.parse((ROOT / "dags/serving_deploy_dag.py").read_text())
    calls = [node for node in ast.walk(source) if isinstance(node, ast.Call)]
    c.check(
        "the DAG file builds one job chain of the serve job through the shared runtime",
        [ast.unparse(call) for call in calls if getattr(call.func, "id", "") in ("build_tasks", "build_job_chain")]
        == ["build_job_chain('serve_deploy', family='serve')"],
    )
    form = (ROOT / "dags/serving_deploy_dag.py").read_text()
    c.check(
        "the form asks for the type, the mode and the research run to deploy from, and names no version or share",
        all(f'"{name}": Param' in form for name in ("hai_type", "deploy_mode", "research_run"))
        and "SERVE_MODES" in form
        and not any(word in form for word in ("candidate_version", "percent")),
    )
    dag_ids = [kw.value.value for call in calls for kw in call.keywords if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant)]
    c.check(
        "the DAG has the contract's id, no schedule and one active run",
        dag_ids == ["serving_deploy_dag"] and "schedule=None" in ast.unparse(source) and "max_active_runs=1" in ast.unparse(source),
    )


def replay_send(w: World, payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
    reply = w.api.predict(KEY_A, None, payload)
    return reply.status, reply.headers, reply.body


def replay_corpus(count: int) -> list[tuple[str, int]]:
    return [(key.split(":")[0], 2022) for key in hospital_keys(count)]


def case_replay_and_compare(c: Checker) -> None:
    """Replayed requests give the split counts and the prediction comparison, wait out a rate limit within a deadline and never print the key."""
    with world(count=200, percent=20) as w:

        def pause(seconds: float) -> None:
            w.clock.now += seconds

        result = replay.run(partial(replay_send, w), replay_corpus(200), HAI, clock=w.clock, sleep=pause, deadline_seconds=60.0)
        c.check("all 200 replayed requests answered 200", result["statuses"] == {"200": 200})
        canary_count = result["served_by"].get("canary", 0)
        c.check("the replay sent between 23 and 57 requests to the canary", 23 <= canary_count <= 57 and canary_count + result["served_by"]["stable"] == 200)
        comparison = result["comparison"]
        c.check(
            "the comparison is made with enough rows on each side",
            comparison["status"] == "ok" and comparison["stable"]["count"] >= 30 and comparison["canary"]["count"] >= 30,
        )
        c.check("disjoint prediction sets give a distance of 1", comparison["ks_statistic"] == 1.0)
        c.check("the mean shift is the gap between the stub models", 0.9 < comparison["mean_shift"] < 1.1)
        c.check("the report holds no key", KEY_A not in json.dumps(result))
    with world(count=4, percent=20) as w:
        small = replay.run(partial(replay_send, w), replay_corpus(4), HAI, clock=w.clock, sleep=lambda seconds: None, deadline_seconds=60.0)
        c.check("too few rows on a side give no comparison", small["comparison"]["status"] == "insufficient")
    with world(count=40, rate=60, burst=5) as w:
        waits: list[float] = []

        def record(seconds: float) -> None:
            waits.append(seconds)
            w.clock.now += seconds

        limited = replay.run(partial(replay_send, w), replay_corpus(40), HAI, clock=w.clock, sleep=record, deadline_seconds=300.0)
        c.check("a rate limit is waited out until every request answers 200", limited["statuses"] == {"200": 40} and len(waits) > 0)
    with world(count=40, rate=60, burst=1) as w:

        def tick(seconds: float) -> None:
            w.clock.now += seconds

        c.check("a replay that cannot finish within its deadline fails", deadline_failed(w, tick))
    c.check("a corpus line that is not a ccn and a year is refused", corpus_refused("AAA001,2022\nnot-a-line\n"))
    c.check("a corpus over the line limit is refused", corpus_refused("AAA001,2022\n" * (replay.MAX_CORPUS + 1)))


def case_replay_budget(c: Checker) -> None:
    """A replay never waits longer than the time it has left: a long Retry-After is clamped to the budget and the replay then fails at its deadline."""
    clock = Clock()
    slept: list[float] = []

    def pause(seconds: float) -> None:
        slept.append(seconds)
        clock.now += seconds

    def always_limited(payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        return 429, {"Retry-After": "60"}, {"error": "rate_limited"}

    start = clock.now
    failed = False
    try:
        replay.run(always_limited, [("AAA001", 2022)], HAI, clock=clock, sleep=pause, deadline_seconds=1.0)
    except replay.ReplayDeadline:
        failed = True
    c.check("a Retry-After of 60 seconds on a 1 second deadline ends in the deadline error", failed)
    c.check("no wait is longer than the time left", all(seconds <= 1.0 + 1e-9 for seconds in slept))
    c.check("the replay does not run past its deadline", clock.now - start <= 1.0 + 1e-9)
    clock2 = Clock()

    def odd(payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        return 429, {"Retry-After": "soon"}, {}

    waits: list[float] = []

    def note(seconds: float) -> None:
        waits.append(seconds)
        clock2.now += seconds

    with contextlib.suppress(replay.ReplayDeadline):
        replay.run(odd, [("AAA001", 2022)], HAI, clock=clock2, sleep=note, deadline_seconds=3.0)
    seen: list[float] = []

    def timed(payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        seen.append(timeout)
        clock3.now += 1.5
        return 200, {}, {"served_by": "stable", "prediction": 1.0, "model_version": "3"}

    clock3 = Clock()
    replay.run(timed, [("AAA001", 2022), ("AAA002", 2022)], HAI, clock=clock3, sleep=lambda seconds: None, deadline_seconds=3.0)
    c.check("every request timeout is the smaller of the default and the time left", seen == [3.0, 1.5])
    c.check("a Retry-After that is not a number waits a short default within the budget", bool(waits) and all(0 < seconds <= 3.0 for seconds in waits))


REPLAY_ROWS = 650
REPLAY_DEPLOYMENT = chain_run_id(RESEARCH, HAI, "canary_deploy")


@contextlib.contextmanager
def replay_world(count: int = REPLAY_ROWS, deployed: bool = True, **options: Any) -> Iterator[World]:
    """A world at the live limits (60 a minute, burst 20) that started before the canary of ``RESEARCH`` was deployed at a 10 percent share."""
    with world(count=count, rate=60, burst=20, deployment=False, **options) as w:
        if deployed:
            deploy_replay_canary(w)
        yield w


def deploy_replay_canary(w: World, deployment_id: str = REPLAY_DEPLOYMENT, research_run: str = RESEARCH) -> None:
    deploy.run(
        registry=w.registry,
        manifests=w.store,
        hai_type=HAI,
        candidate_version=CANDIDATE,
        percent=10,
        mode="canary",
        canary_ttl_hours=TTL_HOURS,
        research_run=research_run,
        now=int(w.wall.now),
        deployment_id=deployment_id,
    )


def replay_offline(count: int = REPLAY_ROWS) -> dict[str, float]:
    """The offline prediction of the candidate for every hospital-window: the stub models differ by the version only."""
    with world(count=count, percent=50) as w:
        bodies = {key: ask(w, key).body for key in hospital_keys(count)}
    return {key: body["prediction"] - float(body["model_version"]) + float(CANDIDATE) for key, body in bodies.items()}


@dataclass
class ReplayCalls:
    """What one automatic replay did against the service: the answered statuses, the times of the requests, the timeouts and the waits.

    ``before`` answers a request in place of the service and ``alter`` changes the body of an answer."""

    w: World
    seconds: float = 0.05
    sent: list[tuple[str, float, int]] = field(default_factory=list)
    timeouts: list[float] = field(default_factory=list)
    before: Callable[[int], tuple[int, dict[str, str], Any] | None] = lambda number: None
    alter: Callable[[int, dict[str, Any]], Any] = lambda number, body: body
    health_body: Callable[[dict[str, Any]], Any] = lambda body: body

    def send(self, payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        self.timeouts.append(timeout)
        key, started = f"{payload['ccn']}:{payload['window_year']}", self.w.clock.now
        answer = self.before(len(self.sent))
        found = replay_send(self.w, payload, timeout) if answer is None else answer
        found = (found[0], found[1], self.alter(len(self.sent), found[2]))
        self.w.pause(self.seconds)
        self.sent.append((key, started, found[0]))
        return found

    def health(self, timeout: float) -> dict[str, Any]:
        self.timeouts.append(timeout)
        found: dict[str, Any] = self.health_body(self.w.api.health().body)
        return found


def automatic(calls: ReplayCalls, offline: Mapping[str, float], **changes: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "research_run": RESEARCH,
        "hai_type": HAI,
        "candidate_version": CANDIDATE,
        "stable_version": PRODUCTION,
        "deployment_id": REPLAY_DEPLOYMENT,
        "offline": offline,
        "clock": calls.w.clock,
        "sleep": calls.w.pause,
    }
    return replay.automatic(calls.send, calls.health, **{**values, **changes})


def case_automatic_replay(c: Checker) -> None:
    """The canary phase's own replay: it waits for this research run's deployment, sends a fixed choice of rows once each and never meets the live limits."""
    offline = replay_offline()
    order = sorted(offline, key=lambda key: hashlib.sha256(f"{RESEARCH}|{HAI}|{key}".encode()).hexdigest())
    with replay_world() as w:
        calls = ReplayCalls(w)
        report = automatic(calls, offline)
        c.check("a replay at the live limits ends with nothing stopped", report["stopped"] is None and report["statuses"] == {"200": 600})
        last = min(order[:600], key=lambda key: canary.bucket(REPLAY_DEPLOYMENT, HAI, key[:6], int(key[7:])))
        chosen = [key for key in order[:600] if key != last] + [last]
        c.check("it sends the first 600 rows of the fixed hash order, each once and the lowest bucket last", [key for key, _, _ in calls.sent] == chosen)
        c.check("the canary answers the last row", report["rows"][-1]["served_by"] == "canary")
        c.check("the report counts the offline rows and the chosen ones", (report["corpus"]["offline_rows"], report["corpus"]["selected"]) == (650, 600))
        starts = [at for _, at, _ in calls.sent]
        c.check("requests start 1.1 seconds apart", all(abs(later - earlier - 1.1) < 1e-6 for earlier, later in zip(starts, starts[1:], strict=False)))
        c.check("both sides answer enough rows at a 10 percent share", min(report["served_by"].values()) >= 30 and len(report["served_by"]) == 2)
        c.check(
            "each canary row has the candidate's offline prediction",
            all(abs(row["prediction"] - offline[f"{row['ccn']}:{row['window_year']}"]) < 1e-9 for row in report["rows"] if row["served_by"] == "canary"),
        )
        c.check("each row says whether it fell back", all(row["fallback"] is False for row in report["rows"]))
        c.check(
            "each row holds the type, hospital and year that its answer names",
            [(row["hai_type"], f"{row['ccn']}:{row['window_year']}") for row in report["rows"]] == [(HAI, key) for key in chosen],
        )
        c.check(
            "the report names its run, versions and deployment",
            [report[name] for name in ("schema", "research_run", "hai_type", "candidate_version", "stable_version", "deployment_id", "deployment_id_after")]
            == [2, RESEARCH, HAI, CANDIDATE, PRODUCTION, REPLAY_DEPLOYMENT, REPLAY_DEPLOYMENT],
        )
        c.check(
            f"the API takes the canary within its refresh time and the replay sends nothing before ({report['waited_seconds']} s)",
            30 <= report["waited_seconds"] <= 35 and starts[0] == 1000.0 + report["waited_seconds"],
        )
        c.check("each row leaves one prediction row and nothing else does", len(rows_of(w)) == 600)
        c.check("no request may take longer than 5 seconds", max(calls.timeouts) <= 5.0)
        c.check("the report holds no key", KEY_A not in json.dumps(report))
    few = dict(list(offline.items())[:40])
    with replay_world() as w:
        report = automatic(ReplayCalls(w), few)
        c.check("fewer than 600 offline rows are all sent", report["requests"] == 40 and report["corpus"]["selected"] == 40)
    with replay_world(deployed=False) as w:
        calls = ReplayCalls(w)
        report = automatic(calls, {})
        c.check(
            "no offline row means no request and no wait", not calls.sent and report["waited_seconds"] == 0 and report["requests"] == 0 and report["rows"] == []
        )
    c.check(
        "a row key of another form is refused",
        all(rejected(partial(automatic, ReplayCalls(w)), {bad: 1.0}) for bad in ("", "AAA001:2022\n", "AAA001", "A:2022")),
    )


def case_automatic_replay_waits(c: Checker) -> None:
    """The replay starts only when the API serves this run's canary beside the recorded Production version, and gives up after ten minutes."""
    offline = replay_offline(40)

    def never(name: str, prepare: Callable[[World], None], health_body: Callable[[dict[str, Any]], Any] = lambda body: body, **changes: Any) -> None:
        with replay_world(count=40, deployed=False) as w:
            prepare(w)
            calls, began = ReplayCalls(w, health_body=health_body), w.clock.now
            report = automatic(calls, offline, **changes)
            waited = w.clock.now - began
            c.check(f"{name}: the replay ends as not served and sends no row", report["stopped"] == "canary_not_served" and not calls.sent)
            c.check(f"{name}: it gives up at ten minutes (waited {waited:.1f} s)", 595 <= waited <= 605)
            c.check(f"{name}: the report holds the wait", abs(report["waited_seconds"] - waited) < 1e-6)

    def refuses(body: Any) -> Any:
        raise ConnectionRefusedError("synthetic")

    def unloadable(w: World) -> None:
        w.loader.unloadable.add(CANDIDATE)
        deploy_replay_canary(w)

    never("no canary is deployed", lambda w: None)
    never("the candidate never loads", unloadable)
    never("the API is not up", deploy_replay_canary, refuses)
    never("the health answer is no object", deploy_replay_canary, lambda body: ["HAI_1"])
    never("the health answer lacks the type", deploy_replay_canary, lambda body: {})
    never("another stable version serves", deploy_replay_canary, stable_version="2")
    never("another candidate serves", deploy_replay_canary, candidate_version="5")
    never("the deployment of another run serves", lambda w: deploy_replay_canary(w, RUN_2, "research_ccccccc1"))
    with replay_world(count=40) as w:
        calls = ReplayCalls(w)
        late: list[str] = []

        def slow_when_served(body: dict[str, Any]) -> dict[str, Any]:
            """The answer that shows the canary takes 700 s to arrive."""
            if body.get(HAI, {}).get("candidate") == CANDIDATE:
                late.append(body[HAI]["deployment_id"])
                w.pause(700.0)
            return body

        calls.health_body = slow_when_served
        report = automatic(calls, offline)
        c.check("the late health answer showed the canary", late == [REPLAY_DEPLOYMENT])
        c.check("a health answer that comes after the ten minutes is not taken", report["stopped"] == "canary_not_served" and not calls.sent)


def case_automatic_replay_stops(c: Checker) -> None:
    """Every fault during the replay ends it at once with its reason, with no second attempt."""
    offline = replay_offline(40)

    def without(name: str) -> Callable[[dict[str, Any]], Any]:
        return lambda body: {key: value for key, value in body.items() if key != name}

    def with_value(name: str, value: Any) -> Callable[[dict[str, Any]], Any]:
        return lambda body: {**body, name: value}

    def stopped_by_body(name: str, change: Callable[[dict[str, Any]], Any], error: str) -> None:
        """The sixth answer is the service's own with one change."""
        with replay_world(count=40) as w:
            calls = ReplayCalls(w, alter=lambda number, body: change(body) if number == 5 else body)
            report = automatic(calls, offline)
            c.check(f"{name}: the replay stops at the sixth request", report["stopped"] == "request_failed" and len(calls.sent) == 6 == report["requests"])
            last = report["unanswered"][-1]["attempts"] if report["unanswered"] else [{}]
            c.check(f"{name}: the row keeps one attempt and its cause", [(item.get("status"), item.get("error")) for item in last] == [(0, error)])

    def stopped(name: str, answer: Any, reason: str = "request_failed", status: str | None = None, error: str | None = None) -> None:
        def before(number: int) -> tuple[int, dict[str, str], Any] | None:
            if number != 5:
                return None
            if isinstance(answer, Exception):
                calls.sent.append(("raised", w.clock.now, 0))
                raise answer
            found: tuple[int, dict[str, str], Any] = answer
            return found

        with replay_world(count=40) as w:
            calls = ReplayCalls(w, before=before)
            report = automatic(calls, offline)
            c.check(f"{name}: the replay stops as {reason} at the sixth request", report["stopped"] == reason and len(calls.sent) == 6 == report["requests"])
            last = report["unanswered"][-1]["attempts"] if report["unanswered"] else []
            c.check(f"{name}: the row keeps one attempt", len(last) == 1 and str(last[0]["status"]) == (status or "0") and last[0].get("error") == error)

    for code in (401, 404, 429, 500, 503):
        stopped(f"an answer {code}", (code, {"Retry-After": "1"}, {"error": "x"}), status=str(code))
    stopped("a timeout", TimeoutError("secret text"), error="TimeoutError")
    stopped("a refused connection", ConnectionRefusedError("secret text"), error="ConnectionRefusedError")
    stopped("a cut answer", http.client.IncompleteRead(b"secret"), error="IncompleteRead")
    stopped("an answer that is not JSON", json.JSONDecodeError("secret", "text", 0), error="JSONDecodeError")
    for name, change in (
        ("a list", lambda body: []),
        ("no prediction", without("prediction")),
        ("a prediction that is text", with_value("prediction", "1.0")),
        ("a prediction that is true", with_value("prediction", True)),
        ("a prediction that is NaN", with_value("prediction", float("nan"))),
        ("a prediction that is infinite", with_value("prediction", float("-inf"))),
        ("a prediction of 400 digits", with_value("prediction", 10**400)),
        ("a prediction of 400 digits below zero", with_value("prediction", -(10**400))),
        ("a prediction whose sum no float holds", with_value("prediction", 1.5e308)),
        ("another side", with_value("served_by", "other")),
        ("no version", with_value("model_version", None)),
        ("no fallback flag", with_value("fallback", None)),
    ):
        stopped_by_body(f"a 200 answer with {name}", change, "AnswerInvalid")
    for name, change in (
        ("another type", with_value("hai_type", "HAI_2")),
        ("no type", without("hai_type")),
        ("another hospital", with_value("ccn", "999999")),
        ("no hospital", without("ccn")),
        ("another year", with_value("window_year", 1999)),
        ("a year that is no whole number", lambda body: {**body, "window_year": float(body["window_year"])}),
        ("no year", without("window_year")),
    ):
        stopped_by_body(f"a 200 answer with {name}", change, "AnswerDiffers")
    with replay_world(count=40) as w:
        calls = ReplayCalls(w, seconds=60.0)
        report = automatic(calls, offline)
        c.check("a replay that passes 1,500 seconds stops at its deadline", report["stopped"] == "deadline" and len(calls.sent) == 25)
        c.check("the last timeouts are cut to the time left", min(calls.timeouts) <= 5.0)
    for seconds, reason in ((37.4, None), (37.6, "deadline")):
        with replay_world(count=40) as w:
            calls = ReplayCalls(w, seconds=seconds)
            report = automatic(calls, offline)
            c.check(
                f"40 requests of {seconds} s, the last begun in time: {40 * seconds:.0f} s end as {reason}",
                report["stopped"] == reason and len(calls.sent) == 40 == report["requests"],
            )
    with replay_world(count=40) as w:
        calls = ReplayCalls(w, seconds=37.6, before=lambda number: (503, {}, {"error": "x"}) if number == 39 else None)
        c.check("a last answer that is late and refused ends as the deadline", automatic(calls, offline)["stopped"] == "deadline")
    with replay_world(count=40) as w:

        def redeploy(number: int) -> None:
            if number == 20:
                deploy_replay_canary(w, RUN_2)

        report = automatic(ReplayCalls(w, before=redeploy), offline)
        c.check(
            "a deployment that changes during the replay is found after it",
            report["stopped"] == "deployment_changed" and report["deployment_id"] == REPLAY_DEPLOYMENT and report["deployment_id_after"] == "other",
        )
    with replay_world(count=40) as w:
        calls = ReplayCalls(w)

        def silent(body_: dict[str, Any]) -> Any:
            if calls.sent:
                raise TimeoutError("synthetic")
            return body_

        calls.health_body = silent
        report = automatic(calls, offline)
        c.check(
            "a health route that does not answer after the replay leaves the deployment unproven",
            report["stopped"] == "deployment_changed" and report["deployment_id_after"] is None and report["requests"] == 40,
        )
    value: Any
    for value in (None, float("inf"), float("nan"), 7, [], {}, True, "", KEY_A, "x" * 65):
        with replay_world(count=40) as w:
            calls = ReplayCalls(w)

            def named(body_: dict[str, Any], calls: ReplayCalls = calls, value: Any = value) -> Any:
                return {**body_, HAI: {**body_[HAI], "deployment_id": value}} if calls.sent else body_

            calls.health_body = named
            report, kept = automatic(calls, offline), None if value is None else "other"
            c.check(
                f"a deployment id of the form {type(value).__name__} after the replay is kept as {kept}, and the report can be stored without it",
                report["stopped"] == "deployment_changed" and report["deployment_id_after"] == kept and KEY_A not in json.dumps(report, allow_nan=False),
            )
    with replay_world(count=40) as w:

        def expire(number: int) -> None:
            if number == 10:
                w.wall.now += TTL_HOURS * 3600

        report = automatic(ReplayCalls(w, before=expire), offline)
        late = report["rows"][10:]
        c.check(
            "a canary that expires during the replay leaves the rest to stable", report["stopped"] is None and {row["served_by"] for row in late} == {"stable"}
        )


class NestedApi(BaseHTTPRequestHandler):
    """A real HTTP answer of 200,000 nested lists, which the JSON reader gives up on."""

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        raw = b"[" * 200_000 + b"]" * 200_000
        self.send_response(200)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def case_automatic_replay_unreadable_answer(c: Checker) -> None:
    """An answer that the JSON reader cannot follow is a failed request over the real HTTP client, not an error that ends the phase."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), NestedApi)
    server.daemon_threads = True
    thread = in_thread(partial(server.serve_forever, poll_interval=0.02), "replay_http")
    try:
        send = replay.http_send(f"http://127.0.0.1:{server.server_address[1]}", KEY_A)
        with replay_world(count=40) as w:
            report = replay.automatic(
                lambda payload, timeout: send(payload, 5.0),
                ReplayCalls(w).health,
                research_run=RESEARCH,
                hai_type=HAI,
                candidate_version=CANDIDATE,
                stable_version=PRODUCTION,
                deployment_id=REPLAY_DEPLOYMENT,
                offline=replay_offline(40),
                clock=w.clock,
                sleep=w.pause,
            )
        with tempfile.TemporaryDirectory() as folder:
            corpus = Path(folder) / "corpus.csv"
            corpus.write_text("000001,2023\n")
            command = ["replay", "--url", f"http://127.0.0.1:{server.server_address[1]}", "--hai-type", HAI, "--corpus", str(corpus)]
            errors = io.StringIO()
            with (
                mock.patch.object(sys, "argv", [*command, "--output", str(Path(folder) / "report.json")]),
                mock.patch.dict(os.environ, {"MODEL_API_KEY": KEY_A}),
                contextlib.redirect_stderr(errors),
            ):
                code = replay.main()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    c.check("the diagnostic command stops with one line and exit code 1", code == 1 and "replay stopped: RecursionError" in errors.getvalue())
    c.check("the replay stops at the first request", report["stopped"] == "request_failed" and report["requests"] == 1)
    c.check("and keeps the type of the error", report["unanswered"][0]["attempts"][0]["error"] == "RecursionError")


class DrippingApi(BaseHTTPRequestHandler):
    """A real HTTP answer sent one byte at a time, so each read progresses and the whole answer takes far longer than any one read."""

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        raw = json.dumps({"served_by": "stable", "prediction": 1.0, "model_version": "3", "padding": "x" * 400}).encode()
        data = f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\nConnection: close\r\n\r\n".encode() + raw
        with contextlib.suppress(OSError):
            for index in range(len(data)):
                self.wfile.write(data[index : index + 1])
                self.wfile.flush()
                time.sleep(0.002)
        self.close_connection = True


def case_replay_http_drip(c: Checker) -> None:
    """One deadline covers the whole HTTP exchange: an answer that keeps progressing but takes too long ends the replay at the deadline."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), DrippingApi)
    server.daemon_threads = True
    thread = in_thread(partial(server.serve_forever, poll_interval=0.02), "replay_http")
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        started = time.monotonic()
        outcome = "completed"
        try:
            replay.run(replay.http_send(url, KEY_A), [("AAA001", 2022)], HAI, clock=time.monotonic, sleep=time.sleep, deadline_seconds=0.1)
        except (TimeoutError, replay.ReplayDeadline) as error:
            outcome = type(error).__name__
        elapsed = time.monotonic() - started
        c.check(f"a dripped answer ends the replay with a deadline error, not a result (got {outcome})", outcome in ("TimeoutError", "ReplayDeadline"))
        c.check(f"and it ends close to the deadline (took {elapsed:.2f} s)", elapsed < 0.6)
        started = time.monotonic()
        report = replay.run(replay.http_send(url, KEY_A), [("AAA001", 2022)], HAI, clock=time.monotonic, sleep=time.sleep, deadline_seconds=30.0)
        c.check("the same answer succeeds inside a generous deadline", report["statuses"] == {"200": 1} and time.monotonic() - started < 10.0)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    clock = Clock()

    def slow(payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        clock.now += 2.0
        return 200, {}, {"served_by": "stable", "prediction": 1.0, "model_version": "3"}

    late = False
    try:
        replay.run(slow, [("AAA001", 2022)], HAI, clock=clock, sleep=lambda seconds: None, deadline_seconds=1.0)
    except replay.ReplayDeadline:
        late = True
    c.check("a result that arrives after the deadline is not accepted", late)


def deadline_failed(w: World, tick: Callable[[float], None]) -> bool:
    try:
        replay.run(partial(replay_send, w), replay_corpus(40), HAI, clock=w.clock, sleep=tick, deadline_seconds=3.0)
    except replay.ReplayDeadline:
        return True
    return False


def corpus_refused(text: str) -> bool:
    try:
        replay.parse_corpus(text)
    except ValueError:
        return True
    return False


SAMPLE = re.compile(r"^([a-z_]+)(?:\{([^}]*)\})? (\S+)$")


def scrape(text: str) -> tuple[dict[str, str], list[tuple[str, dict[str, str], float]]]:
    """Parse the exposition text into the TYPE of each family and its samples, refusing a line that is neither a comment nor a sample."""
    types: dict[str, str] = {}
    samples: list[tuple[str, dict[str, str], float]] = []
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            _, _, name, kind = line.split(" ", 3)
            types[name] = kind
        elif line and not line.startswith("#"):
            match = SAMPLE.fullmatch(line)
            if match is None:
                raise ValueError(f"unreadable line {line!r}")
            labels = dict(re.findall(r'([a-z_]+)="((?:[^"\\]|\\.)*)"', match.group(2) or ""))
            samples.append((match.group(1), labels, float(match.group(3))))
    return types, samples


def series(samples: list[tuple[str, dict[str, str], float]], name: str, **labels: str) -> list[float]:
    return [value for sample, found, value in samples if sample == name and all(found.get(key) == wanted for key, wanted in labels.items())]


def case_liveness_without_a_deployment(c: Checker) -> None:
    """A service with no deployment is alive and not ready: /v1/live answers 200 for the container health check, /v1/health stays 503 and both are counted."""
    with world(deployment=False) as w:
        w.api.refresh()
        live = w.api.live()
        c.check("a service with no deployment answers live with 200", live.status == 200 and live.body == {"status": "alive"})
        ready = w.api.health()
        c.check("the same service answers health with 503 and no deployment", ready.status == 503 and ready.body[HAI]["deployment_id"] is None)
        c.check("a prediction is refused until a deployment exists", ask(w).status == 503)
        c.check("live stays 200 after the refused prediction", w.api.live().status == 200)
        _, samples = scrape(w.api.metrics.render())
        c.check(
            "the live answers are counted under their own route", series(samples, "hai_api_requests_total", route="/v1/live", method="GET", status="200") == [2]
        )
        c.check(
            "the health answer keeps its own route and status", series(samples, "hai_api_requests_total", route="/v1/health", method="GET", status="503") == [1]
        )
    with world() as w:
        w.api.refresh()
        c.check("a service with a stable model answers both 200", w.api.live().status == 200 and w.api.health().status == 200)


SIX_TYPES = ("HAI_1", "HAI_2", "HAI_3", "HAI_4", "HAI_5", "HAI_6")
GATE_SECONDS = 20.0
START_DEADLINE = 30.0
# The time a new process of a stop case has to import, start and load its model, and the time after the signal until it is killed.
PROCESS_START_SECONDS = 90.0
PROCESS_STOP_SECONDS = 60.0
# The time that main() has to end once its server ended: less than the five seconds that one join of a thread that does not end takes.
MAIN_END_SECONDS = 4.0
# The time of the last flush in the cases of a blocked log: more than the join of a blocked thread that the first form of that flush had.
BLOCKED_FLUSH_SECONDS = 8.0
# A process whose write hangs ends within this: far more than its own waits need, and less than the full time of the last flush.
HUNG_WRITE_SECONDS = 15.0


class BlockingLoader(Loader):
    """A stand-in loader whose loads wait for a gate, so a case can hold the initial load open. A gate that stays shut fails the load after a deadline."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = threading.Event()
        self.started = threading.Event()
        self.expired = False
        self.hold: set[str] | None = None  # the HAI types whose loads wait for the gate; None holds every type

    def load(self, hai_type: str, version: str) -> service.LoadedModel:
        if self.hold is not None and hai_type not in self.hold:
            return super().load(hai_type, version)
        self.started.set()
        if self.expired or not self.gate.wait(GATE_SECONDS):
            self.expired = True
            raise TimeoutError("synthetic load gate stayed shut")
        return super().load(hai_type, version)


@contextlib.contextmanager
def startup_world(
    types: Sequence[str],
    loader: Loader,
    *,
    canary: bool = True,
    deployed: bool = True,
    read_marker: Callable[[], Mapping[str, str]] | None = None,
    read_features: Callable[[list[str], str], Mapping[str, Sequence[Any]]] | None = None,
    **options: Any,
) -> Iterator[SimpleNamespace]:
    """A service built over deployments of every type in ``types`` (with a canary each when asked) and a loader of the case. It reads no feature unless the
    case gives the readers of a feature store. A crash of a stand-in inside the service fails the case when the world ends."""

    def no_marker() -> Mapping[str, str]:
        raise AssertionError("a startup case reads no marker")

    def no_features(references: list[str], key: str) -> Mapping[str, Sequence[Any]]:
        raise AssertionError("a startup case reads no feature")

    with tempfile.TemporaryDirectory(prefix="serving_start_") as folder:
        store = manifests.FileManifestStore(Path(folder))
        clock, sink = Clock(), Sink()
        crashes = loader.crashes if isinstance(loader, Loader) else Crashes()
        for hai_type in types if deployed else ():
            deploy.run(
                registry=Registry(hai_type=hai_type),
                manifests=store,
                hai_type=hai_type,
                candidate_version=CANDIDATE if canary else None,
                percent=20 if canary else 0,
                mode="canary" if canary else "stable",
                canary_ttl_hours=TTL_HOURS if canary else None,
                research_run=RESEARCH if canary else None,
                now=NOW if canary else None,
                deployment_id=RUN_1,
            )
        wall = Clock()
        wall.now = float(NOW)
        api = service.ModelService(
            keys=keys.KeyRing.from_hashes({"ops": keys.hash_key(KEY_A)}),
            limiter=limiter.RateLimiter(rate_per_minute=600, burst=1000, clock=clock),
            read_marker=crashes.guard(read_marker or no_marker),
            read_features=crashes.guard(read_features or no_features),
            manifests=crashes.stand_in(store, "read_active"),
            loader=crashes.stand_in(loader, "load", "release") if isinstance(loader, Loader) else loader,
            buffer=predictions.PredictionBuffer(
                crashes.stand_in(sink, "append"), columns=CONTRACT["columns"], capacity=1000, batch=50, deadline_seconds=5.0, clock=clock
            ),
            clock=clock,
            wall=crashes.guard(wall),
            new_id=iter(f"req{number:04d}" for number in range(10_000)).__next__,
            hai_types=tuple(types),
            failure_limit=3,
            **options,
        )
        yield SimpleNamespace(api=api, loader=loader, clock=clock, store=store, sink=sink, crashes=crashes)
        crashes.check()


def predict_to(api: service.ModelService, hai_type: str = HAI) -> service.Reply:
    return api.predict(KEY_A, None, {"hai_type": hai_type, "ccn": "AAA001", "window_year": 2022})


def publish(s: SimpleNamespace, hai_type: str, *, canary: bool = False, stable: str = PRODUCTION, deployment_id: str = RUN_1) -> None:
    """Write the active deployment of one HAI type into the manifests of the startup world."""
    deploy.run(
        registry=Registry(production=stable, hai_type=hai_type),
        manifests=s.store,
        hai_type=hai_type,
        candidate_version=CANDIDATE if canary else None,
        percent=20 if canary else 0,
        mode="canary" if canary else "stable",
        canary_ttl_hours=TTL_HOURS if canary else None,
        research_run=RESEARCH if canary else None,
        now=NOW if canary else None,
        deployment_id=deployment_id,
    )


def in_thread(call: Callable[[], object], name: str) -> threading.Thread:
    worker = threading.Thread(target=call, name=name, daemon=True)
    worker.start()
    return worker


def wait_until(check: Callable[[], bool], seconds: float = START_DEADLINE) -> bool:
    """Poll ``check`` until it holds or the deadline passes."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return True
        time.sleep(0.02)
    return check()


def case_startup_binds_before_the_load(c: Checker) -> None:
    """The service starts with no model loaded: /v1/live answers 200 at once, /v1/health answers 503 until the first full load ends, and a prediction is
    refused without waiting for the load. The first load covers the stable and the canary model of every served type (12 loads for six types)."""
    loader = BlockingLoader()
    with startup_world(SIX_TYPES, loader, defer_first_load=True) as s:
        c.check("the constructor loads no model", loader.attempts == [])
        c.check("the service is alive before any load", s.api.live().status == 200 and s.api.live().body == {"status": "alive"})
        c.check("the service is not ready before any load", s.api.health().status == 503 and s.api.health().body["HAI_1"]["stable"] == "loading")
        worker = in_thread(s.api.refresh, "startup_case_load")
        c.check("the first load starts", loader.started.wait(START_DEADLINE))
        c.check("live answers 200 while the load runs", s.api.live().status == 200)
        during = s.api.health()
        c.check(
            "health answers 503 while the load runs and names every type as loading",
            during.status == 503 and all(during.body[t]["stable"] == "loading" for t in SIX_TYPES),
        )
        began = time.monotonic()
        refused = predict_to(s.api)
        c.check(
            "a prediction during the load is refused at once with 503 starting",
            refused.status == 503 and refused.body.get("error") == "starting" and time.monotonic() - began < 5,
        )
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the first load ends", not worker.is_alive())
        c.check(
            "the first load held the stable and the canary model of six types",
            len(loader.loaded) == 12 and sorted(loader.loaded) == sorted([PRODUCTION, CANDIDATE] * 6),
        )
        after = s.api.health()
        c.check(
            "health answers 200 after the load, with both models of each type",
            after.status == 200 and all(after.body[t]["candidate"] == CANDIDATE for t in SIX_TYPES),
        )
        c.check("live still answers 200", s.api.live().status == 200)
    with startup_world((HAI,), BlockingLoader(), deployed=False, defer_first_load=True) as s:
        s.api.refresh()
        c.check("with no deployment the service stays alive and not ready, as before", s.api.live().status == 200 and s.api.health().status == 503)


def case_failed_load_log(c: Checker) -> None:
    """The log line of a failed load carries the text of a refusal that the loader wrote itself, and only the class of any other error."""
    for error, shown in ((service.LoadRefused("the answer holds another name"), True), (RuntimeError("synthetic outside text"), False)):
        with world(deployment=False) as w, captured_logs() as logs, mock.patch.object(w.loader, "load", side_effect=planned(error)):
            canary_deploy(w, 10)
            refreshed(w)
        lines = [line for line in logs.getvalue().splitlines() if "did not load" in line]
        c.check(f"{type(error).__name__}: each failed load names the class ({lines})", bool(lines) and all(type(error).__name__ in line for line in lines))
        c.check(f"{type(error).__name__}: its text is {'shown' if shown else 'kept out of the log'}", all((str(error) in line) is shown for line in lines))


def case_startup_failed_load(c: Checker) -> None:
    """A first load that fails leaves the service unready with the reason, and /v1/live fails so ECS replaces the task. A retry that succeeds makes it live and
    ready again. A load that outlives its deadline fails /v1/live too. A service that never loaded nothing because no deployment exists stays live."""
    loader = Loader()
    loader.unloadable.add(PRODUCTION)
    with startup_world((HAI,), loader, canary=False, defer_first_load=True) as s:
        s.api.refresh()
        health = s.api.health()
        c.check("a failed first load is unready", health.status == 503)
        c.check("the failed stable model is reported with its reason", health.body[HAI]["stable"] == "failed" and health.body[HAI]["reason"] == "RuntimeError")
        live = s.api.live()
        c.check("a failed first load fails the liveness route", live.status == 503 and live.body == {"status": "load_failed"})
        c.check("a prediction after the failed load answers 503", predict_to(s.api).status == 503)
        loader.unloadable.clear()
        s.api.refresh()
        c.check("the retry loads the model and the service is ready", s.api.health().status == 200 and s.api.health().body[HAI]["stable"] == PRODUCTION)
        c.check("the service is live again", s.api.live().status == 200)
        loader.unloadable.add(PRODUCTION)
        s.api.refresh()
        c.check("a later failure never fails the liveness route of a service that was ready", s.api.live().status == 200)
    loader = BlockingLoader()
    with startup_world((HAI,), loader, canary=False, defer_first_load=True, first_load_seconds=600.0) as s:
        worker = in_thread(s.api.refresh, "startup_case_deadline")
        c.check("the load starts", loader.started.wait(START_DEADLINE))
        s.clock.now += 599.0
        c.check("a load inside its deadline is live", s.api.live().status == 200)
        s.clock.now += 2.0
        c.check("a load past its deadline fails the liveness route", s.api.live().status == 503 and s.api.live().body == {"status": "load_timeout"})
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the late load makes the service live and ready", not worker.is_alive() and s.api.live().status == 200 and s.api.health().status == 200)
        loader.gate.clear()
        loader.started.clear()
        publish(s, HAI, stable="5", deployment_id=RUN_2)
        worker = in_thread(s.api.refresh, "later_pass_deadline")
        c.check("the load of a later version starts", loader.started.wait(START_DEADLINE))
        s.clock.now += 599.0
        c.check("a later pass inside the deadline is live", s.api.live().status == 200)
        s.clock.now += 2.0
        c.check("a later pass past its deadline fails the liveness route too", s.api.live().body == {"status": "load_timeout"})
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the service is live again when that pass ends", not worker.is_alive() and s.api.live().status == 200)


def case_startup_ceiling_and_fetch_deadlines_compose(c: Checker) -> None:
    """The service's 1800 second first-load ceiling and the loader's own fetch deadlines (420 seconds of network for one load) are two limits that end
    different things: the ceiling fails the liveness route of a service that was never ready (``load_timeout``, so the container is replaced), and each wait of
    a load ends at its deadline whatever the ceiling says, so a pass never hangs. Two types whose version lookups never answer: the first lookup is cut off at
    30 seconds and its worker stays inside MLflow, the second is refused by name as busy without a worker of its own, the pass returns on its own, the service
    is not ready, liveness reads ``load_timeout`` while the pass is past the ceiling and ``load_failed`` after it, one worker at most is alive, and once the
    stalled call returns the next pass loads both types and the service is ready."""
    with loader_cases.world() as w, loader_cases.test_clock(w), contextlib.ExitStack() as stack:
        loader = loader_cases.mlflow_loader.MlflowLoader(root=w.root)
        s = stack.enter_context(startup_world(("HAI_1", "HAI_2"), cast(Any, loader), canary=False, defer_first_load=True, first_load_seconds=1800.0))
        gate = threading.Event()
        w.registry.lookup_gate = gate
        first_pass = in_thread(s.api.refresh, "compose_first_pass")
        c.check("the first lookup starts and stalls", wait_until(lambda: w.registry.lookups >= 1))
        s.clock.now += 1801.0
        c.check(
            "a pass past the ceiling fails the liveness route as load_timeout", s.api.live().status == 503 and s.api.live().body == {"status": "load_timeout"}
        )
        first_pass.join(START_DEADLINE)
        c.check("the pass returns by itself: every wait ended at its own deadline", not first_pass.is_alive())
        c.check("the service is not ready and no type loaded", not s.api.ready() and s.api.health().status == 503)
        reasons = [found.get("reason") for found in s.api.health().body.values()]
        c.check(f"both lookups were refused by the loader ({reasons})", reasons == ["ArtifactRefused"] * 2)
        c.check("after the pass the liveness route says load_failed, not a hang", s.api.live().status == 503 and s.api.live().body == {"status": "load_failed"})
        c.check(
            f"one worker at most is alive and only one lookup was made ({len(loader_cases.fetch_workers())}, {w.registry.lookups})",
            len(loader_cases.fetch_workers()) <= 1 and w.registry.lookups == 1,
        )
        gate.set()
        for worker in loader_cases.fetch_workers():
            worker.join(START_DEADLINE)
        c.check("the stalled call returned: no worker remains and the slot is free", loader_cases.fetch_workers() == [] and loader_cases.slot_free())
        w.registry.lookup_gate = None
        s.api.refresh()
        c.check(
            "the next pass loads both types and the service is ready and live", s.api.ready() and s.api.health().status == 200 and s.api.live().status == 200
        )


def case_startup_lifecycle(c: Checker) -> None:
    """The starting state lasts until the first full load succeeded, not until the first manifest pass ended. A deployment that appears after an empty pass is
    loaded under the same deadline, and a prediction during any load before the first readiness is refused at once, for the type that is loaded as well."""
    loader = BlockingLoader()
    with startup_world((HAI,), loader, deployed=False, defer_first_load=True, first_load_seconds=600.0) as s:
        s.api.refresh()
        c.check("an empty first pass leaves the service live and not ready", s.api.live().status == 200 and s.api.health().status == 503)
        publish(s, HAI)
        worker = in_thread(s.api.refresh, "lifecycle_late_deployment")
        c.check("the load of the deployment that came after the empty pass starts", loader.started.wait(START_DEADLINE))
        s.clock.now += 599.0
        c.check("a load inside its deadline is live", s.api.live().status == 200)
        s.clock.now += 2.0
        c.check("the load of that deployment is bound by the deadline too", s.api.live().status == 503 and s.api.live().body == {"status": "load_timeout"})
        began = time.monotonic()
        refused = predict_to(s.api)
        c.check(
            "a prediction past the refresh interval is refused with starting at once, with no refresh of its own",
            refused.status == 503 and refused.body.get("error") == "starting" and time.monotonic() - began < 5,
        )
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the late load ends and the service is live and ready", not worker.is_alive() and s.api.live().status == 200 and s.api.health().status == 200)
    loader = BlockingLoader()
    with startup_world(("HAI_1", "HAI_2"), loader, deployed=False, defer_first_load=True) as s:
        s.api.refresh()
        publish(s, "HAI_1")
        publish(s, "HAI_2")
        loader.hold = {"HAI_2"}
        worker = in_thread(s.api.refresh, "lifecycle_partial")
        c.check("the load of the second type starts", loader.started.wait(START_DEADLINE))
        c.check(
            "a type that is loaded beside one that still loads is not ready",
            s.api.health().status == 503 and s.api.health().body["HAI_1"]["stable"] == PRODUCTION,
        )
        s.clock.now += 31.0
        began = time.monotonic()
        refused = predict_to(s.api, "HAI_1")
        c.check(
            "a prediction for the loaded type waits for no lock during the load of the other",
            refused.status == 503 and refused.body.get("error") == "starting" and time.monotonic() - began < 5,
        )
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the service is ready when the second type is loaded", s.api.health().status == 200)


def case_startup_manifest_errors(c: Checker) -> None:
    """A manifest that cannot be read is not a model that failed to load. The service stays live and not ready, names the error type and retries, and fails
    liveness only when the error lasts past its bound (a missing credential never recovers). A read that recovers makes the service ready."""
    with startup_world(SIX_TYPES, Loader(), canary=False, defer_first_load=True) as s:
        reads = {"failures": 1}
        real = s.store.read_active

        def flaky(hai_type: str) -> Any:
            if reads["failures"] > 0:
                raise planned(TimeoutError("synthetic read timeout"))
            return real(hai_type)

        with mock.patch.object(s.store, "read_active", flaky):
            s.api.refresh()
            health = s.api.health()
            c.check("a manifest read that failed once leaves the service live", s.api.live().status == 200)
            c.check(
                "it is not ready and names the type of the error for every type",
                health.status == 503 and all(health.body[t]["stable"] == "retrying" and health.body[t]["reason"] == "TimeoutError" for t in SIX_TYPES),
            )
            reads["failures"] = 0
            s.clock.now += 30.0
            s.api.refresh()
            c.check(
                "the next read recovers and the service is ready and live",
                s.api.health().status == 200 and s.api.live().status == 200 and s.loader.attempts != [],
            )
    with startup_world(SIX_TYPES, Loader(), canary=False, defer_first_load=True) as s:
        reads = {"failing": True}
        real = s.store.read_active

        def broken(hai_type: str) -> Any:
            if reads["failing"]:
                raise planned(PermissionError("synthetic missing credential"))
            return real(hai_type)

        with mock.patch.object(s.store, "read_active", broken):
            s.api.refresh()
            s.clock.now += 299.0
            s.api.refresh()
            c.check("an error inside its bound keeps the service live", s.api.live().status == 200 and s.api.health().status == 503)
            s.clock.now += 2.0
            s.api.refresh()
            c.check("an error past its bound fails the liveness route", s.api.live().status == 503 and s.api.live().body == {"status": "dependency_failed"})
            reads["failing"] = False
            s.clock.now += 30.0
            s.api.refresh()
            c.check("a read that recovers late still makes the service live and ready", s.api.live().status == 200 and s.api.health().status == 200)


def case_startup_admitted_prediction_never_waits(c: Checker) -> None:
    """Before the first readiness a prediction is refused with starting at once, also between two passes of the background load. So a request that came while
    no refresh ran never holds a feature read that then waits for the refresh lock, and a refresh that starts while a request is under way blocks no request."""
    loader = TypeLoader(failing=("HAI_2",), held="HAI_2")
    entered, resume, replies = threading.Event(), threading.Event(), []
    with world() as w, startup_world(("HAI_1", "HAI_2"), loader, canary=False, deployed=False, defer_first_load=True) as s:
        feature_marker = online_cases.markers(w.server)

        def read_marker() -> Mapping[str, str]:
            entered.set()
            if not resume.wait(START_DEADLINE):
                raise TimeoutError("synthetic feature read stayed shut")
            return feature_marker()

        s.api._read_marker, s.api._read_features = read_marker, online_cases.reader(w.server)
        publish(s, "HAI_1")
        publish(s, "HAI_2")
        s.api.refresh()
        c.check("a pass between two passes leaves one type loaded and the service not ready", s.api.health().status == 503 and not s.api.ready())
        request = in_thread(lambda: replies.append(predict_to(s.api, "HAI_1")), "admitted_prediction")
        wait_until(lambda: entered.is_set() or bool(replies))
        loader.failing.clear()
        refresh = in_thread(s.api.refresh, "admitted_partial_refresh")
        c.check("the refresh of the second type starts its slow load", loader.started.wait(START_DEADLINE))
        resume.set()
        request.join(5)
        c.check("the request that came between the passes ends while the refresh still runs", not request.is_alive() and refresh.is_alive())
        c.check("it is refused with starting, with no feature read and no wait for the refresh", len(replies) == 1 and replies[0].status == 503)
        c.check("the refusal names the starting state", bool(replies) and replies[0].body.get("error") == "starting")
        c.check("the service was never ready during the wait", not s.api._ever_ready and s.api.live().status == 200)
        loader.gate.set()
        resume.set()
        refresh.join(START_DEADLINE)
        request.join(START_DEADLINE)
        c.check("the refresh ends and the service is ready", not refresh.is_alive() and s.api.health().status == 200)
        c.check("a prediction is answered once the service was ready", predict_to(s.api, "HAI_1").status == 200)


def case_startup_record_deadline_during_load(c: Checker) -> None:
    """A deployment record that cannot be read fails liveness after its bound while another type's first model load is still running, as it does between
    passes. A service that was ready once stays live in the same state."""
    loader = BlockingLoader()
    loader.hold = {"HAI_2"}
    with startup_world(("HAI_1", "HAI_2"), loader, canary=False, defer_first_load=True) as s:
        real = s.store.read_active
        failing = {"HAI_1": True}

        def read(hai_type: str) -> Any:
            if failing.get(hai_type):
                raise planned(TimeoutError("synthetic record read timeout"))
            return real(hai_type)

        with mock.patch.object(s.store, "read_active", read):
            worker = in_thread(s.api.refresh, "record_deadline_pass")
            c.check("the load of the second type starts after the first record failed", loader.started.wait(START_DEADLINE))
            s.clock.now += 299.0
            c.check("299 seconds into the error the service is live", s.api.live().status == 200)
            health = s.api.health().body["HAI_1"]
            c.check("the failed record is reported as retrying with its error type", health["stable"] == "retrying" and health["reason"] == "TimeoutError")
            s.clock.now += 2.0
            expired = s.api.live()
            c.check(
                "301 seconds into the error, while the other load runs, liveness fails",
                expired.status == 503 and expired.body == {"status": "dependency_failed"},
            )
            c.check("the other type is still loading", worker.is_alive() and s.api.health().body["HAI_2"]["stable"] == "loading")
            loader.gate.set()
            worker.join(START_DEADLINE)
            c.check("the pass ends and liveness still fails", not worker.is_alive() and s.api.live().body == {"status": "dependency_failed"})
            failing["HAI_1"] = False
            s.clock.now += 30.0
            s.api.refresh()
            c.check("a record that is readable again makes the service live and ready", s.api.live().status == 200 and s.api.health().status == 200)
    loader = BlockingLoader()
    loader.hold = {"HAI_2"}
    with startup_world(("HAI_1", "HAI_2"), loader, canary=False, deployed=False, defer_first_load=True) as s:
        publish(s, "HAI_1")
        publish(s, "HAI_2")
        loader.gate.set()
        s.api.refresh()
        c.check("a service whose stable models loaded is ready", s.api.health().status == 200)
        loader.gate.clear()
        loader.expired = False
        publish(s, "HAI_2", stable="5", deployment_id=RUN_2)
        real = s.store.read_active

        def read_again(hai_type: str) -> Any:
            if hai_type == "HAI_1":
                raise planned(TimeoutError("synthetic record read timeout"))
            return real(hai_type)

        with mock.patch.object(s.store, "read_active", read_again):
            s.clock.now += 31.0
            worker = in_thread(s.api.refresh, "record_deadline_ready_pass")
            c.check("a later load of a new version starts", loader.started.wait(START_DEADLINE))
            s.clock.now += 301.0
            c.check("a service that was ready stays live past the bound while it loads", s.api.live().status == 200)
            loader.gate.set()
            worker.join(START_DEADLINE)
            c.check("and after the pass", not worker.is_alive() and s.api.live().status == 200)


def case_startup_build_and_readiness(c: Checker) -> None:
    """The real build() of main gives a service that loads nothing in its constructor, and a service that was ready stays live when a later version fails."""
    from scripts.serving import main as model_main

    loader = Loader()
    environment = {
        "MODEL_API_KEY_HASHES": json.dumps({"ops": keys.hash_key(KEY_A)}),
        "MODEL_API_HAI_TYPES": HAI,
        "MODEL_API_MANIFEST_URI": "file:///unused",
        "MODEL_API_BIND": "127.0.0.1",
    }
    with tempfile.TemporaryDirectory(prefix="serving_build_") as folder:
        store = manifests.FileManifestStore(Path(folder))
        publish(SimpleNamespace(store=store), HAI)
        sink = SimpleNamespace(append=lambda rows, timeout: None, close=lambda seconds: True)
        with (
            mock.patch.object(model_main, "feature_store", lambda: object()),
            mock.patch.object(model_main, "IcebergSink", lambda environ: sink),
            mock.patch.object(model_main, "manifest_store", lambda uri: store),
            mock.patch.object(model_main, "MlflowLoader", lambda: loader),
            mock.patch.object(model_main.contract, "marker_reader", lambda environ: lambda: {}),
            mock.patch.object(model_main.contract, "feast_reader", lambda feature_store, environ: lambda references, key: {}),
            mock.patch.object(model_main.contract, "store_readers", lambda factory, environ: lambda feature_set: ((lambda: {}), (lambda references, key: {}))),
        ):
            api, _ = model_main.build(environment, model_main.settings_from(environment))
        c.check("the service of build() loads no model in its constructor", loader.attempts == [] and api.live().status == 200 and api.health().status == 503)
    with startup_world((HAI,), Loader(), canary=False, defer_first_load=True) as s:
        publish(s, HAI)
        s.api.refresh()
        c.check("the service is ready after its first load", s.api.health().status == 200)
        s.loader.unloadable.add("5")
        publish(s, HAI, stable="5", deployment_id=RUN_2)
        s.clock.now += 31.0
        s.api.refresh()
        c.check("a later stable version that fails to load makes it not ready", s.api.health().status == 503 and s.api.health().body[HAI]["stable"] == "failed")
        c.check("and never fails the liveness route of a service that was ready", s.api.live().status == 200)


class TypeLoader(BlockingLoader):
    """A stand-in loader that fails every load of the types in ``failing`` and holds the load of ``held`` until the gate opens."""

    def __init__(self, failing: Sequence[str] = (), held: str | None = None) -> None:
        super().__init__()
        self.failing, self.held = set(failing), held
        self.held_at = threading.Event()

    def load(self, hai_type: str, version: str) -> service.LoadedModel:
        if hai_type in self.failing:
            self.attempts.append(version)
            raise planned(RuntimeError(f"synthetic load failure for {hai_type}"))
        if hai_type != self.held:
            return Loader.load(self, hai_type, version)
        self.held_at.set()
        return super().load(hai_type, version)


def case_startup_readiness_by_type(c: Checker) -> None:
    """Six deployed types: the service is not ready until the load of every type has ended, one type that fails is named in /v1/health and leaves the others
    loaded, and a failed load of one type after the first readiness never takes /v1/live down."""
    loader = TypeLoader(held="HAI_6")
    with startup_world(SIX_TYPES, loader, canary=False, defer_first_load=True) as s:
        worker = in_thread(s.api.refresh, "startup_case_type_load")
        c.check("the load of the sixth type starts", loader.held_at.wait(START_DEADLINE))
        c.check("five types are loaded while the sixth waits", wait_until(lambda: len(loader.loaded) == 5))
        during = s.api.health()
        c.check("the service is not ready until every type is loaded", not s.api.ready() and during.status == 503)
        c.check("health lists the five loaded types by version", all(during.body[t]["stable"] == PRODUCTION for t in SIX_TYPES[:5]))
        c.check("health lists the sixth type as loading", during.body["HAI_6"]["stable"] == "loading")
        c.check("live answers 200 while the sixth type loads", s.api.live().status == 200)
        loader.gate.set()
        worker.join(START_DEADLINE)
        c.check("the service is ready when the sixth type is loaded", not worker.is_alive() and s.api.ready() and s.api.health().status == 200)
        loader.failing.add("HAI_4")
        publish(s, "HAI_4", stable="5", deployment_id=RUN_2)
        s.clock.now += 31.0
        s.api.refresh()
        after = s.api.health()
        c.check("a type that fails after the first readiness makes the service not ready", after.status == 503 and not s.api.ready())
        c.check(
            "health names the failed type and its error type, and the five others stay loaded",
            after.body["HAI_4"]["stable"] == "failed"
            and after.body["HAI_4"]["reason"] == "RuntimeError"
            and all(after.body[t]["stable"] == PRODUCTION for t in SIX_TYPES if t != "HAI_4"),
        )
        c.check("a failed load of one type never takes the liveness route down", s.api.live().status == 200)
    failing = TypeLoader(failing=("HAI_4",))
    with startup_world(SIX_TYPES, failing, canary=False, defer_first_load=True) as s:
        s.api.refresh()
        first = s.api.health()
        c.check("one type of six that fails its first load leaves the service not ready", first.status == 503 and not s.api.ready())
        c.check(
            "health names that type and no other",
            first.body["HAI_4"]["stable"] == "failed" and [t for t in SIX_TYPES if first.body[t]["stable"] == "failed"] == ["HAI_4"],
        )
        c.check("the first pass that ended with that failure fails the liveness route, so the container is replaced", s.api.live().status == 503)
        failing.failing.clear()
        s.clock.now += 31.0
        s.api.refresh()
        c.check("the retry loads the type and the service is ready and live", s.api.ready() and s.api.health().status == 200 and s.api.live().status == 200)


def case_startup_unread_record(c: Checker) -> None:
    """Before the first readiness every listed record must be read in the same pass: a type that an earlier pass loaded counts as not loaded while its record
    cannot be read, because that record may name another model by now. After the first readiness the last good deployment keeps the service ready."""
    with startup_world(("HAI_1", "HAI_2"), Loader(), canary=False, defer_first_load=True) as s, captured_logs() as stream:
        real, unreadable = s.store.read_active, {"HAI_2"}

        def read(hai_type: str) -> Any:
            if hai_type in unreadable:
                raise planned(TimeoutError("synthetic read timeout"))
            return real(hai_type)

        with mock.patch.object(s.store, "read_active", read):
            s.api.refresh()
            c.check("a pass that loads the first type and cannot read the second is not ready", not s.api.ready() and s.api.health().status == 503)
            unreadable.symmetric_difference_update(("HAI_1", "HAI_2"))
            s.api.refresh()
            health = s.api.health()
            c.check("a pass that loads the second type and cannot read the first is not ready", not s.api.ready() and health.status == 503)
            c.check("both models are loaded by then", len(s.loader.loaded) == 2 and health.body["HAI_2"]["stable"] == PRODUCTION)
            c.check(
                "health names the record that was not read, with its error type",
                health.body["HAI_1"] == {"deployment_id": None, "stable": "retrying", "candidate": None, "reason": "TimeoutError"},
            )
            c.check("a prediction is refused with starting", predict_to(s.api, "HAI_2").body.get("error") == "starting")
            c.check("the service is live and logs no ready line", s.api.live().status == 200 and "model API ready" not in stream.getvalue())
            unreadable.clear()
            s.api.refresh()
            c.check("a pass that reads both is ready", s.api.ready() and s.api.health().status == 200 and "model API ready" in stream.getvalue())
            unreadable.update(("HAI_1", "HAI_2"))
            s.api.refresh()
            after = s.api.health()
            c.check(
                "after the first readiness records that cannot be read change nothing",
                after.status == 200 and all(after.body[t]["stable"] == PRODUCTION for t in ("HAI_1", "HAI_2")),
            )


def case_startup_first_deployments(c: Checker) -> None:
    """Six listed types that get their first deployment in turn, with the API as main() runs it: it is live and not ready before the first one, it answers for
    the one deployed type and refuses the others by name, and the first deployment of a second type serves after the next refresh. No request starts that
    load, and the first type answers during it."""
    others = SIX_TYPES[1:]

    def serve(running: Running) -> None:
        api = running.s.api
        c.check("with no deployment at all the service is live and not ready", api.live().status == 200 and api.health().status == 503)
        c.check("and refuses a prediction with starting", predict_to(api).body.get("error") == "starting")
        running.pass_ends()
        c.check("another empty pass changes nothing", api.live().status == 200 and api.health().status == 503)
        publish(running.s, HAI)
        running.pass_ends()
        health = api.health()
        c.check("one deployed type of six makes the service ready", api.ready() and health.status == 200 and api.live().status == 200)
        c.check(
            "health names its version and shows no deployment for the five others",
            health.body[HAI]["stable"] == PRODUCTION and all(health.body[t] == {"deployment_id": None, "stable": None, "candidate": None} for t in others),
        )
        c.check("the deployed type answers", [reply.status for reply in running.answers(5)] == [200] * 5)
        refused = [predict_to(api, t) for t in others]
        c.check("each other type is refused with no_deployment", [(r.status, r.body.get("error")) for r in refused] == [(503, "no_deployment")] * 5)
        running.loader.held = {"5"}
        publish(running.s, "HAI_2", stable="5")
        running.s.clock.now += 30.0
        c.check("the next pass begins the load of the second type", running.loader.started.wait(5))
        during = running.answers()
        c.check("the first type answers 40 requests during that load", [reply.status for reply in during] == [200] * 40)
        c.check("the service stays ready during that load", api.ready() and api.health().status == 200)
        running.loader.gate.set()
        c.check("the second type is served when its load ends", wait_until(lambda: api.health().body["HAI_2"]["stable"] == "5", 5))
        c.check("and answers its first requests", [reply.body.get("model_version") for reply in running.answers(5, "HAI_2")] == ["5"] * 5)
        c.check("the first type still answers", [reply.status for reply in running.answers(5)] == [200] * 5 and api.health().status == 200)

    with captured_logs() as stream:
        ended = running_api(serve, SIX_TYPES, deployed=False)
    c.check("main ends with 0", ended["exit"] == 0)
    lines = [line for line in stream.getvalue().splitlines() if "model API ready" in line and "HAI_2=" in line]
    named = ", ".join([f"{HAI}={PRODUCTION}", *(f"{t}=no deployment" for t in others)])
    c.check("one ready line names the deployed version and each type without a deployment", len(lines) == 1 and lines[0].endswith(f"model API ready: {named}"))


def case_startup_ready_log_line(c: Checker) -> None:
    """One log line says that every deployed type is loaded, because the container health check sees only /v1/live. It comes once, when the service is first
    ready, and not while one type is still failing, and not again after a later refresh or a later failure."""

    def ready_lines(stream: io.StringIO) -> list[str]:
        return [line for line in stream.getvalue().splitlines() if "model API ready" in line]

    failing = TypeLoader(failing=("HAI_4",))
    with startup_world(SIX_TYPES, failing, canary=False, defer_first_load=True) as s, captured_logs() as stream:
        s.api.refresh()
        c.check("no ready line while a type failed to load", ready_lines(stream) == [])
        failing.failing.clear()
        s.clock.now += 31.0
        s.api.refresh()
        lines = ready_lines(stream)
        c.check("one ready line when the last type is loaded", len(lines) == 1)
        c.check("the line names every served type and its stable version", all(f"{t}={PRODUCTION}" in lines[0] for t in SIX_TYPES))
        s.clock.now += 31.0
        s.api.refresh()
        failing.failing.add("HAI_2")
        publish(s, "HAI_2", stable="5", deployment_id=RUN_2)
        s.clock.now += 31.0
        s.api.refresh()
        failing.failing.clear()
        s.clock.now += 31.0
        s.api.refresh()
        c.check("no second ready line after later refreshes, a later failure and its recovery", len(ready_lines(stream)) == 1)
    with startup_world((HAI,), Loader(), canary=False, deployed=False, defer_first_load=True) as s, captured_logs() as stream:
        s.api.refresh()
        c.check("no ready line for a service that waits for its first deployment", ready_lines(stream) == [])


class FakeUvicorn:
    """A stand-in for the uvicorn module whose Server binds a real socket and answers /v1/live from the service, like the real server after its start.

    ``Server.run`` binds, then waits 0.3 s, asks /v1/live over HTTP and notes whether a model load had entered, sets ``started`` as uvicorn does when it is
    listening, and calls the hook of the case.
    """

    def __init__(self, hook: Callable[[SimpleNamespace], None], entered: Callable[[], bool]) -> None:
        self.hook, self.entered = hook, entered
        self.seen: dict[str, Any] = {}
        outer = self

        class Config:
            def __init__(self, app: Any, **settings: Any) -> None:
                self.app, self.settings = app, settings

        class Server:
            def __init__(self, config: Any) -> None:
                self.config, self.started = config, False

            def run(self) -> None:
                api = self.config.app

                class Handler(BaseHTTPRequestHandler):
                    def do_GET(self) -> None:
                        reply = api.live()
                        data = json.dumps(reply.body).encode()
                        self.send_response(reply.status)
                        self.send_header("Content-Length", str(len(data)))
                        self.end_headers()
                        self.wfile.write(data)

                    def log_message(self, format: str, *args: Any) -> None:
                        return

                httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
                worker = in_thread(httpd.serve_forever, "fake_uvicorn_http")
                try:
                    time.sleep(0.3)
                    with importlib.import_module("urllib.request").urlopen(f"http://127.0.0.1:{httpd.server_address[1]}/v1/live", timeout=5) as answer:
                        outer.seen["live_status"] = answer.status
                    outer.seen["entered_before_started"] = outer.entered()
                    outer.seen["port"] = self.config.settings.get("port")
                    self.started = True
                    outer.hook(SimpleNamespace(server=self))
                finally:
                    httpd.shutdown()
                    worker.join(5)
                    httpd.server_close()

        self.Config, self.Server = Config, Server


def main_environment(*types: str) -> dict[str, str]:
    """The settings that main() needs, for the HAI types it serves."""
    return {
        "MODEL_API_KEY_HASHES": json.dumps({"ops": keys.hash_key(KEY_A)}),
        "MODEL_API_HAI_TYPES": ",".join(types),
        "MODEL_API_MANIFEST_URI": "file:///unused",
        "MODEL_API_BIND": "127.0.0.1",
    }


def run_main(s: SimpleNamespace, fake: FakeUvicorn, environment: Mapping[str, str], stop: threading.Event | None = None) -> int:
    """Run the real main() over the service of ``s`` and the stand-in web server, with ``stop`` as its stop signal when it is given. ``s.sink_closed`` keeps
    each close of the prediction sink. The process of the cases goes on, so nothing ends it after main()."""
    from scripts.serving import main as model_main

    s.sink_closed = []
    sink = SimpleNamespace(wait_idle=lambda seconds: True, close=lambda seconds: s.sink_closed.append(True) or True)
    fake_api = SimpleNamespace(create_app=lambda api: api)
    signals = SimpleNamespace(Event=threading.Event if stop is None else lambda: stop, Thread=threading.Thread)
    with (
        mock.patch.dict(os.environ, environment),
        mock.patch.object(model_main, "build", return_value=(s.api, sink)),
        mock.patch.object(model_main, "threading", signals),
        mock.patch.object(model_main, "end_at_the_limit"),
        mock.patch.dict(sys.modules, {"scripts.serving.api": fake_api, "uvicorn": SimpleNamespace(Config=fake.Config, Server=fake.Server)}),
    ):
        return model_main.main()


def case_main_binds_before_the_load(c: Checker) -> None:
    """main() starts no model load until the web server listens (an HTTP answer of /v1/live comes first), and the load then runs in the background. A failed
    first load is retried in the background until it succeeds."""
    from scripts.serving import main as model_main

    environment = main_environment(*SIX_TYPES) | {"MODEL_API_REFRESH_SECONDS": "5"}
    seen: dict[str, Any] = {}
    loader = BlockingLoader()
    with startup_world(SIX_TYPES, loader, defer_first_load=True) as s:

        def serve_while_loading(hook: SimpleNamespace) -> None:
            seen["live_at_start"] = s.api.live().status
            seen["health_at_start"] = s.api.health().status
            seen["entered_at_start"] = loader.started.wait(START_DEADLINE)
            loader.gate.set()
            seen["ready_later"] = wait_until(lambda: s.api.health().status == 200)

        fake = FakeUvicorn(serve_while_loading, loader.started.is_set)
        seen["exit"] = run_main(s, fake, environment)
        c.check(
            "main answered /v1/live over HTTP before any model load entered",
            fake.seen.get("live_status") == 200 and fake.seen.get("entered_before_started") is False,
        )
        c.check("the server got the configured port", fake.seen.get("port") == 8000)
        c.check(
            "the load starts once the server listens, with the service live and not ready",
            seen.get("entered_at_start") is True and seen.get("live_at_start") == 200 and seen.get("health_at_start") == 503,
        )
        c.check("the background load makes it ready, and main returns", seen.get("ready_later") is True and seen.get("exit") == 0)
        c.check("the load thread ends between two passes once main ended", thread_ends("model_load"))
    failing = Loader()
    failing.unloadable.add(PRODUCTION)
    seen.clear()
    with startup_world((HAI,), failing, canary=False, defer_first_load=True) as s:

        def serve_with_a_failed_load(hook: SimpleNamespace) -> None:
            seen["failed"] = wait_until(lambda: s.api.live().status == 503)
            failing.unloadable.clear()
            seen["recovered"] = wait_until(lambda: s.api.live().status == 200 and s.api.health().status == 200)

        environment["MODEL_API_HAI_TYPES"] = HAI
        run_main(s, FakeUvicorn(serve_with_a_failed_load, lambda: bool(failing.attempts)), environment)
        c.check("a failed first load fails the liveness route", seen.get("failed") is True)
        c.check("the background retry loads the model once it can and the service recovers", seen.get("recovered") is True)
    with startup_world((HAI,), BlockingLoader(), defer_first_load=True) as s:
        sink = SimpleNamespace(wait_idle=lambda seconds: True, close=lambda seconds: True)
        never = SimpleNamespace(Config=lambda app, **settings: SimpleNamespace(app=app), Server=lambda config: SimpleNamespace(started=False, run=lambda: None))
        with (
            mock.patch.dict(os.environ, environment),
            mock.patch.object(model_main, "build", return_value=(s.api, sink)),
            mock.patch.object(model_main, "SERVER_START_SECONDS", 0.5),
            mock.patch.object(model_main, "end_at_the_limit"),
            mock.patch.dict(sys.modules, {"scripts.serving.api": SimpleNamespace(create_app=lambda api: api), "uvicorn": never}),
        ):
            model_main.main()
        c.check("a server that never starts loads no model", s.loader.attempts == [] and not s.loader.started.is_set())


class ClockEvent(threading.Event):
    """The stop signal of main() on the clock of a case: a wait of a second or more ends when that clock passed it or the signal is set."""

    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self.clock = clock
        self.refresh_waits = 0  # how many waits between two refresh passes have begun

    def wait(self, timeout: float | None = None) -> bool:
        if timeout is None or timeout < 1:
            return super().wait(timeout)
        end = self.clock.now + timeout
        if threading.current_thread().name == "model_load":
            self.refresh_waits += 1
        while not self.is_set() and self.clock.now < end:
            time.sleep(0.005)
        return self.is_set()


class VersionLoader(BlockingLoader):
    """A stand-in loader that holds the loads of the versions in ``held`` until the gate opens."""

    def __init__(self) -> None:
        super().__init__()
        self.held: set[str] = set()

    def load(self, hai_type: str, version: str) -> service.LoadedModel:
        return super().load(hai_type, version) if version in self.held else Loader.load(self, hai_type, version)


def deploy_versions(store: manifests.FileManifestStore, deployment_id: str, stable: str = PRODUCTION, candidate: str | None = None) -> None:
    """Write the deployment of ``stable``, with ``candidate`` as the canary of half of the hospital-windows when one is named."""
    deploy.run(
        registry=Registry(production=stable),
        manifests=store,
        hai_type=HAI,
        candidate_version=candidate,
        percent=50 if candidate else 0,
        mode="canary" if candidate else "stable",
        canary_ttl_hours=TTL_HOURS if candidate else None,
        research_run=RESEARCH if candidate else None,
        now=NOW if candidate else None,
        deployment_id=deployment_id,
    )


def thread_ends(name: str) -> bool:
    """Wait until no thread of that name runs."""
    return wait_until(lambda: all(thread.name != name for thread in threading.enumerate()), 10)


@dataclass
class Running:
    """The API as main() runs it, while its server serves."""

    s: SimpleNamespace
    loader: VersionLoader
    stop: ClockEvent

    def pass_ends(self, seconds: float = 30.0) -> bool:
        """Move the clock by ``seconds`` and wait until the refresh pass that is then due has ended."""
        before = self.stop.refresh_waits
        self.s.clock.now += seconds
        return wait_until(lambda: self.stop.refresh_waits > before, 5)

    def deploy(self, deployment_id: str, stable: str = PRODUCTION, candidate: str | None = None) -> None:
        deploy_versions(self.s.store, deployment_id, stable, candidate)

    def serves(self) -> tuple[Any, Any, Any]:
        """The deployment, the stable version and the canary version that /v1/health names."""
        body = self.s.api.health().body[HAI]
        return body["deployment_id"], body["stable"], body["candidate"]

    def answers(self, count: int = 40, hai_type: str = HAI) -> list[service.Reply]:
        """The replies to ``count`` hospital-windows. A request that waits for a model load leaves the list short after five seconds."""
        found: list[service.Reply] = []

        def ask_all() -> None:
            for key in hospital_keys(count):
                found.append(self.s.api.predict(KEY_A, None, {"hai_type": hai_type, "ccn": key[:6], "window_year": 2022}))

        in_thread(ask_all, "running_api_requests").join(5)
        return list(found)


def running_api(serve: Callable[[Running], None], types: Sequence[str] = (HAI,), *, deployed: bool = True) -> dict[str, Any]:
    """Run the real main() over a service of ``types`` at the default refresh time, with one stable deployment (``RUN_1``) each unless ``deployed`` is false,
    call ``serve`` once the first pass ended, let the server end when ``serve`` returns, and tell how main() ended. The flusher waits for 600 seconds, so the
    rows of a shorter case wait for the last flush."""
    loader, environment = VersionLoader(), main_environment(*types) | {"MODEL_API_FLUSH_SECONDS": "600"}
    seen: dict[str, Any] = {}
    with world(count=40) as w:
        read_marker, read_features = online_cases.markers(w.server), online_cases.reader(w.server)
        with startup_world(types, loader, canary=False, deployed=deployed, read_marker=read_marker, read_features=read_features, defer_first_load=True) as s:
            running = Running(s, loader, ClockEvent(s.clock))

            def hook(_server: SimpleNamespace) -> None:
                if not wait_until(lambda: running.stop.refresh_waits > 0 or s.api.ready(), 5):
                    raise AssertionError("the first load did not end")
                serve(running)
                seen["served_until"] = time.monotonic()

            seen["exit"] = run_main(s, FakeUvicorn(hook, lambda: bool(loader.attempts)), environment, running.stop)
            seen["seconds_to_end"] = time.monotonic() - seen["served_until"]
            seen["rows"] = list(s.sink.rows)
            seen["sink_closed"] = s.sink_closed
            loader.gate.set()
            seen["thread_ended"] = thread_ends("model_load")
    return seen


def case_background_refresh_without_traffic(c: Checker) -> None:
    """An API that gets no request serves a new deployment within the refresh time plus the load time, whether it comes after a pass or after many."""

    def serve(running: Running) -> None:
        running.pass_ends()
        running.deploy(RUN_2, candidate=CANDIDATE)
        running.loader.held = {CANDIDATE}
        running.s.clock.now += 29.0
        time.sleep(0.1)
        c.check("29 seconds after a pass no load began", running.loader.attempts == [PRODUCTION] and not running.loader.started.is_set())
        running.s.clock.now += 1.0
        c.check("30 seconds after the pass the load of the new version begins", running.loader.started.wait(5))
        c.check("the old deployment serves until the load ends", running.serves() == (RUN_1, PRODUCTION, None))
        running.loader.gate.set()
        c.check("the new deployment serves when its load ends", wait_until(lambda: running.serves() == (RUN_2, PRODUCTION, CANDIDATE), 5))
        running.pass_ends()
        c.check("a pass over an unchanged deployment loads nothing", running.loader.attempts == [PRODUCTION, CANDIDATE])
        running.deploy(RUN_3, stable=CANDIDATE)
        running.pass_ends()
        c.check("a promotion is served too and releases the old model", running.serves() == (RUN_3, CANDIDATE, None))
        c.check("the old stable model is released", running.loader.released == [PRODUCTION])
        _, samples = scrape(running.s.api.metrics.render())
        c.check("no prediction was requested", series(samples, "hai_api_requests_total", route="/v1/predict") == [])

    c.check("main ends with 0", running_api(serve)["exit"] == 0)


def case_background_refresh_never_holds_a_request(c: Checker) -> None:
    """No request waits for a model load, also a request whose own model fails, and a canary that is ejected during the load of the next deployment does not
    take that deployment down."""

    def serve(running: Running) -> None:
        running.deploy(RUN_2, candidate=CANDIDATE)
        running.pass_ends()
        c.check("the canary deployment serves", running.serves() == (RUN_2, PRODUCTION, CANDIDATE))
        running.loader.held = {"5"}
        running.deploy(RUN_3, stable=CANDIDATE, candidate="5")
        running.s.clock.now += 30.0
        c.check("the load of the next canary begins", running.loader.started.wait(5))
        during = running.answers()
        c.check("40 requests end while the load runs, all with 200", [reply.status for reply in during] == [200] * 40)
        c.check("the last good deployment answers them", {reply.body.get("model_version") for reply in during} == {PRODUCTION, CANDIDATE})
        running.loader.broken = {CANDIDATE}
        failing = running.answers()
        c.check("requests whose canary fails end too and fall back", [reply.body.get("model_version") for reply in failing] == [PRODUCTION] * 40)
        c.check("the failing canary is ejected during the load", running.serves() == (RUN_2, PRODUCTION, "ejected"))
        c.check("the load still runs", running.loader.attempts == [PRODUCTION, CANDIDATE])
        running.loader.broken = set()
        running.loader.gate.set()
        c.check("the next deployment serves both of its models", wait_until(lambda: running.serves() == (RUN_3, CANDIDATE, "5"), 5))
        c.check("and answers with them", {reply.body.get("model_version") for reply in running.answers()} == {CANDIDATE, "5"})

    c.check("main ends with 0", running_api(serve)["exit"] == 0)


def case_background_refresh_that_fails(c: Checker) -> None:
    """A record that cannot be read keeps the last good deployment, a canary that cannot load leaves the stable model serving, and both recover with no
    request."""

    def serve(running: Running) -> None:
        good = running.s.store.read_active(HAI)
        running.s.store.replace_active(HAI, b"{ not json", good.token)
        c.check("a pass ends over a record that cannot be read", running.pass_ends())
        c.check("the last good deployment still serves", running.serves() == (RUN_1, PRODUCTION, None) and running.answers(1)[0].status == 200)
        running.s.store.replace_active(HAI, good.body, running.s.store.read_active(HAI).token)
        running.loader.unloadable.add(CANDIDATE)
        running.deploy(RUN_2, candidate=CANDIDATE)
        running.pass_ends()
        c.check("a canary that cannot load is named as failed", running.serves() == (RUN_2, PRODUCTION, "failed"))
        c.check("the stable model answers every request", {reply.body.get("model_version") for reply in running.answers()} == {PRODUCTION})
        running.loader.unloadable.clear()
        running.pass_ends()
        c.check("the next pass loads it", running.serves() == (RUN_2, PRODUCTION, CANDIDATE))

    c.check("main ends with 0", running_api(serve)["exit"] == 0)


def check_main_ended(c: Checker, serve: Callable[[Running], None]) -> None:
    """Run the API, let its server end after ``serve`` and seven answered requests, and check that main() ended at once, whatever else still runs."""

    def serve_requests(running: Running) -> None:
        c.check("seven requests are answered", [reply.status for reply in running.answers(7)] == [200] * 7)
        serve(running)
        c.check("their rows wait when the server ends", running.s.api.buffer.pending() == 7)

    ended = running_api(serve_requests)
    c.check("main ends with 0", ended["exit"] == 0)
    c.check(f"it waits for nothing of the service ({ended['seconds_to_end']:.1f} s)", ended["seconds_to_end"] < MAIN_END_SECONDS)
    c.check("the rows of the answered requests are written and the sink is closed", len(ended["rows"]) == 7 and ended["sink_closed"] == [True])
    c.check("the refresh thread ends after its pass", ended["thread_ended"])


def case_background_refresh_stopped_during_a_load(c: Checker) -> None:
    """A load that never ends holds nothing: when the server ends, main() writes the waiting rows, closes the sink and ends with 0 at once."""

    def serve(running: Running) -> None:
        running.loader.held = {"5"}
        running.deploy(RUN_2, stable="5", candidate=CANDIDATE)
        running.s.clock.now += 30.0
        c.check("a load runs when the server ends", running.loader.started.wait(5))

    check_main_ended(c, serve)


def case_background_refresh_stopped_during_a_record_read(c: Checker) -> None:
    """A read of a deployment record that never ends holds nothing either."""

    def serve(running: Running) -> None:
        store, reading = running.s.store, threading.Event()
        read = store.read_active

        def slow_read(hai_type: str) -> Any:
            reading.set()
            running.loader.gate.wait(GATE_SECONDS)  # the harness opens the gate after main() ended
            return read(hai_type)

        store.read_active = slow_read
        running.s.clock.now += 30.0
        c.check("a pass reads the record when the server ends", reading.wait(5))

    check_main_ended(c, serve)


@contextlib.contextmanager
def held_failure_log() -> Iterator[tuple[threading.Event, threading.Event]]:
    """Hold the log line of each failed prediction, as a log destination that takes no more lines does. It gives the event that a line came and the gate that
    lets the lines go on."""
    warning, came, gate = service.LOG.warning, threading.Event(), threading.Event()

    def hold(message: str, *values: object) -> None:
        if "failed a prediction" in message:
            came.set()
            gate.wait(GATE_SECONDS)
        warning(message, *values)

    with mock.patch.object(service.LOG, "warning", hold):
        try:
            yield came, gate
        finally:
            gate.set()


def case_stop_while_a_failure_is_logged(c: Checker) -> None:
    """A request whose failure log line never ends holds nothing when the server ends."""
    with held_failure_log() as (came, _gate):

        def serve(running: Running) -> None:
            running.loader.broken_loads.add(0)
            in_thread(partial(running.answers, 1), "request_whose_failure_is_logged")
            c.check("the log line of a failed prediction is held when the server ends", came.wait(5))

        check_main_ended(c, serve)


def case_stop_while_the_service_lock_is_held(c: Checker) -> None:
    """The end of main() takes no lock of the service: another thread that holds the lock of the deployments holds nothing when the server ends."""

    def serve(running: Running) -> None:
        held = threading.Event()

        def hold() -> None:
            with running.s.api._lock:
                held.set()
                running.loader.gate.wait(GATE_SECONDS)  # the harness opens the gate after main() ended

        in_thread(hold, "holder_of_the_service_lock")
        c.check("the lock is held when the server ends", held.wait(5))

    check_main_ended(c, serve)


@contextlib.contextmanager
def blocked_log() -> Iterator[tuple[threading.Event, threading.Event]]:
    """A handler of the root logger that stays in its first line, as a log destination that takes no more lines does. The thread of that line holds the lock of
    the handler, so every other thread that writes a line waits. It gives the event that a line came and the gate that lets the lines go on."""
    handler, came, gate = logging.Handler(), threading.Event(), threading.Event()

    def emit(record: logging.LogRecord) -> None:
        came.set()
        gate.wait(GATE_SECONDS)

    with mock.patch.object(handler, "emit", emit):
        logging.getLogger().addHandler(handler)
        try:
            yield came, gate
        finally:
            gate.set()
            logging.getLogger().removeHandler(handler)


def fail_a_load(running: Running) -> None:
    """Let the refresh thread log that a model did not load."""
    running.loader.unloadable.add("5")
    running.deploy(RUN_2, candidate="5")
    running.s.clock.now += 30.0


def check_blocked_log(c: Checker, log_a_line: Callable[[Running], None], lines_of: Sequence[str] = ()) -> None:
    """Run the API over the real sink, let its log destination block in the line that ``log_a_line`` causes and let its server end then. The first append fails
    and the second works, and each writes a line with the loggers ``lines_of``. The destination goes on once the rows are taken, or when the time of the last
    flush is long over."""
    from scripts.serving import main as model_main

    rows_taken: list[Any] = []
    calls, taken = iter(range(1_000_000)), threading.Event()

    def write(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        for name in lines_of:
            logging.getLogger(name).warning("a line of a library inside the append")
        if next(calls) == 0:
            raise TimeoutError("synthetic")
        rows_taken.extend(row["answer_id"] for row in rows)
        taken.set()

    sink = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=write)
    buffer = predictions.PredictionBuffer(sink, columns=CONTRACT["columns"], capacity=10, batch=1, deadline_seconds=1.0, clock=time.monotonic)
    with contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.object(model_main, "LAST_FLUSH_SECONDS", BLOCKED_FLUSH_SECONDS))

        def serve(running: Running) -> None:
            running.s.api.buffer = buffer
            c.check("seven requests are answered", [reply.status for reply in running.answers(7)] == [200] * 7)
            came, gate = stack.enter_context(blocked_log())
            log_a_line(running)
            c.check("a log line is blocked when the server ends", came.wait(5))

            def go_on() -> None:
                taken.wait(BLOCKED_FLUSH_SECONDS + 4)
                gate.set()

            in_thread(go_on, "opener_of_the_log")

        ended = running_api(serve)
    c.check(f"no row is left ({buffer.pending()} left)", buffer.pending() == 0)
    c.check("the rows of the answered requests are taken once each", len(rows_taken) == len(set(rows_taken)) == 7)
    c.check(f"they are taken at once ({ended['seconds_to_end']:.1f} s)", ended["seconds_to_end"] < MAIN_END_SECONDS)
    c.check("main ends with 0", ended["exit"] == 0)


def case_stop_while_a_load_failure_blocks_the_log(c: Checker) -> None:
    """The last flush tries again after a failed append while the refresh thread is blocked in a log line."""
    check_blocked_log(c, fail_a_load)


def case_stop_while_the_flusher_blocks_the_log(c: Checker) -> None:
    """The flusher that is blocked in the log line of its own failed append does not hold the last flush."""

    def flush(running: Running) -> None:
        running.s.clock.now += 600.0

    check_blocked_log(c, flush)


def case_stop_while_an_append_library_logs(c: Checker) -> None:
    """A line of a library that the append calls (PyIceberg 0.12.0 logs its catalog, its FileIO and its location provider in each append) does not hold it."""
    loggers = ("pyiceberg.catalog", "pyiceberg.io", "s3fs", "fsspec.asyn", "aiobotocore.credentials", "botocore.credentials", "aiohttp.client", "requests")
    check_blocked_log(c, fail_a_load, (*loggers, "urllib3.connectionpool"))


def case_failure_log_holds_no_request(c: Checker) -> None:
    """A request is answered while the log line of another request's failure is held."""
    replies: list[service.Reply] = []
    with world(count=40, percent=50) as w, held_failure_log() as (came, gate):
        failing, other = routed_keys(w, "canary")[0], routed_keys(w, "stable")[0]
        w.loader.broken_loads.add(1)
        first = in_thread(lambda: replies.append(ask(w, failing)), "request_whose_failure_is_logged")
        c.check("the log line of a failed prediction is held", came.wait(START_DEADLINE))
        c.check("another request is answered meanwhile", answered(answers_within([partial(ask, w, other)])) == [(200, PRODUCTION)])
        gate.set()
        first.join(START_DEADLINE)
        c.check("the first request then falls back to the stable model", answered(replies) == [(200, PRODUCTION)])


def row_for(number: int) -> dict[str, Any]:
    return dict.fromkeys(CONTRACT["columns"], None) | {"request_id": f"row{number}", "answer_id": f"answer{number}"}


FORCED_END = "did not end within its stop time"


class RaisingLog(logging.Handler):
    """A log destination that raises at each line that holds the text."""

    def __init__(self, text: str) -> None:
        super().__init__()
        self.text = text

    def emit(self, record: logging.LogRecord) -> None:
        if self.text in record.getMessage():
            raise RuntimeError("synthetic")


def full_pipe() -> int:
    """The writing end of a pipe that nothing reads and that takes no more bytes, so a write to it does not return."""
    _, write = os.pipe()
    os.set_blocking(write, False)
    for size in (65536, 1):
        with contextlib.suppress(BlockingIOError):
            while True:
                os.write(write, bytes(size))
    os.set_blocking(write, True)
    return write


class SignalServer:
    """A stand-in for uvicorn.Server that treats signals as the pinned release does (``capture_signals`` in uvicorn/server.py): while it serves it takes SIGINT
    and SIGTERM over, and after its own stop it puts the earlier handlers back and raises each signal that it received again, before ``run`` returns."""

    early: signal.Signals | None = None  # a signal that arrives before the server takes the signals over
    failure: BaseException | None = None  # what ends ``run`` after the stop
    threads: bool = True  # False lets no thread start once the server has ended

    def __init__(self, config: Any) -> None:
        self.started, self.should_exit = False, False
        self.received: list[int] = []

    def handle_exit(self, number: int, frame: Any) -> None:
        self.received.append(number)
        self.should_exit = True

    def run(self) -> None:
        if self.early is not None:
            signal.raise_signal(self.early)
        earlier = {number: signal.signal(number, self.handle_exit) for number in (signal.SIGINT, signal.SIGTERM)}
        try:
            self.started = True
            while not self.should_exit:
                time.sleep(0.02)
        finally:
            for number, handler in earlier.items():
                signal.signal(number, handler)
        for received in reversed(self.received):
            signal.raise_signal(received)
        if not self.threads:
            mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("can't start new thread")).start()
        if self.failure is not None:
            raise self.failure


@dataclass(frozen=True)
class StopPlan:
    """What the process of a stop case does: its pending rows, the appends that fail first, and the signal that comes again during the first append."""

    folder: str
    rows: int
    refusals: int = 0
    again: signal.Signals | None = None
    early: signal.Signals | None = None
    load_ends: bool = True  # False holds the first load for good
    flusher_ends: bool = False  # True lets the flusher of main end by SystemExit
    # The real sink, and a thread of an executor that never ends: from the "start", in each "append", or in a "sibling" of the first append, which fails.
    hangs: str | None = None
    write_seconds: float = 0.0  # the real sink, and an append that commits its rows after this time
    close: str | None = None  # the real sink, whose close "raises" or "hangs"
    log_blocks: bool = False  # True gives the process one more log destination, which takes no line
    log_raises: str | None = None  # one more log destination, which raises at a line that holds this text
    stderr_blocks: bool = False  # True makes descriptor 2 a pipe that takes no byte
    threads: bool = True  # False lets no thread start once the stand-in server has ended
    failure: BaseException | None = None  # what ends the stand-in server after the stop
    port: int | None = None  # the port of the real uvicorn and the real FastAPI app; None is the stand-in server
    settings: Mapping[str, float] = field(default_factory=dict)  # constants of main to replace


def stopping_api(plan: StopPlan) -> None:
    """Run main() in the process of a stop case, over the service of a startup world with rows that no append took yet. The files in the folder of the plan
    tell the case what happened: ``loaded`` once the server listens and the model is loaded, ``appends`` with the time limit and the rows of each append,
    ``exited`` when Python itself ended the process, ``stderr`` with what descriptor 2 got."""
    from scripts.serving import main as model_main

    folder = Path(plan.folder)
    logging.basicConfig(filename=folder / "log", level=logging.INFO)
    os.dup2(full_pipe() if plan.stderr_blocks else os.open(folder / "stderr", os.O_WRONLY | os.O_CREAT), 2)
    atexit.register((folder / "exited").touch)
    environment = {
        "MODEL_API_KEY_HASHES": json.dumps({"ops": keys.hash_key(KEY_A)}),
        "MODEL_API_HAI_TYPES": HAI,
        "MODEL_API_MANIFEST_URI": "file:///unused",
        "MODEL_API_BIND": "127.0.0.1",
        "MODEL_API_PORT": str(plan.port or 8000),
        "MODEL_API_FLUSH_SECONDS": "600",
    }
    calls = iter(range(1_000_000))

    def append(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        call = next(calls)
        if call == 0 and plan.again is not None:
            signal.raise_signal(plan.again)
        taken = call >= plan.refusals
        with (folder / "appends").open("a") as record:
            record.write(json.dumps({"timeout": timeout, "taken": [row["request_id"] for row in rows] if taken else []}) + "\n")
        if not taken:
            raise planned(TimeoutError("synthetic"))

    pool, writes = ThreadPoolExecutor(), iter(range(1_000_000))
    if plan.hangs == "start":
        pool.submit(threading.Event().wait)

    def write(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        """An append of the real sink that starts its writes in the threads of an executor, as PyIceberg does, or that takes the time of the plan."""
        time.sleep(plan.write_seconds)
        first = plan.hangs == "sibling" and next(writes) == 0
        if first or plan.hangs == "append":
            hanging = pool.submit(threading.Event().wait)
            if plan.hangs == "append":
                hanging.result()
            raise OSError("synthetic: another write of the append failed")
        append(rows, timeout)

    with contextlib.ExitStack() as stack:
        crashed = stack.enter_context(thread_crashes())
        s = stack.enter_context(startup_world((HAI,), Loader(), canary=False, defer_first_load=True))
        sink: Any = SimpleNamespace(wait_idle=lambda seconds: True, close=lambda seconds: True)
        if plan.hangs is not None or plan.write_seconds or plan.close is not None:
            sink = iceberg_sink.IcebergSink(SINK_ENVIRONMENT, writer=write)
            s.api.buffer = predictions.PredictionBuffer(sink, columns=CONTRACT["columns"], capacity=10, batch=1, deadline_seconds=1.0, clock=time.monotonic)
        for number in range(plan.rows):
            s.api.buffer.reserve()
            s.api.buffer.add(row_for(number))
        load = s.loader.load

        def marked(hai_type: str, version: str) -> service.LoadedModel:
            if plan.flusher_ends and not thread_ends("prediction_flush"):
                raise AssertionError("the flusher did not end")
            (folder / "loaded").touch()
            if not plan.load_ends:
                threading.Event().wait()
            return load(hai_type, version)

        if plan.flusher_ends:
            environment["MODEL_API_FLUSH_SECONDS"] = "1"
            stack.enter_context(mock.patch.object(s.api.buffer, "flush", side_effect=SystemExit(7)))
        stack.enter_context(mock.patch.object(s.loader, "load", marked))
        stack.enter_context(mock.patch.object(s.sink, "append", append))
        stack.enter_context(mock.patch.dict(os.environ, environment))
        stack.enter_context(mock.patch.object(model_main, "build", return_value=(s.api, sink)))
        for name, value in plan.settings.items():
            stack.enter_context(mock.patch.object(model_main, name, value))
        if plan.port is None:
            SignalServer.early, SignalServer.failure, SignalServer.threads = plan.early, plan.failure, plan.threads
            uvicorn = SimpleNamespace(Config=lambda app, **settings: app, Server=SignalServer)
            stack.enter_context(mock.patch.dict(sys.modules, {"scripts.serving.api": SimpleNamespace(create_app=lambda api: api), "uvicorn": uvicorn}))
        if plan.log_blocks:
            stack.enter_context(blocked_log())
        if plan.log_raises is not None:
            logging.getLogger().addHandler(RaisingLog(plan.log_raises))
        if plan.close is not None:
            closes = {"raises": mock.Mock(side_effect=RuntimeError("synthetic")), "hangs": lambda *call: threading.Event().wait()}
            stack.enter_context(mock.patch.object(iceberg_sink.IcebergSink, "close", closes[plan.close]))
        code = model_main.main()
    if crashed:
        raise AssertionError(crashed[0][0])
    raise SystemExit(code)


def refuses_connections(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
    except OSError:
        return True
    return False


def signal_twice(process: Any, number: signal.Signals, port: int, stack: contextlib.ExitStack) -> bool:
    """Send the signal, and again while uvicorn waits for a request that is under way: its body is not complete until the stack ends. Return whether the
    second signal came in that wait: the server took no new connection and had not ended the request."""
    stream = stack.enter_context(socket.create_connection(("127.0.0.1", port), timeout=10))
    head = f"POST /v1/predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nX-API-Key: {KEY_A}\r\nContent-Length: 50\r\nExpect: 100-continue\r\n\r\n"
    stream.sendall(head.encode())
    reading = stream.recv(4096).startswith(b"HTTP/1.1 100")
    os.kill(process.pid, number)
    closed = wait_until(partial(refuses_connections, port), 5)
    os.kill(process.pid, number)
    stream.setblocking(False)
    try:
        stream.recv(1)
    except BlockingIOError:
        return reading and closed
    return False


def stop_api(number: signal.Signals, rows: int, twice: bool = False, **options: Any) -> SimpleNamespace:
    """Start the process of a stop case, send it the signal once it serves (an early signal it sends itself; ``twice`` sends it again in the shutdown of the
    real uvicorn) and return its exit code (negative for a signal that ended it, None when it had to be killed), the seconds from the signal to its end, its
    appends, its log, what its descriptor 2 got and whether Python itself ended it."""
    with tempfile.TemporaryDirectory(prefix="serving_stop_") as name:
        folder, plan = Path(name), StopPlan(name, rows, **options)
        process = multiprocessing.get_context("spawn").Process(target=stopping_api, args=(plan,))
        process.start()
        with contextlib.ExitStack() as stack:
            stack.callback(process.join, 5)
            stack.callback(process.kill)
            serving = wait_until(lambda: (folder / "loaded").exists() or not process.is_alive(), PROCESS_START_SECONDS) and process.is_alive()
            began = time.monotonic()
            if serving and twice and plan.port is not None:
                serving = signal_twice(process, number, plan.port, stack)
            elif serving and plan.early is None and process.pid is not None:
                os.kill(process.pid, number)
            process.join(PROCESS_STOP_SECONDS)
            seconds, code = time.monotonic() - began, process.exitcode
        lines = (folder / "appends").read_text().splitlines() if (folder / "appends").exists() else []
        appends = [json.loads(line) for line in lines]
        return SimpleNamespace(
            served=serving,
            exit=code,
            seconds=seconds,
            limits=[item["timeout"] for item in appends],
            rows=[row for item in appends for row in item["taken"]],
            logs=(folder / "log").read_text(),
            stderr=(folder / "stderr").read_text() if (folder / "stderr").exists() else "",
            ended_itself=(folder / "exited").exists(),
        )


def check_stop(c: Checker, number: signal.Signals, port: Callable[[], int | None]) -> None:
    """The checks of a stop by one signal, over the stand-in server and over the real one."""
    found = stop_api(number, 3, refusals=2, again=number, port=port(), settings={"FLUSH_PAUSE_SECONDS": 0.05})
    c.check(
        f"at {number.name} the pending rows are sent until the sink takes them, each once, also when the signal comes again",
        found.served and found.rows == ["row0", "row1", "row2"] and len(found.limits) == 3,
    )
    c.check(f"the process then exits with 0, not by {number.name} (exit code {found.exit})", found.exit == 0)
    c.check(f"a stop by {number.name} that sent every row reports no lost row", "not confirmed" not in found.logs)
    c.check("the log tells the appends that failed before, in one line at the end", found.logs.count("TimeoutError") == 1 and "2 appends failed" in found.logs)
    c.check(f"Python itself ends the process at {number.name}, with its exit hooks", found.ended_itself and FORCED_END not in found.logs + found.stderr)


def case_stop_signal(c: Checker) -> None:
    """A signal ends the process of main as the container sees it: the server stops, the pending rows are sent again until the sink took them or the time is
    over, and the exit code is 0. All of it fits inside the stop limit of the container. The log counts the rows that no append confirmed."""
    from scripts.serving import main as model_main

    for number in (signal.SIGTERM, signal.SIGINT):
        check_stop(c, number, lambda: None)
    down = stop_api(signal.SIGTERM, 2, refusals=1_000_000, settings={"FLUSH_PAUSE_SECONDS": 0.05, "LAST_FLUSH_SECONDS": 1.0})
    c.check("a sink that stays down is tried more than once", len(down.limits) > 1)
    c.check("no try is given more time than the stop has left", bool(down.limits) and max(down.limits) <= 1.0)
    c.check(
        "a sink that stays down cannot hold the stop open, and the exit code is still 0",
        down.exit == 0 and down.seconds < HUNG_WRITE_SECONDS,
    )
    c.check("the log counts the rows that can be lost", "2 prediction rows were not confirmed" in down.logs)
    c.check("and tells once why no append took them", down.logs.count("TimeoutError") == 1)
    loading = stop_api(signal.SIGTERM, 3, load_ends=False)
    c.check(
        f"a load that never ends holds neither the rows nor the exit with 0 (exit code {loading.exit}, {loading.seconds:.1f} s)",
        loading.served and loading.exit == 0 and loading.rows == ["row0", "row1", "row2"] and loading.ended_itself,
    )
    early = stop_api(signal.SIGTERM, 0, early=signal.SIGTERM)
    c.check("a signal that comes before the server takes the signals over still stops it, with 0 and no append", early.exit == 0 and early.limits == [])
    exited = stop_api(signal.SIGTERM, 1, failure=SystemExit(3))
    c.check(
        f"a server that exits with 3 gives the process that code when it ends by itself (exit code {exited.exit})",
        exited.exit == 3 and exited.ended_itself and exited.rows == ["row0"],
    )
    task = (ROOT / "infra/services/model_api.tf").read_text()
    work, forced = model_main.LAST_WORK_SECONDS, model_main.FORCED_END_SECONDS
    c.check(
        "the server's own stop, the time until the forced end and one more alarm take 50 s at most, ten less than the container's stop limit",
        re.findall(r"stopTimeout\s*=\s*(\d+)", task) == ["60"] and model_main.SERVER_STOP_SECONDS + forced + model_main.ALARM_REPEAT_SECONDS <= 50,
    )
    c.check("the last flush ends before the wait for a running append, and that wait before the forced end", model_main.LAST_FLUSH_SECONDS < work < forced)
    c.check("the task runs an init process, so the program is not process 1", re.findall(r"initProcessEnabled\s*=\s*(\w+)", task) == ["true"])


def case_stop_while_a_write_hangs(c: Checker) -> None:
    """A process that something still holds at the end of its stop time is ended, always with a failure. Python waits at its exit for the threads of every
    executor, so a write that hangs in one, as a storage call of PyIceberg can, holds it. So does a log destination or a close that does not return."""
    short = {"FLUSH_PAUSE_SECONDS": 0.05, "LAST_FLUSH_SECONDS": 1.0, "LAST_WORK_SECONDS": 1.5, "FORCED_END_SECONDS": 3.0}
    hung: dict[str, Any] = {"hangs": "append", "settings": short}
    ends: tuple[tuple[str, dict[str, Any]], ...] = (
        ("an append hangs", hung),
        ("a write of an append that failed hangs", hung | {"hangs": "sibling"}),
        ("an append hangs after the server exited with 3", hung | {"failure": SystemExit(3)}),
        ("an append hangs and the log takes no line", hung | {"log_blocks": True}),
        ("the log raises in the last flush and the close does not return", hung | {"log_raises": "were not confirmed", "close": "hangs"}),
        ("a write hangs and no thread can start after the server ended", hung | {"hangs": "start", "threads": False}),
        ("an append hangs and descriptor 2 takes no byte", hung | {"stderr_blocks": True}),
    )
    with ThreadPoolExecutor(5) as pool:
        ended = list(pool.map(lambda end: stop_api(signal.SIGTERM, 2, **end[1]), ends))
    for (name, options), found in zip(ends, ended, strict=True):
        code, line = (-signal.SIGALRM, 0) if "stderr_blocks" in options else (1, 1)
        c.check(f"{name}: the process ends with a failure, {code} (exit code {found.exit})", found.served and found.exit == code)
        c.check(f"{name}: it ends in time ({found.seconds:.1f} s)", found.seconds < HUNG_WRITE_SECONDS)
        c.check(
            f"{name}: descriptor 2 gets the line of that end {line} times, and the log never",
            found.stderr.count(FORCED_END) == line and FORCED_END not in found.logs,
        )
        c.check(f"{name}: no exit hook of Python runs", not found.ended_itself)
        c.check(f"{name}: the rows are taken only by an append that works", found.rows == (["row0", "row1"] if options["hangs"] == "sibling" else []))


def case_stop_while_a_write_is_slow(c: Checker) -> None:
    """An append that still runs when the last flush is over has all the time that the flush did not use, whatever the flush and the close do. The process then
    ends by itself, with a failure when a step raised."""
    soon: dict[str, Any] = {"write_seconds": 4.3, "settings": {"LAST_FLUSH_SECONDS": 0.5}}
    ends: tuple[tuple[str, int, dict[str, Any]], ...] = (
        ("the last flush ends early", 0, soon),
        ("the close raises", 1, soon | {"close": "raises"}),
        ("the log line of the last flush and the close raise", 1, soon | {"close": "raises", "log_raises": "were not confirmed"}),
        ("the last flush uses all its time and its log line raises", 1, {"write_seconds": 36.5, "log_raises": "were not confirmed"}),
    )
    with ThreadPoolExecutor(len(ends)) as pool:
        ended = list(pool.map(lambda end: stop_api(signal.SIGTERM, 2, **end[2]), ends))
    for (name, code, _), found in zip(ends, ended, strict=True):
        c.check(f"{name}: the slow append commits each row once", found.served and found.rows == ["row0", "row1"])
        c.check(f"{name}: Python itself ends the process, with {code} (exit code {found.exit})", found.exit == code and found.ended_itself)
        c.check(f"{name}: nothing ends the process by force", FORCED_END not in found.logs + found.stderr)


def case_last_flush_limit(c: Checker) -> None:
    """The last flush ends at its limit even when every append uses all the time it is given."""
    from scripts.serving import main as model_main

    clock, sink = Clock(), Sink()
    buffer = predictions.PredictionBuffer(sink, columns=CONTRACT["columns"], capacity=10, batch=1, deadline_seconds=20.0, clock=clock)
    buffer.reserve()
    buffer.add(row_for(0))

    def spend(seconds: float) -> None:
        clock.now += seconds

    def append(rows: Sequence[Mapping[str, Any]], timeout: float) -> None:
        sink.timeouts.append(timeout)
        spend(timeout)
        raise TimeoutError("synthetic")

    began = clock.now
    with mock.patch.object(sink, "append", append), mock.patch.object(model_main, "time", SimpleNamespace(monotonic=clock, sleep=spend)):
        model_main.last_flush(buffer, began + model_main.LAST_FLUSH_SECONDS)
    c.check("appends that use all their time are tried again", len(sink.timeouts) == 2)
    c.check(f"the last flush ends at its limit (it took {clock.now - began:g} s)", clock.now - began == model_main.LAST_FLUSH_SECONDS)


def case_thread_crash_fails_its_case(c: Checker) -> None:
    """A thread that ends with any exception fails its case, whoever started it and whether something joins it or not. A crash of a stand-in that the service
    takes for a model failure does too, and so does a case that exits. A case whose threads end as they should passes."""

    def crash(error: BaseException) -> None:
        raise error

    def never_joined(inner: Checker) -> None:
        in_thread(partial(crash, ValueError("planted")), "planted_thread")
        inner.check("the thread ended", thread_ends("planted_thread"))

    def thread_of_main(name: str, target: Callable[[Running], Any], method: str, error: BaseException) -> Callable[[Checker], None]:
        def case(inner: Checker) -> None:
            def serve(running: Running) -> None:
                with mock.patch.object(target(running), method, partial(crash, error)):
                    running.s.clock.now += 600.0
                    inner.check("the thread ended", thread_ends(name))

            inner.check("main ends with 0", running_api(serve)["exit"] == 0)

        return case

    def stand_in(inner: Checker) -> None:
        with world() as w:
            deploy_versions(w.store, RUN_2, stable="5")
            with mock.patch.object(w.loader, "load", side_effect=ValueError("planted")):
                w.api.refresh()
            inner.check("the service took the crash for a load that failed", w.api.health().body[HAI]["stable"] == "failed")

    def process(inner: Checker) -> None:
        found = stop_api(signal.SIGTERM, 0, flusher_ends=True)
        inner.check("the process served", found.served)
        inner.check("the process ends with 0", found.exit == 0)

    def exits(inner: Checker) -> None:
        inner.check("a check that holds", True)
        raise SystemExit(0)

    def clean(inner: Checker) -> None:
        in_thread(lambda: None, "clean_thread").join(START_DEADLINE)
        inner.check("a check that holds", True)

    planted: dict[str, tuple[Callable[[Checker], None], list[str]]] = {
        "never joined": (never_joined, ["the thread planted_thread ended with an unexpected ValueError"]),
        "the flusher of main": (
            thread_of_main("prediction_flush", lambda running: running.s.api.buffer, "flush", SystemExit(7)),
            ["the thread prediction_flush ended with an unexpected SystemExit"],
        ),
        "the refresh thread of main": (
            thread_of_main("model_load", lambda running: running.s.api, "refresh", KeyboardInterrupt()),
            ["the thread model_load ended with an unexpected KeyboardInterrupt"],
        ),
        "a stand-in inside a load": (stand_in, ["the case ended with an unexpected AssertionError"]),
        "the process of a stop case": (process, ["the process ends with 0"]),
        "the case itself": (exits, ["the case ended with an unexpected SystemExit"]),
        "no crash": (clean, []),
    }
    results: list[dict[str, Any]] = []
    with contextlib.suppress(SystemExit):
        results += run_cases({name: (case, "harness") for name, (case, _) in planted.items()}, [], watch_threads=True)["cases"]
    c.check("a case that exits does not end the run", len(results) == len(planted))
    for result in results:
        failed, wanted = result["failed"], planted[result["case"]][1]
        c.check(
            f"{result['case']}: the case fails for its crash alone ({result['verdict']}, {failed})",
            len(failed) == len(wanted) and all(name.startswith(start) for name, start in zip(failed, wanted, strict=True)),
        )


def held_back(call: Callable[..., Any]) -> tuple[Callable[..., Any], threading.Event, threading.Event]:
    """The call made to wait for a gate, the event that it was entered and the gate."""
    entered, gate = threading.Event(), threading.Event()

    def wait(*arguments: Any) -> Any:
        entered.set()
        if not gate.wait(GATE_SECONDS):
            raise TimeoutError("synthetic gate stayed shut")
        return call(*arguments)

    return wait, entered, gate


def answers_within(asked: Sequence[Callable[[], service.Reply]], seconds: float = 5.0) -> list[service.Reply]:
    """The replies of requests asked one after the other, as far as they came within the time."""
    replies: list[service.Reply] = []
    in_thread(lambda: replies.extend(call() for call in asked), "prediction_during_refresh").join(seconds)
    return list(replies)


def deploy_next_canary(w: World, stable: str = PRODUCTION) -> None:
    """Deploy ``stable`` with version 5 as the canary."""
    deploy_versions(w.store, RUN_2, stable, "5")


def released_once(w: World, unused: Sequence[int]) -> bool:
    """True when the loads at the given positions were released once each and no other load was."""
    return sorted(map(id, w.loader.returned)) == sorted(id(w.loader.given[number]) for number in unused)


def case_promotion_of_an_ejected_canary(c: Checker) -> None:
    """A canary whose loaded model fails for good is ejected while the deployment that promotes it loads the next canary. The refresh loads the version again
    before it switches, so readiness, the metrics and the predictions tell the same. No prediction waits for that load."""
    names = hospital_keys(40)

    def seen(w: World) -> tuple[bool, Any, list[float], set[tuple[int, Any]]]:
        """Readiness, the stable model of the health answer, the stable version of the metrics and what the requests of the stable model get."""
        _, samples = scrape(w.api.metrics.render())
        routed = [key for key in names if canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) == "stable"]
        answers = {(reply.status, reply.body.get("model_version")) for reply in (ask(w, key) for key in routed)}
        return w.api.ready(), w.api.health().body[HAI]["stable"], series(samples, "hai_api_served_version", hai_type=HAI, role="stable"), answers

    def during_promotion(w: World, meanwhile: Callable[[], object]) -> tuple[bool, list[tuple[int, Any]]]:
        """Run the pass that takes the promotion, call ``meanwhile`` while it loads the next canary, and hold the load of the promoted version. Return whether
        that load began and what two canary requests got while it was held."""
        holds = {version: held_back(w.loader.load) for version in ("5", CANDIDATE)}
        waiting = canary_keys(w)[3:5]

        def load(hai_type: str, version: str) -> service.LoadedModel:
            return cast(service.LoadedModel, holds[version][0](hai_type, version))

        with mock.patch.object(w.loader, "load", load):
            refresh = in_thread(w.api.refresh, "promotion")
            c.check("the promotion loads the next canary", holds["5"][1].wait(START_DEADLINE))
            meanwhile()
            holds["5"][2].set()
            again = holds[CANDIDATE][1].wait(5.0)
            replies = answers_within([partial(ask, w, key) for key in waiting])
            again = again and refresh.is_alive()
            holds[CANDIDATE][2].set()
            refresh.join(START_DEADLINE)
        return again, [(reply.status, reply.body.get("model_version")) for reply in replies]

    def canary_keys(w: World) -> list[str]:
        return [key for key in names if canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) == "canary"]

    served = (True, CANDIDATE, [float(CANDIDATE)], {(200, CANDIDATE)})
    failed = (False, "failed", [0.0], {(503, None)})
    for label, loadable in (("works", True), ("does not load", False)):
        with world(count=40, percent=50) as w:
            c.check("the world loads the stable model and then the canary", w.loader.loaded == [PRODUCTION, CANDIDATE])
            w.loader.broken_loads.add(1)
            deploy_next_canary(w, stable=CANDIDATE)

            def eject(w: World = w, loadable: bool = loadable) -> None:
                answers_within([partial(ask, w, key) for key in canary_keys(w)[:3]])
                c.check("the canary is ejected meanwhile", w.api.health().body[HAI]["candidate"] == "ejected")
                if not loadable:
                    w.loader.unloadable.add(CANDIDATE)

            again, replies = during_promotion(w, eject)
            c.check(
                f"the ejected version is loaded again, and predictions do not wait for that load (it {label})", again and replies == [(200, PRODUCTION)] * 2
            )
            found = seen(w)
            c.check(
                f"readiness, the metrics and the predictions agree after the switch when the second instance {label} ({found})",
                found == (served if loadable else failed),
            )
            c.check("the next canary answers its requests", {ask(w, key).body.get("model_version") for key in canary_keys(w)} == {"5"})
            c.check("the old stable model and the ejected instance are released once each", released_once(w, [0, 1]))
            c.check("a stable model that failed names its reason", w.api.health().body[HAI].get("reason") == (None if loadable else "RuntimeError"))
            w.loader.unloadable.clear()
            w.api.refresh()
            c.check("the version serves after the next refresh at the latest", seen(w) == served)
            c.check("and no other instance was released", released_once(w, [0, 1]) and w.loader.loaded.count(CANDIDATE) == 2)
    with world(count=40, percent=50) as w:
        w.loader.broken_loads.add(1)
        for key in names:
            ask(w, key)
        c.check("a canary is ejected before the promotion", w.api.health().body[HAI]["candidate"] == "ejected")
        deploy_next_canary(w, stable=CANDIDATE)
        w.api.refresh()
        c.check("the promotion serves a new instance of it", seen(w) == served)
        c.check("and releases the ejected instance", released_once(w, [0, 1]))
    with world(count=40, percent=50) as w:
        w.loader.broken_loads.add(0)
        for key in names:
            ask(w, key)
        c.check("a stable model that keeps failing stays in its role and is not ready", stable_seen(w) == (False, "ejected", [0.0]))
        deploy_next_canary(w)
        w.api.refresh()
        body = w.api.health().body[HAI]
        c.check("a deployment that keeps that stable version loads it again", (body["stable"], body["candidate"]) == (PRODUCTION, "5") and w.api.ready())
        c.check("every request is then answered", {ask(w, key).status for key in names} == {200})
        c.check("the failed instance and the old canary are released once each", released_once(w, [0, 1]))


class Pauses:
    """Feature reads that first run ``during``, once: what happens while a request is under way, after it chose its model and before it predicts."""

    def __init__(self) -> None:
        self.during: Callable[[], object] | None = None

    def wrap(self, inner: Callable[..., Any]) -> Callable[..., Any]:
        def read(references: list[str], key: str) -> Any:
            during, self.during = self.during, None
            if during is not None:
                during()
            return inner(references, key)

        return read


@contextlib.contextmanager
def during_load(w: World, position: int, call: Callable[[], object]) -> Iterator[None]:
    """Run ``call`` while the loader works on the load at ``position`` of its attempts."""
    load = w.loader.load

    def loading(hai_type: str, version: str) -> service.LoadedModel:
        if len(w.loader.attempts) == position:
            call()
        return load(hai_type, version)

    with mock.patch.object(w.loader, "load", loading):
        yield


def routed_keys(w: World, kind: str) -> list[str]:
    """The hospital-windows of the 40 that the active deployment routes to ``kind`` (``stable`` or ``canary``)."""
    return [key for key in hospital_keys(40) if canary.route(w.api.deployment(HAI), key.split(":")[0], 2022, NOW) == kind]


def stable_seen(w: World) -> tuple[bool, Any, list[float]]:
    """Readiness, the stable model of the health answer and the stable version of the metrics."""
    _, samples = scrape(w.api.metrics.render())
    return w.api.ready(), w.api.health().body[HAI]["stable"], series(samples, "hai_api_served_version", hai_type=HAI, role="stable")


def answered(replies: Sequence[service.Reply]) -> list[tuple[int, Any]]:
    """The status of each reply with the model version, or the error, that it names."""
    return [(reply.status, reply.body.get("model_version", reply.body.get("error"))) for reply in replies]


def case_interrupted_load_releases_its_pass(c: Checker) -> None:
    """A load that ends its pass by an exception that is no failure of a model leaves no model that the pass loaded before, and releases none that serves."""

    def interrupt(error: BaseException) -> None:
        raise planned(error)

    for error in (SystemExit(7), KeyboardInterrupt()):
        kind = type(error).__name__
        with world(deployment=False) as w:
            for deployment_id, stable, loaded, freed, serves in ((RUN_1, PRODUCTION, 1, [0], None), (RUN_3, "5", 3, [0, 2], (RUN_2, PRODUCTION))):
                if serves is not None:
                    deploy_versions(w.store, RUN_2)
                    w.api.refresh()
                deploy_versions(w.store, deployment_id, stable, CANDIDATE)
                ended = ""
                with during_load(w, len(w.loader.attempts) + 1, partial(interrupt, error)):
                    try:
                        w.api.refresh()
                    except (SystemExit, KeyboardInterrupt) as raised:
                        ended = type(raised).__name__
                c.check(f"the {kind} of the second load ends the pass over version {stable}", ended == kind and len(w.loader.loaded) == loaded)
                c.check(f"version {stable} is then released once ({w.loader.released})", released_once(w, freed))
                health = w.api.health().body[HAI]
                c.check(
                    f"what served before still serves ({health})",
                    (health["deployment_id"], health["stable"]) == (serves if serves is not None else (None, None)),
                )
            w.api.refresh()
            c.check("the next pass takes the deployment", w.api.health().body[HAI] == {"deployment_id": RUN_3, "stable": "5", "candidate": CANDIDATE})
            c.check("and releases the old model once", released_once(w, [0, 1, 2]))


def case_request_that_ends_after_a_promotion(c: Checker) -> None:
    """A canary request that ends after its model became the stable one still counts for that model. Its failure is the third in a row, so readiness, the
    health answer and the metrics tell that the stable model does not answer, and the next pass loads the version again."""
    pauses = Pauses()
    seen: dict[str, Any] = {}
    with world(count=40, percent=50, wrap=pauses.wrap) as w:
        keys_ = routed_keys(w, "canary")
        w.loader.broken_loads.add(1)
        c.check("two requests of the failing canary fall back", answered([ask(w, key) for key in keys_[:2]]) == [(200, PRODUCTION)] * 2)
        c.check("two failures leave the canary in its role", w.api.health().body[HAI]["candidate"] == CANDIDATE)

        def promote() -> None:
            deploy_versions(w.store, RUN_2, stable=CANDIDATE)
            w.api.refresh()
            seen["promoted"] = (w.api.health().body[HAI]["deployment_id"], stable_seen(w), list(w.loader.loaded), list(w.loader.released))

        pauses.during = promote
        replies = answers_within([partial(ask, w, keys_[2])])
        c.check(
            f"the promotion keeps the canary's instance and releases nothing while the third request reads its features ({seen.get('promoted')})",
            seen.get("promoted") == (RUN_2, (True, CANDIDATE, [float(CANDIDATE)]), [PRODUCTION, CANDIDATE], []),
        )
        c.check("that request is answered by the stable model of its own deployment", answered(replies) == [(200, PRODUCTION)])
        found = stable_seen(w)
        c.check(f"its failure counts for the instance that is now the stable model ({found})", found == (False, "ejected", [0.0]))
        c.check("the old stable model is released once, after that request", released_once(w, [0]) and not w.loader.asked_late)
        c.check("the stable model is asked until a pass replaces it", answered([ask(w, keys_[3])]) == [(503, "model_unavailable")])
        w.api.refresh()
        found = stable_seen(w)
        c.check(f"the next pass loads the version again ({found})", w.loader.loaded == [PRODUCTION, CANDIDATE, CANDIDATE] and found == (True, CANDIDATE, [4.0]))
        c.check("every request is then answered by the new instance", set(answered([ask(w, key) for key in hospital_keys(40)])) == {(200, CANDIDATE)})
        c.check("the instance that failed is released once and is never asked again", released_once(w, [0, 1]) and not w.loader.asked_late)


class LockWithCalls:
    """The lock of a service with a call before each time that it is taken and after each time that it is given back: what another thread does between two
    steps of a pass."""

    def __init__(self, lock: Any, crashes: Crashes, before: Callable[[], object] = lambda: None, after: Callable[[], object] = lambda: None) -> None:
        self.lock = lock
        self.before, self.after = crashes.guard(before), crashes.guard(after)

    def __enter__(self) -> None:
        self.before()
        self.lock.acquire()

    def __exit__(self, *error: object) -> None:
        self.lock.release()
        self.after()


def case_release_after_the_last_prediction(c: Checker) -> None:
    """A model that the next deployment drops is released when the last request that began under the old deployment has ended, and once."""
    pauses = Pauses()
    seen: dict[str, Any] = {}
    with world(count=40, percent=50, wrap=pauses.wrap) as w:
        canary_key, stable_key = routed_keys(w, "canary")[0], routed_keys(w, "stable")[0]

        def switch() -> None:
            deploy_versions(w.store, RUN_2, stable="5")
            w.api.refresh()
            seen["switched"] = (w.api.health().body[HAI]["stable"], list(w.loader.released))

        def second_request() -> None:
            pauses.during = switch
            seen["second"] = answered([ask(w, stable_key)]) + [list(w.loader.released)]

        pauses.during = second_request
        first = answers_within([partial(ask, w, canary_key)])
        c.check(
            f"the next deployment serves and releases nothing while two requests of the old one are under way ({seen.get('switched')})",
            seen.get("switched") == ("5", []),
        )
        c.check("the request that ends first predicts with its own stable model and releases nothing", seen.get("second") == [(200, PRODUCTION), []])
        c.check("the request that ends last predicts with its own canary model", answered(first) == [(200, CANDIDATE)])
        c.check(f"both old models are released once, after that prediction ({w.loader.released})", released_once(w, [0, 1]) and not w.loader.asked_late)
        c.check("a later request is answered by the new model", answered([ask(w, canary_key)]) == [(200, "5")] and not w.loader.asked_late)
    with world(count=40, percent=50) as w:
        deploy_versions(w.store, RUN_2, stable="5")
        w.api.refresh()
        c.check("with no request under way the pass itself releases both old models", released_once(w, [0, 1]))
    gate, reading = threading.Event(), threading.Event()

    def held(inner: Callable[..., Any]) -> Callable[..., Any]:
        def read(references: list[str], key: str) -> Any:
            reading.set()
            gate.wait(GATE_SECONDS)
            return inner(references, key)

        return read

    with world(count=40, percent=50, wrap=held) as w:
        request = in_thread(partial(ask, w, routed_keys(w, "canary")[0]), "request_of_the_old_deployment")
        c.check("a request of the old deployment reads its features", reading.wait(START_DEADLINE))
        ended: list[bool] = []

        def end_the_request(w: World = w, request: threading.Thread = request) -> None:
            if not ended and threading.current_thread() is not request and w.api.deployment(HAI).deployment_id == RUN_2:
                ended.append(False)
                gate.set()
                request.join(START_DEADLINE)
                ended[0] = not request.is_alive()

        deploy_versions(w.store, RUN_2, stable="5")
        with mock.patch.object(w.api, "_lock", LockWithCalls(w.api._lock, w.crashes, after=end_the_request)):
            w.api.refresh()
        gate.set()
        request.join(START_DEADLINE)
        c.check("the request ends just after the switch, before the pass releases what the switch left", ended == [True])
        c.check(f"each old model is still released once ({w.loader.released})", released_once(w, [0, 1]) and not w.loader.asked_late)


def case_stable_model_that_fails_after_the_switch(c: Checker) -> None:
    """A stable model that fails three requests in a row after its deployment was taken is told as it is (not ready, version 0), is asked until the next pass
    and is loaded again by that pass. A version that does not load again is ``failed`` until a later pass loads it."""
    names = hospital_keys(40)
    for loads_again in (True, False):
        with world(count=40, percent=50) as w:
            deploy_versions(w.store, RUN_2, stable=CANDIDATE)
            w.api.refresh()
            c.check("the promotion keeps the instance of the canary", w.loader.loaded == [PRODUCTION, CANDIDATE] and stable_seen(w) == (True, CANDIDATE, [4.0]))
            w.loader.broken_loads.add(1)
            c.check("two failures change nothing", answered([ask(w, key) for key in names[:2]]) == [(503, "model_unavailable")] * 2 and w.api.ready())
            w.loader.broken_loads.clear()
            c.check("an answer ends the row of failures", answered([ask(w, names[2])]) == [(200, CANDIDATE)])
            w.loader.broken_loads.add(1)
            c.check("so two more leave it ready", answered([ask(w, key) for key in names[3:5]]) == [(503, "model_unavailable")] * 2 and w.api.ready())
            ask(w, names[5])
            found = stable_seen(w)
            c.check(f"the third failure in a row is told by readiness, health and the metrics ({found})", found == (False, "ejected", [0.0]))
            asked = len(w.loader.asked)
            c.check("the model is still asked", answered([ask(w, names[6])]) == [(503, "model_unavailable")] and len(w.loader.asked) == asked + 1)
            if not loads_again:
                w.loader.unloadable.add(CANDIDATE)
            w.api.refresh()
            found, body = stable_seen(w), w.api.health().body[HAI]
            if loads_again:
                c.check(f"the next pass loads the version again ({found})", found == (True, CANDIDATE, [4.0]))
            else:
                c.check(f"a version that does not load again is failed ({found})", found == (False, "failed", [0.0]) and body.get("reason") == "RuntimeError")
                asked = len(w.loader.asked)
                c.check("and no model is asked", answered([ask(w, names[7])]) == [(503, "model_unavailable")] and len(w.loader.asked) == asked)
                w.loader.unloadable.clear()
                w.api.refresh()
                c.check("a later pass loads it", stable_seen(w) == (True, CANDIDATE, [4.0]))
            c.check("every request is answered by the new instance", set(answered([ask(w, key) for key in names])) == {(200, CANDIDATE)})
            c.check("both instances that left were released once and never asked again", released_once(w, [0, 1]) and not w.loader.asked_late)
            loads = len(w.loader.attempts)
            w.api.refresh()
            c.check("a pass over a deployment whose models answer loads nothing", len(w.loader.attempts) == loads)
    with world(count=40, percent=50) as w:
        w.loader.broken_loads.add(0)
        for key in routed_keys(w, "stable")[:3]:
            ask(w, key)
        c.check(
            "a stable model at the failure limit leaves its canary serving",
            w.api.health().body[HAI] | {"deployment_id": 0} == {"deployment_id": 0, "stable": "ejected", "candidate": CANDIDATE},
        )
        w.loader.broken_loads.clear()
        c.check("one answer of that model makes the API ready again", answered([ask(w, routed_keys(w, "stable")[3])]) == [(200, PRODUCTION)] and w.api.ready())
        w.api.refresh()
        c.check("and no pass loads it again", w.loader.loaded == [PRODUCTION, CANDIDATE] and w.loader.released == [])


def canary_seen(w: World) -> tuple[Any, Any, list[float]]:
    """The stable and the candidate model of the health answer and the candidate version of the metrics."""
    body = w.api.health().body[HAI]
    return body["stable"], body["candidate"], series(scrape(w.api.metrics.render())[1], "hai_api_served_version", hai_type=HAI, role="candidate")


def fail_three_times(w: World, kind: str, number: int) -> None:
    """Break the model of the load at position ``number`` for good and let three requests that the deployment routes to ``kind`` ask it."""
    w.loader.broken_loads.add(number)
    answers_within([partial(ask, w, key) for key in routed_keys(w, kind)[:3]])


@contextlib.contextmanager
def after_loads(w: World, count: int, call: Callable[[], object]) -> Iterator[list[bool]]:
    """Run ``call`` once in the pass of this thread, just before it takes the lock of the service with ``count`` loads done: after the load, before the switch.
    The list that it gives holds one item once the call ran."""
    owner, ran = threading.current_thread(), list[bool]()

    def before() -> None:
        if not ran and threading.current_thread() is owner and len(w.loader.loaded) == count:
            ran.append(True)
            call()

    with mock.patch.object(w.api, "_lock", LockWithCalls(w.api._lock, w.crashes, before=before)):
        yield ran


def check_stays_ejected(c: Checker, w: World, label: str, asked: int = 3) -> None:
    """The deployment serves its stable version alone, its canary (the load at position 1) stays out over later requests and passes, and nothing loads it."""
    found = canary_seen(w)
    c.check(f"{label}: health and the metrics show the canary as ejected ({found})", found == (PRODUCTION, "ejected", [0.0]))
    replies = [ask(w, key) for key in routed_keys(w, "canary")]
    c.check(
        f"{label}: every canary request falls back to the stable model ({sorted(set(answered(replies)))})",
        {(reply.status, reply.body.get("model_version"), reply.body.get("fallback")) for reply in replies} == {(200, PRODUCTION, True)},
    )
    loads = list(w.loader.attempts)
    w.api.refresh()
    c.check(f"{label}: the next pass loads nothing and leaves the canary out", w.loader.attempts == loads and canary_seen(w) == found)
    c.check(f"{label}: the ejected model was asked {asked} times and no more", [number for number, _ in w.loader.asked].count(1) == asked)
    c.check(f"{label}: no released model was asked", not w.loader.asked_late)


def case_ejection_while_the_stable_model_is_replaced(c: Checker) -> None:
    """A canary that reaches the failure limit while a pass replaces the stable model of the same deployment stays out until the next deployment, whether the
    pass had already chosen it or not, and also when the canary was ejected first. No pass loads it again."""
    replaced = [PRODUCTION, CANDIDATE, PRODUCTION]
    with world(count=40, percent=50) as w:
        fail_three_times(w, "stable", 0)
        c.check("the stable model is at the failure limit and the canary serves", canary_seen(w) == ("ejected", CANDIDATE, [4.0]))
        during: list[Any] = []

        def eject(w: World = w) -> None:
            fail_three_times(w, "canary", 1)
            during.append(canary_seen(w)[:2])

        with during_load(w, 2, eject):
            w.api.refresh()
        c.check(f"both are ejected while the replacement of the stable model loads ({during})", during == [("ejected", "ejected")])
        c.check(f"the pass loads the stable version again and not the ejected canary ({w.loader.loaded})", w.loader.loaded == replaced)
        check_stays_ejected(c, w, "ejected during the load")
        c.check("the two models that left are released once each", released_once(w, [0, 1]))
    with world(count=40, percent=50) as w:
        fail_three_times(w, "stable", 0)
        with after_loads(w, 3, partial(fail_three_times, w, "canary", 1)) as ran:
            w.api.refresh()
        c.check("the canary is ejected between the load of the stable model and the switch", ran == [True])
        c.check(f"the pass does not load the ejected canary again ({w.loader.loaded})", w.loader.loaded == replaced)
        check_stays_ejected(c, w, "ejected before the switch")
        c.check("the two models that left are released once each", released_once(w, [0, 1]))
    with world(count=40, percent=50) as w:
        fail_three_times(w, "canary", 1)
        fail_three_times(w, "stable", 0)
        w.api.refresh()
        c.check(f"a pass after both failed replaces the stable model alone ({w.loader.loaded})", w.loader.loaded == replaced)
        check_stays_ejected(c, w, "ejected before the pass")
        c.check("the two models that left are released once each", released_once(w, [0, 1]))


def case_ejection_belongs_to_its_deployment(c: Checker) -> None:
    """An ejection ends with its deployment and holds for that deployment alone: the next deployment loads the same candidate version again and asks it, a
    second ejection there holds as well, the same deployment read again under another token keeps its ejection, and another HAI type has its own."""
    with world(count=40, percent=50) as w:
        fail_three_times(w, "stable", 0)
        with during_load(w, 2, partial(fail_three_times, w, "canary", 1)):
            w.api.refresh()
        check_stays_ejected(c, w, "the first deployment")
        path = w.store.root / "active" / f"{HAI}.json"
        token = manifests.token_of(path.read_bytes())
        path.write_text(json.dumps(json.loads(path.read_text()), indent=1))
        c.check("the record of the same deployment has another token", manifests.token_of(path.read_bytes()) != token)
        w.api.refresh()
        check_stays_ejected(c, w, "the same deployment under another token")
        deploy_versions(w.store, RUN_2, candidate=CANDIDATE)
        w.api.refresh()
        c.check("the next deployment loads the same candidate version again", w.loader.loaded == [PRODUCTION, CANDIDATE, PRODUCTION, CANDIDATE])
        c.check("and serves it", canary_seen(w) == (PRODUCTION, CANDIDATE, [4.0]))
        c.check("its canary requests are answered by it", set(answered([ask(w, key) for key in routed_keys(w, "canary")])) == {(200, CANDIDATE)})
        fail_three_times(w, "stable", 2)
        with during_load(w, 4, partial(fail_three_times, w, "canary", 3)):
            w.api.refresh()
        w.api.refresh()
        found = canary_seen(w)
        c.check(f"an ejection during a replacement holds in that deployment too ({found})", found == (PRODUCTION, "ejected", [0.0]))
        c.check("each model that left is released once", released_once(w, [0, 1, 2, 3]) and len(w.loader.attempts) == 5 and not w.loader.asked_late)
    with world(count=40, percent=50) as w:
        deploy_versions(w.store, RUN_2, stable="5", candidate=CANDIDATE)
        with during_load(w, 2, partial(fail_three_times, w, "canary", 1)):
            w.api.refresh()
        found = canary_seen(w)
        c.check(f"an ejection while the next deployment loads does not reach that deployment ({found})", found == ("5", CANDIDATE, [4.0]))
        c.check("which loaded the version again", w.loader.loaded == [PRODUCTION, CANDIDATE, "5", CANDIDATE] and released_once(w, [0, 1]))
    with world(count=40) as w:
        types = (HAI, "HAI_2")
        with startup_world(types, Loader(), read_marker=online_cases.markers(w.server), read_features=online_cases.reader(w.server)) as s:
            s.loader.broken_loads.add(1)
            for key in hospital_keys(40):
                s.api.predict(KEY_A, None, {"hai_type": HAI, "ccn": key[:6], "window_year": 2022})
            s.api.refresh()
            shown = {hai_type: (s.api.deployment(hai_type).deployment_id, s.api.health().body[hai_type]["candidate"]) for hai_type in types}
            c.check(
                f"another type whose deployment has the same id and candidate keeps its canary ({shown})",
                shown == {HAI: (RUN_1, "ejected"), "HAI_2": (RUN_1, CANDIDATE)},
            )


class Draws:
    """Repeatable draws of one seed: the SHA-256 hash of the seed and of the number of the draw."""

    def __init__(self, seed: int) -> None:
        self.seed, self.count = seed, 0

    def below(self, bound: int) -> int:
        """A whole number from 0 up to, but not including, ``bound``."""
        self.count += 1
        return int.from_bytes(hashlib.sha256(f"{self.seed}:{self.count}".encode()).digest()[:8], "big") % bound

    def pick[Item](self, items: Sequence[Item]) -> Item:
        return items[self.below(len(items))]


LIFECYCLE_ORDERS = 450
LIFECYCLE_STEPS = 30
LIFECYCLE_SECONDS = 20.0
LIFECYCLE_BROKEN = 3  # the orders that may break a rule before the case ends, so a defect that makes requests wait costs a minute at most
FAILURE_LIMIT = 3


class Lifecycle:
    """One random order of deployments, refresh passes, requests and model failures over one service. Steps also run while a request reads its features, while
    a model predicts and while a model loads, so requests end after passes. ``broken`` names each rule that did not hold."""

    def __init__(self, seed: int, w: World, pauses: Pauses) -> None:
        self.draws, self.w, self.pauses = Draws(seed), w, pauses
        self.broken: list[str] = []
        self.under_way = 0  # requests that have begun and not ended
        self.in_pass = False
        self.passes, self.deploys, self.counted, self.begun = 0, 0, 0, 0
        self.row: dict[int, int] = {}  # failures in a row of each load
        self.limit_since: dict[int, int] = {}  # the loads at the failure limit, with the number of passes that had begun by then
        self.out: set[int] = set()  # the loads that were at the limit before a pass began that has ended since
        self.ejected: dict[str, str | None] = {}  # the canary version that each deployment ejected, by deployment id
        self.taking = ""  # the id of the deployment that the pass under way takes
        self.seen = {
            "request over a pass": 0,
            "limit": 0,
            "request in a load": 0,
            "answer": 0,
            "ejection in a load": 0,
        }

    def run(self) -> None:
        self.w.loader.during = self.predicting
        for _ in range(LIFECYCLE_STEPS):
            self.step()
        self.check()

    def predicting(self) -> None:
        if self.draws.below(3) == 0:
            self.step()

    def step(self) -> None:
        if self.broken:
            return
        steps = [self.request] * 5 + [self.fail] * 4 + [self.deploy] * 2 + [self.unloadable]
        steps += [self.wear_out] * 14 if self.in_pass else [self.refresh] * 4 + [self.wear_out] * 2 + [self.replace_stable] * 5
        self.draws.pick(steps)()
        self.check()

    def loading(self, load: Callable[..., service.LoadedModel]) -> Callable[..., service.LoadedModel]:
        def run(hai_type: str, version: str) -> service.LoadedModel:
            if self.ejected.get(self.taking) == version:
                self.broken.append("a pass loaded the ejected canary of its deployment")
            for _ in range(self.draws.below(3)):
                self.step()
            return load(hai_type, version)

        return run

    def request(self, key: str | None = None) -> None:
        """Ask for the hospital-window ``key``, or for a drawn one with up to two steps while it reads its features."""
        if self.under_way >= 3:
            return
        steps, passes = 0 if key else self.draws.below(3), self.passes
        key = key or self.draws.pick(hospital_keys(40))
        out = self.w.api.deployment(HAI).deployment_id in self.ejected

        def during() -> None:
            for _ in range(steps):
                self.step()

        self.pauses.during = during
        self.under_way += 1
        try:
            if self.in_pass:
                self.seen["request in a load"] += 1
                replies = answers_within([partial(ask, self.w, key)])
            else:
                replies = [ask(self.w, key)]
        finally:
            self.under_way -= 1
            self.pauses.during = None
        self.seen["request over a pass"] += self.passes > passes
        self.seen["answer"] += [reply.status for reply in replies] == [200]
        if not replies:
            self.broken.append("a request waited for a model load")
        elif replies[0].status not in (200, 503):
            self.broken.append(f"a request was answered with {replies[0].status}")
        elif out and replies[0].body.get("served_by") == "canary":
            self.broken.append("an ejected canary answered a request")

    def refresh(self) -> None:
        self.in_pass, self.passes = True, self.passes + 1
        stored, before = self.w.store.read_active(HAI), self.w.api.deployment(HAI).deployment_id
        self.taking = canary.Deployment.parse(stored.body).deployment_id if stored is not None else ""
        try:
            self.w.api.refresh()
        finally:
            self.in_pass = False
        body = self.w.api.health().body[HAI]
        if body["deployment_id"] != before and body["candidate"] == "ejected":
            self.broken.append("a new deployment began with an ejected canary")
        self.check()
        self.out |= {number for number, since in self.limit_since.items() if since < self.passes}

    def fail(self) -> None:
        number = self.draws.below(len(self.w.loader.loaded))
        if self.draws.below(10) < 7:
            self.w.loader.broken_loads.add(number)
        else:
            self.w.loader.broken_loads.discard(number)

    def replace_stable(self) -> None:
        """A pass that finds the stable model at the failure limit."""
        self.wear_out("stable")
        self.refresh()

    def wear_out(self, role: str | None = None) -> None:
        """Break the oldest model in use of the role's version for good and send as many requests to that role as the failure limit."""
        kind, deployment, loader = role or self.draws.pick(("stable", "canary", "canary")), self.w.api.deployment(HAI), self.w.loader
        version = deployment.stable_version if kind == "stable" else deployment.candidate_version
        used = [number for number, model in enumerate(loader.given) if model.version == version and all(model is not gone for gone in loader.returned)]
        if used:
            loader.broken_loads.add(used[0])
            for key in routed_keys(self.w, kind)[:FAILURE_LIMIT]:
                self.request(key)

    def unloadable(self) -> None:
        self.w.loader.unloadable ^= {self.draws.pick((PRODUCTION, CANDIDATE, "5"))}

    def deploy(self) -> None:
        stable = self.draws.pick((PRODUCTION, CANDIDATE, "5"))
        candidate = self.draws.pick([version for version in (PRODUCTION, CANDIDATE, "5") if version != stable])
        self.deploys += 1
        with contextlib.suppress(deploy.DeployRefused):
            deploy_versions(self.w.store, f"serving_{self.deploys:08x}", stable, candidate if self.draws.below(10) < 6 else None)

    def check(self) -> None:
        """Count the predictions made since the last check and name the rules that they, the releases or the ejections broke."""
        loader, body, deployment = self.w.loader, self.w.api.health().body[HAI], self.w.api.deployment(HAI)
        if body["candidate"] != "ejected" and deployment.deployment_id in self.ejected:
            self.broken.append("an ejected canary came back without a new deployment")
        elif body["candidate"] == "ejected" and deployment.deployment_id not in self.ejected:
            self.ejected[deployment.deployment_id] = deployment.candidate_version
            self.seen["ejection in a load"] += self.in_pass and self.taking == deployment.deployment_id
        if self.out.intersection(loader.began[self.begun :]):
            self.broken.append("a model at the failure limit was asked after the next pass")
        self.begun = len(loader.began)
        for number, failed in loader.asked[self.counted :]:
            self.row[number] = self.row.get(number, 0) + 1 if failed else 0
            if self.row[number] == FAILURE_LIMIT:
                self.limit_since[number] = self.passes
                self.seen["limit"] += 1
            elif not failed:
                self.limit_since.pop(number, None)
        self.counted = len(loader.asked)
        if loader.asked_late:
            self.broken.append("a released model predicted")
        if len(set(map(id, loader.returned))) != len(loader.returned):
            self.broken.append("a model was released twice")
        if self.under_way or self.in_pass or self.broken:
            return
        serving = [] if body["stable"] == "failed" else [deployment.stable_version]
        serving += [] if body["candidate"] in (None, "failed", "ejected") else [body["candidate"]]
        kept = sorted(model.version for model in loader.given if all(model is not gone for gone in loader.returned))
        if kept != sorted(serving):
            self.broken.append(f"with no request and no pass under way the models not released are {kept}, and the deployment serves {sorted(serving)}")


def lifecycle_order(seed: int) -> tuple[list[str], dict[str, int]]:
    """Run one random order and return the rules that it broke and how often it met each hard moment."""
    pauses = Pauses()
    with world(count=40, percent=50, wrap=pauses.wrap) as w:
        order = Lifecycle(seed, w, pauses)
        with mock.patch.object(w.loader, "load", order.loading(w.loader.load)):
            worker = in_thread(order.run, f"lifecycle_order_seed_{seed}")
            worker.join(LIFECYCLE_SECONDS)
        if worker.is_alive():
            return ["a step did not end, so a pass or a request waits"], order.seen
        return order.broken, order.seen | {"load": len(w.loader.loaded), "release": len(w.loader.returned)}


def case_lifecycle_in_random_order(c: Checker) -> None:
    """Deployments, refresh passes, requests and model failures in 450 random orders keep the rules of a loaded model: it is released once, never while a
    request uses it or a deployment serves it; one at the failure limit is asked no more after the next pass; an ejected canary stays out, unloaded and
    unasked, until the next deployment, which begins without an ejection; and no request waits for a load."""
    broken: list[tuple[int, str]] = []
    seen: dict[str, int] = {}
    for seed in range(LIFECYCLE_ORDERS):
        found, met = lifecycle_order(seed)
        broken += [(seed, rule) for rule in found[:1]]
        seen = {name: seen.get(name, 0) + count for name, count in met.items()}
        if len(broken) == LIFECYCLE_BROKEN:
            break
    c.check(f"every order keeps the rules (the first orders that broke one, by seed: {broken})", not broken)
    if not broken:
        c.check(f"the orders hold the hard moments often ({seen})", all(count >= 100 for count in seen.values()))


def case_deployment_metrics(c: Checker) -> None:
    """The model API reports the version of each HAI type that its stable and its candidate model answer with, 0 for a model that answers nothing, and counts
    each refresh that could not read the deployment record."""

    def versions(api: service.ModelService, hai_type: str = HAI) -> tuple[list[float], list[float]]:
        _, samples = scrape(api.metrics.render())
        found = partial(series, samples, "hai_api_served_version", hai_type=hai_type)
        return found(role="stable"), found(role="candidate")

    def failures(api: service.ModelService, hai_type: str = HAI) -> list[float]:
        return series(scrape(api.metrics.render())[1], "hai_api_deployment_refresh_failures_total", hai_type=hai_type)

    with world() as w:
        c.check("a canary deployment shows the stable and the candidate version", versions(w.api) == ([float(PRODUCTION)], [float(CANDIDATE)]))
        c.check("a refresh that worked counts no failure, and the counter exists before the first one", failures(w.api) == [0.0])
        with mock.patch.object(w.store, "read_active", side_effect=planned(TimeoutError("synthetic"))):
            w.api.refresh()
            w.api.refresh()
        c.check("each refresh that cannot read the record is counted", failures(w.api) == [2.0])
        c.check("and the version that keeps serving is still reported", versions(w.api) == ([float(PRODUCTION)], [float(CANDIDATE)]))
        w.wall.now += TTL_HOURS * 3600
        c.check("a candidate past its expiry shows 0 at the next scrape", versions(w.api) == ([float(PRODUCTION)], [0.0]))
    with world(percent=50) as w:
        w.loader.broken.add(CANDIDATE)
        for key in hospital_keys(40):
            ask(w, key)
        for key in online_cases.KEYS * 8:
            ask(w, key)
        ejected = w.api.health().body[HAI]["candidate"] == "ejected"
        c.check("an ejected candidate shows 0 at the next scrape", ejected and versions(w.api) == ([float(PRODUCTION)], [0.0]))
    with startup_world((HAI, "HAI_2"), Loader(), canary=False) as s:
        c.check("a deployment without a candidate shows no candidate", versions(s.api) == ([float(PRODUCTION)], []))
        s.loader.unloadable.add("5")
        publish(s, HAI, stable="5", deployment_id=RUN_2)
        s.api.refresh()
        c.check("a new stable version that did not load answers nothing and shows 0", versions(s.api) == ([0.0], []))
        c.check("and the other type keeps its version", versions(s.api, "HAI_2") == ([float(PRODUCTION)], []))
        s.loader.unloadable.clear()
        s.api.refresh()
        c.check("the version is reported once it loads", versions(s.api) == ([5.0], []))
    with startup_world((HAI,), Loader(), deployed=False) as s:
        c.check("a served type with no deployment shows 0", versions(s.api) == ([0.0], []))
    with startup_world((HAI, "HAI_2"), Loader(), deployed=False, defer_first_load=True) as s:
        real = s.store.read_active

        def unreadable(hai_type: str) -> Any:
            if hai_type == "HAI_2":
                raise planned(TimeoutError("synthetic read timeout"))
            return real(hai_type)

        publish(s, HAI, canary=True)
        publish(s, "HAI_2")
        with mock.patch.object(s.store, "read_active", unreadable):
            s.api.refresh()
        c.check("one type is loaded and the API still answers starting", s.loader.loaded != [] and predict_to(s.api).body.get("error") == "starting")
        c.check("no version is reported for the loaded type while the API answers starting", versions(s.api) == ([0.0], [0.0]))
        s.api.refresh()
        c.check("the versions are reported once the API is ready", versions(s.api) == ([float(PRODUCTION)], [float(CANDIDATE)]))
    with startup_world((HAI,), Loader(), canary=False, defer_first_load=True) as s:
        c.check("the served type shows 0 before the first refresh", versions(s.api) == ([0.0], []))

    def serve(running: Running) -> None:
        c.check("a running API reports the version it loaded", versions(running.s.api) == ([float(PRODUCTION)], []))
        running.deploy(RUN_2, stable="5")
        running.pass_ends()
        c.check("with no request at all it takes and reports the next deployment", versions(running.s.api) == ([5.0], []))

    c.check("main ends with 0", running_api(serve)["exit"] == 0)


def case_marker_metrics(c: Checker) -> None:
    """The model API reports what its marker reads show (the state of each feature set's online store, when it was materialized, how many entities it holds,
    when the API last read it) and counts each features refusal by one closed reason. A set name and a state are the only labels besides the reason."""

    def unreachable(inner: Any) -> Any:
        def read() -> Mapping[str, str]:
            raise planned(online.OnlineError("Redis failed at marker read (ConnectionError)"))

        return read

    with world() as w:
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        marker = w.server.marker()
        c.check("a ready marker shows its state as 1 and no other state", series(samples, "hai_api_marker_state", feature_set="single", state="ready") == [1.0])
        c.check(
            "the states that are not current are 0",
            all(value == 0.0 for value in series(samples, "hai_api_marker_state", feature_set="single", state="loading")),
        )
        c.check(
            "the materialization time is the marker's",
            series(samples, "hai_api_marker_materialized_timestamp_seconds", feature_set="single")
            == [datetime.fromisoformat(marker["materialized_at"]).timestamp()],
        )
        c.check("the entity count is the marker's", series(samples, "hai_api_marker_entities", feature_set="single") == [float(marker["entity_count"])])
        c.check("the read time is the service clock's", series(samples, "hai_api_marker_read_timestamp_seconds", feature_set="single") == [w.wall.now])
        c.check("a request that was served counts no refusal", not series(samples, "hai_api_feature_refusals_total"))
        ask(w, "ZZZ999:2022")
        _, samples = scrape(w.api.metrics.render())
        c.check(
            "an unknown hospital-window is a refusal of its own reason",
            series(samples, "hai_api_feature_refusals_total", reason="hospital_window_not_found") == [1.0],
        )
        w.server.write_hash(online.CONTROL_DB, online.MARKER_KEY, {"state": "loading"})
        ask(w)
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        c.check("a loading marker is the current state", series(samples, "hai_api_marker_state", feature_set="single", state="loading") == [1.0])
        c.check("and the ready state is 0 again", series(samples, "hai_api_marker_state", feature_set="single", state="ready") == [0.0])
        c.check("each refused request counts its reason", series(samples, "hai_api_feature_refusals_total", reason="marker_loading") == [2.0])
        w.server.restart()
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        c.check("a store with no marker is the absent state", series(samples, "hai_api_marker_state", feature_set="single", state="absent") == [1.0])
        c.check("and its refusal reason is marker_absent", series(samples, "hai_api_feature_refusals_total", reason="marker_absent") == [1.0])
    with world(wrap_marker=unreachable) as w:
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        c.check("a marker read that raises is the unreadable state", series(samples, "hai_api_marker_state", feature_set="single", state="unreadable") == [1.0])
        c.check("and its refusal reason is marker_read_failed", series(samples, "hai_api_feature_refusals_total", reason="marker_read_failed") == [1.0])
        c.check("an unreadable marker leaves no materialization time", not series(samples, "hai_api_marker_materialized_timestamp_seconds"))
    with world(single=False, sets=("m2",), configure=on_set("m2")) as w:
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        c.check("a model set reports its own marker under its name", series(samples, "hai_api_marker_state", feature_set="m2", state="ready") == [1.0])
        c.check("and the single path reports nothing when it is not read", not series(samples, "hai_api_marker_state", feature_set="single"))
    fresh = metrics.Metrics()
    for number in range(1000):
        fresh.refusal(f"reason-{number}<script>")
        fresh.marker_read(f"set{number}", f"state{number}", 1.0, number, 2.0)
    text = fresh.render()
    _, samples = scrape(text)
    c.check("an unknown reason becomes other and adds one series", series(samples, "hai_api_feature_refusals_total", reason="other") == [1000.0])
    c.check(
        "a set name or state that is not closed adds nothing beyond the bound",
        len({labels.get("feature_set") for _, labels, _ in samples if "feature_set" in labels}) <= metrics.MAX_SETS,
    )
    c.check("the series stay bounded", len(text.splitlines()) < 400)
    c.check("the text holds no key, hospital or load ID", KEY_A not in text and "AAA001" not in text and "load_id" not in text)


def case_metrics(c: Checker) -> None:
    """The /metrics text has the names, types and labels of the monitoring contract, counts every answer, bounds its series and holds no key or hospital."""
    contract = json.loads((ROOT / "data_contracts/serving/metrics.json").read_text())["metrics"]
    with world(rate=600, burst=10) as w:
        w.loader.cost = 0.3
        ask(w)
        ask(w, presented=None)
        ask(w, "ZZZ999:2022")
        ask(w, "AAA:2022")
        w.api.health()
        text = w.api.metrics.render()
        types, samples = scrape(text)
        c.check("the families are exactly the contract's, with its types", types == {name: spec["type"] for name, spec in contract.items()})
        counter = [(labels, value) for sample, labels, value in samples if sample == "hai_api_requests_total"]
        c.check(
            "the counter carries the contract's labels and no other",
            all(set(labels) == set(contract["hai_api_requests_total"]["labels"]) for labels, _ in counter),
        )
        for status, expected in (("200", 1), ("401", 1), ("404", 1), ("422", 1)):
            c.check(
                f"one predict answer with status {status} is counted",
                series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status=status) == [expected],
            )
        c.check("the health answer is counted", series(samples, "hai_api_requests_total", route="/v1/health", method="GET", status="200") == [1])
        buckets = [
            (labels, value) for sample, labels, value in samples if sample == "hai_api_request_duration_seconds_bucket" and labels.get("route") == "/v1/predict"
        ]
        c.check("the histogram buckets carry the route and the bound only", all(set(labels) == {"route", "le"} for labels, _ in buckets))
        ordered = [value for _, value in buckets]
        c.check(
            "the buckets are cumulative and end at +Inf with every predict answer",
            ordered == sorted(ordered) and buckets[-1][0]["le"] == "+Inf" and ordered[-1] == 4,
        )
        c.check(
            "the answer that took 0.3 seconds is above the 0.25 bound and inside the 0.5 bound",
            series(samples, "hai_api_request_duration_seconds_bucket", route="/v1/predict", le="0.25") == [3.0]
            and series(samples, "hai_api_request_duration_seconds_bucket", route="/v1/predict", le="0.5") == [4.0],
        )
        c.check(
            "the sum and the count are the predict answers",
            series(samples, "hai_api_request_duration_seconds_count", route="/v1/predict") == [4.0]
            and abs(series(samples, "hai_api_request_duration_seconds_sum", route="/v1/predict")[0] - 0.3) < 1e-9,
        )
        c.check(
            "a bucket bound sits at one second for the latency alert",
            series(samples, "hai_api_request_duration_seconds_bucket", route="/v1/predict", le="1") == [4.0],
        )
        c.check(
            "only metrics of the contract are emitted",
            {name for name, _, _ in samples if name.startswith("hai_api")}
            <= {
                *contract,
                "hai_api_request_duration_seconds_bucket",
                "hai_api_request_duration_seconds_sum",
                "hai_api_request_duration_seconds_count",
            },
        )
        c.check(
            "the text holds no key, key hash or hospital",
            KEY_A not in text and keys.hash_key(KEY_A) not in text and "AAA001" not in text and "ZZZ999" not in text,
        )
        began = [value for sample, labels, value in samples if sample == "process_start_time_seconds" and not labels]
        c.check("one start time of the process, in seconds of the present clock", len(began) == 1 and 0 <= time.time() - began[0] < 60)
        c.check("two renders of one state are equal and end with a newline", text == w.api.metrics.render() and text.endswith("\n"))
    with world(rate=1, burst=1) as w:
        ask(w)
        ask(w)
        _, samples = scrape(w.api.metrics.render())
        c.check("a rate limited answer is counted as 429", series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="429") == [1])
    with world(limiter=BrokenLimiter(rate_per_minute=60, burst=5, clock=Clock())) as w:
        raised = ""
        try:
            ask(w)
        except RuntimeError as error:
            raised = str(error)
        _, samples = scrape(w.api.metrics.render())
        c.check(
            "an unexpected failure is counted as 500 and still raised",
            raised == "synthetic failure" and series(samples, "hai_api_requests_total", route="/v1/predict", method="POST", status="500") == [1],
        )
    fresh = metrics.Metrics()
    for number in range(1000):
        fresh.observe(metrics.route_label(f"/scan/{number}"), metrics.method_label(f"M{number}"), metrics.status_label(number), 0.001)
    _, samples = scrape(fresh.render())
    c.check(
        "a thousand scanned paths, methods and statuses make a bounded number of series",
        len(samples) <= 60 and series(samples, "hai_api_requests_total", route="other", method="other", status="other") != [],
    )
    c.check(
        "the known routes keep their names",
        [metrics.route_label(path) for path in ("/v1/predict", "/v1/health", "/v1/live", "/metrics", "/v1/predict/")]
        == ["/v1/predict", "/v1/health", "/v1/live", "/metrics", "other"],
    )


class BrokenLimiter(limiter.RateLimiter):
    def check(self, key_id: str) -> float | None:
        raise RuntimeError("synthetic failure")


def rejected(call: Callable[..., object], *arguments: Any) -> bool:
    try:
        call(*arguments)
    except ValueError:
        return True
    return False


CASES: dict[str, tuple[Callable[[Checker], None], str]] = {
    "ok_200": (case_ok, "api"),
    "unauthorized_401": (case_unauthorized, "api key"),
    "rate_limit_429": (case_rate_limit, "rate limit"),
    "validation_and_unknown_hospital": (case_validation_and_unknown_hospital, "api"),
    "missing_feature_503": (case_missing_feature, "feast"),
    "absent_row": (case_absent_row, "feast"),
    "feature_refusals_are_logged": (case_feature_refusals_are_logged, "feast monitoring"),
    "admit_before_body": (case_admit_before_body, "api"),
    "key_tool": (case_key_tool, "api key"),
    "split_deterministic": (case_split, "canary"),
    "version_failure_isolated": (case_version_failure, "canary"),
    "candidate_feature_errors": (case_candidate_feature_errors, "canary"),
    "nonfinite_predictions": (case_nonfinite, "canary"),
    "recovered_model": (case_recovered_model, "canary dependency recovery"),
    "rollback": (case_rollback, "canary deploy"),
    "deploy_idempotent": (case_deploy, "deploy"),
    "deploy_order": (case_deploy_order, "deploy"),
    "deploy_targets_production_now": (case_deploy_targets_production_now, "deploy"),
    "concurrent_deploys": (case_concurrent_deploys, "deploy"),
    "deploy_store_errors": (case_deploy_store_errors, "deploy"),
    "deploy_refusals_are_true": (case_deploy_refusals_are_true, "deploy"),
    "deploy_malformed_store_answers": (case_deploy_malformed_store_answers, "deploy"),
    "deploy_unreadable_records": (case_deploy_unreadable_records, "deploy"),
    "deploy_refusals_say_what_is_known": (case_deploy_refusals_say_what_is_known, "deploy"),
    "deploy_records_belong_to_their_key": (case_deploy_records_belong_to_their_key, "deploy"),
    "deploy_refused_reads": (case_deploy_refused_reads, "deploy"),
    "deploy_verifies_the_active_version": (case_deploy_verifies_the_active_version, "deploy"),
    "canary_expiry": (case_canary_expiry, "deploy"),
    "deploy_expiry": (case_deploy_expiry, "deploy"),
    "manual_run_cannot_renew": (case_manual_run_cannot_renew, "deploy"),
    "canary_upgrade_state": (case_canary_upgrade_state, "deploy compatibility"),
    "canary_retry_identity": (case_canary_retry_identity, "deploy"),
    "expiry_is_not_requestable": (case_expiry_is_not_requestable, "deploy"),
    "chain_rollout": (case_chain_rollout, "deploy"),
    "deploy_job_entry": (case_deploy_job, "deploy aws"),
    "images_and_repositories": (case_images, "deploy aws"),
    "parameter_names_agree": (case_parameter_names, "iam services"),
    "predictions_append": (case_predictions, "iceberg"),
    "sink_late_commit": (case_sink_late_commit, "iceberg"),
    "answer_identity": (case_answer_identity, "iceberg api"),
    "table_follows_the_contract": (case_table_follows_the_contract, "iceberg"),
    "stop_signal": (case_stop_signal, "iceberg api"),
    "stop_while_a_write_hangs": (case_stop_while_a_write_hangs, "iceberg api timeout monitoring"),
    "stop_while_a_write_is_slow": (case_stop_while_a_write_is_slow, "iceberg api timeout"),
    "last_flush_limit": (case_last_flush_limit, "iceberg timeout"),
    "thread_crash_fails_its_case": (case_thread_crash_fails_its_case, "harness"),
    "sink_requests_no_vended_credentials": (case_sink_requests_no_vended_credentials, "iceberg polaris"),
    "sink_names_its_region": (case_sink_names_its_region, "iceberg polaris"),
    "sink_stalled_reply_leaves_no_client": (case_sink_stalled_reply_leaves_no_client, "iceberg polaris timeout"),
    "create_table_requests_no_vended_credentials": (case_create_table_requests_no_vended_credentials, "iceberg polaris"),
    "replay_and_compare": (case_replay_and_compare, "canary compare"),
    "replay_budget": (case_replay_budget, "canary compare"),
    "replay_http_drip": (case_replay_http_drip, "timeout network"),
    "automatic_replay": (case_automatic_replay, "canary compare"),
    "automatic_replay_waits": (case_automatic_replay_waits, "canary compare"),
    "automatic_replay_stops": (case_automatic_replay_stops, "canary compare"),
    "automatic_replay_unreadable_answer": (case_automatic_replay_unreadable_answer, "canary compare network"),
    "previous_record_format": (case_previous_record_format, "deploy compatibility"),
    "liveness_without_a_deployment": (case_liveness_without_a_deployment, "api monitoring"),
    "startup_binds_before_the_load": (case_startup_binds_before_the_load, "api startup"),
    "startup_ceiling_and_fetch_deadlines_compose": (case_startup_ceiling_and_fetch_deadlines_compose, "api startup mlflow loader"),
    "failed_load_log": (case_failed_load_log, "api startup"),
    "startup_failed_load": (case_startup_failed_load, "api startup"),
    "main_binds_before_the_load": (case_main_binds_before_the_load, "api startup"),
    "background_refresh_without_traffic": (case_background_refresh_without_traffic, "api refresh"),
    "background_refresh_never_holds_a_request": (case_background_refresh_never_holds_a_request, "api refresh"),
    "background_refresh_that_fails": (case_background_refresh_that_fails, "api refresh"),
    "background_refresh_stopped_during_a_load": (case_background_refresh_stopped_during_a_load, "api refresh"),
    "background_refresh_stopped_during_a_record_read": (case_background_refresh_stopped_during_a_record_read, "api refresh"),
    "stop_while_a_failure_is_logged": (case_stop_while_a_failure_is_logged, "api refresh monitoring"),
    "stop_while_the_service_lock_is_held": (case_stop_while_the_service_lock_is_held, "api refresh"),
    "stop_while_a_load_failure_blocks_the_log": (case_stop_while_a_load_failure_blocks_the_log, "iceberg api monitoring"),
    "stop_while_the_flusher_blocks_the_log": (case_stop_while_the_flusher_blocks_the_log, "iceberg api monitoring"),
    "stop_while_an_append_library_logs": (case_stop_while_an_append_library_logs, "iceberg api monitoring"),
    "failure_log_holds_no_request": (case_failure_log_holds_no_request, "api monitoring"),
    "startup_lifecycle": (case_startup_lifecycle, "api startup"),
    "startup_manifest_errors": (case_startup_manifest_errors, "api startup"),
    "startup_admitted_prediction_never_waits": (case_startup_admitted_prediction_never_waits, "api startup"),
    "startup_record_deadline_during_load": (case_startup_record_deadline_during_load, "api startup"),
    "startup_readiness_by_type": (case_startup_readiness_by_type, "api startup"),
    "startup_unread_record": (case_startup_unread_record, "api startup"),
    "startup_first_deployments": (case_startup_first_deployments, "api startup refresh"),
    "startup_ready_log_line": (case_startup_ready_log_line, "api startup"),
    "startup_build_and_readiness": (case_startup_build_and_readiness, "api startup"),
    "set_model_served": (case_set_model_served, "feast api"),
    "metrics": (case_metrics, "monitoring"),
    "marker_metrics": (case_marker_metrics, "monitoring feast"),
    "promotion_of_an_ejected_canary": (case_promotion_of_an_ejected_canary, "api deploy"),
    "interrupted_load_releases_its_pass": (case_interrupted_load_releases_its_pass, "api deploy"),
    "request_that_ends_after_a_promotion": (case_request_that_ends_after_a_promotion, "api deploy"),
    "release_after_the_last_prediction": (case_release_after_the_last_prediction, "api deploy"),
    "stable_model_that_fails_after_the_switch": (case_stable_model_that_fails_after_the_switch, "api deploy"),
    "ejection_while_the_stable_model_is_replaced": (case_ejection_while_the_stable_model_is_replaced, "api deploy"),
    "ejection_belongs_to_its_deployment": (case_ejection_belongs_to_its_deployment, "api deploy"),
    "lifecycle_in_random_order": (case_lifecycle_in_random_order, "api deploy"),
    "deployment_metrics": (case_deployment_metrics, "monitoring deploy"),
    "dag_contract": (case_dag, "dag"),
    **loader_cases.CASES,
}
