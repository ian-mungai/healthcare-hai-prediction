"""The writer protocol of the online feature store (design p3c sections 4.2 to 4.5).

Redis (lane B's service ``redis:6379``, nothing persisted, ``noeviction``) holds three databases: 0 stays empty, 1 holds only Feast's entity hashes, 2 holds
the control keys ``hai:fs:lease`` (value: the writer's ``owner_token``) and ``hai:fs:marker`` (a hash: ``state`` ``loading`` or ``ready``, ``load_id``,
``owner_token``, ``feature_run_id``, ``snapshot_set_sha256``, ``feature_schema_sha256``, ``entity_count``, ``materialized_at``, ``feast_version``). The marker
of a model set can also hold ``covers_schema_sha256``: the older schema hashes, joined by commas, whose every column the loaded table still has.
``serves_schema`` is the one rule that says whether loaded rows serve a model.

No counter lives in Redis. ``load_id`` is a UUID4 value the writer makes and ``owner_token`` is a UUID4 value followed by ``:`` and the writer's feature run
(``lease_token``), so a restart, which empties every database, cannot make a new value equal an old one, and a refused writer can name the holder's run. Every
compare-and-act step is one Lua script, run in database 2, with one ``SELECT 1`` inside ``begin_load`` for the flush (design F14; spike S1 confirms on 8.10.1
that the caller's database stays 2).

``writer_lease(environ)`` is what ``feast_job apply`` takes (lease only). ``run_load`` is the full writer of ``feast_job materialize``: lease, memory and
policy guard, head verification, atomic marker-and-flush, Feast materialize, entity-only counts, samples, head verification, token-checked ``publish``, release.
The marker stays ``loading`` or absent after any failure. Messages and the marker carry names, counts and hashes only, never the password or a value.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import re
import sys
import time
import uuid
from collections.abc import Callable, Collection, Iterator, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from scripts.features import publication_reads as reads
from scripts.features.publication_reads import ReadError

FEATURE_DB = 1
CONTROL_DB = 2
SET_DATABASES = {"m1": 3, "m2": 4, "m4": 5}  # one feature database per online model set, so a set's load flushes only its own entities
PORT = 6379
LEASE_KEY = "hai:fs:lease"
MARKER_KEY = "hai:fs:marker"
LEASE_MS = 3_900_000  # longer than the template's default limit of 3,600 s
# The six feature sets of one base run start together and share the one lease, so a writer waits for a held lease, bounded below the job deadline of
# 1,800 s (scripts/features/feast_job.py JOB_SECONDS); the job's own deadline also ends the wait.
LEASE_WAIT_SECONDS = 1200.0
LEASE_POLL_SECONDS = 10.0
# Read at each call, so a case can replace them with a fake clock.
CLOCK: Callable[[], float] = time.monotonic
SLEEP: Callable[[float], None] = time.sleep
SOCKET_TIMEOUT = 5.0
SERVING_TIMEOUT = 1.0
MEMORY_SHARE = 0.60
# Provisional bytes per field (hash field, protobuf value and container overhead) until the first full-width fixture run measures it (case E28).
BYTES_PER_FIELD = 48
SCAN_COUNT = 1000
SAFE_TEXT = re.compile(r"[A-Za-z0-9:_.-]{1,64}")
COVERS_FIELD = "covers_schema_sha256"

# The three compare-and-act scripts. Each runs in database 2 (KEYS[1] is the lease, KEYS[2] the marker). The in-process fake of the cases
# (online_cases.FakeServer) is a line-by-line translation of exactly these sources and is looked up by the exact text.
BEGIN_LOAD = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[2])
redis.call('HSET', KEYS[2], 'state', 'loading', 'load_id', ARGV[2], 'owner_token', ARGV[1], unpack(ARGV, 4))
redis.call('SELECT', ARGV[3])
redis.call('FLUSHDB')
return 1
"""
PUBLISH = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[2], 'load_id') ~= ARGV[2] then return 0 end
redis.call('HSET', KEYS[2], 'state', 'ready', unpack(ARGV, 3))
return 1
"""
RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


class OnlineError(ReadError):
    """A Redis step is refused or fails; the message names the step and the error type, never the password or a value."""


@dataclass(frozen=True)
class Layout:
    """Where one load writes: the feature database it flushes and fills, and the marker that says what that database holds. The lease is shared."""

    feature_db: int = FEATURE_DB
    marker_key: str = MARKER_KEY


DEFAULT_LAYOUT = Layout()


def set_layout(feature_set: str) -> Layout:
    """The layout of an online model set (m1, m2 and m4); any other set has no online database and is refused by name."""
    if feature_set not in SET_DATABASES:
        raise OnlineError(f"set {feature_set!r} has no online database (only {', '.join(SET_DATABASES)} are online)")
    return Layout(SET_DATABASES[feature_set], f"{MARKER_KEY}:{feature_set}")


class RedisClient(Protocol):
    """The part of redis-py's client that this module uses."""

    def set(self, name: str, value: str, *, nx: bool = False, px: int | None = None) -> Any: ...

    def get(self, name: str) -> Any: ...

    def hgetall(self, name: str) -> Mapping[Any, Any]: ...

    def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any: ...

    def dbsize(self) -> int: ...

    def config_get(self, pattern: str) -> Mapping[Any, Any]: ...

    def scan_iter(self, *, count: int | None = None) -> Iterator[Any]: ...


class LoadHooks(Protocol):
    """What the load needs from Feast and the catalog; the cases pass recording stand-ins."""

    def verify_heads(self, moment: str) -> None: ...

    def materialize(self, start: datetime, end: datetime) -> None: ...

    def parse_key(self, key: bytes) -> bool: ...

    def verify_samples(self) -> None: ...


@dataclass(frozen=True)
class LoadPlan:
    """What one load writes and what it must find: the selected publication, the schema digest and the entity and column counts. ``covers`` are the other
    set schemas that the loaded table extends."""

    feature_run_id: str
    snapshot_set_sha256: str
    feature_schema_sha256: str
    entity_count: int
    predictor_columns: int
    window_start: datetime
    window_end: datetime
    feast_version: str
    covers: tuple[str, ...] = ()


@dataclass(frozen=True)
class LoadResult:
    load_id: str
    entity_count: int


def call[T](step: str, action: Callable[[], T]) -> T:
    """Run one Redis call; any failure becomes an OnlineError that names the step and the error type only (no password, no value)."""
    try:
        return action()
    except OnlineError:
        raise
    except Exception as error:
        raise OnlineError(f"Redis failed at {step} ({type(error).__name__})") from None


def no_retry() -> Any:
    """An explicit retry policy of zero retries: redis-py 7.4.1 retries three times by default, which would turn one wait into several (design 4.4, 4.5)."""
    return importlib.import_module("redis.retry").Retry(importlib.import_module("redis.backoff").NoBackoff(), 0)


def connect(environ: Mapping[str, str], database: int, *, timeout: float = SOCKET_TIMEOUT, decode: bool = True) -> RedisClient:
    """A redis-py client for one database of ``FEAST_REDIS_HOST``: password ``REDIS_PASSWORD``, user ``REDIS_USERNAME`` when set, bounded waits."""
    missing = sorted(name for name in ("FEAST_REDIS_HOST", "REDIS_PASSWORD") if not environ.get(name))
    if missing:
        raise OnlineError(f"Redis settings are unset: {', '.join(missing)}")
    # The model API logs in as its own read-only ACL user (REDIS_USERNAME); a job leaves it unset and uses the default user.
    user = {"username": environ["REDIS_USERNAME"]} if environ.get("REDIS_USERNAME") else {}
    client: RedisClient = importlib.import_module("redis").Redis(
        host=environ["FEAST_REDIS_HOST"],
        port=PORT,
        db=database,
        password=environ["REDIS_PASSWORD"],
        **user,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        retry=no_retry(),
        decode_responses=decode,
    )
    return client


@contextlib.contextmanager
def feast_job_redis(environ: Mapping[str, str], *, timeout: float = SOCKET_TIMEOUT, database: int = FEATURE_DB) -> Iterator[None]:
    """Give every Feast Redis online store in this process one client with explicit bounds and zero retries, for the length of the block.

    Feast builds its own client from ``feature_store.yaml`` (5 s timeouts) and redis-py would retry it three times. Feast keeps the client in
    ``RedisOnlineStore._client`` and uses it when it is set (Feast 0.66.0, ``_get_client``), so setting it on the class covers the stores Feast creates itself,
    such as the one inside ``apply_total``.
    """
    store_class = importlib.import_module("feast.infra.online_stores.redis").RedisOnlineStore
    previous = store_class.__dict__.get("_client")
    store_class._client = connect(environ, database, timeout=timeout, decode=False)
    try:
        yield
    finally:
        store_class._client = previous


def safe(value: Any) -> str:
    """A marker value that is shown in a message only when it has the plain form of an ID; otherwise ``unknown``."""
    text = value.decode("ascii", "replace") if isinstance(value, bytes) else str(value)
    return text if SAFE_TEXT.fullmatch(text) else "unknown"


def read_marker(control: RedisClient, marker_key: str = MARKER_KEY) -> dict[str, str]:
    """The marker hash as text; empty when there is none."""
    raw = call("marker read", lambda: control.hgetall(marker_key))
    return {(k.decode() if isinstance(k, bytes) else str(k)): (v.decode() if isinstance(v, bytes) else str(v)) for k, v in raw.items()}


def covered_schemas(marker: Mapping[str, str]) -> frozenset[str]:
    """The older schema hashes that the marker says its load covers; none when it has no such field."""
    return frozenset(name for name in marker.get(COVERS_FIELD, "").split(",") if name)


def serves_schema(wanted: str | None, held: str | None, covered: Collection[str] = ()) -> bool:
    """Whether rows of the schema ``held``, which extend the ``covered`` schemas, serve a model trained on ``wanted``; never a model of no known schema."""
    return wanted is not None and (wanted == held or wanted in covered)


def lease_token(feature_run: str, new_id: Callable[[], str] = lambda: str(uuid.uuid4())) -> str:
    """The lease value of a writer: a new random token and the writer's feature run, so a refused writer can name the run that holds the lease. Every
    compare-and-act script compares the whole value."""
    return f"{new_id()}:{feature_run}"


def lease_holder(control: RedisClient) -> str:
    """The feature run in the current lease value; ``none`` when no lease is held and ``unknown`` when the value names no run in the plain form of an ID."""
    raw = call("lease read", lambda: control.get(LEASE_KEY))
    if raw is None:
        return "none"
    text = raw.decode("ascii", "replace") if isinstance(raw, bytes) else str(raw)
    return safe(text.partition(":")[2]) if ":" in text else "unknown"


def acquire(
    control: RedisClient,
    token: str,
    lease_ms: int = LEASE_MS,
    *,
    lease_wait: float = LEASE_WAIT_SECONDS,
    poll_seconds: float = LEASE_POLL_SECONDS,
    deadline: Callable[[str], None] | None = None,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> None:
    """Take the lease, trying again every ``poll_seconds`` while another writer holds it, for at most ``lease_wait`` seconds; then fail naming the feature
        run of the lease holder. A wait of 0 tries once. No sleep goes past the end of the wait, a writer that wakes after it tries no more, and the job's
        ``deadline`` check runs before the first try and every retry. Like every phase boundary, the wait can end up to one poll after the job deadline (owner
    B, Nov 28 2026)."""
    now = clock if clock is not None else CLOCK
    pause = sleep if sleep is not None else SLEEP
    ends = now() + lease_wait

    def refuse() -> OnlineError:
        waited = f" after waiting {lease_wait:g} s" if lease_wait > 0 else ""
        return OnlineError(f"the writer lease is held by another writer (feature run {lease_holder(control)}){waited}")

    if deadline is not None:
        deadline("the lease")
    while not call("lease acquire", lambda: control.set(LEASE_KEY, token, nx=True, px=lease_ms)):
        left = ends - now()
        if left <= 0:
            raise refuse()
        pause(min(poll_seconds, left))
        if now() > ends:
            raise refuse()
        if deadline is not None:
            deadline("the lease")


def release(control: RedisClient, token: str) -> bool:
    """Delete the lease only if it still equals ``token``; True when this call deleted it."""
    return bool(call("lease release", lambda: control.eval(RELEASE, 1, LEASE_KEY, token)))


@contextlib.contextmanager
def writer_lease(
    environ: MutableMapping[str, str],
    *,
    control: RedisClient | None = None,
    lease_ms: int = LEASE_MS,
    lease_wait: float = LEASE_WAIT_SECONDS,
    deadline: Callable[[str], None] | None = None,
    feature_run: str = "unknown",
) -> Iterator[None]:
    """The lease around ``feast apply``, held under the apply's ``feature_run``: take it, waiting a bounded time (never past the job ``deadline``) while
    another writer holds it, or fail naming the holder's run; release it only if still ours (a failed release is reported)."""
    client = control if control is not None else connect(environ, CONTROL_DB)
    token = lease_token(feature_run)
    acquire(client, token, lease_ms, lease_wait=lease_wait, deadline=deadline)
    try:
        yield
    finally:
        try:
            release(client, token)
        except OnlineError as error:
            sys.stderr.write(f"{error}; the lease expires by itself\n")


def memory_guard(control: RedisClient, plan: LoadPlan, bytes_per_field: int = BYTES_PER_FIELD) -> None:
    """Refuse a policy other than ``noeviction``, no memory limit, or an estimate above 60 % of ``maxmemory`` (design 4.3 item 2)."""
    policy = call("policy read", lambda: control.config_get("maxmemory-policy")).get("maxmemory-policy")
    limit = int(call("maxmemory read", lambda: control.config_get("maxmemory")).get("maxmemory", 0))
    if policy != "noeviction":
        raise OnlineError("the online store policy is not noeviction")
    if limit <= 0:
        raise OnlineError("the online store has no memory limit")
    estimate = plan.entity_count * plan.predictor_columns * bytes_per_field
    if estimate > MEMORY_SHARE * limit:
        raise OnlineError(f"the estimated size ({estimate} bytes for {plan.entity_count} entities) is above 60 % of maxmemory ({limit} bytes)")


def covers_fields(plan: LoadPlan) -> list[str]:
    """The marker field that names the schemas the load covers; none for a load that covers no other schema."""
    return [COVERS_FIELD, ",".join(sorted(plan.covers))] if plan.covers else []


def begin_load(control: RedisClient, token: str, load_id: str, plan: LoadPlan, layout: Layout = DEFAULT_LAYOUT) -> None:
    """Replace the marker (``loading``, new ``load_id``) and flush the layout's feature database in one script, only while this writer holds the lease."""
    extra = ["feature_run_id", plan.feature_run_id, "snapshot_set_sha256", plan.snapshot_set_sha256, "feature_schema_sha256", plan.feature_schema_sha256]
    extra += covers_fields(plan)
    if not call("begin load", lambda: control.eval(BEGIN_LOAD, 2, LEASE_KEY, layout.marker_key, token, load_id, layout.feature_db, *extra)):
        raise OnlineError("the flush was refused: this writer no longer holds the lease")


def publish(control: RedisClient, token: str, load_id: str, plan: LoadPlan, now: datetime, layout: Layout = DEFAULT_LAYOUT) -> None:
    """Set the marker ``ready`` only while this writer holds the lease and the marker still carries this load's ``load_id``."""
    fields = [
        "feature_run_id",
        plan.feature_run_id,
        "snapshot_set_sha256",
        plan.snapshot_set_sha256,
        "feature_schema_sha256",
        plan.feature_schema_sha256,
        "entity_count",
        str(plan.entity_count),
        "materialized_at",
        now.astimezone(UTC).isoformat(),
        "feast_version",
        plan.feast_version,
        *covers_fields(plan),
    ]
    if not call("publish", lambda: control.eval(PUBLISH, 2, LEASE_KEY, layout.marker_key, token, load_id, *fields)):
        raise OnlineError("the publish was refused: the lease or the load is no longer this writer's")


def entity_counts(features: RedisClient, plan: LoadPlan, parse_key: Callable[[bytes], bool], database: int = FEATURE_DB) -> int:
    """Count entity keys in the feature database only (control keys live in database 2); the count must equal the entity count and every key must parse."""
    size = call("entity count", features.dbsize)
    if size != plan.entity_count:
        raise OnlineError(f"database {database} holds {size} keys; the publication has {plan.entity_count} entities")
    keys = call("key scan", lambda: list(features.scan_iter(count=SCAN_COUNT)))
    bad = sum(1 for key in keys if not parse_key(key if isinstance(key, bytes) else str(key).encode()))
    if len(keys) != size or bad:
        raise OnlineError(f"database {database}: {len(keys)} keys scanned, {bad} are not Feast entity keys of the project")
    return size


def run_load(
    control: RedisClient,
    features: RedisClient,
    plan: LoadPlan,
    hooks: LoadHooks,
    *,
    deadline: Callable[[str], None],
    lease_ms: int = LEASE_MS,
    lease_wait: float = LEASE_WAIT_SECONDS,
    new_id: Callable[[], str] = lambda: str(uuid.uuid4()),
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    layout: Layout = DEFAULT_LAYOUT,
) -> LoadResult:
    """The writer protocol of design 4.3, steps 1 to 9. After a failure the marker stays ``loading`` (or absent) and the lease is released if still ours."""
    token, load_id = lease_token(plan.feature_run_id, new_id), new_id()
    acquire(control, token, lease_ms, lease_wait=lease_wait, deadline=deadline)  # checks the deadline at "the lease" before its first try
    try:
        deadline("the memory guard")
        memory_guard(control, plan)
        deadline("the first head check")
        hooks.verify_heads("before the flush")
        deadline("the flush")
        begin_load(control, token, load_id, plan, layout)
        deadline("materialize")
        hooks.materialize(plan.window_start, plan.window_end)
        deadline("the counts")
        count = entity_counts(features, plan, hooks.parse_key, layout.feature_db)
        deadline("the samples")
        hooks.verify_samples()
        deadline("the last head check")
        hooks.verify_heads("after the last write")
        deadline("publish")
        publish(control, token, load_id, plan, now(), layout)
    finally:
        try:
            release(control, token)
        except OnlineError as error:
            sys.stderr.write(f"{error}; the lease expires by itself\n")
    return LoadResult(load_id, count)


def readiness(control: RedisClient, features: RedisClient, catalog: reads.IcebergCatalog, publication: reads.Publication) -> tuple[bool, str]:
    """Whether the online store is ready for ``publication`` (design 4.4 and 3.5).

    The marker is read twice around the other checks and must be ``ready`` with the same ``load_id`` both times, so a restart and a partial reload between
    the reads cannot pass. In between: the marker names this publication (run and snapshot-set digest), ``DBSIZE`` of database 1 equals
    ``entity_count``, and the ``main`` snapshot of every table of the publication is still the one it names.
    """
    first = read_marker(control)
    if first.get("state") != "ready" or not first.get("load_id"):
        return False, f"the marker is {safe(first.get('state', 'absent'))}"
    if first.get("feature_run_id") != publication.run_id or first.get("snapshot_set_sha256") != publication.snapshot_set_sha256:
        return False, "the marker names another publication than the selected one"
    size = call("entity count", features.dbsize)
    if str(size) != first.get("entity_count"):
        return False, "the number of entity keys differs from the marker"
    try:
        reads.verify_heads(catalog, publication, "readiness")
    except ReadError as error:
        return False, str(error)
    second = read_marker(control)
    if second.get("state") != "ready" or second.get("load_id") != first.get("load_id"):
        return False, "the marker changed during the check"
    return True, "ready"


def readiness_for_head(control: RedisClient, features: RedisClient, catalog: reads.IcebergCatalog, namespace: str) -> tuple[bool, str]:
    """``readiness`` for the publication head of the namespace, selected once."""
    return readiness(control, features, catalog, reads.read_publication(catalog, namespace))


def database_digest(features: Any) -> str:
    """SHA-256 over the sorted keys and sorted hash fields of database 1: equal for two loads of the same set (retry equality, failure mode D2)."""
    digest = hashlib.sha256()
    for key in sorted(features.scan_iter(count=SCAN_COUNT)):
        digest.update(key if isinstance(key, bytes) else str(key).encode())
        for field, value in sorted(features.hgetall(key).items()):
            for part in (field, value):
                digest.update(part if isinstance(part, bytes) else str(part).encode())
    return digest.hexdigest()
