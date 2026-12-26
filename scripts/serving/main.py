"""Start the model API: read the settings from the environment, build the service over the real stores and run it under uvicorn. It runs only in the
serving image.

Every setting arrives through the environment. A missing or malformed one stops the start and names the variable, never a value. The key hashes come
from the secret store through the task definition. Redis calls, the manifest read and the prediction append each have a deadline.

The web server starts before any model is loaded: a thread waits until the server listens (uvicorn sets ``started``), then loads the stable and the canary
model of every served type (about 80 s each) while /v1/live answers 200 and /v1/health answers 503. The same thread then reads the deployments again
``MODEL_API_REFRESH_SECONDS`` after each pass, so a new deployment is loaded and served without a request (service.py).

After the web server has ended, the process sends the waiting rows until the sink took them or 35 s passed. It then waits for an append that still runs,
until 38 s after the server ended: 3 s after a last flush that used all its time, and longer after a shorter one. That wait comes also when the last flush
raised, and it does not depend on the close, which comes after it. Then the process closes the sink and ends as Python ends a process: with 0 at a normal
stop, with the code of the server when that exited, and with 1 when a step of the stop raised.
Nothing in that path waits for, locks against or tells the background refresh; the end of the process ends it. The refresh thread itself looks at the stop
signal of the flusher between two passes, and nothing depends on that. Two kinds of rows can be lost: the rows that no append took in the 35 s, and the rows
of an append that needs more than the 38 s.

A process that still runs 39.5 s after the server ended is ended by force, always with a failure. Python waits at its exit without a limit for every thread
of an executor, also one that a daemon thread started, and PyIceberg writes in such threads, so a storage call that hangs holds the process. A log line that
blocks holds it too. When the server has ended, ``end_at_the_limit`` sets the interval timer of the system, and ``forced_end`` handles its alarm: it writes
one line to descriptor 2 and exits with 1. It needs no thread, no lock and no log handler, and it flushes none. Python runs it in the main thread as soon as
that thread runs Python code, and the alarm interrupts a wait of that thread for it: for a lock, for a thread at the exit of Python, in a sleep or in a
write. The alarm comes again every 0.5 s, and ``forced_end`` first gives it back its default, which ends the process. So the system itself ends a process
whose descriptor 2 takes no byte, and one for which Python has stopped handling signals at its exit. That default does not end process 1 of a container, so
the task runs an init process and the program is not process 1 (``initProcessEnabled`` in infra/services/model_api.tf). One case is left: a main thread
inside a call that neither returns nor lets Python look at signals, or another thread that holds the interpreter that way. The container then ends by its
stop time, which is a failure too. The server's own stop, the 39.5 s and one more alarm are 50 s, inside that stop time (``stopTimeout`` in the same file).

From the stop until no row is left or the time is up, the last flush writes no log line and waits for no lock or thread that a log line can hold. The log
lines of uvicorn can still block, and the container then ends by its stop time; its task definition uses the non-blocking log mode (infra/services/main.tf),
so its output does not block.
"""

from __future__ import annotations

import contextlib
import importlib
import ipaddress
import json
import logging
import os
import signal
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.features import serving_contract_client as contract
from scripts.serving import canary, keys, limiter, manifests, predictions, service
from scripts.serving.iceberg_sink import IcebergSink, quiet_libraries
from scripts.serving.mlflow_loader import MlflowLoader

ROOT = Path(__file__).resolve().parents[2]
FEATURE_REPO = ROOT / "feature_store"
SETTINGS_FILE = FEATURE_REPO / "feature_store_aws.yaml"
COLUMNS = json.loads((ROOT / "data_contracts/serving/predictions.json").read_text())["columns"]
LOG = logging.getLogger(__name__)
SERVER_STOP_SECONDS = 10
LAST_FLUSH_SECONDS = 35.0
LAST_WORK_SECONDS = 38.0  # the last flush and the wait for an append that still runs, together
FORCED_END_SECONDS = 39.5
ALARM_REPEAT_SECONDS = 0.5
FORCED_END = b"the model API did not end within its stop time, so it ends now with a failure and cuts off a write or a load that still runs\n"
FLUSH_PAUSE_SECONDS = 1.0
SERVER_START_SECONDS = 120.0


class SettingsInvalid(SystemExit):
    """A setting is missing or malformed (the message names the variable only)."""


@dataclass(frozen=True)
class Settings:
    key_hashes: dict[str, str]
    hai_types: tuple[str, ...]
    manifest_uri: str
    rate_per_minute: int
    burst: int
    bind_host: str
    port: int
    refresh_seconds: float
    flush_seconds: float


def number(environ: Mapping[str, str], name: str, default: int, low: int, high: int) -> int:
    raw = environ.get(name, str(default))
    if not raw.isdigit() or not low <= int(raw) <= high:
        raise SettingsInvalid(f"{name} must be a whole number from {low} to {high}")
    return int(raw)


def settings_from(environ: Mapping[str, str]) -> Settings:
    for name in ("MODEL_API_KEY_HASHES", "MODEL_API_HAI_TYPES", "MODEL_API_MANIFEST_URI", "MODEL_API_BIND"):
        if not environ.get(name):
            raise SettingsInvalid(f"{name} is not set")
    try:
        hashes = json.loads(environ["MODEL_API_KEY_HASHES"])
        if not isinstance(hashes, dict):
            raise ValueError
        keys.KeyRing.from_hashes(hashes)
    except (ValueError, keys.KeyRingInvalid):
        raise SettingsInvalid("MODEL_API_KEY_HASHES must be a JSON object of key identifier to SHA-256 hash") from None
    types = tuple(item for item in environ["MODEL_API_HAI_TYPES"].split(",") if item)
    if not types or len(set(types)) != len(types) or any(item not in canary.HAI_TYPES for item in types):
        raise SettingsInvalid("MODEL_API_HAI_TYPES must list distinct supported HAI types")
    uri = environ["MODEL_API_MANIFEST_URI"]
    if not uri.startswith(("s3://", "file:///")):
        raise SettingsInvalid("MODEL_API_MANIFEST_URI must start with s3:// or file:///")
    try:
        ipaddress.ip_address(environ["MODEL_API_BIND"])
    except ValueError:
        raise SettingsInvalid("MODEL_API_BIND must be an IP address") from None
    return Settings(
        hashes,
        types,
        uri,
        number(environ, "MODEL_API_RATE_PER_MINUTE", 60, 1, 6000),
        number(environ, "MODEL_API_BURST", 20, 1, 1000),
        environ["MODEL_API_BIND"],
        number(environ, "MODEL_API_PORT", 8000, 1024, 65535),
        float(number(environ, "MODEL_API_REFRESH_SECONDS", 30, 5, 3600)),
        float(number(environ, "MODEL_API_FLUSH_SECONDS", 10, 1, 600)),
    )


def manifest_store(uri: str) -> manifests.ManifestStore:
    if uri.startswith("file:///"):
        return manifests.FileManifestStore(Path(uri.removeprefix("file://")))
    bucket, _, prefix = uri.removeprefix("s3://").partition("/")
    config = importlib.import_module("botocore.config").Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 2, "mode": "standard"})
    return manifests.S3ManifestStore(importlib.import_module("boto3").client("s3", config=config), bucket, prefix)


def feature_store() -> Any:
    """The Feast store of the AWS settings file, whose registry store reads the S3 registry with GetObject only (scripts/features/feast_registry_store.py)."""
    return importlib.import_module("feast").FeatureStore(repo_path=str(FEATURE_REPO), fs_yaml_file=SETTINGS_FILE)


def build(environ: Mapping[str, str], settings: Settings) -> tuple[service.ModelService, IcebergSink]:
    store = feature_store()
    mutable = dict(environ)
    sink = IcebergSink(environ)
    buffer = predictions.PredictionBuffer(sink, columns=COLUMNS, capacity=5000, batch=50, deadline_seconds=20.0, clock=time.monotonic)
    api = service.ModelService(
        keys=keys.KeyRing.from_hashes(settings.key_hashes),
        limiter=limiter.RateLimiter(rate_per_minute=settings.rate_per_minute, burst=settings.burst, clock=time.monotonic),
        read_marker=contract.marker_reader(mutable),
        read_features=contract.feast_reader(store, mutable),
        set_readers=contract.store_readers(feature_store, mutable),
        manifests=manifest_store(settings.manifest_uri),
        loader=MlflowLoader(),
        buffer=buffer,
        clock=time.monotonic,
        new_id=lambda: uuid.uuid4().hex,
        hai_types=settings.hai_types,
        failure_limit=3,
        defer_first_load=True,
    )
    return api, sink


def last_flush(buffer: predictions.PredictionBuffer, end: float) -> None:
    """Send the pending rows until none is left or the monotonic time ``end`` is reached. Then log once what failed and how many rows no append confirmed."""
    failed, last = 0, "none"
    while buffer.pending() and (left := end - time.monotonic()) > 0:
        sent, failure = buffer.send(left)
        if failure:
            failed, last = failed + 1, failure
        if not sent and (left := end - time.monotonic()) > 0:
            time.sleep(min(FLUSH_PAUSE_SECONDS, left))
    if pending := buffer.pending():
        LOG.error("%d prediction rows were not confirmed before the stop, so they can be lost; %d appends failed, the last: %s", pending, failed, last)
    elif failed:
        LOG.warning("%d appends failed at the stop, the last: %s; 0 rows left", failed, last)


def forced_end(number: int, frame: Any) -> None:
    """Handle the alarm of ``end_at_the_limit``: write one line to descriptor 2 and exit with 1. The alarm first gets its default back, so the next one ends a
    process whose descriptor 2 takes no byte."""
    try:
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        os.write(2, FORCED_END)
    finally:
        os._exit(1)


def end_at_the_limit() -> None:
    """End the process with a failure when it still runs ``FORCED_END_SECONDS`` from now: the alarm of the system comes then, and again every
    ``ALARM_REPEAT_SECONDS``. A process that ends by itself before is not touched."""
    signal.signal(signal.SIGALRM, forced_end)
    signal.setitimer(signal.ITIMER_REAL, FORCED_END_SECONDS, ALARM_REPEAT_SECONDS)


@contextlib.contextmanager
def signals_stop(server: Any) -> Iterator[None]:
    """Until the block ends, SIGTERM and SIGINT only ask the server to stop. uvicorn takes both over while it serves, but before ``run`` returns it puts the
    earlier handlers back and raises the signal again. The default handler would then end the process before the last flush."""

    def stop(number: int, frame: Any) -> None:
        server.should_exit = True

    earlier = {number: signal.signal(number, stop) for number in (signal.SIGTERM, signal.SIGINT)}
    try:
        yield
    finally:
        for number, handler in earlier.items():
            signal.signal(number, handler)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    quiet_libraries()
    settings = settings_from(os.environ)
    api, sink = build(os.environ, settings)
    stop = threading.Event()

    def flusher() -> None:
        while not stop.wait(settings.flush_seconds):
            api.buffer.flush()

    threading.Thread(target=flusher, name="prediction_flush", daemon=True).start()

    from scripts.serving.api import create_app

    uvicorn = importlib.import_module("uvicorn")
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(api),
            host=settings.bind_host,
            port=settings.port,
            access_log=False,
            timeout_keep_alive=5,
            limit_concurrency=32,
            timeout_graceful_shutdown=SERVER_STOP_SECONDS,
        )
    )

    def load_models() -> None:
        """Wait until the server listens, load every served model, and refresh again after each interval."""
        end = time.monotonic() + SERVER_START_SECONDS
        while not server.started and time.monotonic() < end and not stop.wait(0.05):
            pass
        if not server.started:
            LOG.error("the web server did not start within %g s, so no model is loaded", SERVER_START_SECONDS)
            return
        api.refresh()
        while not stop.wait(settings.refresh_seconds):
            api.refresh()

    threading.Thread(target=load_models, name="model_load", daemon=True).start()
    with signals_stop(server):
        try:
            server.run()
        finally:
            began = time.monotonic()
            try:
                stop.set()
                end_at_the_limit()
                last_flush(api.buffer, began + LAST_FLUSH_SECONDS)
            finally:
                sink.wait_idle(began + LAST_WORK_SECONDS - time.monotonic())
                if not sink.close(0):
                    LOG.warning("the prediction append worker did not end within %g s after the server, and it may still commit", LAST_WORK_SECONDS)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
