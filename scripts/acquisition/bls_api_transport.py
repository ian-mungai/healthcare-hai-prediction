"""Secret-safe BLS HTTPS requests with durable quota reservations and bounded retries."""

import fcntl
import http.client
import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from scripts.acquisition import api_keys, echo_guard
from scripts.acquisition import redownload_controls as controls
from scripts.acquisition.bls_api_contract import digest, request_for
from scripts.acquisition.collector_state import CollectorState, QuotaExceeded, StateFile
from scripts.acquisition.s3_store import AwsCli, encoded_json, write_once
from scripts.acquisition.source_registry import REPO_ROOT, read_json, require
from scripts.acquisition.transport import connect_within, https_connection, require_approved

SEND_SECONDS = 30
READ_SECONDS = 60


class QuotaPause(ValueError):
    """Collection can resume after the rolling local or publisher quota resets."""


class RetryableRequest(ValueError):
    """Sanitized transient transport failure."""


@contextmanager
def collection_lock(root: Path, *, state_backend: CollectorState | None = None) -> Iterator[None]:
    """Hold an OS lock shared by every batch in the collection; stale processes release it."""
    if state_backend is not None:
        require(controls.CURRENT.get() is None, "Cloud redownload state requires separate approval")
        with state_backend.run(root):
            yield
        return
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".collection.lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("BLS collector already running") from None
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def reserve(root: Path, identity: str, limit: int, now: datetime, *, state_backend: CollectorState | None = None) -> None:
    """Reserve and persist a counted request before sending it, including failed attempts."""
    if state_backend is not None:
        require(controls.CURRENT.get() is None, "Cloud redownload state requires separate approval")
        state_backend.verify_active(root)
        try:
            state_backend.reserve("bls_v2", identity, limit, now)
        except QuotaExceeded as error:
            raise QuotaPause(str(error)) from None
        return
    with controls.quota_lock(root, REPO_ROOT) as paths:
        if controls.recent(paths, now) >= limit:
            raise QuotaPause("Local BLS rolling-24-hour request budget reached; resume after oldest reservation expires")
        controls.begin(identity)
        paths = sorted((root / "requests").glob("*.json"))
        write_once(root / "requests" / f"{len(paths) + 1:06}.json", encoded_json({"batch_id": identity, "reserved_at_utc": now.isoformat()}))


def request_live(plan: dict, batch: dict, client: AwsCli) -> bytes:
    """Read the key from Secrets Manager only inside this runtime boundary, after the identity check; return public data bytes."""
    require_approved(plan["endpoint"])
    # A task shares this budget with every other task. Its entry is stored before the key is read and before the request.
    reserver = getattr(client, "reserve_request", None)
    if reserver is not None:
        reserver(batch["id"], plan["request_limit_24h"])
    credential = api_keys.checked_read(client, plan["credential_reference"], "BLS")
    require(len(credential) >= 16 and credential.strip() == credential and not credential.startswith(("{", "[", '"')), "BLS credential structure invalid")
    send_window = getattr(client, "require_send_window", None)
    if send_window is not None:
        send_window()
    parsed = urlsplit(plan["endpoint"])
    connection = https_connection(parsed.netloc, timeout=60)
    try:
        if send_window is not None:
            # One deadline covers the lookup, the connection and TLS. The window is checked again last, and the send has its own whole-call timeout.
            connect_within(connection, send_window())
            send_window()
            connection.sock.settimeout(SEND_SECONDS)
        body = json.dumps(request_for(batch) | {"registrationkey": credential}).encode()
        connection.request("POST", parsed.path, body=body, headers={"Content-Type": "application/json", "Accept": "application/json"})
        if send_window is not None:
            connection.sock.settimeout(READ_SECONDS)
        response = connection.getresponse()
        controls.response_status(response)
        if response.status == 429:
            raise QuotaPause("BLS publisher quota reached; do not retry now")
        if response.status >= 500:
            raise RetryableRequest("BLS server unavailable")
        require(response.status == 200 and "json" in response.getheader("Content-Type", ""), "BLS HTTP status/type rejected; no redirect followed")
        raw = controls.read_whole(response, 32 * 1024**2 + 1)
        require(0 < len(raw) <= 32 * 1024**2, "BLS response size rejected")
        payload = echo_guard.checked_json(raw, credential, "BLS")
        require(isinstance(payload, dict), "BLS response envelope invalid")
        if payload.get("status") != "REQUEST_SUCCEEDED":
            messages = str(payload.get("message", [])).lower()
            if any(t in messages for t in ("daily", "threshold", "quota", "rate limit")):
                raise QuotaPause("BLS publisher quota reached; do not retry now")
            raise ValueError("BLS rejected request; details withheld to protect credentials")
        return raw
    except (OSError, http.client.HTTPException):
        raise RetryableRequest("BLS network request failed; response details withheld") from None
    finally:
        connection.close()


def fetch(
    plan: dict,
    batch: dict,
    root: Path,
    allow_network: bool,
    client: AwsCli | None,
    request: Callable | None = None,
    sleep: Callable = time.sleep,
    *,
    state_backend: CollectorState | None = None,
) -> dict:
    """Reuse one atomic response/provenance envelope or make at most three counted requests."""
    path = root / "batches" / batch["id"] / "transport.json"
    if state_backend is not None:
        require(controls.CURRENT.get() is None, "Cloud redownload state requires separate approval")
        state_backend.verify_active(root)
        state_backend.hydrate()
        if path.exists():
            require(state_backend.read_file(path.relative_to(root).as_posix()) == path.read_bytes(), "BLS cache differs from durable state")
    if path.exists():
        envelope = read_json(path)
        raw = bytes.fromhex(envelope["body_hex"])
        require(envelope["request"] == request_for(batch) and envelope["endpoint"] == plan["endpoint"], "BLS cached request differs")
        require(envelope["sha256"] == digest(raw) and envelope["bytes"] == len(raw), "BLS cached response differs")
        return envelope
    if not allow_network or client is None:
        raise ValueError("BLS response missing; --fetch required")
    action = request or request_live
    for attempt in range(3):
        reserve(root, batch["id"], plan["request_limit_24h"], datetime.now(UTC), state_backend=state_backend)
        try:
            raw = controls.returned(action, plan, batch, client)
            break
        except RetryableRequest:
            if attempt == 2:
                raise
            sleep(2 ** (attempt + 1))
    envelope = {
        "endpoint": plan["endpoint"],
        "request": request_for(batch),
        "retrieved_at_utc": datetime.now(UTC).isoformat(),
        "sha256": digest(raw),
        "bytes": len(raw),
        "body_hex": raw.hex(),
        "http_status": 200,
    }
    if state_backend is not None:
        state_backend.checkpoint([StateFile(path.relative_to(root).as_posix(), encoded_json(envelope), "public_cache")])
    write_once(path, encoded_json(envelope))
    sleep(plan["request_spacing_seconds"])
    return envelope
