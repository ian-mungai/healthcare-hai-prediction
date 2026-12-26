"""Bounded HUD GET transport: runtime-only bearer token, no redirects and safe immutable cache."""

import http.client
import re
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from scripts.acquisition import api_keys, echo_guard, rate_limit
from scripts.acquisition import hud_api_contract as contract
from scripts.acquisition import redownload_controls as controls
from scripts.acquisition.bls_api_transport import RetryableRequest
from scripts.acquisition.bls_api_transport import collection_lock as collection_lock
from scripts.acquisition.s3_store import AwsCli, encoded_json, write_once
from scripts.acquisition.source_registry import read_json, require
from scripts.acquisition.transport import https_connection, require_approved


def request_live(plan: dict, batch: dict, client: AwsCli) -> bytes:
    """Read only the named secret inside the request runtime; send it only as a header."""
    require(plan["endpoint"] == contract.ENDPOINT and plan["credential_reference"] == contract.CREDENTIAL, "HUD request scope differs; secret not read")
    require_approved(contract.ENDPOINT)
    parameters = contract.request_for(batch)
    credential = api_keys.checked_read(client, contract.CREDENTIAL, "HUD")
    require(re.fullmatch(r"[A-Za-z0-9._-]{20,4096}", credential) is not None, "HUD credential structure invalid")
    parsed = urlsplit(contract.ENDPOINT)
    connection = https_connection(parsed.netloc, timeout=300)
    try:
        headers = {"Accept": "application/json", "Authorization": f"Bearer {credential}"}
        connection.request("GET", parsed.path + "?" + urlencode(parameters), headers=headers)
        response = connection.getresponse()
        controls.response_status(response)
        if response.status == 429:
            raise rate_limit.from_response(response)
        if response.status in {500, 502, 503, 504}:
            raise RetryableRequest("HUD transient publisher failure")
        require(
            response.status == 200 and "json" in response.getheader("Content-Type", ""),
            f"HUD HTTP {response.status} or non-JSON type rejected; no redirect followed",
        )
        raw = controls.read_whole(response, 256 * 1024**2 + 1)
        require(0 < len(raw) <= 256 * 1024**2, "HUD response size rejected")
        echo_guard.checked_json(raw, credential, "HUD")
        return raw
    except (OSError, http.client.HTTPException):
        raise RetryableRequest("HUD network failure; request details withheld") from None
    finally:
        connection.close()


def fetch(
    plan: dict, batch: dict, root: Path, allow_network: bool, client: AwsCli | None, request: Callable | None = None, sleep: Callable = time.sleep
) -> dict:
    """Reuse successful raw transport or retry only transient failures three times."""
    path = root / "batches" / batch["id"] / "transport.json"
    if path.exists():
        envelope = read_json(path)
        raw = bytes.fromhex(envelope["body_hex"])
        require(envelope["request"] == contract.request_for(batch) and envelope["endpoint"] == contract.ENDPOINT, "HUD cached request differs")
        require(envelope["sha256"] == contract.digest(raw) and envelope["bytes"] == len(raw) and envelope["http_status"] == 200, "HUD cached response differs")
        return envelope
    if not allow_network or client is None:
        raise ValueError("HUD response missing; --fetch required")
    action = request or request_live
    for attempt in range(3):
        controls.begin(batch["id"])
        try:
            raw = controls.returned(action, plan, batch, client)
            break
        except RetryableRequest:
            if attempt == 2:
                raise
            sleep(2 ** (attempt + 1))
    envelope = {
        "endpoint": contract.ENDPOINT,
        "request": contract.request_for(batch),
        "retrieved_at_utc": datetime.now(UTC).isoformat(),
        "sha256": contract.digest(raw),
        "bytes": len(raw),
        "body_hex": raw.hex(),
        "http_status": 200,
    }
    write_once(path, encoded_json(envelope))
    sleep(plan["request_spacing_seconds"])
    return envelope
