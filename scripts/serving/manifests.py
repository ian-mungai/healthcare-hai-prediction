"""Where the active deployment of each HAI type lives, and the stores that keep it.

``active/<HAI type>.json`` is the record the service reads. ``history/<HAI type>/<deployment id>.json`` is written once per deployment before the
active record moves, so a deploy that stops between the two writes finishes on its retry. The active record is replaced only when its current token is
the one the writer read (a compare and swap). ``canaries/<HAI type>/<research run>-<version>.json`` binds one research canary to the lifetime of its first
deployment: it is written once and never replaced, so a later deployment of the same canary reads the first expiry back. The file store serves the local
lane and the cases. The S3 store is the AWS one and runs only in the serving image. It answers a refused condition as ``ManifestConflict``. Every other
failed call ends as ``training_contract.NoAnswer``, after which nobody knows whether a write landed. An answer that lacks what the store needs is one too.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from orchestration.training_contract import NoAnswer, key_listed, read_object, write_object
from scripts import data_key


class ManifestConflict(Exception):
    """A write that would replace a record the writer did not read, or change a history record."""


@dataclass(frozen=True)
class Stored:
    token: str
    body: bytes


class ManifestStore(Protocol):
    def read_active(self, hai_type: str) -> Stored | None: ...

    def read_history(self, hai_type: str, deployment_id: str) -> bytes | None: ...

    def put_history(self, hai_type: str, deployment_id: str, body: bytes) -> None: ...

    def replace_active(self, hai_type: str, body: bytes, expected_token: str | None) -> None: ...

    def read_canary(self, hai_type: str, research_run: str, version: str) -> bytes | None: ...

    def bind_canary(self, hai_type: str, research_run: str, version: str, body: bytes) -> bytes:
        """Store ``body`` as the binding of one research canary unless one exists, and return the binding that stands: the first one written."""
        ...


def token_of(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


class FileManifestStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.writes = 0
        root.mkdir(parents=True, exist_ok=True)

    def _write(self, path: Path, body: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, name = tempfile.mkstemp(dir=path.parent, prefix=".tmp_")
        with os.fdopen(handle, "wb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        self.writes += 1

    def read_active(self, hai_type: str) -> Stored | None:
        path = self.root / "active" / f"{hai_type}.json"
        if not path.exists():
            return None
        body = path.read_bytes()
        return Stored(token_of(body), body)

    def read_history(self, hai_type: str, deployment_id: str) -> bytes | None:
        path = self.root / "history" / hai_type / f"{deployment_id}.json"
        return path.read_bytes() if path.exists() else None

    def put_history(self, hai_type: str, deployment_id: str, body: bytes) -> None:
        path = self.root / "history" / hai_type / f"{deployment_id}.json"
        if path.exists():
            if path.read_bytes() != body:
                raise ManifestConflict("the history record of this deployment holds other content")
            return
        self._write(path, body)

    def replace_active(self, hai_type: str, body: bytes, expected_token: str | None) -> None:
        (self.root / "active").mkdir(parents=True, exist_ok=True)
        with (self.root / "active" / ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            current = self.read_active(hai_type)
            if (current.token if current else None) != expected_token:
                raise ManifestConflict("the active deployment changed since it was read")
            self._write(self.root / "active" / f"{hai_type}.json", body)

    def read_canary(self, hai_type: str, research_run: str, version: str) -> bytes | None:
        path = self.root / "canaries" / hai_type / f"{research_run}-{version}.json"
        return path.read_bytes() if path.exists() else None

    def bind_canary(self, hai_type: str, research_run: str, version: str, body: bytes) -> bytes:
        path = self.root / "canaries" / hai_type / f"{research_run}-{version}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        with (self.root / "canaries" / ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if path.exists():
                return path.read_bytes()
            self._write(path, body)
            return body


class S3ManifestStore:
    """The AWS store: conditional writes by ETag. Not run offline."""

    def __init__(self, client: Any, bucket: str, prefix: str) -> None:
        self.client, self.bucket, self.prefix = client, bucket, prefix.strip("/")

    def _key(self, *parts: str) -> str:
        return "/".join([self.prefix, *parts])

    def _get(self, key: str) -> tuple[str, bytes] | None:
        """The ETag and the body of an object, or None when the key is absent. S3 can refuse the read of an absent key as it refuses a read that the role
        may not make, so after a refusal the key is absent only when a listing of its exact name says so. In every other case the failed read stands."""
        try:
            answer = read_object(self.client, self.bucket, key, "ETag")
        except NoAnswer as error:
            if error.refusal is None or self._may_exist(key):
                raise
            return None
        return None if answer is None else (answer["ETag"], answer["Body"])

    def _may_exist(self, key: str) -> bool:
        """Whether the listing of the exact key names it. A listing that S3 refuses leaves the key possible. One that ends without an answer raises."""
        try:
            return key_listed(self.client, self.bucket, key)
        except NoAnswer as error:
            if error.refusal is None:
                raise
            return True

    def _put(self, key: str, body: bytes, **condition: str) -> bool:
        """Write ``body`` under ``key`` on the condition. False when S3 refuses the condition, also while another write of the key is in progress."""
        return write_object(self.client, self.bucket, key, body, **condition, **data_key.put_arguments())

    def read_active(self, hai_type: str) -> Stored | None:
        found = self._get(self._key("active", f"{hai_type}.json"))
        return None if found is None else Stored(found[0], found[1])

    def read_history(self, hai_type: str, deployment_id: str) -> bytes | None:
        found = self._get(self._key("history", hai_type, f"{deployment_id}.json"))
        return None if found is None else found[1]

    def put_history(self, hai_type: str, deployment_id: str, body: bytes) -> None:
        key = self._key("history", hai_type, f"{deployment_id}.json")
        if self._put(key, body, IfNoneMatch="*"):
            return
        existing = self._get(key)
        if existing is None:
            raise ManifestConflict("the store refused the history record of this deployment and holds none")
        if existing[1] != body:
            raise ManifestConflict("the history record of this deployment holds other content")

    def replace_active(self, hai_type: str, body: bytes, expected_token: str | None) -> None:
        condition = {"IfNoneMatch": "*"} if expected_token is None else {"IfMatch": expected_token}
        if not self._put(self._key("active", f"{hai_type}.json"), body, **condition):
            raise ManifestConflict("the active deployment changed since it was read, or another write of it is in progress")

    def read_canary(self, hai_type: str, research_run: str, version: str) -> bytes | None:
        found = self._get(self._key("canaries", hai_type, f"{research_run}-{version}.json"))
        return None if found is None else found[1]

    def bind_canary(self, hai_type: str, research_run: str, version: str, body: bytes) -> bytes:
        key = self._key("canaries", hai_type, f"{research_run}-{version}.json")
        if self._put(key, body, IfNoneMatch="*"):
            return body
        existing = self._get(key)
        if existing is None:
            raise ManifestConflict("the binding of this research canary could not be read back")
        return existing[1]
