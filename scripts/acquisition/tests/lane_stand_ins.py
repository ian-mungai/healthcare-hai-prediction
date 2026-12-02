"""The stand-ins of the lane E2E cases for a real lane process: one bucket and one publisher that the parent and every lane process share through files.

The cases write a ``sitecustomize.py`` into a folder on the lanes' ``PYTHONPATH`` that calls ``install``, so a lane runs the production module and entry
point and only its AWS client factory and its HTTPS handler are replaced. No AWS call and no request leaves the machine.
"""

from __future__ import annotations

import base64
import datetime
import fcntl
import io
import json
import logging
import os
import sys
import time
import urllib.request
import warnings
from collections.abc import Iterator
from contextlib import contextmanager
from email.message import Message
from functools import partial
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError

from scripts.acquisition import stored_mirror, transport
from scripts.acquisition.run_cms_owners_e2e import Response
from scripts.acquisition.tests.test_capture_mode import Bucket, Crash
from scripts.acquisition.tests.test_task_keys import TASK_IDENTITY
from scripts.acquisition.tests.test_task_owners import Answer

STATE, GUARD, CONTROL, ASKED, BARRIER = "bucket.json", "bucket.lock", "control.json", "asked.jsonl", "barrier"
# Every process the stand-ins were installed in: each lane that started, whatever it did next. And each identity call a lane made, its first call of AWS.
STARTED, IDENTITIES = "started.jsonl", "identities.jsonl"
# One line for each request that opened (+1) and each response that ended (-1), from every process, in the order they happened.
OPEN = "open.log"
HOLD_WAIT_SECONDS = 30.0
BARRIER_SECONDS = 60.0
HANG_SECONDS = 600.0


def lane_name() -> str:
    """The lane of this process, from the name of its specification file (the entry point's one argument)."""
    return Path(sys.argv[1]).name.split(".")[0] if len(sys.argv) > 1 else ""


def control(folder: Path) -> dict[str, Any]:
    path = folder / CONTROL
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


class SharedBucket(Bucket):
    """The bucket stand-in of the capture mode cases kept in one file, so the parent and each lane process see the same objects and versions.

    Every call reads the file, applies itself and writes the file back under one file lock. A lane named by ``crash_lane`` dies when it puts an object under
    ``crash_put_prefix``, before the object exists."""

    def __init__(self, folder: Path) -> None:
        super().__init__()
        self.folder = folder

    @contextmanager
    def shared(self, *, write: bool = False) -> Iterator[None]:
        with (self.folder / GUARD).open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            self.load()
            yield
            if write:
                self.save()

    def load(self) -> None:
        path = self.folder / STATE
        if not path.is_file():
            return
        saved = json.loads(path.read_text(encoding="utf-8"))
        self.objects = {key: (version, base64.b64decode(body), fields) for key, (version, body, fields) in saved["objects"].items()}
        self.versions = [item | {"LastModified": datetime.datetime.fromisoformat(item["LastModified"])} for item in saved["versions"]]
        self.clock = saved["clock"]

    def save(self) -> None:
        document = {
            "objects": {key: [version, base64.b64encode(body).decode(), fields] for key, (version, body, fields) in self.objects.items()},
            "versions": [item | {"LastModified": item["LastModified"].isoformat()} for item in self.versions],
            "clock": self.clock,
        }
        temporary = self.folder / f"{STATE}.{os.getpid()}"
        temporary.write_text(json.dumps(document), encoding="utf-8")
        temporary.replace(self.folder / STATE)

    def refresh(self) -> None:
        """Read what the other processes stored."""
        with self.shared():
            pass

    def put_object(self, **arguments: Any) -> dict:
        planted = control(self.folder)
        if planted.get("crash_lane") == lane_name() and arguments["Key"].startswith(planted["crash_put_prefix"]):
            raise Crash("the planted death of a lane")
        with self.shared(write=True):
            return super().put_object(**arguments)

    def head_object(self, **arguments: Any) -> dict:
        with self.shared():
            return super().head_object(**arguments)

    def get_object(self, **arguments: Any) -> dict:
        with self.shared():
            return super().get_object(**arguments)

    def list_objects_v2(self, **arguments: Any) -> dict:
        with self.shared():
            return super().list_objects_v2(**arguments)

    def list_object_versions(self, **arguments: Any) -> dict:
        with self.shared():
            return super().list_object_versions(**arguments)


def note_open(folder: Path, change: int) -> None:
    with (folder / GUARD).open("a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        with (folder / OPEN).open("a", encoding="utf-8") as handle:
            handle.write(f"{change}\n")


class Counted(Answer):
    """A reply that notes when it ends: at the end of its body or when it is closed, whichever comes first."""

    def __init__(self, folder: Path, *arguments: Any) -> None:
        super().__init__(*arguments)
        self.folder, self.counting = folder, True

    def end(self) -> None:
        if self.counting:
            self.counting = False
            note_open(self.folder, -1)

    def read(self, *arguments: Any) -> bytes:
        body = self.fp.read(*arguments)
        if not body:
            self.end()
        return body

    def close(self) -> None:
        self.end()
        super().close()


class SharedPublisher(urllib.request.HTTPSHandler):
    """The publisher of the lanes. It notes each request with the lane and process that sent it, holds each lane's first request until ``barrier`` lanes have
    sent theirs (so lanes that did not run at once fail), never answers ``hang_url`` and answers ``rate_limit_url`` with HTTP 429. With ``stderr_noise`` it
    writes that text on standard error at each request, as a library warning that holds a provider's text would, and with ``stdout_noise`` the lane it names
    writes that text on standard output, as a library's plain write would."""

    def __init__(self, folder: Path) -> None:
        super().__init__()
        self.folder = folder

    def https_open(self, request: Any) -> Any:
        url, planted = request.full_url, control(self.folder)
        with (self.folder / ASKED).open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"lane": lane_name(), "pid": os.getpid(), "url": url}) + "\n")
        note_open(self.folder, 1)
        self.wait_until_open(planted.get("open_gate"))
        self.wait_for_hold(url, planted.get("wait_for_hold"))
        time.sleep(planted.get("hold_seconds", 0) + planted.get("delay_urls", {}).get(url, 0))
        if planted.get("stderr_noise"):
            sys.stderr.write(planted["stderr_noise"] + "\n")
            sys.stderr.flush()
        if (written := planted.get("stdout_noise", {})) and written["lane"] == lane_name():
            sys.stdout.write(written["message"] + "\n")
            sys.stdout.flush()
        self.wait_for_the_other_lanes(planted.get("barrier", 0))
        if url == planted.get("hang_url"):
            time.sleep(HANG_SECONDS)
        if url == planted.get("rate_limit_url"):
            reply = Response(b"", url, 429, {"Retry-After": "60"})
        elif url == planted.get("rate_limit_once_url") and self.times_asked(url) == 1:
            # The first ask is limited with a short delay and the retry gets the file: the transport's own retry would succeed.
            reply = Response(b"", url, 429, {"Retry-After": "1"})
        else:
            reply = Response(base64.b64decode(planted["bodies"][url]), url)
        headers = Message()
        for name, value in reply.headers.items():
            if not (planted.get("no_content_length") and name == "Content-Length"):
                headers[name] = value
        return Counted(self.folder, io.BytesIO(reply.read()), headers, url, reply.status)

    def open_now(self) -> int:
        path = self.folder / OPEN
        return sum(int(line) for line in path.read_text(encoding="utf-8").splitlines()) if path.is_file() else 0

    def wait_until_open(self, gate: dict[str, Any] | None) -> None:
        """Keep each request open until ``count`` are open at once, the first time that happens in the run (a flag file records it), so a case about the most
        requests open at once reaches that number whatever the speed of the machine. A wait that passes ``seconds`` fails the request visibly."""
        flag = self.folder / "open_gate_reached"
        if not gate or flag.exists():
            return
        deadline = time.monotonic() + gate["seconds"]
        while self.open_now() < gate["count"]:
            if flag.exists():
                return
            if time.monotonic() > deadline:
                raise Crash(f"{gate['count']} requests were never open at once within {gate['seconds']} s")
            time.sleep(0.02)
        flag.touch()

    def times_asked(self, url: str) -> int:
        """How many times any process asked for URL, this ask included."""
        lines = (self.folder / ASKED).read_text(encoding="utf-8").splitlines()
        return sum(json.loads(line)["url"] == url for line in lines)

    def wait_for_hold(self, url: str, waiting: dict[str, Any] | None) -> None:
        """Keep the request open until a process held the source: a hold file is in the folder."""
        if not waiting or url not in waiting["urls"]:
            return
        folder = Path(waiting["folder"])
        deadline = time.monotonic() + HOLD_WAIT_SECONDS
        while not (folder.is_dir() and any(folder.glob("*.json"))):
            if time.monotonic() > deadline:
                raise Crash(f"no hold was made within {HOLD_WAIT_SECONDS} s")
            time.sleep(0.05)

    def wait_for_the_other_lanes(self, expected: int) -> None:
        if not expected:
            return
        waiting = self.folder / BARRIER
        waiting.mkdir(exist_ok=True)
        (waiting / lane_name()).touch()
        deadline = time.monotonic() + BARRIER_SECONDS
        while len(list(waiting.iterdir())) < expected:
            if time.monotonic() > deadline:
                raise Crash(f"{expected} lanes did not run at once within {BARRIER_SECONDS} s")
            time.sleep(0.05)


class SharedCloud:
    """The identity call and the shared bucket behind one client factory."""

    def __init__(self, bucket: SharedBucket) -> None:
        self.bucket = bucket

    def factory(self, service: str, _region: str) -> Any:
        """The identity client or the shared bucket. ``library_log`` is logged as a library's warning would be when a process asks for the identity client, and
        ``client_error`` fails the bucket client of the process it names."""
        planted = control(self.bucket.folder)
        if service == "sts" and "library_log" in planted and lane_name() == planted["library_log"]["lane"]:
            logging.getLogger("urllib3.connectionpool").warning(planted["library_log"]["message"])
        failure = planted.get("client_error", {})
        if service == "s3" and failure and failure["lane"] == lane_name():
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": failure["message"]}}, "CreateClient")
        return self if service == "sts" else self.bucket

    def get_caller_identity(self) -> dict:
        """The task's identity, noted with the lane that asked. For the process ``library_warning`` names, a ``warnings.warn`` call first, as a library issues
        one. For the lane ``identity_error`` names, a provider failure with its message."""
        with (self.bucket.folder / IDENTITIES).open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"lane": lane_name()}) + "\n")
        warned = control(self.bucket.folder).get("library_warning", {})
        if warned and warned["lane"] == lane_name():
            warnings.simplefilter("always", RuntimeWarning)
            warnings.warn(warned["message"], RuntimeWarning, stacklevel=1)
        planted = control(self.bucket.folder).get("identity_error", {})
        if planted and planted["lane"] == lane_name():
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": planted["message"]}}, "GetCallerIdentity")
        return TASK_IDENTITY


def install(folder: str) -> None:
    """Replace the lane's AWS client factory and HTTPS handler with the shared stand-ins. Nothing else of the lane changes. It notes the process, and with
    ``startup_noise`` writes that text on standard error before the lane opens its log."""
    shared = Path(folder)
    with (shared / STARTED).open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"pid": os.getpid()}) + "\n")
    if noise := control(shared).get("startup_noise"):
        sys.stderr.write(noise + "\n")
        sys.stderr.flush()
    cloud = SharedCloud(SharedBucket(shared))
    vars(stored_mirror)["default_client"] = cloud.factory
    vars(transport)["PublicHTTPSHandler"] = partial(SharedPublisher, shared)
