"""Parameter Store answers for a real botocore client, made in process: botocore serializes, logs, retries and decodes, and no socket opens.

Only test files import this. Every value is synthetic. The responder replaces the client's HTTP transport (``http_session.send``), the lowest seam botocore
has, so every production hook of the client (the request-deadline gate on ``before-send``, the retry handler, the log guard) runs before a request reaches it.
A request that reaches the responder counts in ``actions``. ``hold`` makes the nth request of an action stop there: its ``arrived`` event says the request is
in flight, the caller of the test sets ``release`` to let it answer, and a watchdog ends a hold that a test forgot and marks it ``watchdog_fired``, so a test
needs no clock to know that a caller gave up while a request was still in flight. The services apply lock is kept in ``apply_lock`` and its requests in
``lock_actions``, apart from ``values`` and ``actions``, so a test about a secret counts the calls on that secret only.
``throttle_puts`` is the number of first PutParameter calls that answer
ThrottlingException (botocore retries those), ``no_value`` the names whose record has no Value, and ``tags`` the tags that each create sent.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any
from unittest import mock

import boto3
from botocore.awsrequest import AWSResponse
from botocore.compat import HTTPHeaders
from botocore.config import Config

from scripts.infrastructure.secret_store import APPLY_LOCK

STAND_IN = "stand-in"
WATCHDOG_SECONDS = 8.0


class Hold:
    """One held request: ``arrived`` is set when it reaches the responder, ``release`` lets it answer, ``watchdog_fired`` says that a watchdog released it."""

    def __init__(self) -> None:
        self.arrived = threading.Event()
        self.release = threading.Event()
        self.watchdog_fired = False

    def pause(self) -> None:
        """Called by the responder: say that the request is here, then wait for the release or for the watchdog."""
        self.arrived.set()
        if not self.release.wait(timeout=WATCHDOG_SECONDS):
            self.watchdog_fired = True


class Raw:
    """The body of an in-process HTTP answer, as botocore reads it."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    def stream(self, *_args: Any, **_kwargs: Any) -> Any:
        yield self.body

    def read(self, *_args: Any, **_kwargs: Any) -> bytes:
        return self.body


class InProcessSsm:
    """The answers of Parameter Store (GetParameter, GetParameters, PutParameter) for a real botocore client."""

    def __init__(
        self,
        values: dict[str, str] | None = None,
        denied: str | None = None,
        throttle_puts: int = 0,
        no_value: set[str] | None = None,
    ) -> None:
        self.values: dict[str, str] = dict(values or {})
        self.denied = denied
        self.holds: dict[tuple[str, int], Hold] = {}
        self.tags: dict[str, Any] = {}
        self.throttle_puts = throttle_puts
        self.no_value = set(no_value or ())
        self.actions: list[str] = []
        self.apply_lock: str | None = None
        self.lock_actions: list[str] = []
        self.lock = threading.Lock()

    def hold(self, action: str, nth: int = 1) -> Hold:
        """Stop the nth request of ``action`` in the responder until the test releases it."""
        self.holds[(action, nth)] = Hold()
        return self.holds[(action, nth)]

    def record(self, name: str) -> dict[str, str]:
        found = {"Name": name, "Type": "SecureString"}
        if name not in self.no_value:
            found["Value"] = self.values[name]
        return found

    def __call__(self, request: Any) -> AWSResponse:
        target = request.headers["X-Amz-Target"]
        action = (target.decode() if isinstance(target, bytes) else str(target)).rpartition(".")[2]
        body = json.loads(request.body)
        if body.get("Name") == APPLY_LOCK:
            return self.answer(request, *self.lock_call(action, body))
        with self.lock:
            self.actions.append(action)
            nth = self.actions.count(action)
        held = self.holds.get((action, nth))
        if held is not None:
            held.pause()
        status = 200
        answer: dict[str, Any] = {}
        with self.lock:
            if action == "PutParameter":
                if self.denied is not None:
                    status, answer = 400, {"__type": self.denied, "message": "synthetic"}
                elif nth <= self.throttle_puts:
                    status, answer = 400, {"__type": "ThrottlingException", "message": "synthetic"}
                elif body["Name"] in self.values and not body.get("Overwrite"):
                    status, answer = 400, {"__type": "ParameterAlreadyExists", "message": "synthetic"}
                else:
                    self.values[body["Name"]] = body["Value"]
                    self.tags[body["Name"]] = body.get("Tags")
                    answer = {"Version": 1, "Tier": "Standard"}
            elif action == "GetParameter":
                if body["Name"] in self.values:
                    answer = {"Parameter": self.record(body["Name"])}
                else:
                    status, answer = 400, {"__type": "ParameterNotFound", "message": "synthetic"}
            else:
                names = body["Names"]
                answer = {"Parameters": [self.record(n) for n in names if n in self.values], "InvalidParameters": [n for n in names if n not in self.values]}
        return self.answer(request, status, answer)

    def lock_call(self, action: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """The services apply lock: created only while it is absent, read, or deleted."""
        with self.lock:
            self.lock_actions.append(action)
            if action == "PutParameter":
                if self.apply_lock is not None:
                    return 400, {"__type": "ParameterAlreadyExists", "message": "synthetic"}
                self.apply_lock = body["Value"]
                return 200, {"Version": 1, "Tier": "Standard"}
            if self.apply_lock is None:
                return 400, {"__type": "ParameterNotFound", "message": "synthetic"}
            if action == "GetParameter":
                return 200, {"Parameter": {"Name": APPLY_LOCK, "Type": "String", "Value": self.apply_lock}}
            self.apply_lock = None
            return 200, {}

    def answer(self, request: Any, status: int, answer: dict[str, Any]) -> AWSResponse:
        payload = json.dumps(answer).encode()
        headers = HTTPHeaders()
        headers["Content-Type"] = "application/x-amz-json-1.1"
        headers["Content-Length"] = str(len(payload))
        if status != 200:
            headers["x-amzn-ErrorType"] = answer["__type"]
        return AWSResponse(request.url, status, headers, Raw(payload))


def real_client(answers: InProcessSsm, options: dict[str, Any] | None = None) -> Any:
    """A real botocore Parameter Store client whose answers come from ``answers``; ``options`` are the production client options when given."""
    # The cloud-off setting names a missing AWS_PROFILE, which stops any session, so the session is made without it.
    with mock.patch.dict(os.environ):
        os.environ.pop("AWS_PROFILE", None)
        session = boto3.session.Session(aws_access_key_id=STAND_IN, aws_secret_access_key=STAND_IN, region_name="us-west-2")
        client = session.client("ssm", config=Config(**(options if options is not None else {"retries": {"total_max_attempts": 1}})))
    client._endpoint.http_session.send = answers  # the HTTP transport seam: every before-send hook of the client has run before a request gets here
    return client
