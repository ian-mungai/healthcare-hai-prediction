"""A loopback stand-in for the Parameter Store calls the project makes and for reading a shared key from Secrets Manager, for offline end-to-end cases.

It never leaves the machine. It enforces the rules the service documents, so a call the service would refuse fails here too: a hierarchy name starts
with a slash, a value is not empty and at most 4096 bytes, only the standard tier and the SecureString type are accepted, a create without
``Overwrite`` refuses an existing name, and a read without ``WithDecryption`` returns an opaque ciphertext marker instead of the value.

It also answers the calls that the Terraform AWS provider makes for ``aws_ssm_parameter`` (``DescribeParameters`` filtered by name,
``ListTagsForResource``, ``AddTagsToResource``, ``RemoveTagsFromResource`` and ``DeleteParameter``). ``DescribeParameters`` and ``ListTagsForResource``
never return a value, as the service does not, and ``DescribeParameters`` answers in pages. A parameter's version rises with each put. A put stores the KMS key
that it names; one that names none stores the AWS managed key, also over a parameter that was on another key, as the service does. ``GetParameter`` takes a
parameter ARN in place of the name, as the service does (the ephemeral ``aws_ssm_parameter`` resource of the provider reads by ARN).

The services apply lock is a plain String parameter that every secret write takes and gives back. ``lock_name`` is its name, which holds the project name;
the default is the lock of the committed project. The lock is kept in ``apply_lock``, apart from ``values``, and its requests are kept in ``lock_requests``,
apart from the other records, so a case about secrets counts secret calls only.

The same server answers the read-only calls of the secret metadata apply: ``DescribeAutoScalingGroups`` of Auto Scaling, ``DescribeClusters`` of ECS and
``GetCallerIdentity`` of STS (the provider asks for the account).
"""

from __future__ import annotations

import json
import re
import secrets
import sys
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast
from urllib.parse import parse_qs
from xml.sax.saxutils import escape

from scripts import data_key
from scripts.infrastructure import secret_store

PARAMETER_ACTIONS = (
    "GetParameter",
    "PutParameter",
    "DescribeParameters",
    "ListTagsForResource",
    "AddTagsToResource",
    "RemoveTagsFromResource",
    "DeleteParameter",
)
SECRET_ACTIONS = ("GetSecretValue",)
CLUSTER_ACTIONS = ("DescribeClusters",)
ECS_SERVICE = "AmazonEC2ContainerServiceV20141113"
QUERY_ACTIONS = ("GetCallerIdentity", "DescribeAutoScalingGroups")
DESCRIBE_PAGE = 10
LOCK_ACTIONS = {"PutParameter": "CreateLock", "GetParameter": "ReadLock", "DeleteParameter": "DeleteLock"}
STALL_LIMIT_SECONDS = 60.0
CIPHERTEXT_MARKER = "AQECAHg-ciphertext-"
ARN_PREFIX = "arn:aws:ssm:"
ACCOUNT = "111122223333"
MANAGED_KEY = "alias/aws/ssm"
PARAMETER_NAME = re.compile(r"^/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+){0,14}$")


def stack_seeds() -> dict[str, str]:
    """Synthetic values for the four secrets the orchestration stack reads; the Fernet key has the format Airflow requires."""
    names = (
        secret_store.AIRFLOW_DB_PASSWORD,
        secret_store.AIRFLOW_JWT_SECRET,
        secret_store.AIRFLOW_API_SECRET_KEY,
    )
    seeds = {name: "stack-" + secrets.token_hex(12) for name in names}
    seeds[secret_store.AIRFLOW_FERNET_KEY] = secret_store.new_fernet_key()
    if not secret_store.is_fernet_key(seeds[secret_store.AIRFLOW_FERNET_KEY]):
        raise ValueError(f"the stand-in value for {secret_store.AIRFLOW_FERNET_KEY} is not a Fernet key")
    return seeds


class StandInServer(ThreadingHTTPServer):
    """The HTTP server; it carries the stand-in whose state the handler reads and changes."""

    stand_in: StandIn
    # Terraform writes ten parameters at once. With the default backlog of five, connections are dropped and the provider's client retries, sometimes a write
    # that was already carried out, which a case would count as a second write.
    request_queue_size = 128

    def handle_error(self, request: Any, client_address: Any) -> None:
        """A client that goes away mid-answer (a killed Terraform) is no error of the stand-in; any other error is reported as the server does."""
        if not isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError)):
            super().handle_error(request, client_address)


class StandInHandler(BaseHTTPRequestHandler):
    """Answers the Parameter Store and Secrets Manager JSON protocols for the calls the project makes."""

    mute = False

    def log_message(self, format: str, *args: Any) -> None:
        return

    def reply(self, status: int, body: dict[str, Any], error: str = "") -> None:
        """Send a JSON answer with the error type header the AWS client reads."""
        if self.mute:
            return
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/x-amz-json-1.1")
        self.send_header("Content-Length", str(len(payload)))
        if error:
            self.send_header("x-amzn-ErrorType", error)
        self.end_headers()
        self.wfile.write(payload)

    def refuse(self, error: str, message: str) -> None:
        """Send a 400 answer with the given error code."""
        self.reply(400, {"__type": error, "message": message}, error)

    def fail(self, stand_in: StandIn, action: str) -> None:
        """Send a 500 answer, with the code that a case set for this action."""
        code = stand_in.server_codes.get(action, "InternalServerError")
        self.reply(500, {"__type": code, "message": "internal failure"}, code)

    def do_POST(self) -> None:
        stand_in = cast(StandInServer, self.server).stand_in
        target = self.headers.get("X-Amz-Target", "")
        service, _, action = target.rpartition(".")
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if not target:
            self.query(stand_in, parse_qs(body.decode()))
            return
        request = json.loads(body or b"{}")
        name = str(request.get("Name") or request.get("SecretId") or request.get("ResourceId") or "")
        if name == stand_in.lock_name and action in LOCK_ACTIONS:
            self.apply_lock(stand_in, LOCK_ACTIONS[action], request)
            return
        stand_in.raw_requests.append((action, name))
        if action == "GetParameter" and name.startswith(ARN_PREFIX):
            name = "/" + name.removeprefix(ARN_PREFIX).split(":parameter/", 1)[-1]
        overwrite = bool(request.get("Overwrite"))
        logical = action
        if action == "PutParameter":
            logical = "OverwriteParameter" if overwrite else "CreateParameter"
        self.mute = action in stand_in.lose_replies or logical in stand_in.lose_replies
        delay = stand_in.late_commits.get(logical, stand_in.late_commits.get(action, 0.0))
        if delay:
            time.sleep(delay)
        if action in stand_in.stalled or logical in stand_in.stalled or (action == "PutParameter" and name in stand_in.stalled_names):
            stand_in.released.wait(STALL_LIMIT_SECONDS)
        stand_in.run_before(logical)
        with stand_in.lock:
            if action == "PutParameter" and (answer := stand_in.answered.get(self.headers.get("amz-sdk-invocation-id", ""))) is not None:
                self.reply(200, answer)
                return
            stand_in.log.append((action, name))
            known = (
                (service == "AmazonSSM" and action in PARAMETER_ACTIONS)
                or (service == "secretsmanager" and action in SECRET_ACTIONS)
                or (service == ECS_SERVICE and action in CLUSTER_ACTIONS)
            )
            if logical in stand_in.throttled:
                stand_in.throttled.discard(logical)
                self.reply(stand_in.throttle_status, {"__type": "ThrottlingException", "message": "slow down"}, "ThrottlingException")
            elif action in stand_in.server_errors or logical in stand_in.server_errors:
                self.fail(stand_in, logical)
            elif not known or action in stand_in.denied or logical in stand_in.denied or (action == "PutParameter" and name in stand_in.refused_names):
                echoed = f" for value {request.get('Value')}" if stand_in.echo_values and action == "PutParameter" else ""
                self.refuse("AccessDeniedException", f"not allowed: {action}{echoed}")
            elif action == "GetSecretValue":
                if name in stand_in.shared:
                    self.reply(200, {"Name": name, "VersionId": "v1", "SecretString": stand_in.shared[name], "VersionStages": ["AWSCURRENT"]})
                else:
                    self.refuse("ResourceNotFoundException", "missing")
            elif action == "DescribeClusters":
                self.describe_clusters(stand_in, request)
            elif action == "GetParameter" and action in stand_in.bare_replies:
                self.reply(200, {})
            elif action == "GetParameter":
                if name not in stand_in.values:
                    self.refuse("ParameterNotFound", "missing")
                else:
                    if request.get("WithDecryption") is True:
                        stand_in.decrypted.append(name)
                    value = stand_in.values[name] if request.get("WithDecryption") is True else CIPHERTEXT_MARKER + secrets.token_hex(8)
                    kind = stand_in.types.get(name, "SecureString")
                    version = stand_in.versions.get(name, 1)
                    self.reply(
                        200, {"Parameter": {"Name": name, "Type": kind, "Value": value, "Version": version, "ARN": parameter_arn(name), "DataType": "text"}}
                    )
            elif action == "DescribeParameters":
                self.describe_parameters(stand_in, request)
            elif action == "DeleteParameter":
                if name in stand_in.values:
                    stand_in.forget(name)
                    stand_in.changes.append(("DeleteParameter", name))
                    self.reply(200, {})
                else:
                    self.refuse("ParameterNotFound", "missing")
            elif action in ("ListTagsForResource", "AddTagsToResource", "RemoveTagsFromResource"):
                self.tags(stand_in, action, str(request.get("ResourceId", "")), request)
            else:
                self.put_parameter(stand_in, name, request, overwrite)

    def apply_lock(self, stand_in: StandIn, action: str, request: dict[str, Any]) -> None:
        """One call on the services apply lock: a create without overwrite, a read or a delete, with the same faults as the other actions."""
        self.mute = action in stand_in.lose_replies
        stand_in.run_before(action)
        with stand_in.lock:
            stand_in.lock_requests.append(action)
            if action == "CreateLock":
                stand_in.lock_tokens.append(str(request.get("Value")))
            throttled = action in stand_in.throttled
            stand_in.throttled.discard(action)
            if throttled:
                self.reply(stand_in.throttle_status, {"__type": "ThrottlingException", "message": "slow down"}, "ThrottlingException")
            elif action in stand_in.server_errors:
                self.fail(stand_in, action)
            elif action in stand_in.denied:
                self.refuse("AccessDeniedException", f"not allowed: {action}")
            elif action == "CreateLock" and (request.get("Type") != "String" or request.get("Overwrite") or not request.get("Value")):
                self.refuse("ValidationException", "the apply lock is a String that is created without overwrite")
            elif action == "CreateLock" and stand_in.apply_lock is not None:
                self.refuse("ParameterAlreadyExists", "exists")
            elif action == "CreateLock":
                stand_in.apply_lock = str(request["Value"])
                self.reply(200, {"Version": 1, "Tier": "Standard"})
            elif stand_in.apply_lock is None:
                self.refuse("ParameterNotFound", "missing")
            elif action == "ReadLock":
                self.reply(200, {"Parameter": {"Name": stand_in.lock_name, "Type": "String", "Value": stand_in.apply_lock, "Version": 1, "DataType": "text"}})
            else:
                stand_in.apply_lock = None
                self.reply(200, {})

    def query(self, stand_in: StandIn, form: dict[str, list[str]]) -> None:
        """STS ``GetCallerIdentity`` and Auto Scaling ``DescribeAutoScalingGroups``: form-encoded requests with XML answers."""
        action = form.get("Action", [""])[0]
        names = [values[0] for key, values in sorted(form.items()) if key.startswith("AutoScalingGroupNames.member.")]
        with stand_in.lock:
            stand_in.raw_requests.append((action, ",".join(names)))
            stand_in.log.append((action, ",".join(names)))
            if action not in QUERY_ACTIONS or action in stand_in.denied:
                self.answer_xml(403, "<ErrorResponse><Error><Code>AccessDenied</Code><Message>not allowed</Message></Error></ErrorResponse>")
            elif action == "GetCallerIdentity":
                self.answer_xml(
                    200,
                    "<GetCallerIdentityResponse xmlns='https://sts.amazonaws.com/doc/2011-06-15/'><GetCallerIdentityResult>"
                    f"<Arn>arn:aws:iam::{ACCOUNT}:user/stand_in</Arn><UserId>stand_in</UserId><Account>{ACCOUNT}</Account>"
                    "</GetCallerIdentityResult></GetCallerIdentityResponse>",
                )
            else:
                groups = "".join(
                    f"<member><AutoScalingGroupName>{escape(name)}</AutoScalingGroupName><DesiredCapacity>{stand_in.groups[name][0]}</DesiredCapacity><Instances>"
                    + "".join(
                        f"<member><InstanceId>i-{index}</InstanceId><LifecycleState>{escape(state)}</LifecycleState></member>"
                        for index, state in enumerate(stand_in.groups[name][1])
                    )
                    + "</Instances></member>"
                    for name in names
                    if name in stand_in.groups
                )
                self.answer_xml(
                    200,
                    "<DescribeAutoScalingGroupsResponse xmlns='http://autoscaling.amazonaws.com/doc/2011-01-01/'><DescribeAutoScalingGroupsResult>"
                    f"<AutoScalingGroups>{groups}</AutoScalingGroups></DescribeAutoScalingGroupsResult></DescribeAutoScalingGroupsResponse>",
                )

    def answer_xml(self, status: int, body: str) -> None:
        payload = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def describe_clusters(self, stand_in: StandIn, request: dict[str, Any]) -> None:
        """The named clusters with their task counts, and a ``MISSING`` failure for a name that has none. The caller holds the lock."""
        names = [str(item) for item in request.get("clusters", [])]
        stand_in.cluster_requests.extend(names)
        found = [
            {"clusterName": name, "status": "ACTIVE", "runningTasksCount": stand_in.clusters[name][0], "pendingTasksCount": stand_in.clusters[name][1]}
            for name in names
            if name in stand_in.clusters
        ]
        self.reply(200, {"clusters": found, "failures": [{"reason": "MISSING"} for name in names if name not in stand_in.clusters]})

    def describe_parameters(self, stand_in: StandIn, request: dict[str, Any]) -> None:
        """One page of the metadata of the parameters whose name equals or begins with a ``Name`` filter value; never a value. The caller holds the lock."""
        filters = [item for item in request.get("ParameterFilters") or [] if item.get("Key") == "Name"]
        wanted = [value for item in filters if item.get("Option") == "Equals" for value in item.get("Values", [])]
        begins = tuple(value for item in filters if item.get("Option") == "BeginsWith" for value in item.get("Values", []))
        found = [
            {
                "Name": name,
                "Type": stand_in.types.get(name, "SecureString"),
                "KeyId": stand_in.keys.get(name, MANAGED_KEY),
                "Tier": "Standard",
                "DataType": "text",
                "Version": stand_in.versions.get(name, 1),
            }
            | ({"Description": stand_in.descriptions[name]} if stand_in.descriptions.get(name) else {})
            for name in sorted(stand_in.values)
            if name in wanted or name.startswith(begins)
        ]
        start = int(request.get("NextToken") or 0)
        end = start + DESCRIBE_PAGE
        self.reply(200, {"Parameters": found[start:end]} | ({"NextToken": str(end)} if end < len(found) else {}))

    def tags(self, stand_in: StandIn, action: str, name: str, request: dict[str, Any]) -> None:
        """List, add or remove the tags of one parameter. The caller holds the lock."""
        if request.get("ResourceType") != "Parameter" or name not in stand_in.values:
            self.refuse("InvalidResourceId", "missing")
        elif action == "ListTagsForResource":
            self.reply(200, {"TagList": [{"Key": key, "Value": value} for key, value in stand_in.tags.get(name, {}).items()]})
        elif action == "AddTagsToResource":
            stand_in.tags.setdefault(name, {}).update({item["Key"]: item["Value"] for item in request.get("Tags", [])})
            self.reply(200, {})
        else:
            for key in request.get("TagKeys", []):
                stand_in.tags.get(name, {}).pop(key, None)
            self.reply(200, {})

    def put_parameter(self, stand_in: StandIn, name: str, request: dict[str, Any], overwrite: bool) -> None:
        """The documented ``PutParameter`` rules, then the change; the caller holds the lock."""
        value, key = request.get("Value"), request.get("KeyId", MANAGED_KEY)
        if not PARAMETER_NAME.match(name) or name.lower().startswith(("/aws", "/ssm")):
            self.refuse("ValidationException", "invalid parameter name")
        elif not isinstance(value, str) or not value or len(value.encode()) > secret_store.MAX_VALUE_BYTES:
            self.refuse("ValidationException", "invalid parameter value")
        elif request.get("Type") != "SecureString" or request.get("Tier", "Standard") != "Standard":
            self.refuse("ValidationException", "only a standard SecureString is accepted")
        elif key != MANAGED_KEY and not data_key.KEY_ARN.fullmatch(str(key)):
            self.refuse("InvalidKeyId", "the key is neither the AWS managed key nor a key ARN")
        elif name in stand_in.values and not overwrite:
            self.refuse("ParameterAlreadyExists", "exists")
        elif request.get("Tags") and overwrite:
            self.refuse("ValidationException", "tags and Overwrite cannot be combined")
        else:
            if (other := stand_in.writes_before.pop(name, None)) is not None:
                stand_in.values[name] = other
                stand_in.versions[name] = stand_in.versions.get(name, 0) + 1
            stand_in.changes.append(("OverwriteParameter" if overwrite else "CreateParameter", name))
            stand_in.writes_seen.append({"name": name, "type": request.get("Type"), "tier": request.get("Tier", "Standard"), "key": key})
            stand_in.values[name] = value
            stand_in.keys[name] = key
            stand_in.versions[name] = stand_in.versions.get(name, 0) + (0 if name in stand_in.unversioned_names else 1)
            if request.get("Description") is not None:
                stand_in.descriptions[name] = str(request["Description"])
            if request.get("Tags"):
                stand_in.tags[name] = {item["Key"]: item["Value"] for item in request["Tags"]}
            answer = {"Version": stand_in.versions[name], "Tier": "Standard"}
            invocation = self.headers.get("amz-sdk-invocation-id", "")
            if invocation and not self.mute:
                stand_in.answered[invocation] = answer
            self.reply(200, answer)


def parameter_arn(name: str) -> str:
    """The parameter ARN: the name without its leading slash after ``parameter/``."""
    return f"arn:aws:ssm:us-west-2:{ACCOUNT}:parameter/{name.lstrip('/')}"


class StandIn:
    """Holds parameters (and shared secrets) in memory, counts calls and refuses the actions named in ``denied``; ``log`` keeps action and name only.

    ``groups`` maps an Auto Scaling group name to its desired capacity and the lifecycle states of its instances, and ``clusters`` maps an ECS cluster name to
    its running and pending task counts. ``writes_before`` maps a parameter name to a value that another writer stores just before the next put of that name is
    carried out, and ``unversioned_names`` holds names whose puts do not raise the version. ``bare_replies`` answers an
    action with HTTP 200 and an empty body, as a misbehaving endpoint could.
    ``server_errors`` answers an action with HTTP 500 and does not carry it out (``server_codes`` maps an action to the code of that answer);
    a test that wants the call to land late makes the change itself. ``raw_requests`` keeps every request's action and name exactly as it arrived
    (a parameter ARN stays an ARN).
    ``late_commits`` maps an action to seconds the stand-in waits before it carries the call out, so a client that gave up has left when the change lands.
    ``stalled_names`` holds parameter names whose puts wait like a stalled action while every other put goes through. ``lose_replies`` takes the same
    actions as ``denied``: the call is carried out, then the connection closes without an answer, as a lost response does.
    ``answered`` keeps the answer of every successful put that names the client's own ID of the call (``amz-sdk-invocation-id``, the same in each retry). A put
    that arrives again gets that answer and writes nothing, because a loaded computer can lose an answer that no case wanted lost. A reply in ``lose_replies``
    is not kept.
    ``before`` maps a logical action to a call that runs once, just before the next such request is carried out: what another party does at that moment.
    ``throttled`` takes logical actions whose next call is refused with ThrottlingException and the HTTP status ``throttle_status``.
    The calls on the apply lock are the logical actions ``CreateLock``, ``ReadLock`` and ``DeleteLock``,
    which ``denied``, ``server_errors``, ``lose_replies`` and ``throttled`` take too.
    ``echo_values`` makes a refused put name its value in the error text, as a careless service message could. ``refused_names`` holds parameter names whose
    puts are refused while every other put works. ``denied`` and ``stalled`` take an API action
    (``GetParameter``, ``PutParameter``, ``GetSecretValue``) or a logical one: ``CreateParameter``
    (a put without ``Overwrite``) and ``OverwriteParameter``. A stalled action waits until ``released`` is set (at most 60 s).
    ``decrypted`` names each parameter read with decryption. ``values`` holds the parameters by full name; ``shared`` holds the Secrets Manager secrets by name.
    ``types`` gives a stored parameter a type other than SecureString (``String`` or ``StringList``), as a parameter made outside the tools can have; reads and
    ``DescribeParameters`` report that type. ``versions``, ``keys``, ``tags`` and ``descriptions`` hold what the service keeps about each parameter besides
    its value.
    """

    def __init__(
        self, values: dict[str, str] | None = None, denied: set[str] | None = None, shared: dict[str, str] | None = None, types: dict[str, str] | None = None
    ) -> None:
        self.values: dict[str, str] = dict(values or {})
        self.types: dict[str, str] = dict(types or {})
        self.versions: dict[str, int] = {}
        self.keys: dict[str, str] = {}
        self.tags: dict[str, dict[str, str]] = {}
        self.descriptions: dict[str, str] = {}
        self.shared: dict[str, str] = dict(shared or {})
        self.denied: set[str] = set(denied or ())
        self.refused_names: set[str] = set()
        self.lose_replies: set[str] = set()
        self.stalled_names: set[str] = set()
        self.late_commits: dict[str, float] = {}
        self.groups: dict[str, tuple[int, tuple[str, ...]]] = {}
        self.clusters: dict[str, tuple[int, int]] = {}
        self.cluster_requests: list[str] = []
        self.writes_before: dict[str, str] = {}
        self.unversioned_names: set[str] = set()
        self.bare_replies: set[str] = set()
        self.server_errors: set[str] = set()
        self.server_codes: dict[str, str] = {}
        self.throttled: set[str] = set()
        self.throttle_status = 400
        self.before: dict[str, Callable[[], None]] = {}
        self.lock_name = secret_store.APPLY_LOCK
        self.apply_lock: str | None = None
        self.lock_requests: list[str] = []
        self.lock_tokens: list[str] = []
        self.raw_requests: list[tuple[str, str]] = []
        self.echo_values = False
        self.stalled: set[str] = set()
        self.released = threading.Event()
        self.log: list[tuple[str, str]] = []
        self.changes: list[tuple[str, str]] = []
        self.writes_seen: list[dict[str, Any]] = []
        self.decrypted: list[str] = []
        self.answered: dict[str, dict[str, Any]] = {}
        self.lock = threading.Lock()
        self.server = StandInServer(("127.0.0.1", 0), StandInHandler)
        self.server.stand_in = self
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def endpoint(self) -> str:
        """The base URL clients use."""
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def run_before(self, action: str) -> None:
        """Run and drop the call that a case set for the next request of this action."""
        call = self.before.pop(action, None)
        if call is not None:
            call()

    def take_lock(self, token: str) -> bool:
        """What another holder does: create the apply lock without overwrite. False when it exists."""
        with self.lock:
            if self.apply_lock is None:
                self.apply_lock = token
                return True
            return False

    def forget(self, name: str) -> None:
        """Remove one parameter and everything kept about it; the caller holds the lock."""
        for table in (self.values, self.types, self.versions, self.keys, self.tags, self.descriptions):
            table.pop(name, None)

    def writes(self) -> int:
        """How many put calls arrived, successful or not. A put answered from ``answered`` is not counted again."""
        with self.lock:
            return sum(1 for action, _ in self.log if action == "PutParameter")

    def changed(self) -> list[tuple[str, str]]:
        """The creates and overwrites that succeeded, as ``CreateParameter`` or ``OverwriteParameter`` and name, in order."""
        with self.lock:
            return list(self.changes)

    def requests(self) -> list[tuple[str, str]]:
        """Every request that arrived, as action and name, in order, without the puts answered from ``answered`` (``raw_requests`` keeps those too)."""
        with self.lock:
            return list(self.log)

    def __enter__(self) -> StandIn:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.released.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)
