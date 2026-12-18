"""A loopback stand-in for the project bucket, STS and the bucket reads of the state migration, for its E2E.

Real Terraform and boto3 talk to it through ``AWS_ENDPOINT_URL_S3`` and ``AWS_ENDPOINT_URL_STS``, so the backend block, the lock file and the copy make the
same calls they make against AWS. It answers path-style S3 requests (object PUT with ``If-None-Match``, GET, HEAD, DELETE, ListObjectsV2 and the versioning,
policy, lifecycle and logging reads, and the policy read of other named buckets) and the STS ``GetCallerIdentity`` query. Each access key belongs to a role.
The stand-in enforces the state prefix rule of the bucket policy by the key's role: under the state prefix only the exact state and lock key of each stack
answers, and only to the project key. Every request is recorded with its role.

Faults the cases switch on: ``drop_put`` (the connection closes before the object is stored), ``corrupt_get`` (a read returns another serial),
``corrupt_get_after`` (the reads of a key after the given number of honest ones return another serial), ``race_put`` (another writer creates the key
just before a write arrives) and ``deny_all``. ``policy`` is answered as JSON, or as it is when a case sets it to text.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

BUCKET = "example-project-data-dev"
ACCOUNT = "".join(["1"] * 12)
SIGNING_KEY = re.compile(r"Credential=([A-Z0-9]+)/")
STATE_PREFIX = "terraform_state/"
STATE_OBJECTS = frozenset(
    f"{STATE_PREFIX}{stack}/terraform.tfstate{suffix}" for stack in ("storage", "iam", "platform", "services", "jobs", "alerts") for suffix in ("", ".tflock")
)
STATE_RULE = "expire_replaced_state_versions"
SAVED_PLANS_RULE = "expire_saved_plans"
STATE_RULES: dict[str, dict[str, Any]] = {
    STATE_RULE: {"id": STATE_RULE, "prefix": STATE_PREFIX, "noncurrent_days": 90, "delete_marker": True},
    SAVED_PLANS_RULE: {"id": SAVED_PLANS_RULE, "prefix": "terraform_plans/", "noncurrent_days": 1, "days": 7},
}
XML = "application/xml"


@dataclass(frozen=True)
class Seen:
    """One request as it arrived: the role of the signing key, the method, the object key (empty for a bucket call) and the query names."""

    role: str
    method: str
    key: str
    query: tuple[str, ...]
    status: int


@dataclass
class Faults:
    drop_put: set[str] = field(default_factory=set)
    corrupt_get: set[str] = field(default_factory=set)
    corrupt_get_after: dict[str, int] = field(default_factory=dict)
    deny_all: bool = False
    race_put: dict[str, bytes] = field(default_factory=dict)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    stand_in: StateBucket

    def handle_error(self, request: Any, client_address: Any) -> None:
        return


def decode_chunked(body: bytes) -> bytes:
    """The payload of an ``aws-chunked`` body: chunk signatures and the trailing checksum are dropped."""
    out, position = bytearray(), 0
    while position < len(body):
        end = body.find(b"\r\n", position)
        if end < 0:
            break
        size = int(body[position:end].split(b";")[0], 16)
        if size == 0:
            break
        out += body[end + 2 : end + 2 + size]
        position = end + 2 + size + 2
    return bytes(out)


def lifecycle_rule(rule: str | dict[str, Any]) -> str:
    """One lifecycle rule as S3 answers it. A name stands for the rule the bucket has: one of the two rules of the state switch when it is that name, an empty
    filter otherwise. A dict sets ``id``, ``status``, ``prefix`` (``None`` for an empty filter), ``tag`` (a ``(key, value)`` pair),
    ``noncurrent_days``, ``newer_versions``, ``transition_days``, ``days`` (expiry of the current version) and ``delete_marker``, or ``xml`` alone, the
    elements of the rule as given."""
    if isinstance(rule, dict) and "xml" in rule:
        return f"<Rule>{rule['xml']}</Rule>"
    if isinstance(rule, str):
        if rule not in STATE_RULES:
            return f"<Rule><ID>{rule}</ID><Status>Enabled</Status><Filter></Filter></Rule>"
        rule = STATE_RULES[rule]
    prefix = rule.get("prefix")
    parts = [f"<ID>{rule['id']}</ID><Status>{rule.get('status', 'Enabled')}</Status>"]
    tag = rule.get("tag")
    tag_xml = "" if tag is None else f"<Tag><Key>{tag[0]}</Key><Value>{tag[1]}</Value></Tag>"
    if tag is None:
        parts.append("<Filter></Filter>" if prefix is None else f"<Filter><Prefix>{prefix}</Prefix></Filter>")
    else:
        parts.append(f"<Filter>{tag_xml}</Filter>" if prefix is None else f"<Filter><And><Prefix>{prefix}</Prefix>{tag_xml}</And></Filter>")
    if rule.get("noncurrent_days") is not None:
        newer = rule.get("newer_versions")
        kept = "" if newer is None else f"<NewerNoncurrentVersions>{newer}</NewerNoncurrentVersions>"
        parts.append(f"<NoncurrentVersionExpiration><NoncurrentDays>{rule['noncurrent_days']}</NoncurrentDays>{kept}</NoncurrentVersionExpiration>")
    if rule.get("transition_days") is not None:
        parts.append(f"<Transition><Days>{rule['transition_days']}</Days><StorageClass>GLACIER</StorageClass></Transition>")
    expiration = ""
    if rule.get("days") is not None:
        expiration += f"<Days>{rule['days']}</Days>"
    if rule.get("delete_marker"):
        expiration += "<ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker>"
    if expiration:
        parts.append(f"<Expiration>{expiration}</Expiration>")
    return f"<Rule>{''.join(parts)}</Rule>"


def state_policy(bucket: str, user: str, administrator: str, plan_role: str) -> dict[str, Any]:
    """The bucket policy of ``infra/main.tf`` with the state switch on, as the project bucket holds it after the prefix apply (effects, principals, actions,
    resources and deny conditions of the state statements and the saved plan statements, and the transport deny the bucket always has)."""
    prefix = f"arn:aws:s3:::{bucket}/terraform_state"
    plans = [f"arn:aws:s3:::{bucket}/terraform_plans/*"]
    keys = [f"{prefix}/{stack}/terraform.tfstate" for stack in ("storage", "iam", "platform", "services", "jobs", "alerts")]
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            },
            {"Sid": "ProjectUserUsesItsStateKeys", "Effect": "Allow", "Principal": {"AWS": user}, "Action": ["s3:GetObject", "s3:PutObject"], "Resource": keys},
            {
                "Sid": "ProjectUserHoldsItsStateLocks",
                "Effect": "Allow",
                "Principal": {"AWS": user},
                "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                "Resource": [f"{key}.tflock" for key in keys],
            },
            {
                "Sid": "DenyStatePrefixToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [f"{prefix}/*"],
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [user, plan_role, administrator]}},
            },
            {
                "Sid": "DenyIamStateToProjectIdentities",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [f"{prefix}/iam/*"],
                "Condition": {"ArnLike": {"aws:PrincipalArn": [plan_role]}},
            },
            {"Sid": "ProjectUserReadsSavedPlans", "Effect": "Allow", "Principal": {"AWS": user}, "Action": ["s3:GetObject"], "Resource": plans},
            {
                "Sid": "DenySavedPlansToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": plans,
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [user, plan_role, administrator]}},
            },
            {
                "Sid": "DenySavedPlanWritesExceptThePlanRole",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"],
                "Resource": plans,
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [plan_role]}},
            },
            {
                "Sid": "DenyThePlanRoleAnythingButSavingPlans",
                "Effect": "Deny",
                "Principal": "*",
                "NotAction": ["s3:PutObject"],
                "Resource": plans,
                "Condition": {"ArnLike": {"aws:PrincipalArn": [plan_role]}},
            },
        ],
    }


def logs_policy(bucket: str, reader: str, account: str = ACCOUNT) -> dict[str, Any]:
    """The bucket policy of the logging bucket in ``infra/logging.tf`` for one reader (``role/NAME`` or ``user/NAME``) of the account, as the project bucket's
    logging bucket holds it after the access logging apply."""
    logs = f"arn:aws:s3:::{bucket}-logs"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [logs, f"{logs}/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            },
            {
                "Sid": "AllowLogDeliveryFromTheProjectBucket",
                "Effect": "Allow",
                "Principal": {"Service": "logging.s3.amazonaws.com"},
                "Action": "s3:PutObject",
                "Resource": f"{logs}/data_bucket_logs/*",
                "Condition": {"ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{bucket}"}, "StringEquals": {"aws:SourceAccount": account}},
            },
            {
                "Sid": "DenyLogReadsToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"],
                "Resource": [logs, f"{logs}/*"],
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [f"arn:aws:iam::{account}:{reader}"]}},
            },
        ],
    }


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    @property
    def bucket(self) -> StateBucket:
        return cast(Server, self.server).stand_in

    def role(self) -> str:
        match = SIGNING_KEY.search(self.headers.get("Authorization", ""))
        return self.bucket.roles.get(match.group(1), "unknown") if match else "anonymous"

    def reply(self, status: int, body: bytes = b"", content_type: str = XML, headers: dict[str, str] | None = None) -> int:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", "0" if self.command == "HEAD" else str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
        return status

    def error(self, status: int, code: str) -> int:
        return self.reply(status, f"<Error><Code>{code}</Code><Message>stand-in</Message></Error>".encode())

    def read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        if "aws-chunked" in self.headers.get("Content-Encoding", "") or self.headers.get("x-amz-content-sha256", "").startswith("STREAMING"):
            return decode_chunked(body)
        return body

    def allowed(self, role: str, key: str) -> bool:
        if self.bucket.faults.deny_all or role in ("unknown", "anonymous"):
            return False
        if key.startswith(STATE_PREFIX):
            return role == "project" and key in STATE_OBJECTS
        return True

    def handle_any(self) -> None:
        parts = urlsplit(self.path)
        query = parse_qs(parts.query, keep_blank_values=True)
        role, method = self.role(), self.command
        if method == "POST" and "Action=GetCallerIdentity" in self.read_body().decode():
            account, arn = self.bucket.identities.get(role, (ACCOUNT, "arn:aws:iam::" + ACCOUNT + ":user/unknown"))
            body = (
                '<GetCallerIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><GetCallerIdentityResult>'
                f"<Arn>{arn}</Arn><UserId>AIDASTANDIN</UserId><Account>{account}</Account></GetCallerIdentityResult>"
                "<ResponseMetadata><RequestId>stand-in</RequestId></ResponseMetadata></GetCallerIdentityResponse>"
            )
            self.bucket.record(Seen(role, "STS", "", ("GetCallerIdentity",), 200))
            self.reply(200, body.encode())
            return
        path = parts.path.lstrip("/")
        name, _, key = path.partition("/")
        status = self.dispatch(role, method, name, key, query)
        self.bucket.record(Seen(role, method, key, tuple(sorted(query)), status))

    def dispatch(self, role: str, method: str, name: str, key: str, query: dict[str, list[str]]) -> int:
        if name in self.bucket.other_policies and not key and method == "GET" and "policy" in query:
            policy = self.bucket.other_policies[name]
            if self.bucket.faults.deny_all or role in ("unknown", "anonymous"):
                return self.error(403, "AccessDenied")
            return self.error(404, "NoSuchBucketPolicy") if policy is None else self.reply(200, json.dumps(policy).encode(), "application/json")
        if name != self.bucket.name:
            return self.error(404, "NoSuchBucket")
        if not key:
            return self.bucket_call(role, method, query)
        if not self.allowed(role, key):
            self.read_body()
            return self.error(403, "AccessDenied")
        store = self.bucket
        with store.guard:
            if method == "PUT":
                body = self.read_body()
                if key in store.faults.drop_put:
                    self.close_connection = True
                    return 0
                if key in store.faults.race_put:
                    store.objects[key] = store.faults.race_put.pop(key)
                if self.headers.get("If-None-Match") == "*" and key in store.objects:
                    return self.error(412, "PreconditionFailed")
                store.objects[key] = body
                return self.reply(200, headers={"ETag": '"' + hashlib.md5(body, usedforsecurity=False).hexdigest() + '"'})
            if method in ("GET", "HEAD"):
                if key not in store.objects:
                    return self.error(404, "NoSuchKey")
                body = store.objects[key]
                if method == "GET":
                    store.reads[key] = store.reads.get(key, 0) + 1
                if key in store.faults.corrupt_get or (key in store.faults.corrupt_get_after and store.reads[key] > store.faults.corrupt_get_after[key]):
                    body = body.replace(b'"serial": ', b'"serial": 9')
                headers = {"ETag": '"' + hashlib.md5(body, usedforsecurity=False).hexdigest() + '"', "Content-Length": str(len(body))}
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                for header, value in headers.items():
                    self.send_header(header, value)
                self.end_headers()
                if method == "GET":
                    self.wfile.write(body)
                return 200
            if method == "DELETE":
                store.objects.pop(key, None)
                return self.reply(204)
        return self.error(405, "MethodNotAllowed")

    def bucket_call(self, role: str, method: str, query: dict[str, list[str]]) -> int:
        store = self.bucket
        if store.faults.deny_all or role in ("unknown", "anonymous"):
            return self.error(403, "AccessDenied")
        if method != "GET":
            return self.error(405, "MethodNotAllowed")
        if "versioning" in query:
            return self.reply(
                200,
                f'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>{store.versioning}</Status></VersioningConfiguration>'.encode(),
            )
        if "logging" in query:
            enabled = (
                ""
                if store.logging is None
                else f"<LoggingEnabled><TargetBucket>{store.logging[0]}</TargetBucket><TargetPrefix>{store.logging[1]}</TargetPrefix></LoggingEnabled>"
            )
            return self.reply(200, f'<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{enabled}</BucketLoggingStatus>'.encode())
        if "policy" in query:
            if store.policy is None:
                return self.error(404, "NoSuchBucketPolicy")
            body = store.policy if isinstance(store.policy, str) else json.dumps(store.policy)
            return self.reply(200, body.encode(), "application/json")
        if "lifecycle" in query:
            rules = "".join(lifecycle_rule(rule) for rule in store.lifecycle)
            return self.reply(200, f'<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rules}</LifecycleConfiguration>'.encode())
        prefix = (query.get("prefix") or [""])[0]
        delimiter = (query.get("delimiter") or [""])[0]
        keys = sorted(key for key in store.objects if key.startswith(prefix))
        contents = "".join(
            f"<Contents><Key>{key}</Key><Size>{len(store.objects[key])}</Size></Contents>"
            for key in keys
            if not delimiter or delimiter not in key[len(prefix) :]
        )
        return self.reply(
            200,
            (
                f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{store.name}</Name><Prefix>{prefix}</Prefix>'
                f"<KeyCount>{len(keys)}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
            ).encode(),
        )

    do_GET = do_PUT = do_HEAD = do_DELETE = do_POST = handle_any


class StateBucket:
    """The bucket, its access keys and its recorded requests. Use as a context manager; ``endpoint`` is the loopback URL."""

    def __init__(self, roles: dict[str, str], identities: dict[str, tuple[str, str]] | None = None, name: str = BUCKET) -> None:
        self.name = name
        self.roles = roles
        self.identities = identities or {}
        self.objects: dict[str, bytes] = {}
        self.seen: list[Seen] = []
        self.faults = Faults()
        self.reads: dict[str, int] = {}
        self.versioning = "Enabled"
        self.policy: dict[str, Any] | str | None = None
        self.lifecycle: list[str | dict[str, Any]] = []
        self.logging: tuple[str, str] | None = None
        self.other_policies: dict[str, dict[str, Any] | None] = {}
        self.guard = threading.Lock()
        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.stand_in = self
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def record(self, seen: Seen) -> None:
        with self.guard:
            self.seen.append(seen)

    def requests(self, method: str | None = None, role: str | None = None) -> list[Seen]:
        with self.guard:
            return [seen for seen in self.seen if (method is None or seen.method == method) and (role is None or seen.role == role)]

    def __enter__(self) -> StateBucket:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)
