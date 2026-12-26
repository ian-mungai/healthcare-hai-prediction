"""A loopback stand-in for the project bucket, STS, the IAM roles and the bucket reads of the state migration, for its E2E.

Real Terraform and boto3 talk to it through ``AWS_ENDPOINT_URL_S3`` and ``AWS_ENDPOINT_URL_STS``, so the backend block, the lock file and the copy make the
same calls they make against AWS. It answers path-style S3 requests (object PUT with ``If-None-Match``, GET, HEAD, DELETE, ListObjectsV2 and the versioning,
policy, lifecycle, logging and tag reads and writes, and the policy read of other named buckets), the STS ``GetCallerIdentity``
query and the two public facts that the IAM plan reads (an SSM parameter and the EC2 instance type offerings). For the apply of the IAM stack it keeps the
roles, their inline and attached policies, the managed policies and the identity provider that the administrator creates (``iam_call``). A permissions
boundary must be one that the case put into ``iam_boundaries``. Each access key belongs to a role.

What the IAM stand-in enforces: each IAM body decodes exactly into the input of its operation in the installed botocore IAM model (an unknown member, a member
given twice or in another form is refused) and meets every constraint that the model states for each member at every depth: required, min, max, pattern and
enum (``decode``, ``validate``). An operation outside ``IAM_OPERATIONS``, a list filter and an IAM call of another identity than the administrator are refused.
Every policy document that it keeps (trust, inline and managed policies and the bucket policy) must parse into the closed form of ``parse_policy``. On top it
refuses what the service refuses in a role plan: a trusted principal, boundary, policy or role that does not exist, a trust action of another service than
STS, an issuer with a query, a fragment, a port or no https (the model's documentation of ``Url``), a tag key written twice, a name that exists and a full
quota of an account that raised none.

What it does not prove: the service's own checks beyond these (whether an action, a resource ARN, a condition key or a service principal exists, the
semantics of a document), that the account has the default quotas, or how long a new role stays unknown to another service. Those are proven only at the
attended apply. It decides no request by a policy.
An S3 Control tag call is refused as AWS refuses a user without the right, and a client that takes the stand-in as its proxy reaches no other host.
The stand-in enforces the state prefix rule of the bucket policy by the key's role: under the state prefix only the exact state and lock key of each stack
answers, and only to the project key. Every request is recorded with its role, and every request that it refuses also in ``refusals()``.

Faults the cases switch on: ``drop_put`` (the connection closes before the object is stored), ``corrupt_get`` (a read returns another serial),
``corrupt_get_after`` (the reads of a key after the given number of honest ones return another serial), ``deny_get_after`` (the reads of a key after
the given number are denied), ``replace_get`` (the read of a key with the given number returns the given bytes in place of the object), ``race_put``
(another writer creates the key just before a write arrives), ``unavailable_once`` (the first call of each named IAM or STS action is answered 503, which
a client sends again) and ``deny_all``. ``policy`` is answered as JSON, or as it is when a case sets it to text.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import threading
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast
from urllib.parse import parse_qs, parse_qsl, quote, urlsplit
from xml.sax.saxutils import escape

from botocore.loaders import Loader
from botocore.model import ListShape, ServiceModel, Shape, StructureShape
from defusedxml import ElementTree

from scripts.infrastructure.policy_form import PolicyFormError, no_constant, parse_policy, unique_keys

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
IAM_VERSION = "2010-05-08"
KMS_TARGET = "TrentService."
# The operations of the role apply that the stand-in keeps and answers. Every other operation of the IAM model is refused as not modelled.
IAM_OPERATIONS = (
    "CreateRole",
    "GetRole",
    "PutRolePolicy",
    "GetRolePolicy",
    "ListRolePolicies",
    "AttachRolePolicy",
    "ListAttachedRolePolicies",
    "CreatePolicy",
    "GetPolicy",
    "GetPolicyVersion",
    "CreateOpenIDConnectProvider",
    "GetOpenIDConnectProvider",
)
# The members that page or filter a list. The stand-in answers each list whole, so a valid request that names one is refused as not modelled.
LIST_FILTERS = {"Marker", "MaxItems", "PathPrefix"}
# The characters without white space that the service allows in a trust document, in one managed policy and in all inline policies of a role together, and the
# managed policies that it attaches to one role. These are the quotas of an account that raised none.
TRUST_SIZE, MANAGED_SIZE, INLINE_SIZE, ATTACHED_POLICIES = 2048, 6144, 10240, 10
# The services that the roles of the IAM stack trust. Another service principal is refused as not modelled.
TRUSTED_SERVICES = {"dlm.amazonaws.com", "ecs-tasks.amazonaws.com"}
HOST_IMAGE = "/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"
# S3 keeps this setting of a lifecycle write beside the rules, and the AWS provider waits until a read answers it.
MINIMUM_SIZE = "x-amz-transition-default-minimum-object-size"
# The parts of a bucket that are there only once a client put them, by their query, each with the code that a read answers before that. S3 itself gives a new
# bucket a public access block, ownership controls and a default encryption. The stand-in holds none until the first put, which the AWS provider reads as unset.
UNSET = {
    "publicAccessBlock": "NoSuchPublicAccessBlockConfiguration",
    "ownershipControls": "OwnershipControlsNotFoundError",
    "encryption": "ServerSideEncryptionConfigurationNotFoundError",
    "cors": "NoSuchCORSConfiguration",
    "website": "NoSuchWebsiteConfiguration",
    "replication": "ReplicationConfigurationNotFoundError",
    "object-lock": "ObjectLockConfigurationNotFoundError",
}
# The settings among them that a client puts whole. A read answers the document as it came.
PUT_WHOLE = ("publicAccessBlock", "ownershipControls", "encryption")
# What a bucket answers that nobody configured: the owner alone in its access control list, no transfer acceleration and the owner as the payer.
FIXED = {
    "acl": (
        "<AccessControlPolicy><Owner><ID>stand-in</ID></Owner><AccessControlList><Grant>"
        '<Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>stand-in</ID></Grantee>'
        "<Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>"
    ),
    "accelerate": '<AccelerateConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>',
    "requestPayment": '<RequestPaymentConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Payer>BucketOwner</Payer></RequestPaymentConfiguration>',
}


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
    deny_get_after: dict[str, int] = field(default_factory=dict)
    replace_get: dict[str, tuple[int, bytes]] = field(default_factory=dict)
    unavailable_once: set[str] = field(default_factory=set)
    # The first refusal of each named IAM or STS action loses its answer: the write breaks as a closed connection breaks it.
    broken_answer_once: set[str] = field(default_factory=set)
    # What a bucket that does not exist answers. S3 answers 404 NoSuchBucket.
    absent: tuple[int, str] = (404, "NoSuchBucket")
    # The bucket settings, named by their query, whose write is denied, as S3 denies a write that no policy of the caller grants.
    deny_setting: set[str] = field(default_factory=set)


@dataclass
class IamRole:
    """A role of the stand-in: the call that created it, its inline policies by name and the ARNs of its attached policies."""

    form: dict[str, Any]
    inline: dict[str, str] = field(default_factory=dict)
    attached: set[str] = field(default_factory=set)

    @property
    def arn(self) -> str:
        return iam_arn("role", self.form.get("Path", "/"), self.form["RoleName"])


def iam_arn(kind: str, path: str, name: str) -> str:
    return f"arn:aws:iam::{ACCOUNT}:{kind}{path}{name}"


def size(document: str) -> int:
    """The characters that IAM counts against a policy quota: all but white space."""
    return len(re.sub(r"\s", "", document))


def untrusted(text: str, principals: Mapping[str, set[str]]) -> str:
    """Why IAM refuses a trust document, empty when it takes it: a document outside the closed form, an action of another service than STS, any principal,
    or a principal that does not exist (``principals`` holds those that exist by kind)."""
    try:
        statements = parse_policy(text, "trust")
    except PolicyFormError as error:
        return str(error)
    for statement in statements:
        if statement.not_action or not all(action.startswith("sts:") for action in statement.actions):
            return "an action of another service than STS"
        if not isinstance(statement.principal, dict):
            return "any principal"
        if missing := sorted(kind for kind, names in statement.principal.items() if not set(names) <= principals[kind]):
            return f"a principal that does not exist: {missing}"
    return ""


def kms_answer(policy: str) -> str:
    """A key policy as GetKeyPolicy answers it. KMS returns the names of one principal type in an order of its own that changes between two reads, here the
    written order reversed. The statements and every other list keep their order. A text that is no JSON, writes a key
    twice or holds no list of statement objects is answered as it is."""
    try:
        document = json.loads(policy, object_pairs_hook=unique_keys, parse_constant=no_constant)
        principals = [statement["Principal"] for statement in document["Statement"] if isinstance(statement.get("Principal"), dict)]
    except (ValueError, TypeError, KeyError, AttributeError):
        return policy
    for principal in principals:
        principal.update({kind: names[::-1] for kind, names in principal.items() if isinstance(names, list)})
    return json.dumps(document)


class Refused(ValueError):
    """A request that does not decode into the input of its operation or breaks a constraint of the model, named by the member's path and the constraint."""

    def __init__(self, path: str, kind: str) -> None:
        super().__init__(f"{path}: {kind}")


@cache
def iam_model() -> ServiceModel:
    """The IAM service model of the installed botocore, read from its data files with no session and no credentials. Every pattern of a modelled operation
    is compiled once here, so a pattern that ``model_pattern`` cannot take stops the stand-in instead of passing."""
    model = ServiceModel(Loader().load_service_model("iam", "service-2"), "iam")
    shapes: list[Shape] = [input_shape(model, operation) for operation in IAM_OPERATIONS]
    while shapes:
        shape = shapes.pop()
        if "pattern" in shape.metadata:
            model_pattern(shape.metadata["pattern"])
        if shape.type_name == "structure":
            shapes += list(cast(StructureShape, shape).members.values())
        elif shape.type_name == "list":
            shapes.append(cast(ListShape, shape).member)
    return model


def input_shape(model: ServiceModel, operation: str) -> Shape:
    """The input shape of one operation of the model; an operation without one is refused."""
    shape = model.operation_model(operation).input_shape
    if shape is None:
        raise ValueError(f"{operation} has no input in the IAM model")
    return shape


@cache
def category_ranges(major: str) -> str:
    """The code point ranges of one Unicode major category (``L``, ``N`` or ``Z``) as the inside of a Python character class."""
    ranges, start = [], None
    for point in range(sys.maxunicode + 2):
        inside = point <= sys.maxunicode and unicodedata.category(chr(point)).startswith(major)
        if inside and start is None:
            start = point
        elif not inside and start is not None:
            ranges.append(f"\\U{start:08x}-\\U{point - 1:08x}")
            start = None
    return "".join(ranges)


@cache
def model_pattern(pattern: str) -> re.Pattern[str]:
    """A pattern of the model, in Java syntax, for Python: ``\\w``, ``\\d`` and ``\\s`` are ASCII as in Java, and ``\\p{L}``, ``\\p{N}`` and ``\\p{Z}`` inside
    a character class become the ranges of that Unicode category. Any other property form is refused."""
    outside = re.sub(r"\[(?:\\.|[^\]\\])*\]", "", pattern)
    translated = re.sub(r"\\p\{([LNZ])\}", lambda found: category_ranges(found.group(1)), pattern)
    if re.search(r"\\[pP]", outside) or re.search(r"\\[pP]", translated):
        raise ValueError(f"a pattern of the IAM model that the stand-in cannot read: {pattern}")
    return re.compile(translated, re.ASCII)


def decode(shape: Shape, items: Mapping[tuple[str, ...], str], path: str = "") -> Any:
    """The value of ``shape`` from the query keys below it, each split at its dots: a structure by its members, a list by ``member.N`` from 1 without gaps
    (``Name=`` for an empty list), a scalar by its whole key. A key that does not decode exactly is refused."""
    if shape.type_name == "structure":
        names = {member.serialization.get("name", name): name for name, member in cast(StructureShape, shape).members.items()}
        groups: dict[str, dict[tuple[str, ...], str]] = {}
        for key, text in items.items():
            if not key:
                raise Refused(path, "form")
            groups.setdefault(key[0], {})[key[1:]] = text
        if unknown := sorted(set(groups) - set(names)):
            raise Refused(f"{path}.{unknown[0]}" if path else unknown[0], "unknown")
        members = cast(StructureShape, shape).members
        return {names[sent]: decode(members[names[sent]], group, f"{path}.{sent}" if path else sent) for sent, group in groups.items()}
    if shape.type_name == "list":
        element = cast(ListShape, shape).member
        tag = element.serialization.get("name", "member")
        if shape.serialization.get("flattened"):
            raise Refused(path, "form")
        if dict(items) == {(): ""}:
            return []
        elements: dict[int, dict[tuple[str, ...], str]] = {}
        for key, text in items.items():
            if len(key) < 2 or key[0] != tag or not re.fullmatch(r"[1-9][0-9]*", key[1]):
                raise Refused(path, "form")
            elements.setdefault(int(key[1]), {})[key[2:]] = text
        if sorted(elements) != list(range(1, len(elements) + 1)):
            raise Refused(path, "form")
        return [decode(element, elements[number], f"{path}.{tag}.{number}") for number in sorted(elements)]
    if set(items) != {()}:
        raise Refused(path, "form")
    text = items[()]
    if shape.type_name == "string":
        return text
    if shape.type_name in ("integer", "long") and re.fullmatch(r"-?[0-9]+", text):
        return int(text)
    if shape.type_name == "boolean" and text in ("true", "false"):
        return text == "true"
    raise Refused(path, "form")


def validate(shape: Shape, value: Any, path: str = "") -> None:
    """Every constraint that the model states for ``shape`` and each member below it, in this order: required, min, max, pattern, enum."""
    meta = shape.metadata
    if shape.type_name == "structure":
        members = cast(StructureShape, shape).members
        for name in cast(StructureShape, shape).required_members:
            if name not in value:
                raise Refused(f"{path}.{name}" if path else name, "required")
        for name, item in value.items():
            validate(members[name], item, f"{path}.{name}" if path else name)
        return
    size = len(value) if shape.type_name in ("string", "list") else value
    if "min" in meta and size < meta["min"]:
        raise Refused(path, "min")
    if "max" in meta and size > meta["max"]:
        raise Refused(path, "max")
    if shape.type_name == "list":
        element = cast(ListShape, shape).member
        for number, item in enumerate(value, 1):
            validate(element, item, f"{path}.{element.serialization.get('name', 'member')}.{number}")
    if "pattern" in meta and not model_pattern(meta["pattern"]).fullmatch(value):
        raise Refused(path, "pattern")
    if "enum" in meta and value not in meta["enum"]:
        raise Refused(path, "enum")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    # Terraform opens ten connections at once. The default queue of five loses some, and a create that is sent again may find its own role.
    request_queue_size = 128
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
    """The policy of the project bucket with access logging on for one reader (``role/NAME`` or ``user/NAME``) of the account: the transport deny the bucket
    always has and the three statements of the log prefix that ``infra/logging.tf`` writes."""
    project = f"arn:aws:s3:::{bucket}"
    logs = f"{project}/data_bucket_logs/*"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [project, f"{project}/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            },
            {
                "Sid": "DenyLogPrefixWritesExceptLogDelivery",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:PutObject"],
                "Resource": [logs],
                "Condition": {"StringNotEquals": {"aws:PrincipalServiceName": "logging.s3.amazonaws.com"}},
            },
            {
                "Sid": "AllowLogDeliveryFromTheProjectBucket",
                "Effect": "Allow",
                "Principal": {"Service": "logging.s3.amazonaws.com"},
                "Action": "s3:PutObject",
                "Resource": logs,
                "Condition": {"ArnLike": {"aws:SourceArn": project}, "StringEquals": {"aws:SourceAccount": account}},
            },
            {
                "Sid": "DenyLogReadsToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging"],
                "Resource": [logs],
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [f"arn:aws:iam::{account}:{reader}"]}},
            },
        ],
    }


def planned_rule(identifier: str, prefix: str, expiration: list[dict[str, Any]], noncurrent_days: int | None = None) -> dict[str, Any]:
    """One lifecycle rule as ``terraform show -json`` writes it for the AWS provider 6 (the shape of ``state_migration_native_plans.json``)."""
    noncurrent = [] if noncurrent_days is None else [{"newer_noncurrent_versions": None, "noncurrent_days": noncurrent_days}]
    return {
        "abort_incomplete_multipart_upload": [],
        "expiration": expiration,
        "filter": [{"and": [], "object_size_greater_than": None, "object_size_less_than": None, "prefix": prefix, "tag": []}],
        "id": identifier,
        "noncurrent_version_expiration": noncurrent,
        "noncurrent_version_transition": [],
        "prefix": "",
        "status": "Enabled",
        "transition": [],
    }


def logging_plan_changes(bucket: str, reader: str, actions: Mapping[str, list[str]], account: str = ACCOUNT) -> list[dict[str, Any]]:
    """The resource changes of a saved plan that turns the access logging of the project bucket on for one reader, each with the given actions and with the
    before and after that ``terraform show -json`` writes for it. A resource with the action ``no-op`` holds its after as its before. An address that is not one
    of the three logging resources holds only its actions."""
    delivered = logs_policy(bucket, reader, account)
    plain = {**delivered, "Statement": delivered["Statement"][:1]}
    kept = [planned_rule("expire_postgres_backups", "pg_backups/", [{"date": None, "days": 30, "expired_object_delete_marker": False}], 1)]
    logs = [
        planned_rule("expire_access_logs", "data_bucket_logs/", [{"date": None, "days": 30, "expired_object_delete_marker": False}], 1),
        planned_rule("clear_access_log_delete_markers", "data_bucket_logs/", [{"date": None, "days": 0, "expired_object_delete_marker": True}]),
    ]
    named = {"bucket": bucket, "id": bucket}
    values: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
        "aws_s3_bucket_policy.tls": ({**named, "policy": json.dumps(plain)}, {**named, "policy": json.dumps(delivered)}),
        "aws_s3_bucket_lifecycle_configuration.data": ({**named, "rule": kept}, {**named, "rule": [*kept, *logs]}),
        "aws_s3_bucket_logging.data[0]": (
            {**named, "target_bucket": f"{bucket}-logs", "target_prefix": "data_bucket_logs/"},
            {**named, "target_bucket": bucket, "target_prefix": "data_bucket_logs/"},
        ),
    }
    changes = []
    for address, verbs in actions.items():
        change: dict[str, Any] = {"actions": list(verbs)}
        if address in values:
            # A copy of each side, as in a plan document: an edit of one side leaves the other as it is.
            before, after = json.loads(json.dumps(values[address]))
            found = json.loads(json.dumps(after)) if verbs == ["no-op"] else None if verbs == ["create"] else before
            change |= {"before": found, "after": after, "after_unknown": {}}
        changes.append({"address": address, "change": change})
    return changes


def key_plan(bucket: str, project: str, region: str, environment: str = "dev") -> dict[str, Any]:
    """The resource and output changes of the saved plan that creates the data key and its alias, with the fields that ``terraform show -json`` writes for the
    AWS provider 6 (a targeted plan of ``infra/kms.tf``)."""
    key = {
        "bypass_policy_lockout_safety_check": False,
        "custom_key_store_id": None,
        "customer_master_key_spec": "SYMMETRIC_DEFAULT",
        "deletion_window_in_days": 30,
        "description": f"Encryption of every write to the {bucket} data bucket ({project}, {environment}). Existing versions stay SSE-S3.",
        "enable_key_rotation": True,
        "is_enabled": True,
        "key_usage": "ENCRYPT_DECRYPT",
        "multi_region": False,
        "policy": json.dumps({"Version": "2012-10-17", "Statement": []}),
        "region": region,
        "rotation_period_in_days": 365,
        "tags": None,
        "tags_all": {"Environment": environment, "Project": project},
        "timeouts": None,
        "xks_key_id": None,
    }
    alias = {"name": f"alias/{project}_data_{environment}", "region": region}
    unknown = {
        "aws_kms_key.data[0]": {"arn": True, "id": True, "key_id": True, "tags_all": {}},
        "aws_kms_alias.data[0]": {name: True for name in ("arn", "id", "name_prefix", "target_key_arn", "target_key_id")},
    }
    changes = [
        {"address": address, "change": {"actions": ["create"], "before": None, "after": after, "after_unknown": unknown[address]}}
        for address, after in (("aws_kms_key.data[0]", key), ("aws_kms_alias.data[0]", alias))
    ]
    outputs = {
        "data_key_arn": {"actions": ["create"], "before": None, "after_unknown": True},
        "data_key_alias": {"actions": ["create"], "before": None, "after": alias["name"], "after_unknown": False},
    }
    return {"resource_changes": changes, "output_changes": outputs}


# The first path element of every S3 Control call.
S3_CONTROL = "v20180820"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Why the stand-in refused the request in hand, empty when it did not, and the IAM action of the request in hand.
    refusal = ""
    action = ""
    status = 0
    # The role, kind, key and query of the request in hand, None once it is recorded.
    unrecorded: tuple[str, str, str, tuple[str, ...]] | None = None

    def log_message(self, format: str, *args: Any) -> None:
        return

    @property
    def bucket(self) -> StateBucket:
        return cast(Server, self.server).stand_in

    def role(self) -> str:
        match = SIGNING_KEY.search(self.headers.get("Authorization", ""))
        return self.bucket.roles.get(match.group(1), "unknown") if match else "anonymous"

    def record_once(self) -> None:
        """Record the request in hand with the status chosen for it. It runs before the answer leaves, so a client that has its answer finds the record."""
        if self.unrecorded is None:
            return
        request, self.unrecorded = self.unrecorded, None
        refusal = self.refusal or ("" if self.status else "NoAnswer: the stand-in raised before it chose an answer")
        self.bucket.record(Seen(*request, self.status), refusal)

    def reply(self, status: int, body: bytes = b"", content_type: str = XML, headers: dict[str, str] | None = None) -> int:
        self.status = status
        self.record_once()
        if self.refusal and self.action in self.bucket.faults.broken_answer_once:
            self.bucket.faults.broken_answer_once.discard(self.action)
            raise BrokenPipeError(f"the answer to {self.action} was lost")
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
        """Route one request by its parsed fields: the SSM parameter by its target, the EC2 offerings and STS by the single ``Action`` of a form body, every
        other form body with an ``Action`` or a ``Version`` field as IAM (which refuses an envelope that is not one ``Action`` and the one IAM ``Version``),
        everything else as S3. Every request is recorded with its role, the status that the stand-in chose and, when it refused the request, the reason. The
        record is written before the answer (``record_once``): a write that breaks loses no refusal, and a request that the stand-in answered with no status
        (it raised before its answer) is recorded as refused."""
        parts = urlsplit(self.path)
        query = parse_qs(parts.query, keep_blank_values=True)
        role, method, target = self.role(), self.command, self.headers.get("X-Amz-Target")
        self.refusal, self.action, self.status = "", "", 0
        sent = self.read_body().decode() if method == "POST" else ""
        try:
            pairs = parse_qsl(sent, keep_blank_values=True, strict_parsing=True) if method == "POST" and target is None and sent else []
        except ValueError:
            pairs = []
        actions, versions = ([value for name, value in pairs if name == field] for field in ("Action", "Version"))
        names = [value for name, value in pairs if name == "RoleName"]
        name, _, key = parts.path.lstrip("/").partition("/")
        seen_query: tuple[str, ...]
        if target == "AmazonSSM.GetParameter" or actions == ["DescribeInstanceTypeOfferings"]:
            kind, seen_key, seen_query = "READ", "", ("SSM" if target else "EC2",)
        elif target is not None and target.startswith(KMS_TARGET):
            kind, seen_key, seen_query = "KMS", "", (target.removeprefix(KMS_TARGET),)
        elif actions == ["GetCallerIdentity"] and IAM_VERSION not in versions:
            kind, seen_key, seen_query = "STS", "", ("GetCallerIdentity",)
        elif actions or versions:
            kind, seen_key, seen_query = "IAM", names[0] if len(names) == 1 else "", tuple(actions)
        else:
            kind, seen_key, seen_query = method, key, tuple(sorted(query))
        self.unrecorded = (role, kind, seen_key, seen_query)
        try:
            if kind == "READ":
                self.public_read(sent, pairs)
            elif kind == "KMS":
                self.kms_read(role, seen_query[0], sent)
            elif kind == "IAM":
                with self.bucket.guard:
                    self.iam_call(role, pairs)
            elif kind == "STS" and "GetCallerIdentity" in self.bucket.faults.unavailable_once:
                self.action = "GetCallerIdentity"
                self.bucket.faults.unavailable_once.discard(self.action)
                self.refusal = f"ServiceUnavailable: {self.action} once"
                error = f"<Error><Type>Receiver</Type><Code>ServiceUnavailable</Code><Message>stand-in: {self.action} once</Message></Error>"
                self.reply(503, f"<ErrorResponse>{error}<RequestId>stand-in</RequestId></ErrorResponse>".encode())
            elif kind == "STS":
                account, arn = self.bucket.identities.get(role, (ACCOUNT, "arn:aws:iam::" + ACCOUNT + ":user/unknown"))
                body = (
                    '<GetCallerIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><GetCallerIdentityResult>'
                    f"<Arn>{arn}</Arn><UserId>AIDASTANDIN</UserId><Account>{account}</Account></GetCallerIdentityResult>"
                    "<ResponseMetadata><RequestId>stand-in</RequestId></ResponseMetadata></GetCallerIdentityResponse>"
                )
                self.reply(200, body.encode())
            else:
                self.dispatch(role, method, name, key, query)
        finally:
            self.record_once()

    def iam_call(self, role: str, pairs: list[tuple[str, str]]) -> int:
        """One IAM call of the role apply. The body decodes into the input of its operation in the installed IAM model and must meet every constraint that
        the model states, at every depth (``decode``, ``validate``). An operation outside ``IAM_OPERATIONS`` and a list filter are refused as not modelled.
        Then it refuses what the service refuses in a role plan: a document outside the closed form of ``parse_policy``, a trusted principal, boundary, policy
        or role that does not exist, an issuer with a query, a fragment, a port or no https, a tag key written twice, a name that exists and a full quota. It
        keeps every member that it accepts and answers it back."""
        store = self.bucket

        def failed(status: int, code: str, reason: str) -> int:
            self.refusal = f"{code}: {reason}"
            error = f"<Error><Type>Sender</Type><Code>{code}</Code><Message>stand-in: {escape(reason)}</Message></Error>"
            return self.reply(status, f"<ErrorResponse>{error}<RequestId>stand-in</RequestId></ErrorResponse>".encode())

        def members(tag: str, items: list[str]) -> str:
            return f"<{tag}>{''.join(f'<member>{item}</member>' for item in items)}</{tag}><IsTruncated>false</IsTruncated>"

        def described(made: Mapping[str, Any]) -> str:
            """The path, the description and the tags of a create call, as each read answers them."""
            tags = "".join(f"<member><Key>{escape(tag['Key'])}</Key><Value>{escape(tag['Value'])}</Value></member>" for tag in made.get("Tags", []))
            text = f"<Description>{escape(made['Description'])}</Description>" if "Description" in made else ""
            return f"<Path>{escape(made.get('Path', '/'))}</Path>{text}<Tags>{tags}</Tags><CreateDate>2026-12-17T00:00:00Z</CreateDate>"

        actions = [value for name, value in pairs if name == "Action"]
        action = self.action = actions[0] if len(actions) == 1 else ""
        if role != "administrator":
            return failed(403, "AccessDenied", "only the administrator calls IAM")
        if [value for name, value in pairs if name == "Version"] != [IAM_VERSION]:
            return failed(400, "ValidationError", f"{action or 'no single Action'}: the envelope needs one Version {IAM_VERSION}")
        if action in store.faults.unavailable_once:
            store.faults.unavailable_once.discard(action)
            return failed(503, "ServiceUnavailable", f"{action} once")
        if action not in IAM_OPERATIONS:
            return failed(400, "NotModelled", action or "no single Action")
        shape = input_shape(iam_model(), action)
        items = {tuple(name.split(".")): value for name, value in pairs if name not in ("Action", "Version")}
        try:
            if twice := sorted({name for name, _ in pairs if sum(other == name for other, _ in pairs) > 1}):
                raise Refused(twice[0], "twice")
            fields = decode(shape, items)
            validate(shape, fields)
        except Refused as error:
            return failed(400, "ValidationError", f"{action} {error}")
        if filters := sorted(LIST_FILTERS & set(fields)):
            return failed(400, "NotModelled", f"{action} with {', '.join(filters)}: the stand-in answers whole lists")
        keys = [tag["Key"].casefold() for tag in fields.get("Tags", [])]
        if len(set(keys)) != len(keys):
            return failed(400, "InvalidInput", "a tag key is written twice")
        found, document = store.iam_roles.get(fields.get("RoleName", "")), fields.get("PolicyDocument")
        if "RoleName" in fields and found is None and action != "CreateRole":
            return failed(404, "NoSuchEntity", f"no role {fields['RoleName']}")
        try:
            if document is not None:
                parse_policy(document, "identity")
        except PolicyFormError as error:
            return failed(400, "MalformedPolicyDocument", f"{fields['PolicyName']}: {error}")
        answer = ""
        if action == "CreateRole":
            trust, boundary = fields["AssumeRolePolicyDocument"], fields.get("PermissionsBoundary")
            if fields["RoleName"].casefold() in {name.casefold() for name in store.iam_roles}:
                return failed(409, "EntityAlreadyExists", fields["RoleName"])
            if reason := untrusted(trust, {"AWS": store.iam_principals(), "Federated": set(store.iam_providers), "Service": TRUSTED_SERVICES}):
                return failed(400, "MalformedPolicyDocument", f"the trust document of {fields['RoleName']}: {reason}")
            if size(trust) > TRUST_SIZE:
                return failed(409, "LimitExceeded", f"the trust document of {fields['RoleName']}")
            if boundary is not None and boundary not in store.iam_boundaries:
                return failed(404, "NoSuchEntity", f"{boundary} does not exist or is not attachable")
            found = store.iam_roles[fields["RoleName"]] = IamRole(fields)
        if action in ("CreateRole", "GetRole") and found is not None:
            boundary = found.form.get("PermissionsBoundary", "")
            kind = "<PermissionsBoundaryType>Policy</PermissionsBoundaryType>"
            limit = f"<PermissionsBoundary>{kind}<PermissionsBoundaryArn>{boundary}</PermissionsBoundaryArn></PermissionsBoundary>" if boundary else ""
            trust = quote(found.form["AssumeRolePolicyDocument"], safe="")
            answer = (
                f"<Role><RoleName>{found.form['RoleName']}</RoleName><RoleId>AROASTANDIN</RoleId><Arn>{escape(found.arn)}</Arn>{described(found.form)}"
                f"<MaxSessionDuration>{found.form.get('MaxSessionDuration', 3600)}</MaxSessionDuration>"
                f"<AssumeRolePolicyDocument>{trust}</AssumeRolePolicyDocument>{limit}</Role>"
            )
        elif action == "PutRolePolicy" and found is not None:
            inline = {**found.inline, fields["PolicyName"]: fields["PolicyDocument"]}
            if sum(map(size, inline.values())) > INLINE_SIZE:
                return failed(409, "LimitExceeded", f"the inline policies of {fields['RoleName']}")
            found.inline = inline
        elif action == "GetRolePolicy" and found is not None:
            if fields["PolicyName"] not in found.inline:
                return failed(404, "NoSuchEntity", fields["PolicyName"])
            text = quote(found.inline[fields["PolicyName"]], safe="")
            answer = f"<RoleName>{fields['RoleName']}</RoleName><PolicyName>{fields['PolicyName']}</PolicyName><PolicyDocument>{text}</PolicyDocument>"
        elif action == "ListRolePolicies" and found is not None:
            answer = members("PolicyNames", sorted(found.inline))
        elif action == "AttachRolePolicy" and found is not None:
            if fields["PolicyArn"] not in store.iam_policies:
                return failed(404, "NoSuchEntity", f"{fields['PolicyArn']} does not exist or is not attachable")
            if len(found.attached | {fields["PolicyArn"]}) > ATTACHED_POLICIES:
                return failed(409, "LimitExceeded", f"the attached policies of {fields['RoleName']}")
            found.attached.add(fields["PolicyArn"])
        elif action == "ListAttachedRolePolicies" and found is not None:
            names = [(store.iam_policies[arn]["PolicyName"], escape(arn)) for arn in sorted(found.attached)]
            answer = members("AttachedPolicies", [f"<PolicyName>{name}</PolicyName><PolicyArn>{arn}</PolicyArn>" for name, arn in names])
        elif action in ("CreatePolicy", "GetPolicy", "GetPolicyVersion"):
            made = iam_arn("policy", fields.get("Path", "/"), fields["PolicyName"]) if action == "CreatePolicy" else fields["PolicyArn"]
            if document is not None:
                taken = {arn.rsplit("/", 1)[1].casefold() for arn in {*store.iam_policies, *store.iam_boundaries}}
                if fields["PolicyName"].casefold() in taken:
                    return failed(409, "EntityAlreadyExists", made)
                if size(document) > MANAGED_SIZE:
                    return failed(409, "LimitExceeded", made)
                store.iam_policies[made] = fields
            if made not in store.iam_policies or fields.get("VersionId", "v1") != "v1":
                return failed(404, "NoSuchEntity", made)
            policy = store.iam_policies[made]
            if action == "GetPolicyVersion":
                text = quote(policy["PolicyDocument"], safe="")
                answer = f"<PolicyVersion><Document>{text}</Document><VersionId>v1</VersionId><IsDefaultVersion>true</IsDefaultVersion></PolicyVersion>"
            else:
                holders = sum(made in holder.attached for holder in store.iam_roles.values())
                answer = (
                    f"<Policy><PolicyName>{policy['PolicyName']}</PolicyName><PolicyId>ANPASTANDIN</PolicyId><Arn>{escape(made)}</Arn>{described(policy)}"
                    f"<DefaultVersionId>v1</DefaultVersionId><AttachmentCount>{holders}</AttachmentCount></Policy>"
                )
        elif action == "CreateOpenIDConnectProvider":
            try:
                issuer = urlsplit(fields["Url"])
            except ValueError:
                return failed(400, "ValidationError", f"{action} Url: the issuer is no URL")
            if issuer.scheme != "https" or not re.fullmatch(r"[A-Za-z0-9.-]+", issuer.netloc) or fields["Url"] != f"https://{issuer.netloc}{issuer.path}":
                return failed(400, "ValidationError", f"{action} Url: an issuer is https with a host and a path only")
            made = iam_arn("oidc-provider", "/", fields["Url"].removeprefix("https://"))
            if made in store.iam_providers:
                return failed(409, "EntityAlreadyExists", made)
            store.iam_providers[made] = fields
            answer = f"<OpenIDConnectProviderArn>{escape(made)}</OpenIDConnectProviderArn>"
        elif action == "GetOpenIDConnectProvider":
            provider = store.iam_providers.get(fields["OpenIDConnectProviderArn"])
            if provider is None:
                return failed(404, "NoSuchEntity", fields["OpenIDConnectProviderArn"])
            clients, prints = ("".join(f"<member>{escape(value)}</member>" for value in provider.get(name, [])) for name in ("ClientIDList", "ThumbprintList"))
            answer = (
                f"<Url>{escape(provider['Url'].removeprefix('https://'))}</Url><ClientIDList>{clients}</ClientIDList><ThumbprintList>{prints}</ThumbprintList>"
                f"{described(provider)}"
            )
        body = f"<{action}Result>{answer}</{action}Result><ResponseMetadata><RequestId>stand-in</RequestId></ResponseMetadata>"
        return self.reply(200, f'<{action}Response xmlns="https://iam.amazonaws.com/doc/{IAM_VERSION}/">{body}</{action}Response>'.encode())

    def kms_read(self, role: str, action: str, sent: str) -> int:
        """DescribeKey and GetKeyPolicy of the data key, by its ARN, for a signed caller: the reads that record the cutover's stages. Every other action, a
        body that is not one exact request and a key that does not exist are refused and recorded."""
        kind = "application/x-amz-json-1.1"

        def failed(status: int, code: str) -> int:
            self.refusal = f"{code}: KMS {action}"
            return self.reply(status, json.dumps({"__type": code, "message": "stand-in"}).encode(), kind)

        try:
            request = json.loads(sent, object_pairs_hook=unique_keys, parse_constant=no_constant)
        except ValueError:
            return failed(400, "ValidationException")
        wanted = {"KeyId"} if action == "DescribeKey" else {"KeyId", "PolicyName"}
        if action not in ("DescribeKey", "GetKeyPolicy") or not isinstance(request, dict) or set(request) != wanted:
            return failed(400, "NotModelled")
        if action == "GetKeyPolicy" and request["PolicyName"] != "default":
            return failed(400, "ValidationException")
        if role in ("unknown", "anonymous") or action in self.bucket.kms_denied:
            return failed(400, "AccessDeniedException")
        policy = self.bucket.kms_keys.get(request["KeyId"]) if isinstance(request["KeyId"], str) else None
        if policy is None:
            return failed(400, "NotFoundException")
        if action == "GetKeyPolicy":
            return self.reply(200, json.dumps({"Policy": kms_answer(policy), "PolicyName": "default"}).encode(), kind)
        metadata = {"AWSAccountId": ACCOUNT, "Arn": request["KeyId"], "KeyId": request["KeyId"].rsplit("/", 1)[1], "Enabled": True, "KeyState": "Enabled"}
        return self.reply(200, json.dumps({"KeyMetadata": metadata}).encode(), kind)

    def public_read(self, sent: str, pairs: list[tuple[str, str]]) -> int:
        """The two public facts that the IAM plan reads: the AMI of the host from its SSM parameter and the zones that offer one instance type. Another
        parameter does not exist; another shape of either request (a field written twice, an unknown field, a value of another type) is refused as not
        modelled."""
        if pairs:
            form = dict(pairs)
            kind = form.pop("Filter.1.Value.1", "")
            if (
                len(form) + 1 != len(pairs)
                or not kind
                or form
                != {"Action": "DescribeInstanceTypeOfferings", "Version": "2016-11-15", "LocationType": "availability-zone", "Filter.1.Name": "instance-type"}
            ):
                self.refusal = "NotModelled: the offerings of another shape"
                return self.reply(400, b"<Response><Errors><Error><Code>NotModelled</Code><Message>stand-in</Message></Error></Errors></Response>")
            offers = "".join(
                f"<item><instanceType>{escape(kind)}</instanceType><locationType>availability-zone</locationType><location>us-west-2{zone}</location></item>"
                for zone in "abc"
            )
            answer = '<DescribeInstanceTypeOfferingsResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><requestId>stand-in</requestId>'
            return self.reply(200, f"{answer}<instanceTypeOfferingSet>{offers}</instanceTypeOfferingSet></DescribeInstanceTypeOfferingsResponse>".encode())
        try:
            request = json.loads(sent, object_pairs_hook=unique_keys, parse_constant=no_constant)
        except ValueError:
            request = None
        if (
            not isinstance(request, dict)
            or not isinstance(request.get("Name"), str)
            or set(request) - {"Name", "WithDecryption"}
            or not isinstance(request.get("WithDecryption", False), bool)
        ):
            self.refusal = "NotModelled: a parameter read of another shape"
            return self.reply(400, json.dumps({"__type": "NotModelled"}).encode(), "application/x-amz-json-1.1")
        if request["Name"] != HOST_IMAGE:
            self.refusal = f"ParameterNotFound: {request['Name']}"
            return self.reply(400, json.dumps({"__type": "ParameterNotFound"}).encode(), "application/x-amz-json-1.1")
        parameter = {
            "Name": HOST_IMAGE,
            "Type": "String",
            "Value": "ami-0123456789abcdef0",
            "Version": 1,
            "ARN": f"arn:aws:ssm:us-west-2::parameter{HOST_IMAGE}",
        }
        return self.reply(200, json.dumps({"Parameter": parameter}).encode(), "application/x-amz-json-1.1")

    def dispatch(self, role: str, method: str, name: str, key: str, query: dict[str, list[str]]) -> int:
        if name == S3_CONTROL and key.startswith("tags/"):
            # The policies of the project user hold none of the three S3 Control tag actions. On this answer the provider uses the bucket's own tag calls.
            error = self.tag_denial(role, {"GET": "ListTagsForResource", "POST": "TagResource", "DELETE": "UntagResource"}.get(method, method))
            return self.reply(403, f"<ErrorResponse>{error}<RequestId>stand-in</RequestId></ErrorResponse>".encode())
        if not self.bucket.name and not key and not query and method == "PUT":
            return self.create_bucket(role, name)
        if name in self.bucket.other_policies and not key and method == "GET" and "policy" in query:
            policy = self.bucket.other_policies[name]
            if self.bucket.faults.deny_all or role in ("unknown", "anonymous"):
                return self.error(403, "AccessDenied")
            return self.error(404, "NoSuchBucketPolicy") if policy is None else self.reply(200, json.dumps(policy).encode(), "application/json")
        if name != self.bucket.name:
            return self.error(*self.bucket.faults.absent)
        if not key:
            return self.bucket_call(role, method, query)
        if not self.allowed(role, key):
            self.read_body()
            return self.error(403, "AccessDenied")
        store = self.bucket
        with store.guard:
            if method == "PUT":
                body = self.read_body()
                # Before the cutover the policy lets a put name SSE-S3 or nothing; once the cutover requires the data key (``data_key`` is set), a put that
                # does not name SSE-KMS with exactly that key is denied, whatever else it names.
                encryption = self.headers.get("x-amz-server-side-encryption")
                named_key = self.headers.get("x-amz-server-side-encryption-aws-kms-key-id")
                if store.data_key is not None:
                    if encryption != "aws:kms" or named_key != store.data_key:
                        return self.error(403, "AccessDenied")
                elif encryption not in (None, "AES256") or named_key is not None:
                    return self.error(403, "AccessDenied")
                store.puts_naming.append((key, encryption, named_key))
                if key in store.faults.drop_put:
                    self.close_connection = True
                    return 0
                if key in store.faults.race_put:
                    store.objects[key] = store.faults.race_put.pop(key)
                if self.headers.get("If-None-Match") == "*" and key in store.objects:
                    return self.error(412, "PreconditionFailed")
                match = self.headers.get("If-Match")
                if match is not None and (key not in store.objects or match != '"' + hashlib.md5(store.objects[key], usedforsecurity=False).hexdigest() + '"'):
                    return self.error(412, "PreconditionFailed")
                store.objects[key] = body
                store.encryption[key] = (encryption, named_key)
                return self.reply(200, headers={"ETag": '"' + hashlib.md5(body, usedforsecurity=False).hexdigest() + '"'})
            if method in ("GET", "HEAD"):
                if key not in store.objects:
                    return self.error(404, "NoSuchKey")
                body = store.objects[key]
                if method == "GET":
                    store.reads[key] = store.reads.get(key, 0) + 1
                    if key in store.faults.deny_get_after and store.reads[key] > store.faults.deny_get_after[key]:
                        return self.error(403, "AccessDenied")
                    if key in store.faults.replace_get and store.reads[key] == store.faults.replace_get[key][0]:
                        body = store.faults.replace_get[key][1]
                if key in store.faults.corrupt_get or (key in store.faults.corrupt_get_after and store.reads[key] > store.faults.corrupt_get_after[key]):
                    body = body.replace(b'"serial": ', b'"serial": 9')
                headers = {"ETag": '"' + hashlib.md5(body, usedforsecurity=False).hexdigest() + '"', "Content-Length": str(len(body))}
                stored_encryption, stored_key = store.encryption.get(key, (None, None))
                if stored_encryption is not None:
                    headers["x-amz-server-side-encryption"] = stored_encryption
                if stored_key is not None:
                    headers["x-amz-server-side-encryption-aws-kms-key-id"] = stored_key
                # The answer is written here and not through reply, so the status is chosen and recorded here.
                self.status = 200
                self.record_once()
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
                if store.versioning == "Enabled":
                    store.history.add(key)
                return self.reply(204)
        self.refusal = f"MethodNotAllowed: {method} of an object"
        return self.error(405, "MethodNotAllowed")

    def tag_denial(self, role: str, asked: str) -> str:
        arn = self.bucket.identities.get(role, (ACCOUNT, role))[1]
        return f"<Error><Code>AccessDenied</Code><Message>User: {arn} is not authorized to perform: s3:{asked}</Message></Error>"

    def create_bucket(self, role: str, name: str) -> int:
        """CreateBucket in an account that holds no bucket. A create that carries tags needs ``s3:TagResource``, which no policy of the project user holds: on
        this answer the AWS provider creates the bucket without tags and writes them with the bucket's own tag call."""
        store = self.bucket
        body = self.read_body()
        if store.faults.deny_all or role in ("unknown", "anonymous"):
            return self.error(403, "AccessDenied")
        if b"<Tags>" in body:
            return self.reply(403, self.tag_denial(role, "TagResource").encode())
        store.name, store.versioning, store.policy, store.lifecycle_document = name, "", None, None
        store.tags, store.settings, store.lifecycle_minimum, store.logging, store.history = {}, {}, {}, None, set()
        return self.reply(200, headers={"Location": f"/{name}"})

    def bucket_call(self, role: str, method: str, query: dict[str, list[str]]) -> int:
        store = self.bucket
        if store.faults.deny_all or role in ("unknown", "anonymous"):
            return self.error(403, "AccessDenied")
        if self.headers.get("x-amz-expected-bucket-owner", store.owner) != store.owner:
            return self.error(403, "AccessDenied")
        if method == "DELETE" and not query:
            # No policy of the project user holds s3:DeleteBucket, and S3 removes only a bucket without an object, an old version and a delete marker.
            if role != "administrator":
                return self.error(403, "AccessDenied")
            if store.objects or store.history:
                return self.error(409, "BucketNotEmpty")
            store.name = ""
            return self.reply(204)
        if method == "PUT" and store.faults.deny_setting & query.keys():
            self.read_body()
            return self.error(403, "AccessDenied")
        part = next((name for name in UNSET if name in query), None)
        if method == "PUT" and (part in PUT_WHOLE or "versioning" in query):
            body = self.read_body()
            if part is None:
                store.versioning = str(ElementTree.fromstring(body).findtext("{*}Status"))
            else:
                store.settings[part] = body
            return self.reply(200)
        if method == "PUT" and ("policy" in query or "lifecycle" in query):
            body = self.read_body()
            if "policy" in query:
                try:
                    parse_policy(body.decode(), "resource")
                except (PolicyFormError, UnicodeDecodeError) as error:
                    self.refusal = f"MalformedPolicy: {error}"
                    return self.error(400, "MalformedPolicy")
                store.policy = json.loads(body)
                return self.reply(204)
            store.lifecycle_document = body
            store.lifecycle_minimum = {name: value for name in (MINIMUM_SIZE,) if (value := self.headers.get(name))}
            return self.reply(200, headers=store.lifecycle_minimum)
        if method == "PUT" and "logging" in query:
            sent = ElementTree.fromstring(self.read_body())
            store.logging = (str(sent.findtext(".//{*}TargetBucket")), str(sent.findtext(".//{*}TargetPrefix")))
            return self.reply(200)
        if method == "PUT" and "tagging" in query:
            sent = ElementTree.fromstring(self.read_body())
            store.tags = {str(tag.findtext("{*}Key")): str(tag.findtext("{*}Value")) for tag in sent.iterfind(".//{*}Tag")}
            return self.reply(204)
        if method == "HEAD" and not query:
            return self.reply(200, headers={"x-amz-bucket-region": "us-west-2"})
        if method != "GET":
            self.refusal = f"MethodNotAllowed: {method} of the bucket"
            return self.error(405, "MethodNotAllowed")
        if "versioning" in query:
            # S3 sends no status for a bucket whose versioning was never set.
            status = f"<Status>{store.versioning}</Status>" if store.versioning else ""
            return self.reply(200, f'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{status}</VersioningConfiguration>'.encode())
        if part is not None:
            return self.reply(200, store.settings[part]) if part in store.settings else self.error(404, UNSET[part])
        if fixed := next((answer for name, answer in FIXED.items() if name in query), None):
            return self.reply(200, fixed.encode())
        if "tagging" in query:
            tags = "".join(f"<Tag><Key>{escape(name)}</Key><Value>{escape(value)}</Value></Tag>" for name, value in store.tags.items())
            return self.reply(200, f'<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet>{tags}</TagSet></Tagging>'.encode())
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
            text = store.policy if isinstance(store.policy, str) else json.dumps(store.policy)
            return self.reply(200, text.encode(), "application/json")
        if "lifecycle" in query and store.lifecycle_document is not None:
            return self.reply(200, store.lifecycle_document, headers=store.lifecycle_minimum)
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

    def do_CONNECT(self) -> None:
        """A client that takes the stand-in as its proxy asks for a host outside it. Every such host is refused, so the request never leaves the machine."""
        self.refusal = f"NotModelled: a request to {self.path}"
        self.bucket.record(Seen("anonymous", "CONNECT", self.path, (), 403), self.refusal)
        self.reply(403)


class StateBucket:
    """The bucket, its access keys and its recorded requests. Use as a context manager; ``endpoint`` is the loopback URL."""

    def __init__(self, roles: dict[str, str], identities: dict[str, tuple[str, str]] | None = None, name: str = BUCKET) -> None:
        self.name = name
        # The account that owns the bucket. A request that expects another owner is denied, as S3 does. An empty ``name`` is an account without a bucket.
        self.owner = ACCOUNT
        self.settings: dict[str, bytes] = {}
        self.roles = roles
        self.identities = identities or {}
        self.objects: dict[str, bytes] = {}
        # The keys that a delete left an old version and a delete marker of, which S3 keeps while versioning is on.
        self.history: set[str] = set()
        self.seen: list[Seen] = []
        self.refused: list[tuple[Seen, str]] = []
        self.faults = Faults()
        # The ARN every put must name once the cutover requires the data key (None before it) and the encryption headers of each put the stand-in accepted.
        self.data_key: str | None = None
        self.puts_naming: list[tuple[str, str | None, str | None]] = []
        self.encryption: dict[str, tuple[str | None, str | None]] = {}
        self.reads: dict[str, int] = {}
        self.versioning = "Enabled"
        self.tags: dict[str, str] = {}
        self.policy: dict[str, Any] | str | None = None
        self.lifecycle: list[str | dict[str, Any]] = []
        # The lifecycle configuration that a client put, answered as it came; ``lifecycle`` names the rules of a bucket that nobody wrote.
        self.lifecycle_document: bytes | None = None
        self.lifecycle_minimum: dict[str, str] = {}
        self.logging: tuple[str, str] | None = None
        self.other_policies: dict[str, dict[str, Any] | None] = {}
        self.iam_roles: dict[str, IamRole] = {}
        # The ARNs of the managed policies that the administrator made as permissions boundaries before the apply. A role takes no other boundary.
        self.iam_boundaries: set[str] = set()
        self.iam_policies: dict[str, dict[str, Any]] = {}
        self.iam_providers: dict[str, dict[str, Any]] = {}
        # The data key as KMS answers it (its ARN and its key policy) and the KMS actions refused to every caller. Only the two reads that record the
        # cutover's stages are modelled: DescribeKey and GetKeyPolicy.
        self.kms_keys: dict[str, str] = {}
        self.kms_denied: set[str] = set()
        # An IAM call holds the guard while it answers, and the answer records the request under the same guard.
        self.guard = threading.RLock()
        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.stand_in = self
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def iam_principals(self) -> set[str]:
        """The whole ARN of every principal that exists: the account, the users behind the access keys and the roles."""
        return {f"arn:aws:iam::{ACCOUNT}:root", *(arn for _, arn in self.identities.values()), *(role.arn for role in self.iam_roles.values())}

    def record(self, seen: Seen, refusal: str = "") -> None:
        with self.guard:
            self.seen.append(seen)
            if refusal:
                self.refused.append((seen, refusal))

    def refusals(self) -> list[tuple[Seen, str]]:
        """Every request that the stand-in refused, with the reason: an IAM, EC2 or SSM request answered with an error, a bucket policy outside the closed
        form and an S3 method that it does not model. An S3 answer about access or about what the bucket holds (403, 404, 412) is no refusal."""
        with self.guard:
            return list(self.refused)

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
