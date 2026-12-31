"""Read an AWS answer: each reader refuses an answer in another form than the one the code reads, and names a failure without showing a value.

``orchestration/ecs_adapter.py`` keeps its own copy, because the Airflow services mount its files one by one (tests/test_aws_answer_shapes.py compares the two).
"""

from __future__ import annotations

import re
from typing import Any

from botocore.exceptions import ClientError, ConnectTimeoutError, EndpointConnectionError, NoCredentialsError, PartialCredentialsError

from scripts.sdk_logs import DeadlineReached

ERROR_CODE = re.compile(r"[A-Za-z0-9]+")  # the form of an AWS error code: a name such as NoSuchKey or an HTTP status such as 404
CLI_ERROR = "An error occurred "  # how the AWS CLI starts its line about an error that the service answered, after its own name in the newer versions
CLI_NAME = "aws: [ERROR]:"
CLI_ANSWER = (
    rf"(?:{re.escape(CLI_NAME)} )?{CLI_ERROR}\((?P<code>{{code}})\) when calling the {{operation}} operation[^\n]*"
    r"(?:\n+Additional error details:(?:\n[\w.-]+: [^\n]*)+(?:\nUse \"--cli-error-format [^\n]*)?)?"
)
# The failures of a call that never reached the service, so its change cannot land later.
NOT_SENT = (ConnectTimeoutError, EndpointConnectionError, NoCredentialsError, PartialCredentialsError, DeadlineReached)


class MalformedAnswer(ValueError):
    """An AWS answer is not a mapping, lacks a member that the code reads or holds one of another type. The text names the member, never a value."""


def error_code(error: Exception) -> str:
    """The error code that AWS gave when it is text of letters and digits, or the type of any other exception; never a text that can hold a part of an
    answer."""
    response = getattr(error, "response", None)
    details = response.get("Error") if isinstance(response, dict) else None
    code = details.get("Code") if isinstance(details, dict) else None
    return code if isinstance(code, str) and ERROR_CODE.fullmatch(code) else type(error).__name__


def cli_error_code(text: str, operation: str) -> str:
    """The error code that AWS gave to ``operation``, such as GetRole, from the error text of the AWS CLI, or an empty text. The whole text must be that one
    error in the form of the CLI: its line and, in newer versions, its list of details. Any text before, behind or beside it makes the answer unknown."""
    answer = re.fullmatch(CLI_ANSWER.format(code=ERROR_CODE.pattern, operation=re.escape(operation)), text.strip())
    return answer["code"] if answer and text.count(CLI_ERROR) == 1 and CLI_NAME not in text.strip().removeprefix(CLI_NAME) else ""


def refused(error: Exception) -> bool:
    """Whether a failed call is known not to have changed anything: the service refused it, or it was never sent. botocore always names the HTTP status of an
    error answer; an error without one is an error that this code raised itself."""
    if isinstance(error, ClientError):
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 400)
        return type(status) is int and 300 <= status < 500
    return isinstance(error, NOT_SENT)


def refusal_code(error: Exception) -> str:
    """The code of a confirmed refusal, or an empty text. The same code in a server error proves nothing: the request may have been carried out."""
    return error_code(error) if refused(error) else ""


def mapping(answer: Any) -> dict[str, Any]:
    """The answer, which must be a mapping."""
    if not isinstance(answer, dict):
        raise MalformedAnswer("the answer is not a mapping")
    return answer


def member[Kind](answer: Any, key: str, kind: type[Kind]) -> Kind:
    """One member that AWS always sends, which must have the type ``kind``. A missing one and ``null`` are never read as an empty one."""
    found = mapping(answer).get(key)
    if not isinstance(found, kind) or (kind is int and isinstance(found, bool)):
        raise MalformedAnswer(f"the answer holds no valid {key}")
    return found


def optional_member[Kind](answer: Any, key: str, kind: type[Kind]) -> Kind | None:
    """One member that AWS leaves out by contract, or None when it is left out. ``null`` is not left out."""
    return member(answer, key, kind) if key in mapping(answer) else None


def members[Kind](answer: Any, key: str, kind: type[Kind]) -> list[Kind]:
    """A list that AWS always sends. One entry of another type refuses the whole list."""
    found = member(answer, key, list)
    if not all(isinstance(item, kind) for item in found):
        raise MalformedAnswer(f"the answer holds no valid {key}")
    return found


def next_token(answer: Any) -> str | None:
    """The token of the next page, or None after the last one: ECS leaves ``nextToken`` out of its last page."""
    token = optional_member(answer, "nextToken", str)
    if token == "":
        raise MalformedAnswer("the answer holds no valid nextToken")
    return token


def body_bytes(answer: Any, limit: int | None = None) -> bytes:
    """The whole body of a ``GetObject`` answer, or its first ``limit`` bytes when it is longer. A caller that needs the whole object asks for one byte more
    than it accepts and refuses an answer of that length. One read with a size can give fewer bytes than it was asked for, also when the connection ended
    early, so the reads go on until one gives none or ``limit`` bytes are held. They are a part of the call: they raise what the client raises."""
    body = mapping(answer).get("Body")
    if body is None or not hasattr(body, "read"):
        raise MalformedAnswer("the answer holds no valid Body")
    pieces: list[bytes] = []
    held = 0
    while limit is None or held < limit:
        piece = body.read() if limit is None else body.read(limit - held)
        if not isinstance(piece, bytes):
            raise MalformedAnswer("the answer holds no valid Body")
        if piece:
            pieces.append(piece)
            held += len(piece)
        if limit is None or not piece:
            break
    return b"".join(pieces)
