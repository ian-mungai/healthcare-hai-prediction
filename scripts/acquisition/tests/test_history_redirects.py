"""Fail closed on mismatched resources, hosts or credentials before allowing redirects."""

import io
import json
import sys
import urllib.request
import urllib.response
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition.tests.test_capture import Opener, Response
from tests.support import check


class Answers(urllib.request.HTTPSHandler):
    """Answers each request with a 302 that has the ``held`` header set, so the real opener and its own processors read the reply."""

    def __init__(self, held: Any) -> None:
        super().__init__()
        self.held = held

    def https_open(self, req: urllib.request.Request) -> Any:
        reply: Any = urllib.response.addinfourl(io.BytesIO(), self.held, req.full_url, 302)
        reply.msg = "Found"
        return reply


def test_reviewed_redirect_is_exact_and_publisher_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition import history_redirects, transport

    original = "https://example.org/dataset/example/resource/original/download/example.xlsx"
    target = "https://s3.amazonaws.com/example-public-bucket/resources/original/example.xlsx"
    monkeypatch.setattr(transport, "SIGNED_REDIRECT_ROUTES", {original: target})
    source = "https://example.org/dataset/example/resource/earlier/download/earlier.xlsx"
    destination = "https://s3.amazonaws.com/example-public-bucket/resources/earlier/earlier.xlsx"
    history_redirects.install_redirect(source, destination)
    check(transport.SIGNED_REDIRECT_ROUTES[source] == destination, "transport.SIGNED_REDIRECT_ROUTES[source] == destination")
    for bad_source, bad_target in [
        (source, destination + "?X-Amz-Signature=example"),
        (source.replace("example.org", "different.example"), destination),
        (source, destination.replace("/earlier/", "/other/")),
        (source, destination.replace("example-public-bucket", "different-bucket")),
    ]:
        with pytest.raises(ValueError):
            history_redirects.install_redirect(bad_source, bad_target)


def test_a_redirect_reply_without_headers_is_listed_as_not_verified(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from scripts.acquisition import history_redirects

    candidates, output = tmp_path / "candidates.json", tmp_path / "reviewed.json"
    url = "https://example.org/dataset/example/resource/original/download/example.xlsx"
    candidates.write_text(json.dumps({"candidates": [{"url": url, "evidence": {}}]}), encoding="utf-8")
    build_opener = urllib.request.build_opener

    def stand_in_opener(redirects: urllib.request.BaseHandler, _https: urllib.request.BaseHandler) -> Any:
        """The opener of the script with the stand-in in the place of its HTTPS handler, so the test sends no request."""
        return build_opener(redirects, Answers(None))

    monkeypatch.setattr(history_redirects.urllib.request, "build_opener", stand_in_opener)
    monkeypatch.setattr(sys, "argv", ["history_redirects", "--candidates", str(candidates), "--output", str(output)])
    history_redirects.main()
    found = json.loads(output.read_text(encoding="utf-8"))
    check(found == {"candidates": [], "unresolved_redirects": [{"url": url, "status": "redirect_not_verified"}]}, f"{found}")


def test_the_redirect_handlers_keep_the_header_set_of_a_reply() -> None:
    from scripts.acquisition import history_redirects, transport

    for handler in (history_redirects.NoRedirect(), transport.ReviewedRedirects({"example.org"})):
        opener: Any = urllib.request.build_opener(handler)
        check(handler in opener.process_response.get("https", []), f"{type(handler).__name__} does not read https replies")
        sets: tuple[Any, ...] = (None, Message())
        for held in sets:
            reply = urllib.response.addinfourl(io.BytesIO(), held, "https://example.org/", 200)
            answer = handler.https_response(None, reply)
            check(answer is reply and reply.headers is not None, f"{type(handler).__name__}: {reply.headers}")
            check(held is None or reply.headers is held, f"{type(handler).__name__} replaced an empty header set")


class ReferenceOpener(Opener):
    """An opener whose signed reference already resolved to its publisher metadata."""

    def resolved_metadata(self, url: str) -> tuple[str, bool]:
        return ("https://example.org/reference.pdf", True)


# Matching public document MIME types are allowed; HTML or an unrelated document type still fails closed.
@pytest.mark.parametrize("media,body,complete", [("application/pdf", b"%PDF-1.4\nExample\n%%EOF", True), ("text/html", b"<html>Example error</html>", False)])
def test_signed_reference_response_keeps_type_and_byte_checks(tmp_path: Path, media: str, body: bytes, complete: bool) -> None:
    from email.message import Message

    from scripts.acquisition.transport import Limits, download

    response = Response(body)
    response.headers = Message()
    response.headers["Content-Type"] = media
    response.headers["Content-Length"] = str(len(body))
    opener = ReferenceOpener(response)
    result = download("https://example.org/reference.pdf", tmp_path, "reference.pdf", "pdf", "methodology", Limits(attempts=1), opener=opener)
    check(result.complete == complete, "result.complete == complete")
