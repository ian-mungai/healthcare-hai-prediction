"""Read the body of an HTTP answer without taking a part of it for the whole. Only the standard library is imported."""

from __future__ import annotations

import http.client


def answer_bytes(response: http.client.HTTPResponse, limit: int) -> bytes:
    """The whole body, or its first ``limit`` + 1 bytes when it is longer, which the caller refuses in its own words. ``http.client`` goes on until it has the
    size it was asked for or the body ends, but it says nothing when the connection ended before the Content-Length: that raises ``IncompleteRead`` here. An
    answer without a length ends where its connection ends, so nothing can tell that it was cut."""
    body = response.read(limit + 1)
    if len(body) <= limit and response.length:
        raise http.client.IncompleteRead(body, response.length)
    return body
