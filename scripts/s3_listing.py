"""The check every S3 listing page passes before its listing is used: the page says whether it is the last one, and a truncated page names its next marker.

S3 sends ``IsTruncated`` on every ListObjectsV2 and ListObjectVersions page, and a truncated page names the marker of the next request. A page that leaves
either out (a malformed or proxied answer) must not end a listing early: the listing it ends would pass for complete. botocore's paginator, and the AWS CLI's
automatic pagination that is built on it, stop at such a page without an error, so a paginated listing checks each page it yields (``checked``), a
hand-written loop takes its next request from ``following`` and an AWS CLI listing reads raw pages with ``--no-paginate`` (``cli_listing``).

Each call path passes ``refuse``, which turns the reason into its own error, so a refusal reaches its caller the way the call path's other failures do.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any

OBJECTS = "objects"
VERSIONS = "versions"
# The request argument and the page field of each next marker, per kind of listing.
MARKERS = {OBJECTS: (("ContinuationToken", "NextContinuationToken"),), VERSIONS: (("KeyMarker", "NextKeyMarker"), ("VersionIdMarker", "NextVersionIdMarker"))}
# The entries each kind of listing returns; a CLI listing joins them over its pages.
RESULTS = {OBJECTS: ("Contents", "CommonPrefixes"), VERSIONS: ("Versions", "DeleteMarkers", "CommonPrefixes")}
CLI_OPTIONS = {"ContinuationToken": "--continuation-token", "KeyMarker": "--key-marker", "VersionIdMarker": "--version-id-marker"}


class IncompleteListing(ValueError):
    """A listing page that cannot show its listing is complete."""


Refuse = Callable[[str], BaseException]
REPEATED = "a listing page names a next marker that an earlier page named, so the listing would not end"


def following(page: Mapping[str, Any], kind: str, refuse: Refuse = IncompleteListing, seen: list[dict[str, str]] | None = None) -> dict[str, str] | None:
    """The marker arguments of the next page's request, or None when this page is the last. A page that does not say whether it is the last one, a
    truncated page that names no next marker and a last page that still names one raise ``refuse`` with the reason. ``seen`` holds the markers the
    earlier pages of the same listing named: a page that names one of them again raises ``refuse``, so a listing that would not end stops."""
    markers = _next_markers(page, kind, refuse)
    if seen is not None and markers is not None:
        if markers in seen:
            raise refuse(REPEATED)
        seen.append(markers)
    return markers


def _next_markers(page: Mapping[str, Any], kind: str, refuse: Refuse) -> dict[str, str] | None:
    truncated = page.get("IsTruncated")
    if not isinstance(truncated, bool):
        raise refuse("a listing page does not say whether it is the last one (no IsTruncated), so the listing may be incomplete")
    if not truncated:
        for _, name in MARKERS[kind]:
            if page.get(name) not in (None, ""):
                raise refuse(f"a listing page says it is the last one but names a {name}, so the listing may be incomplete")
        return None
    markers: dict[str, str] = {}
    for argument, name in MARKERS[kind]:
        value = page.get(name)
        if not isinstance(value, str) or not value:
            raise refuse(f"a truncated listing page names no {name}, so the listing cannot be continued")
        markers[argument] = value
    return markers


def checked(pages: Iterable[Mapping[str, Any]], kind: str, refuse: Refuse = IncompleteListing) -> Iterator[Mapping[str, Any]]:
    """The pages of a paginator, each one checked before it is yielded."""
    seen: list[dict[str, str]] = []
    for page in pages:
        following(page, kind, refuse, seen)
        yield page


def cli_listing(
    call: Callable[[list[str]], Mapping[str, Any]], kind: str, arguments: Iterable[str] = (), refuse: Refuse = IncompleteListing
) -> dict[str, list]:
    """The whole listing of an ``aws s3api`` list command, read page by page with ``--no-paginate``, as the CLI joins it: each result list over every page.
    ``call`` runs the command with the options it is given. A next marker that an earlier page named is refused, as the CLI's own pagination refuses a
    repeated token."""
    joined: dict[str, list] = {}
    markers: dict[str, str] | None = {}
    seen: list[dict[str, str]] = []
    while markers is not None:
        page = call([*arguments, "--no-paginate", *(option for argument, value in markers.items() for option in (CLI_OPTIONS[argument], value))])
        markers = following(page, kind, refuse, seen)
        for name in RESULTS[kind]:
            if name in page:
                joined.setdefault(name, []).extend(page[name])
    return joined
