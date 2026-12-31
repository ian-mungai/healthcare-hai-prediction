"""Capture mode: ingest each queue unit once and let its completion record decide skip.

The run reads the tracked queue and ``capture_specs.json``, never a stored receipt. For each unit it lists ``<root>ingestion_units/<unit_key>/`` before any
request. A verified record there means no request. Otherwise the unit is downloaded into its own working folder, stored through the project's storage path,
read back by version and closed by one create-once completion record. Before it stores anything, the unit claims a create-once intent that names the
snapshot ID its objects are stored under, so a retry after a crash stores under the same keys (``ingestion_intent.py``). The working folder is deleted
after the record, or after a failure. A monthly run (``recheck``) that downloads a payload an older record has while the newest record has another writes a
reversion record that names the older record's objects (``recheck_unit``), and writes nothing when the newest record has the payload. The first attempted
unit of a source that fails its contract pauses that source for the run. A publisher's HTTP 429 also pauses its source and stores a create-once cooldown under
``<root>ingestion_cooldowns/<source_id>/`` (``source_cooldown.py``). A later run of that root, whatever its run ID, sends no request to the source before the
resume time and reports the source paused with that time. A cooldown that cannot be read or saved never allows a request. The run writes one
run record and, only when something was attempted, one state object under ``<root>ingestion_runs/<run_id>/``. One run owns its process while it executes:
it replaces process-wide transport functions, host variables and redirect routes, so a second run started in the same process raises ``RunInProgress``.
``capture_run`` returns the record and state and ``store_run`` stores them. The publisher job runs one ``capture_run`` in each of its processes, each over the
units of its ``sources`` (and of its sub-lane ``part`` when the source is split) with its shares of the byte cap and of the free disk, and stores one record and
one state merged from theirs (``publisher_lanes.py``, ``lane_plan.py``). The sub-lanes of a split source share pauses and cooldowns through hold files, and
a capped host has a limit on the requests open at once (``lane_shared.py``). For a process that ends before it returns them, ``unfinished_run`` gives the record
of the unit outcomes it noted and lists the rest as not attempted.
A captured unit's entry in the run record has ``notes`` when a person should look at the capture: ``digest_differs`` (the file is not the one whose digest the
specification records, which a source changes by design) and ``length_unknown`` (a reply that the unit kept stated no length, so a cut file could not be told
from a whole one).
It sits beside the earlier redownload and compare paths in ``redownload.py``, which later work removes.
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import re
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from scripts import s3_listing
from scripts.acquisition import (
    bls_api_transport,
    census_acs_api_transport,
    census_acs_tables_transport,
    collect_mmd_api,
    hud_api_transport,
    lane_shared,
    manual_content,
    manual_receipt,
    manual_units,
    rate_limit,
    redownload,
    redownload_controls,
    redownload_route,
    source_cooldown,
    task_role,
    transport,
)
from scripts.acquisition import completion_record as records
from scripts.acquisition import ingestion_intent as intents
from scripts.acquisition.archive_review import PageMember, refuse_page
from scripts.acquisition.capture import capture, receipt_validator
from scripts.acquisition.collection_layout import capture_root, load_routes
from scripts.acquisition.mapped_archives import TREE_BYTES, expand_tree, stored_member_names
from scripts.acquisition.s3_store import FILE_BOUND, StorageError, encoded_json, unit_file_bound, upload_snapshot
from scripts.acquisition.source_registry import RegistryError, canonical_hash, load_registry, read_json, require
from scripts.acquisition.storage_controls import queue_approved_registry, route_id_of
from scripts.acquisition.transport import CaptureError, StopAtRateLimit, canonical_url

BYTE_CAP = 128 * 2**30
STALE_RETRY = timedelta(hours=20)
MAX_ATTEMPTS = 2
MIN_DOWNLOAD_RATE = 512 * 1024
DETAIL_LIMIT = redownload.DETAIL_LIMIT
UNIT_FOLDER = re.compile(r"[a-f0-9]{64}")
MANUAL_MODES = redownload.MANUAL_MODES
COLLECTOR_MODES = frozenset(redownload.PLANNED) | {"mmd_api"}
SKIPPED_ROLES = frozenset({"capture_receipt", "transport_audit", "archive_inventory"})
API_TRANSPORTS: tuple[Any, ...] = (bls_api_transport, census_acs_api_transport, census_acs_tables_transport, hud_api_transport, collect_mmd_api)
LINEAGE_ID = {
    "bls_api_v2": "batch_id",
    "census_acs_api": "batch_id",
    "census_acs_detailed": "batch_id",
    "census_acs_tables": "batch_id",
    "hud_api": "batch_id",
    "cms_owners_org": "release_id",
    "onc_mu_hospital": "file_id",
    "hcai_util_workbook": "year_id",
    "hud_xlsx": "batch_id",
    "wonder_export": "batch_id",
}
URL_BOUND = frozenset({"file", "cms_owners_org", "onc_mu_hospital", "hcai_util_workbook"})
REVERTED = "payload_reverted"
CAPTURED = frozenset({"completed", "unchanged", "changed"})
DIGEST_DIFFERS, LENGTH_UNKNOWN = "digest_differs", "length_unknown"
# The reason of a unit whose stored record does not verify (it names another unit, source, mode or collection, or its objects differ): the refusal text, which
# names keys, is the detail.
RECORD_UNVERIFIED = "record_unverified"
CONFLICT_READS = 3
CONFLICT_WAIT = 1.0
# The unit lists of a run record: what a run did with a unit, then the units it did not attempt. ``paused_sources`` stands between them.
DONE_LISTS = ("completed", "unchanged", "changed", "failed", "refused", "skipped_complete", "skipped_recent_stale")
OUTSIDE_LISTS = ("manual_not_attempted", "keyed_not_attempted", "paused_not_attempted")
COUNTERS = (
    "http_requests",
    "bytes_downloaded",
    "units_attempted",
    "objects_created",
    "intents_created",
    "bls_ledger_entries_added",
    "skipped_complete",
    "skipped_recent_stale",
    "unchanged",
    "changed",
)


class ContractFailure(ValueError):
    """A unit's download or content failed its contract. The reason is a fixed code, never response text."""


class RateLimit(ContractFailure):
    """The publisher rate-limited a unit. The reason is the fixed code ``http_429``, which pauses the source. The delay is the publisher's Retry-After in
    whole seconds (``form`` says how it was named, or ``default``), and the run stores it as the source's cooldown."""

    def __init__(
        self,
        retry_after_seconds: int,
        form: str = "seconds",
        observed: datetime | None = None,
        until: datetime | None = None,
        hold_error: OSError | None = None,
    ) -> None:
        super().__init__("http_429")
        self.retry_after_seconds = retry_after_seconds
        self.form = form
        # When the 429 was classified and the resume time that follows from it. The hold of a split source and the stored cooldown record both use this time.
        self.observed, self.until = observed, until
        # The failure of the write of the shared hold at the moment of the 429, which the capture loop raises after it saved the cooldown.
        self.hold_error = hold_error


class SourceHeld(ContractFailure):
    """A peer sub-lane held the source (a 429, a pause), so the request that was about to be sent is not sent. The unit is not attempted."""

    def __init__(self) -> None:
        super().__init__("source_held")


class SpecError(ValueError):
    """A unit's specification cannot decide its request identity."""


class IntentRefused(Exception):
    """A stored intent that cannot be trusted. The unit is refused with this fixed reason and never gets a new snapshot ID."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class RunInProgress(RuntimeError):
    """A second capture run asked to start while this process already executes one. It is refused before it changes anything."""


RUN_OWNER = threading.Lock()


# The largest part of a body that one transport read asks for, and so the least that a read a transport error cut off charges against the byte cap.
TIMEOUT_RESERVE = 8192


class Observer:
    """The run's one request and byte observer. A request counts when it is sent and a response counts when its body is read, so a failed or rejected
    response counts too. The byte cap is enforced against the same count, before each transport read. The observer holds no URL, header or credential."""

    def __init__(self, byte_cap: int, slots: lane_shared.HostSlots | None = None, holds: lane_shared.Holds | None = None) -> None:
        self.byte_cap, self.requests, self.bytes, self.slots, self.holds = byte_cap, 0, 0, slots, holds
        # The reserves of reads that a transport error cut off: they count against the byte cap through ``charged`` and never enter the recorded ``bytes``.
        self.reserved = 0
        # The source of the unit being captured, which a hold of a split source stops; whether a request was refused for it; the last reply, which a failed
        # open closes before it returns its slot.
        self.source: str | None = None
        self.refused = False
        self.reply: Any = None
        # What the capture loop does when a reply is HTTP 429 (``on_429``: write the source's timed hold and return the typed limit), and the limit that the
        # unit's replies showed. A split source is paused at the reply, before the transport's own wait and retry, whatever that retry would get.
        self.on_429: Callable[[Any], Any] | None = None
        self.limited: Any = None
        # Whether the last reply was an HTTP 200 that stated neither its length nor chunks, and whether the unit read such a reply to its end. No later reply
        # clears the second, and a redirect, a refused reply and a reply that was cut off never set it.
        self.unstated = False
        self.length_unknown = False

    def sent(self, host: str | None = None) -> None:
        """Count a request, after it took a slot of its host when the host is capped and the process has slots, and after the hold check at this moment: a
        peer's hold that appeared during any earlier wait (a completion lookup, a slot wait) still stops the request, and the slot is returned."""
        self.take(host)
        self.admit()
        self.requests += 1

    def admit(self, counted: bool = False) -> None:
        """Refuse the request that is about to be sent when this unit's own reply was a 429 (which needs no file: the write of the hold can fail) or a hold of
        its source exists, a peer's or the one this process made. The request is not counted (COUNTED says that it already was) and keeps no slot."""
        if self.source is not None and (self.limited is not None or (self.holds is not None and self.holds.find(self.source) is not None)):
            self.refused = True
            if counted and self.requests:
                self.requests -= 1
            self.finished()
            raise SourceHeld

    def note(self, response: Any) -> None:
        """Look at a reply when it arrives: whether it states a length (no headers state none), and an HTTP 429 of a split source's unit writes the
        source's hold at once, with the resume time."""
        status = getattr(response, "status", None) or getattr(response, "code", None)
        stated = redownload_controls.header_values(response, "content-length") or "chunked" in redownload_controls.list_members(response, "transfer-encoding")
        self.unstated = status == 200 and not stated
        if status == 429 and self.on_429 is not None and self.source is not None and self.limited is None:
            self.limited = self.on_429(response)

    def take(self, host: str | None) -> None:
        """Take a slot of HOST, which the request keeps until its response body is read (``finished``). A wait that passes the deadline fails the unit."""
        if self.slots is not None and host:
            try:
                self.slots.take(host)
            except lane_shared.SlotTimeout:
                raise ContractFailure("host_slot_timeout") from None

    def current(self) -> int:
        """The number of the take that holds this process's slot now, which a response or a connection returns when it ends."""
        return 0 if self.slots is None else self.slots.generation

    def finished(self, generation: int | None = None) -> None:
        if self.slots is not None:
            self.slots.release(generation)

    def read(self, read: Callable[[Any, int], bytes], response: Any, size: int) -> bytes:
        """Read at most SIZE bytes of a response and never a byte past the cap. A read the cap cuts short is refused, so no cut response passes as a whole one;
        a response that fills the cap exactly is refused too, because only a further read could show that it ended there. This holds because each transport's
        read returns fewer bytes than asked only at the end of its response (``http.client`` and ``TimedReply`` read until then), so the body is read in parts
        of at most ``TIMEOUT_RESERVE`` bytes and a short part ends it."""
        left = self.byte_cap - self.charged
        if left <= 0:
            raise ContractFailure("byte_cap_exceeded")
        wanted, got, ended = min(size, left), 0, False
        parts: list[bytes] = []
        while got < wanted:
            asked = min(TIMEOUT_RESERVE, wanted - got)
            try:
                part = self.read_part(read, response, asked)
            except http.client.IncompleteRead as cut:
                if not parts:
                    raise
                # The caller gets every body byte of this read in the error, as one read of the whole size reports them.
                raise http.client.IncompleteRead(b"".join([*parts, cut.partial]), cut.expected) from cut
            parts.append(part)
            got += len(part)
            if len(part) < asked:
                ended = True
                break
        body = b"".join(parts)
        # A short part is the end of the body, and so is a response that reports it (``http.client`` drops its stream once a read reaches the length): the
        # request is over, so its slot is returned before the caller handles what it read, without waiting for a further empty read.
        reported = getattr(response, "isclosed", None)
        if ended or not body or (callable(reported) and reported()):
            self.finished(self.current())
            self.length_unknown, self.unstated = self.length_unknown or self.unstated, False
        if size > left and len(body) >= left:
            raise ContractFailure("byte_cap_exceeded")
        return body

    def read_part(self, read: Callable[[Any, int], bytes], response: Any, asked: int) -> bytes:
        """One transport read of at most ASKED bytes, counted as it arrives. A read that a retried transport error cuts off charges a fixed reserve, and a cut
        chunked read also records the whole chunks that the parser returns in the error (never the cut chunk or its framing, which the reserve covers); a
        retry that would pass the cap is refused here."""
        from scripts.acquisition.collect_mmd_api import RETRIED_ANSWER_ERRORS

        try:
            part = read(response, asked)
        except (OSError, *RETRIED_ANSWER_ERRORS) as cut:
            if isinstance(cut, http.client.IncompleteRead):
                self.bytes += len(cut.partial)
            # Accepted limit (owner rule 16): the bytes a buffered read took before the error are unknown, so the cut-off read charges a fixed reserve.
            self.reserved += max(asked, TIMEOUT_RESERVE)
            if self.charged > self.byte_cap:
                raise ContractFailure("byte_cap_exceeded") from cut
            raise
        self.bytes += len(part)
        return part

    @property
    def charged(self) -> int:
        """The bytes that count against the cap: the recorded body bytes and the reserves of reads that a transport error cut off."""
        return self.bytes + self.reserved

    def received(self, body: bytes) -> bytes:
        """Count a body an injected API request function returned, which no transport read."""
        self.bytes += len(body)
        if self.charged > self.byte_cap:
            raise ContractFailure("byte_cap_exceeded")
        return body


def count_request(handler: Any, request: Any) -> Any:
    """The preprocessor urllib calls for each HTTPS request an opener sends, a redirect's next request included. A capped host's slot is taken here."""
    handler.observer.reply = None
    handler.observer.sent(urllib.parse.urlsplit(request.full_url).hostname)
    return request


def slot_request(handler: Any, request: Any) -> Any:
    """The same preprocessor for a handler that takes slots and counts nothing."""
    handler.observer.reply = None
    handler.observer.take(urllib.parse.urlsplit(request.full_url).hostname)
    return request


def release_with_response(handler: Any, _request: Any, response: Any) -> Any:
    """The post-processor of each response: its slot is returned when the response is closed, which also covers a redirect's response that urllib closes
    before it sends the next request. urllib reads the whole body of a redirect it follows, in a read that no byte cap sees, so that read gets nothing: a
    read of a given size, as the transport makes, is as before."""
    close, generation = response.close, handler.observer.current()
    handler.observer.reply = response
    handler.observer.note(response)

    def closing() -> None:
        try:
            close()
        finally:
            handler.observer.finished(generation)

    response.close = closing
    if (getattr(response, "status", None) or getattr(response, "code", None)) in transport.REDIRECT_CODES:
        read = response.read
        response.read = lambda size=None: b"" if size is None else read(size)
    return response


def watch_open(handler: Any, parent: Any) -> None:
    """The ``add_parent`` of both handlers: an open that fails without a response (a refused or timed out connection, a refused redirect) returns the
    request's slot at once, before the caller's retry backoff, because no response exists whose close would return it. An HTTP error status is a response,
    whose body is still to be read, and keeps the slot until it is closed."""
    urllib.request.BaseHandler.add_parent(handler, parent)
    opened = parent.open

    def open_(*arguments: Any, **options: Any) -> Any:
        try:
            return opened(*arguments, **options)
        except urllib.error.HTTPError:
            raise
        except BaseException:
            # A refused redirect leaves its reply open (urllib skips the close when the redirect policy raises): close it first, then return the slot.
            reply, handler.observer.reply = handler.observer.reply, None
            if reply is not None:
                with suppress(Exception):
                    reply.close()
            handler.observer.finished()
            raise

    parent.open = open_


def request_counter(observer: Observer) -> Any:
    """A handler that reports the opener's requests. urllib finds its ``https_request`` by name, so the class is built with that name."""
    handler = type(
        "RequestCounter", (urllib.request.BaseHandler,), {"https_request": count_request, "https_response": release_with_response, "add_parent": watch_open}
    )()
    handler.observer = observer
    return handler


def slot_gate(observer: Observer) -> Any:
    """A handler that only holds the slots of the capped hosts, for the requests that the manual unit handler counts itself."""
    handler = type(
        "SlotGate", (urllib.request.BaseHandler,), {"https_request": slot_request, "https_response": release_with_response, "add_parent": watch_open}
    )()
    handler.observer = observer
    return handler


class CountingTransport(transport.ReviewedTransport):
    """The reviewed transport with the run's observer below the redirect policy."""

    def __init__(self, base: transport.ReviewedTransport, observer: Observer) -> None:
        super().__init__(*base.handlers, request_counter(observer))


def body_open(response: Any) -> bool:
    """Whether the body of RESPONSE can still be unread: ``http.client`` drops a response's stream when its body was read to the end or it was closed."""
    ended = getattr(response, "isclosed", None)
    return not ended() if callable(ended) else not getattr(response, "closed", True)


def observed_connection(observer: Observer, original: Callable[..., Any]) -> Callable[..., Any]:
    """A connection factory whose connections report each request they send. The request's slot is returned when its response body is read to the end, the
    response is closed or the connection cannot be made. ``getresponse`` hands the stream to the response, and ``http.client`` closes the connection inside it
    for a ``Connection: close`` answer: that close leaves the slot to the response. The caller's own close of the connection ends the request, so it also
    closes a response whose body is still unread (an error answer the transport did not read), which returns the slot before any wait for a retry."""

    def connect(netloc: str, timeout: float) -> Any:
        # The slot is taken before the connection is made, so a wait for it never counts against the request's own clock.
        observer.take(netloc.split(":")[0])
        generation = observer.current()
        try:
            connection = original(netloc, timeout)
        except BaseException:
            observer.finished(generation)
            raise
        send, close, answer = connection.request, getattr(connection, "close", None), getattr(connection, "getresponse", None)
        # The response this connection handed its stream to; None while ``getresponse`` runs, empty before it and after it failed.
        handed: list[Any] = []

        def request(*arguments: Any, **options: Any) -> Any:
            observer.sent()
            return send(*arguments, **options)

        def closing() -> None:
            # ``getresponse`` is still running (``handed`` holds None): this is its own close of a ``Connection: close`` answer, and the slot stays.
            handing = bool(handed) and handed[0] is None
            try:
                if close is not None:
                    close()
            finally:
                try:
                    if not handing and handed and body_open(handed[0]):
                        handed[0].close()
                finally:
                    if not handing:
                        observer.finished(generation)

        connection.request = request
        if answer is not None:

            def getresponse(*arguments: Any, **options: Any) -> Any:
                handed[:] = [None]
                try:
                    response = answer(*arguments, **options)
                except BaseException:
                    handed.clear()
                    raise
                handed[:] = [response]
                ending = getattr(response, "close", None)
                if ending is None:
                    # A reply that cannot be closed has no body to hold its slot for: the connection's close returns the slot.
                    return response

                def response_closing() -> None:
                    try:
                        ending()
                    finally:
                        observer.finished(generation)

                response.close = response_closing
                return response

            connection.getresponse = getresponse
        connection.close = closing
        return connection

    return connect


@contextmanager
def owning_process() -> Iterator[None]:
    """One run owns the process at a time. A run replaces process-wide transport functions, host variables and reviewed redirect routes, so an
    overlapping run is refused visibly. The reviewed redirect routes a run installed are removed when it ends."""
    if not RUN_OWNER.acquire(blocking=False):
        raise RunInProgress("Another capture run owns this process; a run starts only after the earlier one ends")
    routes = dict(transport.SIGNED_REDIRECT_ROUTES)
    try:
        yield
    finally:
        transport.SIGNED_REDIRECT_ROUTES.clear()
        transport.SIGNED_REDIRECT_ROUTES.update(routes)
        RUN_OWNER.release()


def admitting_requests(observer: Observer) -> Callable[[], None]:
    """Check the hold at the point where a request's first bytes are sent, on every connection of the transport (``PublicHTTPSConnection``, which the urllib
    path and the direct API path use), after the connection is set up: the lookup, the connect and the handshake can each outlast an earlier check. A refused
    request has sent nothing, and the observer takes its count and its slot back. Returns the function that restores the class. Only this class is touched, so
    the storage client's own connections are never held by a source's hold."""
    connection = transport.PublicHTTPSConnection
    saved = {name: connection.__dict__.get(name) for name in ("putrequest", "send", "response_class")}
    putrequest, send, response_class = connection.putrequest, connection.send, connection.response_class

    def begin(self: Any) -> None:
        response_class.begin(self)
        # The status and headers are parsed and the connection is not yet closed (``getresponse`` closes it after this when the reply says so), so a 429
        # holds the source before any cleanup that a peer's last check could run in.
        observer.note(self)

    Noticing = type("Noticing", (response_class,), {"begin": begin})

    def new_request(self: Any, *arguments: Any, **options: Any) -> Any:
        self.hai_first_bytes_pending = True
        return putrequest(self, *arguments, **options)

    def first_bytes(self: Any, data: Any) -> Any:
        if getattr(self, "hai_first_bytes_pending", False):
            self.hai_first_bytes_pending = False
            try:
                if self.sock is None and self.auto_open:
                    self.connect()
                observer.admit(counted=True)
            except BaseException:
                self.close()
                raise
        return send(self, data)

    for name, function in {"putrequest": new_request, "send": first_bytes, "response_class": Noticing}.items():
        setattr(connection, name, function)

    def restore() -> None:
        for name, original in saved.items():
            if original is None:
                delattr(connection, name)
            else:
                setattr(connection, name, original)

    return restore


@contextmanager
def observing(observer: Observer) -> Iterator[None]:
    """Route every direct API connection and every response read of the process through the observer, then restore them.

    The API transports import ``https_connection`` by name and read bodies through ``redownload_controls.read``, so these are the two places every send
    and every read pass. ``owning_process`` keeps a second run from nesting its own replacements.
    """
    saved: list[tuple[Any, Any]] = []
    for module in API_TRANSPORTS:
        saved.append((module, module.https_connection))
        module.https_connection = observed_connection(observer, module.https_connection)
    read = redownload_controls.read
    redownload_controls.read = lambda response, size: observer.read(read, response, size)
    unwrapped = admitting_requests(observer)
    try:
        yield
    finally:
        observer.finished()
        unwrapped()
        redownload_controls.read = read
        for module, original in saved:
            module.https_connection = original


def observed_request(observer: Observer, request: Callable | None) -> Callable | None:
    """An injected API request function, counted as one send and its returned body as received bytes."""
    if request is None:
        return None

    def call(*arguments: Any) -> bytes:
        observer.sent()
        return observer.received(request(*arguments))

    return call


ABSENT_CODES = frozenset({"404", "NoSuchKey", "NoSuchVersion", "NotFound"})


class Journal:
    """The keys this run created, noted at the storage boundary when a create succeeds, so a failed upload keeps the creates before its failure.

    ``faults`` counts the storage calls that failed, for any reason except the two answers the run asks for: a create that found its key taken (the
    create-once answer) and a head that found no object. It counts at the boundary itself, so a failure that a caller turns into a refusal or a problem text is
    counted as well as one that propagates. The run reads it around each unit and pauses the unit's source when it moved, whichever position the unit has in
    its source.
    """

    def __init__(self) -> None:
        self.keys: list[str] = []
        self.faults = 0

    def fault(self, operation: str, error: StorageError) -> None:
        answer = (operation == "put-object" and error.code in redownload.CREATE_CONFLICTS) or (operation == "head-object" and error.code in ABSENT_CODES)
        if not answer:
            self.faults += 1


class JournalStorage:
    """The run's storage client. Every successful put-object it makes is noted in the journal; every other attribute is the wrapped client's."""

    def __init__(self, inner: Any, journal: Journal) -> None:
        self.inner, self.journal = inner, journal

    def call(self, service: str, operation: str, arguments: list[str] | None = None) -> dict:
        try:
            reply = self.inner.call(service, operation, arguments)
        except StorageError as error:
            self.journal.fault(operation, error)
            raise
        self.note(operation, arguments)
        return reply

    def call_bounded(self, service: str, operation: str, arguments: list[str] | None = None, *, timeout: float) -> dict:
        try:
            reply = self.inner.call_bounded(service, operation, arguments, timeout=timeout)
        except StorageError as error:
            self.journal.fault(operation, error)
            raise
        self.note(operation, arguments)
        return reply

    def note(self, operation: str, arguments: list[str] | None) -> None:
        if operation == "put-object" and arguments:
            self.journal.keys.append(arguments[arguments.index("--key") + 1])

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


class JournalS3:
    """A keyed collector's S3 client, noting each ledger entry it creates."""

    def __init__(self, inner: Any, journal: Journal) -> None:
        self.inner, self.journal = inner, journal

    def put_object(self, **arguments: Any) -> Any:
        reply = self.inner.put_object(**arguments)
        self.journal.keys.append(arguments["Key"])
        return reply

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass
class CaptureRun:
    """One capture invocation: the tracked inputs, the root, the run identity and the injectable boundaries."""

    queue_path: Path
    specs_path: Path
    root: str
    run_id: str
    storage: Any
    scratch: Path
    code_sha256: str
    bundle_sha256: str
    hosts: Path | None = None
    hosts_approval: Path | None = None
    opener: Any = None
    seed: Path | None = None
    adapters: Mapping[str, Callable[..., Path]] = field(default_factory=dict)
    task_keys: Callable[[str], Any] | None = None
    api_request: Callable | None = None
    recheck: bool = False
    recheck_units: frozenset[str] = frozenset()
    sources: frozenset[str] | None = None
    # A sub-lane of a split source: (index, count), the units at that position modulo the count among the source's active units in queue order.
    part: tuple[int, int] | None = None
    byte_cap: int = BYTE_CAP
    # A lane's fixed share of the scratch volume's free space; None for a run that has the volume to itself.
    disk_share: int | None = None
    # Called with the unit lists before each unit and after the last, so what a lane that dies had finished is not lost.
    progress: Callable[[Mapping[str, list], Mapping[str, list]], None] | None = None
    stale_retry: timedelta = STALE_RETRY
    clock: Callable[[], datetime] = utc_now
    log: Callable[[dict], None] | None = None
    # The pauses a split source shares across its sub-lane processes, and the slots of the capped hosts (``lane_shared``); None for a whole-source process.
    holds: lane_shared.Holds | None = None
    slots: lane_shared.HostSlots | None = None
    cache: dict[str, Any] = field(default_factory=dict)
    journal: Journal | None = None


def registry_of(run: CaptureRun, unit: dict) -> dict:
    """The registry view the storage check reads for a unit. The reviewed registry loads once per run."""
    if "registry" not in run.cache:
        run.cache["registry"] = load_registry()
    return queue_approved_registry(unit, run.cache["registry"])


def validator_of(run: CaptureRun) -> Any:
    if "validator" not in run.cache:
        run.cache["validator"] = receipt_validator()
    return run.cache["validator"]


def client_for(run: CaptureRun, handler: str) -> Any:
    """What a keyed collector reads its key through: a reader of that collector's key only, storing through the run's one storage client."""
    if run.task_keys is None:
        raise ContractFailure("keys_not_enabled")
    reader = run.task_keys(handler)
    reader.storage = run.storage
    factory = getattr(reader, "factory", None)
    if factory is not None and run.journal is not None:
        journal = run.journal
        reader.factory = lambda service, region: JournalS3(factory(service, region), journal) if service == "s3" else factory(service, region)
    return reader


def planned_item(run: CaptureRun, handler: str, spec: Mapping[str, Any]) -> tuple[dict, dict]:
    """The locked plan and the one planned item the specification names. No stored receipt is read."""
    identity = spec.get("plan_item")
    if not (isinstance(identity, str) and identity):
        raise SpecError("A collector unit needs a plan_item in its specification")
    if f"plans:{handler}" not in run.cache:
        run.cache[f"plans:{handler}"] = redownload.load_plans_of(handler)
    group = redownload.PLANNED[handler][2]
    matches = [
        (plan, plan if group is None else item)
        for plan in run.cache[f"plans:{handler}"]
        for item in ([plan] if group is None else plan[group])
        if item["id"] == identity
    ]
    if len(matches) != 1:
        raise SpecError("The plan_item matches no planned item or several")
    return matches[0]


def rate_limit_of(run: CaptureRun, limited: rate_limit.RateLimited, source: str) -> RateLimit:
    """The pausing failure of a typed 429: the publisher's Retry-After header normalized to whole seconds against the run's clock, or the stated default.

    This is where a 429 is classified, before the unit's cleanup and before any cooldown record is written, so the other sub-lanes of a split source are held
    here, with the resume time that the cooldown record will carry. A hold that cannot be written is not hidden: the failure travels with the limit, the
    capture loop saves the cooldown and then raises it, and the observer stops the unit's own requests without the file."""
    observed = run.clock()
    seconds, form = source_cooldown.retry_after_seconds(limited.retry_after, observed)
    until = source_cooldown.resume_time(observed, seconds)
    failure: OSError | None = None
    if run.holds is not None:
        try:
            run.holds.make(source, source_cooldown.REASON, until.isoformat())
        except OSError as error:
            failure = error
    return RateLimit(seconds, form, observed, until, failure)


def adapt_bls(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import bls_api_transport as api
    from scripts.acquisition import collect_bls_api as collector

    plan, batch = planned_item(run, "bls_api_v2", spec)
    try:
        result = collector.execute(plan, batch, folder, True, False, client_for(run, "bls_api_v2"), {}, run.api_request or api.request_live)
    except api.QuotaPause:
        raise ContractFailure("bls_quota") from None
    return Path(result["receipt_path"])


def adapt_census_api(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import census_acs_api_transport as api
    from scripts.acquisition import collect_census_acs_api as collector

    plan, batch = planned_item(run, "census_acs_api", spec)
    try:
        result = collector.execute(plan, batch, folder, True, False, client_for(run, "census_acs_api"), {}, run.api_request or api.request_live)
    except rate_limit.RateLimited as limited:
        raise rate_limit_of(run, limited, unit["source_id"]) from None
    return Path(result["receipt_path"])


def adapt_census_detailed(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import collect_census_acs_detailed as collector

    plan, batch = planned_item(run, "census_acs_detailed", spec)
    request = run.api_request or collector.live_request
    try:
        result = collector.execute(plan, batch, folder, True, False, client_for(run, "census_acs_detailed"), {}, request)
    except rate_limit.RateLimited as limited:
        raise rate_limit_of(run, limited, unit["source_id"]) from None
    return Path(result["receipt_path"])


def adapt_census_tables(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import census_acs_tables_transport as api
    from scripts.acquisition import collect_census_acs_tables as collector

    plan, batch = planned_item(run, "census_acs_tables", spec)
    try:
        result = collector.execute(plan, batch, folder, True, False, client_for(run, "census_acs_tables"), {}, run.api_request or api.live_request)
    except rate_limit.RateLimited as limited:
        raise rate_limit_of(run, limited, unit["source_id"]) from None
    return Path(result["receipt_path"])


def adapt_hud_api(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import collect_hud_api as collector
    from scripts.acquisition import hud_api_transport as api

    plan, batch = planned_item(run, "hud_api", spec)
    try:
        result = collector.execute(plan, batch, folder, True, False, client_for(run, "hud_api"), {}, run.api_request or api.request_live)
    except rate_limit.RateLimited as limited:
        raise rate_limit_of(run, limited, unit["source_id"]) from None
    return Path(result["receipt_path"])


@contextmanager
def mmd_transport_errors() -> Iterator[None]:
    """An MMD request that ended with a protocol error after its tries is a failed unit with a fixed code. Only an error that the MMD fetch itself ended with
    counts: any other protocol error, and every client state error, leaves the handler as it is."""
    from scripts.acquisition import collect_mmd_api as collector

    try:
        yield
    except collector.MmdTransportError as error:
        raise ContractFailure("http_protocol_error") from error


def adapt_mmd(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import collect_mmd_api as collector

    mmd = spec["mmd"]
    try:
        with mmd_transport_errors():
            result = collector.execute(mmd["measure_id"], mmd["year"], True, False, root=folder, client=run.storage)
    except rate_limit.RateLimited as limited:
        raise rate_limit_of(run, limited, unit["source_id"]) from None
    return Path(result["receipt_path"])


def adapt_cms_owners(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import store_cms_owners as collector

    plan, release = planned_item(run, "cms_owners_org", spec)
    return Path(collector.execute(plan, release, folder, True, False, None, {}, opener, StopAtRateLimit(attempts=MAX_ATTEMPTS))["receipt_path"])


def adapt_hcai_util(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import store_hcai_util as collector

    plan, entry = planned_item(run, "hcai_util_workbook", spec)
    return Path(collector.execute(plan, entry, folder, True, False, None, {}, opener, StopAtRateLimit(attempts=MAX_ATTEMPTS))["receipt_path"])


def adapt_onc_mu(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    from scripts.acquisition import store_onc_mu as collector

    plan, _ = planned_item(run, "onc_mu_hospital", spec)
    # The plan raises the time and size bounds for this one large file; only the attempt count is lowered.
    limits = StopAtRateLimit(attempts=MAX_ATTEMPTS, timeout_seconds=120, max_seconds=plan["limits"]["max_seconds"], max_bytes=plan["limits"]["max_bytes"])
    return Path(collector.execute(plan, folder, True, False, None, {}, opener, limits)["receipt_path"])


def adapt_local(files: Mapping[str, Path]) -> Callable[..., Path]:
    """The adapter of a manual unit: its checked files, which the handler staged, become the receipt of the normal capture path. Nothing is downloaded."""

    def adapt(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
        if unit["mode"] in manual_content.REBUILT_MODES:
            return manual_receipt.capture_rebuilt(unit, spec, files, folder, run.clock())
        return manual_receipt.capture_local(unit, spec, files, folder, registry_of(run, unit), validator_of(run), run.clock())

    return adapt


ADAPTERS: dict[str, Callable[..., Path]] = {
    "bls_api_v2": adapt_bls,
    "census_acs_api": adapt_census_api,
    "census_acs_detailed": adapt_census_detailed,
    "census_acs_tables": adapt_census_tables,
    "hud_api": adapt_hud_api,
    "mmd_api": adapt_mmd,
    "cms_owners_org": adapt_cms_owners,
    "hcai_util_workbook": adapt_hcai_util,
    "onc_mu_hospital": adapt_onc_mu,
}
PAUSING = frozenset({"bls_quota", "http_429", "storage_contract"})
INTENT_REASONS = frozenset({"intent_forged", "intent_unreadable"})


def base_text(digest_hex: str) -> str:
    return base64.b64encode(bytes.fromhex(digest_hex)).decode()


def load_inputs(run: CaptureRun) -> tuple[list[dict], dict[str, dict], str]:
    """The tracked queue checked against its lock, and the specification checked against that queue."""
    body = run.queue_path.read_bytes()
    lock = read_json(run.queue_path.with_name(run.queue_path.stem + ".lock.json"))
    queue_sha256 = hashlib.sha256(body).hexdigest()
    require(queue_sha256 == lock["queue_sha256"], "Queue differs from its lock")
    units = json.loads(body)["queue"]
    require(len(units) == lock["entries"] and len({unit["snapshot_id"] for unit in units}) == len(units), "Queue entries differ from its lock")
    document = read_json(run.specs_path)
    require(document.get("kind") == "capture_specs" and document.get("queue_sha256") == queue_sha256, "Capture specification belongs to another queue")
    return units, document["specs"], queue_sha256


def member_map_id(spec: Mapping[str, Any]) -> str | None:
    members = spec.get("archive_members")
    return records.sha256_text(records.canonical(sorted(members, key=lambda item: item["member_chain"]))) if members else None


def unit_identity(unit: dict, spec: Mapping[str, Any]) -> dict[str, Any]:
    """The canonical request identity of a unit: source, handler mode, request and reviewed selection. Never a snapshot ID, a time or a run."""
    handler = redownload.handler_mode(unit)
    if spec.get("mode") != unit["mode"]:
        raise SpecError("The unit's specification names another mode")
    selection: dict[str, Any] = {"pages": unit["pages"], "members": member_map_id(spec)}
    if handler == "mmd_api":
        mmd = spec.get("mmd")
        if not (isinstance(mmd, dict) and isinstance(mmd.get("measure_id"), str) and isinstance(mmd.get("year"), int)):
            raise SpecError("An MMD unit needs its measure and year in its specification")
        selection["mmd"] = {"measure_id": mmd["measure_id"], "year": mmd["year"]}
    elif handler in manual_content.REBUILT_MODES:
        # The units of one mode share the address of the publisher's page and differ only by the files they store. The stale records in storage have this key.
        if not spec.get("stored_data_files"):
            raise SpecError("A HUD or WONDER unit needs its stored file names in its specification")
        selection = {"pages": unit["pages"], "stored_data_files": sorted(spec["stored_data_files"])}
    elif handler in COLLECTOR_MODES:
        if not (isinstance(spec.get("plan_item"), str) and spec["plan_item"]):
            raise SpecError("A collector unit needs a plan_item in its specification")
        selection["plan_item"] = spec["plan_item"]
    request = {"method": "POST" if handler == "bls_api_v2" else "GET", "url": canonical_url(unit["url"])}
    return {"source_id": unit["source_id"], "mode": handler, "request": request, "selection": selection}


def unit_key_of(unit: dict, spec: Mapping[str, Any]) -> str:
    return records.unit_key(unit_identity(unit, spec))


def expectation(run: CaptureRun, unit: dict, spec: Mapping[str, Any]) -> dict[str, Any]:
    """What a stored record and its receipt must say for this unit, taken from the trusted queue, specification and routes and never from the record."""
    if "routes" not in run.cache:
        run.cache["registry"] = run.cache.get("registry") or load_registry()
        run.cache["routes"] = load_routes(run.cache["registry"])
    route = run.cache["routes"].get(unit["source_id"])
    if route is None:
        raise SpecError("The unit's source has no collection route")
    handler = redownload.handler_mode(unit)
    mmd = spec.get("mmd") if handler == "mmd_api" else None
    plan_item = spec.get("plan_item")
    if handler in manual_content.REBUILT_MODES:
        try:
            _, name = manual_content.plan_unit(unit, dict(spec))
        except manual_content.ManualUnitError as error:
            raise SpecError(str(error)) from None
        batch = manual_content.batch_of(handler, name, manual_content.Scopes().plan(handler))
        if batch is None:
            raise SpecError("No plan names the unit's original")
        plan_item = batch["id"]
    return {
        "source_id": unit["source_id"],
        "mode": handler,
        "collection": f"{route['publisher']}/{route['collection']}",
        "url": canonical_url(unit["url"]),
        "method": "POST" if handler == "bls_api_v2" else "GET",
        "plan_item": plan_item,
        "mmd": {"measure_id": mmd["measure_id"], "year": mmd["year"]} if mmd else None,
        "members": spec.get("archive_members") or None,
    }


def named(storage: Any) -> dict[str, str]:
    return {"Bucket": storage.configuration["data_bucket_name"], "ExpectedBucketOwner": storage.configuration["expected_account_id"]}


def listing_page(call: Callable[..., dict], operation: str, storage: Any, **arguments: Any) -> dict:
    """One page of a listing through the store's own client. An SDK failure, a refusal or a lost connection, becomes a ``StorageError`` that holds only the
    provider's short code, as every call through the task storage does, so a run can isolate it to the source that asked."""
    try:
        return call(**named(storage), **arguments)
    except (ClientError, BotoCoreError) as error:
        failure = StorageError(operation, task_role.error_code(error))
        if (journal := getattr(storage, "journal", None)) is not None:
            journal.fault(operation, failure)
        raise failure from None


def incomplete(operation: str) -> s3_listing.Refuse:
    """The refusal of a listing page that cannot show its listing is complete: a ``StorageError`` with the closed code ``listing_incomplete``, caused by
    the reason (``s3_listing.following``)."""

    def refuse(reason: str) -> StorageError:
        failure = StorageError(operation, "listing_incomplete")
        failure.__cause__ = s3_listing.IncompleteListing(reason)
        return failure

    return refuse


def list_objects(storage: Any, prefix: str) -> list[dict]:
    """Every current object under a prefix with its last modified time, from the store's own listing."""
    found: list[dict] = []
    options: dict[str, str] | None = {}
    seen: list[dict[str, str]] = []
    while options is not None:
        page = listing_page(storage.client.list_objects_v2, "list-objects-v2", storage, Prefix=prefix, **options)
        options = s3_listing.following(page, s3_listing.OBJECTS, incomplete("list-objects-v2"), seen)
        found.extend(page.get("Contents", []))
    return found


def version_pages(storage: Any, prefix: str) -> Iterator[dict]:
    """The pages of a prefix's version listing, each checked to be followed to the end."""
    options: dict[str, str] | None = {}
    seen: list[dict[str, str]] = []
    while options is not None:
        page = listing_page(storage.client.list_object_versions, "list-object-versions", storage, Prefix=prefix, **options)
        options = s3_listing.following(page, s3_listing.VERSIONS, incomplete("list-object-versions"), seen)
        yield page


def list_versions(storage: Any, prefixes: Iterable[str]) -> list[dict]:
    """Every object version and delete marker under the prefixes, sorted, as plain facts a later listing can be compared with."""
    found: dict[tuple[str, str, str], dict] = {}
    for prefix in prefixes:
        for page in version_pages(storage, prefix):
            for item in page.get("Versions", []):
                found[(item["Key"], item["VersionId"], "version")] = {
                    "key": item["Key"],
                    "version_id": item["VersionId"],
                    "etag": item.get("ETag"),
                    "kind": "version",
                }
            for item in page.get("DeleteMarkers", []):
                found[(item["Key"], item["VersionId"], "delete_marker")] = {
                    "key": item["Key"],
                    "version_id": item["VersionId"],
                    "etag": None,
                    "kind": "delete_marker",
                }
    return [found[name] for name in sorted(found)]


class Problem(str):
    """A problem of the evidence step: its text, and in ``reason`` the fixed name of its sort, or for a unit that did not complete its recorded reason, or for
    a unit that was not attempted the name of its list. The failure record of the job keeps only the closed code of ``reason``
    (``scripts.phase_failure.evidence_code``), never the text."""

    reason: str

    def __new__(cls, text: str, reason: str) -> Problem:
        found = super().__new__(cls, text)
        found.reason = reason
        return found


def of_sort(reason: str, texts: Iterable[str]) -> list[str]:
    """The texts as problems of one sort."""
    return [Problem(text, reason) for text in texts]


def diff_versions(before: list[dict], after: list[dict], allowed_new: Mapping[str, int]) -> list[str]:
    """What differs between two version listings, as problems: a removed or changed version, any new delete marker, and more new versions of a key than
    ``allowed_new`` names for it."""
    problems = []
    earlier = {(item["key"], item["version_id"], item["kind"]): item for item in before}
    later = {(item["key"], item["version_id"], item["kind"]): item for item in after}
    for name, item in earlier.items():
        if name not in later or later[name]["etag"] != item["etag"]:
            problems.append(f"version of {item['key']} was removed or replaced")
    added: Counter = Counter()
    for name, item in later.items():
        if name in earlier:
            continue
        if item["kind"] == "delete_marker":
            problems.append(f"new delete marker on {item['key']}")
        else:
            added[item["key"]] += 1
    for key, count in sorted(added.items()):
        if key not in allowed_new:
            problems.append(f"unexpected new version of {key}")
        elif count > allowed_new[key]:
            problems.append(f"{count} new versions of {key}; the run may add {allowed_new[key]}")
    return problems


def verify_object(storage: Any, item: Mapping[str, Any]) -> str | None:
    """Check one object a record names by its exact version: length and SHA-256 checksum. None means it matches."""
    try:
        reply = storage.call("s3api", "head-object", ["--key", item["key"], "--version-id", item["version_id"], "--checksum-mode", "ENABLED"])
    except StorageError as error:
        return f"{item['key']} cannot be read at its version ({error.code})"
    if reply.get("VersionId") != item["version_id"] or reply.get("ContentLength") != item["byte_count"]:
        return f"{item['key']} differs from its recorded version or length"
    if reply.get("ChecksumSHA256") != base_text(item["sha256"]):
        return f"{item['key']} differs from its recorded digest"
    return None


def read_version(storage: Any, key: str, version_id: str) -> bytes:
    """The bytes of one stored object at an exact version."""
    with tempfile.TemporaryDirectory(prefix="record_read_") as folder:
        local = Path(folder) / "record.json"
        storage.call("s3api", "get-object", ["--key", key, "--version-id", version_id, str(local)])
        return local.read_bytes()


def read_stored(storage: Any, key: str) -> bytes:
    """The bytes of one stored object at its current version."""
    return read_version(storage, key, str(storage.call("s3api", "head-object", ["--key", key])["VersionId"]))


def read_record(storage: Any, key: str, root: str) -> dict[str, Any]:
    """Read one stored record at its current version and refuse it unless it is exactly the schema and names its own key."""
    return records.parse(read_stored(storage, key), key=key, root=root)


def read_intent(storage: Any, key: str, root: str, source_id: str | None = None) -> dict[str, Any]:
    """Read one stored intent at its current version. A malformed or copied intent and an unreadable one are refused with their own fixed reasons."""
    try:
        return intents.parse(read_stored(storage, key), key=key, root=root, source_id=source_id)
    except intents.IntentError:
        raise IntentRefused("intent_forged") from None
    except StorageError:
        raise IntentRefused("intent_unreadable") from None


def create_new(storage: Any, key: str, body: bytes) -> bool:
    """Create one object if no object has its key. False means another writer's object is already there; it is never replaced."""
    digest = hashlib.sha256(body).hexdigest()
    with tempfile.TemporaryDirectory(prefix="run_object_") as folder:
        local = Path(folder) / "object.json"
        local.write_bytes(body)
        arguments = ["--key", key, "--body", str(local), "--if-none-match", "*", "--checksum-algorithm", "SHA256", "--checksum-sha256", base_text(digest)]
        try:
            storage.call("s3api", "put-object", [*arguments, "--metadata", json.dumps({"sha256": digest})])
        except StorageError as conflict:
            if conflict.code not in redownload.CREATE_CONFLICTS:
                raise
            return False
    return True


def claim_intent(run: CaptureRun, unit: dict, key: str, generation: int, snapshot_id: str) -> str:
    """The snapshot ID this attempt stores under: its own when it wrote the intent, else the one an earlier attempt's intent already names."""
    target = intents.intent_key(run.root, key, generation)
    body = intents.encode(intents.build(unit_key=key, generation=generation, snapshot_id=snapshot_id, run_id=run.run_id))
    if create_new(run.storage, target, body):
        return snapshot_id
    return read_intent(run.storage, target, run.root, unit["source_id"])["snapshot_id"]


def read_json_object(storage: Any, item: Mapping[str, Any]) -> Any:
    """The JSON an object a record names holds, read at the exact version the record names."""
    return json.loads(read_version(storage, item["key"], item["version_id"]))


def stored_name(entry: Mapping[str, Any]) -> str:
    """The name a stored object carries: its stored file name, else the last part of its storage path."""
    return str(entry.get("stored_file_name") or Path(entry["storage_path"]).name)


def listed_objects(entries: Iterable[Mapping[str, Any]]) -> tuple[set[tuple], set[tuple], set[tuple]]:
    """The receipt, data and other objects manifest entries list, as comparable facts: key, exact version, digest and length, then the stored file name of
    a data object or the role of another one. Only the transport and inventory roles are left out."""
    receipts: set[tuple] = set()
    data: set[tuple] = set()
    other: set[tuple] = set()
    for entry in entries:
        role, item = entry["role"], entry["object"]
        fact = (item["key"], str(item["version_id"]), item["sha256"], item["byte_count"])
        if role == "capture_receipt":
            receipts.add(fact)
        elif role == "data":
            data.add((*fact, stored_name(entry)))
        elif role not in SKIPPED_ROLES:
            other.add((*fact, role))
    return receipts, data, other


def recorded_objects(record: Mapping[str, Any]) -> tuple[set[tuple], set[tuple], set[tuple]]:
    """The receipt, data and other objects a record names, as the same facts ``listed_objects`` gives."""

    def fact(item: Mapping[str, Any]) -> tuple:
        return (item["key"], item["version_id"], item["sha256"], item["byte_count"])

    return (
        {fact(record["receipt"])},
        {(*fact(item), item["stored_file_name"]) for item in record["data_objects"]},
        {(*fact(item), item["role"]) for item in record["other_objects"]},
    )


def manifest_entries(storage: Any, record: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Every object entry the record's manifests list, each manifest read at the exact version the record names."""
    return [entry for manifest in record["manifests"] for entry in read_json_object(storage, manifest)["objects"]]


def object_set_problems(record: Mapping[str, Any], entries: Iterable[Mapping[str, Any]]) -> list[str]:
    """Problems with the object set, in both directions: what the record names must be what its manifests list, with the same roles and stored names."""
    problems: list[str] = []
    for found, said, label in zip(listed_objects(entries), recorded_objects(record), ("receipt", "data object", "other object"), strict=True):
        problems.extend(f"{key} is not listed by the record's manifests as it is named" for key, *_ in sorted(said - found))
        problems.extend(f"{key} is listed by the record's manifests as a {label} that the record omits or names otherwise" for key, *_ in sorted(found - said))
    return problems


def member_problems(storage: Any, entries: list[dict[str, Any]], reviewed: list[dict[str, Any]] | None) -> list[str]:
    """Problems with the archive member map the manifests bind: the stored map and the stored members must be the specification's reviewed member map."""
    # Each dataset folder's manifest lists the archive's one member map, so repeated listings of the same stored object count once.
    distinct = {json.dumps(entry["object"], sort_keys=True) for entry in entries if entry["role"] == "archive_inventory"}
    inventories = [json.loads(text) for text in sorted(distinct)]
    if not reviewed:
        return ["the manifests list an archive member map that the specification does not name"] if inventories else []
    if len(inventories) != 1:
        return ["the manifests do not list exactly one archive member map"]
    body = read_version(storage, inventories[0]["key"], str(inventories[0]["version_id"]))
    if hashlib.sha256(body).hexdigest() != inventories[0]["sha256"]:
        return ["the archive member map differs from its listed digest"]
    wanted = {(tuple(item["member_chain"]), item["role"], item["dataset_id"]) for item in reviewed}
    stored = {(tuple(item["member_chain"]), item["role"], item["dataset_id"]) for item in json.loads(body)["members"]}
    placed = {(tuple(entry["member_chain"]), entry["role"], entry["mapped_dataset_id"]) for entry in entries if "member_chain" in entry}
    problems = []
    if stored != wanted:
        problems.append("the stored archive member map differs from the specification's reviewed member map")
    if placed != {(chain, role, dataset if role == "data" else None) for chain, role, dataset in wanted}:
        problems.append("the stored members' roles or dataset folders differ from the specification's reviewed member map")
    return problems


def receipt_problems(receipt: Mapping[str, Any], expected: Mapping[str, Any]) -> list[str]:
    """Problems with the receipt a record names against the request the trusted specification describes."""
    try:
        lineage = json.loads(receipt["lineage"]["extraction_or_query"])
        acquisition, found_source = receipt["acquisition"], receipt["source"]["source_record_id"]
    except (KeyError, TypeError, ValueError):
        return ["the receipt has no readable source, acquisition or lineage"]
    problems = []
    if found_source != expected["source_id"]:
        problems.append("the receipt belongs to another source")
    if lineage.get("mode") != expected["mode"]:
        problems.append("the receipt belongs to another handler")
    if expected["mode"] in URL_BOUND and (
        canonical_url(acquisition.get("requested_url") or "") != expected["url"] or acquisition.get("request_method") != expected["method"]
    ):
        problems.append("the receipt answers another request")
    name = LINEAGE_ID.get(expected["mode"])
    if name is not None and lineage.get(name) != expected["plan_item"]:
        problems.append("the receipt names another planned item")
    if expected["mmd"] is not None and (lineage.get("measure_id"), lineage.get("year")) != (expected["mmd"]["measure_id"], expected["mmd"]["year"]):
        problems.append("the receipt names another measure or year")
    return problems


def binding_problems(storage: Any, record: Mapping[str, Any], expected: Mapping[str, Any] | None) -> list[str]:
    """Problems with the binding of a record: its objects are exactly what its manifests list and, when the requested unit is known, its receipt, handler
    and member map are that unit's."""
    try:
        entries = manifest_entries(storage, record)
        problems = object_set_problems(record, entries)
    except (StorageError, ValueError, KeyError, TypeError):
        return ["the record's manifests cannot be read as a list of objects"]
    if expected is None:
        return problems
    problems.extend(f"the record names another {name}" for name in ("source_id", "mode", "collection") if record[name] != expected[name])
    try:
        problems.extend(receipt_problems(read_json_object(storage, record["receipt"]), expected))
    except (StorageError, ValueError):
        problems.append("the receipt cannot be read")
    try:
        problems.extend(member_problems(storage, entries, expected["members"]))
    except (StorageError, ValueError, KeyError, TypeError):
        problems.append("the archive member map cannot be read")
    return problems


def verify_record(storage: Any, key: str, root: str, expected: Mapping[str, Any] | None = None) -> list[str]:
    """Problems with one stored record: unreadable, malformed, copied under another key, naming an object that does not match, or not the requested unit's."""
    try:
        record = read_record(storage, key, root)
    except (records.RecordError, StorageError) as error:
        return [f"{key}: {error}"]
    found = [problem for item in records.objects_named(record) if (problem := verify_object(storage, item))]
    return found or [f"{key}: {problem}" for problem in binding_problems(storage, record, expected)]


def verify_records(storage: Any, root: str) -> list[str]:
    """The host evidence step for records: every record under the root's unit folders verifies by version."""
    problems: list[str] = []
    prefix = f"{root}{records.UNITS_FOLDER}"
    for item in list_objects(storage, prefix):
        problems.extend(verify_record(storage, item["Key"], root))
    return problems


def evidence_prefixes(root: str) -> list[str]:
    """What the host evidence step lists before and after a run: the capture root and the BLS ledger, which every root shares."""
    return sorted({root, task_role.BLS_LEDGER_PREFIX})


def intent_problems(storage: Any, root: str, run_record: Mapping[str, Any], new_intents: list[str]) -> list[str]:
    """Problems with the intents of a run: a new intent that does not read as its key says, and a unit it stored whose intent is missing."""
    problems = []
    for key in new_intents:
        try:
            read_intent(storage, key, root)
        except IntentRefused as refusal:
            problems.append(f"{key}: {refusal.reason}")
    for item in [*run_record["units"]["completed"], *run_record["units"]["changed"]]:
        found = list_objects(storage, records.unit_prefix(root, item["unit_key"]))
        if item["reason"] == REVERTED:
            parts = records.key_payload(newest(found)["Key"], root, item["unit_key"]) if found else None
            if parts is None or parts[1] != run_record["run_id"]:
                problems.append(f"unit {item['unit_key']} claims a reversion but its newest record is not this run's reversion record")
            continue
        generation = len(found)
        if not list_objects(storage, intents.intent_key(root, item["unit_key"], generation)):
            problems.append(f"unit {item['unit_key']} has no intent for generation {generation}")
    return problems


def tally_writes(root: str, keys: Iterable[str]) -> dict[str, int]:
    """What a run's recorded writes were: intents, shared ledger entries, run objects and, for every other key, stored objects and completion records."""
    counts = {"intents_created": 0, "bls_ledger_entries_added": 0, "run_objects": 0, "objects_created": 0}
    for key in keys:
        if key.startswith(f"{root}{intents.INTENTS_FOLDER}"):
            counts["intents_created"] += 1
        elif key.startswith(task_role.BLS_LEDGER_PREFIX):
            counts["bls_ledger_entries_added"] += 1
        elif key.startswith((f"{root}{records.RUNS_FOLDER}", f"{root}{source_cooldown.FOLDER}")):
            counts["run_objects"] += 1
        else:
            counts["objects_created"] += 1
    return counts


def outcome_problems(units: Mapping[str, Any]) -> list[str]:
    """A bootstrap run is complete only when every unit it was given ended with a completion record or a recent stale record."""
    problems: list[str] = [
        Problem(f"unit {item['unit_key'] or item['snapshot_id']} did not complete: {item['reason']}", str(item["reason"]))
        for item in [*units["failed"], *units["refused"]]
    ]
    problems.extend(
        Problem(f"unit {snapshot_id} was not attempted ({name})", name)
        for name in ("paused_not_attempted", "keyed_not_attempted")
        for snapshot_id in units[name]
    )
    return problems


def skip_problems(storage: Any, root: str, run_record: Mapping[str, Any]) -> list[str]:
    """Problems with the units the run skipped: each has its verified completion record or a stale record younger than the retry interval."""
    units, counters, problems = run_record["units"], run_record["counters"], []
    if counters["skipped_complete"] != len(units["skipped_complete"]) or counters["skipped_recent_stale"] != len(units["skipped_recent_stale"]):
        problems.append("the skip counters differ from the units the run record lists")
    problems.extend(
        f"unit {key} was skipped as complete but has no completion record"
        for key in units["skipped_complete"]
        if not list_objects(storage, records.unit_prefix(root, key))
    )
    started, retry = datetime.fromisoformat(run_record["started_at_utc"]), timedelta(seconds=run_record["stale_retry_seconds"])
    for key in units["skipped_recent_stale"]:
        found = list_objects(storage, records.stale_prefix(root, key))
        if not found or started - newest(found)["LastModified"] >= retry:
            problems.append(f"unit {key} was skipped as recently stale but has no stale record from the retry interval")
    return problems


def manual_problems(storage: Any, root: str, run_record: Mapping[str, Any]) -> list[str]:
    """Problems with the manual units the run lists as stale or missing.

    A stale unit keeps a verified earlier capture and has a stale record, so the owner's list is complete. A missing unit has no verified capture to fall
    back on (its file is not in the seed and no stored capture verifies), so the run does not have the data: it is a problem, as a paused unit is.
    """
    problems = [
        item["problem"]
        if "problem" in item
        else f"unit {item['unit_key']} has no seed file and no verified earlier capture ({item['reason']})"
        + (f": place the file {item['seed_file']} and start the run again" if "seed_file" in item else "")
        for item in run_record.get("missing_units", [])
    ]
    listed = [*run_record.get("stale_units", []), *run_record.get("missing_units", [])]
    problems.extend(
        f"unit {item['unit_key']} is listed as stale but has no stale record"
        for item in listed
        if not list_objects(storage, records.stale_prefix(root, item["unit_key"]))
    )
    return problems


def check_run(storage: Any, run_record: Mapping[str, Any], before: list[dict]) -> list[str]:
    """The host evidence step: reconcile every unit, verify the records by version and diff the version listings before and after the run.

    The only new versions allowed are the writes the run recorded at its storage boundary, one new version for each, and exactly one new version of its
    run record. A recorded write must be new in the listing, nothing may be removed, replaced or marked deleted, and a run that attempted nothing allows
    no new shared ledger entry. Every unit ends with a verified record, or the run fails.
    """
    root, run_id, counters, units = run_record["root"], run_record["run_id"], run_record["counters"], run_record["units"]
    after = list_versions(storage, evidence_prefixes(root))
    known = {(item["key"], item["version_id"], item["kind"]) for item in before}
    new_keys = [item["key"] for item in after if (item["key"], item["version_id"], item["kind"]) not in known and item["kind"] == "version"]
    run_key, writes, listed_new = records.run_record_key(root, run_id), Counter(run_record["writes"]), Counter(new_keys)
    proof = counters["units_attempted"] == 0
    foreign = Counter({key: 1 for key in listed_new if key.startswith(task_role.BLS_LEDGER_PREFIX) and key not in writes})
    problems = of_sort("versions_changed", diff_versions(before, after, writes + Counter({run_key: 1}) + (Counter() if proof else foreign)))
    if proof and foreign:
        problems.append(Problem("the shared BLS ledger changed during a run that attempted nothing", "versions_changed"))
    problems.extend(of_sort("write_not_listed", (f"recorded write {key} is not a new version in the listing" for key in sorted(writes - listed_new))))
    if run_key not in listed_new:
        problems.append(Problem("the run record is not new", "write_not_listed"))
    tally = tally_writes(root, run_record["writes"])
    said = {name: counters[name] for name in ("objects_created", "intents_created", "bls_ledger_entries_added")}
    if said != {name: tally[name] for name in said}:
        problems.append(Problem(f"the recorded writes hold { ({name: tally[name] for name in said}) }; the counters say {said}", "counters_differ"))
    new_intents = sorted(key for key in new_keys if key.startswith(f"{root}{intents.INTENTS_FOLDER}"))
    if len(new_intents) != counters["intents_created"]:
        problems.append(Problem(f"the listing holds {len(new_intents)} new intents; the counters say {counters['intents_created']}", "counters_differ"))
    problems.extend(outcome_problems(units))
    problems.extend(of_sort("skip_unproven", skip_problems(storage, root, run_record)))
    problems.extend(of_sort("manual_unproven", manual_problems(storage, root, run_record)))
    problems.extend(of_sort("intent_problem", intent_problems(storage, root, run_record, new_intents)))
    problems.extend(of_sort("record_unverified", verify_records(storage, root)))
    if not run_record["recheck"]:
        for item in units["completed"]:
            found = list_objects(storage, records.unit_prefix(root, item["unit_key"]))
            if len(found) != 1:
                problems.append(Problem(f"unit {item['unit_key']} has {len(found)} completion records", "completion_count"))
    return problems


def newest(found: list[dict]) -> dict:
    return max(found, key=lambda item: (item["LastModified"], item["Key"]))


def clear_scratch(scratch: Path) -> None:
    """Remove the working folders an earlier process left. Only folders named like a unit key are touched."""
    scratch.mkdir(parents=True, exist_ok=True)
    for child in scratch.iterdir():
        if child.is_dir() and not child.is_symlink() and UNIT_FOLDER.fullmatch(child.name):
            shutil.rmtree(child)


def local_payload(receipt: dict, mapping: dict | None) -> list[tuple[str, str]]:
    """The (stored name, SHA-256) pairs of the data-role files, known before anything is stored."""
    if mapping is not None:
        names = stored_member_names(mapping["members"])
        return [(names[tuple(item["member_chain"])], item["sha256"]) for item in mapping["members"] if item["role"] == "data"]
    return [(item["stored_file_name"], item["sha256"]) for item in receipt["artifacts"] if item["role"] == "data"]


def archive_mapping(unit: Mapping[str, Any], spec: Mapping[str, Any], receipt_path: Path, registry: dict) -> dict:
    """The reviewed member map of a fresh archive: roles and datasets from the specification, digests from the fresh members."""
    receipt = read_json(receipt_path)
    artifact = receipt["artifacts"][0]
    lineage = json.loads(receipt["lineage"]["extraction_or_query"])
    reviewed = {tuple(item["member_chain"]): item for item in spec["archive_members"]}
    route = load_routes(registry)[unit["source_id"]]
    with tempfile.TemporaryDirectory(dir=receipt_path.parent) as scratch:
        leaves = expand_tree(receipt_path.parent / artifact["storage_path"], Path(scratch) / "leaves", artifact["sha256"])
        if set(reviewed) != set(leaves):
            raise ContractFailure("archive_members_differ")
        for chain, item in reviewed.items():
            refuse_page(leaves[chain]["local_path"], "/".join(chain), item["role"])
        members = [
            {
                "member_chain": list(chain),
                "sha256": leaves[chain]["sha256"],
                "bytes": leaves[chain]["byte_count"],
                "role": item["role"],
                "dataset_id": item["dataset_id"],
            }
            for chain, item in reviewed.items()
        ]
    return {
        "registry_sha256": canonical_hash(registry),
        "source_ids": [unit["source_id"]],
        "route_ids": [lineage["route_id"]],
        "url": unit["url"],
        "release_date": receipt["release"]["release_date"],
        "collection_root": f"{route['publisher']}/{route['collection']}",
        "sha256": artifact["sha256"],
        "bytes": artifact["byte_count"],
        "members": members,
    }


def download_name(unit: Mapping[str, Any], spec: Mapping[str, Any]) -> str:
    stored = spec.get("stored_data_files") or []
    if stored:
        return str(stored[0])
    tail = re.sub(r"[^A-Za-z0-9._-]", "_", unit["url"].split("?")[0].rsplit("/", 1)[-1])
    return tail if tail and tail[0].isalnum() else "download_" + tail


def release_bindings(unit: Mapping[str, Any], spec: Mapping[str, Any], registry: Mapping[str, Any]) -> dict[str, str]:
    """The receipt lineage bindings a held source's specification names, through the tracked release record. An unusable binding is a specification error."""
    from scripts.acquisition import history_routes

    source = next(item for item in registry["sources"] if item["source_id"] == unit["source_id"])
    try:
        return history_routes.lineage_bindings(source, {"release_binding": spec["release_binding"]})
    except CaptureError:
        raise SpecError("The release binding is unknown or the source is not held") from None


def staged_bytes(unit: Mapping[str, Any]) -> int:
    """The size a unit is planned at before it starts (byte cap, disk and download time): its recorded bytes, or the 1 GiB file bound of the one named HHS
    unit (project rule 25), whose recorded bytes are older than its growing export."""
    return max(unit["bytes"], unit_file_bound(unit["snapshot_id"])) if unit_file_bound(unit["snapshot_id"]) > FILE_BOUND else unit["bytes"]


def download_seconds(expected_bytes: int) -> float:
    """The time one file download may take in all: the expected size at the slowest accepted rate, within 300 seconds and the 3,600 that ``Limits`` allows."""
    return min(3600.0, max(300.0, expected_bytes / MIN_DOWNLOAD_RATE))


def capture_file(unit: dict, spec: dict, folder: Path, run: CaptureRun, opener: Any) -> Path:
    """Download one file unit into the unit's working folder and return its local receipt. The plan comes from the specification, not a stored receipt."""
    registry = registry_of(run, unit)
    template = spec.get("receipt_template")
    if not isinstance(template, dict):
        raise SpecError("A file unit needs a receipt_template in its specification")
    fmt = spec.get("expected_format")
    if not isinstance(fmt, str):
        raise SpecError("A file unit needs an expected_format in its specification")
    template = {name: value for name, value in template.items() if name != "expected_sha256"}
    plan = template | {"route_id": route_id_of(unit, registry), "file_name": download_name(unit, spec), "expected_format": fmt}
    if "release_binding" in spec:
        plan |= {"lineage_bindings": release_bindings(unit, spec, registry)}
    if spec.get("reviewed_unsigned_redirect"):
        from scripts.acquisition.history_redirects import install_redirect

        install_redirect(unit["url"], spec["reviewed_unsigned_redirect"])
    bound = unit_file_bound(unit["snapshot_id"])
    size = bound if bound > FILE_BOUND else min(4 * 2**30, max(2 * unit["bytes"], 2**20))
    limits = StopAtRateLimit(attempts=MAX_ATTEMPTS, max_seconds=download_seconds(staged_bytes(unit)), max_bytes=size)
    return capture(plan, folder, registry, validator_of(run), limits, opener)


def stored_objects(reconciliation: dict) -> tuple[dict, list[dict], list[dict], list[dict]]:
    """The receipt, manifest, data and other objects a storage call recorded, each with its exact version."""
    items = reconciliation["objects"]
    receipt = next(item for item in items if item["role"] == "capture_receipt")
    data: list[dict] = []
    other: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for item in items:
        record = item["object"]
        if item["role"] in SKIPPED_ROLES or (item["role"], record["key"]) in seen:
            continue
        seen.add((item["role"], record["key"]))
        (data if item["role"] == "data" else other).append(record | {"role": item["role"], "stored_file_name": stored_name(item)})
    return receipt["object"], [item["object"] for item in reconciliation["manifests"]], data, other


@dataclass
class Result:
    """What one unit ended with: its key, its source and how it counted."""

    key: str
    unit: dict
    status: str
    reason: str | None = None
    detail: str | None = None
    notes: tuple[str, ...] = ()


def rechecks(run: CaptureRun, unit: Mapping[str, Any]) -> bool:
    """Whether the run downloads the unit again and compares its payload: every unit of a monthly run and the named snapshots of a retry, but never a release
    file, which its publisher retired and which cannot change."""
    return unit.get("mode") != manual_content.RELEASE_FILE and (run.recheck or unit["snapshot_id"] in run.recheck_units)


def close_unit(run: CaptureRun, unit: dict, key: str, target: str, body: bytes, expected: Mapping[str, Any], reason: str | None = None) -> Result:
    """Create the unit's completion record once. When another run created it first, the unit is complete if that record verifies as this unit's.

    A conflict whose winner cannot be read yet is read again a bounded number of times. The loser claims no creation: only its own successful puts count.
    """
    ended = "changed" if rechecks(run, unit) else "completed"
    if create_new(run.storage, target, body):
        return Result(key, unit, ended, reason)
    mark = None if run.journal is None else run.journal.faults
    for read in range(CONFLICT_READS):
        try:
            read_record(run.storage, target, run.root)
        except StorageError:
            if read + 1 < CONFLICT_READS:
                time.sleep(CONFLICT_WAIT * 2**read)
            continue
        except records.RecordError as error:
            return Result(key, unit, "refused", RECORD_UNVERIFIED, str(error))
        if run.journal is not None and mark is not None:
            run.journal.faults = mark
        problems = verify_record(run.storage, target, run.root, expected)
        return Result(key, unit, "refused", RECORD_UNVERIFIED, problems[0]) if problems else Result(key, unit, ended, reason)
    raise ContractFailure("completion_conflict_unreadable")


def recheck_unit(run: CaptureRun, unit: dict, key: str, payload: str, retrieved_at_utc: str, expected: Mapping[str, Any]) -> Result | None:
    """A monthly run's decision for a downloaded payload against the unit's records, or None when no record has that payload (a new version).

    The unit's newest record has the payload: unchanged, nothing is written. An older record has it and the newest one does not (A, then B, then A): a
    reversion record names the older record's objects under a key that adds this run's ID, so the newest record is that payload again. No object is copied.
    """
    found = list_objects(run.storage, records.unit_prefix(run.root, key))
    same = [item for item in found if (named := records.key_payload(item["Key"], run.root, key)) is not None and named[0] == payload]
    if not same:
        return None
    latest = newest(found)
    chosen = latest if latest in same else newest(same)
    problems = verify_record(run.storage, chosen["Key"], run.root, expected)
    if problems:
        return Result(key, unit, "refused", RECORD_UNVERIFIED, problems[0])
    if chosen is latest:
        return Result(key, unit, "unchanged")
    older = read_record(run.storage, chosen["Key"], run.root)
    body = records.reverted(older, run_id=run.run_id, code_sha256=run.code_sha256, bundle_sha256=run.bundle_sha256, retrieved_at_utc=retrieved_at_utc)
    return close_unit(run, unit, key, records.record_key(run.root, key, payload, run.run_id), records.encode(body), expected, REVERTED)


def attempt(run: CaptureRun, unit: dict, spec: dict, key: str, opener: Any, state: dict, expected: Mapping[str, Any]) -> Result:
    """Capture, store and close one unit. Its working folder is always removed."""
    folder = run.scratch / key
    folder.mkdir(parents=True)
    try:
        handler = redownload.handler_mode(unit)
        if state["bytes_downloaded"] + staged_bytes(unit) > run.byte_cap:
            raise ContractFailure("byte_cap_exceeded")
        # An archive that is stored member by member is expanded beside its stored copy, within the shared bound of the expansion.
        expansion = TREE_BYTES if spec.get("archive_members") else 0
        if manual_units.admitted_free(run.scratch, run.disk_share) <= 2 * staged_bytes(unit) + expansion + 2**30:
            raise ContractFailure("not_enough_disk_space")
        registry = registry_of(run, unit)
        adapter = {**ADAPTERS, **run.adapters}.get(handler)
        if adapter is None:
            require(handler == "file", "The unit has no reviewed handler")
        try:
            receipt_path = adapter(unit, spec, folder, run, opener) if adapter else capture_file(unit, spec, folder, run, opener)
        except rate_limit.RateLimited as limited:
            raise rate_limit_of(run, limited, unit["source_id"]) from None
        receipt = read_json(receipt_path)
        if receipt["snapshot_status"] != "acquired_unvalidated":
            raise ContractFailure((receipt["quality_profile"]["checks_failed"] or ["capture_failed"])[0])
        mapping = archive_mapping(unit, spec, receipt_path, registry) if spec.get("archive_members") else None
        recorded = spec.get("receipt_template", {}).get("expected_sha256") if adapter is None else None
        notes = (DIGEST_DIFFERS,) if recorded is not None and receipt["artifacts"][0]["sha256"] != recorded else ()
        payload = records.payload_sha256(local_payload(receipt, mapping))
        target = records.record_key(run.root, key, payload)
        if rechecks(run, unit) and (decided := recheck_unit(run, unit, key, payload, receipt["acquisition"]["retrieved_at_utc"], expected)) is not None:
            return replace(decided, notes=notes)
        generation = len(list_objects(run.storage, records.unit_prefix(run.root, key))) + 1
        try:
            snapshot_id = claim_intent(run, unit, key, generation, receipt["snapshot_id"])
        except IntentRefused as refusal:
            return Result(key, unit, "refused", refusal.reason)
        if snapshot_id != receipt["snapshot_id"]:
            receipt_path.write_bytes(encoded_json(receipt | {"snapshot_id": snapshot_id}))
        stored = upload_snapshot(receipt_path, [], run.storage, {}, registry, validator_of(run), archive_mapping=mapping, unit=unit["snapshot_id"])
        receipt_object, manifests, data, other = stored_objects(read_json(Path(stored["reconciliation_path"])))
        route = load_routes(registry)[unit["source_id"]]
        body = records.build(
            key=key,
            source_id=unit["source_id"],
            collection=f"{route['publisher']}/{route['collection']}",
            mode=redownload.handler_mode(unit),
            run_id=run.run_id,
            code_sha256=run.code_sha256,
            bundle_sha256=run.bundle_sha256,
            retrieved_at_utc=receipt["acquisition"]["retrieved_at_utc"],
            receipt=receipt_object,
            manifests=manifests,
            data_objects=data,
            other_objects=other,
        )
        if body["payload_sha256"] != payload:
            raise ContractFailure("payload_differs_after_storage")
        return replace(close_unit(run, unit, key, target, records.encode(body), expected), notes=notes)
    finally:
        if run.slots is not None:
            run.slots.release()
        shutil.rmtree(folder)


def failure_reason(error: Exception) -> str:
    """A fixed code for a failed unit. A ``ContractFailure`` carries its fixed reason code as its message, so that message is the code. Response text and
    other exception messages never become the code; the bounded message of a project contract exception reaches the run record only in its ``detail``
    field, through ``failure_detail``."""
    if isinstance(error, ContractFailure):
        return str(error)
    if isinstance(error, SpecError):
        return "spec_incomplete"
    if isinstance(error, PageMember):
        return error.reason
    return redownload.error_category(error)


def failure_detail(error: Exception) -> str:
    """What the run record says about a failed unit besides its code: the message of the project's own contract exceptions (``CaptureError``,
    ``RegistryError`` and ``ContractFailure`` with their subclasses), cut to ``DETAIL_LIMIT`` characters, and only the type name of any other exception. The
    messages are fixed text, except that a contract may name a value of a response after it checked the value against its public form (the HUD period and scope
    check does, and shows a fixed placeholder for any other text) or a member of the reviewed archive map (``PageMember``); a response body, a request detail
    and a credential are never put in one. A ``StorageError`` names its type only, because its text carries the storage service's own error code, which no
    record may hold."""
    if isinstance(error, (CaptureError, RegistryError, ContractFailure)) and not isinstance(error, StorageError):
        return " ".join(str(error).split())[:DETAIL_LIMIT]
    return type(error).__name__


def recorded_units(run: CaptureRun, units: Iterable[dict], specs: Mapping[str, Any]) -> frozenset[str]:
    """The snapshot IDs of the active units that already have a completion record under the root, from one listing of the root's records. A run that
    rechecks downloads every unit again, so none is recorded for it. A listing that fails, or a unit whose key cannot be made, gives no record: the caller
    then plans for the unit as one that needs staging."""
    folder = f"{run.root}{records.UNITS_FOLDER}"
    try:
        names = {item["Key"][len(folder) :].split("/", 1)[0] for item in list_objects(run.storage, folder)}
    except StorageError:
        return frozenset()
    found: set[str] = set()
    for unit in selected(units, None, None):
        spec = specs.get(unit["snapshot_id"])
        if spec is None or rechecks(run, unit):
            continue
        try:
            if unit_key_of(unit, spec) in names or ("first_capture" in spec and release_file_held(run, unit, spec)):
                found.add(unit["snapshot_id"])
        except (SpecError, StorageError):
            continue
    return frozenset(found)


def decide_skip(run: CaptureRun, unit: Mapping[str, Any], key: str, now: datetime, expected: Mapping[str, Any]) -> tuple[str, str | None]:
    """Before any request: ``complete`` (a verified record), ``refused`` (a record that does not verify), ``stale`` (retry interval not over) or ``go``."""
    if not rechecks(run, unit):
        found = list_objects(run.storage, records.unit_prefix(run.root, key))
        if found:
            problems = verify_record(run.storage, newest(found)["Key"], run.root, expected)
            return ("refused", problems[0]) if problems else ("complete", None)
    stale = list_objects(run.storage, records.stale_prefix(run.root, key))
    if stale and now - newest(stale)["LastModified"] < run.stale_retry:
        return "stale", None
    return "go", None


def cooldown_status(run: CaptureRun, source: str, now: datetime) -> tuple[str, datetime | None]:
    """Whether a source may be asked at NOW: ``open``, ``cooling`` with its resume time, or ``unreadable``.

    The resume time is the largest one saved under the source's cooldown folder by any run of this root. A listing that fails or a key that is no cooldown
    record gives ``unreadable``, and the caller treats it as blocked, so a request is never sent on a cooldown that cannot be read.
    """
    try:
        keys = [item["Key"] for item in list_objects(run.storage, source_cooldown.prefix(run.root, source))]
        latest = source_cooldown.latest(run.root, source, keys)
    except (StorageError, source_cooldown.CooldownError):
        return "unreadable", None
    return ("cooling", latest) if latest is not None and now < latest else ("open", None)


def save_cooldown(run: CaptureRun, source: str, seconds: int, form: str, observed: datetime | None = None, until: datetime | None = None) -> datetime:
    """Save the source's cooldown create-once and return its resume time. A failed save raises, so the run stops before another request.

    The other sub-lanes of a split source are held first, with the resume time, and the hold stays when the save fails: they must send no request while the
    save is pending or after it failed. A 429 that was classified by ``rate_limit_of`` brings its own time, which the hold and the record share."""
    observed = observed or run.clock()
    until = until or source_cooldown.resume_time(observed, seconds)
    held: OSError | None = None
    if run.holds is not None:
        try:
            run.holds.make(source, source_cooldown.REASON, until.isoformat())
        except OSError as error:
            held = error
    # The record is stored even when the hold cannot be written, so a later run still waits; the failed write is raised after it.
    put_once(run, source_cooldown.key(run.root, source, until, run.run_id), source_cooldown.body(source, run.run_id, observed, seconds, form, until))
    if held is not None:
        raise held
    return until


def log_unit(run: CaptureRun, item: Mapping[str, Any], status: str, **more: Any) -> None:
    """The log line of a unit: its snapshot ID, source and status. A failed or refused unit adds its reason and the same bounded detail that the run record
    keeps (``failure_detail``), so the job log says why without the run record. A unit with notes for a review adds them."""
    if run.log is not None:
        run.log(
            {"snapshot_id": item["snapshot_id"], "source_id": item["source_id"], "status": status}
            | ({"reason": item["reason"], "detail": item["detail"]} if "detail" in item else {})
            | ({"notes": item["notes"]} if "notes" in item else {})
            | more
        )


def unverified_entry(key: str, unit: Mapping[str, Any], detail: str | None) -> dict[str, Any]:
    """The run record's entry of a unit that a stored record refused before any request: the fixed reason, and the refusal text as the detail."""
    return {
        "unit_key": key,
        "source_id": unit["source_id"],
        "snapshot_id": unit["snapshot_id"],
        "reason": RECORD_UNVERIFIED,
        "detail": str(detail)[:DETAIL_LIMIT],
    }


def entry(result: Result) -> dict[str, Any]:
    """The run record's entry of a unit. A failed or refused unit also names its detail: the exception's detail, else its refusal text. A unit with notes for a
    review names them."""
    item = {"unit_key": result.key, "source_id": result.unit["source_id"], "snapshot_id": result.unit["snapshot_id"], "reason": result.reason}
    if result.status in {"failed", "refused"}:
        item["detail"] = (result.detail if result.detail is not None else str(result.reason))[:DETAIL_LIMIT]
    if result.notes:
        item["notes"] = list(result.notes)
    return item


class HostClock:
    """The manual-unit handler's clock: the run's own time, and the real monotonic clock and sleep for the spacing between requests to one host."""

    def __init__(self, clock: Callable[[], datetime]) -> None:
        self.clock = clock

    def now(self) -> datetime:
        return self.clock()

    def monotonic(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


class ManualClient:
    """The storage calls of the manual-unit handler over the run's storage client. The task storage only heads, puts and reads by version, so a listing goes
    through the store's own listing (``list_objects``, which checks every page) and is answered as one last page, and a read of the current version names
    that version first."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def call(self, service: str, operation: str, arguments: list[str] | None = None) -> dict:
        given = arguments or []
        if operation == "list-objects-v2":
            found = list_objects(self.storage, given[given.index("--prefix") + 1])
            return {"Contents": [{"Key": item["Key"]} for item in found], "IsTruncated": False} if found else {"IsTruncated": False}
        if operation == "get-object" and "--version-id" not in given:
            key = given[given.index("--key") + 1]
            version = str(self.storage.call(service, "head-object", ["--key", key])["VersionId"])
            return self.storage.call(service, operation, [*given[:-1], "--version-id", version, given[-1]])
        return self.storage.call(service, operation, arguments)


def served_by_handler(unit: Mapping[str, Any]) -> bool:
    """Whether the run serves the unit through the manual-unit handler: an approved manual unit whose original the seed folder gives. Their receipts are
    written by ``manual_receipt``."""
    return unit["disposition"] == "approved_manual" and unit.get("mode") in manual_content.MODES


def first_captured(run: CaptureRun, unit: dict, spec: Mapping[str, Any]) -> bool:
    """Whether the bucket holds the unit's first capture at its root: a current storage manifest of the collection lists each object of it, by exact version,
    digest and length.

    Every manifest of the collection is read, because an unchanged object is listed at the version an earlier capture stored. A bucket without a trace of the
    capture does not hold it. A trace is a manifest of the capture, deleted ones included, or an entry for one of its objects in any manifest. Any other answer
    is unproven, so it raises: the published copy never replaces an original that a manifest once named.
    """
    listed: set[tuple[str, str, str, int]] = set()
    unreadable: list[str] = []
    traced = False
    for page in version_pages(run.storage, f"{expectation(run, unit, spec)['collection']}/manifests/"):
        traced = traced or any(f"/capture_id={unit['snapshot_id']}/" in item["Key"] for item in [*page.get("Versions", []), *page.get("DeleteMarkers", [])])
        for item in page.get("Versions", []):
            if item.get("IsLatest") and item["Key"].endswith("/manifest.json"):
                try:
                    listed |= manifest_objects(read_version(run.storage, item["Key"], item["VersionId"]))
                except (StorageError, ValueError):
                    unreadable.append(item["Key"])
    wanted = {(item["key"], item["version_id"], item["sha256"], item["byte_count"]) for item in manual_units.pointers(spec)}
    traced = traced or not {key for key, *_ in wanted}.isdisjoint(key for key, *_ in listed)
    absent = sorted(wanted - listed)
    if wanted and not absent:
        return True
    advice = f"The published copy does not replace it. Repair the manifest of the first capture of unit {unit['snapshot_id']} and start the run again."
    if unreadable:
        raise manual_units.UnprovenCapture(f"{unreadable[0]} cannot be read as a storage manifest. {advice}")
    if traced:
        raise manual_units.UnprovenCapture(f"No current manifest lists {absent[0][0] if absent else 'the original'} at its recorded version. {advice}")
    return False


def manifest_objects(body: bytes) -> set[tuple[str, str, str, int]]:
    """The key, version, SHA-256 and length of each object a storage manifest lists. Anything but a manifest that bronze reads is refused."""
    document = json.loads(body)
    require(isinstance(document, dict) and {"objects", "snapshot_id", "source_id"} <= set(document), "The object is no storage manifest")
    entries = document["objects"]
    require(isinstance(entries, list) and all(isinstance(item, dict) and isinstance(item.get("object"), dict) for item in entries), "Its objects differ")
    found = [tuple(item["object"].get(name) for name in ("key", "version_id", "sha256", "byte_count")) for item in entries]
    require(all([type(value) for value in item] == [str, str, str, int] for item in found), "Its objects differ")
    return set(found)


def release_file_held(run: CaptureRun, unit: dict, spec: Mapping[str, Any]) -> bool:
    """Whether the bucket holds the publisher's own copy of a release file, from the first capture of the retired unit that its specification names.

    A completion record of that unit under the run's root shows it, and so does a storage manifest of that capture at the bucket root. An object alone does
    not: a capture that stopped before its record leaves objects. A deleted record or manifest does not either: the release then gives the same file again."""
    first = spec["first_capture"]
    if list_objects(run.storage, records.unit_prefix(run.root, first["unit_sha256"])):
        return True
    prefix = f"{expectation(run, unit, spec)['collection']}/manifests/"
    held = (item["Key"] for item in list_objects(run.storage, prefix))
    return any(f"/capture_id={first['snapshot_id']}/" in key and key.endswith("/manifest.json") for key in held)


def release_files_needed(run: CaptureRun) -> frozenset[str]:
    """The snapshot IDs of the release files that the set lacks: no completion record of the unit and no first capture of the publisher's own copy."""
    units, specs, _ = load_inputs(run)
    wanted = [unit for unit in units_of(run, units) if unit.get("mode") == manual_content.RELEASE_FILE]
    return frozenset(
        unit["snapshot_id"]
        for unit in wanted
        if not list_objects(run.storage, records.unit_prefix(run.root, unit_key_of(unit, specs[unit["snapshot_id"]])))
        and not release_file_held(run, unit, specs[unit["snapshot_id"]])
    )


def manual_context(run: CaptureRun, specs: Mapping[str, dict], base: transport.ReviewedTransport, capture_unit: Callable) -> Any:
    """What the handler needs: the run's storage, identity and clock, its own transport handlers and the unit key and collection of the normal capture path."""
    return manual_units.Context(
        client=ManualClient(run.storage),
        root=run.root,
        run_id=run.run_id,
        code_sha256=run.code_sha256,
        bundle_sha256=run.bundle_sha256,
        scratch=run.scratch / "manual_units",
        capture=capture_unit,
        unit_key=lambda unit: unit_key_of(unit, specs[unit["snapshot_id"]]),
        collection=lambda unit: expectation(run, unit, specs[unit["snapshot_id"]])["collection"],
        clock=HostClock(run.clock),
        handlers=base.handlers,
        seed=run.seed,
        disk_share=run.disk_share,
        first_captured=lambda unit: first_captured(run, unit, specs[unit["snapshot_id"]]),
        release_file_held=lambda unit: release_file_held(run, unit, specs[unit["snapshot_id"]]),
    )


def serve_manual(
    run: CaptureRun,
    units: list[dict],
    specs: Mapping[str, dict],
    base: transport.ReviewedTransport,
    opener: Any,
    state: dict[str, Any],
    done: dict[str, list],
    counters: Counter,
) -> Any:
    """Run the manual-unit handler over the units that no earlier record completes, and put each unit it captured through the normal capture path.

    A unit with a verified completion record is skipped before the handler, as every unit is. The handler's capture hands the checked files to ``attempt`` with
    an adapter that writes their receipt, so the unit gets its intent, its stored objects read back by version and its completion record. A unit the handler
    marks stale keeps its last capture and gets a stale record; a failure of the capture path ends only that unit.
    """
    ready: list[dict] = []
    for unit in units:
        spec = specs.get(unit["snapshot_id"])
        try:
            if spec is None:
                raise SpecError("The unit has no specification")
            key, expected = unit_key_of(unit, spec), expectation(run, unit, spec)
            verdict, why = decide_skip(run, unit, key, run.clock(), expected)
        except SpecError:
            done["failed"].append(
                {"unit_key": None, "source_id": unit["source_id"], "snapshot_id": unit["snapshot_id"], "reason": "spec_incomplete", "detail": "SpecError"}
            )
            continue
        except StorageError as error:
            done["failed"].append(
                {
                    "unit_key": key,
                    "source_id": unit["source_id"],
                    "snapshot_id": unit["snapshot_id"],
                    "reason": failure_reason(error),
                    "detail": failure_detail(error),
                }
            )
            continue
        if verdict == "complete":
            done["skipped_complete"].append(key)
        elif verdict == "refused":
            done["refused"].append(unverified_entry(key, unit, why))
        else:
            ready.append(unit)
    if not ready:
        return None
    results: dict[str, Result] = {}

    def capture_unit(unit: dict, spec: dict, files: dict[str, Path]) -> dict:
        key, expected = unit_key_of(unit, spec), expectation(run, unit, spec)
        state["attempts"][key] = state["attempts"].get(key, 0) + 1
        carrying = replace(run, adapters={**run.adapters, redownload.handler_mode(unit): adapt_local(files)})
        try:
            results[unit["snapshot_id"]] = attempt(carrying, unit, spec, key, opener, state, expected)
        except (CaptureError, StorageError, RegistryError, ValueError, OSError, KeyError) as error:
            results[unit["snapshot_id"]] = Result(key, unit, "failed", failure_reason(error), failure_detail(error))
        return {}

    report = manual_units.run(ready, specs, manual_context(run, specs, base, capture_unit))
    for outcome in report.outcomes:
        unit = next(item for item in ready if item["snapshot_id"] == outcome.snapshot_id)
        if outcome.status == "skipped_recent_stale":
            done["skipped_recent_stale"].append(unit_key_of(unit, specs[outcome.snapshot_id]))
        elif outcome.status == "captured":
            result = results[outcome.snapshot_id]
            counters["units_attempted"] += 1
            if result.status in {"unchanged", "changed"}:
                counters[result.status] += 1
            done[result.status].append(entry(result))
        elif outcome.status != "kept":
            counters["units_attempted"] += 1
    return report


def preflight(run: CaptureRun) -> tuple[list[dict], dict[str, dict], str]:
    """The tracked inputs of a run, checked before it sends or writes anything: the queue against its lock, the storage root and the approved hosts."""
    units, specs, queue_sha256 = load_inputs(run)
    require(capture_root() == run.root, "The run's root differs from the capture root the storage path writes under")
    if run.hosts is None or run.hosts_approval is None:
        raise RegistryError("A capture run needs the approved hosts file and its approval")
    problems = redownload_route.host_problems(run.queue_path.read_bytes(), run.hosts, run.hosts_approval)
    require(not problems, "Approved hosts: " + "; ".join(problems))
    return units, specs, queue_sha256


def capture_run(run: CaptureRun) -> tuple[dict[str, Any], dict[str, Any]]:
    """Process the queue's units once, all of them or those of the run's sources, and return the run record and run state, which ``store_run`` stores. A crash
    stores neither.

    The downloader reads the approved hosts file from the environment. The run sets the files it checked against the queue and restores the old values. A run
    that starts while another run executes in the process raises ``RunInProgress`` before it reads or changes anything.
    """
    with owning_process():
        units, specs, queue_sha256 = preflight(run)
        names = (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE)
        earlier = {name: os.environ.get(name) for name in names}
        os.environ[names[0]], os.environ[names[1]] = str(run.hosts), str(run.hosts_approval)
        try:
            return process(run, units, specs, queue_sha256)
        finally:
            for name, value in earlier.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value


def selected(units: Iterable[dict], sources: frozenset[str] | None, part: tuple[int, int] | None) -> list[dict]:
    """The queue's active units of SOURCES (all when None), and of one sub-lane PART (index, count) when given: the units at that position modulo the count
    among each source's active units in queue order, which holds for a queue whatever the unit's state."""
    chosen: list[dict] = []
    seen: Counter = Counter()
    for unit in units:
        source = unit["source_id"]
        if unit["disposition"] not in redownload.ACTIVE or (sources is not None and source not in sources):
            continue
        position, seen[source] = seen[source], seen[source] + 1
        if part is None or position % part[1] == part[0]:
            chosen.append(unit)
    return chosen


def units_of(run: CaptureRun, units: Iterable[dict]) -> list[dict]:
    """The queue's active units that the run captures: all of them, those of its sources, or those of its sub-lane."""
    return selected(units, run.sources, run.part)


def manual_unit(unit: dict) -> bool:
    """Whether the run loop leaves the unit alone: a manual unit, which the handler serves or no run attempts."""
    return unit["disposition"] == "approved_manual" or redownload.handler_mode(unit) in MANUAL_MODES


def note_progress(run: CaptureRun, done: Mapping[str, list], outside: Mapping[str, list]) -> None:
    if run.progress is not None:
        run.progress(done, outside)


def unfinished_run(
    run: CaptureRun, units: list[dict], specs: Mapping[str, dict], queue_sha256: str, progress: Mapping[str, Mapping[str, list]], started: datetime
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The run record and state of a run of some sources that ended before it returned them: the unit outcomes it noted through ``progress`` and every other
    unit of its sources as not attempted, so a retry captures it again. What it requested, read and wrote is unknown, so its counters of requests, bytes and
    writes read as none."""
    done = {name: list(progress.get("done", {}).get(name, [])) for name in DONE_LISTS}
    outside = {name: list(progress.get("outside", {}).get(name, [])) for name in OUTSIDE_LISTS}
    # A unit is noted by its snapshot ID, or, when it was skipped, by its unit key.
    noted = {item["snapshot_id"] if isinstance(item, dict) else item for items in (*done.values(), *outside.values()) for item in items}
    for unit in units_of(run, units):
        if unit["snapshot_id"] in noted:
            continue
        spec = specs.get(unit["snapshot_id"])
        if spec is not None and spec.get("mode") == unit["mode"] and unit_key_of(unit, spec) in noted:
            continue
        never = manual_unit(unit) and not served_by_handler(unit)
        outside["manual_not_attempted" if never else "paused_not_attempted"].append(unit["snapshot_id"])
    state: dict[str, Any] = {"attempts": {}, "bytes_downloaded": 0, "paused_sources": []}
    return finish(run, started, Observer(run.byte_cap), Journal(), state, done, outside, set(), Counter(), queue_sha256, {})


def process(run: CaptureRun, units: list[dict], specs: dict[str, dict], queue_sha256: str) -> tuple[dict[str, Any], dict[str, Any]]:
    base = run.opener if run.opener is not None else transport.ReviewedTransport(transport.PublicHTTPSHandler())
    require(isinstance(base, transport.ReviewedTransport), "The opener must be a reviewed transport, so its redirects are reviewed")
    observer, journal = Observer(run.byte_cap, run.slots, run.holds), Journal()
    if run.holds is not None:

        def saw_429(response: Any) -> RateLimit:
            return rate_limit_of(run, rate_limit.from_response(response), observer.source or "")

        observer.on_429 = saw_429
    opener = CountingTransport(base, observer)
    # The manual unit handler counts its own requests; the slots of a capped host still hold for them.
    manual_base = base if run.slots is None else transport.ReviewedTransport(*base.handlers, slot_gate(observer))
    run = replace(run, storage=JournalStorage(run.storage, journal), journal=journal, api_request=observed_request(observer, run.api_request))
    clear_scratch(run.scratch)
    started = run.clock()
    counters: Counter = Counter()
    state: dict[str, Any] = {"attempts": {}, "bytes_downloaded": 0, "paused_sources": []}
    done: dict[str, list] = {name: [] for name in DONE_LISTS}
    outside: dict[str, list[Any]] = {name: [] for name in OUTSIDE_LISTS}
    paused: set[str] = set()
    tried: set[str] = set()
    checked: set[str] = set()
    cooling: dict[str, str] = {}

    def pause(source: str, reason: str) -> None:
        """Pause SOURCE for this run, and for the other sub-lanes of a split source through a hold file."""
        paused.add(source)
        if run.holds is not None:
            run.holds.make(source, reason)

    def adopt_hold(source: str) -> None:
        """Take over the pause that another sub-lane of SOURCE set: a cooldown with its resume time, any other hold as a pause."""
        if (held := run.holds.find(source) if run.holds is not None else None) is None:
            return
        if held.resume_at_utc:
            checked.add(source)
            cooling[source] = held.resume_at_utc
        else:
            paused.add(source)

    with observing(observer):
        active = units_of(run, units)
        manual_report = serve_manual(run, [unit for unit in active if served_by_handler(unit)], specs, manual_base, opener, state, done, counters)
        for unit in active:
            note_progress(run, done, outside)
            if manual_unit(unit):
                if not served_by_handler(unit):
                    outside["manual_not_attempted"].append(unit["snapshot_id"])
                continue
            source = unit["source_id"]
            if source not in paused and source not in cooling:
                adopt_hold(source)
            if source in paused:
                outside["paused_not_attempted"].append(unit["snapshot_id"])
                continue
            handler = redownload.handler_mode(unit)
            if handler in redownload.SECRET_MODES and run.task_keys is None and handler not in run.adapters:
                outside["keyed_not_attempted"].append(unit["snapshot_id"])
                continue
            first = source not in tried
            spec = specs.get(unit["snapshot_id"])
            try:
                if spec is None:
                    raise SpecError("The unit has no specification")
                key, expected = unit_key_of(unit, spec), expectation(run, unit, spec)
            except SpecError:
                tried.add(source)
                done["failed"].append(
                    {"unit_key": None, "source_id": source, "snapshot_id": unit["snapshot_id"], "reason": "spec_incomplete", "detail": "SpecError"}
                )
                log_unit(run, done["failed"][-1], "failed")
                if first:
                    pause(source, "spec_incomplete")
                continue
            decided = journal.faults
            try:
                verdict, why = decide_skip(run, unit, key, run.clock(), expected)
            except StorageError as error:
                tried.add(source)
                done["failed"].append(
                    {"unit_key": key, "source_id": source, "snapshot_id": unit["snapshot_id"], "reason": failure_reason(error), "detail": failure_detail(error)}
                )
                log_unit(run, done["failed"][-1], "failed")
                pause(source, done["failed"][-1]["reason"])
                continue
            if journal.faults != decided:
                pause(source, "storage_contract")
            if verdict != "go":
                if verdict == "complete":
                    done["skipped_complete"].append(key)
                elif verdict == "stale":
                    done["skipped_recent_stale"].append(key)
                else:
                    done["refused"].append(unverified_entry(key, unit, why))
                    log_unit(run, done["refused"][-1], "refused")
                continue
            if source not in checked:
                checked.add(source)
                found, until = cooldown_status(run, source, run.clock())
                if found != "open":
                    cooling[source] = "unreadable" if until is None else until.isoformat()
            if source in cooling:
                outside["paused_not_attempted"].append(unit["snapshot_id"])
                if run.log is not None:
                    run.log({"snapshot_id": unit["snapshot_id"], "source_id": source, "status": "paused_cooldown", "resume_at_utc": cooling[source]})
                continue
            tried.add(source)
            counters["units_attempted"] += 1
            state["attempts"][key] = state["attempts"].get(key, 0) + 1
            limited: RateLimit | None = None
            started_with = journal.faults
            observer.source, observer.refused, observer.limited, observer.unstated, observer.length_unknown = source, False, None, False, False
            sent_before = observer.requests
            try:
                result = attempt(run, unit, spec, key, opener, state, expected)
            except (CaptureError, StorageError, RegistryError, ValueError, OSError, KeyError) as error:
                result = Result(key, unit, "failed", failure_reason(error), failure_detail(error))
                limited = error if isinstance(error, RateLimit) else None
            observer.source = None
            if observer.length_unknown and result.status in CAPTURED:
                result = replace(result, notes=(*result.notes, LENGTH_UNKNOWN))
            state["bytes_downloaded"] = observer.bytes
            if observer.limited is not None and result.status in {"failed", "refused"}:
                # The reply was a 429 when it arrived: the hold was written then, and any retry after it was refused. The unit ends as limited, with the
                # resume time that the hold carries, whatever the transport made of the reply or of its retry.
                limited = observer.limited
                result = Result(key, unit, "failed", source_cooldown.REASON, source_cooldown.REASON)
                observer.refused = False
            held_after_send = observer.refused and observer.requests > sent_before
            if held_after_send:
                # A peer's hold landed after this unit sent a request (the wait before a retry): the unit was attempted and ends as the failure it is. The lane
                # takes over the peer's hold and makes none of its own.
                observer.refused = False
                adopt_hold(source)
            if observer.refused:
                # A peer held the source before this unit's request went out, whatever became of the exception: the unit was not attempted.
                counters["units_attempted"] -= 1
                state["attempts"][key] -= 1
                if not state["attempts"][key]:
                    del state["attempts"][key]
                adopt_hold(source)
                outside["paused_not_attempted"].append(unit["snapshot_id"])
                if run.log is not None:
                    run.log({"snapshot_id": unit["snapshot_id"], "source_id": source, "status": "paused_hold"})
                continue
            if result.reason == source_cooldown.REASON:
                seconds, form = (limited.retry_after_seconds, limited.form) if limited else (source_cooldown.DEFAULT_SECONDS, "default")
                cooling[source] = save_cooldown(
                    run, source, seconds, form, limited.observed if limited else None, limited.until if limited else None
                ).isoformat()
                if limited is not None and limited.hold_error is not None:
                    # The peers were not held when the 429 arrived: the lane fails here, named, and goes no further.
                    raise limited.hold_error
            if result.status in {"failed", "refused"} and result.reason not in INTENT_REASONS and not held_after_send and (first or result.reason in PAUSING):
                pause(source, str(result.reason))
            if journal.faults != started_with:
                pause(source, "storage_contract")
            if result.status in {"unchanged", "changed"}:
                counters[result.status] += 1
            done[result.status].append(entry(result))
            log_unit(run, done[result.status][-1], result.status, **({} if limited is None else {"retry_after_seconds": limited.retry_after_seconds}))
        note_progress(run, done, outside)
    return finish(run, started, observer, journal, state, done, outside, paused | set(cooling), counters, queue_sha256, cooling, manual_report)


def finish(
    run: CaptureRun,
    started: datetime,
    observer: Observer,
    journal: Journal,
    state: dict[str, Any],
    done: dict[str, list],
    outside: dict[str, list[Any]],
    paused: set[str],
    counters: Counter,
    queue_sha256: str,
    cooling: Mapping[str, str],
    manual_report: Any = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The run record, with its counters and writes derived from the observer and the journal, and the run state. ``store_run`` stores them.

    ``paused`` also holds the sources that wait on a cooldown. ``cooling`` names each such source with the time it may be asked again, ``unreadable`` when its
    cooldown could not be read; the run record lists it as ``source_cooldowns`` only when it is not empty.
    """
    state["paused_sources"] = sorted(paused)
    done["skipped_complete"].sort()
    done["skipped_recent_stale"].sort()
    writes = sorted(journal.keys)
    counters.update({name: count for name, count in tally_writes(run.root, writes).items() if name != "run_objects"})
    counters["http_requests"], counters["bytes_downloaded"], counters["skipped_complete"], counters["skipped_recent_stale"] = (
        observer.requests,
        observer.bytes,
        len(done["skipped_complete"]),
        len(done["skipped_recent_stale"]),
    )
    if manual_report is not None:
        counters["http_requests"] += manual_report.http_requests
    run_record = {
        "kind": "ingestion_run",
        "run_id": run.run_id,
        "root": run.root,
        "queue_sha256": queue_sha256,
        "code_sha256": run.code_sha256,
        "bundle_sha256": run.bundle_sha256,
        "recheck": run.recheck,
        "stale_retry_seconds": int(run.stale_retry.total_seconds()),
        "started_at_utc": started.isoformat(),
        "finished_at_utc": run.clock().isoformat(),
        "counters": {name: counters[name] for name in COUNTERS},
        "writes": writes,
        "units": {**done, "paused_sources": sorted(paused), **outside},
    }
    if cooling:
        run_record["source_cooldowns"] = dict(sorted(cooling.items()))
    if manual_report is not None:
        run_record |= manual_report.run_record()
        if run.log is not None:
            run.log({"manual_units": manual_report.counts, "manual_notice": manual_units.notice_text(manual_report.stale_units, manual_report.missing_units)})
    return run_record, state


def store_run(run: CaptureRun, run_record: dict[str, Any], state: dict[str, Any]) -> dict[str, Any]:
    """Store the run state and then the run record, last, each create-once. The record's writes gain the state object when this call created it."""
    journal = Journal()
    save_state(replace(run, storage=JournalStorage(run.storage, journal)), state)
    run_record["writes"] = sorted([*run_record["writes"], *journal.keys])
    save_run_record(run, run_record)
    return run_record


def put_once(run: CaptureRun, key: str, body: bytes) -> None:
    with tempfile.TemporaryDirectory(prefix="run_object_") as folder:
        local = Path(folder) / "object.json"
        local.write_bytes(body)
        redownload.create_once(run.storage, key, local)


def save_state(run: CaptureRun, state: dict[str, Any]) -> None:
    """Save the run state, only when it changed from the empty state a fresh run starts with."""
    if state["attempts"] or state["paused_sources"] or state["bytes_downloaded"]:
        put_once(run, f"{records.run_state_prefix(run.root, run.run_id)}000001.json", encoded_json(state))


def save_run_record(run: CaptureRun, run_record: dict[str, Any]) -> None:
    put_once(run, records.run_record_key(run.root, run.run_id), encoded_json(run_record))
