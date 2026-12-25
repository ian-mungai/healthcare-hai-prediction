"""The one bounded reader of a staged code archive (``code.tar.gz``): every consumer of an archive's bytes reads it through this module.

An archive is a gzip stream of a tar. The reader bounds it below the tar parser, so no consumer can count a smaller number than the one it consumed:

- the compressed bytes are counted as they arrive from the source and stop at ``ArchiveLimits.archive``, hashed as they come and compared with the digest the
  caller binds (the launch claim's code digest) before anything is parsed;
- the decompressed bytes are counted by the stream that the tar parser reads (``BoundedStream``), headers, padding and skipped members included, and stop at
  ``ArchiveLimits.unpacked``, so no member size that the tar header states is trusted. The bytes after the end of the tar are read and counted too, before
  any member is used, so a gzip stream that goes on past the tar cannot expand beyond the limit;
- an archive without a ``run_manifest.json`` regular file was staged before run manifests: every route refuses it, before any member is read or unpacked;
- every blocking read of the source runs under a deadline (``ArchiveLimits.read_seconds`` for one read, ``seconds`` for the whole archive), set at the
  transport too: a source that can bound its own socket (a ``StreamingBody``) is given the read deadline, so a stalled read ends in the transport and
  releases the source. A read that does not return in time is refused;
- a staged archive on local disk is checked before it is opened (``open_file``): a regular file, no link followed, within ``ArchiveLimits.archive``. It
  is opened without blocking and checked again as opened, so a named pipe, a device or a file over the limit is refused before any open blocks or any
  byte is read;
- the reader owns the source from its first line: it is closed on every exit, a refusal, an error, a failure to allocate the spool and a success alike, and
  the close runs beside the caller for at most ``ArchiveLimits.close_seconds``, so a close never waits behind a read that is still blocked.

``read_archive`` reads wanted members (and, when asked, the first bytes of every regular member) without unpacking anything. ``fetch_archive`` keeps the
verified archive and unpacks it with the tar ``data`` filter: the layer and bronze drivers unpack the archive that the ECS fetch container kept through it
(``unpack_file``). The fetch container itself runs the program its image holds (``services/hai/stage_fetch.py``, ``infra/jobs/host.tf`` stage_fetch_path),
because the task has no code before that step. This module imports only the standard library.

The limits are those that ``scripts.lakehouse.layer_acceptance`` reviewed for the same archive (512 MiB compressed, 8 GiB decompressed, 8 MiB a member).
This module imports nothing from ``scripts``, so it runs in the Airflow image.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import io
import os
import re
import stat
import tarfile
import tempfile
import threading
import time
import zlib
from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

REVISION = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
DIGEST = re.compile(r"[0-9a-f]{64}")
CHUNK = 1 << 20
MANIFEST_NAME = "run_manifest.json"  # orchestration/run_manifest.py MANIFEST_NAME; this file imports only the standard library
DRAIN = "drain it: let the run finish or cancel it, then start a new run, which carries a run manifest (nothing falls back to a checkout)"


class ArchiveRefused(ValueError):
    """The archive is not the one that was bound, is too large or too slow to read, or is not a readable ``git archive`` of the wanted files."""


@dataclass(frozen=True)
class ArchiveLimits:
    """The reviewed bounds of ``scripts.lakehouse.layer_acceptance``: compressed bytes, decompressed bytes, one member, the whole read, one blocking read and
    the wait for the close of the source."""

    archive: int = 512 * 1024**2
    unpacked: int = 8 * 1024**3
    member: int = 8 * 1024**2
    seconds: float = 120.0
    read_seconds: float = 30.0
    close_seconds: float = 1.0


@dataclass(frozen=True)
class ArchiveFiles:
    """The commit ID of the archive's ``git archive`` header, the bytes of each wanted member, the name of every member, when asked the first bytes of every
    regular member, and the SHA-256 of the compressed bytes."""

    commit: str
    files: Mapping[str, bytes]
    names: frozenset[str] = frozenset()
    heads: Mapping[str, bytes] = field(default_factory=dict)
    sha256: str = ""


TOO_LARGE = "the staged code archive is too large to read or took too long"


class BoundedStream(io.RawIOBase):
    """The decompressed bytes of an archive, read and skipped only up to ``limit`` and before ``deadline``: a read or a seek past either raises before it
    decompresses anything more. The tar parser reads this stream, so the count includes everything it consumes."""

    def __init__(self, stream: Any, limit: int, deadline: float, clock: Callable[[], float] = time.monotonic) -> None:
        self.stream = stream
        self.limit = limit
        self.deadline = deadline
        self.clock = clock

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return int(self.stream.tell())

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        target = offset + (self.tell() if whence == os.SEEK_CUR else 0)
        if whence == os.SEEK_END or target > self.limit or self.clock() > self.deadline:
            raise ArchiveRefused(TOO_LARGE)
        return int(self.stream.seek(target))

    def readinto(self, buffer: Any) -> int:
        room = self.limit - self.tell()
        if room < 0 or self.clock() > self.deadline:
            raise ArchiveRefused(TOO_LARGE)
        view = memoryview(buffer)[: room + 1]
        count = int(self.stream.readinto(view))
        if self.tell() > self.limit:
            raise ArchiveRefused(TOO_LARGE)
        return count


def bound_transport(source: Any, seconds: float) -> None:
    """Give a source that can bound its own socket (botocore's ``StreamingBody.set_socket_timeout``) the read deadline, so a blocked read ends in the
    transport and releases the source. A source without a socket keeps only the reader's own deadline."""
    setter = getattr(source, "set_socket_timeout", None)
    if callable(setter):
        with contextlib.suppress(Exception):
            setter(seconds)


def release(source: Any, seconds: float) -> None:
    """Close ``source`` beside the caller and wait at most ``seconds`` for it: a close that waits behind a read still blocked in another thread finishes on
    its own (the thread is a daemon), never holding the caller."""
    closer = getattr(source, "close", None)
    if not callable(closer):
        return

    def run() -> None:
        with contextlib.suppress(Exception):
            closer()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(max(seconds, 0.0))


def bounded_read(source: Any, size: int, seconds: float) -> bytes:
    """One read of ``size`` bytes from ``source`` that returns within ``seconds`` or is refused. The read runs in its own thread, so a source that blocks on a
    stalled connection cannot hold the caller; the caller then releases the source, and the transport's own deadline ends that read."""
    outcome: list[Any] = []

    def run() -> None:
        try:
            outcome.append((True, source.read(size)))
        except BaseException as error:  # handed to the caller below, never raised inside the thread
            outcome.append((False, error))

    reader = threading.Thread(target=run, daemon=True)
    reader.start()
    reader.join(max(seconds, 0.0))
    if reader.is_alive() or not outcome:
        raise ArchiveRefused("a read of the staged code archive did not return before its deadline")
    done, value = outcome[0]
    if not done:
        raise value
    if not isinstance(value, bytes):
        raise TypeError("a read of the staged code archive did not return bytes")
    return value


def spool(source: Any, staged: Any, limits: ArchiveLimits, deadline: float, clock: Callable[[], float], digest: str | None) -> str:
    """Copy the compressed bytes of ``source`` into the open file ``staged``, counting them and hashing them as they come, rewind it and return their
    SHA-256."""
    hasher, total = hashlib.sha256(), 0
    while True:
        left = deadline - clock()
        if left <= 0:
            raise ArchiveRefused(TOO_LARGE)
        chunk = bounded_read(source, CHUNK, min(limits.read_seconds, left))
        if not chunk:
            break
        total += len(chunk)
        if total > limits.archive:
            raise ArchiveRefused(TOO_LARGE)
        hasher.update(chunk)
        staged.write(chunk)
    if digest is not None and hasher.hexdigest() != digest:
        raise ArchiveRefused("the staged code archive does not hash to the digest that the launch bound")
    staged.flush()
    staged.seek(0)
    return hasher.hexdigest()


def drain(stream: BoundedStream) -> None:
    """Read the rest of the decompressed stream after the end of the tar, so its bytes count against the limit as the tar's own do."""
    buffer = bytearray(CHUNK)
    while stream.readinto(buffer):
        pass


def check_manifest_member(listed: list[tarfile.TarInfo]) -> None:
    """Refuse an archive that does not hold its run manifest as one regular file: it was staged before run manifests."""
    found = [member for member in listed if member.name.removeprefix("./") == MANIFEST_NAME]
    if not found:
        raise ArchiveRefused(f"the staged code archive has no run manifest: it has no {MANIFEST_NAME}, so it was staged before run manifests: {DRAIN}")
    if len(found) != 1 or not found[0].isreg():
        raise ArchiveRefused(f"the {MANIFEST_NAME} of the staged code archive is not a single regular file")


@contextlib.contextmanager
def opened_tar(file: Any, limits: ArchiveLimits, deadline: float, clock: Callable[[], float]) -> Iterator[tarfile.TarFile]:
    """The tar of the gzip archive in the seekable ``file``, read through ``BoundedStream``, with its commit ID checked. Before the tar is given out, every
    header is read, every decompressed byte after the tar's end is counted (``drain``) and the run manifest must be a member (``check_manifest_member``).
    A gzip, tar or read error is a refusal."""
    try:
        with gzip.GzipFile(fileobj=file, mode="rb") as stream:
            bounded = BoundedStream(stream, limits.unpacked, deadline, clock)
            with tarfile.open(fileobj=bounded, mode="r:") as tar:
                if not REVISION.fullmatch(str(tar.pax_headers.get("comment", ""))):
                    raise ArchiveRefused("the staged code archive carries no commit ID")
                listed = tar.getmembers()
                drain(bounded)
                check_manifest_member(listed)
                yield tar
    except (tarfile.TarError, EOFError, OSError, zlib.error):
        raise ArchiveRefused("the staged code archive cannot be read") from None


def members(file: Any, wanted: Collection[str], limits: ArchiveLimits, deadline: float, clock: Callable[[], float], heads: int = 0) -> ArchiveFiles:
    """The commit and the wanted members of the gzip tar in the seekable ``file``. A wanted member is one regular file within ``limits.member``. With
    ``heads``, the first ``heads`` bytes of every regular member too."""
    found: dict[str, bytes] = {}
    first: dict[str, bytes] = {}
    names: set[str] = set()
    with opened_tar(file, limits, deadline, clock) as tar:
        commit = str(tar.pax_headers["comment"])
        for member in tar:
            if member.offset_data + member.size > limits.unpacked or clock() > deadline:
                raise ArchiveRefused(TOO_LARGE)
            name = member.name.removeprefix("./").rstrip("/")
            names.add(name)
            if heads and member.isreg():
                handle = tar.extractfile(member)
                first[name] = handle.read(heads) if handle else b""
            if name not in wanted:
                continue
            if not member.isreg() or member.size > limits.member or name in found:
                raise ArchiveRefused(f"{name} of the staged code archive is not a single regular file within the limit")
            handle = tar.extractfile(member)
            if handle is None:
                raise ArchiveRefused(f"{name} of the staged code archive cannot be read")
            found[name] = handle.read(limits.member + 1)
    return ArchiveFiles(commit, found, frozenset(names), first)


LIMITS = ArchiveLimits()


@contextlib.contextmanager
def owned(source: Any, limits: ArchiveLimits) -> Iterator[None]:
    """Own ``source`` for a block: its transport gets the read deadline first, and it is released on every exit of the block."""
    try:
        bound_transport(source, limits.read_seconds)
        yield
    finally:
        release(source, limits.close_seconds)


def spool_file(path: Path | None) -> Any:
    """The file the compressed bytes go to: a new file at ``path`` (never an existing one, never through a link), or an anonymous temporary file. A file that
    cannot be made is a refusal."""
    try:
        if path is None:
            return tempfile.TemporaryFile()
        return os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "w+b")
    except OSError as error:
        raise ArchiveRefused(f"the staged code archive cannot be spooled ({type(error).__name__})") from None


def read_archive(
    source: Any,
    wanted: Collection[str],
    *,
    digest: str | None = None,
    limits: ArchiveLimits | None = None,
    clock: Callable[[], float] = time.monotonic,
    heads: int = 0,
) -> ArchiveFiles:
    """The commit and the wanted members of the archive that ``source`` (an object with ``read(n)`` and ``close()``, such as a ``StreamingBody``) streams. The
    compressed bytes must hash to ``digest`` when it is given. ``source`` is closed on every exit."""
    limits = limits or LIMITS
    with owned(source, limits):
        deadline = clock() + limits.seconds
        with spool_file(None) as staged:
            sha256 = spool(source, staged, limits, deadline, clock, digest)
            release(source, limits.close_seconds)
            return replace(members(staged, wanted, limits, deadline, clock, heads), sha256=sha256)


def fetch_archive(
    source: Any, archive: Path | None, code: Path, *, digest: str, limits: ArchiveLimits | None = None, clock: Callable[[], float] = time.monotonic
) -> str:
    """Write the archive that ``source`` streams to the new file ``archive`` (an anonymous file when None), refuse it unless it hashes to ``digest``, and
    unpack it into the folder ``code`` with the tar ``data`` filter (no absolute path, no link out of the folder, no device), every byte counted under
    ``limits``. Returns the commit ID. ``source`` is closed on every exit, a refused digest value included."""
    limits = limits or LIMITS
    with owned(source, limits):
        if not DIGEST.fullmatch(digest):
            raise ArchiveRefused("the code digest is not a SHA-256")
        deadline = clock() + limits.seconds
        with spool_file(archive) as staged:
            spool(source, staged, limits, deadline, clock, digest)
            release(source, limits.close_seconds)
            with opened_tar(staged, limits, deadline, clock) as tar:
                commit = str(tar.pax_headers["comment"])
                for member in tar:
                    if member.offset_data + member.size > limits.unpacked or clock() > deadline:
                        raise ArchiveRefused(TOO_LARGE)
                    try:
                        tar.extract(member, code, filter="data")
                    except tarfile.FilterError as error:
                        raise ArchiveRefused(f"a member of the staged code archive is refused by the data filter: {type(error).__name__}") from None
    return commit


def open_file(archive: Path, limit: int) -> Any:
    """The staged archive at ``archive``, open for reading, when it is a regular file of at most ``limit`` bytes. The path is checked before it is opened
    (no link followed), so a file over the limit is refused before any byte is read and a named pipe or a device is never opened; it is then opened without
    blocking and checked again as opened, so a file swapped in between is refused too. Every read of it is then the reader's, under its deadline."""
    try:
        found = os.lstat(archive)
    except FileNotFoundError:
        raise ArchiveRefused("the staged code archive is missing") from None
    except OSError as error:
        raise ArchiveRefused(f"the staged code archive cannot be opened ({type(error).__name__})") from None
    regular(found, limit)
    try:
        descriptor = os.open(archive, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        raise ArchiveRefused(f"the staged code archive cannot be opened ({type(error).__name__})") from None
    try:
        opened = os.fstat(descriptor)
        regular(opened, limit)
        if (opened.st_dev, opened.st_ino) != (found.st_dev, found.st_ino):
            raise ArchiveRefused("the staged code archive changed while it was opened")
    except BaseException:
        os.close(descriptor)
        raise
    return os.fdopen(descriptor, "rb")


def regular(found: os.stat_result, limit: int) -> None:
    """Refuse a status that is not that of a regular file, or that of one over ``limit`` bytes."""
    if not stat.S_ISREG(found.st_mode):
        raise ArchiveRefused("the staged code archive is not a regular file")
    if found.st_size > limit:
        raise ArchiveRefused(TOO_LARGE)


def unpack_file(archive: Path, code: Path, *, digest: str, limits: ArchiveLimits | None = None) -> str:
    """Unpack the staged archive that the regular file ``archive`` holds (``open_file``) into ``code`` through ``fetch_archive``: the layer and bronze
    drivers read the archive that the fetch container kept with the same checks. Returns the commit ID; a file that cannot be opened is a refusal."""
    limits = limits or LIMITS
    return fetch_archive(open_file(archive, limits.archive), None, code, digest=digest, limits=limits)


def revision_of_file(archive: Path, *, digest: str, limits: ArchiveLimits | None = None) -> str:
    """The commit ID of the staged archive that the regular file ``archive`` holds (``open_file``), read with every check of ``read_archive``."""
    limits = limits or LIMITS
    handle = open_file(archive, limits.archive)
    if not DIGEST.fullmatch(digest):
        release(handle, limits.close_seconds)
        raise ArchiveRefused("the code digest is not a SHA-256")
    return read_archive(handle, (), digest=digest, limits=limits).commit
