"""The run manifest and the one bounded archive reader: the findings of the six earlier rounds of the silver pin design, each as a case.

The manifest (``orchestration/run_manifest.py``) is made once and every party reads only it; the reader (``orchestration/archive_reader.py``) bounds a staged
archive below the tar parser and closes its source on every exit. The launcher cases are in ``tests/test_pin_tables.py``, the lineage cases in
``scripts/orchestration/ecs_lineage_cases.py``.
"""

from __future__ import annotations

import contextlib
import functools
import gzip
import importlib
import io
import json
import os
import tarfile
import threading
import time
import types
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from orchestration import archive_reader, ecs_lineage, run_manifest
from orchestration.archive_reader import ArchiveLimits, ArchiveRefused
from scripts.lakehouse import code_archive, manifest_source
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
REVISION = "a" * 40
WANTED = {run_manifest.MANIFEST_NAME}


class Body:
    """A streaming response: reads from bytes, may block until it is closed, and records that it was closed."""

    def __init__(self, data: bytes, *, block: bool = False, fail: Exception | None = None) -> None:
        self.data = io.BytesIO(data)
        self.closed = False
        self.released = threading.Event()
        self.block = block
        self.fail = fail

    def read(self, size: int) -> bytes:
        if self.fail is not None:
            raise self.fail
        if self.block:
            self.released.wait(10)
        return self.data.read(size)

    def close(self) -> None:
        self.closed = True
        self.released.set()


class CountedBody(Body):
    """A ``Body`` that counts its reads."""

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.reads = 0

    def read(self, size: int) -> bytes:
        self.reads += 1
        return super().read(size)


class TimedBody(Body):
    """A ``Body`` whose transport takes a socket deadline (botocore's ``StreamingBody.set_socket_timeout``), recording each deadline and whether any byte
    was read before it."""

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.seen: list[tuple[float, bool]] = []

    def set_socket_timeout(self, seconds: float) -> None:
        self.seen.append((seconds, self.data.tell() == 0))


def tar_gz(members: dict[str, bytes], commit: str = REVISION, extra: int = 0) -> bytes:
    """A ``git archive``-shaped gzip tar of ``members``, and ``extra`` one-byte members that are not wanted."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": commit} if commit else {}) as tar:
        for name, body in {**members, **{f"filler/{index}": b"x" for index in range(extra)}}.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return stream.getvalue()


def declaration_texts(policy: str | None = None) -> dict[str, str]:
    texts = {path: (ROOT / path).read_text() for path in manifest_source.FILES}
    if policy is not None:
        texts[manifest_source.PINS_CODE] = policy
    return texts


def manifest_of(texts: dict[str, str] | None = None) -> run_manifest.RunManifest:
    return manifest_source.from_texts(REVISION, texts or declaration_texts())


# --- the bounded reader (finding: the limit counted payloads after tar parsing and a refused StreamingBody stayed open) ---


def test_a_wanted_member_is_read_and_the_source_is_closed() -> None:
    body = Body(tar_gz({"run_manifest.json": b"{}", "other": b"x"}))
    found = archive_reader.read_archive(body, WANTED)
    check(found.commit == REVISION and found.files == {"run_manifest.json": b"{}"}, f"{found}")
    check(body.closed, "the source is closed after a successful read")


def test_an_archive_over_the_compressed_limit_is_refused_and_closed() -> None:
    body = Body(tar_gz({"run_manifest.json": b"{}"}, extra=200))
    with pytest.raises(ArchiveRefused, match="too large"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(archive=500))
    check(body.closed, "a source refused for its size is closed")


def test_the_expanded_bytes_are_counted_below_the_tar_parser() -> None:
    # 3,000 one-byte members state 3,000 bytes of payload but expand to about 3 MB of headers and padding: a limit counted on payloads would let them pass
    data = tar_gz({"run_manifest.json": b"{}"}, extra=3000)
    body = Body(data)
    with pytest.raises(ArchiveRefused, match="too large"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(unpacked=200_000))
    check(body.closed, "a source refused for its expansion is closed")
    check(len(data) < 100_000, f"the archive is small ({len(data)} bytes) and expands past the limit")


class Counting(gzip.GzipFile):
    """A gzip reader that counts the decompressed bytes it hands out (its ``readinto`` is built on ``read``)."""

    total = 0

    def read(self, size: int | None = -1) -> bytes:
        data = super().read(size)
        Counting.total += len(data)
        return data


def test_the_tar_parser_never_decompresses_past_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # one member whose pax header record is 5 MB: the parser reads that header whole before it can name the member, so only a bound below the parser stops it
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": REVISION}) as tar:
        info = tarfile.TarInfo("run_manifest.json")
        info.size = 2
        info.pax_headers = {"hai": "x" * 5_000_000}
        tar.addfile(info, io.BytesIO(b"{}"))
    monkeypatch.setattr(archive_reader.gzip, "GzipFile", Counting)
    Counting.total = 0
    body = Body(stream.getvalue())
    with pytest.raises(ArchiveRefused, match="too large"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(unpacked=1_000_000))
    check(Counting.total <= 1_000_000 + 65_536, f"{Counting.total} bytes were decompressed for a limit of 1,000,000")
    check(body.closed, "closed")


def test_a_member_over_the_member_limit_is_refused() -> None:
    body = Body(tar_gz({"run_manifest.json": b"x" * 5000}))
    with pytest.raises(ArchiveRefused, match="single regular file"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(member=1000))
    check(body.closed, "closed")


def test_a_slow_blocking_read_is_refused_at_its_deadline_and_the_source_is_closed() -> None:
    body = Body(tar_gz({"run_manifest.json": b"{}"}), block=True)
    started = time.monotonic()
    with pytest.raises(ArchiveRefused, match="did not return before its deadline"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(read_seconds=0.2, seconds=5))
    check(time.monotonic() - started < 3, "the refusal does not wait for the stalled read")
    check(body.closed, "a stalled source is closed, which ends its read")


def test_a_trickling_source_is_refused_at_the_whole_archive_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = iter(range(1000))
    monkeypatch.setattr(archive_reader, "CHUNK", 16)  # many small reads: only a deadline on the whole archive stops a source that never ends
    body = CountedBody(tar_gz({"run_manifest.json": b"{}"}, extra=50))
    with pytest.raises(ArchiveRefused, match="too large to read or took too long"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(seconds=0.5), clock=lambda: float(next(clock)))
    check(body.reads <= 1, f"the source was read {body.reads} times after its deadline had passed")
    check(body.closed, "closed")


def test_an_early_refusal_on_the_digest_closes_the_source() -> None:
    body = Body(tar_gz({"run_manifest.json": b"{}"}))
    with pytest.raises(ArchiveRefused, match="digest that the launch bound"):
        archive_reader.read_archive(body, WANTED, digest="d" * 64)
    check(body.closed, "a source refused before the tar is read is closed")


def test_an_error_of_the_source_closes_it_and_propagates() -> None:
    body = Body(b"", fail=ConnectionError("reset"))
    with pytest.raises(ConnectionError):
        archive_reader.read_archive(body, WANTED)
    check(body.closed, "closed")


@pytest.mark.parametrize(
    ("data", "match"),
    [
        (tar_gz({"run_manifest.json": b"{}"}, commit=""), "no commit ID"),
        (b"not an archive at all", "cannot be read"),
        (gzip.compress(b"not a tar"), "cannot be read"),
    ],
)
def test_an_archive_that_is_not_a_git_archive_is_refused(data: bytes, match: str) -> None:
    body = Body(data)
    with pytest.raises(ArchiveRefused, match=match):
        archive_reader.read_archive(body, WANTED)
    check(body.closed, "closed")


def test_a_wanted_member_that_is_twice_in_the_archive_or_a_link_is_refused() -> None:
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": REVISION}) as tar:
        for _ in range(2):
            info = tarfile.TarInfo("run_manifest.json")
            info.size = 2
            tar.addfile(info, io.BytesIO(b"{}"))
    with pytest.raises(ArchiveRefused, match="single regular file"):
        archive_reader.read_archive(Body(stream.getvalue()), WANTED)
    link = io.BytesIO()
    with tarfile.open(fileobj=link, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": REVISION}) as tar:
        info = tarfile.TarInfo("run_manifest.json")
        info.type, info.linkname = tarfile.SYMTYPE, "/etc/passwd"
        tar.addfile(info)
    with pytest.raises(ArchiveRefused, match="single regular file"):
        archive_reader.read_archive(Body(link.getvalue()), WANTED)


def test_an_evidence_object_read_closes_its_response_on_every_exit() -> None:
    for data, refused in ((b'{"a": 1}', False), (b"not json", True)):
        body = Body(data)
        client = types.SimpleNamespace(get_object=functools.partial(lambda held, **_keywords: {"Body": held}, body))
        if refused:
            with pytest.raises(ecs_lineage.LineageRefused):
                ecs_lineage.S3Evidence(client, "bucket").read("key")
        else:
            check(ecs_lineage.S3Evidence(client, "bucket").read("key") == {"a": 1}, "the record is read")
        check(body.closed, "the response of an evidence read is closed")


# --- the manifest ---


def test_the_manifest_is_made_from_the_declaration_texts_of_one_revision() -> None:
    manifest = manifest_of()
    bronze = {entry["table"] for entry in json.loads((ROOT / manifest_source.BRONZE_MAP).read_text())["tables"]}
    declared = run_manifest.declared_sources((ROOT / manifest_source.SOURCES).read_text())
    check(set(manifest.pin_tables) == (bronze & declared) | set(manifest.pin_policy), "the pin tables are the declared mapped tables and the policy's")
    check(manifest.pin_policy == ("column_map", "file_metadata", "file_periods", "file_preambles", "stored_copies"), f"{manifest.pin_policy}")
    check(
        set(manifest.publish_contracts) == {"silver", "gold", "features"} and all(manifest.publish_contracts.values()), "the three publish contracts are held"
    )
    check(run_manifest.parse(manifest.to_bytes()) == manifest, "the manifest reads back as it was made")
    check(manifest_of() == manifest and manifest_of().to_bytes() == manifest.to_bytes(), "the same texts give the same bytes")


def test_the_pin_policy_is_that_of_the_revisions_own_pin_code() -> None:
    legacy = manifest_of(declaration_texts(""))
    check(legacy.pin_policy == ("file_metadata",) and len(legacy.pin_tables) == len(manifest_of().pin_tables) - 4, f"{legacy.pin_policy}")
    earlier = manifest_of(declaration_texts('PINNED_ALWAYS = ("file_metadata", "stored_copies")\n'))
    check(earlier.pin_policy == ("file_metadata", "stored_copies"), f"{earlier.pin_policy}")
    with pytest.raises(run_manifest.ManifestError, match="not a non-empty tuple"):
        manifest_of(declaration_texts('PINNED_ALWAYS = ["file_metadata"]\n'))


def edited(change: Any) -> bytes:
    document = manifest_of().as_dict()
    change(document)
    return json.dumps(document).encode()


@pytest.mark.parametrize(
    ("change", "match"),
    [
        (lambda d: d.update(extra=1), "exactly the keys"),
        (lambda d: d.update(schema=2), "exactly the keys"),
        (lambda d: d.update(schema=True), "exactly the keys"),  # JSON true equals 1 in Python: the version must be the integer itself
        (lambda d: d.update(schema=1.0), "exactly the keys"),
        (lambda d: d.update(silver_sources_sha256="not a digest"), "silver_sources_sha256"),
        (lambda d: d.pop("silver_sources_sha256"), "exactly the keys"),
        (lambda d: d.update(git_revision="not a commit"), "git_revision"),
        (lambda d: d.update(pin_tables=d["pin_tables"][:-1]), "pin_tables are not what"),
        (lambda d: d.update(pin_tables=[*d["pin_tables"], "zz_extra"]), "pin_tables are not what"),
        (lambda d: d.update(bronze_tables=list(reversed(d["bronze_tables"]))), "sorted list"),
        (lambda d: d.update(silver_sources=["Not-An-Identifier"]), "sorted list"),
        (lambda d: d["publish_contracts"].pop("gold"), "publish_contracts"),
        (lambda d: d["publish_contracts"]["silver"].update(namespaces={}), "silver publish contract"),
    ],
)
def test_a_manifest_that_is_not_closed_and_self_consistent_is_refused(change: Any, match: str) -> None:
    with pytest.raises(run_manifest.ManifestError, match=match):
        run_manifest.parse(edited(change))


def test_a_manifest_with_a_repeated_key_or_not_json_or_too_large_is_refused() -> None:
    text = manifest_of().to_bytes().decode()
    with pytest.raises(run_manifest.ManifestError, match="repeats the key"):
        run_manifest.parse(text.replace('"schema": 1,', '"schema": 1, "schema": 1,').encode())
    with pytest.raises(run_manifest.ManifestError, match="not JSON"):
        run_manifest.parse(b"{")
    with pytest.raises(run_manifest.ManifestError, match="too large"):
        run_manifest.parse(b" " * (run_manifest.MANIFEST_LIMIT + 1))


def test_a_run_without_a_manifest_is_refused_with_a_drain_instruction(tmp_path: Path) -> None:
    with pytest.raises(run_manifest.ManifestError, match="no run manifest.*drain it"):
        run_manifest.read_file(tmp_path / run_manifest.MANIFEST_NAME)
    check("drain it" in str(run_manifest.missing("run silver_0a1b2c3d")), "the message tells how to drain")


def test_a_manifest_file_is_read_without_following_a_link_and_only_when_its_bytes_are_the_recorded_ones(tmp_path: Path) -> None:
    data = manifest_of().to_bytes()
    path = tmp_path / run_manifest.MANIFEST_NAME
    path.write_bytes(data)
    check(run_manifest.read_file(path, run_manifest.digest(data)) == manifest_of(), "a file with the recorded bytes is read")
    with pytest.raises(run_manifest.ManifestError, match="its bytes changed"):
        run_manifest.read_file(path, "0" * 64)
    link = tmp_path / "link.json"
    os.symlink(path, link)
    with pytest.raises(run_manifest.ManifestError, match="cannot be opened as a regular file"):
        run_manifest.read_file(link)


def test_a_missing_declaration_file_is_a_manifest_error_never_a_file_error(tmp_path: Path) -> None:
    for relative in manifest_source.FILES:
        root = tmp_path / relative.replace("/", "_")
        for path in manifest_source.FILES:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text((ROOT / path).read_text())
        (root / relative).unlink()
        with pytest.raises(run_manifest.ManifestError, match="cannot be read for the run manifest"):
            manifest_source.from_checkout(root, REVISION)
    garbled = tmp_path / "garbled"
    for path in manifest_source.FILES:
        (garbled / path).parent.mkdir(parents=True, exist_ok=True)
        (garbled / path).write_text("{" if path == manifest_source.BRONZE_MAP else (ROOT / path).read_text())
    with pytest.raises(run_manifest.ManifestError, match="unexpected shape"):
        manifest_source.from_checkout(garbled, REVISION)


# --- the archive builder writes the manifest, and the check refuses an archive without a true one ---


def git_tar(path: Path, texts: dict[str, str], extra: dict[str, bytes] | None = None) -> Path:
    with tarfile.open(path, "w", format=tarfile.PAX_FORMAT, pax_headers={"comment": REVISION}) as tar:
        members = {
            "dbt/dbt_project.yml": b"name: hai\n",
            code_archive.LOCK: b"packages:\n  - name: dbt_utils\n",
            **{name: text.encode() for name, text in texts.items()},
            **(extra or {}),
        }
        for name, body in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return path


def packages(folder: Path) -> Path:
    (folder / "dbt_utils").mkdir(parents=True)
    (folder / "dbt_utils/dbt_project.yml").write_text("name: dbt_utils\n")
    return folder


def test_the_builder_writes_the_manifest_of_the_revisions_own_files_into_the_archive(tmp_path: Path) -> None:
    built = tmp_path / "code.tar.gz"
    revision = code_archive.compose(git_tar(tmp_path / "git.tar", declaration_texts()), packages(tmp_path / "packages"), built)
    check(revision == REVISION, revision)
    found = archive_reader.read_archive(Body(built.read_bytes()), WANTED)
    check(
        run_manifest.parse(found.files[run_manifest.MANIFEST_NAME]) == manifest_of(), "the archive holds the manifest of the revision's own declaration files"
    )
    with tarfile.open(built) as tar:
        check(tar.getnames()[0] == run_manifest.MANIFEST_NAME, "the manifest is the first member")
    digest = code_archive.check(built)
    check(len(digest) == 64, "the archive passes its own check")
    again = tmp_path / "again.tar.gz"
    code_archive.compose(git_tar(tmp_path / "git2.tar", declaration_texts()), packages(tmp_path / "packages2"), again)
    check(again.read_bytes() == built.read_bytes(), "the same revision gives the same bytes")


def test_the_builder_refuses_a_revision_that_tracks_a_manifest_or_lacks_a_declaration_file(tmp_path: Path) -> None:
    with pytest.raises(code_archive.ArchiveError, match="the archive builder writes it"):
        code_archive.compose(
            git_tar(tmp_path / "a.tar", declaration_texts(), {run_manifest.MANIFEST_NAME: b"{}"}), packages(tmp_path / "p1"), tmp_path / "a.tar.gz"
        )
    texts = declaration_texts()
    del texts[manifest_source.BRONZE_MAP]
    with pytest.raises(code_archive.ArchiveError, match="run manifest cannot be made"):
        code_archive.compose(git_tar(tmp_path / "b.tar", texts), packages(tmp_path / "p2"), tmp_path / "b.tar.gz")


def rewritten(source: Path, target: Path, change: Any) -> Path:
    """The archive ``source`` with its manifest member changed by ``change`` (None drops it)."""
    with tarfile.open(source) as old, tarfile.open(target, "w:gz", format=tarfile.PAX_FORMAT, pax_headers=old.pax_headers) as new:
        for member in old.getmembers():
            handle = old.extractfile(member) if member.isfile() else None
            body = handle.read() if handle is not None else None
            if member.name == run_manifest.MANIFEST_NAME:
                body = change(body)
                if body is None:
                    continue
                member.size = len(body)
            new.addfile(member, io.BytesIO(body) if body is not None else None)
    return target


def test_the_archive_check_refuses_a_missing_a_stale_or_an_altered_manifest(tmp_path: Path) -> None:
    built = tmp_path / "code.tar.gz"
    code_archive.compose(git_tar(tmp_path / "git.tar", declaration_texts()), packages(tmp_path / "packages"), built)
    with pytest.raises(code_archive.ArchiveError, match="has no run_manifest.json"):
        code_archive.check(rewritten(built, tmp_path / "none.tar.gz", lambda _body: None))
    other = declaration_texts('PINNED_ALWAYS = ("file_metadata",)\n')
    stale = manifest_of(other).to_bytes()
    with pytest.raises(code_archive.ArchiveError, match="is not the one its own declaration files give"):
        code_archive.check(rewritten(built, tmp_path / "stale.tar.gz", lambda _body: stale))
    with pytest.raises(code_archive.ArchiveError, match="refused"):
        code_archive.check(rewritten(built, tmp_path / "broken.tar.gz", lambda body: body.replace(b'"file_metadata",', b"", 1)))


# --- one bounded reader that owns its source, bounded at the transport, for every archive read ---


class StalledRaw(io.RawIOBase):
    """A raw transport stream whose read blocks for ``seconds`` before it returns nothing, as a stalled connection does."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.timeouts: list[float] = []

    def readable(self) -> bool:
        return True

    def readinto(self, _view: Any) -> int:
        time.sleep(self.seconds)
        return 0


def test_a_read_blocked_in_the_transport_is_refused_and_its_close_never_waits_behind_it() -> None:
    from botocore.response import StreamingBody

    raw = StalledRaw(4.0)
    body = StreamingBody(io.BufferedReader(raw), 0)
    started = time.monotonic()
    with pytest.raises(ArchiveRefused, match="did not return before its deadline"):
        archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(read_seconds=0.05, seconds=1))
    elapsed = time.monotonic() - started
    check(elapsed < 2.5, f"the refusal waited {elapsed:.2f} seconds behind the blocked read (it blocks for 4)")


def test_the_transport_of_the_source_gets_the_read_deadline_before_any_read() -> None:
    body = TimedBody(tar_gz({"run_manifest.json": b"{}"}))
    archive_reader.read_archive(body, WANTED, limits=ArchiveLimits(read_seconds=7.0))
    check(body.seen == [(7.0, True)], f"the transport deadline was set as {body.seen}")


def test_a_spool_that_cannot_be_allocated_is_refused_and_still_closes_the_source(monkeypatch: pytest.MonkeyPatch) -> None:
    def refused(*_args: Any, **_keywords: Any) -> Any:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(archive_reader.tempfile, "TemporaryFile", refused)
    body = Body(tar_gz({"run_manifest.json": b"{}"}))
    with pytest.raises(ArchiveRefused, match="cannot be spooled"):
        archive_reader.read_archive(body, WANTED)
    check(body.closed, "the source is closed when the spool cannot be allocated")


def report_access(body: Any, length: int) -> Any:
    reply = {"ContentLength": length, "Body": body}
    return types.SimpleNamespace(bucket="fixture", s3=types.SimpleNamespace(get_object=lambda **_keywords: reply))


def staged_archive(tmp_path: Path) -> bytes:
    built = tmp_path / "staged.tar.gz"
    code_archive.compose(git_tar(tmp_path / "staged.tar", declaration_texts()), packages(tmp_path / "staged_packages"), built)
    return built.read_bytes()


def test_the_report_reads_the_staged_archive_through_the_shared_reader_and_closes_it_on_success(tmp_path: Path) -> None:
    from orchestration import layer_report

    data = staged_archive(tmp_path)
    digest = code_archive.hashlib.sha256(data).hexdigest()
    body = Body(data)
    contract = layer_report.staged_contract(report_access(body, len(data)), "silver_0a1b2c3d", digest, len(data), time.monotonic() + 60)
    check(contract.commit == REVISION and run_manifest.MANIFEST_NAME in contract.files, f"the contract files read: {sorted(contract.files)}")
    check(body.closed, "the response of the report's archive download is closed after a successful read")


@pytest.mark.parametrize("stated", ["over", "under"])
def test_the_report_refuses_an_archive_over_its_limit_and_closes_it(tmp_path: Path, stated: str) -> None:
    from orchestration import layer_report

    data = staged_archive(tmp_path)
    digest = code_archive.hashlib.sha256(data).hexdigest()
    body = Body(data)
    length = len(data) if stated == "over" else 1  # a stated length over the limit, or a body that streams past the limit its header understated
    with pytest.raises(layer_report.ReportError, match="larger than its limit|too large"):
        layer_report.staged_contract(report_access(body, length), "silver_0a1b2c3d", digest, len(data) - 1, time.monotonic() + 60)
    check(body.closed, "a refused report download is closed")


def test_the_archive_check_reads_through_the_bounded_reader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    built = tmp_path / "code.tar.gz"
    code_archive.compose(git_tar(tmp_path / "git.tar", declaration_texts()), packages(tmp_path / "packages"), built)
    monkeypatch.setattr(code_archive, "LIMITS", ArchiveLimits(unpacked=4096))
    with pytest.raises(code_archive.ArchiveError, match="too large"):
        code_archive.check(built)


def test_the_archive_check_refuses_a_missing_manifest_with_the_drain_instruction(tmp_path: Path) -> None:
    built = tmp_path / "code.tar.gz"
    code_archive.compose(git_tar(tmp_path / "git.tar", declaration_texts()), packages(tmp_path / "packages"), built)
    with pytest.raises(code_archive.ArchiveError, match="has no run_manifest.json.*drain it"):
        code_archive.check(rewritten(built, tmp_path / "none.tar.gz", lambda _body: None))


def run_fetch(tmp_path: Path, data: bytes, digest: str) -> tuple[int, Path]:
    """Run the fetch program that ``infra/jobs/layers.tf`` names (the image's ``services/hai/stage_fetch.py``) as the container runs it, with only boto3
    replaced; the exit code and the workspace."""
    import sys

    from scripts.orchestration import layer_walk_cases
    from scripts.process import run_command

    work, scratch = tmp_path / "workspace", tmp_path / "fetch"
    work.mkdir(parents=True)
    scratch.mkdir()
    (scratch / "boto3.py").write_text(layer_walk_cases.FETCH_STUB)
    (tmp_path / "code.tar.gz").write_bytes(data)
    expected = "lakehouse/run_stage/silver_0a1b2c3d/inputs/code.tar.gz"
    (scratch / "stub.json").write_text(json.dumps({"log": str(scratch / "keys.log"), "archive": str(tmp_path / "code.tar.gz"), "expected": expected}))
    (scratch / "fetch.py").write_text(layer_walk_cases.FETCH_DRIVER.format(program=str(layer_walk_cases.STAGE_FETCH_FILE.parent), work=str(work)))
    environment = {"DATA_BUCKET_NAME": "fixture", "CODE_RUN_ID": "silver_0a1b2c3d", "CODE_SHA256": digest, "PATH": os.environ.get("PATH", "")}
    done = run_command(sys.executable, [str(scratch / "fetch.py")], cwd=scratch, env=environment, timeout=120)
    return done.returncode, work


def test_the_ecs_fetch_runs_the_image_program_and_unpacks_only_the_bound_archive(tmp_path: Path) -> None:
    data = staged_archive(tmp_path)
    digest = code_archive.hashlib.sha256(data).hexdigest()
    text = (ROOT / "infra/jobs/layers.tf").read_text()
    check("python -I ${local.stage_fetch_path}" in text, "the fetch command runs the image's fetch program")
    code, work = run_fetch(tmp_path / "good", data, digest)
    check(code == 0, "the fetch of the bound archive passes")
    check((work / "code" / run_manifest.MANIFEST_NAME).is_file() and (work / "code.tar.gz").read_bytes() == data, "the archive is kept and unpacked")
    code, work = run_fetch(tmp_path / "other", data, "d" * 64)
    check(code != 0 and not (work / "code").exists(), "an archive that is not the bound one is refused before anything is unpacked")


# --- the reader refuses a legacy archive on every route and counts every expanded byte ---

MANIFEST_BODY = json.dumps({"git_revision": REVISION}).encode()


def legacy_archive() -> bytes:
    """A staged archive built before run manifests: a dbt project and no ``run_manifest.json``."""
    return tar_gz({"dbt/dbt_project.yml": b"name: synthetic\n"})


def padded_after_eof(times: int = 3) -> tuple[bytes, int]:
    """An archive whose tar ends early and whose gzip stream goes on with ``times`` the tar's size of zero bytes after the tar end; and the tar's size."""
    payload = tar_gz({run_manifest.MANIFEST_NAME: MANIFEST_BODY})
    size = len(gzip.decompress(payload))
    return payload + gzip.compress(bytes(size * times)), size


def test_the_reader_refuses_an_archive_without_a_manifest_on_every_route(tmp_path: Path) -> None:
    legacy = legacy_archive()
    digest = code_archive.hashlib.sha256(legacy).hexdigest()
    body = Body(legacy)
    with pytest.raises(ArchiveRefused, match="no run manifest.*drain it"):
        archive_reader.read_archive(body, {"dbt/dbt_project.yml"})
    check(body.closed, "a read of a legacy archive that asks for no manifest is refused and closes the source")
    body = Body(legacy)
    with pytest.raises(ArchiveRefused, match="no run manifest.*drain it"):
        archive_reader.fetch_archive(body, tmp_path / "direct.tar.gz", tmp_path / "direct", digest=digest)
    check(body.closed and not (tmp_path / "direct").exists(), "a direct fetch of a legacy archive unpacks nothing and closes the source")
    check(archive_reader.DRAIN == run_manifest.DRAIN, "the reader gives the drain instruction of the manifest module")


def test_the_layer_and_bronze_drivers_read_the_staged_archive_through_the_reader(tmp_path: Path) -> None:
    from scripts.lakehouse import bronze_run, layer_run

    legacy = legacy_archive()
    archive = tmp_path / "code.tar.gz"
    archive.write_bytes(legacy)
    digest = code_archive.hashlib.sha256(legacy).hexdigest()
    job = layer_run.Job(layer="silver", run="silver_0a1b2c3d", mode="real", code=tmp_path / "code", code_run="silver_0a1b2c3d")
    with pytest.raises(layer_run.StepError, match="no run_manifest.json"):
        layer_run.bundle(job, archive, digest)
    check(not (tmp_path / "code/dbt").exists(), "the layer driver unpacks nothing of a legacy archive")
    with pytest.raises(bronze_run.StepError, match="no run_manifest.json"):
        bronze_run.archive_revision(archive, digest)
    padded, _size = padded_after_eof(3)
    archive.write_bytes(padded)
    digest = code_archive.hashlib.sha256(padded).hexdigest()
    with mock.patch.object(archive_reader, "LIMITS", ArchiveLimits(unpacked=len(gzip.decompress(padded)) - 1)):
        with pytest.raises(layer_run.StepError, match="too large"):
            layer_run.bundle(job, archive, digest)
        with pytest.raises(bronze_run.StepError, match="too large"):
            bronze_run.archive_revision(archive, digest)


def test_the_expanded_limit_counts_the_bytes_after_the_tar_end(tmp_path: Path) -> None:
    padded, size = padded_after_eof(3)
    limits = ArchiveLimits(unpacked=size * 2)
    body = Body(padded)
    with pytest.raises(ArchiveRefused, match="too large"):
        archive_reader.read_archive(body, WANTED, limits=limits)
    check(body.closed, "a read refused for the bytes after the tar end closes the source")
    body = Body(padded)
    digest = code_archive.hashlib.sha256(padded).hexdigest()
    with pytest.raises(ArchiveRefused, match="too large"):
        archive_reader.fetch_archive(body, tmp_path / "padded.tar.gz", tmp_path / "padded", digest=digest, limits=limits)
    check(body.closed and not (tmp_path / "padded").exists(), "a fetch refused for the bytes after the tar end unpacks nothing and closes the source")
    within = ArchiveLimits(unpacked=size * 5)
    check(archive_reader.read_archive(Body(padded), WANTED, limits=within).files == {run_manifest.MANIFEST_NAME: MANIFEST_BODY}, "within the limit it reads")


def test_a_fetch_refused_for_its_digest_value_closes_the_source(tmp_path: Path) -> None:
    for digest in ("invalid", "", "D" * 64):
        body = Body(tar_gz({run_manifest.MANIFEST_NAME: MANIFEST_BODY}))
        with pytest.raises(ArchiveRefused, match="not a SHA-256"):
            archive_reader.fetch_archive(body, tmp_path / f"bad_{len(digest)}.tar.gz", tmp_path / "never", digest=digest)
        check(body.closed, f"the source is closed when the digest {digest!r} is refused")


# --- every route of a driver caps the archive before it hashes a byte, under the reader's deadline ---

UNHASHED = code_archive.hashlib.sha256


class CountedHash:
    """``hashlib.sha256`` that adds the length of every byte string it hashes to ``fed``."""

    fed: list[int] = []

    def __init__(self, data: bytes = b"", **options: Any) -> None:
        self.inner = UNHASHED(data, **options)
        CountedHash.fed.append(len(data))

    def update(self, data: bytes) -> None:
        CountedHash.fed.append(len(data))
        self.inner.update(data)

    def hexdigest(self) -> str:
        return self.inner.hexdigest()

    def digest(self) -> bytes:
        return self.inner.digest()


def test_both_drivers_refuse_an_archive_over_the_cap_before_they_hash_any_byte_of_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import bronze_run, layer_run

    data = tar_gz({run_manifest.MANIFEST_NAME: MANIFEST_BODY, "short.txt": bytes(range(256)) * 4})
    archive = tmp_path / "code.tar.gz"
    archive.write_bytes(data)
    digest = UNHASHED(data).hexdigest()
    job = layer_run.Job(layer="silver", run="silver_0a1b2c3d", mode="real", code=tmp_path / "code", code_run="silver_0a1b2c3d")
    monkeypatch.setattr(archive_reader, "LIMITS", ArchiveLimits(archive=len(data) - 10))
    monkeypatch.setattr("hashlib.sha256", CountedHash)
    for name, error, route in (
        ("bronze", bronze_run.StepError, lambda: bronze_run.archive_revision(archive, digest)),
        ("silver", layer_run.StepError, lambda: layer_run.bundle(job, archive, digest)),
    ):
        CountedHash.fed = []
        with pytest.raises(error, match="too large"):
            route()
        check(sum(CountedHash.fed) == 0, f"{name}: the driver hashed {sum(CountedHash.fed)} bytes of an archive over the cap of {len(data) - 10}")
    check(not (tmp_path / "code/dbt").exists(), "nothing is unpacked from an archive over the cap")


def test_both_drivers_still_refuse_an_archive_that_is_not_the_bound_one_and_read_the_bound_one(tmp_path: Path) -> None:
    from scripts.lakehouse import bronze_run, layer_run

    data = tar_gz({run_manifest.MANIFEST_NAME: MANIFEST_BODY})
    archive = tmp_path / "code.tar.gz"
    archive.write_bytes(data)
    job = layer_run.Job(layer="silver", run="silver_0a1b2c3d", mode="real", code=tmp_path / "code", code_run="silver_0a1b2c3d")
    for wrong in ("0" * 64, "not a digest"):
        with pytest.raises(bronze_run.StepError, match="SHA-256|does not hash to the digest"):
            bronze_run.archive_revision(archive, wrong)
        with pytest.raises(layer_run.StepError, match="SHA-256|does not hash to the digest"):
            layer_run.bundle(job, archive, wrong)
    check(bronze_run.archive_revision(archive, UNHASHED(data).hexdigest()) == REVISION, "the bound archive gives its commit")


# --- a driver stats the archive before any open or read, opens it without blocking and reads it under the deadline ---


def test_both_drivers_refuse_an_archive_over_the_cap_of_more_than_one_chunk_before_any_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import bronze_run, layer_run

    archive = tmp_path / "code.tar.gz"
    archive.write_bytes(b"x" * (archive_reader.CHUNK * 2 + 3))
    job = layer_run.Job(layer="silver", run="silver_0a1b2c3d", mode="real", code=tmp_path / "code", code_run="silver_0a1b2c3d")
    monkeypatch.setattr(archive_reader, "LIMITS", ArchiveLimits(archive=archive_reader.CHUNK + 1))
    monkeypatch.setattr("hashlib.sha256", CountedHash)
    reads: list[int] = []
    opened: list[str] = []
    unread, unopened = archive_reader.bounded_read, os.open

    def counted_read(source: Any, size: int, seconds: float) -> bytes:
        reads.append(size)
        return unread(source, size, seconds)

    def counted_open(path: Any, *rest: Any, **options: Any) -> int:
        opened.append(str(path))
        return unopened(path, *rest, **options)

    monkeypatch.setattr(archive_reader, "bounded_read", counted_read)
    monkeypatch.setattr(archive_reader.os, "open", counted_open)
    for name, error, route in (
        ("bronze", bronze_run.StepError, lambda: bronze_run.archive_revision(archive, "0" * 64)),
        ("silver", layer_run.StepError, lambda: layer_run.bundle(job, archive, "0" * 64)),
    ):
        CountedHash.fed, reads[:], opened[:] = [], [], []
        with pytest.raises(error, match="too large"):
            route()
        check(sum(CountedHash.fed) == 0 and reads == [], f"{name}: the driver read {len(reads)} chunks and hashed {sum(CountedHash.fed)} bytes first")
        check(str(archive) not in opened, f"{name}: the driver opened the archive before its size refused it")


@pytest.mark.parametrize("driver", ["bronze", "silver", "acceptance"])
def test_a_named_pipe_in_place_of_the_archive_is_refused_before_any_read_within_the_deadline(tmp_path: Path, driver: str) -> None:
    from scripts.lakehouse import bronze_run, layer_acceptance, layer_run

    pipe = tmp_path / "code.tar.gz"
    os.mkfifo(pipe)
    job = layer_run.Job(layer="silver", run="silver_0a1b2c3d", mode="real", code=tmp_path / "code", code_run="silver_0a1b2c3d")
    routes = {
        "bronze": (bronze_run.StepError, lambda: bronze_run.archive_revision(pipe, "0" * 64)),
        "silver": (layer_run.StepError, lambda: layer_run.bundle(job, pipe, "0" * 64)),
        "acceptance": (layer_acceptance.AcceptanceError, lambda: layer_acceptance.staged_contract(pipe, "0" * 64, layer_acceptance.Records())),
    }
    error, route = routes[driver]
    outcome: list[BaseException | None] = []

    def attempt() -> None:
        try:
            route()
        except BaseException as failure:  # handed to the test below
            outcome.append(failure)
        else:
            outcome.append(None)

    with mock.patch.object(archive_reader, "LIMITS", ArchiveLimits(seconds=0.1, read_seconds=0.05)):
        worker = threading.Thread(target=attempt, daemon=True)
        started = time.monotonic()
        worker.start()
        worker.join(2.0)
        blocked = worker.is_alive()
        if blocked:  # a writer that opens and closes the pipe ends the blocked open, so no thread outlives the test
            with contextlib.suppress(OSError):
                os.close(os.open(pipe, os.O_WRONLY | os.O_NONBLOCK))
            worker.join(2.0)
    check(not blocked and time.monotonic() - started < 2.0, f"{driver}: the route blocked on the named pipe past the deadline")
    check(len(outcome) == 1 and isinstance(outcome[0], error) and "not a regular file" in str(outcome[0]), f"{driver}: {outcome}")


MANIFEST_READERS = {
    "run_manifest.read_file": lambda folder: run_manifest.read_file(folder / run_manifest.MANIFEST_NAME),
    "launcher.held_manifest": lambda folder: importlib.import_module("orchestration.launcher").held_manifest(folder),
}


@pytest.mark.parametrize("reader", sorted(MANIFEST_READERS))
def test_a_run_manifest_reader_refuses_a_named_pipe_and_an_oversized_file_before_any_read(tmp_path: Path, reader: str, monkeypatch: pytest.MonkeyPatch) -> None:
    pipe = tmp_path / "pipe"
    pipe.mkdir()
    os.mkfifo(pipe / run_manifest.MANIFEST_NAME)
    outcome: list[BaseException | None] = []

    def attempt() -> None:
        try:
            MANIFEST_READERS[reader](pipe)
        except BaseException as failure:  # handed to the test below
            outcome.append(failure)
        else:
            outcome.append(None)

    worker = threading.Thread(target=attempt, daemon=True)
    worker.start()
    worker.join(2.0)
    blocked = worker.is_alive()
    if blocked:  # a writer that opens and closes the pipe ends the blocked open, so no thread outlives the test
        with contextlib.suppress(OSError):
            os.close(os.open(pipe / run_manifest.MANIFEST_NAME, os.O_WRONLY | os.O_NONBLOCK))
        worker.join(2.0)
    check(not blocked, f"{reader}: the read blocked on a named pipe")
    check(len(outcome) == 1 and isinstance(outcome[0], run_manifest.ManifestError) and "not a regular file" in str(outcome[0]), f"{reader}: {outcome}")
    large = tmp_path / "large"
    large.mkdir()
    (large / run_manifest.MANIFEST_NAME).write_bytes(b" " * (run_manifest.MANIFEST_LIMIT + 1))
    reads: list[int] = []
    unread = os.read

    def counted_read(descriptor: int, size: int) -> bytes:
        reads.append(size)
        return unread(descriptor, size)

    monkeypatch.setattr(run_manifest.os, "read", counted_read)
    with pytest.raises(run_manifest.ManifestError, match="too large"):
        MANIFEST_READERS[reader](large)
    monkeypatch.undo()
    check(reads == [], f"{reader}: the reader read {reads} bytes of a file over the limit before refusing it")
