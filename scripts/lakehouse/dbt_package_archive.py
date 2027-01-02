"""Refresh, verify and install the lock's dbt packages from a pinned local archive; runtime installation has no network.

Refresh and fetch are explicit host operations: refresh pins new tarballs and rewrites the record; fetch rebuilds the
recorded archive on a fresh clone (or in CI) from the recorded URLs and refuses any byte that differs.
Verify and install read only local files and refuse a changed lock, record or archive.
``project_packages`` is the only way to a package folder. It takes the project folder that dbt will run and compares the packages with the pins of that project.
It also refuses a project whose ``dbt_project.yml`` does not take the package folder from the environment setting, because dbt would then read another folder.
A program that starts dbt on the host takes the environment setting from ``dbt_setting``, or from ``synthetic_setting`` for a synthetic project without pins.
The upstream tarballs remain immutable members of the local archive. Installation validates every member before copying files.

Each verified archive becomes one folder in the store ``data/analytics/dbt/package_sets``, named by the SHA-256 of the archive. The folder gets its name when it
is complete, and no program writes to it, repairs it or removes it after that, so a program that reads it sees one set for its whole run and an installation
waits for no other one. Only its files are read-only, so ``git worktree remove`` removes it together with its worktree. Other pins give another folder.
No program removes an old one: a set takes a few megabytes, and nothing knows who still reads it. A person may, when no command runs in any checkout that
uses this store, because the store of a checkout may be a link to that of another one.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import http.client
import importlib
import io
import json
import os
import re
import shlex
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlparse

yaml = importlib.import_module("yaml")

ROOT = Path(__file__).resolve().parents[2]
RECORD = Path("config/lakehouse/dbt_package_archive.json")
LOCK = Path("dbt/package-lock.yml")
ARCHIVES = Path("data/analytics/dbt/package_archive")
SETS = Path("data/analytics/dbt/package_sets")
SETTING = "DBT_PACKAGES_INSTALL_PATH"
ENTRY = "packages-install-path"
ENTRY_LINE = f"{ENTRY}: \"{{{{ env_var('{SETTING}') }}}}\""
# The template that dbt renders to exactly the setting: nothing stands before or after it, and dbt stops without the setting, because there is no default.
SETTING_TEMPLATE = re.compile(rf"""\{{\{{\s*env_var\(\s*(['"]){SETTING}\1\s*\)\s*\}}\}}""")
STAGING = ".staging_"
# The folders that dbt writes in a project; a copy of a project leaves them out.
GENERATED = ("target", "logs", "dbt_packages")
LIMIT = 64 * 1024 * 1024


class ArchiveError(ValueError):
    """A package archive or its source lock does not match its pinned record."""


def sha(data: bytes) -> str:
    """SHA-256 of exact bytes."""
    return hashlib.sha256(data).hexdigest()


def locked_packages(lock: Path) -> list[dict[str, str]]:
    """The complete resolved package set, without resolving new versions or dependencies."""
    document = yaml.safe_load(lock.read_bytes())
    packages = document.get("packages") if isinstance(document, dict) else None
    if not isinstance(packages, list) or not packages:
        raise ArchiveError("lock has no resolved packages")
    result = []
    for package in packages:
        row = {key: str(package.get(key, "")) for key in ("name", "package", "version")}
        if not re.fullmatch(r"[A-Za-z0-9_]+", row["name"]) or not re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_-]+", row["package"]):
            raise ArchiveError("lock package must have a plain name and hub namespace")
        if not re.fullmatch(r"\d+\.\d+\.\d+(?:[-.A-Za-z0-9]+)?", row["version"]):
            raise ArchiveError("lock package version must be exact")
        result.append(row)
    if len({row["name"] for row in result}) != len(result):
        raise ArchiveError("lock has duplicate package names")
    return sorted(result, key=lambda row: row["name"])


def archive_members(data: bytes, compressed: bool = False) -> dict[str, bytes]:
    """Read only safe regular files or folders; links, duplicate names and unsupported members are refused."""
    output = {}
    seen = set()
    total = 0
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz" if compressed else "r:") as archive:
        for member in archive:
            name = PurePosixPath(member.name)
            if name.is_absolute() or ".." in name.parts or not name.parts or member.name.rstrip("/") != str(name) or str(name) in seen or "\\" in member.name:
                raise ArchiveError("archive has an unsafe or duplicate member")
            seen.add(str(name))
            if member.isdir():
                continue
            if not member.isfile() or member.size < 0 or total + member.size > LIMIT:
                raise ArchiveError("archive has a link, unsupported member or exceeds the byte limit")
            total += member.size
            stream = archive.extractfile(member)
            if stream is None:
                raise ArchiveError("archive member is unreadable")
            with stream:
                content = stream.read(member.size + 1)
            if len(content) != member.size:
                raise ArchiveError("archive member size differs")
            output[member.name] = content
    return output


def package_tree(data: bytes, name: str) -> dict[str, bytes]:
    """Validate a hub tarball's sole project root and flatten that root for the installed package folder."""
    members = archive_members(data, True)
    roots = {PurePosixPath(member).parts[0] for member in members}
    if len(roots) != 1 or any(len(PurePosixPath(member).parts) < 2 for member in members):
        raise ArchiveError("package archive must have one project root")
    files = {str(PurePosixPath(member).relative_to(next(iter(roots)))): content for member, content in members.items()}
    project = yaml.safe_load(files.get("dbt_project.yml", b""))
    if not isinstance(project, dict) or project.get("name") != name:
        raise ArchiveError(f"package archive project name differs for {name}")
    return files


def verified_content(
    root: Path, *, lock: Path | None = None, record: Path | None = None, archive: Path | None = None, record_sha256: str | None = None
) -> tuple[Path, dict[str, Any], dict[str, bytes]]:
    """Verify exact lock bytes, the complete resolved set and all aggregate and upstream archive hashes."""
    lock, record = lock or root / LOCK, record or root / RECORD
    raw = record.read_bytes()
    if record_sha256 is not None and sha(raw) != record_sha256:
        raise ArchiveError("archive record hash differs from the admitted record")
    document = json.loads(raw)
    if document.get("schema_version") != 1 or document.get("lock_sha256") != sha(lock.read_bytes()):
        raise ArchiveError("lock changed; refresh the package archive explicitly")
    rows = document["packages"]
    if [{key: row[key] for key in ("name", "package", "version")} for row in rows] != locked_packages(lock):
        raise ArchiveError("archive package set differs from the lock")
    relative = Path(document["archive"]["path"])
    if relative.is_absolute() or ".." in relative.parts or not relative.is_relative_to(ARCHIVES):
        raise ArchiveError("archive path must be in the ignored package archive folder")
    archive = archive or root / relative
    if archive.is_symlink() or archive.resolve() != archive.absolute():
        raise ArchiveError("archive path may not contain a link")
    if archive.exists() and not archive.is_file():
        raise ArchiveError("archive path is not a file")
    data = archive.read_bytes()
    if len(data) > LIMIT or len(data) != document["archive"]["size"] or sha(data) != document["archive"]["sha256"]:
        raise ArchiveError("archive size or hash differs from the pinned record")
    members = archive_members(data)
    if set(members) != {row["filename"] for row in rows}:
        raise ArchiveError("archive members differ from the pinned package set")
    for row in rows:
        content = members[row["filename"]]
        if len(content) != row["size"] or sha(content) != row["sha256"]:
            raise ArchiveError(f"package archive hash differs for {row['name']}")
        package_tree(content, row["name"])
    return archive, document, members


def verify(root: Path, **kwargs: Any) -> Path:
    """Verify the local archive and return its path; installation consumes the bytes from that same verified read."""
    return verified_content(root, **kwargs)[0]


def download(url: str) -> bytes:
    """Download an exact HTTPS package resource to memory with a bounded response; never execute it."""
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise ArchiveError("package source URL must be HTTPS without credentials")
    for _ in range(4):
        connection = http.client.HTTPSConnection(parsed.netloc, timeout=60)
        try:
            connection.request("GET", parsed.path + (f"?{parsed.query}" if parsed.query else ""), headers={"User-Agent": "hai-dbt-package-archive"})
            response = connection.getresponse()
            if response.status in (301, 302, 303, 307, 308):
                parsed = urlparse(response.getheader("Location") or "")
                if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
                    raise ArchiveError("package source redirects to a URL that is not HTTPS without credentials")
                continue
            if response.status != 200:
                raise ArchiveError(f"package download failed with HTTP {response.status}")
            result = bytearray()
            while block := response.read(65536):
                result.extend(block)
                if len(result) > LIMIT:
                    raise ArchiveError("package download exceeds the byte limit")
            if response.length:  # http.client says nothing when the connection ended before the Content-Length of a read with a size
                raise ArchiveError("package download ended before all of it arrived")
            return bytes(result)
        finally:
            connection.close()
    raise ArchiveError("package source redirects more than three times")


def pack(contents: dict[str, bytes]) -> bytes:
    """The deterministic aggregate archive: sorted members, fixed mode and no timestamps or owners."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        for filename, content in sorted(contents.items()):
            member = tarfile.TarInfo(filename)
            member.size = len(content)
            member.mode = 0o444
            archive.addfile(member, io.BytesIO(content))
    return buffer.getvalue()


NOFOLLOW = os.O_NOFOLLOW | os.O_CLOEXEC


def write_all(fd: int, data: bytes) -> None:
    """Write every byte to an open file."""
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def published(folder: int, name: str, data: bytes) -> bool:
    """Whether the folder already holds the archive; a link refuses, and so do different bytes."""
    try:
        fd = os.open(name, os.O_RDONLY | NOFOLLOW, dir_fd=folder)
    except FileNotFoundError:
        return False
    except OSError as error:
        raise ArchiveError("archive path may not contain a link") from error
    with os.fdopen(fd, "rb") as handle:
        if handle.read(LIMIT + 1) != data:
            raise ArchiveError("immutable archive path has different bytes")
    return True


def open_child(folder: int, part: str, create: bool = False) -> int:
    """Open one folder relative to its parent without following a link, making it first when asked; closes the parent."""
    try:
        if create:
            with contextlib.suppress(FileExistsError):
                os.mkdir(part, 0o755, dir_fd=folder)
        return os.open(part, os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW, dir_fd=folder)
    except OSError as error:
        raise ArchiveError("archive path may not contain a link") from error
    finally:
        os.close(folder)


def write_immutable(root: Path, relative: Path, data: bytes) -> None:
    """Publish an archive once, read-only, under root without following a link; an existing archive must hold the same bytes.

    Every folder from / down opens relative to its parent with O_NOFOLLOW. The bytes go to an exclusive staging file in the
    same folder, which a hard link publishes: a link never replaces an existing file, and an interrupted write leaves no
    archive. The published file must be the staged inode, or the call refuses and deletes nothing. A folder that another
    process moves after it was opened, or an entry it changes during the fetch, is outside this check.
    """
    if relative.is_absolute() or ".." in relative.parts or not relative.is_relative_to(ARCHIVES):
        raise ArchiveError("archive path must be in the ignored package archive folder")
    if root.absolute() != root.resolve():
        raise ArchiveError("archive path may not contain a link")
    folder = os.open("/", os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW)
    for part in root.absolute().parts[1:]:
        folder = open_child(folder, part)
    for part in relative.parts[:-1]:
        folder = open_child(folder, part, create=True)
    try:
        if published(folder, relative.name, data):
            return
        staging = f".{relative.name}.{os.getpid()}.{os.urandom(8).hex()}.partial"
        fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_EXCL | NOFOLLOW, 0o600, dir_fd=folder)
        try:
            write_all(fd, data)
            os.fchmod(fd, 0o444)
            os.fsync(fd)
            staged = os.fstat(fd)
            try:
                os.link(staging, relative.name, src_dir_fd=folder, dst_dir_fd=folder, follow_symlinks=False)
            except FileExistsError:
                published(folder, relative.name, data)
                return
            final = os.stat(relative.name, dir_fd=folder, follow_symlinks=False)
            if (final.st_dev, final.st_ino) != (staged.st_dev, staged.st_ino):
                # Another process changed the staging file or the final name: this call cannot prove which entry it
                # created, so it deletes nothing and refuses; verify and install still check every byte at use.
                raise ArchiveError(f"another process changed {relative} during the fetch; check it and remove it by hand before a retry")
        finally:
            os.close(fd)
            with contextlib.suppress(FileNotFoundError):
                os.unlink(staging, dir_fd=folder)
    finally:
        os.close(folder)


def fetch(root: Path) -> str:
    """Rebuild the recorded archive from the recorded tarball URLs in an explicit host step; any byte that differs from the record refuses."""
    document = json.loads((root / RECORD).read_bytes())
    if document.get("schema_version") != 1 or document.get("lock_sha256") != sha((root / LOCK).read_bytes()):
        raise ArchiveError("lock changed; refresh the package archive explicitly")
    relative = Path(document["archive"]["path"])
    if relative.is_absolute() or ".." in relative.parts or not relative.is_relative_to(ARCHIVES):
        raise ArchiveError("archive path must be in the ignored package archive folder")
    contents = {}
    for row in document["packages"]:
        content = download(row["url"])
        if len(content) != row["size"] or sha(content) != row["sha256"]:
            raise ArchiveError(f"downloaded package differs from the pinned record for {row['name']}")
        contents[row["filename"]] = content
    data = pack(contents)
    if len(data) != document["archive"]["size"] or sha(data) != document["archive"]["sha256"]:
        raise ArchiveError("rebuilt archive differs from the pinned record")
    write_immutable(root, relative, data)
    return str(verify(root))


def refresh(root: Path) -> dict[str, Any]:
    """Resolve only the lock's named hub releases and download their recorded tarballs in an explicit host step."""
    lock = root / LOCK
    lock_bytes = lock.read_bytes()
    rows = []
    contents = {}
    for package in locked_packages(lock):
        metadata_url = f"https://hub.getdbt.com/api/v1/{package['package']}.json"
        metadata_bytes = download(metadata_url)
        metadata = json.loads(metadata_bytes)["versions"][package["version"]]
        url = str(metadata["downloads"]["tarball"])
        content = download(url)
        package_tree(content, package["name"])
        filename = f"{package['name']}-{package['version']}.tar.gz"
        contents[filename] = content
        rows.append(
            {
                **package,
                "filename": filename,
                "url": url,
                "size": len(content),
                "sha256": sha(content),
                "hub_metadata_url": metadata_url,
                "hub_metadata_sha256": sha(metadata_bytes),
            }
        )
    if lock.read_bytes() != lock_bytes:
        raise ArchiveError("lock changed during refresh; no record published")
    data = pack(contents)
    relative = ARCHIVES / sha(lock_bytes) / f"packages_{sha(data)}.tar"
    write_immutable(root, relative, data)
    document = {
        "schema_version": 1,
        "lock_sha256": sha(lock_bytes),
        "packages": rows,
        "archive": {"path": str(relative), "size": len(data), "sha256": sha(data)},
    }
    record = root / RECORD
    record.parent.mkdir(parents=True, exist_ok=True)
    pending = record.with_suffix(".pending")
    pending.write_text(json.dumps(document, indent=2) + "\n")
    verify(root, record=pending)
    os.replace(pending, record)
    return document


def dbt_setting(project: Path) -> dict[str, str]:
    """The environment setting that gives dbt the folder of ``project_packages`` for a run of ``project``. It replaces one of the caller's environment."""
    return {SETTING: str(project_packages(project))}


def synthetic_setting(project: Path) -> dict[str, str]:
    """The setting for a synthetic project, which pins no packages: only the folder ``dbt_packages`` inside the project itself, which dbt also reads when the
    project file has no entry for it. A project that names packages is refused, because its packages must be compared with its pins. So
    is one whose folder is a link or holds anything, because dbt would read it."""
    named = [name for name in (LOCK.name, "packages.yml", "dependencies.yml") if (project / name).exists()]
    if named:
        raise ArchiveError(f"{project} is not a synthetic project without packages: it holds {', '.join(named)}")
    require_setting(project, may_omit=True)
    folder = project.resolve() / "dbt_packages"
    problems = differences(folder, {"packages": []}, {}) if os.path.lexists(folder) else []
    if problems:
        raise ArchiveError(
            f"{folder} must be empty or absent for a project without a lock: {'; '.join(problems)}. Remove it, or pin the packages in {LOCK.name}"
        )
    return {SETTING: str(folder)}


def require_setting(project: Path, may_omit: bool = False) -> None:
    """Refuse a project whose ``dbt_project.yml`` makes dbt read its packages from another folder than the setting names. dbt loads the file with the same YAML
    rules (the last of two equal keys counts, and aliases and merged keys are resolved), renders the text of the entry and joins it to the project folder. No
    argument or variable of dbt replaces the entry. ``may_omit`` accepts a file without the entry, for which dbt reads ``dbt_packages`` in the project."""
    path = project / "dbt_project.yml"
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError, RecursionError, yaml.YAMLError) as error:
        raise ArchiveError(f"{path} cannot be read ({type(error).__name__}: {error}); it must have the line {ENTRY_LINE}") from error
    entries = document if isinstance(document, dict) else {}
    if ENTRY not in entries and may_omit:
        return
    value = entries.get(ENTRY)
    if not isinstance(value, str) or not SETTING_TEMPLATE.fullmatch(value):
        found = f"{ENTRY} is {value!r}" if ENTRY in entries else f"the file has no {ENTRY}"
        raise ArchiveError(f"dbt would not read the checked packages for {path}: {found}. Write this line in it: {ENTRY_LINE}")


def project_packages(project: Path) -> Path:
    """The package folder for a dbt run of the folder ``project``: the set of the archive that this project pins with the lock in it and the record of its
    checkout (``copy_project`` puts the record beside a scratch copy). No other folder supplies a pin. The set is in the store of this program's checkout and
    is published when it is not there yet. A project without an archive beside it, as a scratch copy, takes the archive of this program's checkout.
    """
    project = project.resolve()
    require_setting(project)
    home, lock = project.parent, project / LOCK.name
    record = home / RECORD
    try:
        pins = record.read_bytes()
        relative = Path(json.loads(pins)["archive"]["path"])
        archives = [place / relative for place in (home, ROOT.resolve())]
        archive = next((path for path in archives if path.is_file() and path.resolve() == path), archives[0])
        _archive, document, members = verified_content(home, lock=lock, record=record, archive=archive, record_sha256=sha(pins))
    except (OSError, ValueError, KeyError, TypeError, tarfile.TarError) as error:
        checkout = home if (home / "scripts/lakehouse/dbt_package_archive.py").is_file() else ROOT
        raise ArchiveError(
            f"the dbt packages of {project} have no verified archive to compare with ({type(error).__name__}: {error}); "
            f"run .venv/bin/python -m scripts.lakehouse.dbt_package_archive fetch in {checkout}"
        ) from error
    return package_set(ROOT.resolve() / SETS, document, members)


def package_set(store: Path, document: dict[str, Any], members: dict[str, bytes]) -> Path:
    """The folder of a verified archive in ``store``, which holds exactly its packages. It is published when nothing has its name and compared at each use. One
    that differs, a link included, is refused and stays as it is, because a program may read it. The target of a link may be a folder that a program changes.
    """
    folder = store / str(document["archive"]["sha256"])
    try:
        if not os.path.lexists(folder):
            publish_set(folder, document, members)
        problems = differences(folder, document, members)
    except OSError as error:
        raise ArchiveError(f"the package set {folder} cannot be written or read ({type(error).__name__}: {error})") from error
    if problems:
        # The dbt_deps job runs this file outside a checkout and sees the store under the name of its mount.
        place, first = (SETS / folder.name, "cd to the checkout; ") if Path("/") == ROOT else (folder, "")
        name = shlex.quote(str(place))
        raise ArchiveError(
            f"{place} is not the package set of its archive: {'; '.join(problems)}. Nothing was changed. "
            f"Remove it when no command runs in any checkout that uses this store ({first}rm -rf {name}) and repeat this command"
        )
    return folder


def publish_set(folder: Path, document: dict[str, Any], members: dict[str, bytes]) -> None:
    """Write the packages in a staging folder of this call, make its files read-only and give the complete folder its name with one rename. The rename onto
    the set that another process published first is refused, so that set stays and this call removes only its own staging."""
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=STAGING, dir=folder.parent) as temporary:
        staging = Path(temporary)
        for row in document["packages"]:
            for name, content in package_tree(members[row["filename"]], row["name"]).items():
                path = staging / row["name"] / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
        for path in [*staging.rglob("*"), staging]:
            path.chmod(0o755 if path.is_dir() else 0o444)
        try:
            os.rename(staging, folder)
        except OSError:
            if not os.path.lexists(folder):
                raise


def differences(folder: Path, document: dict[str, Any], members: dict[str, bytes]) -> list[str]:
    """What the package folder holds other than exactly the packages of a verified archive, one line for each package or other entry."""
    if folder.is_symlink() or not folder.is_dir():
        return ["it is a link or no folder"]
    problems = []
    names = {str(row["name"]) for row in document["packages"]}
    for row in sorted(document["packages"], key=lambda row: str(row["name"])):
        name = str(row["name"])
        wanted = package_tree(members[row["filename"]], name)
        found = {path.relative_to(folder / name).as_posix(): path for path in (folder / name).rglob("*") if path.is_symlink() or not path.is_dir()}
        differing = sorted(path for path in wanted.keys() | found.keys() if path not in wanted or path not in found or not holds(found[path], wanted[path]))
        if (folder / name).is_symlink() or not (folder / name).is_dir():
            problems.append(f"{name} is missing")
        elif differing:
            problems.append(f"{name} differs in {len(differing)} files, the first is {name}/{differing[0]}")
    return problems + [f"{path.name} is not a locked package" for path in sorted(folder.iterdir()) if path.name not in names]


def copy_project(project: Path, target: Path) -> Path:
    """Copy a dbt project without its generated folders and put its package record beside the copy, as a checkout has it, so that the copy keeps its pins.
    Returns the copy."""
    source, record = project.parent / RECORD, target.parent / RECORD
    if record.exists() and not (source.is_file() and record.read_bytes() == source.read_bytes()):
        raise ArchiveError(f"{target.parent} holds a project with another package record; copy {project} to a folder of its own")
    shutil.copytree(project, target, ignore=shutil.ignore_patterns(*GENERATED))
    if source.is_file():
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_bytes(source.read_bytes())
    return target


def holds(path: Path, content: bytes) -> bool:
    """Whether the path is a file with exactly these bytes, and no link, which a container that mounts the folder could not follow."""
    return path.is_file() and not path.is_symlink() and path.read_bytes() == content


def main() -> int:
    """Run an explicit refresh or fetch, or an entirely local verify/install command."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("refresh", "fetch", "verify", "install"))
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--lock", type=Path)
    parser.add_argument("--record", type=Path)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--destination", type=Path)
    parser.add_argument("--record-sha256")
    args = parser.parse_args()
    try:
        if args.command == "refresh":
            result: Any = refresh(args.root)
        elif args.command == "fetch":
            result = fetch(args.root)
        elif args.command == "verify":
            result = str(verify(args.root, lock=args.lock, record=args.record, archive=args.archive, record_sha256=args.record_sha256))
        else:
            if not all((args.lock, args.record, args.archive, args.destination, args.record_sha256)):
                parser.error("install requires lock, record, archive, destination and record-sha256")
            _archive, document, members = verified_content(
                args.root, lock=args.lock, record=args.record, archive=args.archive, record_sha256=args.record_sha256
            )
            package_set(args.destination, document, members)
            result = "packages installed from the verified local archive without network"
        sys.stdout.write(json.dumps(result, indent=2) + "\n")
        return 0
    except (ArchiveError, OSError, ValueError, KeyError, tarfile.TarError, http.client.HTTPException) as error:
        sys.stderr.write(f"package archive refused: {error}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
