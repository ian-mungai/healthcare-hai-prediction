"""Fill a Terraform provider cache from the lock files of ``infra/`` and check it against their ``h1:`` hashes.

Terraform does not lock ``TF_PLUGIN_CACHE_DIR``, so parallel ``terraform init`` runs on an empty or partial cache can race or leave a partly written provider.
``scripts/run_ci.sh`` therefore fills the cache once before it starts a worker, and one hosted job fills and checks the folder that GitHub's cache stores.

    .venv/bin/python -m scripts.infrastructure.provider_cache fill --cache "$TF_PLUGIN_CACHE_DIR"
    .venv/bin/python -m scripts.infrastructure.provider_cache verify --cache "$TF_PLUGIN_CACHE_DIR"

``fill`` removes each provider folder of this platform that is missing or does not match its lock file and downloads it with one ``terraform init`` that has a
deadline. A cache that matches is left alone. ``verify`` changes nothing and exits 1 when a locked provider is missing, differs or cannot run, an empty folder
included. ``fill`` ends with the same check, so it passes only a folder that serves every lock file.
"""

from __future__ import annotations

import argparse
import platform
import shutil
import sys
from pathlib import Path

from scripts.infrastructure.policy_workspace import temporary_workspace
from scripts.infrastructure.terraform_eval import environment, first_lines
from scripts.process import UNCONFIRMED_EXIT_STATUS, LaunchesNotStopped, ProcessGroupSurvived, TimeoutExpired, run_command
from scripts.quality.worktree_setup import LOCK_FILE, TERRAFORM_DEADLINE, locked_packages, package_digests, package_problem

ROOT = Path(__file__).resolve().parents[2]
ARCHITECTURES = {"aarch64": "arm64", "x86_64": "amd64"}

Entry = tuple[str, str, frozenset[str]]


class ProviderCacheError(Exception):
    """The cache cannot be filled or does not hold what the lock files name; the message says why."""


def host_platform() -> str:
    """Terraform's ``<os>_<arch>`` folder name of this host."""
    machine = platform.machine().lower()
    return f"{platform.system().lower()}_{ARCHITECTURES.get(machine, machine)}"


def read_lock(lock: Path) -> tuple[Entry, ...]:
    """The entries of a lock file; one that names no provider or that Terraform did not write is refused."""
    try:
        entries = tuple(locked_packages(lock))
    except ValueError as error:
        raise ProviderCacheError(f"found {error} in {lock.relative_to(ROOT)}") from error
    if not entries:
        raise ProviderCacheError(f"found no locked provider in {lock.relative_to(ROOT)}")
    return entries


def distinct_locks() -> dict[Path, tuple[Entry, ...]]:
    """The entries of each lock file under ``infra/``; of several files with the same entries only the first, so no provider is hashed twice."""
    locks: dict[Path, tuple[Entry, ...]] = {}
    for lock in [ROOT / "infra" / LOCK_FILE, *sorted((ROOT / "infra").glob(f"*/{LOCK_FILE}"))]:
        if lock.is_file() and (entries := read_lock(lock)) not in locks.values():
            locks[lock] = entries
    if not locks:
        raise ProviderCacheError(f"found no {LOCK_FILE} under infra/")
    return locks


def provider_folder(cache: Path, provider: str, version: str) -> Path:
    """The folder of a provider for this platform; a name that leaves the cache and a symlink inside the cache are refused."""
    parts = (*provider.split("/"), version, host_platform())
    if len(parts) != 5 or any(part in ("", ".", "..") or "/" in part or "\\" in part for part in parts):
        raise ProviderCacheError(f"refused unsafe provider path {provider} {version}")
    folder = cache
    for part in parts:
        folder = folder / part
        if folder.is_symlink():
            raise ProviderCacheError(f"refused a symlink inside the cache at {folder}: remove it and rerun")
    return folder


def missing(cache: Path, entries: tuple[Entry, ...]) -> tuple[tuple[str, str], ...]:
    """The locked providers that the cache does not hold with a hash of the lock file and a provider file that can run."""
    gap: set[tuple[str, str]] = set()
    for provider, version, hashes in entries:
        folder = provider_folder(cache, provider, version)
        if package_problem(package_digests(folder), folder, hashes) is not None:
            gap.add((provider, version))
    return tuple(sorted(gap))


def names(gap: tuple[tuple[str, str], ...]) -> str:
    return ", ".join(f"{provider} {version}" for provider, version in gap)


def download(cache: Path, lock: Path, deadline: float) -> None:
    """Run one ``terraform init`` in a copy of the stack's lock file and ``versions.tf``, with ``cache`` as the plugin cache."""
    stack = lock.parent.relative_to(ROOT).as_posix()
    versions = lock.parent / "versions.tf"
    if not versions.is_file():
        raise ProviderCacheError(f"failed: {stack}/versions.tf is missing")
    sys.stdout.write(f"filling Terraform provider cache in {cache} from {stack} (deadline {int(deadline)} s).\n")
    sys.stdout.flush()
    with temporary_workspace("provider_cache_") as work:
        shutil.copy2(lock, work / LOCK_FILE)
        shutil.copy2(versions, work / "versions.tf")
        try:
            result = run_command(
                "terraform",
                [f"-chdir={work}", "init", "-backend=false", "-input=false", "-lockfile=readonly", "-no-color"],
                cwd=work,
                env={**environment(), "TF_PLUGIN_CACHE_DIR": str(cache)},
                timeout=deadline,
                errors="replace",
            )
        except TimeoutExpired as error:
            raise ProviderCacheError(f"ran past its deadline of {int(deadline)} s (stack {stack}): stopped") from error
        except OSError as error:
            raise ProviderCacheError(f"failed: terraform cannot start: {error}") from error
    if result.returncode != 0:
        raise ProviderCacheError(f"failed for {stack} (exit {result.returncode}): {first_lines(result.stderr or result.stdout)}")


def fill(cache: Path, deadline: float) -> bool:
    """Download what the cache lacks and check it against every lock file (``verify``); True when it downloaded anything."""
    needed: dict[tuple[tuple[str, str], ...], Path] = {}
    for lock, entries in distinct_locks().items():
        gap = missing(cache, entries)
        if gap:
            needed.setdefault(gap, lock)
    if needed:
        cache.mkdir(parents=True, exist_ok=True)
    for gap, lock in needed.items():
        for provider, version in gap:
            folder = provider_folder(cache, provider, version)
            if folder.is_dir():
                shutil.rmtree(folder)
            elif folder.exists():
                folder.unlink()
        download(cache, lock, deadline)
    verify(cache)
    return bool(needed)


def verify(cache: Path) -> None:
    """Raise when the cache lacks a provider of any lock file."""
    for lock, entries in distinct_locks().items():
        if gap := missing(cache, entries):
            raise ProviderCacheError(
                f"failed: {cache} lacks {names(gap)} of {lock.relative_to(ROOT)}, or holds another package or one that cannot run under that name"
            )


def main(argv: list[str] | None = None) -> int:
    """Run ``fill`` or ``verify``; exit 1 with the reason on a failure and 70 when a stop of Terraform is not confirmed."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("fill", "verify"):
        command = commands.add_parser(name)
        command.add_argument("--cache", type=Path, required=True, help="the plugin cache folder")
        if name == "fill":
            command.add_argument("--deadline", type=float, default=float(TERRAFORM_DEADLINE), help="seconds for each terraform init")
            command.add_argument("--marker", type=Path, help="a file to write when anything was downloaded")
    args = parser.parse_args(argv)
    cache = args.cache.resolve()
    try:
        if args.command == "verify":
            verify(cache)
        elif fill(cache, args.deadline) and args.marker:
            args.marker.write_text("filled\n", encoding="utf-8")
    except (ProcessGroupSurvived, LaunchesNotStopped) as error:
        sys.stderr.write(f"Terraform provider cache fill stop is not confirmed: {error}\n")
        return UNCONFIRMED_EXIT_STATUS
    except ProviderCacheError as error:
        sys.stderr.write(f"Terraform provider cache {args.command} {error}.\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
