"""Where a run manifest is made from: the declaration files of a Git revision (``from_tar``) or of a checkout (``from_checkout``), read once.

This is the only module that opens the declaration files for a manifest. The code archive builder (``scripts/lakehouse/code_archive.py``) calls ``from_tar`` on
the ``git archive`` of the revision it stages, and the launcher calls ``from_checkout`` when it submits the first pin attempt of a run. After that the
manifest is the only input of every writer and reader on the pin paths (``orchestration/run_manifest.py``); ``scripts/quality/manifest_reads.py`` fails when
one of them opens a declaration file itself.
"""

from __future__ import annotations

import json
import tarfile
from pathlib import Path

from orchestration import run_manifest
from orchestration.run_manifest import ManifestError, RunManifest
from scripts.lakehouse import pins

BRONZE_MAP = "config/lakehouse/bronze_tables.json"
SOURCES = "dbt/models/silver/staging/_bronze__sources.yml"
CONTRACTS = {
    "silver": "data_contracts/lakehouse/silver_publish.json",
    "gold": "data_contracts/lakehouse/gold_contract.json",
    "features": "data_contracts/lakehouse/features_publish.json",
}
PINS_CODE = "scripts/lakehouse/pins.py"
FILES = (BRONZE_MAP, SOURCES, *CONTRACTS.values(), PINS_CODE)


def from_texts(revision: str, texts: dict[str, str]) -> RunManifest:
    """The manifest of declaration texts keyed by repository path; a path that is not there is a ``ManifestError``."""
    absent = [path for path in FILES if path not in texts]
    if absent:
        raise ManifestError(f"the declaration files {absent} are missing, so the run manifest cannot be made")
    return run_manifest.build(
        revision=revision,
        bronze_map=texts[BRONZE_MAP],
        sources=texts[SOURCES],
        contracts={layer: texts[path] for layer, path in CONTRACTS.items()},
        pins_code=texts[PINS_CODE],
    )


def from_tar(tar: tarfile.TarFile, revision: str) -> RunManifest:
    """The manifest of the declaration files that the ``git archive`` tar ``tar`` holds for ``revision``."""
    texts: dict[str, str] = {}
    for path in FILES:
        try:
            member = tar.extractfile(path)
        except KeyError:
            continue
        try:
            texts[path] = (member.read() if member else b"").decode("utf-8")
        except UnicodeDecodeError:
            raise ManifestError(f"{path} is not text") from None
    return from_texts(revision, texts)


def from_checkout(root: Path, revision: str) -> RunManifest:
    """The manifest of the declaration files of the checkout at ``root``, whose commit is ``revision``. Every failure of a read is a ``ManifestError``. Each
    file is decoded from its bytes as they are (no line ending is translated), as ``from_tar`` decodes a member, so the manifest hashes the bytes that the
    run's snapshot copy holds."""
    texts: dict[str, str] = {}
    for path in FILES:
        try:
            texts[path] = (root / path).read_bytes().decode("utf-8")
        except (OSError, UnicodeDecodeError) as error:
            raise ManifestError(f"{root / path} cannot be read for the run manifest ({type(error).__name__})") from None
    return from_texts(revision, texts)


TABLE_MAP = Path(BRONZE_MAP)
SOURCES_PATH = Path(SOURCES)


def mapped_tables(table_map: Path = TABLE_MAP, sources: Path | None = None, always: tuple[str, ...] = pins.PINNED_ALWAYS) -> list[str]:
    """The pin tables of the declaration files at ``table_map`` and ``sources`` (default: those of the checkout above ``table_map``), for the cases and the
    scope report that compare a pin with the files. The pin writer and every reader of a run read the run manifest instead (``orchestration/run_manifest.py``).
    A sources file that is missing or declares no table is a ``pins.PinError``."""
    sources = sources or table_map.parents[2] / SOURCES
    document = json.loads(table_map.read_text())
    try:
        declared = run_manifest.declared_sources(sources.read_text())
    except OSError as exc:
        raise pins.PinError(f"{sources} cannot be read: {type(exc).__name__}") from exc
    mapped = {entry["table"] for entry in document["tables"]}
    if not declared:
        raise pins.PinError(f"{sources} declares no bronze tables")
    tables = pins.pinned_tables(mapped, declared, always)
    bad = [table for table in tables if not run_manifest.IDENTIFIER.fullmatch(table)]
    if bad:
        raise pins.PinError(f"table map names tables that are not plain identifiers: {bad}")
    return tables
