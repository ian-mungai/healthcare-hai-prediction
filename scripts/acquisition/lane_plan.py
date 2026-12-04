"""The plan of a capture run's processes, from the tracked queue and the settings file ``config/acquisition/capture_lanes.json``.

A source named in ``split`` runs in that many sub-lane processes (at most one per active unit). A unit's sub-lane is its position among the source's active
units in queue order, modulo the count, so the split is fixed for a queue and a retry gives each unit the same sub-lane. Every other source runs in a process
of its own, handed out by a pool of ``workers`` processes at a time: the sources of ``first`` start first, then the rest in queue order. The sources that the
manual unit handler serves form one job, because the handler spaces its requests and reads robots.txt within one process. ``host_slots`` caps the requests
open at once to a host across all processes (``lane_shared``).

The byte cap is held by the parent in one ledger (``ByteLedger``): a process gets its share when it starts and returns what it did not use when it ends, so the
shares never add up to more than the cap. The free scratch space is divided into one fixed share for each process that can run at once, and a plan in which a
unit cannot be staged in its process's share fails before any request.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.acquisition import capture_mode, redownload
from scripts.acquisition.lane_shared import HOST, NAME
from scripts.acquisition.mapped_archives import TREE_BYTES
from scripts.acquisition.source_registry import REPO_ROOT

SETTINGS_PATH = REPO_ROOT / "config/acquisition/capture_lanes.json"
KEYS = {"split", "workers", "first", "host_slots"}
# The manual unit handler's job and the headroom a unit's admission keeps (``capture_mode.attempt``).
MANUAL_JOB = "manual"
HEADROOM = 2**30
MAX_COUNT = 64


class PlanError(ValueError):
    """The settings or the plan cannot start a run. The message holds fixed text, source names, process names and numbers."""

    failure_codes = ("step_failed",)


@dataclass(frozen=True)
class Settings:
    """The numbers of ``capture_lanes.json``: sub-lanes of a split source, pool size, sources that start first and slots of a capped host."""

    split: Mapping[str, int]
    workers: int
    first: tuple[str, ...]
    host_slots: Mapping[str, int]


@dataclass(frozen=True)
class Process:
    """One capture process: its name, sources and sub-lane (index, count) when its source is split, whether the pool hands it out, its active units and their
    planned bytes (``capture_mode.staged_bytes``), and the unit with the largest staging need."""

    name: str
    sources: tuple[str, ...]
    part: tuple[int, int] | None
    pooled: bool
    units: int
    recorded: int
    largest_need: int
    largest_unit: str


def count(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_COUNT:
        raise PlanError(f"The setting {what} must be a whole number from 1 to {MAX_COUNT}.")
    return value


def load_settings(path: Path | None = None) -> Settings:
    """Read and check the settings file. A missing or malformed file, an unknown key or a number out of range stops the run before any request."""
    try:
        document = json.loads((path or SETTINGS_PATH).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise PlanError("The capture lane settings file cannot be read as JSON.") from None
    if not isinstance(document, dict) or set(document) != KEYS:
        raise PlanError(f"The capture lane settings must hold exactly these keys: {sorted(KEYS)}.")
    split, slots, first = document["split"], document["host_slots"], document["first"]
    if not isinstance(split, dict) or not isinstance(slots, dict) or not isinstance(first, list):
        raise PlanError("The settings split and host_slots are objects and first is a list.")
    if any(not isinstance(item, str) or NAME.fullmatch(item) is None for item in [*split, *first]):
        raise PlanError("A source in the settings split or first is not a source name.")
    if any(HOST.fullmatch(host) is None for host in slots):
        raise PlanError("A host in the settings host_slots is not a host name.")
    return Settings(
        {source: count(number, f"split {source}") for source, number in split.items()},
        count(document["workers"], "workers"),
        tuple(first),
        {host: count(number, f"host_slots {host}") for host, number in slots.items()},
    )


def file_name(source: str) -> str:
    """A process name for a source: lower case, and only letters, digits, underscores and hyphens."""
    return re.sub(r"[^a-z0-9_-]", "_", source.lower())


def staging_need(unit: Mapping[str, Any], spec: Mapping[str, Any] | None) -> int:
    """The free space a unit needs before it starts (the admission of ``capture_mode.attempt``): twice its planned bytes (``capture_mode.staged_bytes``), the
    expansion of an archive that is stored by member and the headroom."""
    expansion = TREE_BYTES if spec and spec.get("archive_members") else 0
    return 2 * capture_mode.staged_bytes(unit) + expansion + HEADROOM


def plan(units: Sequence[dict], settings: Settings, specs: Mapping[str, Any] | None = None, complete: frozenset[str] = frozenset()) -> list[Process]:
    """The processes of the run in start order: the sub-lanes of the split sources (in the settings' order), then the pool's jobs. Only a source with an active
    unit has a process. A source that the manual handler serves is never split. A unit in COMPLETE (a snapshot ID with a completion record) is still in its
    process, which skips it with no request, but needs no staging space, so the disk check never charges it."""
    active = [unit for unit in units if unit["disposition"] in redownload.ACTIVE]
    manual = sorted({unit["source_id"] for unit in active if capture_mode.served_by_handler(unit)})
    sources = list(dict.fromkeys(unit["source_id"] for unit in active))
    processes: list[Process] = []

    def make(name: str, group: tuple[str, ...], part: tuple[int, int] | None, pooled: bool) -> Process:
        chosen = capture_mode.selected(units, frozenset(group), part)
        needs = [(staging_need(unit, (specs or {}).get(unit["snapshot_id"])), unit["snapshot_id"]) for unit in chosen if unit["snapshot_id"] not in complete]
        need, snapshot = max(needs, key=lambda item: item[0], default=(0, ""))
        return Process(name, group, part, pooled, len(chosen), sum(capture_mode.staged_bytes(unit) for unit in chosen), need, snapshot)

    for source, parts in settings.split.items():
        if source in sources and source not in manual:
            total = len(capture_mode.selected(units, frozenset({source}), None))
            wanted = min(parts, total)
            processes += [
                make(f"{file_name(source)}_{number}" if wanted > 1 else file_name(source), (source,), (number - 1, wanted), False)
                for number in range(1, wanted + 1)
            ]
    rest = [source for source in sources if source not in settings.split or source in manual]
    order = [source for source in settings.first if source in rest] + [source for source in rest if source not in settings.first]
    pooled: list[tuple[str, tuple[str, ...]]] = []
    manual_placed = False
    for source in order:
        if source in manual:
            if not manual_placed:
                pooled.append((MANUAL_JOB, tuple(manual)))
                manual_placed = True
        else:
            pooled.append((file_name(source), (source,)))
    processes += [make(name, group, None, True) for name, group in pooled]
    names = [process.name for process in processes]
    if len(set(names)) != len(names):
        raise PlanError("Two capture processes would have the same name.")
    return processes


def at_once(processes: Sequence[Process], settings: Settings) -> int:
    """The most processes that run at once: every sub-lane and the pool's size, or fewer jobs."""
    return sum(not process.pooled for process in processes) + min(settings.workers, sum(process.pooled for process in processes))


def disk_problems(processes: Sequence[Process], free: int, settings: Settings) -> list[str]:
    """Each process's fixed share of the FREE space is an equal part for every process that can run at once. The problems name each process whose largest unit
    cannot be staged in its share."""
    share = free // max(1, at_once(processes, settings))
    return [
        f"unit {process.largest_unit} of process {process.name} needs {process.largest_need} bytes free and the share of each process is {share}"
        for process in processes
        if process.largest_unit and process.largest_need >= share
    ]


class ByteLedger:
    """The run's byte cap held by the parent. Every process's recorded bytes are reserved. A process gets an equal part of what is left over when it starts and
    returns what it did not use when it ends, so no two processes at once, and none after them, can read more than the cap in all. When the recorded bytes pass
    the cap, each process gets a part of the cap in proportion to its recorded bytes, and nothing is lent."""

    def __init__(self, cap: int, recorded: Mapping[str, int]) -> None:
        self.cap, self.recorded = cap, dict(recorded)
        total = sum(self.recorded.values())
        self.proportional = total > cap
        self.pool = 0 if self.proportional else cap - total
        self.unstarted = set(self.recorded)
        self.shares: dict[str, int] = {}
        self.total = total

    def start(self, name: str) -> int:
        """The byte cap of process NAME, which starts now."""
        if name not in self.unstarted:
            raise PlanError("A capture process started twice.")
        if self.proportional:
            share = self.cap * self.recorded[name] // self.total
        else:
            extra = self.pool // len(self.unstarted)
            self.pool -= extra
            share = self.recorded[name] + extra
        self.unstarted.discard(name)
        self.shares[name] = share
        return share

    def end(self, name: str, used: int | None) -> None:
        """Process NAME ended having read USED bytes, or an unknown number (None): the whole share stays spent."""
        share = self.shares.pop(name)
        if used is not None and not self.proportional:
            self.pool += max(0, share - used)

    def committed(self) -> int:
        """What the running processes hold and the unstarted ones reserve; never more than the cap."""
        return sum(self.shares.values()) + sum(self.recorded[name] for name in self.unstarted)
