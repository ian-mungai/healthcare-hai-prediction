"""Run the two data volume swap scripts as written against stand-in tools, stop them after every step and run them again.

Each case builds a scratch repository root with the owner script and the tools of ``data_volume_swap_stand_ins`` first on the PATH, runs the script with
bash and reads the world it left. The generated case takes every stop point of both scripts, changes what the search by name answers, what the state says
about a volume and what AWS says about it by ID, runs the move and then the way back and checks the same rules each time (``Proof``). It also loses the
attempt record at every stop point and types the ID of every volume there, it puts a second volume that could be the old one beside it, and it deletes the
old volume too. It also takes the right to create a volume from a snapshot away at every stop point of the move. Every other case starts with that right,
which the committed policies give (``world.ALLOWED``). A few single cases cover what the generated case does not reach. Together they
reach every row of the closed table with which both scripts judge the old volume (``ACCEPTED``, ``REFUSED``). Every command that the scripts ran is
returned, so the caller gives each one to its real parser. The planted defects are changes to the script text, run through the same cases: each names the
check that it must fail first.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import tempfile
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from itertools import product
from pathlib import Path
from typing import Any

from scripts.infrastructure import data_volume_swap_stand_ins as world
from scripts.process import LaunchPool, run_command

ROOT = Path(__file__).resolve().parents[2]
OWNER_FOLDER = "scripts/infrastructure/owner"
SWAP, ROLLBACK = "data_volume_swap.sh", "data_volume_swap_rollback.sh"
STAND_INS = Path(world.__file__).resolve()
SHIMS = {"bin/aws": "aws", "bin/terraform": "terraform", "scripts/infrastructure/terraform.sh": "wrapper", ".venv/bin/python": "python"}
OLD, SCRATCH = "vol-0aaaaaaaaaaaaaaaa", "vol-0bbbbbbbbbbbbbbbb"
TYPED = f"apply {hashlib.sha256(world.PLAN_BYTES).hexdigest()[:12]}"
ANSWERS = f"{world.ADMIN}\n{TYPED}\n"
SCENES_AT_ONCE = 6
# The mutating commands. ``host_session start`` is the verification and may repeat.
CHANGES = ("aws ec2 create-", "terraform -chdir=infra/platform state rm", "terraform -chdir=infra/platform import", "host_session stop", " apply ")
SWAP_STEPS = (
    "stop",
    "retag_host_data_pre_kms",
    "state_rm",
    "snapshot",
    "snapshot_wait",
    "plan",
    "apply_data",
    "apply_scratch_deletion",
    "apply_scratch",
    "apply",
    "start",
)
ROLLBACK_STEPS = (
    "stop",
    "retag_host_data_failed_kms",
    "retag_host_data",
    "state_rm",
    "import",
    "plan",
    "apply_scratch_deletion",
    "apply_scratch",
    "apply",
    "start",
)
ATTEMPT = re.compile(world.name_of("host_data_pre_kms_[0-9a-f]{8}"))
FAILED_DATA, FAILED_SCRATCH = world.name_of("host_data_failed_kms"), world.name_of("host_scratch_failed_kms")
WAY_BACK = f"bash {OWNER_FOLDER}/{ROLLBACK}"
RECORD, FAILED_LIST = "plans/data_volume_swap/attempt.txt", "plans/data_volume_swap/failed_volumes.txt"
# A second volume off the key with a valid attempt name, and the name that the refusal tells the owner to give it.
COPY, FOREIGN, NOT_OLD = "vol-0dddddddddddddddd", "vol-0ccccccccccccccc", world.name_of("host_data_not_old")
SECOND = {"name": world.name_of("host_data_pre_kms_0a1b2c3d"), "key": world.MANAGED_KEY, "source": None, "attached": False, "content": "other"}
# A snapshot that no attempt made: it is one of the second volume.
OTHER_SNAPSHOT = f"snap-{99:017x}"
# The closed table of the verdict on the old volume: what the state, the snapshots and the names say. The generated case reaches every row but the last two,
# which the single case "verdict before the new volume" reaches.
ACCEPTED = ("for for unread", "for silent unread", "silent for unread", "silent silent silent")
SINGLE_CASE_ROWS = ("for against unread", "against for unread")
REFUSED = ("silent silent against", "silent against unread", "against silent unread", "against against unread", *SINGLE_CASE_ROWS)
# The two stop points at which an apply made a volume and stopped before the state recorded it: the step and the address that the state then lacks.
UNRECORDED_STEPS = {"apply_data, not recorded": ("apply_data", world.DATA), "apply, not recorded": ("apply", world.SCRATCH)}
SEARCHES = ("right", "old volume not listed", "new volumes not listed", "names from before the last rename")
ATTRIBUTES = ("right", "key missing", "tainted", "tainted and key missing", "mark removed and key missing")
FAULTS = ("none", "in deletion", "read by ID fails")
RIGHT: dict[str, Any] = {"hidden": [], "names": {}, "fails": ""}


class Unreached(Exception):
    """The setup of a case did not reach its point, so its checks say nothing."""


class Scratch:
    """A scratch repository root with both owner scripts, the stand-in tools and a running host on two volumes under the AWS managed key."""

    def __init__(self, root: Path, calls: set[str], texts: dict[str, str]) -> None:
        self.root, self.calls, self.output, self.message = root, calls, "", ""
        self.verdicts: set[str] = set()
        self.last: list[str] = []
        for name, tool in SHIMS.items():
            self.executable(name, f'#!/bin/sh\nexec "{sys.executable}" -I -S "{STAND_INS}" {tool} "$@"\n')
        for name, text in texts.items():
            self.executable(f"{OWNER_FOLDER}/{name}", text)
        self.file = root / "world.json"
        volumes = {
            item: {"name": world.name_of(kind), "key": world.MANAGED_KEY, "source": None, "attached": True, "content": content}
            for item, kind, content in ((OLD, "host_data", "first"), (SCRATCH, "host_scratch", None))
        }
        state = {world.DATA: OLD, world.SCRATCH: SCRATCH}
        empty: dict[str, Any] = {
            "snapshots": {},
            "tainted": [],
            "held": {},
            "unreadable": [],
            "search": RIGHT,
            "waits": {},
            "renamed": {},
            "break": None,
            "snapshot_decision": world.ALLOWED,
            "plan": None,
            "made": 0,
            "calls": [],
        }
        self.write({"volumes": volumes, "state": state, "host": True, **empty})

    def executable(self, name: str, text: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def read(self) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(self.file.read_text())
        return document

    def write(self, document: dict[str, Any]) -> None:
        self.file.write_text(json.dumps(document))

    def set(self, **changes: Any) -> None:
        self.write({**self.read(), **changes})

    def run(self, script: str, stop_after: str | None = None, answers: str = ANSWERS) -> tuple[int, list[str]]:
        """Run one script and return its exit status and the calls that change something."""
        self.set(**{"break": stop_after})
        before = len(self.read()["calls"])
        (self.root / "answers.txt").write_text(answers, encoding="utf-8")
        environment = {"PATH": f"{self.root / 'bin'}:/usr/bin:/bin", "HOME": str(self.root), "STAND_IN_WORLD": str(self.file), "SCRIPT": script}
        command = 'bash "scripts/infrastructure/owner/$SCRIPT" < answers.txt'
        result = run_command("bash", ["-c", command], cwd=self.root, env=environment, timeout=120, own_session=True)
        self.output, self.message = result.stdout + result.stderr, " ".join(result.stderr.split())
        self.verdicts.add(self.verdict)
        self.last = self.read()["calls"][before:]
        self.calls.update(self.general(call) for call in self.last)
        return result.returncode, [call for call in self.last if any(part in f"{call} " for part in CHANGES)]

    def reach(self, script: str, stop_after: str | None = None) -> None:
        """Run one script as the setup of a case: it stops at the planned step, or it finishes."""
        code, _ = self.run(script, stop_after)
        if self.read()["break"] or (code == 0) != (stop_after is None):
            raise Unreached(f"{script} did not reach {stop_after or 'its end'} ({code}): {self.output[-160:]}")

    @property
    def last_line(self) -> str:
        return (self.output.strip().splitlines() or [""])[-1]

    @property
    def verdict(self) -> str:
        """What the state, the snapshots and the names said about the old volume in the last run, or nothing when no verdict was printed."""
        found = re.search(r"^verdict on vol-[0-9a-f]+: state (\w+), snapshots (\w+), names (\w+)$", self.output, re.MULTILINE)
        return " ".join(found.groups()) if found else ""

    @property
    def deletions(self) -> list[str]:
        """The volumes of the deletion commands that the last run printed, each as often as it was printed."""
        return sorted(re.findall(r"delete-volume --volume-id (vol-[0-9a-f]+) ", self.output))

    @property
    def withheld(self) -> list[tuple[str, str]]:
        """The volumes and their states for which the last run said that it prints no deletion command."""
        return re.findall(r"No deletion command for the (?:old|failed) volume (vol-[0-9a-f]+): its state is (\S+), not available", self.output)

    @property
    def failed(self) -> list[str]:
        """The volumes under a failed name that AWS could delete now and that the state does not hold."""
        document = self.read()
        named = {item: row for item, row in document["volumes"].items() if row["name"] in (FAILED_DATA, FAILED_SCRATCH)}
        kept = {item for item, row in named.items() if not row.get("deleting") and not row["attached"]}
        return sorted(kept - set(document["state"].values()))

    def general(self, call: str) -> str:
        """The call with one folder, one volume, one snapshot and one attempt ID, so that each form of a command goes to its real parser once."""
        call = re.sub(r"\bvol-[0-9a-f]{17}\b", OLD, call.replace(str(self.root), "/work"))
        call = re.sub(r"\bsnap-[0-9a-f]{17}\b", "snap-0123456789abcdef0", call)
        return re.sub(r"(_pre_kms_)[0-9a-f]{8}_", r"\g<1>0a1b2c3d_", call)

    def edit(self, change: Callable[[dict[str, Any]], object]) -> None:
        document = self.read()
        change(document)
        self.write(document)

    def record(self, name: str = RECORD) -> str | None:
        path = self.root / name
        return path.read_text(encoding="utf-8") if path.exists() else None

    def set_record(self, text: str | None, name: str = RECORD) -> None:
        path = self.root / name
        if text is None:
            path.unlink(missing_ok=True)
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def named(self, name: str) -> list[str]:
        return sorted(item for item, row in self.read()["volumes"].items() if row["name"] == name)

    def made(self, part: str) -> int:
        return sum(part in f"{call} " for call in self.read()["calls"])

    def volume(self, address: str) -> dict[str, Any]:
        document = self.read()
        found: dict[str, Any] = document["volumes"].get(document["state"].get(address), {})
        return found


def swapped(scratch: Scratch, content: str = "first") -> bool:
    """The host runs on a new keyed data volume with the old content and a keyed scratch volume. The old volume is kept, and the snapshot that the new one
    came from carries the name of the same attempt."""
    document, data, work = scratch.read(), scratch.volume(world.DATA), scratch.volume(world.SCRATCH)
    return (
        document["host"]
        and document["state"].get(world.DATA) not in (None, OLD)
        and all(row.get("key") == world.KEY and row.get("attached") for row in (data, work))
        and data["content"] == content
        and OLD in document["volumes"]
        and ATTEMPT.fullmatch(document["volumes"][OLD]["name"]) is not None
        and document["snapshots"][data["source"]]["name"] == document["volumes"][OLD]["name"]
        and not any(row.get("content") == "empty" for row in document["volumes"].values())
    )


def restored(scratch: Scratch) -> bool:
    """The host runs on the old data volume and on a scratch volume off the key, and the state marks neither as tainted."""
    document, data, work = scratch.read(), scratch.volume(world.DATA), scratch.volume(world.SCRATCH)
    return (
        document["host"]
        and document["state"].get(world.DATA) == OLD
        and data["name"] == world.name_of("host_data")
        and data["attached"]
        and work.get("attached") is True
        and work["key"] == world.MANAGED_KEY
        and not document["tainted"]
    )


def hand_over(scratch: Scratch, label: str, message: str) -> dict[str, bool]:
    """The move stops with ``message`` before any change and names the way back, the way back finishes, and the move then finishes with a new snapshot."""
    code, changed = scratch.run(SWAP)
    calm = code != 0 and not changed and not any("host_session" in call or " plan " in call for call in scratch.last)
    checks = {f"{label}: the move changes nothing ({changed})": calm}
    checks[f"{label}: the move says why and names the way back: {scratch.output[-160:]}"] = message in scratch.output and WAY_BACK in scratch.output
    code, _ = scratch.run(ROLLBACK)
    checks[f"{label}: the way back ends on the old volume ({code}): {scratch.output[-160:]}"] = code == 0 and restored(scratch)
    listed = scratch.deletions == scratch.failed and not scratch.made("delete-")
    checks[f"{label}: the way back prints one deletion for each failed volume and runs none"] = listed
    before = scratch.made("create-snapshot")
    code, _ = scratch.run(SWAP)
    checks[f"{label}: the next move finishes with its own snapshot ({code}): {scratch.output[-160:]}"] = (
        code == 0 and swapped(scratch) and scratch.made("create-snapshot") == before + 1
    )
    return checks


@dataclass(frozen=True)
class Combination:
    """One row of the generated case: where a script stopped and what is wrong with the search, the state and one volume."""

    script: str
    step: str
    search: str = "right"
    attributes: str = "right"
    fault: str = "none"

    @property
    def name(self) -> str:
        return " | ".join((self.script, self.step, self.search, self.attributes, self.fault))

    @property
    def point(self) -> tuple[str, str, bool]:
        """The stop point: the script, the step and whether an earlier attempt left its failed volumes."""
        return self.script, self.step, self.fault == LOST_LATER

    @property
    def blind(self) -> bool:
        """An unrecorded volume that the search does not list. No script can know it, so one start fails until the search answers right."""
        return self.step in UNRECORDED_STEPS and self.search == "new volumes not listed"

    @property
    def finishes(self) -> bool:
        """The move itself must reach exit 0: its record is open, every read works and nothing is wrong with a new data volume."""
        if self.script != SWAP or self.step in UNRECORDED_STEPS or self.fault in ("read by ID fails", GIVEN_UP):
            return False
        before_the_new_volume = self.step in SWAP_STEPS[: SWAP_STEPS.index("apply_data")]
        return before_the_new_volume or not (self.attributes.startswith("tainted") or self.fault == "in deletion")


SNAPSHOT_GONE = Combination(SWAP, "apply_data", fault="snapshot gone")
# The owner gives up a move that stopped: the way back runs first.
GIVEN_UP = "move given up"
# The attempt record is lost at the stop point, on a clean start or with the failed volumes of an earlier attempt: the owner types an ID.
LOST, LOST_LATER = "record lost", "record lost with earlier failed volumes"
# IAM does not let the project user create a volume from a snapshot, at every stop point of the move.
NO_RIGHT = "no right to create a volume from a snapshot"
# A second volume could be the old one: the record names it, or the record is lost and the owner types it first.
RECORD_NAMES_SECOND, LOST_BESIDE_SECOND = "record names a second candidate", "record lost beside a second candidate"
# AWS deleted the old volume, the record is lost and the owner types the ID of every volume that exists. A second volume has a valid attempt name.
OLD_DELETED = "old volume deleted, record lost, a second candidate typed"
OLD_DELETED_STEPS = {
    SWAP: ("apply_data", "apply_scratch_deletion", "apply_scratch", "apply", "start"),
    ROLLBACK: ("stop", "retag_host_data_failed_kms", "retag_host_data"),
}
NO_RIGHT_RECORD = (LOST, LOST_LATER, RECORD_NAMES_SECOND, LOST_BESIDE_SECOND)


def combinations() -> list[Combination]:
    """Every row: each stop point of the move with every search answer, state and fault, each stop point of the way back with every search answer, the way
    back alone at each stop point of the move, the way back without a record and a second candidate at each stop point of both scripts, and a deleted old
    volume while the state holds the new one."""
    steps = (*SWAP_STEPS, *UNRECORDED_STEPS)
    moves = [Combination(SWAP, *row) for row in product(steps, SEARCHES, ATTRIBUTES, FAULTS)]
    return [
        *moves,
        *(Combination(ROLLBACK, *row) for row in product(ROLLBACK_STEPS, SEARCHES)),
        SNAPSHOT_GONE,
        *(Combination(SWAP, step, fault=GIVEN_UP) for step in steps),
        *(Combination(SWAP, step, fault=NO_RIGHT) for step in SWAP_STEPS),
        *(Combination(SWAP, step, fault=fault) for step, fault in product(steps, NO_RIGHT_RECORD)),
        *(Combination(ROLLBACK, step, fault=fault) for step, fault in product(ROLLBACK_STEPS, NO_RIGHT_RECORD)),
        *(Combination(script, step, fault=OLD_DELETED) for script, stops in OLD_DELETED_STEPS.items() for step in stops),
    ]


def leftovers(scratch: Scratch) -> list[str]:
    """Finish one move and its way back, which stopped once before the state recorded its scratch volume. Returns the failed data volume on the key and the
    failed scratch volume off the key."""
    scratch.reach(SWAP)
    scratch.reach(ROLLBACK, "apply")
    scratch.edit(lambda document: document["state"].pop(world.SCRATCH))
    scratch.reach(ROLLBACK)
    kept = [*scratch.named(FAILED_DATA), *scratch.named(FAILED_SCRATCH)]
    if [scratch.read()["volumes"][item]["key"] for item in kept] != [world.KEY, world.MANAGED_KEY]:
        raise Unreached(f"an earlier attempt left {kept}")
    return kept


def stop_at(scratch: Scratch, script: str, step: str, later: bool) -> None:
    """Bring a fresh world to a stop point, or one in which an earlier attempt left its failed volumes."""
    stop, lost = UNRECORDED_STEPS.get(step, (step, None))
    if later:
        leftovers(scratch)
    if script == ROLLBACK:
        scratch.reach(SWAP)
    scratch.reach(script, stop)
    if lost:
        scratch.edit(lambda document: document["state"].pop(lost))


def plant(document: dict[str, Any], row: Combination) -> None:
    """Change a world at a stop point as the row says. The state attributes are those of the data volume, or of the scratch volume when the state holds none."""
    made = [item for item in document["volumes"] if item not in (OLD, SCRATCH)]
    hidden = {"old volume not listed": [OLD], "new volumes not listed": made}.get(row.search, [])
    document["search"] = {**RIGHT, "hidden": hidden, "names": document["renamed"] if row.search == "names from before the last rename" else {}}
    address = world.DATA if world.DATA in document["state"] else world.SCRATCH
    if row.attributes.startswith("tainted"):
        document["tainted"] = [address]
    if row.attributes.endswith("key missing"):
        document["held"] = {**document["held"], address: {**document["held"].get(address, {}), "key": ""}}
    new_data = next((item for item in made if document["volumes"][item]["content"] is not None), None)
    volume = new_data or document["state"].get(world.SCRATCH)
    if row.fault == "in deletion" and volume in document["volumes"]:
        document["volumes"][volume].update(deleting=True, attached=False)
    if row.fault == "read by ID fails":
        document["unreadable"] = [volume]
    if row.fault == "snapshot gone":
        document["snapshots"] = {}
    if row.fault == NO_RIGHT:
        document["snapshot_decision"] = world.DENIED
    if row.fault in (RECORD_NAMES_SECOND, LOST_BESIDE_SECOND, OLD_DELETED):
        document["volumes"][COPY] = dict(SECOND)
    if row.fault == OLD_DELETED:
        document["volumes"][OLD].update(deleting=True)


def planted_record(record: str | None, row: Combination) -> str | None:
    """The attempt record as the row leaves it."""
    if row.fault in (LOST, LOST_LATER, LOST_BESIDE_SECOND, OLD_DELETED):
        return None
    return record.replace(OLD, COPY) if record and row.fault == RECORD_NAMES_SECOND else record


@dataclass
class Proof:
    """The rules that hold for every row. Each reads only the world, the calls and the text of the run. ``held`` names each rule that was checked, and
    ``broken`` gives those that did not hold, in order and with the facts."""

    scratch: Scratch
    row: Combination
    held: dict[str, bool] = field(default_factory=dict)
    broken: list[str] = field(default_factory=list)

    def rule(self, holds: bool, name: str, facts: object = "") -> None:
        self.held[name] = self.held.get(name, True) and holds
        if not holds:
            self.broken.append(f"{name}: {facts}")

    def run(self, script: str, content: str = "first", exempt: bool = False, answers: str = ANSWERS) -> int:
        """Run one script and check I1 to I6, I9 and I15. ``exempt`` leaves out I6 for a volume that no script can know."""
        before = self.scratch.read()
        code, changed = self.scratch.run(script, answers=answers)
        after, label = self.scratch.read(), script
        names = Counter(row["name"] for row in after["snapshots"].values())
        self.rule(all(count == 1 for count in names.values()), f"I1 {label}: one snapshot for each attempt", names)
        kept = {item for item, row in before["volumes"].items() if row.get("content") is not None} <= set(after["volumes"])
        self.rule(kept and not any("delete-" in call for call in after["calls"]), f"I2 {label}: every data volume is kept and no deletion ran", code)
        self.rule(all(only_the_first_volume(call) for call in after["calls"]), f"I3 {label}: no other volume is taken for the old one", changed)
        ended = code != 0 or (self.moved(after, content) if script == SWAP else self.back(after))
        self.rule(ended, f"I4 {label}: exit 0 only in the end state", self.scratch.output[-200:])
        if code == 0 and script == ROLLBACK:
            printed = self.scratch.deletions
            self.rule(printed == self.scratch.failed, f"I9 {label}: one deletion command for each failed volume", printed)
        lost = exempt and self.row.step == "apply_data, not recorded"
        if after["unreadable"] and not lost:
            self.rule(code == 1 and not changed, f"I5 {label}: a failed read changes nothing", changed)
        if not exempt:
            last = self.scratch.last_line
            calm = code == 0 or (code == 1 and not changed and ("script again" in last or WAY_BACK in last))
            self.rule(calm, f"I6 {label}: a refusal changes nothing and names the next run", f"{changed} {last[:200]}")
        self.judged(script, code, changed)
        return code

    def judged(self, script: str, code: int, changed: list[str]) -> None:
        """I15: a run that changes something, or ends while the old volume exists, printed an accepting row of the table before. A refusing row ends the run."""
        verdict = self.scratch.verdict
        ended = code == 0 and not self.scratch.read()["volumes"][OLD].get("deleting")
        holds = verdict in ACCEPTED or (not changed and not ended and verdict in ("", *REFUSED))
        self.rule(holds and (verdict not in REFUSED or code == 1), f"I15 {script}: only an accepting verdict goes on", f"{verdict} ({code}) {changed}")

    @staticmethod
    def moved(after: dict[str, Any], content: str) -> bool:
        data, work = (after["volumes"].get(after["state"].get(address), {}) for address in (world.DATA, world.SCRATCH))
        in_use = all(row.get("key") == world.KEY and row.get("attached") for row in (data, work))
        return bool(after["host"] and in_use and data.get("content") == content and not after["tainted"])

    @staticmethod
    def back(after: dict[str, Any]) -> bool:
        return bool(after["host"] and after["state"].get(world.DATA) == OLD and after["volumes"][OLD]["attached"])

    def whole(self) -> list[str]:
        """The move, the way back and, for a row with a wrong search answer only, a last move of newer data. Returns the broken rules."""
        row, scratch = self.row, self.scratch
        if row.fault in (LOST, LOST_LATER, LOST_BESIDE_SECOND):
            return self.without_record()
        if row.fault == RECORD_NAMES_SECOND:
            return self.wrong_record()
        if row.fault == OLD_DELETED:
            return self.without_the_old_volume()
        if row.fault == NO_RIGHT:
            return self.without_the_right()
        moved = 0 if row.fault == GIVEN_UP else self.run(SWAP, exempt=row.blind)
        self.rule(moved == 0 or not row.finishes, "I7 the move finishes", scratch.output[-200:])
        returned = self.run(ROLLBACK, exempt=row.blind)
        if row.blind:
            self.answer_right()
            returned = self.run(ROLLBACK)
        if row.fault == "read by ID fails":
            return self.broken
        self.rule(returned == 0, "I7 the way back finishes", scratch.output[-200:])
        if row.search != "right" and row.attributes == "right" and row.fault == "none":
            scratch.edit(lambda document: document["volumes"][OLD].update(content="second"))
            if self.run(SWAP, "second") != 0:
                self.answer_right()
                self.run(SWAP, "second")
            self.rule(swapped(scratch, "second"), "I8 the last move ends with the newer data", scratch.output[-200:])
        return self.broken

    def without_record(self) -> list[str]:
        """The way back without its record. When the state holds no volume off the key it asks for an ID: every other volume that exists is typed
        first, then the old one. Beside a second candidate only that one is typed first."""
        scratch, document = self.scratch, self.scratch.read()
        beside = self.row.fault == LOST_BESIDE_SECOND
        wrong = [COPY] if beside else sorted(set(document["volumes"]) - {OLD})
        name = "I13 a second candidate is refused, named and changes nothing" if beside else "I10 a wrong ID changes nothing and is named"
        asks = document["volumes"].get(document["state"].get(world.DATA), {}).get("key") != world.MANAGED_KEY
        for volume in wrong if asks else ():
            self.refused(ROLLBACK, volume, name, f"{volume}\n{ANSWERS}")
        returned = self.right_volume(ROLLBACK, f"{OLD}\n{ANSWERS}" if asks else ANSWERS)
        self.rule(returned == 0 and restored(scratch), "I11 the way back without a record ends on the old volume", scratch.output[-300:])
        self.rule(("Type the ID" in scratch.output) == asks, "I12 the way back asks for an ID only when the state holds no volume off the key")
        return self.broken

    def wrong_record(self) -> list[str]:
        """The record names the second candidate, so both scripts refuse. Then the right record returns, and the move and the way back run on."""
        scratch, record = self.scratch, self.scratch.record() or ""
        for script in (SWAP, ROLLBACK):
            self.refused(script, COPY, "I13 a second candidate is refused, named and changes nothing")
        scratch.set_record(record.replace(COPY, OLD))
        moved = self.right_volume(SWAP)
        self.rule(moved == 0 or not self.row.finishes, "I7 the move finishes", scratch.output[-300:])
        returned = self.right_volume(ROLLBACK)
        self.rule(returned == 0 and restored(scratch), "I7 the way back finishes", scratch.output[-300:])
        self.rule({**scratch.read()["volumes"][COPY], "name": ""} == {**SECOND, "name": ""}, "I7 the second candidate stays as it is")
        return self.broken

    def without_the_old_volume(self) -> list[str]:
        """No volume that exists is the old one, so the way back refuses each of them. The move changes no volume. It starts the host and checks when the
        state holds both volumes on the key and nothing is left of an attempt. In every other state it exits 1."""
        for volume in sorted(self.scratch.read()["volumes"]):
            self.refused(ROLLBACK, volume, "I13 without the old volume every ID is refused, named and changes nothing", f"{volume}\n{ANSWERS}")
        document = self.scratch.read()
        before, held = document["volumes"], [document["state"].get(address) for address in (world.DATA, world.SCRATCH)]
        whole = all(before.get(item, {}).get("key") == world.KEY for item in held) and not document["tainted"]
        named = sorted(item for item, row in before.items() if row["name"] in (world.name_of("host_data"), world.name_of("host_scratch")))
        checks = whole and named == sorted(map(str, held))
        code = self.run(SWAP)
        started = bool(self.scratch.read()["host"]) and all(self.scratch.volume(address).get("attached") for address in (world.DATA, world.SCRATCH))
        self.rule(code == 0 and started if checks else code == 1, "I16 the move checks two volumes on the key and refuses the rest", self.scratch.message[:200])
        kept = {item: {**row, "attached": False} for item, row in self.scratch.read()["volumes"].items()}
        self.rule(kept == {item: {**row, "attached": False} for item, row in before.items()}, "I16 without the old volume the move changes no volume")
        return self.broken

    def without_the_right(self) -> list[str]:
        """The project user may not create a volume from a snapshot. While the new data volume does not exist, the move stops before any change and names the
        action and the way back, which finishes. When it exists, only the scratch volume is left, so the move finishes."""
        scratch = self.scratch
        if scratch.read()["state"].get(world.DATA) not in (None, OLD):
            moved = self.run(SWAP)
            self.rule(moved == 0 and swapped(scratch), "I17 a move whose new data volume exists needs no right", scratch.output[-300:])
            return self.broken
        self.refused(SWAP, world.CREATE, "I17 without the right the move changes nothing and names the action")
        self.rule(scratch.last_line.endswith(f"{WAY_BACK}."), "I17 without the right a recorded attempt is sent to the way back", scratch.last_line[:300])
        returned = self.run(ROLLBACK)
        self.rule(returned == 0 and restored(scratch), "I17 the way back needs no right", scratch.output[-300:])
        return self.broken

    def refused(self, script: str, volume: str, rule: str, answers: str = ANSWERS) -> None:
        """One script gets the ID of a volume that is not the old one: it exits 1, leaves everything equal and names the volume and the next run. ``volume`` is
        any other cause that the refusal must name."""
        scratch = self.scratch
        before = {**scratch.read(), "calls": []}, scratch.record(), scratch.record(FAILED_LIST)
        code, changed = scratch.run(script, answers=answers)
        same = ({**scratch.read(), "calls": []}, scratch.record(), scratch.record(FAILED_LIST)) == before
        named = volume in scratch.message and "script again" in scratch.message
        self.rule(code == 1 and same and named, rule, f"{script} {volume} ({code}) {scratch.message[:200]}")
        self.judged(script, code, changed)

    def right_volume(self, script: str, answers: str = ANSWERS) -> int:
        """One script gets the ID of the old volume. A second candidate stops it once when neither the state nor a snapshot proves the ID, and the script
        goes on after the rename that its refusal names."""
        scratch, document = self.scratch, self.scratch.read()
        volumes, data, record = document["volumes"], document["state"].get(world.DATA), scratch.record()
        recorded = record.split()[3] if record else "-"
        source = recorded if recorded != "-" else volumes.get(data, {}).get("source")
        proven = data == OLD or document["snapshots"].get(source, {}).get("volume") == OLD
        doubt = not proven and volumes.get(COPY, {}).get("name") == SECOND["name"]
        code = self.run(script, answers=answers)
        stopped = code == 1 and COPY in scratch.message and NOT_OLD in scratch.message
        self.rule(stopped == doubt, "I14 a second candidate stops the right ID only when nothing proves it", f"{script} ({code}) {scratch.message[:300]}")
        if stopped:
            scratch.edit(lambda world_now: world_now["volumes"][COPY].update(name=NOT_OLD))
            code = self.run(script, answers=answers)
        return code

    def answer_right(self) -> None:
        self.scratch.set(search=RIGHT)


def only_the_first_volume(call: str) -> bool:
    """A call gives an attempt name or the boot name to the first volume only, never gives it a failed name and takes a snapshot of and imports no other."""
    volume = (re.search(r"\bvol-[0-9a-f]+\b", call) or [""])[0]
    if "create-tags" in call and "_failed_kms_" in call:
        return volume != OLD
    named = "create-tags" in call and ("_pre_kms_" in call or f"Value={world.name_of('host_data')} " in call)
    return volume == OLD or not (named or "create-snapshot" in call or " import " in call)


def refusal(
    scratch: Scratch, label: str, verdict: str, parts: tuple[str, ...], scripts: tuple[str, ...] = (SWAP, ROLLBACK), answers: str = ANSWERS
) -> dict[str, bool]:
    """Each script refuses the old volume with this row of the table before any change, and its message holds every part."""
    found = {}
    for script in scripts:
        code, changed = scratch.run(script, answers=answers)
        said = all(part in scratch.message for part in (*parts, "Nothing was changed", "script again"))
        calm = code == 1 and not changed and said and scratch.verdict == verdict
        found[f"{label}: {script} refuses ({code}, {changed}): {scratch.verdict} {scratch.message[:300]}"] = calm
    return found


def second_snapshot(scratch: Scratch) -> None:
    """A volume that is not the old one and a snapshot of it."""
    row = {"volume": COPY, "name": NOT_OLD, "state": "completed", "content": "other"}
    scratch.edit(lambda document: document["volumes"].update({COPY: {**SECOND, "name": NOT_OLD}}))
    scratch.edit(lambda document: document["snapshots"].update({OTHER_SNAPSHOT: row}))


def scenes() -> dict[str, Callable[[Scratch], dict[str, bool]]]:
    """Every single case by name. Each one starts from its own running host on two volumes under the AWS managed key."""

    def full(scratch: Scratch) -> dict[str, bool]:
        code, _ = scratch.run(SWAP)
        first = {
            f"a full swap ends on the keyed volumes ({code}): {scratch.output[-160:]}": code == 0 and swapped(scratch),
            "a full swap makes one snapshot, one removal from the state and one apply": [
                scratch.made(part) for part in ("create-snapshot", "state rm", " apply ")
            ]
            == [1, 1, 1],
            "a full swap prints the two cleanup commands with their profiles and runs none": all(
                part in scratch.output
                for part in (f"delete-volume --volume-id {OLD} --profile {world.PROFILE}", "delete-snapshot --snapshot-id snap-", f"--profile {world.ADMIN}")
            )
            and not scratch.made("delete-"),
        }
        code, changed = scratch.run(SWAP)
        first[f"a second full swap changes nothing ({changed})"] = code == 0 and swapped(scratch) and not changed
        scratch.edit(lambda document: document["volumes"][OLD].update(attached=True))
        code, _ = scratch.run(SWAP)
        printed = scratch.deletions, scratch.withheld
        first[f"an attached old volume gets a line and no deletion command ({code}): {printed}"] = code == 0 and printed == ([], [(OLD, "in-use")])
        document = scratch.read()
        del document["volumes"][OLD]
        scratch.write({**document, "snapshots": {}})
        code, changed = scratch.run(SWAP)
        first[f"a swap after the cleanup changes nothing ({changed})"] = code == 0 and not changed and OLD not in scratch.read()["volumes"]
        code, changed = scratch.run(ROLLBACK)
        first[f"a rollback after the cleanup is refused and changes nothing ({changed})"] = code != 0 and not changed and scratch.read()["host"]
        scratch.set_record(None)
        code, changed = scratch.run(SWAP)
        first[f"a swap after the cleanup without a record changes nothing ({changed})"] = code == 0 and not changed and "delete-volume" not in scratch.output
        return first

    def back(scratch: Scratch) -> dict[str, bool]:
        scratch.reach(SWAP)
        code, _ = scratch.run(ROLLBACK)
        ended = code == 0 and restored(scratch) and scratch.made(" import ") == 1
        found = {f"a full rollback ends on the old volume ({code}): {scratch.output[-160:]}": ended}
        found[f"a full rollback prints one deletion for the failed volume: {scratch.deletions}"] = scratch.deletions == scratch.failed != []
        found["a full rollback closes the record"] = scratch.record() is None
        code, changed = scratch.run(ROLLBACK)
        found[f"a second full rollback changes nothing ({changed})"] = code == 0 and restored(scratch) and not changed
        scratch.edit(lambda document: document["volumes"][OLD].update(content="second"))
        code, _ = scratch.run(SWAP)
        found["a swap after a rollback copies the volume as it is now, not the snapshot of the first swap"] = code == 0 and swapped(scratch, "second")
        return found

    def refusals(scratch: Scratch) -> dict[str, bool]:
        code, changed = scratch.run(SWAP, answers=f"{world.ADMIN}\napply\n")
        bare = code != 0 and "Not applied" in scratch.output and not any(" apply " in call for call in changed)
        code, _ = scratch.run(SWAP)
        ended = code == 0 and swapped(scratch) and scratch.made("create-snapshot") == 1
        return {"a bare apply does not confirm the swap plan": bare, f"the same command then finishes with the same snapshot ({code})": ended}

    def no_right(scratch: Scratch) -> dict[str, bool]:
        """The first run on a running host, for every answer of IAM that is no permission. After the policy apply the same command finishes."""
        found = {}
        no = (
            "may not create a volume from a snapshot",
            "Plan the policies of the project user with infra.iam.scripts.manage_policies",
            "find the other policy or boundary",
        )
        unread = ("did not answer whether",)
        for label, answer, said in (
            ("an explicit deny", world.DENIED, no),
            ("no statement that allows it", "implicitDeny", no),
            ("an empty answer", "", unread),
            ("an answer without a result", "None", unread),
            ("a refused question", None, unread),
        ):
            scratch.set(snapshot_decision=answer)
            before = {**scratch.read(), "calls": []}
            code, changed = scratch.run(SWAP)
            calm = (
                code == 1
                and not changed
                and {**scratch.read(), "calls": []} == before
                and scratch.record() is None
                and "Administrator profile" not in scratch.output
            )
            named = all(part in scratch.last_line for part in (world.CREATE, *said, "Nothing was changed", "script again")) and WAY_BACK not in scratch.output
            found[f"no right, {label}: the move stops before any change and says why ({code}, {changed}): {scratch.last_line[:300]}"] = calm and named
        scratch.set(snapshot_decision=world.ALLOWED)
        code, _ = scratch.run(SWAP)
        return {**found, f"no right: with the right the same command finishes ({code}): {scratch.output[-160:]}": code == 0 and swapped(scratch)}

    def ambiguous(scratch: Scratch) -> dict[str, bool]:
        """A second volume with the boot name exists before the first move."""
        scratch.edit(lambda document: document["volumes"].update({COPY: {**document["volumes"][OLD], "attached": False}}))
        return hand_over(scratch, "two volumes with the boot name", COPY)

    def unrecorded_way_back(scratch: Scratch) -> dict[str, bool]:
        """The way back made a scratch volume and stopped before the state recorded it."""
        scratch.reach(SWAP)
        scratch.reach(ROLLBACK, "apply")
        lost = scratch.read()["state"][world.SCRATCH]
        scratch.edit(lambda document: document["state"].pop(world.SCRATCH))
        code, _ = scratch.run(ROLLBACK)
        label = "a scratch volume that the way back made and did not record"
        return {
            f"{label} is set aside by the same command ({code}): {scratch.output[-160:]}": code == 0
            and restored(scratch)
            and lost in scratch.named(FAILED_SCRATCH)
        }

    def extra_scratch(scratch: Scratch) -> dict[str, bool]:
        """An unrecorded scratch volume appears beside a running host whose way back already finished."""
        scratch.reach(SWAP)
        scratch.reach(ROLLBACK)
        extra = "vol-0eeeeeeeeeeeeeeee"
        scratch.edit(lambda document: document["volumes"].update({extra: {**document["volumes"][document["state"][world.SCRATCH]], "attached": False}}))
        code, _ = scratch.run(ROLLBACK)
        stopped_first = any("host_session stop" in call for call in scratch.last)
        done = code == 0 and restored(scratch) and extra in scratch.named(FAILED_SCRATCH)
        return {f"an extra scratch volume is set aside with the host off ({code}): {scratch.output[-160:]}": done and stopped_first}

    def two_new_volumes(scratch: Scratch) -> dict[str, bool]:
        """A second volume with the boot name exists beside the new data volume."""
        scratch.reach(SWAP)
        new = scratch.read()["state"][world.DATA]
        scratch.edit(lambda document: document["volumes"].update({COPY: {**document["volumes"][new], "attached": False}}))
        found = hand_over(scratch, "two new data volumes", COPY)
        return {**found, "two new data volumes: both are kept under the failed name": scratch.named(FAILED_DATA) == sorted([COPY, new])}

    def tainted_scratch(scratch: Scratch) -> dict[str, bool]:
        """The state marks the scratch volume as tainted after a finished move and after a finished way back."""
        found = {}
        for script, ended in ((SWAP, swapped), (ROLLBACK, restored)):
            scratch.reach(script)
            marked = scratch.read()["state"][world.SCRATCH]
            scratch.set(tainted=[world.SCRATCH])
            code, _ = scratch.run(script)
            replaced = marked not in scratch.read()["volumes"] and not scratch.read()["tainted"]
            found[f"{script} replaces a tainted scratch volume ({code}): {scratch.output[-160:]}"] = code == 0 and replaced and ended(scratch)
        return found

    def mark_removed(scratch: Scratch) -> dict[str, bool]:
        """g1: the owner removes the mark of the new data volume by hand, the state still lacks its key, and the search then misses the old volume."""
        scratch.reach(SWAP, "apply_data")
        scratch.set(tainted=[world.DATA], held={world.DATA: {"key": ""}})
        code, changed = scratch.run(SWAP)
        refused = code != 0 and not changed and WAY_BACK in scratch.output and "untaint" not in scratch.output
        found = {f"g1: the move refuses the tainted volume and prints no untaint: {scratch.output[-160:]}": refused}
        scratch.set(tainted=[], search={**RIGHT, "hidden": [OLD]})
        code, _ = scratch.run(SWAP)
        counts = [scratch.made("create-snapshot"), scratch.made("state rm")]
        found[f"g1: the move then finishes with the same snapshot and data volume ({code}, {counts})"] = code == 0 and swapped(scratch) and counts == [1, 1]
        return found

    def missed_after_apply(scratch: Scratch) -> dict[str, bool]:
        """g2: the apply ended, the host is off, the search misses the old volume, and another volume has a pre_kms name."""
        scratch.reach(SWAP, "apply")
        scratch.edit(lambda document: document["volumes"].update({COPY: dict(SECOND)}))
        scratch.set(search={**RIGHT, "hidden": [OLD]})
        code, _ = scratch.run(SWAP)
        found = {f"g2: exit 0 only with the host on and both volumes checked ({code}): {scratch.output[-160:]}": code == 0 and swapped(scratch)}
        return {**found, f"g2: the move prints the deletion of the recorded old volume: {scratch.deletions}": scratch.deletions == [OLD]}

    def new_in_deletion(scratch: Scratch) -> dict[str, bool]:
        """g3: AWS deletes the tainted new data volume, and the search still lists it."""
        scratch.reach(SWAP, "apply_data")
        new = scratch.read()["state"][world.DATA]
        scratch.set(tainted=[world.DATA])
        scratch.edit(lambda document: document["volumes"][new].update(deleting=True))
        code, changed = scratch.run(SWAP)
        found = {f"g3: the move names the way back ({changed})": code != 0 and not changed and WAY_BACK in scratch.output}
        code, _ = scratch.run(ROLLBACK)
        found[f"g3: the way back does not wait for it ({code}): {scratch.output[-160:]}"] = code == 0 and restored(scratch) and not scratch.named(FAILED_DATA)
        return found

    def unreadable(scratch: Scratch) -> dict[str, bool]:
        """g4: the new data volume of the state cannot be read by its ID."""
        scratch.reach(SWAP, "apply_data")
        scratch.set(unreadable=[scratch.read()["state"][world.DATA]])
        found = {}
        for script in (SWAP, ROLLBACK):
            code, changed = scratch.run(script)
            stops = code == 1 and not changed and "RequestLimitExceeded" in scratch.output and "A read failed. Nothing was changed." in scratch.output
            found[f"g4: {script} stops before any change ({code}, {changed})"] = stops
        scratch.set(unreadable=[])
        code, _ = scratch.run(SWAP)
        return {**found, f"g4: the move then finishes ({code}): {scratch.output[-160:]}": code == 0 and swapped(scratch)}

    def lost_record(scratch: Scratch) -> dict[str, bool]:
        """C2: the record is gone in the middle of an attempt. The owner types the ID of the old volume."""
        scratch.reach(SWAP, "apply_data")
        scratch.set_record(None)
        code, changed = scratch.run(SWAP)
        found = {f"C2: the move without its record names the way back ({changed})": code != 0 and not changed and WAY_BACK in scratch.output}
        refused = (
            ("no ID", "old volume", "no volume ID"),
            ("an unknown ID", "vol-0fffffffffffffff", "go back to"),
            ("the new volume", scratch.read()["state"][world.DATA], "go back to"),
        )
        for label, typed, message in refused:
            code, changed = scratch.run(ROLLBACK, answers=f"{typed}\n{ANSWERS}")
            found[f"C2: the way back refuses {label} before any change ({code}, {changed})"] = code == 1 and not changed and message in scratch.output
        found["C2: the hint lists the old volume by its attempt name"] = OLD in scratch.output
        code, _ = scratch.run(ROLLBACK, answers=f"{OLD}\n{ANSWERS}")
        found[f"C2: the way back finishes with the typed ID ({code}): {scratch.output[-160:]}"] = code == 0 and restored(scratch)
        code, _ = scratch.run(SWAP)
        return {**found, f"C2: the next move finishes ({code}): {scratch.output[-160:]}": code == 0 and swapped(scratch)}

    def lost_way_back(scratch: Scratch) -> dict[str, bool]:
        """The way back stopped after it gave the new data volume its failed name, its record is gone, and the owner runs the move."""
        scratch.reach(SWAP)
        scratch.reach(ROLLBACK, "retag_host_data_failed_kms")
        scratch.set_record(None)
        code, changed = scratch.run(SWAP)
        found = {f"a way back without its record: the move names the way back ({changed})": code == 1 and not changed and WAY_BACK in scratch.output}
        code, _ = scratch.run(ROLLBACK, answers=f"{OLD}\n{ANSWERS}")
        found[f"a way back without its record finishes with the typed ID ({code}): {scratch.output[-160:]}"] = code == 0 and restored(scratch)
        code, _ = scratch.run(SWAP)
        return {**found, f"a way back without its record: the next move finishes ({code})": code == 0 and swapped(scratch)}

    def bad_record(scratch: Scratch) -> dict[str, bool]:
        """The record is cut short or changed by hand."""
        scratch.reach(SWAP, "snapshot_wait")
        text, found = scratch.record() or "", {}
        for label, record in (("half", text[:20]), ("second line", text + text), ("other word", text.replace(" move ", " done "))):
            scratch.set_record(record)
            for script in (SWAP, ROLLBACK):
                code, changed = scratch.run(script)
                found[f"a record with a {label} stops {script} and is named"] = code == 1 and not changed and RECORD in scratch.output
        scratch.set_record(text)
        code, _ = scratch.run(SWAP)
        return {**found, f"the right record then finishes ({code})": code == 0 and swapped(scratch)}

    def bad_snapshot(scratch: Scratch) -> dict[str, bool]:
        """Before the new data volume exists, the recorded snapshot ended in an error or is gone. It says nothing about the old volume."""
        found = {}
        for label, change in (("in error", {"state": "error"}), ("gone", None)):
            scratch.reach(SWAP, "snapshot_wait")
            snapshots = scratch.read()["snapshots"]
            last = max(snapshots)
            rest = {item: row for item, row in snapshots.items() if item != last}
            scratch.set(snapshots=rest if change is None else {**rest, last: {**snapshots[last], **change}})
            code, changed = scratch.run(SWAP)
            found[f"a snapshot {label}: the move names the way back ({changed})"] = code == 1 and not changed and WAY_BACK in scratch.output
            code, _ = scratch.run(ROLLBACK)
            found[f"a snapshot {label}: the way back finishes ({code})"] = code == 0 and restored(scratch)
            found[f"a snapshot {label} says nothing: {scratch.verdict}"] = scratch.verdict == "silent silent silent"
            if code != 0:
                return found
        code, _ = scratch.run(SWAP)
        return {**found, f"the next move makes its own snapshot ({code})": code == 0 and swapped(scratch)}

    def verdict_before(scratch: Scratch) -> dict[str, bool]:
        """The new data volume does not exist yet, and the state and the recorded snapshot do not both name the old volume."""
        second_snapshot(scratch)
        scratch.reach(SWAP, "stop")
        text = scratch.record() or ""
        scratch.set_record(text.replace(" -", f" {OTHER_SNAPSHOT}"))
        found = refusal(scratch, "a: the state against the snapshot", "for against unread", (f"{OTHER_SNAPSHOT} (other)", "write - in its place"))
        scratch.set_record(text)
        code, _ = scratch.run(SWAP)
        found[f"a: with - in the record the move finishes ({code}): {scratch.message[-160:]}"] = code == 0 and swapped(scratch)
        if not all(found.values()):
            return found

        scratch.reach(ROLLBACK)
        scratch.reach(SWAP, "snapshot_wait")
        text = scratch.record() or ""
        snapshot = text.split()[3]
        scratch.edit(lambda document: document["snapshots"][snapshot].update(volume=SCRATCH))
        found |= refusal(scratch, "b: a snapshot of another volume", "silent against unread", (f"{snapshot} (other)", "write - in its place"))
        scratch.set_record(text.replace(snapshot, "-"))
        code, _ = scratch.run(ROLLBACK)
        found[f"b: with - in the record the way back finishes ({code}): {scratch.message[-160:]}"] = code == 0 and restored(scratch)
        if not all(found.values()):
            return found

        scratch.reach(SWAP, "snapshot_wait")
        snapshot = (scratch.record() or "").split()[3]
        scratch.edit(lambda document: document["state"].update({world.DATA: COPY}))
        found |= refusal(scratch, "c: another volume in the state", "against for unread", (f"{COPY} (off)", f"{snapshot} (fits)", "state rm"))
        scratch.edit(lambda document: document["snapshots"][snapshot].update(volume=SCRATCH))
        found |= refusal(scratch, "d: both against it", "against against unread", (f"{COPY} (off)", f"{snapshot} (other)"))
        scratch.edit(lambda document: document["snapshots"][snapshot].update(volume=OLD))
        scratch.edit(lambda document: document["state"].pop(world.DATA))
        code, _ = scratch.run(SWAP)
        found[f"c: after the removal from the state the move finishes ({code}): {scratch.message[-160:]}"] = code == 0 and swapped(scratch)
        found["the rows that the generated case does not reach are reached"] = scratch.verdicts.issuperset(SINGLE_CASE_ROWS)
        return found

    def verdict_after(scratch: Scratch) -> dict[str, bool]:
        """The move ended. The recorded snapshot and the one that the new data volume came from do not both name the old volume."""
        second_snapshot(scratch)
        scratch.reach(SWAP)
        text = scratch.record() or ""
        snapshot = text.split()[3]
        scratch.set_record(text.replace(snapshot, OTHER_SNAPSHOT))
        heard = f"{OTHER_SNAPSHOT} (other), {snapshot} (fits)"
        found = refusal(scratch, "f: a wrong snapshot in the record", "silent against unread", (heard,), (ROLLBACK,))
        scratch.set_record(text.replace(snapshot, "-"))
        code, _ = scratch.run(ROLLBACK)
        found[f"f: with - in the record the way back finishes ({code}): {scratch.message[-160:]}"] = code == 0 and restored(scratch)
        if not all(found.values()):
            return found

        scratch.reach(SWAP)
        snapshot = (scratch.record() or "").split()[3]
        scratch.edit(lambda document: document["volumes"][document["state"][world.DATA]].update(source=OTHER_SNAPSHOT))
        heard = f"{snapshot} (fits), {OTHER_SNAPSHOT} (other)"
        found |= refusal(scratch, "e: a new volume from another snapshot", "silent against unread", (heard, "state rm"), (ROLLBACK,))
        code, changed = scratch.run(SWAP)
        found[f"e: the move names the way back ({code}, {changed})"] = code == 1 and not changed and WAY_BACK in scratch.message
        scratch.edit(lambda document: document["state"].pop(world.DATA))
        code, _ = scratch.run(ROLLBACK)
        found[f"e: after the removal from the state the way back finishes ({code}): {scratch.message[-160:]}"] = code == 0 and restored(scratch)

        scratch.edit(lambda document: document["volumes"][OLD].update(source=OTHER_SNAPSHOT))
        code, changed = scratch.run(ROLLBACK)
        kept = code == 0 and not changed and scratch.verdict == "for silent unread"
        found[f"g: the snapshot that the old volume itself came from is not heard ({code}, {changed}): {scratch.verdict}"] = kept

        scratch.edit(lambda document: document["volumes"][OLD].update(source=None))
        scratch.reach(SWAP)
        snapshot, new = (scratch.record() or "").split()[3], scratch.read()["state"][world.DATA]
        volumes = scratch.read()["volumes"]
        gone, text = {item: {**volumes[item], "deleting": True, "attached": False} for item in (OLD, new)}, scratch.record() or ""
        scratch.set(volumes={**volumes, **gone, COPY: dict(SECOND)})
        scratch.set_record(None)
        label, parts = "h: a new volume in deletion still names its snapshot", (COPY, f"{new} (gone)", f"{snapshot} (other)")
        found |= refusal(scratch, label, "silent against unread", parts, (ROLLBACK,), f"{COPY}\n{ANSWERS}")

        restored_copy = {"key": world.MANAGED_KEY, "source": OTHER_SNAPSHOT, "deleting": True, "attached": False}
        scratch.set(volumes={**volumes, FOREIGN: {**volumes[OLD], **restored_copy, "name": ""}, COPY: dict(SECOND)})
        scratch.edit(lambda document: document["state"].update({world.DATA: FOREIGN}))
        label, parts = "i: a volume off the key in deletion proves nothing", (COPY, f"{FOREIGN} (gone)", "state rm")
        found |= refusal(scratch, label, "against silent unread", parts, (ROLLBACK,), f"{COPY}\n{ANSWERS}")
        scratch.set_record(text.replace(OLD, COPY).replace(snapshot, "-"))
        found |= refusal(scratch, f"{label}, with a record", "against silent unread", parts)
        scratch.set_record(None)
        scratch.edit(lambda document: document["state"].pop(world.DATA))
        found |= refusal(scratch, "i: after the removal from the state", "silent silent against", (OLD,), (ROLLBACK,), f"{COPY}\n{ANSWERS}")
        scratch.edit(lambda document: document["volumes"][COPY].update(name=NOT_OLD))
        code, _ = scratch.run(ROLLBACK, answers=f"{OLD}\n{ANSWERS}")
        return {**found, f"i: with the right ID the way back finishes ({code}): {scratch.message[-160:]}": code == 0 and restored(scratch)}

    def wrong_old(scratch: Scratch) -> dict[str, bool]:
        """h1: the record or the state names a volume that never was the old data volume. An earlier way back set the scratch volume aside, off the key."""
        failed = leftovers(scratch)[1]
        scratch.reach(SWAP, "state_rm")
        text, found = scratch.record() or "", {}
        scratch.set_record(text.replace(OLD, failed))
        for script in (SWAP, ROLLBACK):
            code, changed = scratch.run(script)
            calm = code == 1 and not changed and all(part in scratch.last_line for part in (failed, FAILED_SCRATCH, "script again"))
            found[f"h1: {script} refuses a record with a failed scratch volume and names it ({code}, {changed}): {scratch.last_line[:200]}"] = calm
        scratch.set_record(text)
        code, _ = scratch.run(SWAP)
        found[f"h1: the right record then finishes the move ({code})"] = code == 0 and swapped(scratch)
        scratch.reach(ROLLBACK)
        scratch.reach(SWAP, "state_rm")
        busy = {**SECOND, "key": world.KEY, "attached": True, "elsewhere": True}
        scratch.edit(lambda document: document["volumes"].update({COPY: {**SECOND, "name": NOT_OLD}, "vol-0eeeeeeeeeeeeeeee": busy}))
        scratch.edit(lambda document: document["state"].update({world.DATA: COPY}))
        said = (OLD, f"{COPY} (off)", "Snapshots: none.", "pre_kms name: not read.", "state rm", "script again")
        for script in (SWAP, ROLLBACK):
            code, changed = scratch.run(script)
            calm = code == 1 and not changed and all(part in scratch.message for part in said)
            found[f"h1: {script} refuses while the state holds another volume off the key ({code}, {changed}): {scratch.message[:300]}"] = calm
        scratch.edit(lambda document: document["state"].pop(world.DATA))
        code, _ = scratch.run(ROLLBACK)
        ended = code == 0 and restored(scratch)
        found[f"h1: the way back then finishes and waits for no volume that is in use elsewhere ({code}): {scratch.output[-160:]}"] = ended
        for name, label in ((world.name_of("other"), "another name"), (world.name_of("host_data_pre_kms_copy"), "no attempt ID in its name")):
            document = scratch.read()
            document["volumes"][OLD]["name"] = name
            scratch.write(document)
            for script in (SWAP, ROLLBACK):
                code, changed = scratch.run(script)
                calm = code == 1 and not changed and all(part in scratch.last_line for part in (OLD, name, "Name tag"))
                found[f"h1: {script} refuses a data volume of the state with {label} ({code}, {changed}): {scratch.last_line[:200]}"] = calm
        return found

    def failed_volumes(scratch: Scratch) -> dict[str, bool]:
        """h4: the way back stopped after its renames. The run that finishes lists the failed volumes, and so does every later one."""
        scratch.reach(SWAP)
        new, found = scratch.read()["state"][world.DATA], {}
        scratch.reach(ROLLBACK, "state_rm")

        def lists(label: str, printed: list[str], withheld: list[tuple[str, str]]) -> None:
            code, _ = scratch.run(ROLLBACK)
            facts = scratch.deletions, scratch.withheld
            found[f"h4: {label} ({code}): {facts}"] = code == 0 and restored(scratch) and facts == (printed, withheld)

        scratch.set(search={**RIGHT, "hidden": [new]})
        lists("the run that finishes prints the deletion of a failed volume that the search misses", [new], [])
        scratch.set(search=RIGHT)
        lists("a second run prints it again", [new], [])
        for address, name in ((world.DATA, FAILED_DATA), (world.SCRATCH, FAILED_SCRATCH)):
            scratch.set(search={**RIGHT, "names": {scratch.read()["state"][address]: name}})
            lists(f"a late name does not list {address} of the state", [new], [])
        scratch.set(search=RIGHT)
        kept = scratch.record(FAILED_LIST)
        scratch.set_record(None, FAILED_LIST)
        lists("without the list the search finds the failed volume", [new], [])
        (scratch.root / FAILED_LIST).mkdir()
        lists("a list that cannot be read prints no deletion", [], [])
        found[f"h4: a list that cannot be read is named: {scratch.last_line[:200]}"] = "not listed" in scratch.last_line and "script again" in scratch.last_line
        (scratch.root / FAILED_LIST).rmdir()
        scratch.set_record(kept, FAILED_LIST)
        for label, change, withheld in (
            ("a failed volume that got another name by hand is not listed", {"name": NOT_OLD}, []),
            ("an attached failed volume gets a line and no deletion", {"name": FAILED_DATA, "attached": True}, [(new, "in-use")]),
            ("a failed volume in deletion is not listed", {"attached": False, "deleting": True}, []),
        ):
            document = scratch.read()
            document["volumes"][new].update(change)
            scratch.write(document)
            lists(label, [], withheld)
        scratch.reach(SWAP)
        scratch.set(search={**RIGHT, "fails": "_failed_kms_"})
        code, _ = scratch.run(ROLLBACK)
        ended = code == 0 and restored(scratch) and scratch.record() is None and "The way back is finished" in scratch.output
        found[f"h4: a failed search does not hide the finished way back ({code}): {scratch.last_line[:200]}"] = ended and "script again" in scratch.last_line
        scratch.set(search=RIGHT)
        scratch.reach(SWAP)
        lost = scratch.read()["state"][world.SCRATCH]
        scratch.edit(lambda document: document["state"].pop(world.SCRATCH))
        scratch.reach(ROLLBACK, "retag_host_scratch_failed_kms")
        scratch.set(search={**RIGHT, "hidden": [lost]})
        code, _ = scratch.run(ROLLBACK)
        listed = code == 0 and lost in scratch.deletions and scratch.deletions == scratch.failed
        found[f"h4: a scratch volume is listed when the way back stopped right after its rename ({code}): {scratch.deletions}"] = listed
        return found

    def late_names(scratch: Scratch) -> dict[str, bool]:
        """The owner gave a volume another name and uses it elsewhere, and the search still answers with its earlier name."""
        scratch.reach(SWAP, "state_rm")
        scratch.edit(lambda document: document["volumes"].update({COPY: {**SECOND, "name": NOT_OLD, "attached": True, "elsewhere": True}}))
        found = {}
        for script, part, ended in ((SWAP, "host_data", swapped), (ROLLBACK, "host_data", restored), (ROLLBACK, "host_scratch", restored)):
            scratch.set(search={**RIGHT, "names": {COPY: world.name_of(part)}})
            code, _ = scratch.run(script)
            kept = code == 0 and ended(scratch) and scratch.named(NOT_OLD) == [COPY] and COPY not in scratch.deletions
            found[f"a late {part} name: {script} finishes and leaves the volume alone ({code}): {scratch.last_line[:200]}"] = kept
        return found

    def other_snapshot(scratch: Scratch) -> dict[str, bool]:
        """The state holds a data volume on the key that came from another snapshot than the recorded one."""
        scratch.reach(SWAP, "apply")
        scratch.edit(lambda document: document["volumes"][document["state"][world.DATA]].update(source=OTHER_SNAPSHOT, content="other"))
        return hand_over(scratch, "a data volume from another snapshot", f"{scratch.read()['state'][world.DATA]} (on)")

    def long_waits(scratch: Scratch) -> dict[str, bool]:
        """One AWS CLI wait gives up after 10 minutes. The volumes and the snapshot need longer than that."""
        given_up = "Max attempts exceeded. Previously accepted state: Matched expected service error code"
        volume, snapshot = "ec2 wait volume-available", "ec2 wait snapshot-completed"
        scratch.set(waits={volume: {"times": 2, "reason": given_up}, snapshot: {"times": 3, "reason": given_up}})
        code, _ = scratch.run(SWAP)
        ended = code == 0 and swapped(scratch) and scratch.made("create-snapshot") == 1
        found = {f"a move with long waits finishes in one run ({code}): {scratch.output[-160:]}": ended}
        found["each wait that goes on prints a line"] = scratch.output.count("Still waiting for ") == 5
        for label, reason, waits in (("a wait without an end", given_up, 6), ("a wait that fails", "An error occurred (UnauthorizedOperation)", 1)):
            scratch.reach(ROLLBACK)
            scratch.set(waits={snapshot: {"times": 99, "reason": reason}})
            code, changed = scratch.run(SWAP)
            asked = sum(snapshot in call for call in scratch.last)
            stopped = code != 0 and asked == waits and reason in scratch.output and not any(" apply " in f"{call} " for call in changed)
            found[f"{label} stops the move after {waits} waits and shows the reason ({code}, {asked})"] = stopped
            scratch.set(waits={})
            before = scratch.made("create-snapshot")
            code, _ = scratch.run(SWAP)
            found[f"after {label} the same command finishes with the same snapshot ({code})"] = (
                code == 0 and swapped(scratch) and scratch.made("create-snapshot") == before
            )
        return found

    return {
        "full swap": full,
        "long waits": long_waits,
        "full rollback": back,
        "refusals": refusals,
        "no right to create from a snapshot": no_right,
        "ambiguous": ambiguous,
        "unrecorded scratch volume of a rollback": unrecorded_way_back,
        "extra scratch volume": extra_scratch,
        "two new data volumes": two_new_volumes,
        "tainted scratch volume": tainted_scratch,
        "g1 mark removed by hand": mark_removed,
        "g2 old volume missed after the apply": missed_after_apply,
        "g3 new data volume in deletion": new_in_deletion,
        "g4 failed read": unreadable,
        "lost record": lost_record,
        "lost record of a way back": lost_way_back,
        "bad record": bad_record,
        "bad snapshot": bad_snapshot,
        "verdict before the new volume": verdict_before,
        "verdict after the move": verdict_after,
        "h1 wrong old volume": wrong_old,
        "h4 failed volumes": failed_volumes,
        "late name of another volume": late_names,
        "data volume from another snapshot": other_snapshot,
    }


def play(name: str, texts: dict[str, str]) -> tuple[dict[str, bool], set[str]]:
    """The checks of one single case or one row of the generated case over the given script texts, and the distinct commands it ran."""
    calls: set[str] = set()
    with tempfile.TemporaryDirectory(prefix="volume_swap_") as folder:
        scratch = Scratch(Path(folder).resolve(), calls, texts)
        try:
            if " | " not in name:
                return scenes()[name](scratch), calls
            row = Combination(*name.split(" | "))
            stop_at(scratch, *row.point)
        except Unreached as missing:
            return {f"setup of {name}: {missing}": False}, calls
        scratch.edit(lambda document: plant(document, row))
        scratch.set_record(planted_record(scratch.record(), row))
        proof = Proof(scratch, row)
        return {**dict.fromkeys(proof.whole(), False), **{rule: True for rule, holds in proof.held.items() if holds}}, calls


def delivered() -> dict[str, str]:
    return {name: (ROOT / OWNER_FOLDER / name).read_text(encoding="utf-8") for name in (SWAP, ROLLBACK)}


def cases() -> tuple[dict[str, bool], list[str]]:
    """Every single case over the committed scripts and the distinct commands they ran."""
    texts = delivered()
    checks: dict[str, bool] = {}
    calls: set[str] = set()
    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        for found, made in pool.map(lambda name: play(name, texts), scenes()):
            checks.update(found)
            calls |= made
    return checks, sorted(calls)


def generated(chosen: Callable[[Combination], bool] = lambda row: True) -> tuple[dict[str, bool], list[str]]:
    """Every chosen row of the generated case over the committed scripts, and the distinct commands they ran. Worlds that are equal after planting run once."""
    texts = delivered()
    rows = [row for row in combinations() if chosen(row)]
    calls: set[str] = set()
    verdicts: set[str] = set()

    def save(point: tuple[str, str, bool]) -> tuple[dict[str, Any], str | None, str | None]:
        with tempfile.TemporaryDirectory(prefix="volume_swap_") as folder:
            scratch = Scratch(Path(folder).resolve(), set(), texts)
            stop_at(scratch, *point)
            return scratch.read(), scratch.record(), scratch.record(FAILED_LIST)

    def prove(item: tuple[Combination, dict[str, Any], str | None, str | None]) -> tuple[str, list[str]]:
        row, document, record, listed = item
        with tempfile.TemporaryDirectory(prefix="volume_swap_") as folder:
            scratch = Scratch(Path(folder).resolve(), calls, texts)
            scratch.write(document)
            scratch.set_record(record)
            scratch.set_record(listed, FAILED_LIST)
            broken = Proof(scratch, row).whole()
            verdicts.update(scratch.verdicts)
            return row.name, broken

    points = list(dict.fromkeys(row.point for row in rows))
    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        saved = dict(zip(points, pool.map(save, points), strict=True))
        worlds: dict[str, tuple[Combination, dict[str, Any], str | None, str | None]] = {}
        for row in rows:
            document, record, listed = json.loads(json.dumps(saved[row.point]))
            plant(document, row)
            record = planted_record(record, row)
            facts = [row.script, row.step, row.fault == GIVEN_UP, document, record, listed]
            worlds.setdefault(json.dumps(facts, sort_keys=True), (row, document, record, listed))
        checks = {f"{name}: {broken}": not broken for name, broken in pool.map(prove, worlds.values())}
    checks[f"the generated case covers {len(rows)} combinations in {len(worlds)} worlds"] = bool(checks)
    reached, wanted = verdicts - {""}, {*ACCEPTED, *REFUSED} - {*SINGLE_CASE_ROWS}
    checks[f"the generated case reaches every row of the verdict but those of a single case: {sorted(reached)}"] = (
        reached == wanted if len(rows) == len(combinations()) else reached <= wanted
    )
    return checks, sorted(calls)


# Each planted defect: its name, the script, the text it replaces, the defect, the single case or row and the start of the check that must fail first.
FAILED_READ = """    return 1
  fi
  read -r state key SOURCE"""
NAME_CHECK = 'if [ "$OLD_IS" = off ] && [ "$OLD_NOW" != "$BOOT_NAME" ] && [[ ! "$OLD_NOW" =~ ^${PROJECT}_host_data_pre_kms_[0-9a-f]{8}_${ENVIRONMENT}$ ]]; then'
IN_DELETION = 'if [ "$state" = deleting ] || [ "$state" = deleted ]; then return 0; fi'
NAMES_AGAINST, STATE_AGAINST = 'if [ -n "$RIVALS" ]; then', 'elif [ "$DATA_KEYED" = off ]; then'
SNAPSHOT_AGAINST, SNAPSHOT_FITS = 'if [ "$SNAP_IS" = other ]; then', 'if [ "${row##*[[:space:]]}" = "$OLD_VOL" ]; then'
IN_ERROR, HEARD_SNAPSHOT = "then SNAP_IS=error; fi", 'if [ "$SNAP_IS" != none ]; then'
FIRST_ROW, LAST_ROW, NAMES_READ = '"for for unread" |', '"silent silent silent") ;;', 'if [ "$STATE_SAYS $SNAP_SAYS" = "silent silent" ]; then'
STATE_SNAPSHOT = 'if [ "$DATA_KEYED" = on ] && [ "$DATA_SOURCE" != "$SNAP_ID" ]; then'
NAME_BY_ID, NOT_HELD = ' || [[ ! "$NAME" =~ ^($2)$ ]]', '      HELD="$(without "$HELD" "$volume")"\n'
FAILED_RECORD = """for volume in $NEW_VOLS $LOST_SCRATCH; do grep -Fxq "$volume" "$FAILED_LIST" 2> /dev/null || printf '%s\\n' "$volume" >> "$FAILED_LIST"; done
"""
FAILED_RENAMES = """for volume in $NEW_VOLS; do rename "$volume" "$FAILED_DATA"; done
for volume in $LOST_SCRATCH; do rename "$volume" "$FAILED_SCRATCH"; done
"""
TAG_ASKED = ' --context-entries "ContextKeyName=aws:ResourceTag/Project,ContextKeyValues=${PROJECT},ContextKeyType=string"'
GATE = 'if in_phase start restart resume && [ "$DATA_IS" != new ]; then'
MUTANTS: tuple[tuple[str, str, str, str, str, str], ...] = (
    ("a question without the tag of the snapshot", SWAP, TAG_ASKED, "", "full swap", "a full swap ends on the keyed volumes"),
    ("a question for the tag of another project", SWAP, TAG_ASKED, TAG_ASKED.replace("${PROJECT}", "other"), "full swap", "a full swap ends on"),
    ("no question for the right", SWAP, GATE, "if false; then", "no right to create from a snapshot", "no right, an explicit deny"),
    (
        "a question after the attempt record",
        SWAP,
        GATE,
        'if in_phase start; then ATTEMPT="$(openssl rand -hex 4)"; record_write move; fi\n' + GATE,
        "no right to create from a snapshot",
        "no right, an explicit deny",
    ),
    *(
        (f"{label} that counts as the right", SWAP, "    allowed) ;;", f"    allowed | {answer}) ;;", "no right to create from a snapshot", f"no right, {case}")
        for label, answer, case in (
            ("an implicit deny", "implicitDeny", "no statement that allows it"),
            ("an empty answer", '""', "an empty answer"),
            ("an answer without a result", "None", "an answer without a result"),
        )
    ),
    (
        "a refused question that counts as the right",
        SWAP,
        "|| MAY_CREATE=unread",
        "|| MAY_CREATE=allowed",
        "no right to create from a snapshot",
        "no right, a refused question",
    ),
    *(
        (f"no question in the phase {phase}", SWAP, GATE, GATE.replace(f" {phase}", ""), f"{SWAP} | {step} | right | right | {NO_RIGHT}", check)
        for phase, step, check in (
            ("start", "retag_host_data_pre_kms", "I17 without the right the move changes nothing"),
            ("restart", "state_rm", "I17 without the right the move changes nothing"),
            ("resume", "plan", "I17 without the right a recorded attempt"),
        )
    ),
    (
        "a question when only the scratch volume is left",
        SWAP,
        GATE,
        "if in_phase start restart resume; then",
        f"{SWAP} | apply_data | right | right | {NO_RIGHT}",
        "I17 a move whose new data volume exists",
    ),
    (
        "a recorded attempt that is not sent to the way back",
        SWAP,
        'if [ "$RECORDED" != none ]; then echo',
        "if false; then echo",
        f"{SWAP} | plan | right | right | {NO_RIGHT}",
        "I17 without the right a recorded attempt",
    ),
    (
        "an old volume taken from the search",
        SWAP,
        """volume_facts "$OLD_VOL"
OLD_IS=""",
        """LISTED="$(volumes_named "${PROJECT}_host_data_pre_kms_*_${ENVIRONMENT}")"
OLD_VOL="${LISTED:-$OLD_VOL}"
volume_facts "$OLD_VOL"
OLD_IS=""",
        "g2 old volume missed after the apply",
        "g2: exit 0 only",
    ),
    (
        "a new volume known by the key in the state",
        SWAP,
        'if [ "$DATA_IS" = on ] && [ "$SOURCE" = "$SNAP_ID" ]; then',
        'if [ "$(state_value aws_ebs_volume.data kms_key_id)" = "$DATA_KEY_ARN" ]; then',
        "g1 mark removed by hand",
        "g1: the move then finishes",
    ),
    (
        "a new volume from any snapshot",
        SWAP,
        ' && [ "$SOURCE" = "$SNAP_ID" ]; then DATA_IS=new',
        "; then DATA_IS=new",
        "data volume from another snapshot",
        "a data volume from another snapshot: the move changes nothing",
    ),
    (
        "a taint of the data volume that is ignored",
        SWAP,
        'if [ "$DATA_TAINTED" = true ]; then',
        "if false; then",
        f"{SWAP} | apply | right | tainted | none",
        f"I4 {SWAP}",
    ),
    (
        "an attempt ID that is used again",
        SWAP,
        'ATTEMPT="$(openssl rand -hex 4)"',
        'ATTEMPT="${ATTEMPT:-$(openssl rand -hex 4)}"',
        f"{SWAP} | snapshot | right | right | none",
        f"I1 {SWAP}",
    ),
    (
        "a record written after the removal from the state",
        SWAP,
        """rand -hex 4)"
  record_write move""",
        """rand -hex 4)\"""",
        f"{SWAP} | state_rm | right | right | none",
        "I7 the move finishes",
    ),
    (
        "a snapshot that is not recorded",
        SWAP,
        """--region "$REGION")"
  record_write move""",
        """--region "$REGION")\"""",
        "full swap",
        "a second full swap changes nothing",
    ),
    ("a way back that the record does not show", ROLLBACK, "record_write back", "true", f"{ROLLBACK} | state_rm | right | right | none", f"I6 {SWAP}"),
    (
        "a record that stays open after the way back",
        ROLLBACK,
        'mv -f "$RECORD" "$RECORD_DIR/attempt_${ATTEMPT}_back.txt"',
        "true",
        "full rollback",
        "a full rollback closes the record",
    ),
    ("a wait for a volume in deletion, way back", ROLLBACK, IN_DELETION, "", "g3 new data volume in deletion", "g3: the way back does not wait"),
    ("a wait for a volume in deletion", SWAP, IN_DELETION, "", f"{SWAP} | plan | right | right | in deletion", "I7 the move finishes"),
    ("a failed read that counts as gone", SWAP, FAILED_READ, FAILED_READ.replace("return 1", "return 0"), "g4 failed read", f"g4: {SWAP} stops"),
    (
        "a failed read that counts as gone, way back",
        ROLLBACK,
        FAILED_READ,
        FAILED_READ.replace("return 1", "return 0"),
        "g4 failed read",
        f"g4: {ROLLBACK} stops",
    ),
    (
        "a volume that is gone and fails the read",
        SWAP,
        "'(InvalidVolume.NotFound)'",
        "'(NoSuchCode)'",
        f"{SWAP} | apply_scratch_deletion | right | right | none",
        "I7 the move finishes",
    ),
    (
        "a volume that is gone and fails the read, way back",
        ROLLBACK,
        "'(InvalidVolume.NotFound)'",
        "'(NoSuchCode)'",
        f"{ROLLBACK} | apply_scratch_deletion | right | right | none",
        "I7 the way back finishes",
    ),
    (
        "an exit 0 before the start of the host",
        SWAP,
        ".venv/bin/python -m scripts.infrastructure.host_session start",
        """if in_phase verify; then exit 0; fi
.venv/bin/python -m scripts.infrastructure.host_session start""",
        "g2 old volume missed after the apply",
        "g2: exit 0 only",
    ),
    ("an extra volume that is not refused", SWAP, 'EXTRAS="$FOUND"', 'EXTRAS=""', f"{SWAP} | apply_data, not recorded | right | right | none", f"I6 {SWAP}"),
    (
        "a data volume of the state taken for the old one",
        ROLLBACK,
        'if [ "$RECORDED" = none ] && [ "$PLACE" = off ]; then',
        'if [ -n "$DATA_VOL" ]; then',
        "full rollback",
        "a full rollback ends",
    ),
    (
        "a volume with a failed name that counts as moved",
        SWAP,
        'if [ "$NAME" = "${PROJECT}_host_data_failed_kms_${ENVIRONMENT}" ]; then',
        "if false; then",
        "lost record of a way back",
        "a way back without its record: the move names the way back",
    ),
    (
        "a typed ID on the project key",
        ROLLBACK,
        'if [ "$OLD_IS" != off ]; then',
        'if [ "$OLD_IS" = gone ]; then',
        "lost record",
        "C2: the way back refuses the new volume",
    ),
    ("a typed ID of any form", ROLLBACK, '[[ "$OLD_VOL" =~ ^vol-[0-9a-f]+$ ]] ||', "true ||", "lost record", "C2: the way back refuses no ID"),
    ("a damaged record that is read", SWAP, 'if [[ ! "$text" =~', 'if false && [[ ! "$text" =~', "bad record", f"a record with a half stops {SWAP}"),
    ("a wait for a snapshot that is gone", SWAP, 'resume && [ "$SNAP_IS" != gone ]; then', "resume; then", SNAPSHOT_GONE.name, "I7 the move finishes"),
    ("no wait for the snapshot", SWAP, "wait_ec2 snapshot-completed", "true", "full swap", "a full swap ends"),
    ("one round of a wait", SWAP, "$(seq 1 6)", "$(seq 1 1)", "long waits", "a move with long waits finishes"),
    (
        "a wait that goes on after another failure",
        SWAP,
        "|| ! grep -Fq 'Max attempts exceeded'",
        "|| false && ! grep -Fq 'Max attempts exceeded'",
        "long waits",
        "a wait that fails stops",
    ),
    ("an apply without the snapshot", SWAP, '--data-volume-snapshot-id "$SNAP_ID" apply', "apply", "full swap", "a full swap ends"),
    ("no new name for the old volume", SWAP, '"Key=Name,Value=$OLD_NAME"', '"Key=Name,Value=$BOOT_NAME"', "full swap", "a full swap ends"),
    ("a running host during the swap", SWAP, ".venv/bin/python -m scripts.infrastructure.host_session stop", "true", "full swap", "a full swap ends"),
    (
        "a bare apply confirms",
        SWAP,
        '[ "$CONFIRMATION" = "apply ${2:0:12}" ]',
        '[ "${CONFIRMATION%% *}" = apply ]',
        "refusals",
        "a bare apply does not confirm",
    ),
    ("a swap that ignores a tainted scratch volume", SWAP, ' && [ "$SCRATCH_TAINTED" != true ]', "", "tainted scratch volume", f"{SWAP} replaces a tainted"),
    (
        "a rollback that ignores a tainted scratch volume",
        ROLLBACK,
        'if [ "$SCRATCH_TAINTED" = true ]; then',
        "if false; then",
        "tainted scratch volume",
        f"{ROLLBACK} replaces a tainted",
    ),
    ("a failed volume that keeps the boot name", ROLLBACK, "for volume in $NEW_VOLS; do", "for volume in; do", "full rollback", "a full rollback ends"),
    (
        "only the first new volume set aside",
        ROLLBACK,
        'NEW_VOLS="$DATA_VOL${FOUND:+ $FOUND}"',
        'NEW_VOLS="$DATA_VOL"',
        "two new data volumes",
        "two new data volumes: the way back ends",
    ),
    (
        "a lost scratch volume that keeps its name",
        ROLLBACK,
        "for volume in $LOST_SCRATCH; do",
        "for volume in; do",
        f"{SWAP} | apply, not recorded | right | right | none",
        f"I6 {ROLLBACK}",
    ),
    (
        "a lost scratch volume beside a finished rollback",
        ROLLBACK,
        'case "$DATA_VOL $SCRATCH_IS $NEW_VOLS$LOST_SCRATCH" in',
        'case "$DATA_VOL $SCRATCH_IS $NEW_VOLS" in',
        "extra scratch volume",
        "an extra scratch volume is set aside",
    ),
    ("a plan that keeps the volumes on the key", ROLLBACK, "DROP=(--drop-data-key-service volumes)", "DROP=()", "full rollback", "a full rollback ends"),
    (
        "a drop of a service that is not applied",
        ROLLBACK,
        'if [ "$SCRATCH_KEY" = "$DATA_KEY_ARN" ]; then DROP',
        "if true; then DROP",
        f"{SWAP} | apply_data | right | tainted | none",
        f"I6 {ROLLBACK}",
    ),
    ("an old volume of any name, way back", ROLLBACK, NAME_CHECK, "if false; then", "h1 wrong old volume", f"h1: {ROLLBACK} refuses a record"),
    ("an old volume of any name", SWAP, NAME_CHECK, "if false; then", "h1 wrong old volume", f"h1: {SWAP} refuses a record"),
    (
        "an old volume with the boot name only, way back",
        ROLLBACK,
        NAME_CHECK,
        'if [ "$OLD_IS" = off ] && [ "$OLD_NOW" != "$BOOT_NAME" ]; then',
        f"{SWAP} | state_rm | right | right | {LOST}",
        "I11 the way back without a record",
    ),
    (
        "an old volume with the boot name only",
        SWAP,
        NAME_CHECK,
        'if [ "$OLD_IS" = off ] && [ "$OLD_NOW" != "$BOOT_NAME" ]; then',
        f"{SWAP} | state_rm | right | right | none",
        "I7 the move finishes",
    ),
    (
        "an attempt name without an attempt ID",
        ROLLBACK,
        "_pre_kms_[0-9a-f]{8}_",
        "_pre_kms_.*_",
        "h1 wrong old volume",
        f"h1: {ROLLBACK} refuses a data volume of the state with no attempt ID",
    ),
    (
        "nothing to do while the old volume has its attempt name",
        ROLLBACK,
        '[ "$RECORDED $OLD_NOW" = "none $BOOT_NAME" ]',
        '[ "$RECORDED" = none ]',
        f"{SWAP} | retag_host_data_pre_kms | right | right | {LOST}",
        "I11 the way back without a record",
    ),
    (
        "a second candidate from the state only",
        ROLLBACK,
        'NAMED="$(volumes_named "$BOOT_NAME,${PROJECT}_host_data_pre_kms_*_${ENVIRONMENT}")"',
        'NAMED=""',
        f"{SWAP} | state_rm | right | right | {LOST_BESIDE_SECOND}",
        "I13",
    ),
    (
        "a snapshot that is gone and fails the read, way back",
        ROLLBACK,
        "'(InvalidSnapshot.NotFound)'",
        "'(NoSuchCode)'",
        "bad snapshot",
        "a snapshot gone: the way back finishes",
    ),
    (
        "a second candidate that says nothing, way back",
        ROLLBACK,
        NAMES_AGAINST,
        "if false; then",
        f"{SWAP} | state_rm | right | right | {RECORD_NAMES_SECOND}",
        "I13",
    ),
    (
        "a second candidate that says nothing",
        SWAP,
        NAMES_AGAINST,
        "if false; then",
        f"{SWAP} | state_rm | right | right | {RECORD_NAMES_SECOND}",
        "I13",
    ),
    (
        "a volume on the key as a second candidate",
        ROLLBACK,
        'RIVALS="$OFF"',
        'RIVALS="$FOUND"',
        f"{SWAP} | apply_data, not recorded | right | right | {LOST}",
        "I11 the way back without a record",
    ),
    (
        "a wait for a volume on the key that is no candidate",
        ROLLBACK,
        'HELD="$KEPT" ',
        "",
        "h1 wrong old volume",
        "h1: the way back then finishes",
    ),
    (
        "another volume in the state that says nothing",
        SWAP,
        STATE_AGAINST,
        "elif false; then",
        "h1 wrong old volume",
        f"h1: {SWAP} refuses while the state",
    ),
    (
        "another volume in the state that says nothing, way back",
        ROLLBACK,
        STATE_AGAINST,
        "elif false; then",
        "h1 wrong old volume",
        f"h1: {ROLLBACK} refuses while the state",
    ),
    (
        "a snapshot of another volume that says nothing",
        SWAP,
        SNAPSHOT_AGAINST,
        "if false; then",
        "verdict before the new volume",
        f"a: the state against the snapshot: {SWAP} refuses",
    ),
    (
        "a snapshot of another volume that says nothing, way back",
        ROLLBACK,
        SNAPSHOT_AGAINST,
        "if false; then",
        f"{SWAP} | apply | right | right | {OLD_DELETED}",
        "I13",
    ),
    (
        "a snapshot of any volume",
        SWAP,
        SNAPSHOT_FITS,
        "if true; then",
        "verdict before the new volume",
        f"a: the state against the snapshot: {SWAP} refuses",
    ),
    (
        "a snapshot of any volume, way back",
        ROLLBACK,
        SNAPSHOT_FITS,
        "if true; then",
        f"{SWAP} | apply | right | right | {LOST_BESIDE_SECOND}",
        "I13",
    ),
    (
        "only the recorded snapshot is heard",
        ROLLBACK,
        'SNAPS="$SNAPS $DATA_SOURCE"',
        'SNAPS="$SNAPS"',
        f"{SWAP} | apply | right | right | {OLD_DELETED}",
        "I13",
    ),
    (
        "the snapshot of the new volume is heard without a record only",
        ROLLBACK,
        STATE_SNAPSHOT,
        'if [ "$DATA_KEYED" = on ] && [ "$SNAP_ID" = - ]; then',
        "verdict after the move",
        f"f: a wrong snapshot in the record: {ROLLBACK} refuses",
    ),
    (
        "the snapshot that the old volume came from is heard",
        ROLLBACK,
        STATE_SNAPSHOT,
        'if [ "$DATA_SOURCE" != "$SNAP_ID" ]; then',
        "verdict after the move",
        "g: the snapshot that the old volume itself came from",
    ),
    (
        "the snapshot of a new volume in deletion is not heard",
        ROLLBACK,
        STATE_SNAPSHOT,
        'if [ "$DATA_PLACE" = on ] && [ "$DATA_SOURCE" != "$SNAP_ID" ]; then',
        "verdict after the move",
        "h: a new volume in deletion still names its snapshot",
    ),
    (
        "a snapshot of a volume off the key in deletion is heard",
        ROLLBACK,
        STATE_SNAPSHOT,
        'if [ "$DATA_PLACE" != off ] && [ "$DATA_SOURCE" != "$SNAP_ID" ]; then',
        "verdict after the move",
        f"i: a volume off the key in deletion proves nothing: {ROLLBACK} refuses",
    ),
    *(
        (
            f"a volume of the state in deletion says nothing{suffix}",
            script,
            STATE_AGAINST,
            'elif [ "$DATA_PLACE" = off ]; then',
            "verdict after the move",
            f"i: a volume off the key in deletion proves nothing{case}: {script} refuses",
        )
        for script, suffix, case in ((SWAP, "", ", with a record"), (ROLLBACK, ", way back", ""))
    ),
    (
        "no check without a record",
        SWAP,
        ' | "none on none none keyed none"',
        "",
        f"{SWAP} | apply | right | right | {OLD_DELETED}",
        "I16 the move checks two volumes on the key",
    ),
    (
        "the last snapshot wins",
        ROLLBACK,
        'elif [ "$SNAP_IS $SNAP_SAYS" = "fits silent" ]; then',
        'elif [ "$SNAP_IS" = fits ]; then',
        "verdict after the move",
        f"f: a wrong snapshot in the record: {ROLLBACK} refuses",
    ),
    (
        "a snapshot in error that proves",
        SWAP,
        IN_ERROR,
        "then SNAP_IS=fits; fi",
        "bad snapshot",
        "a snapshot in error: the move names",
    ),
    (
        "a snapshot in error that proves, way back",
        ROLLBACK,
        IN_ERROR,
        "then SNAP_IS=fits; fi",
        "bad snapshot",
        "a snapshot in error says nothing",
    ),
    (
        "a snapshot in error that speaks against, way back",
        ROLLBACK,
        IN_ERROR,
        "then SNAP_IS=other; fi",
        "bad snapshot",
        "a snapshot in error: the way back finishes",
    ),
    (
        "a snapshot that the record does not hold is named",
        SWAP,
        HEARD_SNAPSHOT,
        "if true; then",
        "h1 wrong old volume",
        f"h1: {SWAP} refuses while the state",
    ),
    (
        "a snapshot that the record does not hold is named, way back",
        ROLLBACK,
        HEARD_SNAPSHOT,
        "if true; then",
        "h1 wrong old volume",
        f"h1: {ROLLBACK} refuses while the state",
    ),
    (
        "the state wins over a snapshot",
        SWAP,
        FIRST_ROW,
        '"for for unread" | "for against unread" |',
        "verdict before the new volume",
        f"a: the state against the snapshot: {SWAP} refuses",
    ),
    (
        "the state wins over a snapshot, way back",
        ROLLBACK,
        FIRST_ROW,
        '"for for unread" | "for against unread" |',
        "verdict before the new volume",
        f"a: the state against the snapshot: {ROLLBACK} refuses",
    ),
    (
        "a row that is not listed accepts",
        SWAP,
        LAST_ROW,
        '"silent silent silent" | *) ;;',
        f"{SWAP} | state_rm | right | right | {RECORD_NAMES_SECOND}",
        "I13",
    ),
    (
        "a row that is not listed accepts, way back",
        ROLLBACK,
        LAST_ROW,
        '"silent silent silent" | *) ;;',
        f"{SWAP} | stop | right | right | {RECORD_NAMES_SECOND}",
        "I13",
    ),
    (
        "names are read beside a proof",
        SWAP,
        NAMES_READ,
        "if true; then",
        "full swap",
        "a full swap ends",
    ),
    (
        "names are read beside a proof, way back",
        ROLLBACK,
        NAMES_READ,
        "if true; then",
        f"{SWAP} | apply | right | right | {LOST_BESIDE_SECOND}",
        f"I15 {ROLLBACK}",
    ),
    ("a name taken from the search", SWAP, NAME_BY_ID, "", "late name of another volume", f"a late host_data name: {SWAP}"),
    ("a name taken from the search, way back", ROLLBACK, NAME_BY_ID, "", "late name of another volume", f"a late host_data name: {ROLLBACK}"),
    ("a wait for a volume with another name", SWAP, NOT_HELD, "", "late name of another volume", f"a late host_data name: {SWAP}"),
    ("a wait for a volume with another name, way back", ROLLBACK, NOT_HELD, "", "late name of another volume", f"a late host_data name: {ROLLBACK}"),
    (
        "a deletion of an attached old volume",
        SWAP,
        'if [ "$PLACE $STATE" = "off available" ]; then',
        'if [ "$PLACE" = off ]; then',
        "full swap",
        "an attached old volume",
    ),
    (
        "a deletion of an attached failed volume",
        ROLLBACK,
        'if [ "$STATE" = available ]; then',
        "if true; then",
        "h4 failed volumes",
        "h4: an attached failed volume",
    ),
    ("failed volumes from the search only", ROLLBACK, 'SAVED="$(saved_failed)"', 'SAVED=""', "h4 failed volumes", "h4: the run that finishes"),
    (
        "failed volumes from the list only",
        ROLLBACK,
        'LISTED="$(volumes_named "$FAILED_DATA,$FAILED_SCRATCH")"',
        'LISTED=""',
        "h4 failed volumes",
        "h4: without the list",
    ),
    (
        "a failed name taken from the search",
        ROLLBACK,
        ' || { [ "$NAME" != "$FAILED_DATA" ] && [ "$NAME" != "$FAILED_SCRATCH" ]; }; then',
        "; then",
        "h4 failed volumes",
        "h4: a late name does not list aws_ebs_volume.data",
    ),
    (
        "a list that is written after the renames",
        ROLLBACK,
        FAILED_RECORD + FAILED_RENAMES,
        FAILED_RENAMES + FAILED_RECORD,
        "h4 failed volumes",
        "h4: a scratch volume is listed",
    ),
    (
        "a list that gets the same volume twice",
        ROLLBACK,
        'grep -Fxq "$volume" "$FAILED_LIST" 2> /dev/null || ',
        "",
        f"{ROLLBACK} | retag_host_data_failed_kms | right | right | none",
        f"I9 {ROLLBACK}",
    ),
    ("a failed volume listed twice", ROLLBACK, '$(without "$LISTED" "$SAVED")', "$LISTED", "full rollback", "a full rollback prints one deletion"),
    (
        "a list that cannot be read as an empty list",
        ROLLBACK,
        'text="$(cat "$FAILED_LIST")" || return 1',
        'text="$(cat "$FAILED_LIST")" || return 0',
        "h4 failed volumes",
        "h4: a list that cannot be read prints",
    ),
    (
        "a line for a volume that is gone",
        ROLLBACK,
        'if [ "$PLACE" = gone ] || { [ "$NAME"',
        'if { [ "$NAME"',
        "h4 failed volumes",
        "h4: a failed volume in deletion",
    ),
    (
        "a failed search that stops the finished way back",
        ROLLBACK,
        'if SAVED="$(saved_failed)"',
        'volumes_named "$FAILED_DATA,$FAILED_SCRATCH" > "$RECORD_DIR/volumes.txt"\nif SAVED="$(saved_failed)"',
        "h4 failed volumes",
        "h4: a failed search does not hide",
    ),
)


def mutant_checks() -> dict[str, bool]:
    """Each planted defect in a script must fail its named check first. That check passes on the delivered text. A setup that fails is no catch."""
    texts = delivered()

    def caught(mutant: tuple[str, str, str, str, str, str]) -> tuple[str, bool]:
        label, script, old, new, scene, check = mutant
        if texts[script].count(old) != 1:
            return f"swap mutant {label}: the planted text exists once in {script}", False
        if [holds for text, holds in sound[scene].items() if text.startswith(check)] != [True]:
            return f"swap mutant {label}: its check exists once in {scene} and passes on the delivered text: {check}", False
        results, _ = play(scene, {**texts, script: texts[script].replace(old, new)})
        first = next((text for text, holds in results.items() if not holds), "no failed check")
        return f"swap mutant {label} fails in {scene}: {check}" + ("" if first.startswith(check) else f", not {first[:300]}"), first.startswith(check)

    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        names = list(dict.fromkeys(mutant[4] for mutant in MUTANTS))
        sound = dict(zip(names, pool.map(lambda name: play(name, texts)[0], names), strict=True))
        return dict(pool.map(caught, MUTANTS))
