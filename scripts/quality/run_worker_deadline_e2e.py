"""E2E for the deadline and the admission queue of the workers of scripts/run_ci.sh (WV3-032): a worker that never ends is stopped with its session
and fails by name.

Run from the repository root: ``.venv/bin/python -m scripts.quality.run_worker_deadline_e2e``. Each case copies the real dispatcher,
scripts/quality/timing.sh, scripts/process.py (the session stop) and config/quality/ci_groups.json into a scratch folder (a new Git repository, no
worktree) with stand-in check groups and a stand-in Python launcher that answers the plan, so the dispatcher's own gates, parallel set, deadline wait
and exit trap run unchanged. One stand-in
worker never ends and starts a child that ignores TERM.
Cases: the run fails with the group's name and the deadline; the other worker keeps its result; no process of the stopped group is left (checked by
process ID); a worker that also ignores TERM is killed after the grace period; a single worker (the streaming path) fails the same way; the deadline
comes from ``worker_limits`` in the config when ``CI_WORKER_LIMIT_SECONDS`` is unset; a kind of worker without a limit stops the run before any
worker starts; workers that end in time pass; a stop of the dispatcher itself through ``run_command`` (the pre-push deadline) leaves no worker; a
worker that starts its program through ``scripts/process.py`` ``run_command`` (a nested launch: a new process group in the worker's session) leaves no
process at the worker deadline or at a stop of the dispatcher; and a worker is never stopped before its limit (the start is aligned late in a
wall-clock second, where whole-second timestamps fire up to a second early: a worker that ends 0.25 s before the limit passes and a worker that never
ends gets TERM only after its limit; a loaded machine can miss the case's setup, a launch in the middle of a wall-clock second and a start late in one, so a
missed setup repeats the case in a fresh sandbox, up to 3 attempts, and a case with no attempt that held the setup fails by name).
The review reproductions of fix round 4: a KILL of the dispatcher leaves no worker (the worker's leader stops its session), a worker that ends with a
background process left in its session leaves no process, and the exit trap ends within its bound when every listing stalls.
Fix round 6: a worker's leader stops a left descendant while the dispatcher is paused, an alarm of the exit trap's stop step leaves no stalled
lister or pipe holder, and a deadline stop that cannot be confirmed is named.
Fix round 7: the stop helper and the worker's leader (whose fallback no longer signals its own group) exit with status 70 when the session cannot be
listed, and the dispatcher keeps that status through its exit trap.
Planted defects run the cases against a changed copy of the dispatcher (no deadline, which is the plain wait; a stop of the direct process only; the
old whole-second comparison; a stop of the worker's process group without the rest of its session). Each counts as caught only when the named
check of its case is false and the case raised nothing.
The admission queue of ``run_items`` (the core budget): the queue cases use stand-in groups queue_a to queue_h, whose items record their start and end
in events.log of the stub folder (queue_item.py), and a stand-in ``ci_hooks`` for the hook items. They check that at most the budget of cores is in use at
once, that the worker with the most saved minutes starts first, that a worker with more cores than the budget runs alone and holds back those behind it,
that the deadline counts from admission, that a failed worker does not stall the queue, that the hosted budget is the CPU count (CI_CORE_BUDGET replaces it
and a bad value is refused), that a kind without cores stops the run, that hook_samples_combine starts only after every shard passed (and is reported as not
started after a failed one) and that a worker which follows itself fails by name.
Planted defects of the queue: no core budget, the shortest worker first, a deadline from the start of the run and a combining step that does not wait.
The records of a local run (scripts/quality/ci_run_records.py) and CI_RESUME: the resume cases run the dispatcher with the real record module (STUB_RECORDS
names its Python) in a committed sandbox. They check that a later run of the same commit reuses a worker that passed and names its run, that a failed or
stopped worker and a damaged record or evidence folder run the worker again, that the gates, the hook partitions and the combining steps always run again on
the kept evidence of the shards, and that a resumed run fails with the reason when the checkout is not clean or an input has another content: at the start of
the earlier run, at the start of the resumed run or at its end. An input that was changed and put back between the two runs does not count, and a link that
points to itself holds no run. They also check that a run refuses a folder that is not empty and reads only its own records, that a takeover that fails
leaves no evidence, that no gate or worker sees CI_RESUME, that a slow record or a slow takeover does not use up a deadline, that the end of a run signals no
process that is not its own and that no record holds a path. The inputs include the programs that a suite starts beside PYTHON_BIN, such as the interpreter of
.venv. The step that reads the inputs is an ordinary command before the gates (here the real record module with a stand-in for its first Git program): a
run goes on when it passes, fails by itself or runs past its limit (its alarm), and every other end of it ends the run before any gate (a signal, an error of
its own, a program that is not confirmed stopped: status 70). A TERM of the dispatcher leaves nothing of it. A signal ends a record command at any moment,
because the module catches none: a Git command that is reading then reads on and ends by itself, a record that was being written is not there, and a resumed
run whose takeover or whose last check was ended does not pass. The alarm also ends a command whose caller ignores it. A worker whose dispatcher died before
it started does not start.
Signals of the cases: every process of a case works in the folder of its sandbox. A case signals a process that it started directly, while that is not reaped,
or one that a listing made just before shows with a working folder in the sandbox (processes_in). A number in a file is never proof: when the listing does not
show it, the case fails and sends nothing. The end of a case kills every process that a listing shows, until two listings one after the other show none. A
listing that fails, is cut off or does not show this program is refused and made again. Two listings can still miss a chain of new parents (Sandbox.cleanup).
When no such pair ends within CLEANUP_SECONDS, no case fails: the program names what is left, starts no other case and ends with status 70. The scratch folder
is removed only after every case came to its end. Every other end keeps it, and the program prints its name, except when a signal such as TERM ends it at
once. A scratch folder whose path has a character that a listing shows in another form ends the program before any case.
RECORD_PLANTS plants defects in the record module.
The report goes to data/e2e/worker_deadline/<UTC>_<pid>/report.json with the revision and the SHA-256 of the files under test.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import signal
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

from scripts.process import SESSION_VARIABLE, UNCONFIRMED_EXIT_STATUS, LaunchesNotStopped, SubprocessError, TimeoutExpired, run_command, start
from scripts.quality import lock_env

ROOT = Path(__file__).resolve().parents[2]
PYTHON = str(ROOT / ".venv" / "bin" / "python")
WATCHED = (
    "scripts/run_ci.sh",
    "scripts/process.py",
    "scripts/command_flags.py",
    "scripts/quality/timing.sh",
    "scripts/quality/ci_run_records.py",
    "scripts/quality/case_shards.py",
    "scripts/quality/lock_env.py",
    "config/quality/ci_groups.json",
    "scripts/quality/run_worker_deadline_e2e.py",
)
LIMIT_SECONDS = 3
GRACE_SECONDS = 1
RUN_TIMEOUT_SECONDS = 20
# The checks of worker_is_not_stopped_before_its_limit that describe its setup (where the launch fell in a wall-clock second), not the dispatcher, and the
# number of fresh-sandbox attempts the case may use to get a setup that holds.
TIMING_PRECONDITIONS = ("launch_in_the_middle_of_a_second", "start_late_in_a_wall_clock_second")
TIMING_ATTEMPTS = 3
# The wall-clock fraction at which the stand-in plan is held in the first attempt, and the fraction of a second at which a launch is wanted (the middle of the
# window launch_in_the_middle_of_a_second accepts). A later attempt shifts the plan by the miss that the attempt before it measured, because the time from the
# plan to the launch depends on the machine.
PLAN_FRACTION = 0.55
TARGET_LAUNCH_FRACTION = 0.4
# Seconds the processes of a sandbox get to disappear at the end of its case.
CLEANUP_SECONDS = 20
# Linux shows the working folder of every process in its process table. Where there is none (macOS), lsof lists the folders.
PROC_TABLE = os.path.exists("/proc/self/cwd")
# Characters that lsof prints as they are. It prints some others in another form (a line break as two characters), so a folder with another one is refused.
PLAIN_PATH = re.compile(r"[A-Za-z0-9 ._/-]+")
# How long the record, the stop or the takeover of a worker takes in the cases of a slow one.
SLOW_STEP_SECONDS = 6
# The status of a record command that failed by itself (FAILED_STATUS of the record module).
RECORDS_FAILED = 69
# The status that a shell sees for a program that the alarm of the system ended.
RECORDS_LATE = 128 + signal.SIGALRM
# The stand-in Python launcher: the plan lists the groups of STUB_GROUPS, every other module succeeds, and -c code (the dispatcher's JSON reads) runs for real.
STUB_PYTHON = f"""#!/bin/bash
# The first worker starts late in a wall-clock second (STUB_ALIGN_FRACTION). It waits only
# inside the second in which it was launched and records the fraction of that second. A wait into the next second would start it a whole second after the
# dispatcher noted its start, and the dispatcher counts a worker's age in whole seconds from that note.
if [ -n "${{STUB_ALIGN_FRACTION:-}}" ] && [ "$1" = -I ] && [ "$2" = -c ] && [[ "$3" == *os.setsid* ]]; then
  if [ ! -e "$STUB_DIR/aligned" ]; then
    touch "$STUB_DIR/aligned"
    {PYTHON} -c "import sys, time
now = time.time()
open(sys.argv[1] + '/launch.json', 'w').write(str(now % 1))
time.sleep(max(0.0, float(sys.argv[2]) - now % 1))" "$STUB_DIR" "$STUB_ALIGN_FRACTION"
  fi
fi
# With the file hold_worker, the step of a worker records itself and waits until the file is gone, at most 60 s: a case ends the dispatcher meanwhile.
if [ -e "$STUB_DIR/hold_worker" ] && [ "$1" = -I ] && [[ "$*" == *ci_worker* ]]; then
  echo $$ >"$STUB_DIR/leader.pid"
  for ((tick = 0; tick < 600; tick++)); do [ -e "$STUB_DIR/hold_worker" ] || break; sleep 0.1; done
fi
# The resume cases have no Terraform lock file, so the provider cache fill has nothing to do.
if [ -n "${{STUB_RECORDS:-}}" ] && [ "$1" = -m ] && [ "$2" = scripts.infrastructure.provider_cache ]; then exit 0; fi
# The stop helper of the dispatcher takes SLOW_STEP_SECONDS longer when the file slow_stops is there.
if [ "$1" = -I ] && [[ "$3" == *signal.alarm* ]] && [ -e "$STUB_DIR/slow_stops" ]; then sleep {SLOW_STEP_SECONDS}; fi
if [ -n "${{CI_RESUME:-}}" ]; then echo "$*" >>"$STUB_DIR/resume_seen"; fi
if [ "$1" = -m ]; then
  if [ "$2" = scripts.quality.ci_groups ]; then
    # The dispatcher launches its workers about 0.75 to 0.9 s after this plan (measured on the Mac and on the hosted runner). Holding the plan until
    # STUB_PLAN_FRACTION of a wall-clock second puts that launch in the middle of the next second, away from its edges, where a worker that ends just
    # before its limit could be counted a second too old.
    if [ -n "${{STUB_PLAN_FRACTION:-}}" ] && [ ! -e "$STUB_DIR/planned" ]; then
      touch "$STUB_DIR/planned"
      {PYTHON} -c "import sys, time; time.sleep((float(sys.argv[1]) - time.time() % 1) % 1)" "$STUB_PLAN_FRACTION"
    fi
    for group in $STUB_GROUPS; do echo "run $group"; done
  fi
  # Only the resume cases have a record module (STUB_RECORDS): the record commands end at once in every other case.
  if [ "$2" = scripts.quality.ci_run_records ] && [ -n "${{STUB_RECORDS:-}}" ]; then
    if [ "$3" = start ]; then
      echo $$ >"$STUB_DIR/state_step.pid"
      # With the file hold_step the step waits here, at most 60 s. It starts no program for that, so a signal ends it at once.
      while [ -e "$STUB_DIR/hold_step" ] && ((SECONDS < 60)); do :; done
    fi
    if [ -e "$STUB_DIR/ignored_alarm" ]; then trap '' ALRM; fi
    if [ "$3" = end ] && [ -e "$STUB_DIR/slow_records" ]; then sleep {SLOW_STEP_SECONDS}; fi
    if [ "$3" = reuse ] && [ -e "$STUB_DIR/slow_takeover" ]; then sleep {SLOW_STEP_SECONDS}; fi
    exec "$STUB_RECORDS" "$@"
  fi
  case "$2" in
    scripts.infrastructure.* | scripts.lakehouse.*) if [ -n "${{STUB_RECORDS:-}}" ]; then exec {PYTHON} -B "$STUB_DIR/shard_item.py" "$2" "${{@:3}}"; fi ;;
  esac
  if [ "$2" = scripts.quality.ci_hooks ]; then exec {PYTHON} -B "$STUB_DIR/hook_item.py" "${{@:3}}"; fi
  exit 0
fi
exec {PYTHON} "$@"
"""
NEVER_ENDS = """#!/bin/bash
# A worker that never ends: it starts a child that ignores TERM; with STUB_IGNORE_TERM=1 it ignores TERM too.
if [ "${STUB_IGNORE_TERM:-0}" = 1 ]; then trap '' TERM; fi
echo $$ >"$STUB_DIR/worker.pid"
bash "$STUB_DIR/ignore_term.sh" &
while :; do sleep 1; done
"""
IGNORE_TERM = """#!/bin/bash
trap '' TERM
echo $$ >"$STUB_DIR/child.pid"
while :; do sleep 1; done
"""
QUICK = """#!/bin/bash
sleep 1
echo done >"$STUB_DIR/$1.done"
"""
# A queue item (queue_item.py <item>): it records "<item> start <time>" and "<item> end <time>" in events.log of the stub folder and reads its settings from
# files named for the item (seconds_<item>: how long it runs, default 1; exit_<item>: its exit status; never_ends_<item>: it never ends and records
# a beat_<item> file every 0.05 s, so the last beat shows how long the dispatcher let it live; removes_<item>: a file that it removes;
# writes_<item>: a file that it leaves changed; copies_<item>: a file and the place of its copy; pipes_<item>: a named pipe that it makes).
# It adds a line to resume_seen when it sees CI_RESUME, and writes run_folder_seen when it sees QUALITY_ARTIFACT_DIR.
QUEUE_ITEM = """import os, sys, time
folder, name = os.environ["STUB_DIR"], sys.argv[1]
def setting(kind, default):
    path = f"{folder}/{kind}_{name}"
    return open(path).read().strip() if os.path.exists(path) else default
def stamp(word):
    with open(f"{folder}/events.log", "a") as log:
        log.write(f"{name} {word} {time.time()!r}\\n")
stamp("start")
if "CI_RESUME" in os.environ:
    with open(f"{folder}/resume_seen", "a") as seen:
        seen.write(f"worker {name}\\n")
if "QUALITY_ARTIFACT_DIR" in os.environ:
    open(f"{folder}/run_folder_seen", "w").close()
if setting("writes", ""):
    with open(setting("writes", ""), "a") as file:
        file.write("changed\\n")
if setting("copies", ""):
    source, target = setting("copies", "").split()
    open(target, "wb").write(open(source, "rb").read())
if setting("pipes", ""):
    os.mkfifo(setting("pipes", ""))
if setting("removes", ""):
    os.unlink(setting("removes", ""))
if setting("never_ends", "0") == "1":
    while True:
        with open(f"{folder}/beat_{name}.new", "w") as beat:
            beat.write(repr(time.time()))
        os.replace(f"{folder}/beat_{name}.new", f"{folder}/beat_{name}")
        time.sleep(0.05)
time.sleep(float(setting("seconds", "1")))
stamp("end")
sys.exit(int(setting("exit", "0")))
"""
# The stand-in of ``python -m scripts.quality.ci_hooks``: it takes the name of the dispatcher's item (hook_samples_2, hook_samples_combine, hook_lock) and
# runs like a queue item.
HOOK_ITEM = """import os, sys
args = sys.argv[1:]
group = args[args.index("--group") + 1]
name = "hook_" + group
if "--shard" in args:
    name += "_" + args[args.index("--shard") + 1].split("/")[0]
elif "--combine" in args:
    name += "_combine"
sys.argv = ["queue_item.py", name]
exec(open(os.environ["STUB_DIR"] + "/queue_item.py").read())
"""
# The stand-in of ``ci_hooks`` in the resume cases: the samples shards and their combining step run like shard_item.py, every other partition like HOOK_ITEM.
HOOK_SHARD_ITEM = """import os, sys
group = sys.argv[sys.argv.index("--group") + 1]
if group == "samples":
    sys.argv[1:1] = ["samples"]
    exec(open(os.environ["STUB_DIR"] + "/shard_item.py").read())
sys.argv = ["queue_item.py", "hook_" + group]
exec(open(os.environ["STUB_DIR"] + "/queue_item.py").read())
"""
# The stand-in of a shard or a combining step of the resume cases: a shard writes evidence.txt with its run (ci_context) to its shard folder, a new line for
# each run of it, and a combining step fails unless every shard folder under its directory holds one line, of its own run (other_run, as the real combining
# steps check it). Both record their run like a queue item, as <suite>_<shard> or <suite>_combine.
SHARD_ITEM = """import json, os, pathlib, sys
sys.path.insert(0, os.getcwd())
from scripts.quality.case_shards import ci_context, other_run
args = sys.argv[1:]
def option(name):
    return args[args.index(name) + 1] if name in args else ""
folder = option("--output-directory") or option("--directory")
suite = option("--suite") or option("--group") or args[0].split(".")[-1].removeprefix("run_feature_").removesuffix("_e2e")
shard = option("--shard").split("/")[0]
if shard:
    folder = pathlib.Path(folder) if folder.endswith("shard_" + shard) else pathlib.Path(folder) / ("shard_" + shard)
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / "evidence.txt", "a") as evidence:
        evidence.write(json.dumps([suite, shard, ci_context()]) + "\\n")
elif option("--count"):
    for index in range(1, int(option("--count")) + 1):
        lines = (pathlib.Path(folder) / f"shard_{index}" / "evidence.txt").read_text().splitlines()
        if len(lines) != 1 or json.loads(lines[0])[:2] != [suite, str(index)]:
            sys.exit(f"shard {index} of {suite} has other evidence")
        problem = other_run(json.loads(lines[0])[2])
        if problem:
            sys.exit(f"shard {index} of {suite} {problem}")
sys.argv = ["queue_item.py", f"{suite}_{shard or ('combine' if option('--count') else 'check')}"]
exec(open(os.environ["STUB_DIR"] + "/queue_item.py").read())
"""
# A stand-in for the record module (STUB_RECORDS). Its start command prints an identity and ends with the status STUB_STATE_END. Its other commands pass.
STATE_END = """#!/bin/bash
if [ "$3" != start ]; then exit 0; fi
echo identity
exit "$STUB_STATE_END"
"""
# The real record module, but a TERM ends the command that the file ended_command of the stub folder names.
ENDED_COMMAND = f"""#!/bin/bash
if [ "$3" = "$(cat "$STUB_DIR/ended_command")" ]; then kill -TERM $$; fi
exec {PYTHON} "$@"
"""
# Git for the record module: it notes its arguments, and its first program of the state step waits as many seconds as the file git_seconds says.
SLOW_GIT = f"""#!/bin/bash
echo "$*" >>"$STUB_DIR/git_calls"
if [ "$*" = "ls-files -v -z" ]; then echo $$ >"$STUB_DIR/child.pid"; sleep "$(cat "$STUB_DIR/git_seconds")"; fi
exec {shutil.which("git")} "$@"
"""
# The ignored files that the orchestration checks write from uv.lock while they run.
PIN_FILE = lock_env.PIN_FILES["orchestration"]
UPGRADE_FILE = lock_env.UPGRADE_FILES["orchestration"]
# The synthetic check groups of the queue cases: each is one item that runs queue_item.py under its own name.
QUEUE_GROUPS = tuple(f"queue_{letter}" for letter in "abcdefgh")
# A worker that ends 0.25 s before the limit of LIMIT_SECONDS.
NEAR = f"""#!/bin/bash
sleep {LIMIT_SECONDS - 0.25}
echo done >"$STUB_DIR/$1.done"
"""
# A worker that starts never_ends.sh through the shared launcher (a nested process group) and records its own pid.
LAUNCHER = f"""#!/bin/bash
exec {PYTHON} -B -c '
import os, sys
sys.path.insert(0, sys.argv[1])
from scripts.process import run_command
open(sys.argv[2] + "/launcher.pid", "w").write(str(os.getpid()))
run_command("bash", [sys.argv[2] + "/never_ends.sh"], timeout=600)
' {ROOT} "$STUB_DIR"
"""
# The launcher worker, which first removes every registry that the old launcher named in PROCESS_GROUP_REGISTRIES (the review reproduction).
HIDING_LAUNCHER = LAUNCHER.replace(
    "from scripts.process import run_command\n",
    "from scripts.process import run_command\n"
    'for path in [path for path in os.environ.get("PROCESS_GROUP_REGISTRIES", "").split(":") if path]:\n'
    "    os.path.exists(path) and os.unlink(path)\n",
)
# A worker that never ends and records every 0.05 s how long it has run (monotonic) and at which wall-clock fraction it started. The dispatcher stops a worker's
# session by freezing its members and killing them, with no TERM, so the last record shows how long the worker lived: it was frozen within 0.05 s of it.
ALIVE_TIME = f"""#!/bin/bash
exec {PYTHON} -B -c '
import json, os, sys, time
started, fraction = time.monotonic(), time.time() % 1
path = sys.argv[1] + "/alive.json"
open(sys.argv[1] + "/worker.pid", "w").write(str(os.getpid()))
while True:
    open(path + ".new", "w").write(json.dumps({{"elapsed": time.monotonic() - started, "start_fraction": fraction}}))
    os.replace(path + ".new", path)
    time.sleep(0.05)
' "$STUB_DIR"
"""
# A worker that leaves a descendant in its session with closed output and ends at once with success (the review reproduction).
BACKGROUND = """#!/bin/bash
sleep 60 </dev/null >/dev/null 2>&1 &
echo $! >"$STUB_DIR/orphan.pid"
"""
# A worker that leaves a descendant in its session, then waits for the file "release" and ends with success (fix round 6: the worker's leader must stop the
# rest of its session before it exits, also while the dispatcher cannot act).
LINGERING = """#!/bin/bash
sleep 60 </dev/null >/dev/null 2>&1 &
echo $! >"$STUB_DIR/orphan.pid"
while [ ! -e "$STUB_DIR/release" ]; do sleep 0.1; done
"""
# A stand-in ps that never ends and keeps a record of every stalled listing (lister, then its holder, one pid per line in listers.txt).
LOGGING_STALLED_PS = """#!/bin/bash
echo $$ >>"$STUB_DIR/listers.txt"
sleep 60 &
echo $! >>"$STUB_DIR/listers.txt"
wait
"""
# A stand-in ps that never ends: it records itself and a child that holds its pipes (the review reproduction of a stalled listing).
STALLED_PS = """#!/bin/bash
echo $$ >"$STUB_DIR/lister.pid"
sleep 60 &
echo $! >"$STUB_DIR/lister_child.pid"
wait
"""
# Appended to the sandbox copy of scripts/process.py: the process table is off, so ``ps`` is the session listing.
PS_ONLY = '\nPROC_ROOT = "/missing-review-proc-root"\n'
# Also the session lister does not exist, so every listing fails (the fix round 7 reproductions).
MISSING_LISTER = '\nSESSION_LISTING = ("/missing-review-lister",)' + PS_ONLY
# A worker command (argv: the stub folder) that leaves a member in a group of its own, ignoring TERM with output closed, and ends once the member is recorded.
LEFT_MEMBER = """
import os, signal, sys, time
folder = sys.argv[1]
open(os.path.join(folder, 'worker.pid'), 'w').write(str(os.getpid()))
if os.fork() == 0:
    os.setpgid(0, 0)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    null = os.open(os.devnull, os.O_RDWR)
    for descriptor in (0, 1, 2):
        os.dup2(null, descriptor)
    open(os.path.join(folder, 'orphan.pid'), 'w').write(str(os.getpid()))
    time.sleep(90)
    os._exit(0)
end = time.monotonic() + 5
while not os.path.exists(os.path.join(folder, 'orphan.pid')) and time.monotonic() < end:
    time.sleep(0.01)
"""
# Seconds a worker may outlive the death of its dispatcher: the leader's poll, the grace period, the 5 s confirmation and slack for a loaded machine.
WATCHDOG_BOUND_SECONDS = 0.5 + GRACE_SECONDS + 5 + 3
# Seconds the exit trap may take when the listing stalls: one 5 s listing, the 5 s confirmation of the fallback group stop and slack.
TRAP_BOUND_SECONDS = 5 + 5 + 4
# The body files of the stand-in groups; STUB_PYTHON_LINT picks the script the first group runs.
GROUP_BODIES = {
    "launcher": f'launcher_e2e() {{ {PYTHON} -B "$STUB_DIR/queue_item.py" "launcher_shard_${{LAUNCHER_SHARD%%/*}}"; }}\n',
    **{name: f'{name}() {{ timed "stub: {name}" {PYTHON} -B "$STUB_DIR/queue_item.py" {name}; }}\n' for name in QUEUE_GROUPS},
    "python_lint": 'python_lint() { timed "stub: python_lint" bash "$STUB_DIR/$STUB_PYTHON_LINT.sh" python_lint; }\n',
    "orchestration_checks": (
        'orchestration_checks() { timed "stub: orchestration_checks" bash "$STUB_DIR/${STUB_ORCHESTRATION:-quick}.sh" orchestration_checks; }\n'
    ),
}


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def started_at(pid: int) -> int:
    """When a process started, in clock ticks since the start of the machine, as the process table of Linux shows it to every user."""
    return int(Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace").rpartition(")")[2].split()[19])


def kernel_path(folder: Path) -> Path:
    """The path of a folder as the kernel spells it, which is how a listing shows it: without links and with the capitals of the disk."""
    with contextlib.chdir(folder):
        return Path.cwd()


def processes_in(folder: Path, seconds: float = CLEANUP_SECONDS) -> dict[int, str]:
    """The processes of this user whose working folder is ``folder`` or a folder below it, each with that folder. A listing that is cut off is refused
    (ValueError): it shows this program and, for lsof, it ends with status 0 within ``seconds`` and holds nothing but whole records. Linux has no limit here.
    One listing can miss a process: a child that started after the table was read, when its parent ended before its own folder was read."""
    root, record = str(kernel_path(folder)), r"p(\d+)\nfcwd\nn([^\n]*)\n"
    if not PLAIN_PATH.fullmatch(root):
        raise ValueError(f"the listing is refused: the folder {root!r} has a character that a listing shows in another form")
    found: dict[int, str] = {}
    if PROC_TABLE:
        for entry in filter(str.isdigit, os.listdir("/proc")):
            try:
                found[int(entry)] = os.readlink(f"/proc/{entry}/cwd")
            except (FileNotFoundError, ProcessLookupError):
                continue
            except PermissionError as error:
                # The folder of another user's process cannot be read, nor that of a process that protects itself, such as an SSH agent. One of this user
                # makes the listing partial, except when it is older than this program: no case started it.
                with contextlib.suppress(FileNotFoundError, ProcessLookupError):
                    if os.stat(f"/proc/{entry}").st_uid == os.getuid() and started_at(int(entry)) >= started_at(os.getpid()):
                        raise ValueError(f"the listing is refused: the working folder of the process {entry} of this user cannot be read") from error
    else:
        listing = run_command("lsof", ["-a", "-u", str(os.getuid()), "-d", "cwd", "-Fpn"], timeout=seconds, errors="replace")
        # The manual of lsof gives status 1 to every error, so a listing with that status may be cut off.
        if listing.returncode != 0 or not re.fullmatch(f"(?:{record})*", listing.stdout):
            raise ValueError(f"the listing is refused: lsof ended with status {listing.returncode}, or its output is not made of whole records")
        found = {int(pid): name for pid, name in re.findall(record, listing.stdout)}
    if os.getpid() not in found:
        raise ValueError("the listing is refused: it does not show this program")
    return {pid: name for pid, name in found.items() if Path(name).is_relative_to(root)}


class Sandbox:
    """A scratch repository that holds the real dispatcher and stand-in groups; the stand-in processes are killed at the end of the case."""

    # A planted defect sets this to a changed copy of the dispatcher; every sandbox then holds that copy instead of the real file.
    dispatcher_override: str | None = None
    # The same for the record module scripts/quality/ci_run_records.py.
    records_override: str | None = None

    def __init__(self, base: Path, name: str, config: dict[str, Any] | None = None, durations: dict[str, float] | None = None) -> None:
        dispatcher = Sandbox.dispatcher_override
        self.root = base / name
        self.stub = self.root / "stub"
        self.runs = self.root / "out"
        for folder in (
            "scripts/quality",
            "scripts/infrastructure",
            "scripts/ci/groups",
            "config/quality",
            ".tools/markdownlint-cli2/node_modules/.bin",
            "stub",
            "out",
            "bin",
        ):
            (self.root / folder).mkdir(parents=True)
        (self.root / "scripts/run_ci.sh").write_text(
            dispatcher if dispatcher is not None else (ROOT / "scripts/run_ci.sh").read_text(encoding="utf-8"), encoding="utf-8"
        )
        shutil.copy2(ROOT / "scripts/quality/timing.sh", self.root / "scripts/quality/timing.sh")
        shutil.copy2(ROOT / "scripts/process.py", self.root / "scripts/process.py")
        (self.root / "scripts/infrastructure/placeholder.sh").write_text("# empty\n", encoding="utf-8")
        for group, body in GROUP_BODIES.items():
            (self.root / f"scripts/ci/groups/{group}.sh").write_text(body, encoding="utf-8")
        document = config if config is not None else json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))
        (self.root / "config/quality/ci_groups.json").write_text(json.dumps(document), encoding="utf-8")
        saved = json.loads((ROOT / "config/quality/job_durations.json").read_text(encoding="utf-8"))
        saved["jobs"] += [{"job": job, "measured_minutes": minutes, "timeout_minutes": 5, "basis": "stand-in"} for job, minutes in (durations or {}).items()]
        (self.root / "config/quality/job_durations.json").write_text(json.dumps(saved), encoding="utf-8")
        (self.root / "config/data_paths.json").write_text('{"moved": []}\n', encoding="utf-8")
        for path, text in (
            ("bin_python", STUB_PYTHON),
            (".tools/markdownlint-cli2/node_modules/.bin/markdownlint-cli2", "#!/bin/bash\nexit 0\n"),
            ("stub/never_ends.sh", NEVER_ENDS),
            ("stub/ignore_term.sh", IGNORE_TERM),
            ("stub/quick.sh", QUICK),
            ("stub/queue_item.py", QUEUE_ITEM),
            ("stub/hook_item.py", HOOK_ITEM),
            ("stub/shard_item.py", SHARD_ITEM),
            ("stub/near.sh", NEAR),
            ("stub/launcher.sh", LAUNCHER),
            ("stub/hiding_launcher.sh", HIDING_LAUNCHER),
            ("stub/alive_time.sh", ALIVE_TIME),
            ("stub/background.sh", BACKGROUND),
            ("stub/lingering.sh", LINGERING),
            ("bin/ps", STALLED_PS),
        ):
            (self.root / path).write_text(text, encoding="utf-8")
            (self.root / path).chmod(0o755)

    def environment(self, groups: str, extra: dict[str, str]) -> dict[str, str]:
        # A full CI run hands its own shard settings down, which would change what the sandbox's run starts.
        outer = ("ACQUISITION_", "CI_", "FEATURE_", "GIT_", "GITHUB_", "LAUNCHER_", "POLICY_", "SECRET_METADATA", "STUB_")
        base = {key: value for key, value in os.environ.items() if not key.startswith(outer)}
        return {
            **base,
            "PYTHON_BIN": str(self.root / "bin_python"),
            "STUB_GROUPS": groups,
            "STUB_DIR": str(self.stub),
            "STUB_PYTHON_LINT": "never_ends",
            "CI_PART": "core",
            "CI_SCOPE": "full",
            "GITHUB_STEP_SUMMARY": str(self.runs / "summary.md"),
            "E2E_ARTIFACT_DIR": str(self.runs / "e2e"),
            "QUALITY_ARTIFACT_DIR": str(self.runs / "quality"),
            "CI_WORKER_GRACE_SECONDS": str(GRACE_SECONDS),
            **extra,
        }

    def run(self, groups: str = "python_lint orchestration_checks", timeout: float = RUN_TIMEOUT_SECONDS, **extra: str) -> dict[str, Any]:
        started = time.monotonic()
        result: dict[str, Any] = {"timed_out": False, "exit": None, "text": ""}
        try:
            done = run_command("/bin/bash", ["scripts/run_ci.sh"], cwd=self.root, env=self.environment(groups, extra), timeout=timeout)
            result.update(exit=done.returncode, text=done.stdout + done.stderr)
        except TimeoutExpired as expired:
            result["timed_out"] = True
            result["text"] = str(expired)
        result["seconds"] = round(time.monotonic() - started, 1)
        return result

    def keep_records(self) -> None:
        """Set the sandbox up for the resume cases: the real record module, the inputs it reads and one commit of every file, with the outputs in data/."""
        records = ROOT / "scripts/quality/ci_run_records.py"
        text = Sandbox.records_override if Sandbox.records_override is not None else records.read_text(encoding="utf-8")
        (self.root / "scripts/quality/ci_run_records.py").write_text(text, encoding="utf-8")
        for module in ("scripts/command_flags.py", "scripts/quality/case_shards.py", "scripts/quality/lock_env.py"):
            shutil.copy2(ROOT / module, self.root / module)
        shutil.copy2(ROOT / "config/quality/env_names.json", self.root / "config/quality/env_names.json")
        (self.root / ".gitignore").write_text(f"/data/\n__pycache__/\n/.env\n/{PIN_FILE}\n/{UPGRADE_FILE}\n", encoding="utf-8")
        (self.root / "data").mkdir()
        self.stub = self.stub.rename(self.root / "data/stub")
        self.runs = self.runs.rename(self.root / "data/out")
        (self.root / "notes.txt").write_text("first\n", encoding="utf-8")
        self.commit()

    def commit(self) -> None:
        run_command("git", ["add", "-A"], cwd=self.root, check=True)
        identity = ["-c", "user.name=Stand-in", "-c", "user.email=stand-in@example.com", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null"]
        run_command("git", [*identity, "commit", "-q", "-m", "stand-in"], cwd=self.root, check=True)

    def record(self, run: str, worker: str) -> dict[str, Any]:
        """The record of a worker in the run folder data/out/<run>, or an empty one."""
        path = self.runs / run / "workers" / f"{worker}.json"
        return dict(json.loads(path.read_text(encoding="utf-8"))) if path.exists() else {}

    def record_settings(self, name: str, **extra: str) -> dict[str, str]:
        return {"STUB_RECORDS": PYTHON, "QUALITY_ARTIFACT_DIR": str(self.runs / name), "CI_WORKER_LIMIT_SECONDS": "60", **extra}

    def recorded_run(self, name: str, groups: str, resume: str = "", **extra: str) -> dict[str, Any]:
        """A run with records in the run folder data/out/<name>, resumed from data/out/<resume> when it is named; ``ran`` lists the items that it started."""
        log = self.stub / "events.log"
        log.unlink(missing_ok=True)
        settings = self.record_settings(name, **extra)
        if resume:
            settings["CI_RESUME"] = str(self.runs / resume)
        run = self.run(groups=groups, timeout=150, **settings)
        run["ran"] = sorted(queue_spans(self))
        report = self.runs / name / "run.json"
        run["report"] = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
        return run

    def pid(self, name: str) -> int | None:
        file = self.stub / f"{name}.pid"
        return int(file.read_text().strip()) if file.exists() and file.read_text().strip() else None

    def gone(self, name: str) -> bool:
        pid = self.pid(name)
        return pid is not None and not alive(pid)

    def cleanup(self) -> None:
        """Kill every process that works in the sandbox, until two listings one after the other show none, both made after the last kill. A refused listing is
        made again. What stays possible is a chain of new parents: a process is missed when, in both listings, its parent started it after the table was read
        and ended before its own folder was read. A listing that ends after CLEANUP_SECONDS confirms nothing. The cleanup is then not confirmed
        (LaunchesNotStopped), which no case catches: the program ends and keeps its scratch folder."""
        end = time.monotonic() + CLEANUP_SECONDS
        empty = 0
        left: dict[int, str] = {}
        failed: dict[str, str] = {}
        while (seconds := end - time.monotonic()) > 0:
            try:
                left = processes_in(self.root, seconds)
            except (OSError, ValueError, SubprocessError) as error:
                failed[type(error).__name__] = str(error)
                empty = 0
            else:
                for pid in left:
                    with contextlib.suppress(ProcessLookupError, PermissionError):
                        os.kill(pid, signal.SIGKILL)
                empty = 0 if left else empty + 1
                if empty == 2 and time.monotonic() < end:
                    return
            time.sleep(0.05)
        named = ", ".join(f"{pid} in {folder}" for pid, folder in sorted(left.items())) or "none"
        text = f"The cleanup of {self.root} is not confirmed after {CLEANUP_SECONDS} s. Processes in the last whole listing: {named}."
        raise LaunchesNotStopped(f"{text} Listings that failed: {'; '.join(failed.values()) or 'none'}.", left)


def case(
    name: str,
    base: Path,
    body: Callable[[Sandbox], dict[str, bool | str | float]],
    config: dict[str, Any] | None = None,
    durations: dict[str, float] | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    try:
        sandbox = Sandbox(base, name, config, durations)
        try:
            run_command("git", ["init", "-q"], cwd=sandbox.root, check=True)
            checks = body(sandbox)
        finally:
            sandbox.cleanup()
    except (OSError, ValueError, KeyError, TypeError, AttributeError, SubprocessError) as error:
        checks = {"raised": f"{type(error).__name__}: {error}"}
    flags = {key: value for key, value in checks.items() if isinstance(value, bool)}
    return {
        "case": name,
        "passed": bool(flags) and all(flags.values()) and "raised" not in checks,
        "seconds": round(time.monotonic() - started, 1),
        "checks": checks,
    }


def stopped_checks(sandbox: Sandbox, run: dict[str, Any], failed_line: str) -> dict[str, bool | str | float]:
    text = run["text"]
    return {
        "run_did_not_hang": not run["timed_out"],
        "exit_nonzero": run["exit"] not in (None, 0),
        "failure_line_names_the_group": f"Local CI failed in: {failed_line}" in text,
        "deadline_message_names_the_group_and_limit": f"(check group python_lint) ran past its deadline of {LIMIT_SECONDS} s" in text,
        "stop_confirmed": "Stopped: no process of the session" in text,
        "worker_gone": sandbox.gone("worker"),
        "child_that_ignores_term_gone": sandbox.gone("child"),
        "no_pass_line": "All local CI checks passed" not in text,
        "seconds": run["seconds"],
    }


def never_ends_two_workers(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            **stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)"),
            "other_worker_finished": (sandbox.stub / "orchestration_checks.done").exists(),
            "other_worker_not_named_failed": "orchestration_checks (deadline" not in run["text"]
            and "Local CI failed in: orchestration_checks" not in run["text"],
            "log_of_the_stopped_worker_is_printed": "== python_lint ==" in run["text"],
        }

    return case("worker_that_never_ends_fails_with_the_group_name", base, body)


def term_ignoring_worker(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS), STUB_IGNORE_TERM="1")
        # The worker and its child ignore TERM, so they are gone only if KILL followed the grace period.
        return stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)")

    return case("worker_that_ignores_term_is_killed_after_the_grace_period", base, body)


def single_worker(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(groups="python_lint", CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)")

    return case("single_streaming_worker_that_never_ends_fails", base, body)


def limit_from_config(base: Path) -> dict[str, Any]:
    document = json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))
    document["worker_limits"]["python_lint"]["minutes"] = LIMIT_SECONDS / 60

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run()
        return stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)")

    return case("deadline_comes_from_the_recorded_job_limit", base, body, config=document)


def missing_limit(base: Path) -> dict[str, Any]:
    document = json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))
    del document["worker_limits"]["python_lint"]

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            "run_did_not_hang": not run["timed_out"],
            "exit_nonzero": run["exit"] not in (None, 0),
            "names_the_worker": "The worker python_lint has no limit" in run["text"],
            "no_worker_started": not (sandbox.stub / "orchestration_checks.done").exists() and sandbox.pid("worker") is None,
        }

    return case("worker_without_a_limit_stops_the_run_before_any_worker", base, body, config=document)


def workers_in_time(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(STUB_PYTHON_LINT="quick", CI_WORKER_LIMIT_SECONDS="60")
        return {
            "exit_zero": run["exit"] == 0,
            "pass_line": "All local CI checks passed" in run["text"],
            "no_deadline_message": "ran past its deadline" not in run["text"],
            "both_workers_finished": (sandbox.stub / "python_lint.done").exists() and (sandbox.stub / "orchestration_checks.done").exists(),
            "seconds": run["seconds"],
        }

    return case("workers_that_end_in_time_pass", base, body)


def worker_failure_keeps_its_name(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        (sandbox.root / "stub/quick.sh").write_text("#!/bin/bash\nexit 3\n", encoding="utf-8")
        run = sandbox.run(STUB_PYTHON_LINT="quick", CI_WORKER_LIMIT_SECONDS="60")
        return {
            "exit_nonzero": run["exit"] not in (None, 0),
            "both_named": "Local CI failed in: python_lint orchestration_checks" in run["text"],
            "no_deadline_message": "ran past its deadline" not in run["text"],
        }

    return case("worker_that_fails_keeps_its_name", base, body)


def dispatcher_stop(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(timeout=8, CI_WORKER_LIMIT_SECONDS="600")
        return {
            "outer_deadline_fired": run["timed_out"],
            "workers_had_started": sandbox.pid("worker") is not None and sandbox.pid("child") is not None,
            "worker_gone": sandbox.gone("worker"),
            "child_that_ignores_term_gone": sandbox.gone("child"),
            "seconds": run["seconds"],
        }

    return case("stop_of_the_dispatcher_leaves_no_worker", base, body)


def launcher_worker(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(STUB_PYTHON_LINT="launcher", CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            **stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)"),
            "launcher_started_the_nested_group": sandbox.pid("launcher") is not None and sandbox.pid("worker") is not None,
            "launcher_gone": sandbox.gone("launcher"),
        }

    return case("worker_using_the_launcher_leaves_no_nested_group", base, body)


def hiding_launcher_worker(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(STUB_PYTHON_LINT="hiding_launcher", CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            **stopped_checks(sandbox, run, f"python_lint (deadline {LIMIT_SECONDS} s)"),
            "launcher_started_the_nested_group": sandbox.pid("launcher") is not None and sandbox.pid("worker") is not None,
            "nested_worker_gone": sandbox.gone("worker"),
        }

    return case("worker_that_removes_the_old_registry_leaves_no_process", base, body)


def launcher_worker_dispatcher_stop(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(timeout=8, STUB_PYTHON_LINT="launcher", CI_WORKER_LIMIT_SECONDS="600")
        return {
            "outer_deadline_fired": run["timed_out"],
            "workers_had_started": sandbox.pid("launcher") is not None and sandbox.pid("worker") is not None and sandbox.pid("child") is not None,
            "launcher_gone": sandbox.gone("launcher"),
            "nested_worker_gone": sandbox.gone("worker"),
            "child_that_ignores_term_gone": sandbox.gone("child"),
            "seconds": run["seconds"],
        }

    return case("stop_of_the_dispatcher_leaves_no_nested_group", base, body)


def wait_for_pids(sandbox: Sandbox, names: tuple[str, ...], seconds: float = 20.0) -> bool:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if all(sandbox.pid(name) is not None for name in names):
            return True
        time.sleep(0.05)
    return False


def all_gone_within(sandbox: Sandbox, names: tuple[str, ...], seconds: float) -> float | None:
    """Seconds until every named process has ended, or None when one is still alive after ``seconds``."""
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        if all(sandbox.gone(name) for name in names):
            return round(time.monotonic() - started, 2)
        time.sleep(0.1)
    return None


def stop_dispatcher(dispatcher: Any) -> None:
    """Kill the group of a dispatcher or another process that a case started directly, and reap it. Its number can belong to another process once it is reaped,
    so nothing is sent then: the cleanup of the sandbox stops what it left."""
    if dispatcher.returncode is None:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(dispatcher.pid, signal.SIGKILL)
    for pipe in (dispatcher.stdout, dispatcher.stderr):
        if pipe is not None:
            pipe.close()
    with contextlib.suppress(TimeoutExpired):
        dispatcher.wait(timeout=5)


def killed_dispatcher(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The review reproduction: the dispatcher dies by KILL, so its exit trap never runs; the worker's session must still stop.
        environment = sandbox.environment("python_lint", {"STUB_PYTHON_LINT": "launcher", "CI_WORKER_LIMIT_SECONDS": "600"})
        dispatcher = start(["/bin/bash", "scripts/run_ci.sh"], sandbox.root, environment, new_session=True)
        try:
            started = wait_for_pids(sandbox, ("launcher", "worker", "child"))
            os.kill(dispatcher.pid, signal.SIGKILL)
            dispatcher.wait(timeout=5)
            seconds = all_gone_within(sandbox, ("launcher", "worker", "child"), WATCHDOG_BOUND_SECONDS)
        finally:
            stop_dispatcher(dispatcher)
        return {
            "workers_had_started": started,
            "dispatcher_killed": dispatcher.returncode == -signal.SIGKILL,
            "worker_session_gone_within_the_bound": seconds is not None,
            "seconds_after_the_kill": -1.0 if seconds is None else seconds,
        }

    return case("killed_dispatcher_leaves_no_worker", base, body)


def dispatcher_dies_before_the_worker_starts(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The dispatcher dies by KILL while the step of its worker starts, so the step finds another parent than the dispatcher.
        hold, launches = sandbox.stub / "hold_worker", sandbox.root / "scripts/process.py"
        hold.touch()
        # The step stops its own session 3 s late here, so a worker that it started in spite of the dead dispatcher has the time to record itself.
        late = "\n_stop = stop_sessions\n\n\ndef stop_sessions(*arguments, **names):\n    time.sleep(3)\n    return _stop(*arguments, **names)\n"
        launches.write_text(launches.read_text(encoding="utf-8") + late, encoding="utf-8")
        environment = sandbox.environment("python_lint", {"CI_WORKER_LIMIT_SECONDS": "600"})
        dispatcher = start(["/bin/bash", "scripts/run_ci.sh"], sandbox.root, environment, new_session=True)
        try:
            held = wait_for_pids(sandbox, ("leader",))
            os.kill(dispatcher.pid, signal.SIGKILL)
            dispatcher.wait(timeout=5)
            hold.unlink()
            seconds = all_gone_within(sandbox, ("leader",), WATCHDOG_BOUND_SECONDS)
        finally:
            stop_dispatcher(dispatcher)
        return {
            "the_step_was_held_until_the_dispatcher_had_died": held and dispatcher.returncode == -signal.SIGKILL,
            "the_step_ended_within_the_bound": seconds is not None,
            "the_worker_never_started": sandbox.pid("worker") is None,
            "seconds_after_the_kill": -1.0 if seconds is None else seconds,
        }

    return case("worker_does_not_start_after_the_death_of_its_dispatcher", base, body)


def completed_worker(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(groups="python_lint", STUB_PYTHON_LINT="background", CI_WORKER_LIMIT_SECONDS="60")
        return {
            "run_did_not_hang": not run["timed_out"],
            "exit_zero": run["exit"] == 0,
            "pass_line": "All local CI checks passed" in run["text"],
            "descendant_started": sandbox.pid("orphan") is not None,
            "descendant_gone_when_the_run_returns": sandbox.gone("orphan"),
            "seconds": run["seconds"],
        }

    return case("completed_worker_leaves_no_descendant", base, body)


def listing_from_ps_only(sandbox: Sandbox) -> None:
    """Make ``ps`` the session listing of the sandbox: on Linux the listing reads the process table, so a case with a stalled ``ps`` turns the table off."""
    path = sandbox.root / "scripts/process.py"
    path.write_text(path.read_text(encoding="utf-8") + PS_ONLY, encoding="utf-8")


def trap_with_stalled_listing(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The review reproduction: TERM to the dispatcher while every listing stalls; the exit trap must still end within its bound.
        listing_from_ps_only(sandbox)
        path = f"{sandbox.root / 'bin'}{os.pathsep}{os.environ['PATH']}"
        environment = sandbox.environment("python_lint", {"CI_WORKER_LIMIT_SECONDS": "600", "PATH": path})
        dispatcher = start(["/bin/bash", "scripts/run_ci.sh"], sandbox.root, environment, new_session=True)
        try:
            started = wait_for_pids(sandbox, ("worker", "child"))
            began = time.monotonic()
            os.kill(dispatcher.pid, signal.SIGTERM)
            with contextlib.suppress(TimeoutExpired):
                dispatcher.wait(timeout=TRAP_BOUND_SECONDS)
            seconds = round(time.monotonic() - began, 2)
            exited = dispatcher.returncode is not None
            listing_stalled = sandbox.pid("lister") is not None
            workers_gone = all_gone_within(sandbox, ("worker", "child"), 2) is not None
        finally:
            stop_dispatcher(dispatcher)
        return {
            "workers_had_started": started,
            "listing_stalled": listing_stalled,
            "dispatcher_exited_within_the_bound": exited,
            "exit_nonzero": exited and dispatcher.returncode not in (None, 0),
            "worker_and_child_gone": workers_gone,
            "seconds_after_term": seconds,
        }

    return case("exit_trap_with_a_stalled_listing_is_bounded", base, body)


def ended_worker_leader(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # Residual 1 (accepted limit A1): the worker ends with a descendant in its session while the dispatcher cannot act (it is paused). The worker's leader
        # must stop and confirm the rest of its session before it exits, so the descendant is gone with the dispatcher still paused.
        environment = sandbox.environment("python_lint", {"STUB_PYTHON_LINT": "lingering", "CI_WORKER_LIMIT_SECONDS": "600"})
        dispatcher = start(["/bin/bash", "scripts/run_ci.sh"], sandbox.root, environment, new_session=True)
        paused = False
        try:
            started = wait_for_pids(sandbox, ("orphan",))
            os.kill(dispatcher.pid, signal.SIGSTOP)
            paused = True
            (sandbox.stub / "release").write_text("go")
            seconds = all_gone_within(sandbox, ("orphan",), 8)
            gone_while_paused = seconds is not None
            os.kill(dispatcher.pid, signal.SIGCONT)
            paused = False
            with contextlib.suppress(TimeoutExpired):
                dispatcher.wait(timeout=15)
        finally:
            if paused:
                os.kill(dispatcher.pid, signal.SIGCONT)
            stop_dispatcher(dispatcher)
        return {
            "descendant_started": started,
            "descendant_gone_while_the_dispatcher_is_paused": gone_while_paused,
            "run_passed_after_the_dispatcher_resumed": dispatcher.returncode == 0,
            "seconds_until_the_descendant_was_gone": -1.0 if seconds is None else seconds,
        }

    return case("ended_worker_session_is_stopped_before_the_leader_exits", base, body)


def alarm_expiry(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # Residual 2 (accepted limit A2): the exit trap's stop helper is ended by its alarm while its lister is stalled. The sandbox copy of the dispatcher
        # gets an alarm of the grace period alone (2 s) instead of 27 s, so the case takes seconds; the code under test is otherwise the real file.
        script = sandbox.root / "scripts/run_ci.sh"
        text = script.read_text(encoding="utf-8")
        if "+ 25)" not in text:
            return {"alarm_text_found": False}
        script.write_text(text.replace("+ 25)", "+ 0)"), encoding="utf-8")
        (sandbox.root / "bin/ps").write_text(LOGGING_STALLED_PS, encoding="utf-8")
        listing_from_ps_only(sandbox)
        path = f"{sandbox.root / 'bin'}{os.pathsep}{os.environ['PATH']}"
        environment = sandbox.environment("python_lint", {"CI_WORKER_LIMIT_SECONDS": "600", "PATH": path})
        dispatcher = start(["/bin/bash", "scripts/run_ci.sh"], sandbox.root, environment, new_session=True)
        listers = sandbox.stub / "listers.txt"
        try:
            started = wait_for_pids(sandbox, ("worker", "child"))
            os.kill(dispatcher.pid, signal.SIGTERM)
            end = time.monotonic() + 10
            while time.monotonic() < end and (not listers.exists() or len(listers.read_text().split()) < 2):
                time.sleep(0.05)
            first = [int(field) for field in listers.read_text().split()[:2]] if listers.exists() else []
            # The helper's alarm fires 2 s after its start; the lister and the process that holds its pipes must be gone a few seconds later.
            end = time.monotonic() + 8
            while time.monotonic() < end and any(alive(pid) for pid in first):
                time.sleep(0.1)
            lister_gone = bool(first) and not alive(first[0])
            holder_gone = len(first) == 2 and not alive(first[1])
            with contextlib.suppress(TimeoutExpired):
                dispatcher.wait(timeout=TRAP_BOUND_SECONDS)
        finally:
            stop_dispatcher(dispatcher)
        return {
            "workers_had_started": started,
            "stop_helper_listing_stalled": len(first) == 2,
            "stalled_lister_gone_after_the_alarm": lister_gone,
            "process_holding_its_pipes_gone_after_the_alarm": holder_gone,
        }

    return case("alarm_expiry_leaves_no_lister_or_holder", base, body)


def missing_lister_files(sandbox: Sandbox) -> None:
    """Make every session listing of the sandbox copy of scripts/process.py fail: the lister is not on PATH."""
    path = sandbox.root / "scripts/process.py"
    path.write_text(path.read_text(encoding="utf-8") + MISSING_LISTER, encoding="utf-8")


def sandbox_function(sandbox: Sandbox, pattern: str) -> str:
    """The text a pattern selects in the sandbox copy of the dispatcher (the planted copy in a plant run)."""
    match = re.search(pattern, (sandbox.root / "scripts/run_ci.sh").read_text(encoding="utf-8"), re.MULTILINE | re.DOTALL)
    if match is None:
        raise ValueError(f"the dispatcher has no text for {pattern}")
    return match.group(1) if match.groups() else match.group(0)


def stop_helper_status(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The reviewer's probe: the exact stop helper of the dispatcher, run on a session whose listing fails. It prints that the stop is not confirmed and must
        # exit with status 70, not 1.
        missing_lister_files(sandbox)
        helper = sandbox_function(sandbox, r"^stop_sessions\(\) \{\n.*?^\}")
        subject = start([sys.executable, "-B", "-c", "import time; time.sleep(60)"], sandbox.root, None, new_session=True)
        # The script holds the helper and its call; the call's values are quoted into it, so the program that runs is a literal script path.
        call = f"repo_root={shlex.quote(str(sandbox.root))}\npython_bin={shlex.quote(sys.executable)}\nstop_sessions 1 {subject.pid}\n"
        (sandbox.root / "stop_helper.sh").write_text(f"{helper}\n{call}", encoding="utf-8")
        try:
            done = run_command("/bin/bash", ["stop_helper.sh"], cwd=sandbox.root, timeout=30)
            end = time.monotonic() + 3
            while subject.poll() is None and time.monotonic() < end:
                time.sleep(0.05)
            stopped = subject.poll() is not None
        finally:
            stop_dispatcher(subject)
        return {
            "helper_exit_status_is_70": done.returncode == 70,
            "helper_says_the_stop_is_not_confirmed": "not confirmed" in done.stderr,
            "leader_group_still_stopped_by_the_fallback": stopped,
            "exit_status_seen": done.returncode,
        }

    return case("stop_helper_keeps_status_70", base, body)


def leader_status(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The reviewer's probe: the worker ends and leaves a member in another group of its session while the session cannot be listed. The leader runs the
        # real worker_session_step. It must not kill itself in the fallback: it reports that the stop is not confirmed and exits with status 70.
        missing_lister_files(sandbox)
        step = sandbox_function(sandbox, r"worker_session_step='(.*?)'\n")
        # The dispatcher starts the step as a background job (not a group leader, so its setsid works) with its own process number: this script does the same.
        leader, worker = [sys.executable, "-I", "-c", step, str(sandbox.root), "0.1"], [sys.executable, "-B", "-c", LEFT_MEMBER, str(sandbox.stub)]
        (sandbox.root / "start_step.sh").write_text(f"{shlex.join(leader)} $$ {shlex.join(worker)} </dev/null &\nwait $!\n", encoding="utf-8")
        done = run_command("/bin/bash", ["start_step.sh"], cwd=sandbox.root, timeout=30)
        return {
            "member_started": sandbox.pid("orphan") is not None,
            "leader_was_not_killed_by_its_own_fallback": done.returncode < 128,
            "leader_says_the_stop_is_not_confirmed": "not confirmed" in done.stderr,
            "leader_exit_status_is_70": done.returncode == 70,
            "exit_status_seen": done.returncode,
        }

    return case("leader_with_a_missing_lister_reports_status_70", base, body)


def unconfirmed_deadline_stop(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The deadline stop cannot list the session (every listing stalls). The failure entry must say that the stop is not confirmed, and the dispatcher
        # must not wait for the worker without a bound.
        listing_from_ps_only(sandbox)
        path = f"{sandbox.root / 'bin'}{os.pathsep}{os.environ['PATH']}"
        run = sandbox.run(groups="python_lint", timeout=45, CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS), PATH=path)
        return {
            "run_did_not_hang": not run["timed_out"],
            "exit_nonzero": run["exit"] not in (None, 0),
            "exit_status_is_70": run["exit"] == 70,
            "failure_names_the_group_and_the_unconfirmed_stop": f"Local CI failed in: python_lint (deadline {LIMIT_SECONDS} s, stop not confirmed)"
            in run["text"],
            "no_pass_line": "All local CI checks passed" not in run["text"],
            "seconds": run["seconds"],
        }

    return case("deadline_stop_that_cannot_be_confirmed_is_named", base, body)


def not_before_the_limit_attempt(base: Path, attempt: int, plan_fraction: float = PLAN_FRACTION) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(
            STUB_PYTHON_LINT="alive_time",
            STUB_ORCHESTRATION="near",
            STUB_ALIGN_FRACTION="0.75",
            STUB_PLAN_FRACTION=f"{plan_fraction:.3f}",
            CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS),
        )
        alive_file = sandbox.stub / "alive.json"
        record = json.loads(alive_file.read_text()) if alive_file.exists() else {}
        elapsed = float(record.get("elapsed", 0.0))
        launch_file = sandbox.stub / "launch.json"
        launch = float(launch_file.read_text()) if launch_file.exists() else -1.0
        return {
            "run_did_not_hang": not run["timed_out"],
            "only_the_endless_worker_failed": f"Local CI failed in: python_lint (deadline {LIMIT_SECONDS} s)\n" in run["text"],
            "worker_ending_before_the_limit_passed": (sandbox.stub / "orchestration_checks.done").exists(),
            "endless_worker_was_running": alive_file.exists(),
            # The worker measures from its own start, a little after the dispatcher's, so 0.2 s is allowed for that start.
            "worker_alive_until_the_limit": alive_file.exists() and elapsed >= LIMIT_SECONDS - 0.2,
            # The dispatcher counts a worker's age in whole seconds and looks every 0.5 s. A launch about a quarter of a second into a second keeps a worker
            # that ends just before its limit from being counted a second too old. It also puts the flip of the count in the middle of a look, so an early
            # stop shows by 0.3 s.
            "launch_in_the_middle_of_a_second": 0.1 <= launch <= 0.65,
            # Whole-second timestamps fire early only for a start late in a second; a start that drifted past the next second tests nothing.
            "start_late_in_a_wall_clock_second": 0.6 <= float(record.get("start_fraction", -1.0)) < 1.0,
            "alive_seconds_after_worker_start": round(elapsed, 3),
            "worker_start_wall_fraction": round(float(record.get("start_fraction", -1.0)), 3),
            "launch_wall_fraction": round(launch, 3),
            "seconds": run["seconds"],
        }

    return case(f"worker_is_not_stopped_before_its_limit_attempt_{attempt}", base, body)


def setup_held(checks: dict[str, Any]) -> bool:
    return all(checks.get(name) is True for name in TIMING_PRECONDITIONS)


def behaviour_held(checks: dict[str, Any]) -> bool:
    return all(value for name, value in checks.items() if isinstance(value, bool) and name not in TIMING_PRECONDITIONS)


def not_before_the_limit(base: Path) -> dict[str, Any]:
    """The checks in TIMING_PRECONDITIONS are the setup of this case, not the dispatcher: the stand-in launcher aligns the launch inside a wall-clock second,
    and a loaded machine can miss that while the dispatcher behaves correctly. An attempt that misses it proves nothing about the dispatcher, so the scenario
    runs again in a fresh sandbox, up to TIMING_ATTEMPTS times, but only when every other check of that attempt passed: an attempt with a failed behaviour
    check fails the case at once, whether or not its setup held. Otherwise the first attempt whose setup held decides the case: it passes only when every
    other check of that attempt is true. When no attempt held the setup, the case fails with timing_preconditions_held_in_an_attempt false."""
    attempts: list[dict[str, Any]] = []
    plan_fraction = PLAN_FRACTION
    for number in range(1, TIMING_ATTEMPTS + 1):
        attempts.append(not_before_the_limit_attempt(base, number, plan_fraction))
        measured = attempts[-1]["checks"].get("launch_wall_fraction")
        if isinstance(measured, float) and measured >= 0.0:
            plan_fraction = (plan_fraction + TARGET_LAUNCH_FRACTION - measured) % 1.0
        # Only a pure timing miss runs again: a failed behaviour check decides the case even when the setup also missed, so a defect that shows only on a
        # missed setup cannot be discarded by a later attempt.
        if "raised" in attempts[-1]["checks"] or setup_held(attempts[-1]["checks"]) or not behaviour_held(attempts[-1]["checks"]):
            break
    checks = dict(attempts[-1]["checks"])
    if "raised" not in checks:
        checks["timing_preconditions_held_in_an_attempt"] = setup_held(checks)
        checks["attempts_used"] = len(attempts)
        # What each attempt measured, so a report shows how many attempts missed the setup.
        checks["attempts"] = [
            {
                "attempt": number,
                "launch_wall_fraction": attempt["checks"].get("launch_wall_fraction"),
                "worker_start_wall_fraction": attempt["checks"].get("worker_start_wall_fraction"),
                "timing_preconditions_held": setup_held(attempt["checks"]),
                "behaviour_checks_passed": behaviour_held(attempt["checks"]),
            }
            for number, attempt in enumerate(attempts, start=1)
        ]
    passed = "raised" not in checks and setup_held(checks) and behaviour_held(checks)
    return {"case": "worker_is_not_stopped_before_its_limit", "passed": passed, "seconds": round(sum(a["seconds"] for a in attempts), 1), "checks": checks}


def queue_document(budget: int, kinds: dict[str, tuple[int, float]]) -> tuple[dict[str, Any], dict[str, float]]:
    """The recorded config with ``core_budget`` and one stand-in worker kind per queue group: name -> (cores, saved minutes of its hosted job)."""
    document = json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))
    document["core_budget"] = budget
    for name, (cores, _) in kinds.items():
        document["worker_limits"][name] = {"job": f"Stand-in {name}", "minutes": 5, "cores": cores}
    return document, {f"Stand-in {name}": minutes for name, (_, minutes) in kinds.items()}


def queue_settings(sandbox: Sandbox, **settings: Mapping[str, float | int | bool | str]) -> None:
    """Write the item settings of queue_item.py: ``seconds={"queue_a": 2}`` becomes the file stub/seconds_queue_a."""
    for kind, items in settings.items():
        for name, value in items.items():
            (sandbox.stub / f"{kind}_{name}").write_text(str(int(value) if isinstance(value, bool) else value), encoding="utf-8")


def queue_spans(sandbox: Sandbox) -> dict[str, tuple[float, float]]:
    """Start and end times of every item that ran; an item that never ended ends at its last beat."""
    starts: dict[str, float] = {}
    ends: dict[str, float] = {}
    log = sandbox.stub / "events.log"
    for line in log.read_text(encoding="utf-8").splitlines() if log.exists() else []:
        name, word, stamp = line.split()
        (starts if word == "start" else ends)[name] = float(stamp)
    for name in starts:
        beat = sandbox.stub / f"beat_{name}"
        if name not in ends and beat.exists():
            ends[name] = float(beat.read_text(encoding="utf-8"))
    return {name: (starts[name], ends.get(name, float("inf"))) for name in starts}


def peak_cores(spans: dict[str, tuple[float, float]], cores: dict[str, int]) -> int:
    """The most cores that the items held at one moment, sampled at every start."""
    return max((sum(cores[other] for other, (began, end) in spans.items() if began <= moment < end) for _, (moment, _) in spans.items()), default=0)


def overlaps(spans: dict[str, tuple[float, float]], one: str, other: str) -> bool:
    return spans[one][0] < spans[other][1] and spans[other][0] < spans[one][1]


def queue_core_budget_is_the_cap(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:6]
    document, durations = queue_document(6, {name: (2, 4.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        queue_settings(sandbox, seconds={name: 1.5 for name in names})
        run = sandbox.run(groups=" ".join(names))
        spans = queue_spans(sandbox)
        peak = peak_cores(spans, {name: 2 for name in names})
        return {
            "exit_zero": run["exit"] == 0,
            "every_item_ran": sorted(spans) == sorted(names),
            "never_more_than_the_budget": peak <= 6,
            "the_budget_is_used": peak == 6,
            "budget_line_printed": "core budget: 6" in run["text"],
            "peak_cores": peak,
            "seconds": run["seconds"],
        }

    return case("queue_admits_at_most_the_budget_of_cores", base, body, config=document, durations=durations)


def queue_longest_first(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:4]
    minutes = dict(zip(names, (1.0, 4.0, 2.0, 3.0), strict=True))
    document, durations = queue_document(4, {name: (4, minutes[name]) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        queue_settings(sandbox, seconds={name: 0.5 for name in names})
        run = sandbox.run(groups=" ".join(names))
        spans = queue_spans(sandbox)
        order = sorted(spans, key=lambda name: spans[name][0])
        return {
            "exit_zero": run["exit"] == 0,
            "started_in_order_of_saved_minutes": order == ["queue_b", "queue_d", "queue_c", "queue_a"],
            "order": " ".join(order),
        }

    return case("queue_admits_the_longest_item_first", base, body, config=document, durations=durations)


def queue_oversized_item_runs_alone(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:4]
    # queue_a and queue_b fill the budget of 4; queue_c needs 6 (more than the budget) and runs alone; queue_d (the shortest) starts after queue_c ends.
    kinds = {"queue_a": (2, 5.0), "queue_b": (2, 4.0), "queue_c": (6, 3.0), "queue_d": (2, 1.0)}
    document, durations = queue_document(4, kinds)

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        queue_settings(sandbox, seconds={name: 1.2 for name in names})
        run = sandbox.run(groups=" ".join(names))
        spans = queue_spans(sandbox)
        ran = sorted(spans) == sorted(names)
        return {
            "exit_zero": run["exit"] == 0,
            "every_item_ran": ran,
            "oversized_item_ran_alone": ran and not any(overlaps(spans, "queue_c", other) for other in names if other != "queue_c"),
            "items_before_it_shared_the_budget": ran and overlaps(spans, "queue_a", "queue_b"),
            "order_kept_behind_the_oversized_item": ran and spans["queue_d"][0] >= spans["queue_c"][1] >= spans["queue_b"][1],
        }

    return case("queue_runs_an_item_larger_than_the_budget_alone", base, body, config=document, durations=durations)


def queue_deadline_counts_from_admission(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:3]
    document, durations = queue_document(4, {"queue_a": (4, 3.0), "queue_b": (4, 2.0), "queue_c": (4, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The limit is 3 s. queue_c waits about 3 s in the queue and then runs 1.5 s: it passes only when its deadline starts at its admission.
        # queue_b never ends: it has to live the whole limit after its own admission, which is later than the start of the run.
        queue_settings(sandbox, seconds={"queue_a": 1.5, "queue_c": 1.5}, never_ends={"queue_b": True})
        run = sandbox.run(groups=" ".join(names), CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        spans = queue_spans(sandbox)
        lived = spans["queue_b"][1] - spans["queue_b"][0] if "queue_b" in spans else 0.0
        waited = spans["queue_c"][0] - spans["queue_a"][0] if {"queue_a", "queue_c"} <= set(spans) else 0.0
        return {
            "run_did_not_hang": not run["timed_out"],
            "only_the_item_that_never_ends_failed": f"Local CI failed in: queue_b (deadline {LIMIT_SECONDS} s)" in run["text"]
            and "queue_c (deadline" not in run["text"],
            "item_after_the_wait_passed": (sandbox.stub / "events.log").read_text(encoding="utf-8").count("queue_c end") == 1,
            "queue_b_started_after_queue_a_ended": spans["queue_b"][0] >= spans["queue_a"][1],
            "queue_b_lived_its_whole_limit_after_admission": lived >= LIMIT_SECONDS - 0.5,
            "queue_c_started_more_than_the_limit_after_the_run": waited > LIMIT_SECONDS,
            "lived": round(lived, 2),
            "waited": round(waited, 2),
        }

    return case("queue_counts_the_deadline_from_admission", base, body, config=document, durations=durations)


def queue_failure_does_not_stall(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:3]
    document, durations = queue_document(4, {"queue_a": (4, 3.0), "queue_b": (4, 2.0), "queue_c": (4, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        queue_settings(sandbox, seconds={name: 0.5 for name in names}, exit={"queue_a": 3})
        run = sandbox.run(groups=" ".join(names))
        spans = queue_spans(sandbox)
        order = sorted(spans, key=lambda name: spans[name][0])
        return {
            "run_did_not_hang": not run["timed_out"],
            "exit_nonzero": run["exit"] not in (None, 0),
            "failed_item_named": "Local CI failed in: queue_a" in run["text"],
            "only_the_failed_item_named": re.search(r"^Local CI failed in: queue_a$", run["text"], re.MULTILINE) is not None,
            "later_items_still_ran": order == ["queue_a", "queue_b", "queue_c"],
            "later_item_waited_for_the_cores": "queue_b" in spans and "queue_a" in spans and spans["queue_b"][0] >= spans["queue_a"][1],
            "no_pass_line": "All local CI checks passed" not in run["text"],
        }

    return case("queue_goes_on_after_a_failing_item", base, body, config=document, durations=durations)


def hosted_budget_is_nproc(base: Path) -> dict[str, Any]:
    cpus = int(run_command("/bin/bash", ["-c", "nproc 2>/dev/null || getconf _NPROCESSORS_ONLN"], check=True).stdout.strip())
    document, durations = queue_document(cpus + 7, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        refused = sandbox.run(groups="queue_a", CI_CORE_BUDGET="0")
        no_worker_started = not (sandbox.stub / "events.log").exists()
        local = sandbox.run(groups="queue_a")
        hosted = sandbox.run(groups="queue_a", GITHUB_ACTIONS="true")
        chosen = sandbox.run(groups="queue_a", GITHUB_ACTIONS="true", CI_CORE_BUDGET="3")
        return {
            "invalid_budget_is_refused": refused["exit"] == 2 and "CI_CORE_BUDGET must be a whole number above 0" in refused["text"],
            "refused_before_any_worker": no_worker_started,
            "local_budget_is_the_configured_one": f"core budget: {cpus + 7} " in local["text"],
            "hosted_budget_is_nproc": f"core budget: {cpus} " in hosted["text"] and hosted["exit"] == 0,
            "environment_replaces_the_budget": "core budget: 3 " in chosen["text"],
            "cpus": cpus,
        }

    return case("hosted_budget_defaults_to_nproc", base, body, config=document, durations=durations)


def queue_kind_without_cores(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0), "queue_b": (1, 1.0)})
    del document["worker_limits"]["queue_b"]["cores"]

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run = sandbox.run(groups="queue_a queue_b")
        return {
            "run_did_not_hang": not run["timed_out"],
            "exit_nonzero": run["exit"] not in (None, 0),
            "names_the_worker": "The worker queue_b has no cores" in run["text"],
            "no_worker_started": not (sandbox.stub / "events.log").exists(),
        }

    return case("worker_without_cores_stops_the_run_before_any_worker", base, body, config=document, durations=durations)


def hook_document() -> dict[str, Any]:
    """The recorded config with a core budget that admits every hook item at once, so only the combining step's own wait on its shards holds it back."""
    document = json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))
    document["core_budget"] = 64
    return document


def sample_shards() -> list[str]:
    """The samples shard items of the recorded config (hook_shards samples in config/quality/ci_groups.json), so every case covers every shard."""
    count = int(json.loads((ROOT / "config/quality/ci_groups.json").read_text(encoding="utf-8"))["hook_shards"]["samples"])
    return [f"hook_samples_{index}" for index in range(1, count + 1)]


def run_hook_items(sandbox: Sandbox, fail_shard: bool) -> tuple[dict[str, Any], dict[str, tuple[float, float]]]:
    """The hook items of part all (the shards, the lock group, the combining step) with the real config; each stand-in item runs 1 s."""
    queue_settings(sandbox, seconds=dict.fromkeys(sample_shards(), 1.0), exit={"hook_samples_2": 3} if fail_shard else {})
    run = sandbox.run(groups="repository_hooks", CI_PART="all", CI_WORKER_LIMIT_SECONDS="60")
    return run, queue_spans(sandbox)


def hook_combine_waits_for_its_shards(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run, spans = run_hook_items(sandbox, fail_shard=False)
        shards = sample_shards()
        return {
            "exit_zero": run["exit"] == 0,
            "every_shard_and_the_combining_step_ran": all(name in spans for name in (*shards, "hook_samples_combine", "hook_lock")),
            "combine_started_after_every_shard_ended": "hook_samples_combine" in spans
            and all(name in spans and spans["hook_samples_combine"][0] >= spans[name][1] for name in shards),
        }

    return case("hook_samples_combine_runs_after_its_shards", base, body, config=hook_document())


def hook_combine_skipped_after_a_failed_shard(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        run, spans = run_hook_items(sandbox, fail_shard=True)
        return {
            "exit_nonzero": run["exit"] not in (None, 0),
            "failed_shard_named": "Local CI failed in: hook_samples_2" in run["text"],
            "combine_did_not_run": "hook_samples_combine" not in spans,
            "combine_reported_as_not_started": "not started: hook_samples_combine" in run["text"],
            "other_items_still_ran": all(
                name in spans for name in (*(shard for shard in sample_shards() if shard != "hook_samples_2"), "hook_lock", "hook_code")
            ),
        }

    return case("hook_samples_combine_does_not_run_after_a_failed_shard", base, body, config=hook_document())


def queue_that_waits_for_itself(base: Path) -> dict[str, Any]:
    """A worker that follows itself can never start: the queue names it and fails instead of waiting without a bound."""

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        path = sandbox.root / "scripts/run_ci.sh"
        text = path.read_text(encoding="utf-8")
        old = "'%s' \"${hook_shard_items[*]}\""
        path.write_text(text.replace(old, "'%s' \"$combine_item\""), encoding="utf-8")
        run = sandbox.run(groups="repository_hooks", CI_PART="all", CI_WORKER_LIMIT_SECONDS="60", timeout=30)
        return {
            "plan_was_changed": old in text and old not in path.read_text(encoding="utf-8"),
            "run_did_not_hang": not run["timed_out"],
            "exit_nonzero": run["exit"] not in (None, 0),
            "item_named_as_never_started": "Local CI failed in: hook_samples_combine (never started)" in run["text"],
            "other_items_ran": "hook_samples_1 end" in (sandbox.stub / "events.log").read_text(encoding="utf-8"),
        }

    return case("worker_that_follows_itself_fails_by_name_instead_of_waiting", base, body)


def survivor_child(sandbox: Sandbox) -> None:
    """Make the child of the never-ending worker leave the worker's process group and ignore TERM, so it is a member only the session listing finds."""
    program = (
        "import os, signal, time\n"
        "os.setpgid(0, 0)\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "open(os.environ['STUB_DIR'] + '/child.pid', 'w').write(str(os.getpid()))\n"
        "time.sleep(60)\n"
    )
    (sandbox.stub / "child.py").write_text(program, encoding="utf-8")
    (sandbox.stub / "ignore_term.sh").write_text(f'#!/bin/bash\nexec {PYTHON} -B "$STUB_DIR/child.py"\n', encoding="utf-8")
    (sandbox.stub / "ignore_term.sh").chmod(0o755)


def halted_checks(run: dict[str, Any], sandbox: Sandbox, failed_line: str) -> dict[str, bool | str | float]:
    """What a run that cannot confirm a stop must show: status 70, the named failure, and the waiting worker never started."""
    log = sandbox.stub / "events.log"
    started = log.read_text(encoding="utf-8") if log.exists() else ""
    return {
        "run_did_not_hang": not run["timed_out"],
        "exit_status_is_70": run["exit"] == 70,
        "failure_names_the_worker": failed_line in run["text"],
        "waiting_worker_never_started": "queue_b start" not in started,
        "waiting_worker_reported_as_not_started": "not started: queue_b" in run["text"],
        "no_pass_line": "All local CI checks passed" not in run["text"],
        "seconds": run["seconds"],
    }


def unconfirmed_deadline_admits_nothing(base: Path) -> dict[str, Any]:
    document, durations = queue_document(1, {"queue_b": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The review reproduction: a worker that holds the whole budget runs past its deadline and keeps a child in another group of its session while the
        # session cannot be listed, so the stop cannot be confirmed. The worker waiting for the core must not start beside the child.
        missing_lister_files(sandbox)
        survivor_child(sandbox)
        queue_settings(sandbox, seconds={"queue_b": 0.1})
        run = sandbox.run(groups="python_lint queue_b", timeout=35, CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return halted_checks(run, sandbox, f"python_lint (deadline {LIMIT_SECONDS} s, stop not confirmed)")

    return case("unconfirmed_deadline_stop_admits_no_waiting_worker", base, body, config=document, durations=durations)


def unconfirmed_leader_admits_nothing(base: Path) -> dict[str, Any]:
    document, durations = queue_document(1, {"queue_b": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The worker ends with a member in another group of its session while the session cannot be listed: its leader returns 70. The waiting worker must
        # not start although the first worker ended.
        missing_lister_files(sandbox)
        (sandbox.stub / "left_member.py").write_text(LEFT_MEMBER, encoding="utf-8")
        (sandbox.stub / "left_member.sh").write_text(f'#!/bin/bash\nexec {PYTHON} -B "$STUB_DIR/left_member.py" "$STUB_DIR"\n', encoding="utf-8")
        (sandbox.stub / "left_member.sh").chmod(0o755)
        queue_settings(sandbox, seconds={"queue_b": 0.1})
        run = sandbox.run(groups="python_lint queue_b", timeout=35, STUB_PYTHON_LINT="left_member", CI_WORKER_LIMIT_SECONDS="60")
        return {**halted_checks(run, sandbox, "Local CI failed in: python_lint"), "member_was_left": sandbox.pid("orphan") is not None}

    return case("unconfirmed_leader_status_70_admits_no_waiting_worker", base, body, config=document, durations=durations)


def unconfirmed_stop_stops_the_other_workers(base: Path) -> dict[str, Any]:
    document, durations = queue_document(2, {"queue_a": (1, 6.0), "queue_b": (1, 1.0)})
    document["worker_limits"]["python_lint"]["minutes"] = LIMIT_SECONDS / 60

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # python_lint runs past its deadline (3 s) and its stop cannot be confirmed while queue_a (limit 300 s) still runs: the dispatcher stops queue_a at once
        # instead of waiting for it, and queue_b never starts.
        missing_lister_files(sandbox)
        survivor_child(sandbox)
        queue_settings(sandbox, never_ends={"queue_a": True}, seconds={"queue_b": 0.1})
        run = sandbox.run(groups="python_lint queue_a queue_b", timeout=35)
        before = float((sandbox.stub / "beat_queue_a").read_text(encoding="utf-8")) if (sandbox.stub / "beat_queue_a").exists() else 0.0
        time.sleep(1)
        after = float((sandbox.stub / "beat_queue_a").read_text(encoding="utf-8")) if (sandbox.stub / "beat_queue_a").exists() else 0.0
        return {
            **halted_checks(run, sandbox, f"python_lint (deadline {LIMIT_SECONDS} s, stop not confirmed)"),
            "running_worker_was_started": before > 0,
            "running_worker_is_stopped": after == before,
            "running_worker_named": "queue_a (stopped" in run["text"],
        }

    return case("unconfirmed_stop_stops_the_running_workers", base, body, config=document, durations=durations)


def resume_setup(sandbox: Sandbox, names: tuple[str, ...]) -> str:
    sandbox.keep_records()
    queue_settings(sandbox, seconds=dict.fromkeys(names, 0.1))
    return " ".join(names)


def resume_keeps_what_passed(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:3]
    document, durations = queue_document(12, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        queue_settings(sandbox, exit={"queue_b": 3})
        probe = {"HAI_PROBE": "value-of-a-setting"}
        first = sandbox.recorded_run("first", groups, **probe)
        queue_settings(sandbox, exit={"queue_b": 0})
        pins = sandbox.root / PIN_FILE
        pins.parent.mkdir(parents=True)
        pins.write_text("package==1.0\n", encoding="utf-8")
        (sandbox.root / UPGRADE_FILE).write_text("package==1.0\n", encoding="utf-8")
        second = sandbox.recorded_run("second", groups, resume="first", **probe)
        third = sandbox.recorded_run("third", groups, resume="second", CI_CORE_BUDGET="5", **probe)
        kept, failed = sandbox.record("first", "queue_a"), sandbox.record("first", "queue_b")
        rows = {row["worker"]: row for row in second["report"].get("workers", [])}
        original = first["report"].get("run") or "no identity"
        written = "".join(path.read_text(encoding="utf-8") for run in ("first", "second", "third") for path in (sandbox.runs / run).rglob("*.json"))
        return {
            "first_run_failed_on_the_failing_worker": first["exit"] == 1 and "Local CI failed in: queue_b" in first["text"],
            "run_folder_is_printed": f"CI_RESUME={sandbox.runs / 'first'}" in first["text"],
            "passed_worker_has_a_record": kept.get("result") == "passed" and isinstance(kept.get("seconds"), int),
            "failed_worker_has_a_record": failed.get("result") == "failed" and failed.get("reusable") is False,
            "second_run_passed": second["exit"] == 0 and "All local CI checks passed" in second["text"],
            "only_the_failed_worker_ran_again": second["ran"] == ["queue_b"],
            "output_names_the_run_of_each_reused_record": all(
                f"Reused {name}: it passed in the run {original}" in second["text"] for name in ("queue_a", "queue_c")
            ),
            "final_record_names_the_run_of_each_reused_record": rows.get("queue_a", {}).get("reused_from") == original
            and rows.get("queue_c", {}).get("reused_from") == original
            and "reused_from" not in rows.get("queue_b", {"reused_from": ""}),
            "final_record_says_the_run_passed": second["report"].get("result") == "passed" and first["report"].get("result") == "failed",
            "a_reused_record_is_reused_again_with_another_core_budget": third["exit"] == 0 and third["ran"] == [],
            "and_still_names_the_run_that_ran_it": sandbox.record("third", "queue_a").get("reused_from") == original,
            "every_record_carries_its_run": kept.get("run") == original
            and sandbox.record("second", "queue_a").get("run") == second["report"].get("run") != original,
            "no_record_holds_a_path_of_the_environment": bool(written) and str(sandbox.root) not in written and str(Path.home()) not in written,
            "no_record_holds_the_value_of_a_setting": bool(written) and probe["HAI_PROBE"] not in written,
        }

    return case("resume_reuses_what_passed_and_runs_the_rest", base, body, config=document, durations=durations)


def replace_silently(path: Path, text: str) -> None:
    """Replace a file by another one of the same size and modification time."""
    status = path.stat()
    new = path.with_name(path.name + ".new")
    new.write_text(text, encoding="utf-8")
    new.chmod(status.st_mode)
    os.utime(new, ns=(status.st_atime_ns, status.st_mtime_ns))
    new.replace(path)
    if (path.stat().st_size, path.stat().st_mtime_ns) != (status.st_size, status.st_mtime_ns):
        raise ValueError(f"{path} has another size or modification time")


def ended_by(run: dict[str, Any], reason: str) -> bool:
    """A resumed run that failed with the reason, in its output and in its final record, and that started no worker."""
    return run["exit"] == 1 and not run["ran"] and reason in run["text"] and run["report"].get("result") == "failed"


def failed_after(run: dict[str, Any], ran: list[str], reason: str) -> bool:
    """A resumed run that failed with the reason, in its output and in its final record, after it had started these workers."""
    ended = run["exit"] == 1 and run["ran"] == ran and run["report"].get("result") == "failed"
    return ended and reason in run["text"] and not re.search(r"All local CI checks passed|The launcher part passed", run["text"])


def resume_needs_the_same_clean_checkout(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        notes, new = sandbox.root / "notes.txt", sandbox.root / "new.txt"
        new.write_text("new\n", encoding="utf-8")
        dirty = sandbox.recorded_run("dirty", groups)
        new.unlink()
        checks: dict[str, bool | str | float] = {
            "ordinary_run_with_a_new_file_passes": dirty["exit"] == 0 and dirty["ran"] == ["queue_a"],
            "earlier_run_with_a_new_file": ended_by(sandbox.recorded_run("after_dirty", groups, resume="dirty"), "new.txt is new, changed or staged"),
            "first_run_passed": sandbox.recorded_run("first", groups)["exit"] == 0,
        }
        run_command("git", ["config", "branch.other.remote", "origin"], cwd=sandbox.root, check=True)
        branch = sandbox.recorded_run("branch", groups, resume="first")
        checks["branch_of_another_worktree_does_not_count"] = branch["exit"] == 0 and branch["ran"] == []
        run_command("git", ["config", "probe.name", "second"], cwd=sandbox.root, check=True)
        checks["git_setting"] = ended_by(sandbox.recorded_run("git", groups, resume="first"), "the Git configuration changed")
        run_command("git", ["config", "--unset", "probe.name"], cwd=sandbox.root, check=True)
        new.write_text("new\n", encoding="utf-8")
        checks["new_file"] = ended_by(sandbox.recorded_run("new", groups, resume="first"), "new.txt is new, changed or staged")
        new.unlink()
        notes.write_text("second\n", encoding="utf-8")
        checks["changed_file"] = ended_by(sandbox.recorded_run("changed", groups, resume="first"), "notes.txt is new, changed or staged")
        run_command("git", ["update-index", "--assume-unchanged", "notes.txt"], cwd=sandbox.root, check=True)
        checks["hidden_change"] = ended_by(sandbox.recorded_run("hidden", groups, resume="first"), "notes.txt is hidden from git status")
        run_command("git", ["update-index", "--no-assume-unchanged", "notes.txt"], cwd=sandbox.root, check=True)
        run_command("git", ["add", "notes.txt"], cwd=sandbox.root, check=True)
        notes.write_text("first\n", encoding="utf-8")
        checks["staged_content"] = ended_by(sandbox.recorded_run("staged", groups, resume="first"), "notes.txt is new, changed or staged")
        notes.write_text("second\n", encoding="utf-8")
        sandbox.commit()
        other = copy.copy(sandbox)
        other.root = Path(shutil.copytree(sandbox.root, sandbox.root.with_name(f"{sandbox.root.name}.copy"), symlinks=True))
        other.stub, other.runs = other.root / "data/stub", other.root / "data/out"
        try:
            checks["another_checkout"] = ended_by(other.recorded_run("other", groups, resume="first"), "the checkout folder, ")
        finally:
            other.cleanup()
        checks["another_commit"] = ended_by(sandbox.recorded_run("commit", groups, resume="first"), "the commit, the files changed since the run in CI_RESUME")
        return checks

    return case("resume_needs_the_same_clean_checkout", base, body, config=document, durations=durations)


def resume_compares_contents(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        data = sandbox.root / "data"
        run_command(PYTHON, ["-m", "venv", "--without-pip", str(data / "venv")], check=True)
        packages = next((data / "venv/lib").glob("python*/site-packages"))
        files = {
            "program_on_path": (data / "tools/terraform", "the tools"),
            "installed_tool": (sandbox.root / ".tools/probe/bin/probe", "the tools"),
            "installed_package": (packages / "probe-1.0.dist-info/RECORD", "the Python or Bash runtime"),
            "installed_program": (data / "venv/bin/probe", "the Python or Bash runtime"),
            "target_of_a_link": (sandbox.root.parent / f"{sandbox.root.name}.target", "the files"),
            "file_behind_a_linked_folder": (sandbox.root.parent / f"{sandbox.root.name}.folder/inner.txt", "the files"),
            "ignored_input": (sandbox.root / ".env", "the ignored input files"),
            "dbt_package_archive": (data / "analytics/dbt/package_archive/probe/packages.tar", "the ignored input files"),
        }
        with (sandbox.root / ".gitignore").open("a", encoding="utf-8") as ignored:
            ignored.write("/.tools/probe/\n")
        for path, _ in files.values():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/bash\n# 1\n", encoding="utf-8")
            path.chmod(0o755)
        (sandbox.root / "linked.txt").symlink_to(files["target_of_a_link"][0])
        (sandbox.root / "linked").symlink_to(files["file_behind_a_linked_folder"][0].parent)
        loop = sandbox.root.parent / f"{sandbox.root.name}.loop"
        loop.symlink_to(loop.name)
        (sandbox.root / "looped").symlink_to(loop)
        sandbox.commit()
        extra = {"PATH": f"{data / 'tools'}:{os.environ['PATH']}", "STUB_RECORDS": str(data / "venv/bin/python")}
        first = sandbox.recorded_run("first", groups, **extra)
        checks: dict[str, bool | str | float] = {
            "first_run_passed": first["exit"] == 0,
            "link_that_points_to_itself_holds_no_run": not first["timed_out"],
        }
        for label, (path, words) in files.items():
            held = path.read_text(encoding="utf-8")
            replace_silently(path, held.replace("1", "2"))
            checks[label] = ended_by(sandbox.recorded_run(label, groups, resume="first", **extra), f"{words} changed")
            replace_silently(path, held)
        checks["setting"] = ended_by(sandbox.recorded_run("setting", groups, resume="first", **extra, MODEL_METADATA_WORKERS="3"), "the settings changed")
        same = sandbox.recorded_run("same", groups, resume="first", **extra)
        checks["same_contents_are_reused"] = same["exit"] == 0 and same["ran"] == []
        return checks

    return case("resume_compares_contents_and_not_size_and_time", base, body, config=document, durations=durations)


def resume_compares_the_programs_of_the_suites(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        data, environment, outside = sandbox.root / "data", sandbox.root / ".venv", sandbox.root.parent / f"{sandbox.root.name}.python"
        # PYTHON_BIN names another program than .venv/bin/python, which suites start directly.
        files = {
            "interpreter_of_the_checkout": (outside, "the Python or Bash runtime"),
            "package_of_the_checkout": (environment / "lib/python3.13/site-packages/probe.py", "the Python or Bash runtime"),
            "program_of_the_checkout": (environment / "bin/pre-commit", "the Python or Bash runtime"),
            "server_on_path": (data / "tools/redis-server", "the tools"),
            "later_program_on_path": (data / "later/terraform", "the tools"),
            "terraform_settings": (data / "home/.terraformrc", "the tools"),
        }
        with (sandbox.root / ".gitignore").open("a", encoding="utf-8") as ignored:
            ignored.write("/.venv/\n")
        for path, _ in files.values():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/bash\n# 1\n", encoding="utf-8")
            path.chmod(0o755)
        (environment / "bin/python").symlink_to(outside)
        shutil.copy2(data / "later/terraform", data / "tools/terraform")
        sandbox.commit()
        extra = {"PATH": f"{data / 'tools'}:{data / 'later'}:{os.environ['PATH']}", "HOME": str(data / "home")}
        checks: dict[str, bool | str | float] = {"first_run_passed": sandbox.recorded_run("first", groups, **extra)["exit"] == 0}
        for label, (path, words) in files.items():
            held = path.read_text(encoding="utf-8")
            replace_silently(path, held.replace("1", "2"))
            checks[label] = ended_by(sandbox.recorded_run(label, groups, resume="first", **extra), f"{words} changed")
            replace_silently(path, held)
        other = sandbox.recorded_run("setting", groups, resume="first", **extra, UV_PYTHON=str(outside))
        checks["setting_that_names_a_program"] = ended_by(other, "the settings changed")
        same = sandbox.recorded_run("same", groups, resume="first", **extra)
        checks["same_contents_are_reused"] = same["exit"] == 0 and same["ran"] == []
        return checks

    return case("resume_compares_the_programs_that_suites_start", base, body, config=document, durations=durations)


def started_run(sandbox: Sandbox, name: str, groups: str, **extra: str) -> Any:
    """Start a run with records in data/out/<name> with no launcher. Its output goes to run.log of the stub folder: a pipe that nothing reads would stop it."""
    command = 'exec /bin/bash scripts/run_ci.sh >"$STUB_DIR/run.log" 2>&1'
    return start(["/bin/bash", "-c", command], sandbox.root, sandbox.environment(groups, sandbox.record_settings(name, **extra)), new_session=True)


def state_step_leaves_nothing(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        # The real record module starts its Git programs. The first one is this stand-in: it runs for some seconds and fails. Every other call is the real Git.
        tools, program = sandbox.root / "data/tools", sandbox.stub / "child.pid"
        tools.mkdir()
        first = f'if [ "$*" = "ls-files -v -z" ]; then echo $$ >"$STUB_DIR/child.pid"; sleep {SLOW_STEP_SECONDS}; exit 4; fi'
        (tools / "git").write_text(f'#!/bin/bash\n{first}\nexec {shutil.which("git")} "$@"\n', encoding="utf-8")
        (tools / "git").chmod(0o755)
        path = f"{tools}:{os.environ['PATH']}"
        failed = sandbox.recorded_run("failed", groups, PATH=path)
        lines = [line for line in failed["text"].splitlines() if "no later run can resume this run" in line]
        program.unlink(missing_ok=True)
        stopped = started_run(sandbox, "stopped", groups, PATH=path)
        try:
            running = wait_for_pids(sandbox, ("child",))
            os.kill(stopped.pid, signal.SIGTERM)
            stopped.wait(timeout=SLOW_STEP_SECONDS + 20)
            gone_at_the_end = sandbox.gone("child") and sandbox.gone("state_step")
        finally:
            stop_dispatcher(stopped)
        # No listing works in the last run, so the record module cannot confirm that its Git program left nothing.
        missing_lister_files(sandbox)
        program.unlink(missing_ok=True)
        (sandbox.stub / "events.log").unlink(missing_ok=True)
        unlisted = started_run(sandbox, "unlisted", groups, PATH=path)
        try:
            unlisted.wait(timeout=SLOW_STEP_SECONDS + 30)
            gone_without_a_listing = sandbox.gone("child")
        finally:
            stop_dispatcher(unlisted)
        text = (sandbox.stub / "run.log").read_text(encoding="utf-8")
        return {
            "a_run_whose_state_cannot_be_read_passes": failed["exit"] == 0 and failed["ran"] == ["queue_a"],
            "one_line_says_that_it_cannot_be_resumed": len(lines) == 1 and "CI_RESUME=" not in failed["text"],
            "the_program_of_the_step_ran_when_the_signal_came": running,
            "a_term_ended_the_run": stopped.returncode not in (None, 0),
            "nothing_of_the_step_is_left_after_a_term": gone_at_the_end,
            "a_program_that_is_not_confirmed_stopped_ends_the_run": unlisted.returncode == 70 and "so nothing else starts" in text,
            "no_gate_and_no_worker_started_after_it": "[timing] start gates" not in text and not (sandbox.stub / "events.log").exists(),
            "nothing_of_the_step_is_left_without_a_listing": gone_without_a_listing,
        }

    return case("state_step_leaves_nothing_behind", base, body, config=document, durations=durations)


def state_step_status(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        ends = sandbox.stub / "state_end.sh"
        ends.write_text(STATE_END, encoding="utf-8")
        ends.chmod(0o755)
        raised, failed, late = (
            sandbox.recorded_run(f"end_{end}", groups, STUB_RECORDS=str(ends), STUB_STATE_END=str(end)) for end in (1, RECORDS_FAILED, RECORDS_LATE)
        )

        def went_on(run: dict[str, Any]) -> bool:
            return run["exit"] == 0 and run["ran"] == ["queue_a"]

        return {
            "a_step_that_ended_with_an_error_of_its_own_ends_the_run_before_any_gate": raised["exit"] not in (None, 0)
            and "[timing] start gates" not in raised["text"]
            and raised["ran"] == []
            and "ended with status 1" in raised["text"],
            "the_run_goes_on_after_a_step_that_failed_by_itself": went_on(failed),
            "the_run_goes_on_after_a_step_past_its_limit": went_on(late),
            "the_identity_of_a_step_that_did_not_pass_is_not_used": all(
                "no later run can resume this run" in run["text"] and "CI_RESUME=" not in run["text"] for run in (failed, late)
            ),
        }

    return case("run_goes_on_only_after_a_state_step_that_passed_or_failed_by_itself", base, body, config=document, durations=durations)


def slow_git(sandbox: Sandbox) -> str:
    """Put the Git stand-in on a PATH for a run with records, and return that PATH."""
    tools = sandbox.root / "data/tools"
    tools.mkdir()
    (tools / "git").write_text(SLOW_GIT, encoding="utf-8")
    (tools / "git").chmod(0o755)
    return f"{tools}:{os.environ['PATH']}"


def ended_state_step(sandbox: Sandbox, name: str, path: str, moment: str, number: int, group: bool = False, git_seconds: float = 0.0) -> dict[str, Any]:
    """Run the dispatcher and send a signal to its state step (or to the group of the dispatcher, as a terminal does) at a moment of the step. Signal 0 sends
    nothing. The case fails, and nothing is sent, when the step does not come to its moment or the target is no process of the sandbox. The result: the status
    of the step that the dispatcher saw, what was left, and whether a gate or a worker started."""
    calls, log, hold = sandbox.stub / "git_calls", sandbox.stub / "run.log", sandbox.stub / "hold_step"
    if moment == "starting":
        hold.touch()
    for left in (calls, sandbox.stub / "child.pid", sandbox.stub / "state_step.pid", sandbox.stub / "events.log"):
        left.unlink(missing_ok=True)
    (sandbox.stub / "git_seconds").write_text(str(git_seconds), encoding="utf-8")

    def last_call() -> str:
        return calls.read_text(encoding="utf-8").splitlines()[-1] if calls.exists() else ""

    dispatcher = started_run(sandbox, name, "queue_a", PATH=path)
    try:
        met = wait_for_pids(sandbox, ("state_step",) if moment == "starting" else ("state_step", "child"))
        if moment == "reading":
            end = time.monotonic() + 30
            while time.monotonic() < end and dispatcher.poll() is None and not last_call().startswith("ls-files --others"):
                time.sleep(0.02)
            time.sleep(0.2)
            met = last_call().startswith("ls-files --others")
        target = dispatcher.pid if group else sandbox.pid("state_step")
        if not met or target is None:
            raise ValueError(f"no signal was sent: the step did not come to the moment {moment}")
        if number:
            if target not in processes_in(sandbox.root):
                raise ValueError(f"no signal was sent: {target} is no process of the sandbox")
            if moment == "starting":
                # A listing takes longer than the start of the step, so the step waited for it.
                hold.unlink()
                time.sleep(0.05)
            (os.killpg if group else os.kill)(target, number)
        ended = all_gone_within(sandbox, ("state_step",), 5 if number else 30) is not None
        read = moment == "starting" or all_gone_within(sandbox, ("child",), git_seconds + 5) is not None
        with contextlib.suppress(TimeoutExpired):
            dispatcher.wait(timeout=60)
    finally:
        stop_dispatcher(dispatcher)
    text = log.read_text(encoding="utf-8")
    named = re.search(r"ended with status (\d+), so nothing else starts", text)
    went_on = dispatcher.returncode == 0 and "no later run can resume this run" in text and "CI_RESUME=" not in text and bool(queue_spans(sandbox))
    return {
        "status": int(named.group(1)) if named else RECORDS_LATE if "Alarm clock" in text else None,
        "nothing_left": ended and read,
        "went_on": went_on,
        "stopped": dispatcher.returncode not in (None, 0) and "[timing] start gates" not in text and not (sandbox.stub / "events.log").exists(),
    }


def signals_to_the_state_step(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        resume_setup(sandbox, ("queue_a",))
        path = slow_git(sandbox)
        table = {
            (number.name, moment): ended_state_step(sandbox, f"{number.name}_{moment}", path, moment, number, git_seconds=1.5 if moment == "waiting" else 0)
            for number in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT, signal.SIGALRM)
            for moment in ("starting", "waiting", "reading")
        }
        # Python itself ends with status 1 when an interrupt comes while it loads its site module.
        statuses = {(name, moment): {128 + signal.Signals[name], *((1,) if (name, moment) == ("SIGINT", "starting") else ())} for name, moment in table}
        stops = [row for (name, _), row in table.items() if name != "SIGALRM"]
        terminal = ended_state_step(sandbox, "terminal", path, "waiting", signal.SIGINT, group=True, git_seconds=1.5)
        return {
            "the_status_names_the_signal": all(table[key]["status"] in wanted for key, wanted in statuses.items()),
            "no_gate_and_no_worker_started_after_a_stop": all(row["stopped"] for row in (*stops, terminal)),
            "the_run_went_on_after_the_alarm": all(row["went_on"] for (name, _), row in table.items() if name == "SIGALRM"),
            "the_step_and_its_reading_program_ended": all(row["nothing_left"] for row in (*table.values(), terminal)),
            "statuses": ", ".join(f"{name} {moment} {row['status']}" for (name, moment), row in table.items()),
        }

    return case("signal_ends_the_state_step_at_any_moment", base, body, config=document, durations=durations)


def limit_and_interrupt_of_the_state_step(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        resume_setup(sandbox, ("queue_a",))
        path = slow_git(sandbox)
        module = sandbox.root / "scripts/quality/ci_run_records.py"
        text = module.read_text(encoding="utf-8")
        module.write_text(text.replace("COMMAND_SECONDS = 300", "COMMAND_SECONDS = 2"), encoding="utf-8")
        # The step starts from a shell that ignores the alarm, so it would ignore it too.
        (sandbox.stub / "ignored_alarm").touch()
        late = ended_state_step(sandbox, "late", path, "waiting", 0, git_seconds=4)
        (sandbox.stub / "ignored_alarm").unlink()
        module.write_text(text, encoding="utf-8")
        # No listing works, so a cleanup after the interrupt could not confirm its stop and would end the step with status 70.
        missing_lister_files(sandbox)
        interrupted = ended_state_step(sandbox, "interrupted", path, "waiting", signal.SIGINT, git_seconds=1.5)
        return {
            "the_alarm_of_the_step_ended_it": late["status"] == RECORDS_LATE and late["nothing_left"],
            "the_run_went_on_after_the_limit": late["went_on"],
            "an_interrupt_ends_the_step_without_a_cleanup": interrupted["status"] == 128 + signal.SIGINT,
            "no_gate_and_no_worker_started_after_the_interrupt": interrupted["stopped"],
        }

    return case("limit_and_interrupt_end_the_state_step_at_once", base, body, config=document, durations=durations)


def signals_reach_only_processes_of_the_case(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        resume_setup(sandbox, ("queue_a",))
        path, launcher = slow_git(sandbox), sandbox.root / "bin_python"
        text, note = launcher.read_text(encoding="utf-8"), 'echo $$ >"$STUB_DIR/state_step.pid"'
        send = os.kill
        sent: list[int] = []

        def noted(pid: int, number: int) -> None:
            """The signal of the runs below is noted and never sent, so a wrong number reaches no process."""
            if number == signal.SIGUSR1:
                sent.append(pid)
            else:
                send(pid, number)

        def refused(name: str, step: str, reason: str = "is no process of the sandbox") -> bool:
            launcher.write_text(text.replace(note, step), encoding="utf-8")
            try:
                with patch.object(os, "kill", noted):
                    ended_state_step(sandbox, name, path, "starting", signal.SIGUSR1)
            except ValueError as error:
                return str(error).startswith("no signal was sent: ") and reason in str(error)
            return False

        # A process of another program: its folder is beside the sandbox, and its number is in the files that hold the numbers of the case.
        beside = sandbox.root.with_name(f"{sandbox.root.name}_beside")
        beside.mkdir()
        other = start([sys.executable, "-B", "-c", "import time; time.sleep(120)"], beside, None, new_session=True)
        leaves = 'sleep 120 & echo $! >"$STUB_DIR/left_child.pid"'
        leader = start(["/bin/bash", "-c", leaves], sandbox.root, sandbox.environment("", {}), new_session=True)
        try:
            leader.wait(timeout=30)
            (sandbox.stub / "worker.pid").write_text(f"{other.pid}\n", encoding="utf-8")
            child_was_left = sandbox.pid("left_child") is not None and not sandbox.gone("left_child")
            sandbox.cleanup()
            child_stopped = all_gone_within(sandbox, ("left_child",), 5) is not None
            leader.pid = other.pid
            stop_dispatcher(leader)
            numbers = {"zero": "echo 0", "minus_one": "echo -1", "foreign": f"echo {other.pid}", "ended": "true & wait; echo $!"}
            refusals = {f"the_number_{name}_fails_the_case": refused(name, note.replace("echo $$", step)) for name, step in numbers.items()}
            refusals["a_step_without_a_number_fails_the_case"] = refused("missing", ":", "did not come to the moment")
            time.sleep(0.2)
            spared = other.poll() is None
        finally:
            stop_dispatcher(leader)
            stop_dispatcher(other)
        return {
            "the_launcher_was_changed": note in text,
            **refusals,
            "no_signal_was_sent": sent == [],
            "a_process_outside_the_sandbox_is_spared": spared,
            "a_child_whose_group_leader_has_ended_is_stopped": child_was_left and child_stopped,
            "numbers": str(sent),
        }

    return case("signals_reach_only_processes_that_the_case_started", base, body, config=document, durations=durations)


def ended_record_commands(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        # A TERM comes between the two halves of the text of each record that the file stopped_writes names.
        writer, stopped_writes = sandbox.root / "scripts/quality/case_shards.py", sandbox.stub / "stopped_writes"
        whole = "                handle.write(text)\n"
        half = (
            f"                if path.name in Path({str(stopped_writes)!r}).read_text().split():\n"
            "                    handle.write(text[: len(text) // 2])\n"
            "                    handle.flush()\n"
            f"                    os.kill(os.getpid(), {int(signal.SIGTERM)})\n"
        )
        source = writer.read_text(encoding="utf-8")
        writer.write_text(source.replace(whole, half + whole), encoding="utf-8")
        sandbox.commit()
        ended = sandbox.stub / "ended_command.sh"
        ended.write_text(ENDED_COMMAND, encoding="utf-8")
        ended.chmod(0o755)

        def run(name: str, resume: str = "", writes: str = "", command: str = "none") -> dict[str, Any]:
            stopped_writes.write_text(writes, encoding="utf-8")
            (sandbox.stub / "ended_command").write_text(command, encoding="utf-8")
            return sandbox.recorded_run(name, groups, resume=resume, STUB_RECORDS=str(ended))

        def files(name: str) -> set[str]:
            """The records of a run folder, and the kind of each half record that a stop left beside them."""
            found = {path.name for path in (sandbox.runs / name).rglob("*.json*")}
            return {file if file.endswith(".json") else f"{file.split('.json.')[0]}.partial" for file in found}

        first = run("first", writes="queue_a.json run.json")
        second = run("second", resume="first")
        taken = run("taken", resume="second", writes="queue_b.json")
        started = run("started", writes="state.json")
        checked = run("checked", resume="second", command="check")
        named = run("named", resume="second", command="name")
        return {
            "the_writer_was_changed": whole in source,
            "a_stopped_end_and_finish_leave_no_record": files("first") == {"state.json", "queue_b.json", "queue_a.partial", "run.partial"},
            "they_do_not_change_the_result_of_the_run": first["exit"] == 0 and "the final record of the run was not written" in first["text"],
            "only_the_worker_without_its_record_runs_again": second["exit"] == 0 and second["ran"] == ["queue_a"],
            "a_stopped_takeover_ends_the_run": taken["exit"] == 1 and taken["ran"] == [] and "queue_b.json" not in files("taken"),
            "a_stopped_start_ends_the_run_before_any_gate": started["exit"] not in (None, 0)
            and files("started") == {"state.partial"}
            and "[timing] start gates" not in started["text"],
            "a_resumed_run_whose_check_did_not_finish_fails": failed_after(checked, [], "the check of them did not finish"),
            "a_run_whose_name_was_not_read_stops": named["exit"] == 1 and named["ran"] == [] and not (sandbox.runs / "named").exists(),
        }

    return case("record_command_that_a_signal_ends_leaves_nothing_to_accept", base, body, config=document, durations=durations)


def resume_checks_at_the_end(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        new = sandbox.root / "new.txt"
        queue_settings(sandbox, exit={"queue_b": 3})
        first = sandbox.recorded_run("first", groups)
        queue_settings(sandbox, exit={"queue_b": 0}, writes={"queue_b": str(new)})
        second = sandbox.recorded_run("second", groups, resume="first")
        new.unlink()
        ordinary = sandbox.recorded_run("ordinary", groups)
        return {
            "first_run_failed": first["exit"] == 1,
            "only_the_failed_worker_ran_again": second["ran"] == ["queue_b"],
            "the_resumed_run_failed_with_the_reason": second["exit"] == 1 and "new.txt is new, changed or staged" in second["text"],
            "and_did_not_say_that_it_passed": "All local CI checks passed" not in second["text"] and second["report"].get("result") == "failed",
            "an_ordinary_run_still_passes": ordinary["exit"] == 0 and ordinary["ran"] == list(names) and ordinary["report"].get("result") == "passed",
        }

    return case("change_during_a_resumed_run_fails_it_at_the_end", base, body, config=document, durations=durations)


def resume_sees_a_change_in_the_last_step(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        acquisition_stand_in(sandbox)
        sandbox.commit()
        queue_settings(sandbox, seconds=dict.fromkeys(("acquisition_combine", *(f"acquisition_{index}" for index in range(1, 7))), 0.1))
        first = sandbox.recorded_run("first", "acquisition", CI_PART="all")
        queue_settings(sandbox, writes={"acquisition_combine": str(sandbox.root / "new.txt")})
        second = sandbox.recorded_run("second", "acquisition", resume="first", CI_PART="all")
        return {
            "first_run_passed": first["exit"] == 0 and len(first["ran"]) == 7,
            "the_resumed_run_failed_with_the_reason": failed_after(second, ["acquisition_combine"], "new.txt is new, changed or staged"),
        }

    return case("change_in_the_last_step_fails_the_resumed_run", base, body, config=hook_document())


def worker_without_evidence_runs_again(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        acquisition_stand_in(sandbox)
        sandbox.commit()
        queue_settings(sandbox, seconds=dict.fromkeys(("acquisition_combine", *(f"acquisition_{index}" for index in range(1, 7))), 0.1))
        queue_settings(sandbox, removes={"acquisition_1": str(sandbox.runs / "first/acquisition_shards/shard_1/shard_1/evidence.txt")})
        first = sandbox.recorded_run("first", "acquisition", CI_PART="all")
        queue_settings(sandbox, removes={"acquisition_1": ""})
        second = sandbox.recorded_run("second", "acquisition", resume="first", CI_PART="all")
        reason = "its evidence folder acquisition_shards/shard_1 holds no file"
        return {
            "the_shard_passed_and_the_run_failed": first["exit"] == 1 and sandbox.record("first", "acquisition_shard_1").get("result") == "passed",
            "the_reason_is_named": f"Not reused acquisition_shard_1: {reason}" in second["text"],
            "only_that_shard_ran_again": second["exit"] == 0 and second["ran"] == ["acquisition_1", "acquisition_combine"],
        }

    return case("worker_that_left_no_evidence_runs_again", base, body, config=hook_document())


def resume_refuses_damaged_records(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:5]
    document, durations = queue_document(12, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        queue_settings(sandbox, exit={"queue_b": 3, "queue_c": 3})
        first = sandbox.recorded_run("first", groups)
        records = sandbox.runs / "first/workers"
        whole = (records / "queue_a.json").read_text(encoding="utf-8")
        (records / "queue_a.json").write_text(whole[: len(whole) // 2], encoding="utf-8")
        failed = (records / "queue_b.json").read_text(encoding="utf-8")
        (records / "queue_b.json").write_text(failed.replace('"failed"', '"passed"').replace('"reusable": false', '"reusable": true'), encoding="utf-8")
        shutil.copy2(records / "queue_d.json", records / "queue_c.json")
        (records / "queue_e.json").unlink()
        queue_settings(sandbox, exit={"queue_b": 0, "queue_c": 0})
        second = sandbox.recorded_run("second", groups, resume="first")
        return {
            "first_run_failed": first["exit"] == 1,
            "second_run_passed": second["exit"] == 0,
            "cut_short_record_runs_again": "queue_a" in second["ran"] and "Not reused queue_a: the record is damaged" in second["text"],
            "edited_record_runs_again": "queue_b" in second["ran"] and "Not reused queue_b: the record is damaged" in second["text"],
            "record_of_another_worker_runs_again": "queue_c" in second["ran"] and "Not reused queue_c: the record belongs to queue_d" in second["text"],
            "whole_record_is_reused": "queue_d" not in second["ran"],
            "worker_without_a_record_runs_again": "queue_e" in second["ran"] and "Not reused queue_e: it has no record" in second["text"],
        }

    return case("resume_refuses_a_damaged_record", base, body, config=document, durations=durations)


def resume_after_a_signal(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        queue_settings(sandbox, never_ends={"queue_b": True})
        dispatcher = started_run(sandbox, "first", groups)
        try:
            end = time.monotonic() + 30
            while time.monotonic() < end and not (sandbox.record("first", "queue_a") and (sandbox.stub / "beat_queue_b").exists()):
                time.sleep(0.05)
            os.kill(dispatcher.pid, signal.SIGTERM)
            dispatcher.wait(timeout=20)
        finally:
            stop_dispatcher(dispatcher)
        stopped = sandbox.record("first", "queue_b")
        queue_settings(sandbox, never_ends={"queue_b": False})
        second = sandbox.recorded_run("second", groups, resume="first")
        return {
            "the_signal_ended_the_run": dispatcher.returncode not in (None, 0),
            "ended_worker_kept_its_record": sandbox.record("first", "queue_a").get("result") == "passed",
            "stopped_worker_has_no_passed_record": stopped.get("result") != "passed",
            "second_run_passed": second["exit"] == 0,
            "only_the_stopped_worker_ran_again": second["ran"] == ["queue_b"],
        }

    return case("run_stopped_by_a_signal_leaves_records_to_reuse", base, body, config=document, durations=durations)


def acquisition_stand_in(sandbox: Sandbox) -> None:
    entry = sandbox.root / "scripts/acquisition/run_checks.sh"
    entry.parent.mkdir()
    entry.write_text(
        'folder="$ACQUISITION_SHARD_DIR${ACQUISITION_SHARD:+/shard_${ACQUISITION_SHARD%%/*}}"\n'
        f'exec {PYTHON} -B "$STUB_DIR/shard_item.py" acquisition --directory "$folder" '
        '${ACQUISITION_SHARD:+--shard "$ACQUISITION_SHARD"} ${ACQUISITION_SHARD_COUNT:+--count "$ACQUISITION_SHARD_COUNT"}\n',
        encoding="utf-8",
    )


def resume_combines_kept_shards(base: Path) -> dict[str, Any]:
    document = hook_document()
    document["hook_shards"]["samples"] = 2
    document["feature_shards"] = {"sources": 2, "columns": 1}
    document["policy_shards"] = {"script_defects": 1, "role_boundary_checks": 1, "role_boundary_defects": 2}
    always = ["hook_code", "hook_documentation", "hook_lock", "hook_orphans", "hook_privacy"]
    combines = ["acquisition_combine", "columns_combine", "policy_script_defects_combine", "role_boundary_checks_combine", "role_boundary_defects_combine"]
    combines += ["samples_combine", "sources_combine"]

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        shutil.copy2(ROOT / "scripts/ci/groups/lakehouse_features.sh", sandbox.root / "scripts/ci/groups/lakehouse_features.sh")
        (sandbox.root / "scripts/ci/groups/configuration_policy_checks.sh").write_text("configuration_policy_checks() { true; }\n", encoding="utf-8")
        acquisition_stand_in(sandbox)
        sqlfluff = sandbox.root / ".tools/sqlfluff/bin/python"
        sqlfluff.parent.mkdir(parents=True)
        sqlfluff.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
        sqlfluff.chmod(0o755)
        # The stand-in hook items write their shard evidence too.
        (sandbox.stub / "hook_item.py").write_text(HOOK_SHARD_ITEM, encoding="utf-8")
        for name in (*always, *combines, *(f"acquisition_{index}" for index in range(1, 7))):
            queue_settings(sandbox, seconds={name: 0.1})
        sandbox.commit()
        groups = "acquisition configuration_policy_checks lakehouse_features repository_hooks"
        first = sandbox.recorded_run("first", groups, CI_PART="all")
        second = sandbox.recorded_run("second", groups, resume="first", CI_PART="all")
        damaged = sandbox.runs / "second/policy_shards/role_boundary_defects/shard_2/evidence.txt"
        damaged.write_text("another result\n", encoding="utf-8") if damaged.exists() else None
        third = sandbox.recorded_run("third", groups, resume="second", CI_PART="all")
        shards = {name for name in first["ran"] if re.search(r"_\d+$", name)}
        return {
            "first_run_passed": first["exit"] == 0,
            "every_kind_of_shard_ran": len(shards) == 6 + 2 + 3 + 4,
            "second_run_passed": second["exit"] == 0 and "All local CI checks passed" in second["text"],
            "no_combining_step_refused_the_run_of_a_shard": "belongs to another CI run" not in second["text"],
            "no_shard_ran_again": not shards & set(second["ran"]),
            "every_combining_step_ran_again": set(combines) <= set(second["ran"]),
            "every_hook_partition_ran_again": set(always) <= set(second["ran"]),
            "the_gates_ran_again": "[timing] end gates: privacy scan" in second["text"] and "[timing] end gates: secret scan" in second["text"],
            "nothing_else_ran_again": set(second["ran"]) == {*always, *combines},
            "shard_with_damaged_evidence_ran_again": third["exit"] == 0 and set(third["ran"]) == {*always, *combines, "role_boundary_defects_2"},
            "damaged_evidence_is_named": "Not reused policy_role_boundary_defects_2: its evidence" in third["text"],
            "ran_again": " ".join(second["ran"]),
        }

    return case("resume_combines_the_kept_shards_and_runs_the_gates", base, body, config=document)


def failed_takeover_leaves_no_evidence(base: Path) -> dict[str, Any]:
    document = hook_document()
    document["hook_shards"]["samples"] = 2

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        (sandbox.stub / "hook_item.py").write_text(HOOK_SHARD_ITEM, encoding="utf-8")
        names = ("samples_1", "samples_2", "samples_combine", "hook_code", "hook_documentation", "hook_lock", "hook_orphans", "hook_privacy")
        queue_settings(sandbox, seconds=dict.fromkeys(names, 0.1))
        # A named pipe has a digest and cannot be copied, so the copy of the evidence of this shard ends halfway.
        queue_settings(sandbox, pipes={"samples_1": str(sandbox.runs / "first/hooks/samples/shard_1/pipe")})
        first = sandbox.recorded_run("first", "repository_hooks", CI_PART="all")
        queue_settings(sandbox, pipes={"samples_1": ""})
        # The copy takes the rights of its folder too, so no file of a half copy can be removed.
        shard = sandbox.runs / "first/hooks/samples/shard_1"
        shard.chmod(0o500)
        second = sandbox.recorded_run("second", "repository_hooks", resume="first", CI_PART="all")
        for folder in (shard, *(path for path in (sandbox.runs / "second").rglob("*") if path.is_dir() and not path.is_symlink())):
            folder.chmod(0o700)
        return {
            "first_run_passed": first["exit"] == 0,
            "the_copy_failed": "Not reused hook_samples_1: " in second["text"] and "Reused hook_samples_2: " in second["text"],
            "the_shard_ran_again": "samples_1" in second["ran"] and "samples_2" not in second["ran"],
            "no_combining_step_read_the_half_copy": "shard 1 of samples has other evidence" not in second["text"],
            "second_run_passed": second["exit"] == 0,
        }

    return case("takeover_that_fails_leaves_no_evidence", base, body, config=document)


def resume_has_its_own_folder(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        folders = sandbox.root / "data/e2e/quality"
        first = sandbox.recorded_run("first", groups, QUALITY_ARTIFACT_DIR="")
        earlier = {path.name for path in folders.iterdir()}
        second = sandbox.recorded_run("second", groups, QUALITY_ARTIFACT_DIR="", CI_RESUME=str(folders / min(earlier, default="none")))
        states = [json.loads(path.read_text(encoding="utf-8")) for path in folders.glob("*/state.json")]
        return {
            "first_run_passed": first["exit"] == 0 and len(earlier) == 1,
            "second_run_reused_and_passed": second["exit"] == 0 and second["ran"] == [],
            "the_name_did_not_stop_the_takeover": "the settings changed since the run in CI_RESUME started" not in second["text"],
            "each_run_has_its_own_folder_and_identity": len(states) == 2 and len({state["run"] for state in states}) == 2,
            "both_runs_have_the_name_of_the_first": {state["name"] for state in states} == earlier,
        }

    return case("resumed_run_keeps_the_name_and_has_its_own_folder", base, body, config=document, durations=durations)


def resume_keeps_launcher_shards(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        settings = sandbox.root / ".env"
        settings.write_text("NAME=first\n", encoding="utf-8")
        queue_settings(sandbox, seconds={"launcher_shard_1": 0.1, "launcher_shard_2": 0.1}, exit={"launcher_shard_2": 3})
        first = sandbox.recorded_run("first", "launcher", CI_PART="launcher")
        queue_settings(sandbox, exit={"launcher_shard_2": 0})
        second = sandbox.recorded_run("second", "launcher", resume="first", CI_PART="launcher")
        queue_settings(sandbox, writes={"launcher_shard_2": str(settings)})
        edited = sandbox.recorded_run("edited", "launcher", resume="first", CI_PART="launcher")
        return {
            "first_run_failed_on_the_shard": first["exit"] == 1 and "Local CI failed in: launcher E2E shard 2/2" in first["text"],
            "both_shards_ran_first": first["ran"] == ["launcher_shard_1", "launcher_shard_2"],
            "second_run_passed": second["exit"] == 0 and "The launcher part passed" in second["text"],
            "only_the_failed_shard_ran_again": second["ran"] == ["launcher_shard_2"],
            "the_reused_shard_is_named": "Reused launcher_shard_1: " in second["text"],
            "a_lasting_change_by_a_shard_fails_the_run": failed_after(edited, ["launcher_shard_2"], "the ignored input files changed"),
        }

    return case("resume_reuses_a_launcher_shard_that_passed", base, body)


def slow_takeover_is_outside_the_launcher_limit(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        sandbox.keep_records()
        queue_settings(sandbox, seconds={"launcher_shard_1": 0.1, "launcher_shard_2": 0.1}, exit={"launcher_shard_2": 3})
        # The takeover alone takes longer than the limit of the shards. The limit is a setting, so both runs have it.
        settings = {"CI_PART": "launcher", "CI_LAUNCHER_LIMIT_SECONDS": str(SLOW_STEP_SECONDS - 1)}
        first = sandbox.recorded_run("first", "launcher", **settings)
        queue_settings(sandbox, exit={"launcher_shard_2": 0})
        (sandbox.stub / "slow_takeover").touch()
        second = sandbox.recorded_run("second", "launcher", resume="first", **settings)
        return {
            "first_run_failed_on_the_shard": first["exit"] == 1 and "Local CI failed in: launcher E2E shard 2/2" in first["text"],
            "one_shard_was_taken_over": "Reused launcher_shard_1: " in second["text"],
            "no_shard_ran_past_its_deadline": "ran past its deadline" not in second["text"],
            "second_run_passed": second["exit"] == 0 and second["ran"] == ["launcher_shard_2"],
        }

    return case("slow_takeover_does_not_use_up_the_launcher_limit", base, body)


def resume_refusals(base: Path) -> dict[str, Any]:
    document, durations = queue_document(4, {"queue_a": (1, 1.0)})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, ("queue_a",))
        missing = sandbox.recorded_run("new", groups, resume="missing")
        first = sandbox.recorded_run("first", groups)
        same = sandbox.recorded_run("first", groups, resume="first")
        hosted = sandbox.recorded_run("hosted", groups, resume="first", GITHUB_ACTIONS="true")
        return {
            "folder_without_records_is_refused": missing["exit"] == 2 and "CI_RESUME must name the run folder" in missing["text"],
            "first_run_passed": first["exit"] == 0,
            "own_folder_is_refused": same["exit"] == 2 and "set QUALITY_ARTIFACT_DIR to a new folder" in same["text"],
            "hosted_run_is_refused": hosted["exit"] == 2 and "CI_RESUME is for local runs" in hosted["text"],
            "no_worker_started": not missing["ran"] and not same["ran"] and not hosted["ran"],
        }

    return case("resume_refuses_a_folder_it_cannot_use", base, body, config=document, durations=durations)


def run_owns_its_folder(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        resume_setup(sandbox, names)
        refusal = "is not empty, or it cannot be written: set QUALITY_ARTIFACT_DIR to a new folder"
        queue_settings(sandbox, exit={"queue_a": 3})
        first = sandbox.recorded_run("first", "queue_a")
        held = {path: path.read_bytes() for path in (sandbox.runs / "first").rglob("*.json")}
        # Evidence without a record of a run: shard 6 holds a manifest of shard 1, which the combining step would copy over the one of this run.
        evidence = sandbox.runs / "evidence/acquisition_shards/shard_6/shard_1_of_6.json"
        evidence.parent.mkdir(parents=True)
        evidence.write_text("{}\n", encoding="utf-8")
        unowned = sandbox.recorded_run("evidence", "queue_b")
        (sandbox.runs / "hidden").mkdir()
        (sandbox.runs / "hidden/.coverage").touch()
        hidden = sandbox.recorded_run("hidden", "queue_b")
        (sandbox.runs / "empty").mkdir()
        empty = sandbox.recorded_run("empty", "queue_b")
        queue_settings(sandbox, exit={"queue_a": 0})
        again = sandbox.recorded_run("first", "queue_b")
        kept = {path: path.read_bytes() for path in (sandbox.runs / "first").rglob("*.json")}
        # The record of the failed worker of another run comes into the folder of a run while it runs.
        foreign = sandbox.runs / "second/workers/queue_a.json"
        queue_settings(sandbox, copies={"queue_b": f"{sandbox.runs / 'first/workers/queue_a.json'} {foreign}"})
        second = sandbox.recorded_run("second", "queue_b")
        return {
            "first_run_failed": first["exit"] == 1 and bool(held),
            "a_second_run_in_the_folder_is_refused": again["exit"] == 2 and refusal in again["text"] and again["ran"] == [],
            "a_folder_with_evidence_and_no_record_is_refused": unowned["exit"] == 2 and refusal in unowned["text"] and unowned["ran"] == [],
            "a_folder_with_a_hidden_file_is_refused": hidden["exit"] == 2 and hidden["ran"] == [],
            "the_evidence_is_untouched": [path.name for path in evidence.parents[2].rglob("*") if path.is_file()] == [evidence.name],
            "an_empty_folder_is_taken": empty["exit"] == 0 and empty["ran"] == ["queue_b"],
            "the_records_of_the_first_run_are_untouched": kept == held,
            "second_run_passed": second["exit"] == 0 and foreign.exists(),
            "its_final_record_reads_only_its_own": [row["worker"] for row in second["report"].get("workers", [])] == ["queue_b"],
        }

    return case("run_owns_its_folder_and_reads_only_its_own_records", base, body, config=document, durations=durations)


def resume_stays_out_of_the_environment(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        queue_settings(sandbox, exit={"queue_b": 3})
        first = sandbox.recorded_run("first", groups)
        queue_settings(sandbox, exit={"queue_b": 0})
        second = sandbox.recorded_run("second", groups, resume="first")
        seen = sandbox.stub / "resume_seen"
        return {
            "first_run_failed": first["exit"] == 1,
            "second_run_reused_and_passed": second["exit"] == 0 and second["ran"] == ["queue_b"],
            "no_gate_worker_or_helper_saw_the_option": not seen.exists(),
            "no_worker_saw_the_folder_of_the_run": not (sandbox.stub / "run_folder_seen").exists(),
            "seen": seen.read_text(encoding="utf-8")[:300] if seen.exists() else "",
        }

    return case("resume_option_reaches_no_gate_and_no_worker", base, body, config=document, durations=durations)


def slow_record_does_not_delay_a_deadline(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        groups = resume_setup(sandbox, names)
        # queue_b ends after its deadline and before the record of queue_a is written.
        queue_settings(sandbox, seconds={"queue_b": LIMIT_SECONDS + 2.5})
        (sandbox.stub / "slow_records").touch()
        run = sandbox.recorded_run("first", groups, CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            "the_run_failed_on_the_deadline": run["exit"] == 1 and f"queue_b (deadline {LIMIT_SECONDS} s)" in run["text"],
            "the_worker_was_stopped": "queue_b end" not in (sandbox.stub / "events.log").read_text(encoding="utf-8"),
            "the_slow_record_was_kept": sandbox.record("first", "queue_a").get("result") == "passed",
        }

    return case("slow_record_does_not_delay_the_deadline_of_another_worker", base, body, config=document, durations=durations)


def slow_stop_does_not_delay_a_deadline(base: Path) -> dict[str, Any]:
    names = QUEUE_GROUPS[:2]
    document, durations = queue_document(4, {name: (1, 1.0) for name in names})

    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # queue_a ends in time. queue_b runs past its deadline and ends by itself while the dispatcher still stops the session of queue_a.
        queue_settings(sandbox, seconds={"queue_a": 0.1, "queue_b": LIMIT_SECONDS + 2})
        (sandbox.stub / "slow_stops").touch()
        run = sandbox.run(groups=" ".join(names), timeout=90, CI_WORKER_LIMIT_SECONDS=str(LIMIT_SECONDS))
        return {
            "the_run_failed_on_the_deadline": run["exit"] == 1 and f"queue_b (deadline {LIMIT_SECONDS} s)" in run["text"],
            "the_worker_in_time_passed": "queue_a (deadline" not in run["text"],
        }

    return case("slow_stop_does_not_delay_the_deadline_of_another_worker", base, body, config=document, durations=durations)


def settling_signals_only_its_own(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        # The number of a step that has ended can belong to another program. The exact function of the dispatcher gets the number of a process that is not a
        # child of its shell, beside a step of its own that never ends.
        helpers = sandbox_function(sandbox, r"^((?:is_running_child\(\) \{.*?^\}\n.*?)?settle_records\(\) \{\n.*?^\})")
        command = [sys.executable, "-B", "-c", "import time; time.sleep(60)"]
        other = start(command, sandbox.root, None, new_session=True)
        call = f"{shlex.join(command)} </dev/null &\nown=$!\nrecord_pids=({other.pid} $own)\nrecord_wait=1\nsettle_records\n"
        call += 'if kill -0 "$own" 2>/dev/null; then echo own step left; else echo own step stopped; fi\n'
        (sandbox.root / "settle.sh").write_text(f"set -euo pipefail\n{helpers}\n{call}", encoding="utf-8")
        try:
            done = run_command("/bin/bash", ["settle.sh"], cwd=sandbox.root, timeout=30)
            time.sleep(0.2)
            alive_after = other.poll() is None
        finally:
            stop_dispatcher(other)
        return {
            "the_function_ended": done.returncode == 0,
            "process_with_the_number_of_a_record_step_is_alive": alive_after,
            "own_step_past_the_wait_is_stopped": "own step stopped" in done.stdout and "was not written within 1 s" in done.stderr,
        }

    return case("end_of_a_run_signals_only_its_own_record_steps", base, body)


def cleanup_is_proven_or_ends_the_program(base: Path) -> dict[str, Any]:
    def body(sandbox: Sandbox) -> dict[str, bool | str | float]:
        send, listing = os.kill, processes_in
        children: dict[str, Any] = {}
        later: list[str] = []
        listed: list[dict[int, str]] = []

        def child_in(folder: Path, name: str) -> dict[str, bool | str | float]:
            children[name] = start(["/bin/sleep", "120"], folder, None, new_session=True)
            return {"started": True}

        def was_killed(name: str) -> bool:
            with contextlib.suppress(TimeoutExpired):
                children[name].wait(timeout=5)
            return bool(children[name].returncode == -signal.SIGKILL)

        def held(pid: int, number: int) -> None:
            """The KILL of the child of the case "leaves" is never sent, so it stays. That of the case "interrupted" is an interrupt of this program."""
            name = next((name for name, child in children.items() if child.pid == pid and number == signal.SIGKILL), "")
            if name == "interrupted":
                signal.raise_signal(signal.SIGINT)
            elif name != "leaves":
                send(pid, number)

        def later_case(_: Path) -> dict[str, Any]:
            later.append("started")
            return {"case": "later", "passed": True}

        def planted_body(inner: Sandbox, name: str) -> dict[str, bool | str | float]:
            """A case that starts one child. The case "leaves" ends with an error of its own before the cleanup."""
            checks = child_in(inner.root, name)
            if name == "leaves":
                raise OSError("the error before the cleanup")
            return checks

        def program(*names: str, folder: Path, seconds: float) -> tuple[int | str, str]:
            """This program again, in this process: the planted cases ``names``, the parent ``folder`` of its scratch folder and the ``seconds`` of a cleanup.
            The status is the name of the exception when one ended it."""
            said = io.StringIO()
            planted = {name: lambda inner_base, name=name: case(name, inner_base, lambda inner: planted_body(inner, name)) for name in names}
            with (
                patch.object(sys, "argv", ["", *names]),
                patch.dict(CASES, {**planted, "later": later_case}),
                patch.object(tempfile, "tempdir", str(folder)),
                patch.object(os, "kill", held),
                patch.object(sys.modules[__name__], "CLEANUP_SECONDS", seconds),
                contextlib.redirect_stderr(said),
            ):
                try:
                    return main(), said.getvalue()
                except (KeyboardInterrupt, PermissionError) as error:
                    return type(error).__name__, said.getvalue()

        def kept(said: str) -> Path:
            """The scratch folder that the program names once, or a folder that does not exist."""
            named = re.findall(r"the scratch folder (.+) stays for", said)
            return Path(named[0]) if len(named) == 1 else sandbox.root / "missing"

        def refused(kind: type[Exception], call: Callable[[], object], listing: str = "") -> bool:
            """``call`` raises ``kind`` while the stand-in ``listing`` is the lsof on PATH."""
            (sandbox.root / "listing").mkdir(exist_ok=True)
            (sandbox.root / "listing/lsof").write_text(f"#!/bin/bash\n{listing}\n", encoding="utf-8")
            (sandbox.root / "listing/lsof").chmod(0o755)
            path = {"PATH": f"{sandbox.root / 'listing'}{os.pathsep}{os.environ['PATH']}"} if listing else {}
            try:
                with patch.dict(os.environ, path), patch.object(sys.modules[__name__], "CLEANUP_SECONDS", 2):
                    call()
            except kind:
                return True
            return False

        def misses_a_child(folder: Path, seconds: float) -> dict[int, str]:
            """The first listing shows nothing, and the next ones are real."""
            listed.append(listing(folder, seconds) if listed else {})
            return listed[-1]

        def ends_late(folder: Path, seconds: float) -> dict[int, str]:
            """No listing shows a process, and every one after the first ends past the limit."""
            time.sleep(seconds + 0.1 if listed else 0)
            listed.append({})
            return {}

        disk, given = sandbox.root / "CaseTest", sandbox.root / "casetest"
        disk.mkdir()
        same = given.exists()
        checks: dict[str, bool | str | float] = {} if same else {"other_capitals": "left out: this file system tells capitals apart"}
        status, said = program("leaves", "later", folder=disk, seconds=2)
        checks |= {
            "a_process_that_stays_ends_the_program_with_status_70": status == UNCONFIRMED_EXIT_STATUS,
            "the_process_and_its_folder_are_named": f"{children['leaves'].pid} in {kept(said) / 'leaves'}" in said,
            "the_scratch_folder_stays": (kept(said) / "leaves").is_dir(),
            "the_error_before_the_cleanup_is_shown": "OSError: the error before the cleanup" in said,
        }
        status, said = program("stops", "interrupted", "later", folder=given if same else disk, seconds=CLEANUP_SECONDS)
        checks |= {
            "a_child_in_a_folder_given_with_other_capitals_is_stopped": was_killed("stops"),
            "an_interrupt_during_a_cleanup_keeps_the_folder": status == "KeyboardInterrupt" and (kept(said) / "interrupted").is_dir(),
            "no_later_case_started": later == [],
        }
        for name in ("leaves", "interrupted"):
            stop_dispatcher(children[name])
        child_in(sandbox.root, "missed")
        with patch.object(sys.modules[__name__], "processes_in", misses_a_child):
            sandbox.cleanup()
        checks["a_child_that_a_listing_missed_is_stopped"] = was_killed("missed")
        checks["two_empty_listings_follow_the_last_kill"] = listed[-2:] == [{}, {}]
        listed.clear()
        with patch.object(sys.modules[__name__], "processes_in", ends_late):
            checks["an_empty_listing_after_the_limit_does_not_confirm_a_cleanup"] = refused(LaunchesNotStopped, sandbox.cleanup)
        odd = sandbox.root / "line\nbreak"
        odd.mkdir()
        status, said = program("later", folder=odd, seconds=2)
        checks |= {
            "a_scratch_folder_with_a_line_break_ends_the_program_before_any_case": status == 2 and later == [] and said.count("\n") == 1,
            "and_leaves_no_folder": not any(odd.iterdir()),
            "a_folder_with_a_line_break_is_never_listed": refused(ValueError, lambda: processes_in(odd)),
        }
        closed = sandbox.root / "closed"
        closed.mkdir()
        mask = os.umask(0o111)  # a new folder is then closed to its own user
        try:
            status, said = program("later", folder=closed, seconds=2)
        finally:
            os.umask(mask)
        checks["a_scratch_folder_that_cannot_be_entered_stays_and_is_named"] = (
            status == "PermissionError" and later == [] and [kept(said)] == list(closed.iterdir())
        )
        lister = shutil.which("lsof")
        if PROC_TABLE:
            # The system does not show the folder of a process that protects itself. A stand-in refuses the folder of this child in the same way.
            child_in(sandbox.root, "protected")
            protected, read, before = children["protected"].pid, os.readlink, started_at

            def unreadable(path: str) -> str:
                if path == f"/proc/{protected}/cwd":
                    raise PermissionError(path)
                return read(path)

            with patch.object(os, "readlink", unreadable):
                checks["a_newer_process_that_cannot_be_read_is_refused"] = refused(ValueError, lambda: processes_in(sandbox.root))
                with patch.object(sys.modules[__name__], "started_at", lambda pid: 0 if pid == protected else before(pid)):
                    checks["an_older_process_that_cannot_be_read_is_left_out"] = processes_in(sandbox.root) == {}
        else:
            checks["an_empty_listing_is_refused"] = refused(ValueError, lambda: processes_in(sandbox.root), "true")
            checks["a_listing_with_status_1_is_refused"] = refused(ValueError, lambda: processes_in(sandbox.root), f'{lister} "$@"; exit 1')
            checks["a_listing_that_is_cut_off_is_refused"] = refused(ValueError, lambda: processes_in(sandbox.root), f"{lister} \"$@\" | sed '$d'")
            checks["a_listing_past_the_limit_does_not_confirm_a_cleanup"] = refused(LaunchesNotStopped, sandbox.cleanup, f'sleep 6; exec {lister} "$@"')
        return checks

    return case("cleanup_is_proven_or_ends_the_program", base, body)


CASES: dict[str, Callable[[Path], dict[str, Any]]] = {
    "worker_that_never_ends_fails_with_the_group_name": never_ends_two_workers,
    "worker_that_ignores_term_is_killed_after_the_grace_period": term_ignoring_worker,
    "single_streaming_worker_that_never_ends_fails": single_worker,
    "deadline_comes_from_the_recorded_job_limit": limit_from_config,
    "worker_without_a_limit_stops_the_run_before_any_worker": missing_limit,
    "workers_that_end_in_time_pass": workers_in_time,
    "worker_that_fails_keeps_its_name": worker_failure_keeps_its_name,
    "stop_of_the_dispatcher_leaves_no_worker": dispatcher_stop,
    "worker_using_the_launcher_leaves_no_nested_group": launcher_worker,
    "stop_of_the_dispatcher_leaves_no_nested_group": launcher_worker_dispatcher_stop,
    "worker_that_removes_the_old_registry_leaves_no_process": hiding_launcher_worker,
    "worker_is_not_stopped_before_its_limit": not_before_the_limit,
    "killed_dispatcher_leaves_no_worker": killed_dispatcher,
    "worker_does_not_start_after_the_death_of_its_dispatcher": dispatcher_dies_before_the_worker_starts,
    "completed_worker_leaves_no_descendant": completed_worker,
    "exit_trap_with_a_stalled_listing_is_bounded": trap_with_stalled_listing,
    "ended_worker_session_is_stopped_before_the_leader_exits": ended_worker_leader,
    "alarm_expiry_leaves_no_lister_or_holder": alarm_expiry,
    "deadline_stop_that_cannot_be_confirmed_is_named": unconfirmed_deadline_stop,
    "stop_helper_keeps_status_70": stop_helper_status,
    "leader_with_a_missing_lister_reports_status_70": leader_status,
    "queue_admits_at_most_the_budget_of_cores": queue_core_budget_is_the_cap,
    "queue_admits_the_longest_item_first": queue_longest_first,
    "queue_runs_an_item_larger_than_the_budget_alone": queue_oversized_item_runs_alone,
    "queue_counts_the_deadline_from_admission": queue_deadline_counts_from_admission,
    "queue_goes_on_after_a_failing_item": queue_failure_does_not_stall,
    "hosted_budget_defaults_to_nproc": hosted_budget_is_nproc,
    "worker_without_cores_stops_the_run_before_any_worker": queue_kind_without_cores,
    "hook_samples_combine_runs_after_its_shards": hook_combine_waits_for_its_shards,
    "hook_samples_combine_does_not_run_after_a_failed_shard": hook_combine_skipped_after_a_failed_shard,
    "worker_that_follows_itself_fails_by_name_instead_of_waiting": queue_that_waits_for_itself,
    "unconfirmed_deadline_stop_admits_no_waiting_worker": unconfirmed_deadline_admits_nothing,
    "unconfirmed_leader_status_70_admits_no_waiting_worker": unconfirmed_leader_admits_nothing,
    "unconfirmed_stop_stops_the_running_workers": unconfirmed_stop_stops_the_other_workers,
    "resume_reuses_what_passed_and_runs_the_rest": resume_keeps_what_passed,
    "resume_needs_the_same_clean_checkout": resume_needs_the_same_clean_checkout,
    "resume_compares_contents_and_not_size_and_time": resume_compares_contents,
    "resume_compares_the_programs_that_suites_start": resume_compares_the_programs_of_the_suites,
    "state_step_leaves_nothing_behind": state_step_leaves_nothing,
    "run_goes_on_only_after_a_state_step_that_passed_or_failed_by_itself": state_step_status,
    "signal_ends_the_state_step_at_any_moment": signals_to_the_state_step,
    "limit_and_interrupt_end_the_state_step_at_once": limit_and_interrupt_of_the_state_step,
    "signals_reach_only_processes_that_the_case_started": signals_reach_only_processes_of_the_case,
    "record_command_that_a_signal_ends_leaves_nothing_to_accept": ended_record_commands,
    "change_during_a_resumed_run_fails_it_at_the_end": resume_checks_at_the_end,
    "change_in_the_last_step_fails_the_resumed_run": resume_sees_a_change_in_the_last_step,
    "worker_that_left_no_evidence_runs_again": worker_without_evidence_runs_again,
    "resume_refuses_a_damaged_record": resume_refuses_damaged_records,
    "run_stopped_by_a_signal_leaves_records_to_reuse": resume_after_a_signal,
    "resume_combines_the_kept_shards_and_runs_the_gates": resume_combines_kept_shards,
    "takeover_that_fails_leaves_no_evidence": failed_takeover_leaves_no_evidence,
    "resumed_run_keeps_the_name_and_has_its_own_folder": resume_has_its_own_folder,
    "resume_reuses_a_launcher_shard_that_passed": resume_keeps_launcher_shards,
    "slow_takeover_does_not_use_up_the_launcher_limit": slow_takeover_is_outside_the_launcher_limit,
    "resume_refuses_a_folder_it_cannot_use": resume_refusals,
    "run_owns_its_folder_and_reads_only_its_own_records": run_owns_its_folder,
    "resume_option_reaches_no_gate_and_no_worker": resume_stays_out_of_the_environment,
    "slow_record_does_not_delay_the_deadline_of_another_worker": slow_record_does_not_delay_a_deadline,
    "slow_stop_does_not_delay_the_deadline_of_another_worker": slow_stop_does_not_delay_a_deadline,
    "end_of_a_run_signals_only_its_own_record_steps": settling_signals_only_its_own,
    "cleanup_is_proven_or_ends_the_program": cleanup_is_proven_or_ends_the_program,
}

# plant name -> (pairs of text replaced in the dispatcher, {case that must fail: the check that must be false in it}). The first plant is the plain wait
# of WV3-032: no worker is ever overdue.
# The stop plants end in "|| true": a stop that reports success, so the dispatcher forgets the worker (an unconfirmed stop keeps it for the exit trap).
PLANTS: dict[str, tuple[tuple[tuple[str, str], ...], dict[str, str]]] = {
    "no_deadline": (
        (("worker_overdue() { ((SECONDS - $1 > $2)); }", "worker_overdue() { return 1; }"),),
        {"worker_that_never_ends_fails_with_the_group_name": "run_did_not_hang"},
    ),
    "direct_process_only": (
        (('stop_sessions "$worker_grace" "$pid"', '{ kill -TERM "$pid"; sleep 1; kill -KILL "$pid"; } 2>/dev/null || true'),),
        {"worker_that_ignores_term_is_killed_after_the_grace_period": "child_that_ignores_term_gone"},
    ),
    "deadline_one_second_early": (
        (("worker_overdue() { ((SECONDS - $1 > $2)); }", "worker_overdue() { ((SECONDS - $1 >= $2)); }"),),
        {"worker_is_not_stopped_before_its_limit": "worker_alive_until_the_limit"},
    ),
    # Fix round 6: the worker's leader exits with the worker without stopping the rest of its session (accepted limit A1 before).
    "leader_exits_at_once": (
        (
            (
                "outcome = stop_sessions({os.getpid()}, float(sys.argv[2]), allow_own=True)",
                "outcome = None if status is not None else stop_sessions({os.getpid()}, float(sys.argv[2]), allow_own=True)",
            ),
        ),
        {"ended_worker_session_is_stopped_before_the_leader_exits": "descendant_gone_while_the_dispatcher_is_paused"},
    ),
    # Fix round 6: the stop helper's alarm has no handler, so it ends the helper without the unwinding (accepted limit A2 before).
    "alarm_without_unwinding": (
        (("signal.signal(signal.SIGALRM, expired)\n", ""),),
        {"alarm_expiry_leaves_no_lister_or_holder": "stalled_lister_gone_after_the_alarm"},
    ),
    # Fix round 6: a deadline stop that is not confirmed is written like a confirmed one.
    "unconfirmed_stop_not_named": (
        (('s, stop not confirmed)")', 's)")'),),
        {"deadline_stop_that_cannot_be_confirmed_is_named": "failure_names_the_group_and_the_unconfirmed_stop"},
    ),
    # Fix round 7: the stop helper, the worker's leader and the exit trap end with status 1 again instead of 70. The helper and the leader end with os._exit,
    # because the unconfirmed stop on record (scripts/process.py) would make the interpreter exit with 70 at exit anyway.
    "helper_exits_1": (
        (("sys.exit(UNCONFIRMED_EXIT_STATUS if outcome else 0)'", "import os; sys.stderr.flush(); os._exit(1 if outcome else 0)'"),),
        {"stop_helper_keeps_status_70": "helper_exit_status_is_70"},
    ),
    "leader_exits_1": (
        (
            (
                "sys.exit(UNCONFIRMED_EXIT_STATUS if outcome else (0 if status is None else status))'",
                "sys.stderr.flush(); os._exit(1 if outcome else (0 if status is None else status))'",
            ),
        ),
        {"leader_with_a_missing_lister_reports_status_70": "leader_exit_status_is_70"},
    ),
    "trap_exits_1": (
        (('exit "$unconfirmed_status"; fi; }', "exit 1; fi; }"),),
        {"deadline_stop_that_cannot_be_confirmed_is_named": "exit_status_is_70"},
    ),
    # The queue: no core budget (every worker is admitted at once), the shortest worker first, a deadline that counts from the start of the run, and a combining
    # step that does not wait for its shards.
    "no_core_budget": (
        (("if ((running_cores > 0 && running_cores + cores[candidate] > core_budget)); then break; fi", ""),),
        {"queue_admits_at_most_the_budget_of_cores": "never_more_than_the_budget"},
    ),
    "shortest_first": (
        (("((weights[index] > weights[best]))", "((weights[index] < weights[best]))"),),
        {"queue_admits_the_longest_item_first": "started_in_order_of_saved_minutes"},
    ),
    "deadline_from_the_start_of_the_run": (
        (('starts[candidate]="$SECONDS"', "starts[candidate]=0"),),
        {"queue_counts_the_deadline_from_admission": "item_after_the_wait_passed"},
    ),
    "combine_without_its_shards": (
        (("'%s' \"${hook_shard_items[*]}\"", "'%s' \"\""),),
        {"hook_samples_combine_runs_after_its_shards": "combine_started_after_every_shard_ended"},
    ),
    # The last shard is left out of the plan: the combining case must see that one shard did not run.
    "last_shard_left_out": (
        (
            (
                "for ((hook_index = 1; hook_index <= hook_sample_shards; hook_index++)); do",
                "for ((hook_index = 1; hook_index < hook_sample_shards; hook_index++)); do",
            ),
        ),
        {"hook_samples_combine_runs_after_its_shards": "every_shard_and_the_combining_step_ran"},
    ),
    # The queue goes on after a stop that is not confirmed (the review reproduction): the waiting worker starts beside the surviving member.
    "admission_after_an_unconfirmed_stop": (
        (("    if ((halt)); then\n", "    if ((halt == 99)); then\n"), ("if ((halt == 0)); then running_cores=", "if ((1)); then running_cores=")),
        {
            "unconfirmed_deadline_stop_admits_no_waiting_worker": "waiting_worker_never_started",
            "unconfirmed_leader_status_70_admits_no_waiting_worker": "waiting_worker_never_started",
        },
    ),
    # The record of a failed worker says that it passed.
    "failed_worker_recorded_as_passed": (
        (("      result=failed\n      if ((states[index] == 2))", "      result=passed\n      if ((states[index] == 2))"),),
        {"resume_reuses_what_passed_and_runs_the_rest": "only_the_failed_worker_ran_again"},
    ),
    # The record of a worker is written before the queue goes on, a worker that ended after its deadline passes, the option stays in the
    # environment, a resumed run ends without a look at the checkout and two runs share a folder.
    "record_written_in_the_queue": (
        ((' </dev/null &\n  record_pids+=("$!")', " </dev/null"),),
        {"slow_record_does_not_delay_the_deadline_of_another_worker": "the_worker_was_stopped"},
    ),
    "seconds_of_the_worker_ignored": (
        (("((status == 0 && ran > limits[index]))", "((0))"),),
        {"slow_stop_does_not_delay_the_deadline_of_another_worker": "the_run_failed_on_the_deadline"},
    ),
    # A resumed run with a name of its own takes nothing over, because the name is a setting. A name that changes after the takeover makes the combining steps
    # refuse the shards of the earlier run.
    "resumed_run_with_a_new_name": (
        (('if [[ -n "$resume_folder" ]] && ! CI_LOCAL_RUN=', 'if [[ -n "" ]] && ! CI_LOCAL_RUN='),),
        {"resumed_run_keeps_the_name_and_has_its_own_folder": "the_name_did_not_stop_the_takeover"},
    ),
    "combining_steps_with_a_new_name": (
        (('${shared[@]+"${shared[@]}"}; fi\n', '${shared[@]+"${shared[@]}"}; fi\nif [[ -n "$resume_folder" ]]; then export CI_LOCAL_RUN=another; fi\n'),),
        {"resume_combines_the_kept_shards_and_runs_the_gates": "no_combining_step_refused_the_run_of_a_shard"},
    ),
    "launcher_limit_from_before_the_takeover": (
        (("  begun=$SECONDS\n", ""), ('limit="$2" begun pending=', 'limit="$2" begun=$SECONDS pending=')),
        {"slow_takeover_does_not_use_up_the_launcher_limit": "no_shard_ran_past_its_deadline"},
    ),
    # A step is taken for a child of the run because a process has its stored number.
    "record_step_known_by_its_number": (
        (('while is_running_child "$pid"; do', 'while kill -0 "$pid" 2>/dev/null; do'),),
        {"end_of_a_run_signals_only_its_own_record_steps": "process_with_the_number_of_a_record_step_is_alive"},
    ),
    # The step that reads the state of the checkout runs beside the script again, so a signal ends the script without it.
    "state_step_in_the_background": (
        (('>"$scratch/run_identity" </dev/null || state_status=$?', '>"$scratch/run_identity" </dev/null &\n  wait "$!" || state_status=$?'),),
        {"state_step_leaves_nothing_behind": "nothing_of_the_step_is_left_after_a_term"},
    ),
    "state_step_status_70_ignored": (
        (("if ((state_status == unconfirmed_status)); then ci_unconfirmed=1; fi", "if ((0)); then ci_unconfirmed=1; fi"),),
        {"state_step_leaves_nothing_behind": "a_program_that_is_not_confirmed_stopped_ends_the_run"},
    ),
    "state_step_ended_by_a_signal_goes_on": (
        (("if ((state_status != 0 && state_status != records_failed_status && state_status != records_limit_status)); then", "if ((0)); then"),),
        {"limit_and_interrupt_end_the_state_step_at_once": "no_gate_and_no_worker_started_after_the_interrupt"},
    ),
    "state_step_past_its_limit_ends_the_run": (
        ((" && state_status != records_limit_status)); then", ")); then"),),
        {"limit_and_interrupt_end_the_state_step_at_once": "the_run_went_on_after_the_limit"},
    ),
    "state_step_ended_by_an_error_goes_on": (
        (("if ((state_status != 0 && state_status != records_failed_status", "if ((state_status > 128"),),
        {"run_goes_on_only_after_a_state_step_that_passed_or_failed_by_itself": "a_step_that_ended_with_an_error_of_its_own_ends_the_run_before_any_gate"},
    ),
    "identity_of_a_failed_state_step_used": (
        (("if ((state_status == 0)); then read -r run_identity", "if ((1)); then read -r run_identity"),),
        {"run_goes_on_only_after_a_state_step_that_passed_or_failed_by_itself": "the_identity_of_a_step_that_did_not_pass_is_not_used"},
    ),
    "dispatcher_number_not_handed_over": (
        (("dispatcher = int(sys.argv[3])", "dispatcher = os.getppid()"),),
        {"worker_does_not_start_after_the_death_of_its_dispatcher": "the_worker_never_started"},
    ),
    "worker_started_before_the_look_at_the_dispatcher": (
        (("while os.getppid() == dispatcher:", "while worker is None or os.getppid() == dispatcher:"),),
        {"worker_does_not_start_after_the_death_of_its_dispatcher": "the_worker_never_started"},
    ),
    "leader_does_not_watch_the_dispatcher": (
        (("while os.getppid() == dispatcher:", "while True:"),),
        {"killed_dispatcher_leaves_no_worker": "worker_session_gone_within_the_bound"},
    ),
    "resume_left_in_the_environment": (
        (("unset CI_RESUME\n", ""),),
        {"resume_option_reaches_no_gate_and_no_worker": "no_gate_worker_or_helper_saw_the_option"},
    ),
    "check_that_did_not_finish_accepted": (
        (
            (
                'if ! "$python_bin" -m scripts.quality.ci_run_records check --folder "$quality_output" --run "$run_identity" --bash "$BASH"; then',
                'if "$python_bin" -m scripts.quality.ci_run_records check --folder "$quality_output" --run "$run_identity" --bash "$BASH"; (($? == 69)); then',
            ),
        ),
        {"record_command_that_a_signal_ends_leaves_nothing_to_accept": "a_resumed_run_whose_check_did_not_finish_fails"},
    ),
    "no_check_at_the_end": (
        (("confirm_resumed\nprintf", "printf"),),
        {"change_during_a_resumed_run_fails_it_at_the_end": "the_resumed_run_failed_with_the_reason"},
    ),
    "no_check_at_the_end_of_the_launcher_part": (
        (("  confirm_resumed\n  printf", "  printf"),),
        {"resume_reuses_a_launcher_shard_that_passed": "a_lasting_change_by_a_shard_fails_the_run"},
    ),
    "check_before_the_last_step": (
        (
            ("confirm_resumed\nprintf", "printf"),
            ("  run_items acquisition_combine\n", "  confirm_resumed\n  run_items acquisition_combine\n"),
        ),
        {"change_in_the_last_step_fails_the_resumed_run": "the_resumed_run_failed_with_the_reason"},
    ),
    "shared_run_folder": (
        (('|| [[ -n "$(ls -A "$quality_output")" ]] || ! mkdir "$quality_output/workers"', '|| ! mkdir -p "$quality_output/workers"'),),
        {"run_owns_its_folder_and_reads_only_its_own_records": "a_second_run_in_the_folder_is_refused"},
    ),
    "run_folder_with_evidence_and_no_record_accepted": (
        (('[[ -n "$(ls -A "$quality_output")" ]]', '[[ -e "$quality_output/run.json" ]]'),),
        {"run_owns_its_folder_and_reads_only_its_own_records": "a_folder_with_evidence_and_no_record_is_refused"},
    ),
    "worker_group_only": (
        (('stop_sessions "$worker_grace" "$pid"', '{ kill -TERM -- "-$pid"; sleep 1; kill -KILL -- "-$pid"; } 2>/dev/null || true'),),
        {"worker_using_the_launcher_leaves_no_nested_group": "child_that_ignores_term_gone"},
    ),
}

# The same for the record module: plant name -> (text of scripts/quality/ci_run_records.py, what replaces it, the case that must fail, the check that must be
# false in it).
RECORD_PLANTS: dict[str, tuple[str, str, str, str]] = {
    "command_without_a_limit": (
        "    signal.alarm(COMMAND_SECONDS)\n",
        "",
        "limit_and_interrupt_end_the_state_step_at_once",
        "the_alarm_of_the_step_ended_it",
    ),
    "alarm_that_the_caller_ignores": (
        "    signal.signal(signal.SIGALRM, signal.SIG_DFL)\n",
        "",
        "limit_and_interrupt_end_the_state_step_at_once",
        "the_alarm_of_the_step_ended_it",
    ),
    "interrupt_that_becomes_an_exception": (
        "    signal.signal(signal.SIGINT, signal.SIG_DFL)\n",
        "",
        "limit_and_interrupt_end_the_state_step_at_once",
        "an_interrupt_ends_the_step_without_a_cleanup",
    ),
    "failure_with_the_status_of_an_error": (
        "FAILED_STATUS = 69\n",
        "FAILED_STATUS = 1\n",
        "state_step_leaves_nothing_behind",
        "a_run_whose_state_cannot_be_read_passes",
    ),
    "parts_not_compared": (
        'and now["parts"][name] != before["parts"].get(name)]',
        'and name not in before["parts"]]',
        "resume_compares_contents_and_not_size_and_time",
        "setting",
    ),
    "contents_compared_by_size_and_time": (
        "{hashlib.file_digest(file, 'sha256').hexdigest()}",
        "{status.st_size} {status.st_mtime_ns}",
        "resume_compares_contents_and_not_size_and_time",
        "installed_package",
    ),
    "environment_of_the_checkout_left_out": (
        '{str(ROOT / ".venv"), *(',
        "{*(",
        "resume_compares_the_programs_that_suites_start",
        "interpreter_of_the_checkout",
    ),
    "links_not_followed": (
        "if target and target not in seen and not covered(target):",
        'if target == "none":',
        "resume_compares_contents_and_not_size_and_time",
        "file_behind_a_linked_folder",
    ),
    "changed_checkout_ignored": (
        'if now["reason"]:',
        'if now["reason"] == "none":',
        "change_during_a_resumed_run_fails_it_at_the_end",
        "the_resumed_run_failed_with_the_reason",
    ),
    "worker_without_evidence_reused": (
        "elif evidence and not held:",
        "elif evidence == held:",
        "worker_that_left_no_evidence_runs_again",
        "the_reason_is_named",
    ),
    "earlier_checkout_not_clean_ignored": (
        'if before["reason"]:',
        'if before["reason"] == "none":',
        "resume_needs_the_same_clean_checkout",
        "earlier_run_with_a_new_file",
    ),
    "digest_not_checked": (
        'body.pop("sha256", None) != digest([json.dumps(body, sort_keys=True)])',
        'not body.pop("sha256", "")',
        "resume_refuses_a_damaged_record",
        "edited_record_runs_again",
    ),
    "records_of_another_run_read": (
        'if record["run"] == state["run"]:',
        'if record["run"]:',
        "run_owns_its_folder_and_reads_only_its_own_records",
        "its_final_record_reads_only_its_own",
    ),
    "record_with_the_path_of_the_run": (
        '"reused_from": ran}',
        '"reused_from": str(earlier)}',
        "resume_reuses_what_passed_and_runs_the_rest",
        "no_record_holds_a_path_of_the_environment",
    ),
    "half_copy_of_the_evidence_kept": (
        'staging = folder / "workers" / f"{worker}.taking"',
        "staging = target",
        "takeover_that_fails_leaves_no_evidence",
        "no_combining_step_read_the_half_copy",
    ),
    "combining_steps_reused": (
        r'r"hook_(?:privacy|documentation|code|orphans|lock)|combine_\w+|\w+_combine"',
        '"none"',
        "resume_combines_the_kept_shards_and_runs_the_gates",
        "every_combining_step_ran_again",
    ),
}


def caught_on(result: dict[str, Any], check: str) -> bool:
    """A plant is caught only by the intended failed check: a case that raised (a setup error) is no evidence."""
    checks = result["checks"]
    return "raised" not in checks and checks.get(check) is False


def planted_cases(base: Path) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    dispatcher = (ROOT / "scripts/run_ci.sh").read_text(encoding="utf-8")
    records = (ROOT / "scripts/quality/ci_run_records.py").read_text(encoding="utf-8")
    for name, (old, new, case_name, check) in RECORD_PLANTS.items():
        result = run_planted(base / f"plant_{name}", case_name, dispatcher, records.replace(old, new))
        checks = {"plant_text_found": old in records, check: caught_on(result, check)}
        results.append({"case": f"planted_{name}_is_caught", "passed": all(checks.values()), "checks": checks})
    for name, (replacements, wanted) in PLANTS.items():
        if any(old not in dispatcher for old, _ in replacements):
            results.append({"case": f"planted_{name}_is_caught", "passed": False, "checks": {"plant_text_found": False}})
            continue
        planted = dispatcher
        for old, new in replacements:
            planted = planted.replace(old, new)
        ran = {case_name: run_planted(base / f"plant_{name}", case_name, planted) for case_name in wanted}
        caught = {case_name: caught_on(ran[case_name], check) for case_name, check in wanted.items()}
        raised = {case_name: result["checks"]["raised"] for case_name, result in ran.items() if "raised" in result["checks"]}
        results.append({"case": f"planted_{name}_is_caught", "passed": all(caught.values()), "checks": {**caught, **({"raised": raised} if raised else {})}})
    return results


def run_planted(base: Path, case_name: str, dispatcher: str, records: str | None = None) -> dict[str, Any]:
    """Run one case with a changed dispatcher or record module in its sandbox."""
    Sandbox.dispatcher_override, Sandbox.records_override = dispatcher, records
    try:
        return CASES[case_name](base)
    finally:
        Sandbox.dispatcher_override = Sandbox.records_override = None


def main() -> int:
    # The cases are outer launches: a run_ci.sh worker sets the session marker for its own launches, which would make every case a nested one.
    os.environ.pop(SESSION_VARIABLE, None)
    # A shell starts a background job with SIGINT ignored and a detached run has SIGHUP ignored. Every program below would inherit both.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGHUP, signal.SIG_DFL)
    started = datetime.now(UTC)
    before = {name: sha256_of(ROOT / name) for name in WATCHED}
    # Case names on the command line run only those cases, without the plants (a quick check while a change is made).
    selected = sys.argv[1:]
    base = Path(tempfile.mkdtemp(prefix="worker_deadline_e2e."))
    try:
        base = kernel_path(base)
        if not PLAIN_PATH.fullmatch(str(base)):
            text = f"No case ran: the scratch folder {str(base)!r} has a character outside letters, digits, spaces and . _ - /; name another TMPDIR.\n"
            base.rmdir()
            sys.stderr.write(text)
            return 2
        results = [CASES[name](base) for name in selected] if selected else [case_function(base) for case_function in CASES.values()]
        if not selected:
            results.extend(planted_cases(base))
    except BaseException as ended:
        sys.stderr.write(f"Not every case came to its end, so the scratch folder {base} stays for the processes that may still use it.\n")
        if not isinstance(ended, LaunchesNotStopped):
            raise
        errors = [f"{ended}"]
        earlier = ended.__context__
        while earlier is not None:
            errors.append(f"Before that: {type(earlier).__name__}: {earlier}")
            earlier = earlier.__context__
        sys.stderr.write("\n".join([*errors, "No other case starts."]) + "\n")
        return UNCONFIRMED_EXIT_STATUS
    shutil.rmtree(base, ignore_errors=True)
    after = {name: sha256_of(ROOT / name) for name in WATCHED}
    if before != after:
        results.append({"case": "code_unchanged_during_run", "passed": False, "changed": sorted(name for name in before if before[name] != after[name])})
    failed = [result["case"] for result in results if not result["passed"]]
    out = ROOT / "data" / "e2e" / "worker_deadline" / f"{started:%Y%m%dT%H%M%SZ}_{os.getpid()}"
    out.mkdir(parents=True)
    revision = run_command("git", ["rev-parse", "HEAD"], cwd=ROOT, check=True).stdout.strip()
    report = {
        "started": started.isoformat(),
        "revision": revision,
        "code_sha256": before,
        "python": sys.version.split()[0],
        "cases": results,
        "passed": len(results) - len(failed),
        "total": len(results),
        "failed": failed,
    }
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for result in results:
        sys.stdout.write(("PASS " if result["passed"] else "FAIL ") + result["case"] + "\n")
        if not result["passed"]:
            # A hosted job keeps no report folder, so the failed checks and the measured values go to the log.
            details = {key: value for key, value in result.items() if key not in {"case", "passed"} and value is not True}
            sys.stdout.write("     " + json.dumps(details, sort_keys=True, default=str) + "\n")
    sys.stdout.write(f"{report['passed']}/{report['total']} passed; report {out / 'report.json'}\n")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
