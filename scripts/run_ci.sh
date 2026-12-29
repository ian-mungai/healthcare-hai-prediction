#!/usr/bin/env bash
set -euo pipefail

# CI_PART selects what runs: "all" (the default, every part), "core" (everything except the launcher E2E, the CI groups
# gate stage cases, the acquisition gate and the four lakehouse layers), one of the twenty-one hosted parts of "core" ("core_static", "core_sql_terraform", "core_terraform_services", "core_terraform_replace_proofs", "core_terraform_state_migration", "core_configuration",
# "core_configuration_policy", "core_configuration_pytest", "core_configuration_pytest_policy", "core_configuration_pytest_glossary", "core_configuration_host", "core_configuration_owner", "core_configuration_disk_move", "core_configuration_image_move", "core_configuration_image_stops", "core_registry", "core_ci_tooling", "core_ci_tooling_runtime", "core_code_rules", "core_orchestration_engine" or "core_orchestration_offline": the hosted Core jobs run these, see parts in config/quality/ci_groups.json), "gate_stage" (those gate stage cases: their own hosted job), "launcher" (the gates and the launcher E2E, one LAUNCHER_SHARD=K/N of it
# if set), "bronze", "silver", "gold" or "features" (that layer), "feature_sources" or "feature_columns" (one feature suite), "feature_store" (the feature store's own light checks) or "gates" (the gates only).
# FEATURE_SHARD=K/N selects one hosted feature shard. Without it the selected feature suites run all their shards and combine their evidence. GitHub CI runs
# the twenty-one parts of "core", the launcher shards and the four layers as parallel jobs; "gates" is the quick gates alone.
# CI_UNITS selects the units of the gold layer (checks, writer_setup, model_metadata_e2e; default all three). GitHub CI runs the model
# metadata E2E in its own job. A unit marked alone below (writer_setup: it has timing assertions) runs by itself, before the others.
# CI_SCOPE selects the check groups (scripts/quality/ci_groups.py, config/quality/ci_groups.json): "full" (the default,
# every group: hosted CI runs it on every pushed commit; run it on demand or when hosted CI is unavailable), "staged"
# (the groups the staged paths touch, on demand) or "range" (the groups RANGE_START..RANGE_END touches, on demand). The privacy, secret,
# credential, data-file, writing and Markdown lint gates run in every scope, also when no group is selected. A local run has them in every part.
# CI_GATES_PART=core_static (hosted CI only) leaves them to the job of that part, so a hosted run runs them once. A local run refuses the setting.
# CI_LIST_ONLY=1 prints the plan and runs nothing. CI_ADMISSION_ONLY=1 runs the gates, checks that every worker has a limit, prints the workers and runs none. Each worker (a group, a gold unit, a feature shard, a hook partition, an acquisition shard, a policy shard or a combining step) runs in its own
# session and has a deadline: the timeout of the hosted job that runs the same work, or a longer one for a worker that also runs the work of other hosted jobs (worker_limits in config/quality/ci_groups.json), or CI_WORKER_LIMIT_SECONDS for every
# worker. A worker is overdue only when the whole seconds since its start exceed its limit, so it is never stopped before its limit. At the deadline the dispatcher stops every member
# of the worker's session (scripts/process.py stop_sessions: it freezes every member with SIGSTOP, then KILLs it and confirms none is left), which includes the groups that the worker's descendants
# started through scripts/process.py, confirms that no member is left and fails the run with the worker's name. An exit, Ctrl-C or TERM of the dispatcher stops every live worker
# session the same way. Each group's seconds and each command's start, end and seconds (scripts/quality/timing.sh)
# are printed and added to the job summary (GITHUB_STEP_SUMMARY).
# The workers run through an admission queue (run_items). The budget is core_budget cores in config/quality/ci_groups.json (12), the CPU count (nproc) on hosted CI (GITHUB_ACTIONS=true) or
# CI_CORE_BUDGET (a whole number above 0, replacing both). Each kind of worker declares its cores in worker_limits ("cores"); a kind without cores stops the run before any worker starts. The queue
# admits the waiting worker with the most saved minutes first (the measured_minutes of its hosted job in config/quality/job_durations.json; equal minutes keep the plan order) as soon as the cores
# in use plus its own fit the budget. A worker with more cores than the budget is admitted only when no other worker runs, and nothing starts beside it. A worker that is waiting for the
# workers it must follow (queue_after_<item>) is passed over until they have passed; when one of them fails it is reported as not started. The deadline of a worker counts from its admission, not
# from the start of the run. A failed worker does not stop the queue: the other workers run on and the run fails at the end with every name.
# The check groups' functions are not in this file: scripts/ci/groups/<group>.sh holds the functions of one group of config/quality/ci_groups.json. Each group
# runs in its own shell process (run_group) that loads only scripts/quality/timing.sh and that one file, so the shell state of a group (functions, variables, options,
# working directory) cannot reach another group or this file. Files and signals are shared (scripts/quality/ci_group_files.py). A missing file fails the run with its name (require_group_file). Only this file, the selector and the shared workflow parts select every group; a
# body file selects its own group. In the full scope of part "all" the acquisition gate runs as GitHub CI runs it: six
# shards in the parallel set (each with its own folder, ACQUISITION_PART=shard) and then the combining step (ACQUISITION_PART=combine) with the 90% gate.
# When the configuration_policy_checks group runs and POLICY_SCRIPT_DEFECTS or POLICY_ROLE_BOUNDARIES is unset, its script defects or its role boundary check and
# defects run as the hosted policy shard jobs run them: one worker for each shard and one for each combining job, and the switch is exported as "sharded" so the
# group's policy E2E leaves that work to them. A caller that sets a switch (hosted CI sets both to sharded) keeps its value and gets no such worker.
# In local runs (skipped when GITHUB_ACTIONS=true), when a Terraform-initializing group is selected and TF_PLUGIN_CACHE_DIR is set, any missing or h1-mismatched
# provider platform folder is removed and refilled once serially before any worker is admitted (bounded by CI_WORKER_LIMIT_SECONDS or worktree_setup.TERRAFORM_DEADLINE),
# so parallel workers never write to the shared provider cache at once.
# Records and CI_RESUME (local runs only, scripts/quality/ci_run_records.py): the run folder (QUALITY_ARTIFACT_DIR or data/e2e/quality/<UTC>_<pid>, printed after the gates) belongs to one
# run: a folder that is not empty is refused. It gets workers/<worker>.json when a worker or a launcher shard has ended (a run of one LAUNCHER_SHARD writes no such record), and run.json at the end. CI_RESUME=<run folder> takes over each worker
# that passed in an earlier run. A resumed run takes over a pass only when the commit, a clean checkout and the content of every listed input are the same at the start of the earlier run, at
# the start of the resumed run and at its end. Like every ordinary run, it does not see an input that is changed and put back while a run works, so leave the checkout, .venv and .tools alone
# while a run works. A clean checkout has no new, changed or staged file. The listed inputs (PARTS in the module) are the files of the checkout, the ignored files, the files behind
# links, the interpreters and packages (those of PYTHON_BIN and of .venv), the tools, the settings and the Git configuration. Any difference fails the resumed run with the reason.
# One ordinary command reads the inputs before the gates. Nothing runs beside it, so no stop has to find it: it ends by itself within its limit (COMMAND_SECONDS in the module). A run whose inputs
# cannot be read within that limit says that no later run can resume it and goes on. Every other end of that command ends the run before any gate or worker starts: a signal ended it, a
# program of it is not confirmed stopped (status 70) or it met an error of its own.
# The gates, the hook partitions and the combining steps always run again, and a damaged, failed or missing record runs its worker again. CI_CORE_BUDGET may differ, because it only orders the workers.
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
bash -n scripts/run_ci.sh scripts/infrastructure/*.sh scripts/ci/groups/*.sh
# ShellCheck runs without -x here and checks timing.sh as its own input.
# shellcheck source=/dev/null
source "$repo_root/scripts/quality/timing.sh"
python_bin="${PYTHON_BIN:-$repo_root/.venv/bin/python}"
# A local run keeps the Terraform providers in the checkout, so `bash scripts/run_ci.sh` needs no environment variable. A caller's value and hosted CI (which sets its own cache) are kept.
if [[ -z "${TF_PLUGIN_CACHE_DIR:-}" && -z "${GITHUB_ACTIONS:-}" ]]; then
  export TF_PLUGIN_CACHE_DIR="$repo_root/infra/.terraform/providers"
fi
part="${CI_PART:-all}"
case "$part" in
  all | core | core_static | core_sql_terraform | core_terraform_services | core_terraform_replace_proofs | core_terraform_state_migration | core_configuration | core_configuration_policy | core_configuration_pytest | core_configuration_pytest_policy | core_configuration_pytest_glossary | core_configuration_host | core_configuration_owner | core_configuration_disk_move | core_configuration_image_move | core_configuration_image_stops | core_registry | core_ci_tooling | core_ci_tooling_runtime | core_code_rules | core_orchestration_engine | core_orchestration_offline | launcher | gate_stage | bronze | silver | gold | features | feature_sources | feature_columns | feature_store | gates) ;;
  *) printf 'CI_PART must be all, core, core_static, core_sql_terraform, core_terraform_services, core_terraform_replace_proofs, core_terraform_state_migration, core_configuration, core_configuration_policy, core_configuration_pytest, core_configuration_pytest_policy, core_configuration_pytest_glossary, core_configuration_host, core_configuration_owner, core_configuration_disk_move, core_configuration_image_move, core_configuration_image_stops, core_registry, core_ci_tooling, core_ci_tooling_runtime, core_code_rules, core_orchestration_engine, core_orchestration_offline, launcher, gate_stage, bronze, silver, gold, features, feature_sources, feature_columns, feature_store or gates, not %s\n' "$part" >&2; exit 2 ;;
esac
gold_units="checks writer_setup model_metadata_e2e"
units="${CI_UNITS:-$gold_units}"
for unit in $units; do
  case " $gold_units " in
    *" $unit "*) ;;
    *) printf 'CI_UNITS must name units of the gold layer (%s), not %s\n' "$gold_units" "$unit" >&2; exit 2 ;;
  esac
done
scope="${CI_SCOPE:-full}"
case "$scope" in
  full | staged | range) ;;
  *) printf 'CI_SCOPE must be full, staged or range, not %s\n' "$scope" >&2; exit 2 ;;
esac
# The options are for this run alone: a gate or a worker that starts another dispatcher must not pass them on.
resume_folder="${CI_RESUME:-}"
unset CI_RESUME
gates_part="${CI_GATES_PART:-}"
unset CI_GATES_PART
if [[ -n "$gates_part" && "${GITHUB_ACTIONS:-false}" != "true" ]]; then
  printf 'CI_GATES_PART is for hosted CI: every local run runs the gates.\n' >&2
  exit 2
elif [[ -n "$gates_part" && "$gates_part" != "core_static" ]]; then
  printf 'CI_GATES_PART must be core_static, the part whose hosted job runs the gates, not %s\n' "$gates_part" >&2
  exit 2
fi
if [[ -n "$resume_folder" ]]; then
  if [[ "${GITHUB_ACTIONS:-false}" == "true" ]]; then
    printf 'CI_RESUME is for local runs: hosted CI runs every worker.\n' >&2
    exit 2
  elif [[ ! -d "$resume_folder/workers" ]]; then
    printf 'CI_RESUME must name the run folder of an earlier local run (it holds the folder workers), not %s\n' "$resume_folder" >&2
    exit 2
  fi
fi
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/hai_ci.XXXXXX")"
# Every command's row goes to its own file (the main shell and each parallel unit), so rows never interleave; the exit trap writes them all
# to the job summary in a fixed order, also when a gate or a unit failed.
export CI_TIMING_FILE="$scratch/main.timing"
timing_files=("$CI_TIMING_FILE")
# release_docker: after the run, ask the launcher to quit Docker Desktop. The launcher skips it unless a group created a container since ci_started and refuses
# it while any other container or registry work runs. Nothing here changes the exit status of the run (failure mode R25). It is skipped on hosted CI, off macOS, in a list-only run and in the gates part.
ci_started="$(date +%s)"
release_docker() {
  local skip=""
  if [[ "${GITHUB_ACTIONS:-false}" == "true" ]]; then
    skip="hosted CI has no Docker Desktop"
  elif [[ "$(uname)" != "Darwin" ]]; then
    skip="this is not macOS"
  elif [[ "${CI_LIST_ONLY:-0}" == "1" || "$part" == "gates" ]]; then
    skip="no group ran Docker"
  fi
  if [[ -n "$skip" ]]; then
    printf 'Docker release skipped: %s\n' "$skip"
    return 0
  fi
  "$python_bin" -m orchestration.launcher docker-release --owner --since "$ci_started" --deadline 600 || printf 'Docker release did not quit Docker (exit %s); the run result stands\n' "$?"
  return 0
}
# Each worker leads its own session: a short Python step (worker_session_step) calls setsid, resets SIGINT and SIGQUIT (a background job of a shell without job
# control starts with them ignored), sets PROCESS_LAUNCH_SESSION=1 (a scripts/process.py launch inside the worker stays in its session) and starts a new bash. setsid cannot run
# inside a bash subshell, so that bash reads the functions and the variables a worker uses from a private state file (write_worker_state). The step stays as the session's leader
# and watchdog. When the bash ends, the step stops every other member of its session (SIGSTOP, then KILL) and confirms that none is left before it exits with
# the bash's status (70, with a message, when a member survives or the session cannot be listed; its fallback never signals the leader's own group), so a descendant that the worker left has no unwatched moment. When its parent
# (this script) has died, even by KILL, it does the same (its arguments: the repository, the grace seconds and the process number of this script) within 0.2 s plus the grace period plus the 5 s
# confirmation. The step compares its parent with that number before it starts the bash and while the bash runs, so a step that starts after this script has died starts no bash.
# A KILL of this script between that comparison and the start of the bash is seen at the next comparison, which stops the bash: no check can close that moment.
# The live workers are listed in worker_pids; each pid is also the worker's session id.
worker_pids=()
# The exit status of a run with a stop that is not confirmed (UNCONFIRMED_EXIT_STATUS of scripts/process.py). ci_unconfirmed is set when the stop helper fails, when a
# worker's leader exits with this status (its session, or a launch inside it, is not confirmed stopped) and when a worker session still has members after its stop.
unconfirmed_status=70
ci_unconfirmed=0
# The exit status of a record command that failed by itself (FAILED_STATUS of scripts/quality/ci_run_records.py).
records_failed_status=69
# The exit status of a record command that ran past its limit: the system ends it by its alarm (128 plus the 14 of SIGALRM).
records_limit_status=142
worker_state="$scratch/worker_state.sh"
# shellcheck disable=SC2016
worker_session_step='import os, signal, sys, time
os.setsid()
signal.signal(signal.SIGINT, signal.SIG_DFL)
signal.signal(signal.SIGQUIT, signal.SIG_DFL)
os.environ["PROCESS_LAUNCH_SESSION"] = "1"
os.environ.pop("BASH_ENV", None)
os.environ.pop("ENV", None)
dispatcher = int(sys.argv[3])
worker = status = None
while os.getppid() == dispatcher:
    if worker is None:
        worker = os.fork()
        if worker == 0:
            os.execv(sys.argv[4], sys.argv[4:])
    done, raw = os.waitpid(worker, os.WNOHANG)
    if done:
        code = os.waitstatus_to_exitcode(raw)
        status = 128 - code if code < 0 else code
        break
    time.sleep(0.2)
for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(number, signal.SIG_IGN)
sys.path.insert(0, sys.argv[1])
from scripts.process import UNCONFIRMED_EXIT_STATUS, stop_sessions
outcome = stop_sessions({os.getpid()}, float(sys.argv[2]), allow_own=True)
if outcome:
    sys.stderr.write("The worker session " + str(os.getpid()) + " is not confirmed stopped: " + outcome.describe() + "\n")
sys.exit(UNCONFIRMED_EXIT_STATUS if outcome else (0 if status is None else status))'
# The worker's bash: $1 state file, $2 item, $3 "stream" (a single item: its output also goes to the log through tee) or "buffer".
# shellcheck disable=SC2016
worker_body='set -euo pipefail
source "$1"
if [[ "$3" == stream ]]; then run_timed_item "$2" 2>&1 | tee "$scratch/$2.log"; else run_timed_item "$2" >"$scratch/$2.log" 2>&1; fi'
worker_grace="${CI_WORKER_GRACE_SECONDS:-5}"
worker_override="${CI_WORKER_LIMIT_SECONDS:-}"
if [[ ! "$worker_grace" =~ ^[1-9][0-9]*$ ]] || [[ -n "$worker_override" && ! "$worker_override" =~ ^[1-9][0-9]*$ ]]; then
  printf 'CI_WORKER_GRACE_SECONDS and CI_WORKER_LIMIT_SECONDS must be whole numbers above 0, not %s and %s\n' "$worker_grace" "${worker_override:-unset}" >&2
  exit 2
fi
# The core budget of the admission queue: CI_CORE_BUDGET, else the CPU count on hosted CI, else core_budget of config/quality/ci_groups.json.
core_budget_source="core_budget in config/quality/ci_groups.json"
core_budget="$("$python_bin" -c 'import json; print(json.load(open("config/quality/ci_groups.json"))["core_budget"])')"
if [[ -n "${CI_CORE_BUDGET:-}" ]]; then
  core_budget="$CI_CORE_BUDGET"
  core_budget_source="CI_CORE_BUDGET"
elif [[ "${GITHUB_ACTIONS:-false}" == "true" ]]; then
  core_budget="$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN)"
  core_budget_source="nproc on hosted CI"
fi
if [[ ! "$core_budget" =~ ^[1-9][0-9]*$ ]]; then
  printf 'CI_CORE_BUDGET must be a whole number above 0 (the budget comes from %s), not %s\n' "$core_budget_source" "$core_budget" >&2
  exit 2
fi
# stop_sessions <grace seconds> <session>...: stop every member of the worker sessions with scripts/process.py stop_sessions (every member is frozen with SIGSTOP, then
# KILLed, with no grace period; the grace seconds only size the alarm below; then a confirmation of at most 5 s). Fails with status 70 (UNCONFIRMED_EXIT_STATUS of scripts/process.py) when a member survives KILL or when the sessions cannot be listed; the
# leaders' groups are still stopped then, but a member in another process group (a program that a worker started through scripts/process.py) can be left alive, which is why the
# message says that the stop is not confirmed and the run ends with status 70. An alarm ends the step
# after the grace period plus 25 s (the listing and the confirmation of both phases and of the fallback), so the exit trap cannot wait on it forever: the alarm raises an error
# in the step, which unwinds through the listing (the stalled lister and the process that holds its pipes are killed), prints the failure and exits 70.
# shellcheck disable=SC2016
stop_sessions() {
  "$python_bin" -I -c 'import signal, sys
def expired(_number, _frame):
    raise TimeoutError("the alarm of the stop ended it")
signal.signal(signal.SIGALRM, expired)
signal.alarm(int(float(sys.argv[2])) + 25)
sys.path.insert(0, sys.argv[1])
from scripts.process import UNCONFIRMED_EXIT_STATUS, stop_sessions
try:
    outcome = stop_sessions({int(session) for session in sys.argv[4:]}, float(sys.argv[2]), parent=int(sys.argv[3]))
except TimeoutError as error:
    sys.stderr.write("The stop of the worker sessions did not finish: " + str(error) + "\n")
    sys.exit(UNCONFIRMED_EXIT_STATUS)
if outcome:
    sys.stderr.write("The stop of the worker sessions is not confirmed: " + outcome.describe() + "\n")
sys.exit(UNCONFIRMED_EXIT_STATUS if outcome else 0)' "$repo_root" "$1" "$$" "${@:2}"
}
# forget_worker <pid>: take a worker that has ended out of the live list.
forget_worker() {
  local pid keep=()
  for pid in ${worker_pids[@]+"${worker_pids[@]}"}; do
    if [[ "$pid" != "$1" ]]; then keep+=("$pid"); fi
  done
  worker_pids=(${keep[@]+"${keep[@]}"})
}
# stop_workers: stop every member of every live worker session (the exit trap, so also after Ctrl-C and TERM). It passes a 2 s grace that scripts/process.py ignores (members are frozen with SIGSTOP, then KILLed), less than the 5 s that scripts/process.py
# gives this script after its own TERM. The stop step is a new process in this script's session, which an outer session stop signals too, so TERM, INT and HUP are ignored first:
# the step inherits that and finishes its KILL; an outer KILL still ends it.
stop_workers() {
  if ((${#worker_pids[@]} == 0)); then return 0; fi
  trap '' TERM INT HUP
  local pids=("${worker_pids[@]}")
  worker_pids=()
  if ! stop_sessions 2 "${pids[@]}"; then
    printf 'Local CI could not stop every worker session: %s\n' "${pids[*]}" >&2
    ci_unconfirmed=1
    return 1
  fi
}
# Every variable that run_group passes to a group is set before the first group runs, in every part and scope (the hosted launcher job exports neither folder).
run_stamp="$(date -u +%Y%m%dT%H%M%SZ)_$$"
e2e_output="${E2E_ARTIFACT_DIR:-$repo_root/data/e2e/configuration/$run_stamp}"
quality_output="${QUALITY_ARTIFACT_DIR:-$repo_root/data/e2e/quality/$run_stamp}"
# CI_LOCAL_RUN names this run to every worker and combining step (ci_context in scripts/quality/case_shards.py), so a combining step refuses the shards of another
# local run. A caller's value is replaced: it can be the name of an earlier or an enclosing run. A resumed run keeps the name of the run in CI_RESUME, because it
# combines the shards that it takes over from that run with its own. Hosted CI uses GitHub's run id instead.
CI_LOCAL_RUN="$run_stamp"
if [[ -n "$resume_folder" ]] && ! CI_LOCAL_RUN="$("$python_bin" -m scripts.quality.ci_run_records name --folder "$resume_folder")"; then
  printf 'Local CI cannot resume the run in CI_RESUME, so it stops here.\n' >&2
  rm -rf "$scratch"
  exit 1
fi
export CI_LOCAL_RUN
# The records of a local run that starts workers. The folder must be empty, because a combining step takes every file of a shard folder as a result of this run, and mkdir makes this run
# its only owner. run_identity stays empty in a run without records. record_pids are the record steps
# that still run beside the workers, and record_wait is the most seconds that the end of the run waits for them.
run_identity=""
owns_folder=0
record_pids=()
record_wait=60
if [[ "${GITHUB_ACTIONS:-false}" != "true" && "${CI_ADMISSION_ONLY:-0}" != "1" && "${CI_LIST_ONLY:-0}" != "1" && "$part" != "gates" ]]; then
  if ! mkdir -p "$quality_output" || [[ -n "$(ls -A "$quality_output")" ]] || ! mkdir "$quality_output/workers"; then
    printf 'The run folder %s is not empty, or it cannot be written: set QUALITY_ARTIFACT_DIR to a new folder, or unset it.\n' "$quality_output" >&2
    rm -rf "$scratch"
    exit 2
  fi
  owns_folder=1
  # A worker that starts another local run must not send it to this folder.
  unset QUALITY_ARTIFACT_DIR
fi
# is_running_child <pid>: true while the background job <pid> of this shell runs. Bash reaps a job as soon as it ends, and the system can then give its number to another program, so a
# stored number (kill -0) proves nothing: only the job list of this shell does.
is_running_child() {
  local pid
  for pid in $(jobs -pr); do
    if [[ "$pid" == "$1" ]]; then return 0; fi
  done
  return 1
}
# descendants <pid>: the pids of all processes below <pid>, deepest first.
descendants() {
  local child
  for child in $(pgrep -P "$1" 2>/dev/null || true); do
    descendants "$child"
    printf '%s\n' "$child"
  done
}
# settle_records: wait for the record steps that still run. A step that needs longer than record_wait is stopped, which only costs a later run the reuse of its worker.
settle_records() {
  local pid end=$((SECONDS + record_wait))
  for pid in ${record_pids[@]+"${record_pids[@]}"}; do
    while is_running_child "$pid"; do
      if ((SECONDS > end)); then
        printf 'Local CI: a worker record was not written within %s s.\n' "$record_wait" >&2
        kill -KILL "$pid" 2>/dev/null || true
        break
      fi
      sleep 0.1
    done
    wait "$pid" 2>/dev/null || true
  done
}
finish() {
  # A stop that is not confirmed fails the run, also when everything else passed.
  stop_workers || ci_finished=0
  # A part that leaves the gates to another job has rows in the workers' files only.
  local file
  for file in "${timing_files[@]}"; do
    if [[ -s "$file" ]]; then
      timing_table "${timing_files[@]}" >>"$summary"
      break
    fi
  done
  settle_records
  if [[ -n "$run_identity" ]]; then
    local result=failed
    if [[ "${ci_finished:-0}" == 1 ]]; then result=passed; fi
    "$python_bin" -m scripts.quality.ci_run_records finish --folder "$quality_output" --run "$run_identity" --result "$result" \
      || printf 'Local CI: the final record of the run was not written.\n' >&2
  elif ((owns_folder)); then
    # A run without an identity has no record, so it gives the folder back.
    rmdir "$quality_output/workers" 2>/dev/null || true
  fi
  rm -rf "$scratch"
  release_docker
}
# Only a run that sets ci_finished=1 exits 0: bash 3.2 (macOS /bin/bash) reports status 0 to this trap when an unbound
# variable ends the script, so the trap fails every other exit itself. A stop that is not confirmed keeps its own status (70) through every exit.
end_unconfirmed() { if ((ci_unconfirmed)); then exit "$unconfirmed_status"; fi; }
trap 'finish; end_unconfirmed; [[ "${ci_finished:-0}" == 1 ]] || exit 1' EXIT
# Workers are in their own sessions, so a signal to this script's group does not reach them: these traps end the script, and the exit trap stops them. An outer stop follows its TERM with
# KILL after 5 s, so the record steps get 1 s.
trap 'record_wait=1; exit 130' INT
trap 'record_wait=1; exit 143' TERM
trap 'record_wait=1; exit 129' HUP

plan_args=(--scope "$scope" --part "$part" --format shell)
if [[ "$scope" == "range" ]]; then
  plan_args+=(--from "${RANGE_START:-}" --to "${RANGE_END:-}")
fi
plan="$("$python_bin" -m scripts.quality.ci_groups plan "${plan_args[@]}")"
selected=" "
run_groups=()
while read -r kind group rest; do
  case "$kind" in
    reason) printf 'Check groups (scope %s, part %s): %s %s\n' "$scope" "$part" "$group" "$rest" | tee -a "$summary" ;;
    run) selected+="$group "; run_groups+=("$group"); printf 'run %s\n' "$group" ;;
    skip) printf 'skipped %s: %s\n' "$group" "$rest" | tee -a "$summary" ;;
  esac
done <<<"$plan"
if [[ "${CI_LIST_ONLY:-0}" == "1" ]]; then
  ci_finished=1
  exit 0
fi
is_selected() { [[ "$selected" == *" $1 "* ]]; }
# require_group_file <group>: a missing or unreadable body file of a check group fails the run with its name.
require_group_file() {
  local file="scripts/ci/groups/$1.sh"
  if [[ ! -f "$repo_root/$file" || ! -r "$repo_root/$file" ]]; then
    printf 'The body file %s of the check group %s is missing or not readable.\n' "$file" "$1" >&2
    exit 1
  fi
}
# run_group <group> <entry>: run the entry function of a check group in its own shell process. The process starts clean (no BASH_ENV, no profile) and gets
# exactly these variables beside the exported environment of this run: python_bin, repo_root, scratch, quality_output, e2e_output and CI_TIMING_FILE. It loads
# only scripts/quality/timing.sh (timed) and the body file of the group, and runs with the same options as every item (set -euo pipefail).
# shellcheck disable=SC2016
run_group() {
  env -u BASH_ENV -u ENV python_bin="$python_bin" repo_root="$repo_root" scratch="$scratch" quality_output="$quality_output" e2e_output="$e2e_output" \
    CI_TIMING_FILE="$CI_TIMING_FILE" "$BASH" --noprofile --norc -c \
    'set -euo pipefail; source "$repo_root/scripts/quality/timing.sh"; source "$repo_root/scripts/ci/groups/$1.sh"; "$2" "${@:3}"' check_group "$@"
}
# run_item <item>: a check group's entry function runs through run_group, anything else is a function of this file.
run_item() {
  local group_variable="item_group_$1" entry_variable="item_entry_$1" argument_variable="item_argument_$1"
  if [[ -n "${!group_variable:-}" ]]; then
    run_group "${!group_variable}" "${!entry_variable:-$1}" "${!argument_variable:-}"
  else
    case "$1" in
      hook_samples_[0-9]*) hook_samples_shard "${1#hook_samples_}" ;;
      policy_script_defects_[0-9]*) policy_script_defects_shard "${1#policy_script_defects_}" ;;
      policy_role_boundary_checks_[0-9]*) policy_role_boundaries_shard role_boundary_checks "${1#policy_role_boundary_checks_}" "$policy_role_boundary_check_shards" ;;
      policy_role_boundary_defects_[0-9]*) policy_role_boundaries_shard role_boundary_defects "${1#policy_role_boundary_defects_}" "$policy_role_boundary_defect_shards" ;;
      *) "$1" ;;
    esac
  fi
}
printf '\n| Step | Seconds |\n| --- | ---: |\n' >>"$summary"
record() { printf '%s: %s s\n' "$1" "$2"; printf '| %s | %s |\n' "$1" "$2" >>"$summary"; }


# Each gate is one command (or one pipeline in a function), wrapped in timed so its start, end and seconds are printed and listed.
credential_files() { git ls-files -z --cached --others --exclude-standard | xargs -0 "$python_bin" -m scripts.quality.repo_checks credential-files; }
data_files() { git ls-files -z --cached --others --exclude-standard | xargs -0 "$python_bin" -m scripts.quality.repo_checks data-files; }
# pre-commit's types: [markdown] is the extensions md and markdown in any letter case; the hook excludes data/.
markdown_lint() {
  git ls-files -z --cached --others --exclude-standard -- ':(icase)*.md' ':(icase)*.markdown' ':(exclude)data' \
    | xargs -0 "$repo_root/.tools/markdownlint-cli2/node_modules/.bin/markdownlint-cli2" --config .markdownlint-cli2.jsonc
}

# The state of the checkout at the start of the run: an ordinary command like each gate, which no stop has to find. It ends by itself within its limit, also after a KILL of this script.
# The run goes on after a pass and after the failure of the step itself (the state cannot be read, or the step ran past its limit: a slow machine loses no run). Every other status ends the run here.
if ((owns_folder)); then
  state_status=0
  "$python_bin" -m scripts.quality.ci_run_records start --folder "$quality_output" --bash "$BASH" >"$scratch/run_identity" </dev/null || state_status=$?
  if ((state_status == unconfirmed_status)); then ci_unconfirmed=1; fi
  if ((state_status != 0 && state_status != records_failed_status && state_status != records_limit_status)); then
    printf 'Local CI: the step that reads the state of the checkout ended with status %s, so nothing else starts.\n' "$state_status" >&2
    exit "$state_status"
  fi
fi
started=$SECONDS
if [[ -n "$gates_part" && "$part" != "$gates_part" && "$part" != "gates" ]]; then
  printf 'The gates run in the part %s of this hosted run, not in the part %s.\n' "$gates_part" "$part"
else
  timed "gates: secret scan" "$python_bin" -m scripts.quality.scan_secrets
  # The local dataset folders moved into data/datasets/; an old folder that appears again would split the data (failure mode 227).
  timed "gates: moved dataset folders" "$python_bin" -c 'import json, pathlib, sys; old = [p for p in json.load(open("config/data_paths.json"))["moved"] if pathlib.Path(p).exists()]; sys.exit("old dataset folders exist again: " + ", ".join(old) if old else 0)'
  # Repository checks over every file Git tracks or would track; the same checks run as pre-commit hooks.
  timed "gates: lint settings" "$python_bin" -m scripts.quality.repo_checks lint-settings
  timed "gates: env example" "$python_bin" -m scripts.quality.repo_checks env-example
  timed "gates: privacy scan" "$python_bin" -m scripts.quality.repo_checks privacy-scan
  timed "gates: writing check" "$python_bin" -m scripts.quality.repo_checks writing-check --block dash --block semicolon --block slash
  timed "gates: credential files" credential_files
  timed "gates: data files" data_files
  timed "gates: markdown lint" markdown_lint
  timed "gates: fast source checks" "$python_bin" -m scripts.quality.lint_sources fast
  record gates $((SECONDS - started))
fi

if [[ "$part" == "gates" ]]; then
  printf '\nThe gates part passed.\n'
  ci_finished=1
  exit 0
fi

# The workers that an earlier run passed (CI_RESUME above). reused holds their names between spaces.
reused=" "
if ((owns_folder)); then
  # The step prints the identity in one piece after it has written the whole state. The identity counts only when the step passed.
  if ((state_status == 0)); then read -r run_identity not_clean <"$scratch/run_identity" || true; fi
  if [[ -z "$run_identity" ]]; then
    printf 'Local CI: no later run can resume this run: the state of its checkout cannot be read.\n' >&2
  elif [[ -n "$not_clean" ]]; then
    printf 'Local CI run folder: %s (no later run can reuse it: %s)\n' "$quality_output" "$not_clean"
  else
    printf 'Local CI run folder: a later run of the same commit reuses what passed with CI_RESUME=%s\n' "$quality_output"
  fi
  if [[ -n "$resume_folder" && ( -z "$run_identity" || -n "$not_clean" ) ]]; then
    printf 'Local CI cannot resume a run: %s.\n' "${not_clean:-the state of this checkout cannot be read}" >&2
    exit 1
  fi
fi
is_reused() { [[ "$reused" == *" $1 "* ]]; }
# reuse_passed <worker>...: take over the workers that passed in the run of CI_RESUME, with their records and their evidence, and add them to reused. The run fails when the
# checkout or an input changed between the starts of the two runs.
reuse_passed() {
  if [[ -z "$resume_folder" ]]; then return 0; fi
  local names
  if ! names="$("$python_bin" -m scripts.quality.ci_run_records reuse --folder "$quality_output" --run "$run_identity" --from "$resume_folder" "$@")"; then
    printf 'Local CI cannot resume the run in CI_RESUME, so it stops here.\n' >&2
    exit 1
  fi
  reused+="$names "
}
# confirm_resumed: the last step of a run that would pass. A resumed run fails when the checkout or an input is not the one of its start, and when the check does not finish.
confirm_resumed() {
  if [[ -z "$resume_folder" ]]; then return 0; fi
  if ! "$python_bin" -m scripts.quality.ci_run_records check --folder "$quality_output" --run "$run_identity" --bash "$BASH"; then
    printf '\nLocal CI failed: the checkout or an input changed during the resumed run, or the check of them did not finish.\n' >&2
    exit 1
  fi
}
# keep_record <worker> <passed or failed> <seconds>: write the record of a worker that has ended, in the background: the step reads the evidence of the worker, and the deadline of another worker
# must not wait for it. item_evidence_<worker> names the folder below the run folder that the worker's combining step reads. A record that is not written only costs a later run the reuse.
keep_record() {
  if [[ -z "$run_identity" ]]; then return 0; fi
  local evidence="item_evidence_$1"
  "$python_bin" -m scripts.quality.ci_run_records end --folder "$quality_output" --run "$run_identity" --worker "$1" --result "$2" --seconds "$3" \
    --evidence "${!evidence:-}" </dev/null &
  record_pids+=("$!")
}

failed=()
# stop_tree <pid>: TERM <pid> and everything below it, KILL what is left after 5 s.
stop_tree() {
  local members
  members="$(descendants "$1") $1"
  # shellcheck disable=SC2086
  kill -TERM $members 2>/dev/null || true
  sleep 5
  # shellcheck disable=SC2086
  kill -KILL $members 2>/dev/null || true
}
# run_launcher_shards: the launcher E2E as the hosted jobs run it, launcher_shards shards at once (launcher_shards in config/quality/ci_groups.json, the matrix of
# .github/workflows/ci.yml). Each shard has its own log and timing file; the logs print in shard order after all shards end. One deadline of launcher_shard_seconds
# (CI_LAUNCHER_LIMIT_SECONDS replaces it) covers the wait, counted from the start of the shards and not from the takeover before it: past it every shard still running is stopped with its processes and the run fails with the shard names.
run_launcher_shards() {
  local index count="$1" limit="$2" begun pending="$1" pid status label bad=() names=()
  local pids=() ended=() logs=() next_beat=60
  for ((index = 1; index <= count; index++)); do names+=("launcher_shard_$index"); done
  reuse_passed "${names[@]}"
  begun=$SECONDS
  for ((index = 1; index <= count; index++)); do
    logs+=("$scratch/launcher_shard_$index.log")
    if is_reused "launcher_shard_$index"; then
      printf 'Reused: this shard passed in an earlier run.\n' >"$scratch/launcher_shard_$index.log"
      pids+=("")
      ended+=(1)
      pending=$((pending - 1))
      continue
    fi
    timing_files+=("$scratch/launcher_shard_$index.timing")
    CI_TIMING_FILE="$scratch/launcher_shard_$index.timing" LAUNCHER_SHARD="$index/$count" \
      timed "launcher E2E shard $index/$count" run_group launcher launcher_e2e >"${logs[$((index - 1))]}" 2>&1 &
    pids+=("$!")
    ended+=(0)
  done
  while ((pending > 0)); do
    for ((index = 0; index < count; index++)); do
      if ((ended[index])); then continue; fi
      pid="${pids[$index]}"
      label="launcher E2E shard $((index + 1))/$count"
      if ! kill -0 "$pid" 2>/dev/null; then
        status=0
        wait "$pid" || status=$?
        if ((status == 0)); then
          keep_record "launcher_shard_$((index + 1))" passed "$((SECONDS - begun))"
        else
          keep_record "launcher_shard_$((index + 1))" failed "$((SECONDS - begun))"
          bad+=("$label")
        fi
        ended[index]=1
        pending=$((pending - 1))
      elif ((SECONDS - begun > limit)); then
        printf 'Local CI: %s ran past its deadline of %s s: stopping it.\n' "$label" "$limit" >&2
        stop_tree "$pid"
        wait "$pid" 2>/dev/null || true
        keep_record "launcher_shard_$((index + 1))" failed "$((SECONDS - begun))"
        bad+=("$label (deadline $limit s)")
        ended[index]=1
        pending=$((pending - 1))
      fi
    done
    if ((pending > 0 && SECONDS - begun >= next_beat)); then
      printf 'Local CI: %s of %s launcher shards still running after %s s.\n' "$pending" "$count" "$((SECONDS - begun))"
      next_beat=$((next_beat + 60))
    fi
    if ((pending > 0)); then sleep 1; fi
  done
  for ((index = 0; index < count; index++)); do
    printf '\n== launcher shard %s/%s ==\n' "$((index + 1))" "$count"
    cat "${logs[$index]}"
  done
  if ((${#bad[@]})); then
    failed+=("${bad[@]}")
    printf '\nLocal CI failed in: %s\n' "${bad[*]}" >&2
    exit 1
  fi
}
launcher_settings="$("$python_bin" -c 'import json; c=json.load(open("config/quality/ci_groups.json")); print(c["launcher_shards"], c["launcher_shard_seconds"])')"
read -r launcher_shards launcher_shard_seconds <<<"$launcher_settings"
# CI_ADMISSION_ONLY=1 runs no worker, so it skips the launcher shards too (they would start the real launcher E2E).
if [[ "$part" != "core" && "${CI_ADMISSION_ONLY:-0}" != "1" ]] && is_selected launcher; then
  require_group_file launcher
  started=$SECONDS
  if [[ -z "${LAUNCHER_SHARD:-}" && "$launcher_shards" -gt 1 ]]; then
    run_launcher_shards "$launcher_shards" "${CI_LAUNCHER_LIMIT_SECONDS:-$launcher_shard_seconds}"
    record "launcher (all $launcher_shards shards)" $((SECONDS - started))
  else
    timed "launcher E2E${LAUNCHER_SHARD:+ shard $LAUNCHER_SHARD}" run_group launcher launcher_e2e
    record "launcher${LAUNCHER_SHARD:+ shard $LAUNCHER_SHARD}" $((SECONDS - started))
  fi
fi
if [[ "$part" == "launcher" ]]; then
  confirm_resumed
  printf '\nThe launcher part passed.\n'
  ci_finished=1
  exit 0
fi

# The acquisition gate in the full scope of part all: six shards (the parallel set) and the combining step, as the GitHub jobs run them. Each shard has
# its own folder; the combining step merges the six folders, as the artifact download of GitHub CI does, and enforces the 90% coverage gate.
acquisition_shards=6
acquisition_dir="$quality_output/acquisition_shards"
acquisition_shard() { ACQUISITION_PART=shard ACQUISITION_SHARD="$1/$acquisition_shards" ACQUISITION_SHARD_DIR="$acquisition_dir/shard_$1" bash scripts/acquisition/run_checks.sh; }
acquisition_shard_1() { acquisition_shard 1; }
acquisition_shard_2() { acquisition_shard 2; }
acquisition_shard_3() { acquisition_shard 3; }
acquisition_shard_4() { acquisition_shard 4; }
acquisition_shard_5() { acquisition_shard 5; }
acquisition_shard_6() { acquisition_shard 6; }
acquisition_combine() {
  local merged="$acquisition_dir/merged" index
  rm -rf "$merged"
  mkdir -p "$merged"
  for ((index = 1; index <= acquisition_shards; index++)); do
    cp -R "$acquisition_dir/shard_$index/." "$merged/"
  done
  ACQUISITION_PART=combine ACQUISITION_SHARD_COUNT="$acquisition_shards" ACQUISITION_SHARD_DIR="$merged" bash scripts/acquisition/run_checks.sh
}

feature_counts="$("$python_bin" -c 'import json; c=json.load(open("config/quality/ci_groups.json"))["feature_shards"]; print(c["sources"], c["columns"])')"
read -r feature_sources_shards feature_columns_shards <<<"$feature_counts"
# worker_limit_seconds_<kind>, worker_cores_<kind> and worker_weight_seconds_<kind>: the deadline in seconds, the cores and the saved seconds of each kind of worker (worker_limits in
# config/quality/ci_groups.json, in minutes; the saved minutes are those of the kind's hosted job in config/quality/job_durations.json, 0 when it has none). A kind without "cores" prints "-".
worker_limits="$("$python_bin" -c 'import json, sys
saved = {entry["job"]: entry["measured_minutes"] for entry in json.load(open("config/quality/job_durations.json"))["jobs"]}
for kind, entry in json.load(open("config/quality/ci_groups.json"))["worker_limits"].items():
    cores = entry.get("cores", "-")
    if cores != "-" and (type(cores) is not int or cores < 1):
        sys.exit("worker_limits " + kind + ": cores must be a whole number above 0, not " + repr(cores))
    print(kind, round(60 * entry["minutes"]), cores, round(60 * saved.get(entry["job"], 0)))')"
while read -r kind seconds cores weight; do
  printf -v "worker_limit_seconds_$kind" '%s' "$seconds"
  if [[ "$cores" != "-" ]]; then printf -v "worker_cores_$kind" '%s' "$cores"; fi
  printf -v "worker_weight_seconds_$kind" '%s' "$weight"
done <<<"$worker_limits"
feature_shard="${FEATURE_SHARD:-}"
if [[ -n "$feature_shard" ]]; then
  if [[ "$part" != "feature_sources" && "$part" != "feature_columns" ]]; then
    printf 'FEATURE_SHARD requires CI_PART=feature_sources or feature_columns.\n' >&2
    exit 2
  fi
  suite="${part#feature_}"
  count_variable="feature_${suite}_shards"
  if [[ ! "$feature_shard" =~ ^[1-9][0-9]*/[1-9][0-9]*$ ]] || [[ "${feature_shard##*/}" != "${!count_variable}" ]] || (( ${feature_shard%%/*} > ${!count_variable} )); then
    printf 'FEATURE_SHARD must be K/%s with 1 <= K <= %s, not %s.\n' "${!count_variable}" "${!count_variable}" "$feature_shard" >&2
    exit 2
  fi
fi
hook_partition() {
  timed "repository hooks: $1" "$python_bin" -m scripts.quality.ci_hooks --group "$1" --from "${RANGE_START:-}" --to "${RANGE_END:-}" \
    --output-directory "$quality_output/hooks/$1"
}
hook_privacy() { hook_partition privacy; }
hook_documentation() { hook_partition documentation; }
hook_code() { hook_partition code; }
hook_orphans() { hook_partition orphans; }
hook_lock() { hook_partition lock; }
# The test-checks hook is hook_sample_shards shards (hook_shards in config/quality/ci_groups.json): the item hook_samples_<K> runs shard K of them (run_item), each in its own folder under
# $quality_output/hooks/samples, and hook_samples_combine requires every case of the suite to have run once in all.
hook_sample_shards="$("$python_bin" -c 'import json; print(json.load(open("config/quality/ci_groups.json"))["hook_shards"]["samples"])')"
hook_samples_shard() {
  timed "repository hooks: samples shard $1/$hook_sample_shards" "$python_bin" -m scripts.quality.ci_hooks --group samples --shard "$1/$hook_sample_shards" \
    --from "${RANGE_START:-}" --to "${RANGE_END:-}" --output-directory "$quality_output/hooks/samples"
}
hook_samples_combine() {
  timed "repository hooks: samples combine/$hook_sample_shards" "$python_bin" -m scripts.quality.ci_hooks --group samples --combine --count "$hook_sample_shards" \
    --output-directory "$quality_output/hooks/samples"
}
# The policy shard jobs of .github/workflows/ci.yml with their own commands: policy_shards in config/quality/ci_groups.json holds the shard counts, the item
# policy_script_defects_<K>, policy_role_boundary_checks_<K> or policy_role_boundary_defects_<K> runs shard K (run_item) and writes its manifest under
# $policy_shards_dir/<suite>/shard_<K>, and the two combining items require every shard's manifest, as the "Policy Script Defects" and "Policy Role Boundaries" jobs do.
policy_counts="$("$python_bin" -c 'import json; c=json.load(open("config/quality/ci_groups.json"))["policy_shards"]; print(c["script_defects"], c["role_boundary_checks"], c["role_boundary_defects"])')"
read -r policy_script_defect_shards policy_role_boundary_check_shards policy_role_boundary_defect_shards <<<"$policy_counts"
policy_shards_dir="$quality_output/policy_shards"
policy_script_defects_shard() {
  timed "policy script_defects: shard $1/$policy_script_defect_shards" "$python_bin" -m scripts.infrastructure.policy_script_defects run \
    --shard "$1/$policy_script_defect_shards" --directory "$policy_shards_dir/script_defects" --workers 2
}
policy_script_defects_combine() {
  timed "policy script_defects: combine/$policy_script_defect_shards" "$python_bin" -m scripts.infrastructure.policy_script_defects combine \
    --count "$policy_script_defect_shards" --directory "$policy_shards_dir/script_defects"
}
# policy_role_boundaries_shard <suite> <K> <N>: shard K of N of a role boundary suite.
policy_role_boundaries_shard() {
  timed "policy $1: shard $2/$3" "$python_bin" -m scripts.infrastructure.role_boundary_shards run --suite "$1" --shard "$2/$3" --directory "$policy_shards_dir/$1" --workers 2
}
# Both combines run, as both steps of the hosted job run, and the item fails when either fails.
policy_role_boundaries_combine() {
  local status=0
  timed "policy role_boundary_checks: combine/$policy_role_boundary_check_shards" "$python_bin" -m scripts.infrastructure.role_boundary_shards combine \
    --suite role_boundary_checks --count "$policy_role_boundary_check_shards" --directory "$policy_shards_dir/role_boundary_checks" || status=$?
  timed "policy role_boundary_defects: combine/$policy_role_boundary_defect_shards" "$python_bin" -m scripts.infrastructure.role_boundary_shards combine \
    --suite role_boundary_defects --count "$policy_role_boundary_defect_shards" --directory "$policy_shards_dir/role_boundary_defects" || status=$?
  return "$status"
}
combine_feature_sources() { run_group lakehouse_features lakehouse_features_combine "sources/$feature_sources_shards"; }
combine_feature_columns() { run_group lakehouse_features lakehouse_features_combine "columns/$feature_columns_shards"; }

# The work items: one per group, and for the gold layer one per selected unit. An alone item runs by itself, before the others.
alone_items=" lakehouse_gold_writer_setup "
alone=()
shared=()
for group in ${run_groups[@]+"${run_groups[@]}"}; do
  if [[ "$group" == "launcher" || "$group" == "acquisition" || "$group" == "repository_hooks" ]]; then
    continue
  fi
  require_group_file "$group"
  if [[ "$group" == "lakehouse_features" ]]; then
    # The feature store's own light checks are one item, run by every part that selects the group except the two feature suites.
    if [[ "$part" != "feature_sources" && "$part" != "feature_columns" ]]; then
      item="lakehouse_features_store"
      printf -v "item_group_$item" '%s' "$group"
      shared+=("$item")
    fi
    for suite in sources columns; do
      if [[ "$part" == "feature_store" ]] || { [[ "$part" == "feature_sources" || "$part" == "feature_columns" ]] && [[ "$part" != "feature_$suite" ]]; }; then
        continue
      fi
      count_variable="feature_${suite}_shards"
      count="${!count_variable}"
      # The suite's static check is an item of its own, run beside the first shard (or once when no shard is named).
      if [[ -z "$feature_shard" || "${feature_shard%%/*}" == 1 ]]; then
        item="lakehouse_features_${suite}_check"
        printf -v "item_group_$item" '%s' "$group"
        shared+=("$item")
      fi
      for ((index = 1; index <= count; index++)); do
        if [[ -n "$feature_shard" && "${feature_shard%%/*}" != "$index" ]]; then
          continue
        fi
        item="lakehouse_features_${suite}_$index"
        printf -v "item_group_$item" '%s' "$group"
        printf -v "item_entry_$item" '%s' "lakehouse_features_$suite"
        printf -v "item_argument_$item" '%s' "$index/$count"
        printf -v "item_evidence_$item" '%s' "feature_shards/$suite/shard_$index"
        shared+=("$item")
      done
    done
    continue
  fi
  if [[ "$group" != "lakehouse_gold" ]]; then
    printf -v "item_group_$group" '%s' "$group"
    shared+=("$group")
    continue
  fi
  for unit in $gold_units; do
    case " $units " in
      *" $unit "*)
        printf -v "item_group_lakehouse_gold_$unit" '%s' "$group"
        if [[ "$alone_items" == *" lakehouse_gold_$unit "* ]]; then
          alone+=("lakehouse_gold_$unit")
        else
          shared+=("lakehouse_gold_$unit")
        fi
        ;;
    esac
  done
done
if [[ "$part" == "all" ]] && is_selected acquisition; then
  shared+=(acquisition_shard_1 acquisition_shard_2 acquisition_shard_3 acquisition_shard_4 acquisition_shard_5 acquisition_shard_6)
  for ((index = 1; index <= acquisition_shards; index++)); do printf -v "item_evidence_acquisition_shard_$index" '%s' "acquisition_shards/shard_$index"; done
fi

if [[ "$part" == "all" ]] && is_selected repository_hooks; then
  shared+=(hook_privacy hook_documentation hook_code hook_orphans)
  hook_shard_items=()
  for ((hook_index = 1; hook_index <= hook_sample_shards; hook_index++)); do
    shared+=("hook_samples_$hook_index")
    hook_shard_items+=("hook_samples_$hook_index")
    printf -v "item_evidence_hook_samples_$hook_index" '%s' "hooks/samples/shard_$hook_index"
  done
  shared+=(hook_lock hook_samples_combine)
  # The combining step runs only after every shard has passed.
  combine_item=hook_samples_combine
  printf -v "queue_after_$combine_item" '%s' "${hook_shard_items[*]}"
fi

# The policy shard workers and their combining steps (see policy_shards above), each combining step after every shard of its job. The exported switch makes the
# group's policy E2E leave that work to them, so it runs once.
if is_selected configuration_policy_checks; then
  if [[ -z "${POLICY_SCRIPT_DEFECTS:-}" ]]; then
    policy_shard_items=()
    for ((policy_index = 1; policy_index <= policy_script_defect_shards; policy_index++)); do
      policy_shard_items+=("policy_script_defects_$policy_index")
      printf -v "item_evidence_policy_script_defects_$policy_index" '%s' "policy_shards/script_defects/shard_$policy_index"
    done
    combine_item=policy_script_defects_combine
    shared+=("${policy_shard_items[@]}" "$combine_item")
    printf -v "queue_after_$combine_item" '%s' "${policy_shard_items[*]}"
    export POLICY_SCRIPT_DEFECTS=sharded
  fi
  if [[ -z "${POLICY_ROLE_BOUNDARIES:-}" ]]; then
    policy_shard_items=()
    for ((policy_index = 1; policy_index <= policy_role_boundary_check_shards; policy_index++)); do
      policy_shard_items+=("policy_role_boundary_checks_$policy_index")
      printf -v "item_evidence_policy_role_boundary_checks_$policy_index" '%s' "policy_shards/role_boundary_checks/shard_$policy_index"
    done
    for ((policy_index = 1; policy_index <= policy_role_boundary_defect_shards; policy_index++)); do
      policy_shard_items+=("policy_role_boundary_defects_$policy_index")
      printf -v "item_evidence_policy_role_boundary_defects_$policy_index" '%s' "policy_shards/role_boundary_defects/shard_$policy_index"
    done
    combine_item=policy_role_boundaries_combine
    shared+=("${policy_shard_items[@]}" "$combine_item")
    printf -v "queue_after_$combine_item" '%s' "${policy_shard_items[*]}"
    export POLICY_ROLE_BOUNDARIES=sharded
  fi
fi

run_timed_item() {
  set -euo pipefail
  local item="${1:?}" item_started=$SECONDS
  export CI_TIMING_FILE="$scratch/$item.timing"
  run_item "$item"
  printf '%s\n' $((SECONDS - item_started)) >"$scratch/$item.seconds"
}

# set_worker_limit <item>: set worker_limit to the deadline in seconds of the item, worker_cores to its cores and worker_weight to its saved seconds (the queue admits the largest first).
# A kind without a limit or without cores stops the run before anything of it starts.
set_worker_limit() {
  local kind="${1%_[0-9]*}" variable
  variable="worker_limit_seconds_$kind"
  if [[ -z "${!variable:-}" ]]; then
    printf 'The worker %s has no limit: add "%s" to worker_limits in config/quality/ci_groups.json.\n' "$1" "$kind" >&2
    exit 1
  fi
  worker_limit="${worker_override:-${!variable}}"
  variable="worker_cores_$kind"
  if [[ -z "${!variable:-}" ]]; then
    printf 'The worker %s has no cores: add "cores" to "%s" in worker_limits in config/quality/ci_groups.json.\n' "$1" "$kind" >&2
    exit 1
  fi
  worker_cores="${!variable}"
  variable="worker_weight_seconds_$kind"
  worker_weight="${!variable:-0}"
}
# worker_group <item>: the check group of an item, or the item itself when it is not a group's.
worker_group() {
  local variable="item_group_$1"
  printf '%s' "${!variable:-$1}"
}
# worker_overdue <started seconds> <limit seconds>: true when a worker has run past its limit. SECONDS counts whole wall-clock seconds, so the start and the check are each
# truncated: the difference exceeds the limit only when the worker's real age is above it (at most about 1.5 s late with the poll), while ">=" would stop it up to 1 s early.
worker_overdue() { ((SECONDS - $1 > $2)); }
# write_worker_state: write the functions of this script and the variables that workers read to the private state file (mode 600 in the private scratch folder).
write_worker_state() {
  local name
  (
    umask 077
    {
      declare -f
      declare -p python_bin repo_root scratch quality_output e2e_output acquisition_dir acquisition_shards feature_sources_shards feature_columns_shards hook_sample_shards \
        policy_shards_dir policy_script_defect_shards policy_role_boundary_check_shards policy_role_boundary_defect_shards
      for name in $(compgen -v item_); do declare -p "$name"; done
    } >"$worker_state"
  )
}
# run_items <item>...: the admission queue. It starts the workers (each in its own session, with a deadline counted from its admission) within the core budget, the waiting worker with the most
# saved seconds first, and stays until every worker has ended. It streams a single item, buffers the output of several in the given order, and retains each log and duration.
# A worker is admitted when no worker runs or when the cores in use plus its own fit the budget; the first waiting worker that cannot be admitted holds back every worker behind it, so no large
# worker starves. A worker that must follow others (queue_after_<item>, only those in this call) is passed over while they run, and is not started when one of them did not pass.
# A stop that is not confirmed (a deadline stop, a member left in the session of an ended worker, or the status 70 of a worker's leader) halts the queue at once: the worker keeps its capacity and its
# place in the live list (the exit trap stops it again), every other running worker is stopped and confirmed, every waiting worker is reported as not started and the run exits with status 70.
# An ordinary failure of a worker (a failing check) only releases its capacity. A reused worker counts as passed from the start. The record of a worker is written when it has ended;
# a worker that the run stopped leaves none.
run_items() {
  local item index slot candidate dependency after_variable settled pid status items=("$@") count=$# mode=buffer stop_unconfirmed=0 halt=0 running_cores=0 finished=0 best waiting
  local result late ran pids=() starts=() limits=() cores=() weights=() states=() order=() taken=() worker_limit worker_cores worker_weight
  # states: 0 waiting, 1 running, 2 passed, 3 failed, 4 not started
  if ((count == 1)); then mode=stream; fi
  write_worker_state
  for ((index = 0; index < count; index++)); do
    set_worker_limit "${items[$index]}"
    limits+=("$worker_limit")
    cores+=("$worker_cores")
    weights+=("$worker_weight")
    if is_reused "${items[$index]}"; then
      states+=(2)
      finished=$((finished + 1))
    else
      states+=(0)
    fi
    pids+=("")
    starts+=(0)
    taken+=(0)
  done
  for ((slot = 0; slot < count; slot++)); do
    best=-1
    for ((index = 0; index < count; index++)); do
      if ((taken[index])); then continue; fi
      if ((best < 0)) || ((weights[index] > weights[best])); then best=$index; fi
    done
    taken[best]=1
    order+=("$best")
  done
  while ((finished < count)); do
    for ((index = 0; index < count; index++)); do
      if ((states[index] != 1)); then continue; fi
      pid="${pids[$index]}"
      if ! kill -0 "$pid" 2>/dev/null; then
        status=0
        wait "$pid" || status=$?
        # A worker that ended can leave members in its session (a background process): its leader stopped them before it exited, and this confirms it again before
        # the worker is forgotten. A stop that is not confirmed keeps the worker in the live list, so the exit trap tries again.
        if ! stop_sessions "$worker_grace" "$pid"; then
          printf 'The ended worker %s left members in its session %s that survived KILL, or the session could not be listed.\n' "${items[$index]}" "$pid" >&2
          status=$unconfirmed_status
          stop_unconfirmed=1
        fi
        # A worker whose leader (or a launch inside the worker) reports an unconfirmed stop exits with this status.
        if ((status == unconfirmed_status)); then
          ci_unconfirmed=1
          halt=1
        fi
        states[index]=2
        # The stop of one worker takes a moment, so the end of another can be seen late. The seconds that the worker itself wrote decide whether it kept its deadline.
        late=""
        ran="$(cat "$scratch/${items[$index]}.seconds" 2>/dev/null || printf 0)"
        if ((status == 0 && ran > limits[index])); then
          late=" (deadline ${limits[$index]} s)"
          printf 'Local CI worker %s ended after its deadline of %s s.\n' "${items[$index]}" "${limits[$index]}" >&2
          status=1
        fi
        if ((status != 0)); then
          failed+=("${items[$index]}$late")
          states[index]=3
        fi
      elif worker_overdue "${starts[$index]}" "${limits[$index]}"; then
        printf 'Local CI worker %s (check group %s) ran past its deadline of %s s: stopping its session %s.\n' \
          "${items[$index]}" "$(worker_group "${items[$index]}")" "${limits[$index]}" "$pid" >&2
        states[index]=3
        if stop_sessions "$worker_grace" "$pid"; then
          printf 'Stopped: no process of the session %s is left.\n' "$pid" >&2
          wait "$pid" 2>/dev/null || true
          failed+=("${items[$index]} (deadline ${limits[$index]} s)")
        else
          # No wait for a worker whose session may still be alive: the wait has no bound.
          printf 'The session %s still has members after KILL, or it could not be listed.\n' "$pid" >&2
          failed+=("${items[$index]} (deadline ${limits[$index]} s, stop not confirmed)")
          stop_unconfirmed=1
          ci_unconfirmed=1
          halt=1
        fi
      else
        continue
      fi
      if ((stop_unconfirmed == 0)); then forget_worker "$pid"; fi
      stop_unconfirmed=0
      # A worker whose stop is not confirmed keeps its capacity: its members may still run.
      if ((halt == 0)); then running_cores=$((running_cores - cores[index])); fi
      finished=$((finished + 1))
      result=failed
      if ((states[index] == 2)); then result=passed; fi
      keep_record "${items[$index]}" "$result" "$((SECONDS - starts[index]))"
      printf 'Local CI: %s ended (%s of %s cores in use).\n' "${items[$index]}" "$running_cores" "$core_budget"
    done
    # A stop that is not confirmed halts the queue: the other running workers are stopped and confirmed, the waiting ones never start.
    if ((halt)); then
      printf 'Local CI: a worker stop is not confirmed, so no worker is admitted any more: stopping the running workers.\n' >&2
      for ((index = 0; index < count; index++)); do
        if ((states[index] == 0)); then
          printf 'Local CI: not started: %s (a worker stop is not confirmed).\n' "${items[$index]}" >&2
          states[index]=4
          finished=$((finished + 1))
        elif ((states[index] == 1)); then
          pid="${pids[$index]}"
          states[index]=3
          finished=$((finished + 1))
          if stop_sessions "$worker_grace" "$pid"; then
            wait "$pid" 2>/dev/null || true
            forget_worker "$pid"
            failed+=("${items[$index]} (stopped: a worker stop is not confirmed)")
          else
            failed+=("${items[$index]} (stopped: a worker stop is not confirmed, and its own stop is not confirmed)")
          fi
        fi
      done
      continue
    fi
    # A worker that follows a worker that did not pass is not started. A chain of them settles here, before the next admission.
    settled=0
    while ((settled == 0)); do
      settled=1
      for ((index = 0; index < count; index++)); do
        if ((states[index] != 0)); then continue; fi
        after_variable="queue_after_${items[$index]}"
        for dependency in ${!after_variable:-}; do
          for ((best = 0; best < count; best++)); do
            if [[ "${items[$best]}" == "$dependency" ]] && ((states[best] == 3 || states[best] == 4)); then
              printf 'Local CI: not started: %s (it follows %s, which did not pass).\n' "${items[$index]}" "$dependency" >&2
              states[index]=4
              finished=$((finished + 1))
              settled=0
              break 2
            fi
          done
        done
      done
    done
    # Admit workers in the order of the queue while the next one fits.
    while true; do
      candidate=-1
      for ((slot = 0; slot < count; slot++)); do
        index="${order[$slot]}"
        if ((states[index] != 0)); then continue; fi
        after_variable="queue_after_${items[$index]}"
        waiting=0
        for dependency in ${!after_variable:-}; do
          for ((best = 0; best < count; best++)); do
            if [[ "${items[$best]}" == "$dependency" ]] && ((states[best] != 2)); then waiting=1; fi
          done
        done
        if ((waiting == 0)); then
          candidate=$index
          break
        fi
      done
      if ((candidate < 0)); then break; fi
      if ((running_cores > 0 && running_cores + cores[candidate] > core_budget)); then break; fi
      item="${items[$candidate]}"
      starts[candidate]="$SECONDS"
      states[candidate]=1
      running_cores=$((running_cores + cores[candidate]))
      printf 'Local CI: admitted %s (%s cores; %s of %s cores in use).\n' "$item" "${cores[$candidate]}" "$running_cores" "$core_budget"
      if [[ "$mode" == stream ]]; then printf '\n== %s ==\n' "$item"; fi
      "$python_bin" -I -c "$worker_session_step" "$repo_root" "$worker_grace" "$$" "$BASH" --noprofile --norc -c "$worker_body" ci_worker "$worker_state" "$item" "$mode" </dev/null &
      pids[candidate]="$!"
      worker_pids+=("$!")
      timing_files+=("$scratch/$item.timing")
    done
    # No worker runs and none could be admitted: the rest wait for each other, which a plan never asks for. Fail them by name instead of waiting without a bound.
    if ((finished < count && running_cores == 0)); then
      for ((index = 0; index < count; index++)); do
        if ((states[index] != 0)); then continue; fi
        printf 'Local CI: %s can never start: the workers it follows wait for it or for each other.\n' "${items[$index]}" >&2
        failed+=("${items[$index]} (never started)")
        states[index]=4
        finished=$((finished + 1))
      done
    fi
    if ((finished < count)); then sleep 0.5; fi
  done
  for ((index = 0; index < count; index++)); do
    item="${items[$index]}"
    if ((states[index] == 4)); then
      record "$item" "not started"
      continue
    fi
    if is_reused "$item"; then
      printf '\n== %s ==\nReused: it passed in an earlier run.\n' "$item"
      printf '| %s | reused |\n' "$item" >>"$summary"
      continue
    fi
    if ((count != 1)); then
      printf '\n== %s ==\n' "$item"
      cat "$scratch/$item.log"
    fi
    record "$item" "$(cat "$scratch/$item.seconds" 2>/dev/null || printf 'failed')"
  done
}
# A kind of worker without a limit stops the run before the first worker starts.
for item in ${alone[@]+"${alone[@]}"} ${shared[@]+"${shared[@]}"}; do
  set_worker_limit "$item"
done
if is_selected lakehouse_features; then
  set_worker_limit combine_feature_sources
  set_worker_limit combine_feature_columns
fi
if [[ "$part" == "all" ]] && is_selected acquisition; then
  set_worker_limit acquisition_combine
fi
# CI_ADMISSION_ONLY=1 stops here, once every kind of worker of the run has a limit, and prints the workers: the CI groups E2E uses it to check the limits without running a worker.
if [[ "${CI_ADMISSION_ONLY:-0}" == "1" ]]; then
  printf 'admitted workers: %s %s\n' "${alone[*]-}" "${shared[*]-}"
  ci_finished=1
  exit 0
fi
if [[ -n "${alone[*]-}${shared[*]-}" ]]; then reuse_passed ${alone[@]+"${alone[@]}"} ${shared[@]+"${shared[@]}"}; fi
needs_terraform_provider_cache() {
  if [[ "${GITHUB_ACTIONS:-false}" == "true" ]]; then return 1; fi
  if [[ -z "${TF_PLUGIN_CACHE_DIR:-}" ]]; then return 1; fi
  local group
  for group in terraform_checks terraform_services_checks terraform_replace_proofs terraform_state_migration configuration_checks configuration_policy_checks configuration_monitoring_checks configuration_pytest_checks configuration_pytest_data configuration_pytest_policy configuration_pytest_iam configuration_pytest_glossary; do
    if is_selected "$group"; then return 0; fi
  done
  return 1
}
fill_terraform_provider_cache() {
  local started=$SECONDS status=0 marker="$scratch/tf_cache_filled" fill=(fill --cache "$TF_PLUGIN_CACHE_DIR" --marker "$scratch/tf_cache_filled")
  if [[ -n "$worker_override" ]]; then fill+=(--deadline "$worker_override"); fi
  "$python_bin" -m scripts.infrastructure.provider_cache "${fill[@]}" || status=$?
  if ((status == unconfirmed_status)); then
    ci_unconfirmed=1
    exit "$unconfirmed_status"
  fi
  if ((status != 0)); then
    exit "$status"
  fi
  if [[ -f "$marker" ]]; then
    record "terraform provider cache fill" $((SECONDS - started))
  fi
}

printf 'Local CI core budget: %s cores (%s).\n' "$core_budget" "$core_budget_source"
if needs_terraform_provider_cache; then
  fill_terraform_provider_cache
fi
if ((${#alone[@]})); then
  run_items "${alone[@]}"
fi
if ((${#failed[@]})); then
  printf '\nLocal CI failed in: %s\n' "${failed[*]}" >&2
  exit 1
fi
if ((${#shared[@]})); then
  run_items "${shared[@]}"
fi
if ((${#failed[@]})); then
  printf '\nLocal CI failed in: %s\n' "${failed[*]}" >&2
  exit 1
fi

if is_selected lakehouse_features && [[ -z "$feature_shard" && "$part" != "feature_store" ]]; then
  combines=()
  if [[ "$part" != "feature_columns" ]]; then
    combines+=(combine_feature_sources)
  fi
  if [[ "$part" != "feature_sources" ]]; then
    combines+=(combine_feature_columns)
  fi
  run_items "${combines[@]}"
  if ((${#failed[@]})); then
    printf '\nLocal CI failed in: %s\n' "${failed[*]}" >&2
    exit 1
  fi
fi

if [[ "$part" == "all" ]] && is_selected acquisition; then
  run_items acquisition_combine
  if ((${#failed[@]})); then
    printf '\nLocal CI failed in: %s\n' "${failed[*]}" >&2
    exit 1
  fi
fi

confirm_resumed
printf '\nAll local CI checks passed without AWS credentials.\n'
ci_finished=1
