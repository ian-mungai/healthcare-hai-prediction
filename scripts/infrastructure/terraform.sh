#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"
python_bin="${PYTHON_BIN:-$repo_root/.venv/bin/python}"
stack=storage
admin_profile=""
preparation_inputs=""
preparation_sha256=""
mlflow_retention=false
athena_retention=false
prometheus_retention=false
state_admin=""
access_logging=""
disable_state_protection=false
keep_launch_hold=false
continue_token=""
jobs_inputs=""
jobs_sha256=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --iam | --platform | --services | --jobs | --alerts)
      [[ "$stack" == storage ]] || { printf 'Choose one stack: --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
      stack="${1#--}"
      shift
      ;;
    --mlflow-retention)
      [[ "$mlflow_retention" == false ]] || { printf 'Select the MLflow retention rule once.\n' >&2; exit 2; }
      mlflow_retention=true
      shift
      ;;
    --athena-retention)
      [[ "$athena_retention" == false ]] || { printf 'Select the Athena retention rule once.\n' >&2; exit 2; }
      athena_retention=true
      shift
      ;;
    --prometheus-history-retention)
      [[ "$prometheus_retention" == false ]] || { printf 'Select the Prometheus history retention rules once.\n' >&2; exit 2; }
      prometheus_retention=true
      shift
      ;;
    --state-admin)
      [[ -z "$state_admin" && $# -ge 2 && -n "$2" && "$2" != -* ]] || { printf 'Supply one --state-admin principal, role/NAME or user/NAME.\n' >&2; exit 2; }
      state_admin="$2"
      shift 2
      ;;
    --access-logging)
      [[ -z "$access_logging" && $# -ge 2 && -n "$2" && "$2" != -* ]] || { printf 'Supply one --access-logging principal, role/NAME or user/NAME.\n' >&2; exit 2; }
      access_logging="$2"
      shift 2
      ;;
    --disable-state-protection)
      [[ "$disable_state_protection" == false ]] || { printf 'Select --disable-state-protection once.\n' >&2; exit 2; }
      disable_state_protection=true
      shift
      ;;
    --keep-launch-hold)
      [[ "$keep_launch_hold" == false ]] || { printf 'Select --keep-launch-hold once.\n' >&2; exit 2; }
      keep_launch_hold=true
      shift
      ;;
    --continue-launch-hold)
      [[ -z "$continue_token" && $# -ge 2 && "$2" != -* ]] || { printf 'Supply one --continue-launch-hold apply lock token.\n' >&2; exit 2; }
      continue_token="$2"
      shift 2
      ;;
    --jobs-inputs)
      [[ -z "$jobs_inputs" && $# -ge 2 && "$2" != -* ]] || { printf 'Supply one --jobs-inputs path of the reviewed jobs inputs.\n' >&2; exit 2; }
      jobs_inputs="$2"
      shift 2
      ;;
    --jobs-sha256)
      [[ -z "$jobs_sha256" && $# -ge 2 && "$2" != -* ]] || { printf 'Supply one --jobs-sha256 SHA-256 of the reviewed jobs inputs.\n' >&2; exit 2; }
      jobs_sha256="$2"
      shift 2
      ;;
    --preparation-inputs)
      [[ -z "$preparation_inputs" && $# -ge 2 && "$2" != -* ]] || { printf 'Supply one preparation input path.\n' >&2; exit 2; }
      preparation_inputs="$2"
      shift 2
      ;;
    --preparation-sha256)
      [[ -z "$preparation_sha256" && $# -ge 2 && "$2" != -* ]] || { printf 'Supply one preparation SHA-256.\n' >&2; exit 2; }
      preparation_sha256="$2"
      shift 2
      ;;
    --admin-profile) admin_profile="${2:?Supply the approved administrator profile}"; shift 2 ;;
    *) break ;;
  esac
done
if [[ "$mlflow_retention" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The MLflow retention rule belongs to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$athena_retention" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The Athena retention rule belongs to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$prometheus_retention" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The Prometheus history retention rules belong to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ -n "$state_admin" ]]; then
  [[ "$stack" == storage ]] || { printf 'The state prefix belongs to the storage stack: use --state-admin without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ -n "$access_logging" ]]; then
  [[ "$stack" == storage ]] || { printf 'Server access logging belongs to the storage stack: use --access-logging without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$disable_state_protection" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The state prefix belongs to the storage stack: use --disable-state-protection without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
  [[ -z "$state_admin" ]] || { printf -- '--disable-state-protection removes the state protection: do not combine it with --state-admin.\n' >&2; exit 2; }
fi
if [[ -n "$preparation_inputs" || -n "$preparation_sha256" ]]; then
  [[ "$stack" == jobs || "$stack" == services ]] || { printf 'Preparation inputs are allowed only with --jobs or --services.\n' >&2; exit 2; }
fi
if [[ ( -n "$preparation_inputs" && -z "$preparation_sha256" ) || ( -z "$preparation_inputs" && -n "$preparation_sha256" ) ]]; then
  printf 'Supply both --preparation-inputs and --preparation-sha256.\n' >&2
  exit 2
fi
action="${1:?Use plan, apply or validate}"
shift
case "$action" in
  plan|apply|validate) ;;
  *) printf 'Use plan, apply or validate.\n' >&2; exit 2 ;;
esac
if [[ ( "$keep_launch_hold" == true || -n "$continue_token" ) && ( "$stack" != services || "$action" != apply ) ]]; then
  printf -- '--keep-launch-hold and --continue-launch-hold are allowed only with --services apply.\n' >&2
  exit 2
fi
if [[ "$keep_launch_hold" == true && -n "$continue_token" ]]; then
  printf -- '--continue-launch-hold already keeps the launch hold: give only one of the two options.\n' >&2
  exit 2
fi
if [[ -n "$continue_token" && ! "$continue_token" =~ ^[A-Za-z0-9._-]+:[0-9]+:[0-9]{8}T[0-9]{6}Z:[0-9a-f]{8}$ ]]; then
  printf -- '--continue-launch-hold needs the apply lock token that settle --keep-hold printed.\n' >&2
  exit 2
fi
if [[ ( -n "$jobs_inputs" && -z "$jobs_sha256" ) || ( -z "$jobs_inputs" && -n "$jobs_sha256" ) ]]; then
  printf -- '--jobs-inputs and --jobs-sha256 go together; both belong to --keep-launch-hold or --continue-launch-hold.\n' >&2
  exit 2
fi
if [[ -n "$jobs_inputs" && "$keep_launch_hold" != true && -z "$continue_token" ]]; then
  printf -- '--jobs-inputs and --jobs-sha256 are allowed only with --keep-launch-hold or --continue-launch-hold.\n' >&2
  exit 2
fi
if [[ "$keep_launch_hold" == true && -z "$jobs_inputs" ]]; then
  printf -- '--keep-launch-hold starts a host job cap change, which freezes the reviewed jobs inputs: add --jobs-inputs and --jobs-sha256.\n' >&2
  exit 2
fi
if [[ -n "$jobs_inputs" ]]; then
  [[ -f "$jobs_inputs" ]] || { printf -- '--jobs-inputs is not a file, so no launch hold was set.\n' >&2; exit 2; }
  [[ "$("$python_bin" -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$jobs_inputs")" == "$jobs_sha256" ]] || { printf -- '--jobs-sha256 differs from the bytes of --jobs-inputs, so no launch hold was set.\n' >&2; exit 2; }
fi
if [[ -n "$continue_token" ]]; then
  keep_launch_hold=true
fi
for argument in "$@"; do
  case "$argument" in
    -var*|-chdir*) printf 'Set project inputs only in .env.\n' >&2; exit 2 ;;
  esac
done

# Terraform also injects arguments from the environment, including during saved-plan inspection.
for name in "${!TF_CLI_ARGS@}"; do
  case "$name" in
    TF_CLI_ARGS|TF_CLI_ARGS_*)
      if [[ -n "${!name}" ]]; then
        printf 'Unset %s; pass Terraform options explicitly and set project inputs only in .env.\n' "$name" >&2
        exit 2
      fi
      ;;
  esac
done

for name in "${!TF_VAR_@}"; do
  printf 'Unset %s; use the reviewed preparation inputs.\n' "$name" >&2
  exit 2
done

directory="$repo_root/infra"
renderer=scripts.infrastructure.render_project_config
render_args=(--stack "$stack")
if [[ "$stack" == storage && "$mlflow_retention" == true ]]; then
  render_args+=(--mlflow-retention)
fi
if [[ "$stack" == storage && "$athena_retention" == true ]]; then
  render_args+=(--athena-retention)
fi
if [[ "$stack" == storage && "$prometheus_retention" == true ]]; then
  render_args+=(--prometheus-history-retention)
fi
if [[ "$stack" == platform || "$stack" == services || "$stack" == alerts ]]; then
  # The shared renderer writes only the inputs the selected stack declares. The alerts root holds the alert address: apply it only through this wrapper
  # with the project profile, and never plan it in CI.
  directory="$directory/$stack"
  renderer=scripts.infrastructure.render_platform_config
  render_args=(--stack "$stack")
  if [[ -n "$preparation_inputs" ]]; then
    render_args+=(--preparation-inputs "$preparation_inputs" --preparation-sha256 "$preparation_sha256")
  fi
fi
if [[ "$stack" == jobs ]]; then
  directory="$directory/jobs"
  renderer=scripts.infrastructure.render_jobs_config
  render_args=()
  if [[ -n "$preparation_inputs" ]]; then
    render_args+=(--preparation-inputs "$preparation_inputs" --preparation-sha256 "$preparation_sha256")
  fi
fi
if [[ "$stack" == iam ]]; then
  # The project profile is the project's administrator (owner A, Dec 9 2026): without --admin-profile the iam stack plans and applies as the project profile,
  # inside the permissions boundary that its delegated IAM policy requires. --admin-profile names an administrator for the bootstrap only, and the project
  # profile cannot be named as one.
  directory="$directory/iam"
  if [[ -n "$admin_profile" ]]; then
    render_args+=(--admin-profile "$admin_profile")
  fi
elif [[ -n "$admin_profile" ]]; then
  printf 'Administrator profiles are allowed only with --iam.\n' >&2
  exit 2
fi

if [[ "$action" == apply ]]; then
  [[ $# -eq 1 && "$1" != -* ]] || { printf 'Apply requires one reviewed saved-plan path.\n' >&2; exit 2; }
  plan_path="$1"
  if [[ "$plan_path" != /* ]]; then
    plan_path="$directory/$plan_path"
  fi
  render_args+=(--check-plan "$plan_path")
fi

if [[ "$action" != validate ]]; then
  render_args+=(--verify-identity)
fi

state_admin_given="$state_admin"
if [[ "$stack" == storage ]]; then
  # Once the owner approved the state administrator, every storage render carries it: a plan without it would remove the bucket's state statements and
  # lifecycle rules. A different --state-admin is refused. A plan or apply without an approved administrator is refused too when the live bucket already holds
  # the state protection (a checkout without the record), unless --disable-state-protection says that the protection goes on purpose.
  state_given_args=()
  if [[ -n "$state_admin" ]]; then
    state_given_args+=(--state-admin "$state_admin")
  fi
  if [[ "$action" != validate ]]; then
    state_given_args+=(--live)
  fi
  if [[ "$disable_state_protection" == true ]]; then
    state_given_args+=(--disable)
  fi
  state_admin="$("$python_bin" -m scripts.infrastructure.state_protection resolve ${state_given_args[@]+"${state_given_args[@]}"})" || exit 2
fi
if [[ "$stack" == storage && -n "$state_admin" ]]; then
  render_args+=(--state-admin "$state_admin")
fi
access_logging_given="$access_logging"
if [[ "$stack" == storage ]]; then
  # Once the owner approved the access logging reader, every storage render carries it: a plan without it would remove the logging setting of the project
  # bucket (prevent_destroy in infra/logging.tf refuses that too) and the saved-plan check refuses a plan that lacks it. A different reader is refused.
  logging_given_args=()
  if [[ -n "$access_logging" ]]; then
    logging_given_args+=(--access-logging "$access_logging")
  fi
  access_logging="$("$python_bin" -m scripts.infrastructure.access_logging resolve ${logging_given_args[@]+"${logging_given_args[@]}"})" || exit 2
fi
if [[ "$stack" == storage && -n "$access_logging" ]]; then
  render_args+=(--access-logging "$access_logging")
fi
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
# Services and alerts validation needs no rendered inputs or applied platform stack.
if [[ ( "$stack" != services && "$stack" != alerts ) || "$action" != validate ]]; then
  "$python_bin" -m "$renderer" ${render_args[@]+"${render_args[@]}"}
fi
if [[ "$action" == apply && "$stack" == storage && ( -n "$state_admin_given" || -n "$access_logging_given" ) ]]; then
  # The renderer checked the saved plan against the inputs above. The administrator and the logging reader are kept as pending now and count as approved only
  # after the apply exited 0 and the live buckets read back with the protection and the logging. The logging reader's record and the saved plan go through
  # the transition table of access_logging.py, the same one the owner sheet's check-plan reads, which refuses the apply or keeps the reader as pending.
  # Every decision runs before any record is written, so a refused logging plan leaves an earlier pending administrator untouched for its retry.
  if [[ -n "$access_logging_given" ]]; then
    "$python_bin" -m scripts.infrastructure.access_logging check-plan --access-logging "$access_logging_given" "$plan_path" || exit 2
  fi
  if [[ -n "$state_admin_given" ]]; then
    "$python_bin" -m scripts.infrastructure.state_protection remember --state-admin "$state_admin_given" || exit 2
  fi
  if [[ -n "$access_logging_given" ]]; then
    "$python_bin" -m scripts.infrastructure.access_logging remember --access-logging "$access_logging_given" "$plan_path" || exit 2
  fi
  terraform -chdir="$directory" apply -input=false "$@" || {
    code=$?
    if [[ -n "$state_admin_given" ]]; then
      printf 'The storage apply failed, so the state administrator stays pending and counts as no approval.\n' >&2
    fi
    if [[ -n "$access_logging_given" ]]; then
      printf 'The storage apply failed, so the access logging reader stays pending and counts as no approval.\n' >&2
    fi
    exit "$code"
  }
  if [[ -n "$state_admin_given" ]]; then
    "$python_bin" -m scripts.infrastructure.state_protection verify --state-admin "$state_admin_given" || {
      printf 'The storage apply finished but the live bucket did not read back with the state protection. Check the bucket, then plan and apply again with --state-admin.\n' >&2
      exit 1
    }
  fi
  if [[ -n "$access_logging_given" ]]; then
    "$python_bin" -m scripts.infrastructure.access_logging verify --access-logging "$access_logging_given" || {
      printf 'The storage apply finished but the live buckets did not read back with the access logging. Check the buckets, then plan and apply again with --access-logging.\n' >&2
      exit 1
    }
  fi
  exit 0
fi
if [[ "$action" == validate ]]; then
  exec terraform -chdir="$directory" validate "$@"
fi
if [[ "$stack" == iam && "$action" == plan && -n "$admin_profile" ]]; then
  exec terraform -chdir="$directory" plan -input=false "-var=admin_profile=$admin_profile" "$@"
fi
if [[ "$stack" == services && "$action" == apply ]]; then
  # Launch hold during services applies (owner A, Nov 10 2026): take the apply lock (one services apply at a time, across machines), set the
  # hold before the apply changes anything, and clear the hold and release the lock only after the ECS services reach steady state. A failed
  # apply or settle leaves both until the owner resolves them with the lock's token.
  reason="terraform.sh --services apply ${plan_path##*/}"
  lock_args=(--reason "$reason")
  hold_args=(--reason "$reason")
  if [[ -n "$continue_token" ]]; then
    lock_args+=(--continue-token "$continue_token")
  fi
  if [[ "$keep_launch_hold" == true ]]; then
    # A host job cap change: the hold names it, so only finish (after the jobs apply registered every host revision) clears it.
    hold_args+=(--migration)
    if [[ -n "$jobs_inputs" ]]; then
      hold_args+=(--jobs-inputs "$jobs_inputs" --jobs-sha256 "$jobs_sha256")
    fi
  fi
  token="$("$python_bin" -m scripts.infrastructure.services_apply lock "${lock_args[@]}")" || {
    printf 'The apply lock was not taken, so the services apply did not start.\n' >&2
    exit 1
  }
  resolve_hint() {
    if [[ "$keep_launch_hold" == true ]]; then
      printf 'The launch hold and the apply lock stay set, so no host job launches and no other services apply starts. Check the apply and the services, apply the jobs stack, then run:\n' >&2
      printf '  %s -m scripts.infrastructure.services_apply finish --token %s --statement %s\n' "$python_bin" "'$token'" "'jobs applied at the new cap'" >&2
      return
    fi
    printf 'The launch hold and the apply lock stay set, so no host job launches and no other services apply starts. Check the apply and the services, then run:\n' >&2
    printf '  %s -m scripts.infrastructure.services_apply resolve --statement %s --token %s\n' "$python_bin" "'<what you checked>'" "'$token'" >&2
  }
  "$python_bin" -m scripts.infrastructure.services_apply hold "${hold_args[@]}" || {
    printf 'The launch hold could not be set, so the services apply did not start. The apply lock stays set, so no host job launches and no other services apply starts. Check the hold, then run:\n' >&2
    printf '  %s -m scripts.infrastructure.services_apply resolve --statement %s --token %s\n' "$python_bin" "'<what you checked>'" "'$token'" >&2
    exit 1
  }
  if ! terraform -chdir="$directory" apply -input=false "$@"; then
    printf 'The services apply failed.\n' >&2
    resolve_hint
    exit 1
  fi
  if [[ "$keep_launch_hold" == true ]]; then
    # A host job cap change needs the jobs stack applied next: the hold and the lock stay set until the owner runs resolve with the token.
    exec "$python_bin" -m scripts.infrastructure.services_apply settle --token "$token" --keep-hold
  fi
  exec "$python_bin" -m scripts.infrastructure.services_apply settle --token "$token"
fi
exec terraform -chdir="$directory" "$action" -input=false "$@"
