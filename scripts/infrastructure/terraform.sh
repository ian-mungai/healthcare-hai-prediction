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
data_key_cutover=false
before_data_key=false
new_account=false
prometheus_retention=false
state_admin=""
access_logging=""
disable_state_protection=false
keep_launch_hold=false
first_start=false
continue_token=""
jobs_inputs=""
jobs_sha256=""
data_key_services=()
dropped_data_key_services=()
data_volume_snapshot_id=""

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
    --data-key-cutover)
      [[ "$data_key_cutover" == false ]] || { printf 'Select the data key cutover once.\n' >&2; exit 2; }
      data_key_cutover=true
      shift
      ;;
    --before-data-key)
      [[ "$before_data_key" == false ]] || { printf 'Select --before-data-key once.\n' >&2; exit 2; }
      before_data_key=true
      shift
      ;;
    --new-account)
      [[ "$new_account" == false ]] || { printf 'Select --new-account once.\n' >&2; exit 2; }
      new_account=true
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
    --first-start)
      [[ "$first_start" == false ]] || { printf 'Select --first-start once.\n' >&2; exit 2; }
      first_start=true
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
    --data-key-service)
      [[ $# -ge 2 && -n "$2" && "$2" != -* ]] || { printf 'Supply one service name after --data-key-service.\n' >&2; exit 2; }
      data_key_services+=("$2")
      shift 2
      ;;
    --drop-data-key-service)
      [[ $# -ge 2 && -n "$2" && "$2" != -* ]] || { printf 'Supply one service name after --drop-data-key-service.\n' >&2; exit 2; }
      dropped_data_key_services+=("$2")
      shift 2
      ;;
    --data-volume-snapshot-id)
      [[ -z "$data_volume_snapshot_id" && $# -ge 2 && -n "$2" && "$2" != -* ]] || { printf 'Supply one snapshot ID after --data-volume-snapshot-id.\n' >&2; exit 2; }
      data_volume_snapshot_id="$2"
      shift 2
      ;;
    --admin-profile) admin_profile="${2:?Supply the approved administrator profile}"; shift 2 ;;
    *) break ;;
  esac
done
if [[ "$first_start" == true ]]; then
  [[ "$stack" == services && "${1:-}" == apply && "$keep_launch_hold$new_account" == falsefalse && -z "$continue_token" ]] || {
    printf -- '--first-start is for the first services apply of a new account: use it only as --services --first-start apply <plan>, with no option of a host job cap change.\n' >&2
    exit 2
  }
fi
if [[ "$new_account" == true ]]; then
  # The first storage apply of a new, empty account, which works only from nothing (docs/terraform_state_migration.md, first storage of a new account).
  [[ "$stack" == storage && -z "$admin_profile$state_admin$access_logging" && "$data_key_cutover$before_data_key$disable_state_protection" == falsefalsefalse && "$mlflow_retention$athena_retention$prometheus_retention" == falsefalsefalse ]] || {
    printf -- '--new-account is for the first storage apply of a new, empty AWS account and takes no other option.\n' >&2
    exit 2
  }
fi
if [[ "$mlflow_retention" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The MLflow retention rule belongs to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$athena_retention" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The Athena retention rule belongs to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$data_key_cutover" == true ]]; then
  [[ "$stack" == storage ]] || { printf 'The data key cutover belongs to the storage stack: use it without --iam, --platform, --services, --jobs or --alerts.\n' >&2; exit 2; }
fi
if [[ "$before_data_key" == true ]]; then
  # The IAM stack is rendered and applied once, after the administrator created the key (docs/terraform_state_migration.md, data key cutover).
  [[ "$stack" == storage || "$stack" == jobs ]] || { printf 'The time before the data key concerns the storage and jobs stacks: use --before-data-key with --jobs or no stack option. The IAM stack waits for the key.\n' >&2; exit 2; }
  [[ "$data_key_cutover" == false ]] || { printf -- '--before-data-key plans without the data key and --data-key-cutover with it: give only one of the two options.\n' >&2; exit 2; }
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
if [[ ${#data_key_services[@]} -gt 0 || ${#dropped_data_key_services[@]} -gt 0 || -n "$data_volume_snapshot_id" ]]; then
  [[ "$stack" == platform ]] || { printf -- '--data-key-service, --drop-data-key-service and --data-volume-snapshot-id are allowed only with --platform.\n' >&2; exit 2; }
fi
if [[ -n "$data_volume_snapshot_id" ]]; then
  has_volumes=false
  for service in ${data_key_services[@]+"${data_key_services[@]}"}; do
    if [[ "$service" == volumes ]]; then has_volumes=true; fi
  done
  [[ "$has_volumes" == true ]] || { printf -- '--data-volume-snapshot-id requires --data-key-service volumes.\n' >&2; exit 2; }
fi
if [[ ( -n "$preparation_inputs" && -z "$preparation_sha256" ) || ( -z "$preparation_inputs" && -n "$preparation_sha256" ) ]]; then
  printf 'Supply both --preparation-inputs and --preparation-sha256.\n' >&2
  exit 2
fi
action="${1:?Use plan, apply, validate, review-key, apply-key, review-key-policy or apply-key-policy}"
shift
case "$action" in
  plan|apply|validate) ;;
  review-key|apply-key)
    # The data key is created by the named administrator through its own two actions, which make every check of the saved plan themselves
    # (data_key_cutover.py) and take no other option.
    [[ "$stack" == storage && -n "$admin_profile" && -z "$state_admin$access_logging" && "$disable_state_protection$before_data_key" == falsefalse && "$mlflow_retention$athena_retention$prometheus_retention" == falsefalsefalse ]] || {
      printf '%s belongs to the storage stack, needs --admin-profile and takes no option but --data-key-cutover.\n' "$action" >&2
      exit 2
    }
    ;;
  review-key-policy|apply-key-policy)
    # The one key policy update that names the project roles (data key cutover step 3.1) has its own two actions, signed by the project profile, which make
    # every check of the targeted saved plan themselves (data_key_cutover.py) and take no other option.
    [[ "$stack" == storage && -z "$admin_profile$state_admin$access_logging" && "$disable_state_protection$before_data_key" == falsefalse && "$mlflow_retention$athena_retention$prometheus_retention" == falsefalsefalse ]] || {
      printf '%s belongs to the storage stack, runs with the project profile (no --admin-profile) and takes no option but --data-key-cutover.\n' "$action" >&2
      exit 2
    }
    ;;
  *) printf 'Use plan, apply, validate, review-key, apply-key, review-key-policy or apply-key-policy.\n' >&2; exit 2 ;;
esac
if [[ "$before_data_key" == true && ( "$action" == validate || ( "$stack" == jobs && "$action" != plan ) ) ]]; then
  printf -- '--before-data-key is for a plan or an apply of the storage stack and for a plan of the jobs stack: a job without the data key could write nothing, so no jobs apply takes it.\n' >&2
  exit 2
fi
if [[ "$new_account" == true && ( "$action" != apply || $# -ne 0 ) ]]; then
  printf -- '--new-account takes the action apply and nothing after it: it makes the plan itself, shows it and asks before it applies it.\n' >&2
  exit 2
fi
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
    # Terraform reads -flag and --flag alike, so both spellings of a variable or a working directory are refused.
    -var*|--var*|-chdir*|--chdir*) printf 'Set project inputs only in .env.\n' >&2; exit 2 ;;
    # The renderer reads the state of the stack before the plan, so Terraform must plan and apply on that same state.
    -state*|--state*|-backup*|--backup*) printf 'Terraform reads and writes only the state of the stack: remove the state and backup options.\n' >&2; exit 2 ;;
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
if [[ "$stack" == storage && "$data_key_cutover" == true ]]; then
  render_args+=(--data-key-cutover)
fi
if [[ "$stack" == storage && "$before_data_key" == true ]]; then
  render_args+=(--before-data-key)
fi
if [[ "$stack" == storage && "$new_account" == true ]]; then
  render_args+=(--new-account)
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
  if [[ "$first_start" == true ]]; then
    render_args+=(--first-start)
  fi
  if [[ "$stack" == platform ]]; then
    for service in ${data_key_services[@]+"${data_key_services[@]}"}; do
      render_args+=(--data-key-service "$service")
    done
    if [[ -n "$data_volume_snapshot_id" ]]; then
      render_args+=(--data-volume-snapshot-id "$data_volume_snapshot_id")
    fi
    if [[ "$action" != validate ]]; then
      # Every service that the applied state holds on the data key stays selected. Only --drop-data-key-service takes one off. A validate reads no state.
      for service in ${dropped_data_key_services[@]+"${dropped_data_key_services[@]}"}; do
        render_args+=(--drop-data-key-service "$service")
      done
      render_args+=(--keep-applied-data-key-services)
    fi
  fi
fi
if [[ "$stack" == jobs ]]; then
  directory="$directory/jobs"
  renderer=scripts.infrastructure.render_jobs_config
  render_args=()
  if [[ "$before_data_key" == true ]]; then
    render_args+=(--before-data-key)
  fi
  if [[ -n "$preparation_inputs" ]]; then
    render_args+=(--preparation-inputs "$preparation_inputs" --preparation-sha256 "$preparation_sha256")
  fi
fi
if [[ "$stack" == iam ]]; then
  # The project profile is the project's administrator: without --admin-profile the iam stack plans and applies as the project profile,
  # inside the permissions boundary that its delegated IAM policy requires. --admin-profile names an administrator for the bootstrap only, and the project
  # profile cannot be named as one.
  directory="$directory/iam"
  if [[ -n "$admin_profile" ]]; then
    render_args+=(--admin-profile "$admin_profile")
  fi
elif [[ -n "$admin_profile" && "$stack" == storage && "$data_key_cutover" == true && "$action" == plan ]]; then
  # The administrator's first key apply (design 3): a plan of exactly the key and its alias, rendered with no project role in the key policy and signed by
  # the administrator profile. Its review and apply are review-key and apply-key. The whole argument list is the one list of the guide (data key cutover
  # step 1.2): the two targets in this order and -out with one absolute path. No argument is parsed, so no other spelling, order or option passes.
  [[ $# -eq 4 && "$1" == -target=aws_kms_key.data && "$2" == -target=aws_kms_alias.data && "$3" == -out && "$4" == /* ]] || {
    printf -- '--admin-profile plans only the key: give -target=aws_kms_key.data -target=aws_kms_alias.data -out <absolute path of the saved plan>, in this order, and no other argument.\n' >&2
    exit 2
  }
  render_args+=(--admin-profile "$admin_profile")
elif [[ -n "$admin_profile" && ( "$action" == review-key || "$action" == apply-key ) ]]; then
  :
elif [[ -n "$admin_profile" ]]; then
  printf 'Administrator profiles are allowed only with --iam, and with --data-key-cutover for the plan, review-key and apply-key of the key.\n' >&2
  exit 2
fi

if [[ "$action" == apply && "$new_account" == false ]]; then
  [[ $# -eq 1 && "$1" != -* ]] || { printf 'Apply requires one reviewed saved-plan path.\n' >&2; exit 2; }
  plan_path="$1"
  if [[ "$plan_path" != /* ]]; then
    plan_path="$directory/$plan_path"
  fi
  render_args+=(--check-plan "$plan_path")
fi

if [[ "$action" == review-key || "$action" == apply-key ]]; then
  [[ $# -eq 1 && "$1" != -* ]] || { printf '%s requires one saved-plan path.\n' "$action" >&2; exit 2; }
  plan_path="$1"
  if [[ "$plan_path" != /* ]]; then
    plan_path="$directory/$plan_path"
  fi
  check=apply-key
  [[ "$action" == apply-key ]] || check="check-key-plan"
  exec "$python_bin" -m scripts.infrastructure.data_key_cutover "$check" --admin-profile "$admin_profile" "$plan_path"
fi

if [[ "$action" == review-key-policy || "$action" == apply-key-policy ]]; then
  [[ $# -eq 1 && "$1" != -* ]] || { printf '%s requires one saved-plan path.\n' "$action" >&2; exit 2; }
  plan_path="$1"
  if [[ "$plan_path" != /* ]]; then
    plan_path="$directory/$plan_path"
  fi
  check=apply-key-policy
  [[ "$action" == apply-key-policy ]] || check="check-key-policy-plan"
  exec "$python_bin" -m scripts.infrastructure.data_key_cutover "$check" "$plan_path"
fi

if [[ "$action" != validate ]]; then
  render_args+=(--verify-identity)
fi

state_admin_given="$state_admin"
if [[ "$stack" == storage && "$new_account" == false ]]; then
  # With --new-account the renderer refuses every record of a deployment and every answer of S3 but the one that the bucket does not exist.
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
if [[ "$stack" == storage && "$new_account" == false ]]; then
  # Every storage render carries the access logging reader on record: a plan without it would remove the logging setting of the project bucket
  # (prevent_destroy in infra/logging.tf refuses that too) and the saved-plan check refuses a plan that lacks it. The reader of a pending record counts too,
  # because the apply that stopped may have made the setting. A different reader than the approved one is refused.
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
if [[ "$new_account" == true ]]; then
  # The first storage apply takes no plan from its caller. It makes the plan here, from this checkout and from the inputs that it has just rendered from .env,
  # so no plan of another checkout or of another time can be applied. Terraform prints the plan. The renderer then checks the plan file (--check-plan) and
  # the apply below takes that same file, which goes when the run ends.
  first_plan_folder="$(mktemp -d)"
  trap 'rm -rf "$first_plan_folder"' EXIT
  plan_path="$first_plan_folder/first_storage.tfplan"
  "$python_bin" -m "$renderer" "${render_args[@]}"
  terraform -chdir="$directory" plan -input=false -out="$plan_path"
  render_args+=(--check-plan "$plan_path")
fi
# Services and alerts validation needs no rendered inputs or applied platform stack.
if [[ ( "$stack" != services && "$stack" != alerts ) || "$action" != validate ]]; then
  "$python_bin" -m "$renderer" ${render_args[@]+"${render_args[@]}"}
fi
if [[ "$action" == apply && "$stack" == storage ]]; then
  # Every storage apply is judged by the content of its saved plan, before anything is recorded or applied: a plan that creates the data key or changes it,
  # its key policy included, is refused (each has its own entry point), a plan that removes a lifecycle rule of a retention option is refused, a plan that
  # changes the access logging passes the logging migration's guard or is refused and a plan that turns the write denies on needs the recorded stage
  # roles-named and may change nothing else. The options given here skip none of it; --access-logging only supplies the reader that the logging guard
  # compares with.
  check_args=()
  if [[ -n "$access_logging_given" ]]; then
    check_args+=(--access-logging "$access_logging_given")
  fi
  "$python_bin" -m scripts.infrastructure.data_key_cutover check-apply ${check_args[@]+"${check_args[@]}"} "$plan_path" || exit 2
fi
if [[ "$action" == apply && ( "$stack" == jobs || "$stack" == services ) ]]; then
  # A plan that gives the tasks the data key is applied only from the recorded cutover stage whose key policy names their roles. A plan stays allowed.
  "$python_bin" -m scripts.infrastructure.data_key_cutover check-apply --stack "$stack" "$plan_path" || exit 2
fi
if [[ "$action" == apply && "$stack" == storage && ( -n "$state_admin_given" || -n "$access_logging_given" ) ]]; then
  # The renderer checked the saved plan against the inputs above and check-apply judged its changes. The logging reader, and an
  # administrator without a verified record, are kept as pending now. After the apply exited 0 each one counts as approved by its own read-back of the live
  # bucket: the logging first, then the protection. Every decision ran
  # before any record is written, so a refused logging plan leaves an earlier pending administrator untouched for its retry.
  if [[ -n "$state_admin_given" ]]; then
    "$python_bin" -m scripts.infrastructure.state_protection remember --state-admin "$state_admin_given" || exit 2
  fi
  if [[ -n "$access_logging_given" ]]; then
    "$python_bin" -m scripts.infrastructure.access_logging remember --access-logging "$access_logging_given" "$plan_path" || exit 2
  fi
  terraform -chdir="$directory" apply -input=false "$@" || {
    code=$?
    if [[ -n "$state_admin_given" ]]; then
      printf 'The storage apply failed, so it approves no state administrator: one that was not verified before stays pending.\n' >&2
    fi
    if [[ -n "$access_logging_given" ]]; then
      printf 'The storage apply failed, so the access logging reader stays pending and counts as no approval.\n' >&2
    fi
    exit "$code"
  }
  # The logging reader first: the state check reads the whole bucket policy and takes the reader of its log statements only from a verified record.
  if [[ -n "$access_logging_given" ]]; then
    "$python_bin" -m scripts.infrastructure.access_logging verify --access-logging "$access_logging_given" || {
      printf 'The storage apply finished but the live buckets did not read back with the access logging. Check the buckets, then plan and apply again with --access-logging.\n' >&2
      if [[ -n "$state_admin_given" ]]; then
        printf 'The state protection was not read back, so a state administrator that was not verified before stays pending: give --state-admin again as well.\n' >&2
      fi
      exit 1
    }
  fi
  if [[ -n "$state_admin_given" ]]; then
    "$python_bin" -m scripts.infrastructure.state_protection verify --state-admin "$state_admin_given" || {
      printf 'The storage apply finished but the live bucket did not read back with the state protection. Check the bucket, then plan and apply again with --state-admin.\n' >&2
      exit 1
    }
  fi
  exit 0
fi
if [[ "$new_account" == true ]]; then
  # Every check of the plan above passed. Only the typed word applies it, as a whole line with no blank beside it: read fails on an input that ends before the end of its line.
  printf 'Apply the plan above, the first storage of the account of .env? Type "apply" to continue: '
  if ! IFS= read -r answer || [[ "$answer" != apply ]]; then
    printf 'Not applied.\n' >&2
    exit 1
  fi
  terraform -chdir="$directory" apply -input=false "$plan_path" || {
    code=$?
    printf -- '--new-account does not go on with an apply that stopped. Go back to nothing first: docs/terraform_state_migration.md (way back after a first apply that stopped).\n' >&2
    exit "$code"
  }
  exit 0
fi
if [[ "$action" == validate ]]; then
  exec terraform -chdir="$directory" validate "$@"
fi
if [[ "$stack" == iam && "$action" == plan && -n "$admin_profile" ]]; then
  exec terraform -chdir="$directory" plan -input=false "-var=admin_profile=$admin_profile" "$@"
fi
if [[ "$stack" == services && "$action" == apply ]]; then
  # Launch hold during services applies: take the apply lock (one services apply at a time, across machines), set the
  # hold before the apply changes anything, and clear the hold and release the lock only after the ECS services reach steady state. A failed
  # apply or settle leaves both until the owner resolves them with the lock's token.
  reason="terraform.sh --services apply ${plan_path##*/}"
  lock_args=(--reason "$reason")
  hold_args=(--reason "$reason")
  if [[ "$first_start" == true ]]; then
    lock_args+=(--first-start)
  fi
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
  # The exit code with which services_apply answers for a first services apply that Terraform did not finish (UNFINISHED).
  unfinished=3
  first_start_hint() {
    # Ends with the three commands, so a person runs the last lines from the top. %q keeps a path with a blank as one word.
    local again=(bash scripts/infrastructure/terraform.sh --services)
    if [[ -n "$preparation_inputs" ]]; then
      again+=(--preparation-inputs "$preparation_inputs" --preparation-sha256 "$preparation_sha256")
    fi
    printf 'Correct the cause above. Then run these three commands in this order. The first one only gives back the apply lock: it removes no service and keeps the launch hold. The second one makes a new plan. The third one repeats this apply:\n' >&2
    printf "  %q -m scripts.infrastructure.services_apply end-teardown --token '%s'\n" "$python_bin" "$1" >&2
    printf '  %s\n' "$(printf '%q ' "${again[@]}" plan)$(printf '%q' "-out=$plan_path")" "$(printf '%q ' "${again[@]}" --first-start apply)$(printf '%q' "$plan_path")" >&2
  }
  token="$("$python_bin" -m scripts.infrastructure.services_apply lock "${lock_args[@]}")" || {
    code=$?
    printf 'The apply lock was not taken, so the services apply did not start.\n' >&2
    if [[ "$code" -eq "$unfinished" ]]; then
      printf 'If that apply still runs, wait for it. If it stopped:\n' >&2
      first_start_hint "$token"
    fi
    exit 1
  }
  if [[ "$first_start" == true ]]; then
    hold_args+=(--first-start --token "$token")
  fi
  first_start_way() {
    # Terraform can end with an error after it saved everything, so services_apply reads what is left and names the way on.
    local code=0
    "$python_bin" -m scripts.infrastructure.services_apply status --first-start --token "$token" >&2 || code=$?
    [[ "$code" -ne "$unfinished" ]] || first_start_hint "$token"
  }
  resolve_hint() {
    if [[ "$first_start" == true ]]; then
      printf 'The launch hold and the apply lock stay set, so no host job launches and no other services apply starts.\n' >&2
      first_start_way
      return
    fi
    if [[ "$keep_launch_hold" == true ]]; then
      printf 'The launch hold and the apply lock stay set, so no host job launches and no other services apply starts. Check the apply and the services, apply the jobs stack, then run:\n' >&2
      printf '  %s -m scripts.infrastructure.services_apply finish --token %s --statement %s\n' "$python_bin" "'$token'" "'jobs applied at the new cap'" >&2
      return
    fi
    printf 'The launch hold and the apply lock stay set, so no host job launches and no other services apply starts. Check the apply and the services, then run:\n' >&2
    printf '  %s -m scripts.infrastructure.services_apply resolve --statement %s --token %s\n' "$python_bin" "'<what you checked>'" "'$token'" >&2
  }
  "$python_bin" -m scripts.infrastructure.services_apply hold "${hold_args[@]}" || {
    if [[ "$first_start" == true ]]; then
      printf 'The launch hold could not be set, so the services apply did not start. The apply lock stays set.\n' >&2
      first_start_way
      exit 1
    fi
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
  if [[ "$first_start" == true ]]; then
    code=0
    "$python_bin" -m scripts.infrastructure.services_apply settle --token "$token" --first-start || code=$?
    [[ "$code" -eq "$unfinished" ]] || exit "$code"
    first_start_hint "$token"
    exit 1
  fi
  exec "$python_bin" -m scripts.infrastructure.services_apply settle --token "$token"
fi
exec terraform -chdir="$directory" "$action" -input=false "$@"
