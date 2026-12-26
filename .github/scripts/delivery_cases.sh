#!/usr/bin/env bash
# Cases for the image push and model API deploy workflows: the build arguments that honor the registry's dockerfile field, and the deployment check that
# refuses a service that ECS rolled back. Synthetic service documents only; nothing calls AWS or Docker. Run from the repository root.
set -euo pipefail

failures=0
build_args=.github/scripts/image_build_args.sh
deployment_check=.github/scripts/deployment_check.sh
images=infra/services/images.json
push=.github/workflows/push_image.yml
deploy=.github/workflows/deploy_model_api.yml
scratch="$(mktemp -d)"
trap 'rm -r "$scratch"' EXIT

check() {
  local label="$1"
  shift
  if "$@"; then
    echo "ok: $label"
  else
    echo "FAILED: $label" >&2
    failures=$((failures + 1))
  fi
}

# --- image build arguments -------------------------------------------------------------------------------------------------------------
cat > "$scratch/images.json" << 'JSON'
{"images": {
  "rooted": {"kind": "build", "context": ".", "dockerfile": "services/rooted/Dockerfile", "tag": "1"},
  "nested": {"kind": "build", "context": "services/nested", "dockerfile": "Dockerfile.arm", "tag": "1"},
  "plain": {"kind": "build", "context": "services/plain", "tag": "1"},
  "shared": {"kind": "build", "context": "services/shared", "build_contexts": {"hai": "services/hai", "dvc": "scripts/dvc"}, "tag": "1"},
  "argued": {"kind": "build", "context": "services/argued", "build_args": {"SECOND": "2", "FIRST": "1"}, "build_contexts": {"hai": "services/hai"}, "tag": "1"},
  "mirrored": {"kind": "mirror", "tag": "1"}
}}
JSON

args_of() { bash "$build_args" "$scratch/images.json" "$1"; }

script_exists() { [[ -f "$build_args" ]]; }
rooted_names_its_dockerfile() { [[ "$(args_of rooted)" == $'--file=services/rooted/Dockerfile\n.' ]]; }
nested_joins_context_and_dockerfile() { [[ "$(args_of nested)" == $'--file=services/nested/Dockerfile.arm\nservices/nested' ]]; }
plain_has_no_file_option() { [[ "$(args_of plain)" == "services/plain" ]]; }
shared_lists_build_contexts() { [[ "$(args_of shared)" == $'--build-context=dvc=scripts/dvc\n--build-context=hai=services/hai\nservices/shared' ]]; }
argued_lists_its_build_arguments() {
  [[ "$(args_of argued)" == $'--build-arg=FIRST=1\n--build-arg=SECOND=2\n--build-context=hai=services/hai\nservices/argued' ]]
}
every_real_build_argument_is_printed() {
  local name wanted found=0
  while IFS=$'\t' read -r name wanted; do
    args_of_real "$name" | grep -qxF -- "--build-arg=$wanted" || return 1
    found=$((found + 1))
  done < <(jq -r '.images | to_entries[] | .key as $name | .value.build_args // {} | to_entries[] | "\($name)\t\(.key)=\(.value)"' "$images")
  ((found > 0))
}
refuses_a_mirror_and_an_unknown_image() { [[ -f "$build_args" ]] && ! args_of mirrored > /dev/null 2>&1 && ! args_of absent > /dev/null 2>&1; }
real_dockerfiles_exist() {
  local name file found=0
  while IFS= read -r name; do
    file="$(args_of_real "$name" | grep '^--file=' | cut -d= -f2-)" || return 1
    [[ -f "$file" ]] || return 1
    found=$((found + 1))
  done < <(jq -r '.images | to_entries[] | select(.value.kind == "build" and .value.dockerfile != null) | .key' "$images")
  [[ $found -ge 2 ]]
}
args_of_real() { bash "$build_args" "$images" "$1"; }
model_api_and_streamlit_name_their_dockerfiles() {
  [[ "$(args_of_real model_api | grep -c '^--file=services/model_api/Dockerfile$')" -eq 1 && "$(args_of_real streamlit | grep -c '^--file=services/streamlit/Dockerfile$')" -eq 1 ]]
}
push_workflow_uses_the_script() {
  local old_form="--push \"\$context\""
  grep -q 'bash .github/scripts/image_build_args.sh' "$push" && ! grep -qF -- "$old_form" "$push"
}

# The Dockerfiles copy requirement files that Git ignores and that lock_env generates from uv.lock (the first run of the workflow failed with
# "/services/model_api/requirements.txt": not found). So the workflow must write them, from the real lock, before the image build.
line_of_push() { grep -n -- "$1" "$push" | head -1 | cut -d: -f1; }
push_generates_the_lock_files_before_the_build() {
  local generate build
  generate="$(line_of_push 'scripts.quality.lock_env images')"
  build="$(line_of_push 'buildx build --platform')"
  [[ -n "$generate" && -n "$build" && "$generate" -lt "$build" ]]
}
push_installs_the_pinned_uv_before_it_generates() {
  local install generate
  install="$(line_of_push 'scripts/quality/install_tools.py --tool uv')"
  generate="$(line_of_push 'scripts.quality.lock_env images')"
  [[ -n "$install" && -n "$generate" && "$install" -lt "$generate" ]]
}
push_sets_up_python_before_it_generates() {
  local setup generate
  setup="$(line_of_push 'actions/setup-python@')"
  generate="$(line_of_push 'scripts.quality.lock_env images')"
  [[ -n "$setup" && -n "$generate" && "$setup" -lt "$generate" ]] && grep -q 'python-version: "3.13"' "$push"
}
# The hardened base images of the Dockerfiles come from dhi.io, which refuses an anonymous pull, and a hosted runner starts with no sign-in. The step takes the Docker
# ID from the environment secret DHI_USERNAME and the token's secret name from the repository variable DHI_TOKEN_SECRET_NAME (the owner sets both), reads the read-only token from
# Secrets Manager through the image push role (no GitHub secret holds it), masks it and passes it to the login on standard input.
# It runs here with two stand-ins that record their arguments: record_aws answers the secret read with a value and records its arguments, and record_login records the
# login, its standard input and whether the token is in its environment. They have fixed names, which the test copy of the script runs in place of the programs that
# the real lines name. Those programs must be the ones the other steps run (aws for the credentials and the registry token, the one the build line runs for the login),
# and a fixture never takes the name of a program that a check guards (docker, podman, buildah or any other).
dhi_step() { awk '$0 == "      - name: Sign in to the hardened image registry" {on = 1; next} on && /^      - / {exit} on {print}' "$push"; }
dhi_script() { dhi_step | awk '/^        run: \|$/ {run = 1; next} run {sub(/^          /, ""); print}'; }
dhi_env() { dhi_step | awk '/^        env:$/ {on = 1; next} /^        run:/ {exit} on {print}'; }
login_program="$(dhi_script | sed -n 's/.*| \([a-z]*\) login dhi\.io .*/\1/p')"
build_program="$(sed -n 's/^ *\([a-z]*\) buildx build --platform.*/\1/p' "$push" | head -n 1)"
read_program="$(dhi_script | sed -n 's/.*[$](\([a-z]*\) secretsmanager get-secret-value .*/\1/p' | head -n 1)"
dhi_bin="$scratch/dhi_bin"
mkdir -p "$dhi_bin"
cat > "$dhi_bin/record_login" << 'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$DHI_CALLS"
[[ -t 0 ]] || cat > "$DHI_STDIN"
env > "$DHI_ENVIRONMENT"
STUB
cat > "$dhi_bin/record_aws" << 'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$DHI_AWS_CALLS"
arguments=" $* "
name=""
while [[ $# -gt 0 ]]; do [[ "$1" == --secret-id=* ]] && name="${1#--secret-id=}"; shift; done
[[ "${DHI_STUB_MISSING:-}" == token ]] && { echo "ResourceNotFoundException: secret $name" >&2; exit 254; }
[[ "$name" == "${DHI_STUB_NAME:-}" ]] || { echo "AccessDenied: secret $name" >&2; exit 254; }
# As the AWS CLI answers: the JSON document holds the value with every line break, and the text output is the value and one line feed.
if [[ "$arguments" == *" --output json "* ]]; then
  jq -n --rawfile value "$DHI_STUB_TOKEN_FILE" '{Name: "stand-in", SecretString: $value}'
else
  cat "$DHI_STUB_TOKEN_FILE"
  printf '\n'
fi
STUB
chmod +x "$dhi_bin/record_login" "$dhi_bin/record_aws"
# The test copy of the step's script: its lines run the stand-ins. A script whose lines name other programs is left as it is, so it fails the sign-in cases.
dhi_test_script() {
  dhi_script | sed -e "s/| ${login_program:-missing_login_program} login dhi\.io /| record_login login dhi.io /" -e "s/\$(${read_program:-missing_read_program} secretsmanager get-secret-value /\$(record_aws secretsmanager get-secret-value /g"
}
dhi_fixture_has_fixed_names() { [[ -x "$dhi_bin/record_login" && -x "$dhi_bin/record_aws" && "$(find "$dhi_bin" -type f | wc -l | tr -d ' ')" == 2 ]]; }
# username, token, secret name and, optionally, "token" to make the stand-in report the secret missing; the status of the step's script. The step gets the two
# settings through its environment, as the workflow's env block passes them; an empty argument leaves the variable unset.
dhi_login() {
  local -a settings=()
  [[ -z "$1" ]] || settings+=("DHI_USERNAME=$1")
  [[ -z "$3" ]] || settings+=("DHI_TOKEN_SECRET_NAME=$3")
  rm -f "$scratch/dhi_calls" "$scratch/dhi_stdin" "$scratch/dhi_aws_calls" "$scratch/dhi_environment"
  # The stand-in reads the token from a file, so that no variable of the test holds it: the check for the token in the login's environment then means something.
  printf '%s' "$2" > "$scratch/dhi_token_file"
  env ${settings[@]+"${settings[@]}"} DHI_STUB_NAME="$3" DHI_STUB_TOKEN_FILE="$scratch/dhi_token_file" DHI_STUB_MISSING="${4:-}" DHI_CALLS="$scratch/dhi_calls" DHI_STDIN="$scratch/dhi_stdin" \
    DHI_AWS_CALLS="$scratch/dhi_aws_calls" DHI_ENVIRONMENT="$scratch/dhi_environment" PATH="$dhi_bin:$PATH" bash -euo pipefail -c "$(dhi_test_script)" > "$scratch/dhi_out" 2>&1
}
dhi_step_exists() { [[ -n "$(dhi_script)" && -n "$login_program" && "$login_program" == "$build_program" && "$read_program" == aws ]]; }
dhi_login_signs_in_with_the_variable_and_the_secret() { dhi_step_exists && dhi_login user_a token_b team/dhi_secret && [[ "$(cat "$scratch/dhi_calls")" == "login dhi.io --username user_a --password-stdin" && "$(cat "$scratch/dhi_stdin")" == "token_b" ]]; }
dhi_login_reads_exactly_one_secret_by_the_variable() {
  dhi_step_exists && dhi_login user_a token_b team/dhi_secret || return 1
  [[ "$(wc -l < "$scratch/dhi_aws_calls" | tr -d ' ')" == 1 ]] || return 1
  grep -qx -- 'secretsmanager get-secret-value --secret-id=team/dhi_secret --output json' "$scratch/dhi_aws_calls" && ! grep -q 'ssm' "$scratch/dhi_aws_calls"
}
# A name may start with "-" (the bootstrap accepts it). The name goes in the --secret-id=<name> form, so the AWS CLI never reads it as an option of its own.
dhi_login_passes_a_name_with_a_leading_dash_as_the_value_of_its_option() {
  dhi_step_exists && dhi_login user_a token_b -dhi_token || return 1
  grep -qx -- 'secretsmanager get-secret-value --secret-id=-dhi_token --output json' "$scratch/dhi_aws_calls" || return 1
  ! awk '{for (i = 1; i <= NF; i++) if ($i == "-dhi_token") found = 1} END {exit !found}' "$scratch/dhi_aws_calls" && [[ "$(cat "$scratch/dhi_stdin")" == "token_b" ]]
}
dhi_login_keeps_the_token_off_the_command_line_and_the_environment() {
  dhi_step_exists && dhi_login user_a token_b team/dhi_secret && [[ -s "$scratch/dhi_calls" && -s "$scratch/dhi_environment" ]] || return 1
  ! grep -q token_b "$scratch/dhi_calls" "$scratch/dhi_aws_calls" "$scratch/dhi_environment"
}
dhi_login_stops_when_the_secret_cannot_be_read() {
  dhi_step_exists || return 1
  ! dhi_login user_a token_b team/dhi_secret token || return 1
  [[ ! -e "$scratch/dhi_calls" ]] || return 1
  grep -q 'team/dhi_secret' "$scratch/dhi_out" && ! grep -q token_b "$scratch/dhi_out"
}
dhi_login_stops_when_the_token_is_empty() {
  dhi_step_exists || return 1
  ! dhi_login user_a "" team/dhi_secret || return 1
  [[ ! -e "$scratch/dhi_calls" ]] || return 1
  grep -q 'team/dhi_secret' "$scratch/dhi_out"
}
dhi_login_stops_and_names_the_owner_task_when_a_setting_is_missing() {
  local row username secret missing_setting kind
  dhi_step_exists || return 1
  for row in "|team/dhi_secret|DHI_USERNAME|the secret DHI_USERNAME of this job's GitHub environment" "user_a||DHI_TOKEN_SECRET_NAME|the GitHub Actions repository variable DHI_TOKEN_SECRET_NAME" "||DHI_USERNAME|the secret DHI_USERNAME of this job's GitHub environment"; do
    IFS='|' read -r username secret missing_setting kind <<< "$row"
    ! dhi_login "$username" token_b "$secret" || return 1
    [[ ! -e "$scratch/dhi_calls" && ! -e "$scratch/dhi_aws_calls" ]] || return 1
    grep -q 'Owner task' "$scratch/dhi_out" && grep -q "$missing_setting" "$scratch/dhi_out" && grep -qF "$kind" "$scratch/dhi_out" || return 1
  done
}
dhi_token_is_masked_before_the_login_and_never_printed() {
  dhi_step_exists && dhi_login user_a token_b team/dhi_secret || return 1
  [[ "$(grep -c '^::add-mask::' "$scratch/dhi_out")" == 1 ]] && grep -qx '::add-mask::token_b' "$scratch/dhi_out" || return 1
  ! grep -v '^::add-mask::' "$scratch/dhi_out" | grep -q token_b
}
# A secret value of more than one line would make the first line the text of the mask command and print the rest unmasked. The step refuses a line break in the token before
# the mask command and before docker starts, and says so without printing any part of the value.
dhi_login_refuses_a_token_with_a_line_break_before_masking_or_login() {
  local token
  dhi_step_exists || return 1
  for token in $'line_one\nline_two' $'carriage\rreturn' $'ends_with_carriage\r' $'first\r\nsecond'; do
    ! dhi_login user_a "$token" team/dhi_secret || return 1
    [[ ! -e "$scratch/dhi_calls" ]] || return 1
    ! grep -q '^::add-mask::' "$scratch/dhi_out" || return 1
    grep -q 'line break' "$scratch/dhi_out" && grep -q 'team/dhi_secret' "$scratch/dhi_out" || return 1
    ! grep -q -e line_one -e line_two -e carriage -e second "$scratch/dhi_out" || return 1
  done
}
# Command substitution strips the line feeds at the end of its output, so a check of the shell variable never sees them. The step validates the decoded JSON string.
dhi_login_refuses_a_token_that_ends_in_a_line_feed() {
  local token
  dhi_step_exists || return 1
  for token in $'token_b\n' $'token_b\n\n' $'token_b\r\n' $'\n'; do
    ! dhi_login user_a "$token" team/dhi_secret || return 1
    [[ ! -e "$scratch/dhi_calls" ]] || return 1
    ! grep -q '^::add-mask::' "$scratch/dhi_out" || return 1
    grep -q 'line break' "$scratch/dhi_out" && grep -q 'team/dhi_secret' "$scratch/dhi_out" || return 1
    ! grep -q token_b "$scratch/dhi_out" || return 1
  done
}
dollar='$'
dhi_settings_are_read_through_the_environment() {
  dhi_step_exists || return 1
  grep -qxF "          DHI_USERNAME: ${dollar}{{ secrets.DHI_USERNAME }}" <<< "$(dhi_env)" && grep -qxF "          DHI_TOKEN_SECRET_NAME: ${dollar}{{ vars.DHI_TOKEN_SECRET_NAME }}" <<< "$(dhi_env)" &&
    ! dhi_script | grep -qF "${dollar}{{"
}
no_github_secret_holds_the_token() { [[ "$(dhi_step | grep -o 'secrets\.[A-Za-z_]*')" == secrets.DHI_USERNAME ]] && ! grep -q 'secrets\.DHI_TOKEN' "$push" && ! grep -q 'ssm get-parameter\|dhi_login\.py\|/dhi_username\|/dhi_token' "$push"; }
dhi_login_comes_before_the_build_and_after_the_credentials() {
  local credentials login build
  credentials="$(line_of_push 'name: Assume the image push role')"
  login="$(line_of_push 'name: Sign in to the hardened image registry')"
  build="$(line_of_push 'buildx build --platform')"
  [[ -n "$credentials" && -n "$login" && -n "$build" && "$credentials" -lt "$login" && "$login" -lt "$build" ]]
}
push_checks_out_the_lfs_lock() { grep -A6 'actions/checkout@' "$push" | grep -q 'lfs: true'; }
push_pins_every_action_by_sha() { ! grep -E '^\s*(- )?uses: ' "$push" | grep -Ev '@[0-9a-f]{40}( |$)' | grep -q .; }
push_keeps_minimal_permissions_on_arm() {
  grep -q '^permissions: {}' "$push" && grep -q 'runs-on: ubuntu-24.04-arm' "$push" && [[ "$(grep -c 'contents: read' "$push")" -eq 1 && "$(grep -c 'id-token: write' "$push")" -eq 1 ]]
}
every_ignored_dockerfile_input_is_generated() {
  # Each source file a built image's Dockerfile copies (not from another stage) and Git ignores must be one lock_env images writes.
  local name context dockerfile line token prefix missing=0
  local -a words
  while IFS=$'\t' read -r name context dockerfile; do
    dockerfile="${dockerfile:-$context/Dockerfile}"
    prefix="$context/"
    [[ "$context" == . ]] && prefix=""
    while IFS= read -r line; do
      read -r -a words <<< "$line"
      for token in "${words[@]:1:${#words[@]}-2}"; do # the sources: after COPY, before the destination
        [[ "$token" == --* ]] && continue
        git check-ignore -q -- "$prefix$token" 2> /dev/null || continue
        grep -qF "\"$prefix$token\"" scripts/quality/lock_env.py || { echo "$name: $prefix$token is ignored and not written by lock_env images" >&2; missing=1; }
      done
    done < <(grep -E '^COPY ' "$dockerfile" | grep -v -- '--from=')
  done < <(jq -r '.images | to_entries[] | select(.value.kind == "build") | [.key, .value.context, .value.dockerfile // ""] | @tsv' "$images")
  [[ $missing -eq 0 ]]
}

# The analytics image installs the DuckDB extensions and compares each file with its pin (services/analytics/extensions) before it goes on. The layer's own command runs here
# with a stand-in for the DuckDB program and pins of the stand-in's files, so no extension is downloaded or loaded. The stand-in writes one file for each INSTALL where DuckDB
# keeps it, the metadata file that DuckDB writes beside it, and the list that the image keeps for COPY. scripts/acquisition/tests/test_publisher_image.py checks the real pin lists.
extension_dir="$scratch/extensions_case"
mkdir -p "$extension_dir/bin" "$extension_dir/pins"
cat > "$extension_dir/bin/duckdb" << 'STUB'
#!/bin/sh
folder="$HOME/.duckdb/extensions/$STAND_IN_FOLDER"
mkdir -p "$folder"
for name in $(printf '%s' "$2" | tr ';' '\n' | sed -n 's/^ *INSTALL //p'); do
  [ "$name" = "$STAND_IN_MISSING" ] || printf '%s' "$name$STAND_IN_CHANGE" > "$folder/$name.duckdb_extension"
  echo metadata > "$folder/$name.duckdb_extension.info"
done
if [ -n "$STAND_IN_ADDED" ]; then
  mkdir -p "$(dirname "$HOME/.duckdb/extensions/$STAND_IN_ADDED")"
  if [ -n "$STAND_IN_MOVED" ]; then mv "$folder/$STAND_IN_MOVED.duckdb_extension" "$HOME/.duckdb/extensions/$STAND_IN_ADDED"; else echo more > "$HOME/.duckdb/extensions/$STAND_IN_ADDED"; fi
fi
case "$2" in COPY*) echo listed > "$HOME/extensions.csv" ;; esac
STUB
chmod +x "$extension_dir/bin/duckdb"
extension_layer() {
  awk '/^RUN .*duckdb -c "INSTALL / {on = 1; sub(/^RUN /, "")} on {more = sub(/ \\$/, ""); printf "%s", $0; if (!more) exit}' services/analytics/Dockerfile |
    sed -e "s#/opt/analytics_home#$extension_dir/user#g" -e "s#/opt/analytics/extensions#$extension_dir/pins#g"
}
for platform in linux_amd64 linux_arm64; do
  for name in aws avro httpfs iceberg ui; do
    printf '%s  %s\n' "$(printf '%s' "$name" | sha256sum | cut -d' ' -f1)" "$extension_dir/user/.duckdb/extensions/v1.0.0/$platform/$name.duckdb_extension"
  done > "$extension_dir/pins/$platform.sha256"
done
# version/platform folder, text added to every file, extension left out, file added below the extension folder, extension that is renamed to that added file; the status of the
# layer's command. The list is written only after the installed files were the pinned files and every digest matched.
extension_build() {
  rm -rf "${extension_dir:?}/user"
  mkdir "$extension_dir/user"
  env STAND_IN_FOLDER="$1" STAND_IN_CHANGE="${2:-}" STAND_IN_MISSING="${3:-}" STAND_IN_ADDED="${4:-}" STAND_IN_MOVED="${5:-}" PATH="$extension_dir/bin:$PATH" sh -c "$(extension_layer)" > "$extension_dir/out" 2>&1
}
extension_build_passes() { extension_build "$@" && [[ -s "$extension_dir/user/extensions.csv" ]]; }
# The same stop, before a digest is compared: sha256sum prints a line for each file that it reads.
extension_list_stops() { extension_build_stops "$@" && grep -qF 'are not exactly the files of' "$extension_dir/out" && ! grep -qE ': (OK|FAILED)' "$extension_dir/out"; }
# The same stop, with the files of each kind named: the text of a missing file, then the text of an additional one, "" when there is none of that kind.
extension_list_names() {
  local folder="$extension_dir/user/.duckdb/extensions" missing="$1" additional="$2"
  shift 2
  extension_list_stops "$@" &&
    [[ "$(grep '^missing: ' "$extension_dir/out")" == "${missing:+missing: $folder/$missing}" && "$(grep '^additional: ' "$extension_dir/out")" == "${additional:+additional: $folder/$additional}" ]]
}
extension_build_stops() { ! extension_build "$@" && [[ -d "$extension_dir/user/.duckdb/extensions/$1" && ! -e "$extension_dir/user/extensions.csv" ]]; }

# The installer picks the release of the runner's own platform and fails with a KeyError when the manifest has none, so a job on an arm64 runner broke before its
# build when uv had no linux_aarch64 release. Each job that runs install_tools.py needs a release of every tool it installs for its own runner platform.
tools_manifest=config/quality_tools.json
installed_tool_platforms() { # "runner tool" for each tool each job installs; "ALL" when no --tool names one
  # Lines that end in a backslash are joined first. A call is the script form (install_tools.py) or the module form (scripts.quality.install_tools); it ends at the
  # next && || ; or |. The script path may be quoted. It names tools as --tool X or --tool=X. Comment lines are skipped.
  awk -v sq="'" '
    function scan(line,    call, n, parts, i, count) {
      if (line ~ /^[[:space:]]*#/) return
      while (match(line, "[/.]install_tools(\\.py)?[\"" sq "]?([[:space:]]|$)")) {
        call = substr(line, RSTART + RLENGTH - 1)
        line = call
        sub(/(&&|\|\||;|\|).*/, "", call)
        n = split(call, parts, /[[:space:]]+/)
        count = 0
        for (i = 1; i <= n; i++) {
          if (parts[i] == "--tool" && i < n) { print runner, unquote(parts[i + 1]); count++ }
          else if (parts[i] ~ /^--tool=./) { print runner, unquote(substr(parts[i], 8)); count++ }
        }
        if (count == 0) print runner, "ALL"
        sub(/^[^&;|]*/, "", line)
      }
    }
    function unquote(word) { gsub("[\"" sq "]", "", word); return word }
    {
      logical = logical $0
      if (logical ~ /\\[[:space:]]*$/) { sub(/\\[[:space:]]*$/, " ", logical); next }
      if (logical ~ /^  [A-Za-z0-9_-]+:[[:space:]]*$/) runner = ""
      if (logical ~ /^    runs-on:/) { split(logical, head, /[[:space:]]+/); runner = head[3] }
      if (runner != "") scan(logical)
      logical = ""
    }
  ' "$@"
}
platform_of_runner() {
  case "$1" in
    ubuntu-*-arm) echo linux_aarch64 ;;
    ubuntu-*) echo linux_amd64 ;;
    macos-*) echo darwin_arm64 ;;
    *) return 1 ;;
  esac
}
releases_missing_for_runners() { # manifest, then workflow files; prints each missing release and fails when there is one
  local manifest="$1" runner tool name platform names missing=0
  shift
  while read -r runner tool; do
    platform="$(platform_of_runner "$runner")" || { echo "runner $runner has no known platform key" >&2; missing=1; continue; }
    names="$tool"
    [[ "$tool" == ALL ]] && names="$(jq -r '.tools | to_entries[] | select(.value.releases != null) | .key' "$manifest")"
    for name in $names; do
      jq -e --arg tool "$name" --arg platform "$platform" '.tools[$tool].releases[$platform].sha256 | strings | test("^[0-9a-f]{64}$")' "$manifest" > /dev/null \
        || { echo "$name has no $platform release in $manifest for runner $runner" >&2; missing=1; }
    done
  done < <(installed_tool_platforms "$@" | sort -u)
  [[ $missing -eq 0 ]]
}
every_installed_tool_has_a_release_for_its_runner() { releases_missing_for_runners "$tools_manifest" .github/workflows/*.yml; }

# Synthetic workflows on an arm64 runner and a manifest whose tool alpha has no arm64 release: every way to call the installer must still be found.
tool_scratch="$scratch/tools"
mkdir -p "$tool_scratch"
cat > "$tool_scratch/manifest.json" << 'JSON'
{"tools": {
  "alpha": {"releases": {"linux_amd64": {"sha256": "1111111111111111111111111111111111111111111111111111111111111111"}}},
  "beta": {"releases": {"linux_amd64": {"sha256": "2222222222222222222222222222222222222222222222222222222222222222"},
                        "linux_aarch64": {"sha256": "3333333333333333333333333333333333333333333333333333333333333333"}}}
}}
JSON
install_workflow() { # file name, then the lines of the run block
  local file="$tool_scratch/$1.yml"
  shift
  printf 'jobs:\n  one:\n    runs-on: ubuntu-24.04-arm\n    steps:\n      - name: Install\n        run: |\n' > "$file"
  printf '          %s\n' "$@" >> "$file"
}
install_workflow separate "python scripts/quality/install_tools.py --tool alpha"
install_workflow equals "python scripts/quality/install_tools.py --tool=alpha"
install_workflow continued "python scripts/quality/install_tools.py \\" "  --tool beta \\" "  --tool alpha"
install_workflow continued_equals "python scripts/quality/install_tools.py \\" "  --tool=alpha"
install_workflow module "python -m scripts.quality.install_tools --tool alpha"
install_workflow module_equals "python -m scripts.quality.install_tools --tool=alpha"
install_workflow module_all "python -m scripts.quality.install_tools"
install_workflow script_all "python scripts/quality/install_tools.py"
install_workflow quoted "python scripts/quality/install_tools.py --tool=\"alpha\""
install_workflow second_call "echo ready && python scripts/quality/install_tools.py --tool=beta; python -m scripts.quality.install_tools --tool=alpha"
install_workflow complete_separate "python scripts/quality/install_tools.py --tool beta"
install_workflow complete_equals "python scripts/quality/install_tools.py --tool=beta"
install_workflow complete_continued "python scripts/quality/install_tools.py \\" "  --tool beta"
install_workflow complete_continued_equals "python scripts/quality/install_tools.py \\" "  --tool=beta"
install_workflow complete_module "python -m scripts.quality.install_tools --tool beta"
install_workflow complete_module_equals "python -m scripts.quality.install_tools --tool=beta"
install_workflow double_quoted_path "python \"scripts/quality/install_tools.py\" --tool alpha"
install_workflow single_quoted_path "python 'scripts/quality/install_tools.py' --tool alpha"
install_workflow complete_double_quoted_path "python \"scripts/quality/install_tools.py\" --tool beta"
install_workflow complete_single_quoted_path "python 'scripts/quality/install_tools.py' --tool beta"
install_workflow unrelated "python scripts/quality/install_lint_tools.py --tool alpha" "# python scripts/quality/install_tools.py --tool alpha"
refused_for() { ! releases_missing_for_runners "$tool_scratch/manifest.json" "$tool_scratch/$1.yml" > /dev/null 2>&1; }
accepted_for() { releases_missing_for_runners "$tool_scratch/manifest.json" "$tool_scratch/$1.yml" > /dev/null 2>&1; }

check "the build arguments script exists" script_exists
check "a build with the repository root as context passes its Dockerfile" rooted_names_its_dockerfile
check "a Dockerfile of a nested context is joined to the context" nested_joins_context_and_dockerfile
check "a build without a dockerfile field has no file option" plain_has_no_file_option
check "named build contexts come before the context, in key order" shared_lists_build_contexts
check "the build arguments of an image come first, in key order" argued_lists_its_build_arguments
check "every build argument of the real list reaches the hosted build" every_real_build_argument_is_printed
check "a mirror and an unknown image are refused" refuses_a_mirror_and_an_unknown_image
check "every dockerfile field of the registry names a file that exists" real_dockerfiles_exist
check "model_api and streamlit build from their own Dockerfiles" model_api_and_streamlit_name_their_dockerfiles
check "the push workflow takes its build arguments from the script" push_workflow_uses_the_script
check "the push workflow generates the lock_env image files before the build" push_generates_the_lock_files_before_the_build
check "the push workflow installs the pinned uv before it generates them" push_installs_the_pinned_uv_before_it_generates
check "the push workflow sets up Python 3.13 before it generates them" push_sets_up_python_before_it_generates
check "the push workflow checks out the LFS lock file" push_checks_out_the_lfs_lock
check "the push workflow signs in to dhi.io in a step of its own" dhi_step_exists
check "the stand-ins for the secret read and the login have fixed names, so no executable takes the name of a guarded tool" dhi_fixture_has_fixed_names
check "that step signs in to dhi.io with the Docker ID of its setting and the token read from the secret" dhi_login_signs_in_with_the_variable_and_the_secret
check "the step reads exactly one Secrets Manager secret, by the name of its variable, and no parameter" dhi_login_reads_exactly_one_secret_by_the_variable
check "a secret name with a leading dash is the value of --secret-id= and never an argument of its own" dhi_login_passes_a_name_with_a_leading_dash_as_the_value_of_its_option
check "the token goes in on standard input, never on a command line or in the environment of a program" dhi_login_keeps_the_token_off_the_command_line_and_the_environment
check "the step stops before any sign-in and names the secret when it cannot be read" dhi_login_stops_when_the_secret_cannot_be_read
check "the step stops before any sign-in and names the secret when the token is empty" dhi_login_stops_when_the_token_is_empty
check "a missing or empty setting stops the step before any call and names the setting and the owner task" dhi_login_stops_and_names_the_owner_task_when_a_setting_is_missing
check "the token is masked before the login and never printed" dhi_token_is_masked_before_the_login_and_never_printed
check "a token with a line break or a carriage return is refused before the mask command and before docker, with no part of it printed" dhi_login_refuses_a_token_with_a_line_break_before_masking_or_login
check "a token that ends in one or two line feeds, or in a carriage return and a line feed, is refused before the mask command and before the sign-in" dhi_login_refuses_a_token_that_ends_in_a_line_feed
check "the Docker ID is an environment secret and the token's secret name a repository variable, and the step reads both through its environment, never inside the script" dhi_settings_are_read_through_the_environment
check "no GitHub secret holds the token and the workflow reads no retired parameter" no_github_secret_holds_the_token
check "the sign-in comes after the role is assumed and before the image build" dhi_login_comes_before_the_build_and_after_the_credentials
check "the push workflow pins every action by SHA" push_pins_every_action_by_sha
check "the push workflow keeps its minimal permissions and the arm64 runner" push_keeps_minimal_permissions_on_arm
check "every ignored requirement file of a built image is one lock_env images writes" every_ignored_dockerfile_input_is_generated
check "the analytics image takes the pinned DuckDB extensions on amd64" extension_build_passes v1.0.0/linux_amd64
check "the analytics image takes the pinned DuckDB extensions on arm64" extension_build_passes v1.0.0/linux_arm64
check "the analytics image build stops at a changed extension on amd64" extension_build_stops v1.0.0/linux_amd64 changed
check "the analytics image build stops at a changed extension on arm64" extension_build_stops v1.0.0/linux_arm64 changed
for platform in linux_amd64 linux_arm64; do
  at="v1.0.0/$platform"
  check "the analytics image build stops before the digests and names a pinned extension that was not installed on ${platform#linux_}" extension_list_names "$at/iceberg.duckdb_extension" "" "$at" "" iceberg
  check "the analytics image build stops before the digests and names an additional extension on ${platform#linux_}" extension_list_names "" "$at/json.duckdb_extension" "$at" "" "" "$at/json.duckdb_extension"
  check "the analytics image build stops before the digests and names an additional file of another name on ${platform#linux_}" extension_list_names "" "$at/.hidden" "$at" "" "" "$at/.hidden"
  check "the analytics image build stops before the digests and names both files of a renamed extension on ${platform#linux_}" extension_list_names "$at/ui.duckdb_extension" "$at/ui2.duckdb_extension" "$at" "" "" "$at/ui2.duckdb_extension" ui
  check "the analytics image build stops before the digests and names an extension in a second version folder on ${platform#linux_}" extension_list_names "" "v0.9.0/$platform/ui.duckdb_extension" "$at" "" "" "v0.9.0/$platform/ui.duckdb_extension"
done
check "the analytics image build stops at extensions of another DuckDB version" extension_build_stops v2.0.0/linux_arm64
check "the analytics image build stops on a platform without pins" extension_build_stops v1.0.0/linux_other
check "every tool a workflow installs has a release for the platform of its runner" every_installed_tool_has_a_release_for_its_runner
check "a missing release is found for --tool value" refused_for separate
check "a missing release is found for --tool=value" refused_for equals
check "a missing release is found in a call continued over lines" refused_for continued
check "a missing release is found in a continued call with --tool=value" refused_for continued_equals
check "a missing release is found in the module form with --tool value" refused_for module
check "a missing release is found in the module form with --tool=value" refused_for module_equals
check "a module call with no --tool installs every tool, so a missing release is found" refused_for module_all
check "a script call with no --tool installs every tool, so a missing release is found" refused_for script_all
check "a missing release is found in the second call of one line" refused_for second_call
check "a missing release is found for a quoted tool name" refused_for quoted
check "a missing release is found when the script path is in double quotes" refused_for double_quoted_path
check "a missing release is found when the script path is in single quotes" refused_for single_quoted_path
check "an installed tool that has its release passes for --tool value" accepted_for complete_separate
check "an installed tool that has its release passes for --tool=value" accepted_for complete_equals
check "an installed tool that has its release passes in a continued call" accepted_for complete_continued
check "an installed tool that has its release passes in a continued call with --tool=value" accepted_for complete_continued_equals
check "an installed tool that has its release passes in the module form" accepted_for complete_module
check "an installed tool that has its release passes in the module form with --tool=value" accepted_for complete_module_equals
check "an installed tool that has its release passes when the script path is in double quotes" accepted_for complete_double_quoted_path
check "an installed tool that has its release passes when the script path is in single quotes" accepted_for complete_single_quoted_path
check "another installer script and a comment are not the tool installer" accepted_for unrelated

# --- deployment check ------------------------------------------------------------------------------------------------------------------
# The synthetic account number is built from parts, so no file of the repository holds a twelve-digit number.
account="$(printf '%s%s' 1111 11111111)"
new_arn="arn:aws:ecs:us-west-2:${account}:task-definition/example_api:8"
old_arn="arn:aws:ecs:us-west-2:${account}:task-definition/example_api:7"
requested="ecs-svc/1111111111111111111"
rollback_id="ecs-svc/2222222222222222222"

service() { # task definition of the service, desired, running and the deployments array
  jq -n --arg arn "$1" --argjson desired "$2" --argjson running "$3" --argjson deployments "$4" \
    '{services: [{serviceName: "example_api", taskDefinition: $arn, desiredCount: $desired, runningCount: $running, deployments: $deployments}], failures: []}'
}
deployment() { # id, status, rollout state, task definition
  jq -n --arg id "$1" --arg status "$2" --arg state "$3" --arg arn "$4" '{id: $id, status: $status, rolloutState: $state, taskDefinition: $arn}'
}
verdict() { printf '%s' "$1" | bash "$deployment_check" "$new_arn" "$requested" > /dev/null 2>&1; }

completed="$(service "$new_arn" 2 2 "[$(deployment "$requested" PRIMARY COMPLETED "$new_arn")]")"
rolled_back="$(service "$old_arn" 2 2 "[$(deployment "$rollback_id" PRIMARY COMPLETED "$old_arn"),$(deployment "$requested" INACTIVE FAILED "$new_arn")]")"
in_progress="$(service "$new_arn" 2 2 "[$(deployment "$requested" PRIMARY IN_PROGRESS "$new_arn")]")"
no_tasks="$(service "$new_arn" 2 0 "[$(deployment "$requested" PRIMARY COMPLETED "$new_arn")]")"
fewer_tasks="$(service "$new_arn" 2 1 "[$(deployment "$requested" PRIMARY COMPLETED "$new_arn")]")"
superseded="$(service "$new_arn" 2 2 "[$(deployment "$rollback_id" PRIMARY COMPLETED "$new_arn")]")"
other_revision="$(service "$old_arn" 2 2 "[$(deployment "$requested" PRIMARY COMPLETED "$old_arn")]")"
no_service='{"services": [], "failures": [{"reason": "MISSING"}]}'

check_script_exists() { [[ -f "$deployment_check" ]]; }
accepts_the_completed_rollout() { verdict "$completed"; }
refuses_a_rolled_back_service_that_still_runs_tasks() { [[ -f "$deployment_check" ]] && ! verdict "$rolled_back"; }
refuses_a_rollout_still_in_progress() { [[ -f "$deployment_check" ]] && ! verdict "$in_progress"; }
refuses_a_service_without_running_tasks() { [[ -f "$deployment_check" ]] && ! verdict "$no_tasks"; }
refuses_fewer_running_than_desired() { [[ -f "$deployment_check" ]] && ! verdict "$fewer_tasks"; }
refuses_a_superseded_deployment() { [[ -f "$deployment_check" ]] && ! verdict "$superseded"; }
refuses_another_task_definition() { [[ -f "$deployment_check" ]] && ! verdict "$other_revision"; }
refuses_a_missing_service() { [[ -f "$deployment_check" ]] && ! verdict "$no_service"; }
refuses_empty_input() { [[ -f "$deployment_check" ]] && ! verdict ""; }
refuses_a_malformed_deployment_id() { [[ -f "$deployment_check" ]] && ! printf '%s' "$completed" | bash "$deployment_check" "$new_arn" "None" > /dev/null 2>&1; }
deploy_workflow_verifies_the_rollout() {
  grep -q 'bash .github/scripts/deployment_check.sh' "$deploy" && grep -q 'describe-task-definition' "$deploy" && grep -q 'actions/checkout' "$deploy"
}

check "the deployment check script exists" check_script_exists
check "a completed rollout of the requested deployment passes" accepts_the_completed_rollout
check "a service that ECS rolled back to the old revision is refused although tasks run" refuses_a_rolled_back_service_that_still_runs_tasks
check "a rollout that is still in progress is refused" refuses_a_rollout_still_in_progress
check "a service without running tasks is refused" refuses_a_service_without_running_tasks
check "fewer running tasks than desired are refused" refuses_fewer_running_than_desired
check "a deployment that another one superseded is refused" refuses_a_superseded_deployment
check "a service on another task definition is refused" refuses_another_task_definition
check "a missing service is refused" refuses_a_missing_service
check "empty input is refused" refuses_empty_input
check "a deployment id that is not an ECS one is refused" refuses_a_malformed_deployment_id
check "the deploy workflow resolves the revision, then verifies the rollout with the script" deploy_workflow_verifies_the_rollout

# GitHub creates the plan and registers serving revisions. The owner applies the plan.
# No workflow applies Terraform. The deploy workflow registers the next serving task definition revision itself, only through serving_release.sh:
# it renders the revision from the running one, the check refuses the revision before it is registered and again after, and the service is
# updated to the revision it registered.
workflows=(.github/workflows/*.yml)
no_workflow_applies_terraform() { ! grep -Eq '^[[:space:]]*(quiet )?terraform( -chdir=[^ ]+)? apply|terraform-apply|TERRAFORM_APPLY|gh_terraform_apply' "${workflows[@]}"; }
no_apply_workflow_file() { [[ ! -e .github/workflows/terraform_apply.yml ]]; }
lines_of() { grep -n "$1" "$deploy" | head -1 | cut -d: -f1; }
deploy_workflow_registers_once() { [[ "$(grep -c 'aws ecs register-task-definition' "$deploy")" -eq 1 ]]; }
deploy_workflow_renders_from_the_running_revision() { grep -q 'bash .github/scripts/serving_release.sh render' "$deploy" && grep -q 'describe-services' "$deploy"; }
deploy_workflow_checks_before_it_registers() { [[ -n "$(lines_of 'bash .github/scripts/serving_release.sh check')" && -n "$(lines_of 'aws ecs register-task-definition')" && "$(lines_of 'bash .github/scripts/serving_release.sh check')" -lt "$(lines_of 'aws ecs register-task-definition')" ]]; }
deploy_workflow_checks_the_registered_revision() { [[ "$(grep -c 'bash .github/scripts/serving_release.sh check' "$deploy")" -ge 2 ]]; }
deploy_workflow_registers_the_rendered_file_only() { grep -q 'register-task-definition --cli-input-json "file://' "$deploy"; }
deploy_workflow_updates_the_registered_revision() { [[ -n "$(lines_of 'aws ecs register-task-definition')" && "$(lines_of 'aws ecs register-task-definition')" -lt "$(lines_of 'aws ecs update-service')" ]]; }
deploy_workflow_takes_a_digest_not_a_revision() { sed -n '/^on:/,/^permissions:/p' "$deploy" | grep -q 'image_digest:' && ! sed -n '/^on:/,/^permissions:/p' "$deploy" | grep -q 'task_definition:'; }
deploy_workflow_limits_the_service_choice() { grep -A6 '      service:' "$deploy" | grep -q 'type: choice' && grep -A9 '      service:' "$deploy" | grep -q -- '- model_api' && grep -A10 '      service:' "$deploy" | grep -q -- '- streamlit'; }
deploy_workflow_passes_no_input_to_the_shell_unquoted() { [[ "$(grep -c 'inputs\.' "$deploy")" -ge 1 && "$(grep -c 'inputs\.' "$deploy")" -eq "$(grep -cE '^[[:space:]]+[A-Z_]+: \$\{\{ inputs\.[a-z_]+ \}\}$' "$deploy")" ]]; }

check "no workflow applies Terraform or names an apply environment or role" no_workflow_applies_terraform
check "there is no apply workflow file" no_apply_workflow_file
check "the deploy workflow registers one task definition" deploy_workflow_registers_once
check "the deploy workflow renders the revision from the running one" deploy_workflow_renders_from_the_running_revision
check "the deploy workflow checks the revision before it registers" deploy_workflow_checks_before_it_registers
check "the deploy workflow checks the registered revision again" deploy_workflow_checks_the_registered_revision
check "the deploy workflow registers the rendered file and nothing else" deploy_workflow_registers_the_rendered_file_only
check "the deploy workflow updates the service to the revision it registered" deploy_workflow_updates_the_registered_revision
check "the deploy workflow takes an image digest, not a task definition revision" deploy_workflow_takes_a_digest_not_a_revision
check "the deploy workflow offers the two serving services only" deploy_workflow_limits_the_service_choice
check "the deploy workflow reads its inputs through the environment" deploy_workflow_passes_no_input_to_the_shell_unquoted

[[ $failures -eq 0 ]]
