#!/usr/bin/env bash
# Cases for the workflow inputs of .github/workflows/ci.yml and of the image workflow it calls (.github/workflows/image_checks.yml): the Redis server of the hosted runner, the hosted cache keys and paths, which no local run can try, and
# the job listing check of the CI Checks job (.github/scripts/ci_gate_jobs.sh). Run from the repository root.
set -euo pipefail

failures=0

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



dollar='$'


# redis_acl_cases.sh starts a real redis-server, and the hosted runner image has none. The core job of the workflow installs the exact package of the Ubuntu 24.04 archive for the
# part that runs terraform_checks only, and the step fails when that version is not in the archive. Source of the version: packages.ubuntu.com, noble and noble-updates,
# redis-server 5:7.0.15-1ubuntu0.24.04.6 (security and updates pockets, published 2026-12-06 and 2026-12-07), whose redis-tools dependency is the same version. A newer upload makes the step fail until the pin is moved.
workflow=.github/workflows/ci.yml
image_workflow=.github/workflows/image_checks.yml
group=scripts/ci/groups/terraform_checks.sh
redis_version='5:7.0.15-1ubuntu0.24.04.6'
redis_step() { awk '/^      - name: Install the pinned Redis server$/ {on = 1; print; next} on && /^      - / {exit} on && /^  [a-z_]+:$/ {exit} on {print}' "$workflow" 2> /dev/null || true; }
install_line() { redis_step | grep -E '^\s+sudo apt-get install' || true; }

install_pins_the_server() { [[ "$(install_line | grep -c "redis-server=\$REDIS_VERSION")" -eq 1 ]]; }
install_pins_the_tools() { [[ "$(install_line | grep -c "redis-tools=\$REDIS_VERSION")" -eq 1 ]]; }
version_is_the_archive_version() { [[ "$(redis_step | grep -c "REDIS_VERSION: \"$redis_version\"")" -eq 1 ]]; }
no_other_redis_package() { [[ "$(install_line | tr ' ' '\n' | grep redis | sort | tr '\n' ' ')" == "\"redis-server=${dollar}REDIS_VERSION\" \"redis-tools=${dollar}REDIS_VERSION\" " ]]; }
step_stops_on_the_first_error() { redis_step | grep -q 'set -euo pipefail'; }
step_checks_the_installed_version() { redis_step | grep -q "dpkg-query --show" && redis_step | grep -qF "== \"${dollar}REDIS_VERSION\""; }
step_does_not_ignore_failure() { [[ -n "$(redis_step)" ]] && ! redis_step | grep -qE '\|\| *(true|:)|continue-on-error|2> */dev/null'; }
step_has_a_timeout() { [[ "$(redis_step | grep -cxF '        timeout-minutes: 5')" -eq 1 && "$(redis_step | grep -c 'timeout-minutes:')" -eq 1 ]]; }
exactly_one_job_asks_for_the_server() { [[ "$(grep -c 'name: Install the pinned Redis server' "$workflow")" -eq 1 && "$(grep -c 'redis-server=' "$workflow")" -eq 1 ]]; }
core_job() { awk '/^  core:$/ {on = 1; next} on && /^  [a-z_]+:$/ {exit} on' "$workflow"; }
part_runs_terraform_checks() { python3 -c 'import json, sys; sys.exit("terraform_checks" not in json.load(open("config/quality/ci_groups.json"))["parts"]["core_sql_terraform"])'; }
that_job_runs_the_core_part() {
  core_job | grep -qF 'name: Install the pinned Redis server' && core_job | grep -qF "CI_PART: \${{ matrix.part }}" && core_job | grep -qx ' *- part: core_sql_terraform' && part_runs_terraform_checks
}
group_has_no_skip() { ! grep -qE 'GITHUB_ACTIONS|::warning' "$group"; }
group_runs_the_cases_in_every_environment() { [[ "$(grep -c 'bash .github/scripts/redis_acl_cases.sh' "$group")" -eq 1 ]] && ! grep -B2 'redis_acl_cases.sh' "$group" | grep -qE '^\s*(if|elif|else)'; }
local_ci_uses_the_installed_server() { ! grep -qE 'apt-get|brew ' "$group"; }

check "the install pins redis-server to the exact archive version" install_pins_the_server
check "the install pins redis-tools to the same version" install_pins_the_tools
check "the pin is the version of the Ubuntu 24.04 archive" version_is_the_archive_version
check "the install names no other Redis package" no_other_redis_package
check "the install step stops on the first error" step_stops_on_the_first_error
check "the install step checks the installed version against the pin" step_checks_the_installed_version
check "the install step does not ignore a failure" step_does_not_ignore_failure
check "the install step stops after 5 minutes, so a hung apt-get fails the job early" step_has_a_timeout
check "exactly one workflow job installs the server, and no shared step does" exactly_one_job_asks_for_the_server
check "that job is the one that runs the core part, with terraform_checks" that_job_runs_the_core_part
check "the terraform_checks group no longer skips the Redis cases on a hosted runner" group_has_no_skip
check "the group runs the Redis cases in every environment" group_runs_the_cases_in_every_environment
check "the group installs nothing itself, so local CI keeps using the machine's server" local_ci_uses_the_installed_server

# --- the subreaper helper of the step program's tests ----------------------------------------------------------------------------------------------------
# On Linux the tests of services/hai/task_step.py start the step as every job image does, through a build of services/hai/subreaper_exec.go in the folder that
# HAI_SUBREAPER_EXEC_DIR names (tests/support.py subreaper_exec_folder). These cases read the core job: it builds the helper with the pinned Go of Setup Go, before
# the part runs, and hands its folder to the part. It also runs every Go test file of services/hai with its program, which no run on macOS can do.
helper_build="CGO_ENABLED=0 go build -trimpath -ldflags=\"-s -w\" -o \"${dollar}RUNNER_TEMP/subreaper_exec/subreaper_exec\" services/hai/subreaper_exec.go"
helper_folder="          HAI_SUBREAPER_EXEC_DIR: ${dollar}{{ runner.temp }}/subreaper_exec"
core_line() { core_job | grep -nF -- "$1" | head -1 | cut -d: -f1; }
part_step() { core_job | awk '/^      - name: Run this part of local CI/ {on = 1; print; next} on && /^      - / {exit} on {print}'; }
core_builds_the_helper() { [[ "$(core_job | grep -cxF -- "        run: $helper_build")" -eq 1 ]]; }
part_gets_the_helper_folder() { [[ "$(part_step | grep -cxF -- "$helper_folder")" -eq 1 ]]; }
helper_is_built_after_go_and_before_the_part() {
  local go build part
  go="$(core_line '- *setup_go')" build="$(core_line "$helper_build")" part="$(core_line '- name: Run this part of local CI')"
  [[ -n "$go" && -n "$build" && -n "$part" ]] && ((go < build && build < part))
}
go_tests_run_after_go() {
  local go line test tests=0
  go="$(core_line '- *setup_go')"
  for test in services/hai/*_test.go; do
    line="$(core_line "          go test -count=1 ${test%_test.go}.go $test")"
    [[ -n "$go" && -n "$line" ]] && ((go < line)) || return 1
    tests=$((tests + 1))
  done
  ((tests > 0))
}

check "the core job builds the subreaper helper with the flags of the images" core_builds_the_helper
check "the core job hands the helper's folder to the part as HAI_SUBREAPER_EXEC_DIR" part_gets_the_helper_folder
check "the helper is built with the pinned Go and before the part runs" helper_is_built_after_go_and_before_the_part
check "the core job runs each Go test file of services/hai with its program" go_tests_run_after_go

# --- the hosted caches: keys and paths -----------------------------------------------------------------------------------------------------------------
# The hosted caches (the pip and npm caches of the setup steps, the dbt package archive and the Terraform providers) cannot be tried on this machine, and a bad key
# fails quietly: a hashFiles over a file that does not exist hashes nothing, so the key never changes and an old entry is restored for ever. These cases read the
# workflow for what a local run can prove: every key input is a tracked file, no cache has a constant key, the provider key names every lock file, the cache
# paths are the folders the jobs read and the providers are saved only after a checked fill. A hosted run proves the rest (see "first hosted run" in the issue register): the first run on main saves each entry, the next
# run restores it (a hit), and a changed lock file misses.
tracked() { git ls-files --error-unmatch -- "$1" > /dev/null 2>&1; }
key_inputs() { grep -oE "hashFiles\([^)]*\)" "$1" | grep -oE "'[^']+'" | tr -d "'" | sort -u; }
dependency_paths() { grep -E '^ +cache-dependency-path:' "$1" | sed -E 's/^ +cache-dependency-path: *//' | sort -u; }
every_key_input_is_tracked() {
  local file count=0
  while IFS= read -r file; do
    count=$((count + 1))
    tracked "$file" || return 1
  done < <(key_inputs "$1"; dependency_paths "$1")
  [[ $count -ge 4 ]]
}
# The key line of each step that restores a cache: the first key after the step's uses line.
cache_keys() { awk '/uses: actions\/cache(\/restore)?@/ {on = 1; next} on && /^ +key:/ {print; on = 0}' "$1"; }
no_cache_has_a_constant_key() {
  local keys
  keys="$(cache_keys "$1")"
  [[ -n "$keys" && "$(grep -c 'hashFiles(' <<< "$keys")" -eq "$(grep -c '' <<< "$keys")" ]]
}
lock_files() { if [[ -n "${CACHE_LOCK_FILES:-}" ]]; then tr ' ' '\n' <<< "$CACHE_LOCK_FILES"; else git ls-files '*.terraform.lock.hcl'; fi; }
# The key's patterns are read as GitHub reads them: a star stays in its folder.
provider_key_names_every_lock_file() {
  local named patterns=()
  while IFS= read -r named; do
    patterns+=(":(glob)$named")
  done < <(cache_keys "$1" | grep 'terraform-providers' | grep -oE "'[^']+terraform\.lock\.hcl'" | tr -d "'")
  [[ ${#patterns[@]} -gt 0 && "$(git ls-files -- "${patterns[@]}" | sort)" == "$(lock_files | sort)" ]]
}
# terraform init -lockfile=readonly needs the h1 hash of the host's own provider package, and a lock file does not say which host an h1 belongs to. So each provider of
# each lock file must hold one h1 for each supported host: macOS on Apple silicon and on Intel, Linux on x86_64 and on arm64 (Windows runs the Linux one in WSL 2).
terraform_hosts=(darwin_arm64 darwin_amd64 linux_amd64 linux_arm64)
every_lock_file_covers_every_host() {
  local file count=0 missing=0
  while IFS= read -r file; do
    count=$((count + 1))
    awk -v hosts="${#terraform_hosts[@]}" -v file="$file" '
      /^provider / {name = $2; providers++; found = 0; split("", seen)}
      name != "" && match($0, /"h1:[A-Za-z0-9+\/]+=*"/) {hash = substr($0, RSTART, RLENGTH); if (!(hash in seen)) {seen[hash] = 1; found++}}
      /^}/ && name != "" {if (found != hosts) {print file ": provider " name " holds " found " h1 hashes, not one for each of the " hosts " supported hosts"; bad = 1}; name = ""}
      END {exit bad || !providers}
    ' "$file" >&2 || missing=1
  done < <(lock_files)
  [[ $missing -eq 0 && $count -gt 0 ]] || { echo "run in each stack: terraform providers lock ${terraform_hosts[*]/#/-platform=}" >&2; return 1; }
}
# The cache restores a folder, so the job must read that folder: the Terraform cache path is the TF_PLUGIN_CACHE_DIR the setup step exports, and the dbt cache path is
# where scripts/lakehouse/dbt_package_archive.py reads and writes its archives.
terraform_cache_path_is_the_one_exported() {
  local cached exported
  cached="$(grep -A5 'name: Restore the Terraform provider cache' "$1" | grep -oE 'path: .*' | sed -E 's/^path: //')"
  cached="${cached/#\~/\$HOME}"
  exported="$(grep -oE 'TF_PLUGIN_CACHE_DIR=[^ "]+' "$1" | head -1 | sed -E 's/^TF_PLUGIN_CACHE_DIR=//')"
  [[ -n "$cached" && "$cached" == "$exported" ]]
}
dbt_cache_path_is_the_archive_folder() {
  local cached
  cached="$(grep -A5 'name: Restore the dbt package archive' "$1" | grep -oE 'path: .*' | sed -E 's/^path: //')"
  [[ -n "$cached" ]] && grep -qF "Path(\"$cached\")" scripts/lakehouse/dbt_package_archive.py
}
# GitHub keeps the first save of a key and a hit never saves again, so one save of an empty folder leaves every later run without providers. So every job only restores
# the provider folder, and one job saves it, on a miss: right after a step that fills the folder and checks it against every lock file, under the same condition.
providers_are_saved_only_after_a_checked_fill() {
  "${python_bin:-.venv/bin/python}" - "$1" << 'PYTHON'
import sys

import yaml

FOLDER = "~/.terraform.d/plugin-cache"
CONDITION = "${{ steps.tf_providers.outputs.cache-hit != 'true' && (github.event_name == 'push' || github.event_name == 'schedule') }}"
FILL = '.venv/bin/python -m scripts.infrastructure.provider_cache fill --cache "$TF_PLUGIN_CACHE_DIR"'
VERIFY = '.venv/bin/python -m scripts.infrastructure.provider_cache verify --cache "$TF_PLUGIN_CACHE_DIR"'

with open(sys.argv[1], encoding="utf-8") as handle:
    jobs = yaml.safe_load(handle)["jobs"]
problems, saves = [], 0
for job, body in jobs.items():
    restored, before = False, {}
    for step in body.get("steps", []):
        uses, inputs = str(step.get("uses", "")), step.get("with", {})
        if inputs.get("path") == FOLDER:
            if uses.startswith("actions/cache/restore@"):
                restored = step.get("id") == "tf_providers"
            elif uses.startswith("actions/cache/save@"):
                saves += 1
                lines = str(before.get("run", "")).splitlines()
                filled = len(lines) == 2 and lines[0].startswith(FILL) and lines[1] == VERIFY
                if not restored or not filled or before.get("if") != CONDITION or "continue-on-error" in before or before.get("shell") != "bash":
                    problems.append(f"job {job} saves the providers without a restore and a checked fill right before")
                if step.get("if") != CONDITION or inputs.get("key") != "${{ steps.tf_providers.outputs.cache-primary-key }}":
                    problems.append(f"job {job} saves the providers under another condition or key")
            else:
                problems.append(f"job {job} restores and saves the providers in one step: {uses}")
        before = step
if saves != 1:
    problems.append(f"{saves} steps save the providers, not one")
for problem in problems:
    print(problem, file=sys.stderr)
sys.exit(1 if problems else 0)
PYTHON
}

# The SQLFluff installer takes the dbt packages from the archive that the record pins by SHA-256, so the archive is verified or fetched before it.
archive_precedes_the_package_install() {
  local archive install
  archive="$(grep -nF 'if ! .venv/bin/python -m scripts.lakehouse.dbt_package_archive verify; then' "$1" | head -1 | cut -d: -f1)"
  install="$(grep -nF '.venv/bin/python -m scripts.quality.install_sqlfluff' "$1" | cut -d: -f1)"
  [[ "$archive" =~ ^[0-9]+$ && "$install" =~ ^[0-9]+$ ]] && ((archive < install))
}

check "every key input and cache dependency path of the workflow is a tracked file" every_key_input_is_tracked "$workflow"
check "no hosted cache has a constant key" no_cache_has_a_constant_key "$workflow"
check "the Terraform provider key names every lock file" provider_key_names_every_lock_file "$workflow"
check "every lock file holds a provider hash for every supported host" every_lock_file_covers_every_host
check "the Terraform cache path is the folder the setup step exports" terraform_cache_path_is_the_one_exported "$workflow"
check "the dbt cache path is the folder of the package archive" dbt_cache_path_is_the_archive_folder "$workflow"
check "the Terraform providers are saved once, only after a fill that was checked" providers_are_saved_only_after_a_checked_fill "$workflow"
check "ci.yml verifies or fetches the dbt package archive before the packages are installed from it" archive_precedes_the_package_install "$workflow"
check "the image workflow verifies or fetches the dbt package archive before the packages are installed from it" archive_precedes_the_package_install "$image_workflow"

# A YAML alias cannot reach into another file, so the image workflow holds its own copy of the shared setup steps. Each copy must stay the step that ci.yml anchors,
# so the checks above hold for both files. The two files are parsed and the steps compared as YAML nodes, key for key, each value by its type and its spelling: a
# comparison of their text was passed by a blank line, a comment, a carriage return and a second step of the same name, and a comparison of loaded values by a value
# spelled another way (YAML 1.1 reads off as false; GitHub hands an action the word as written). The project's Python has the parser (PyYAML is a pinned
# dependency); the CI groups pass it as python_bin.
shared_steps=('Setup Terraform' 'Setup Python' 'Setup Node.js' 'Setup Go' 'Restore the dbt package archive' 'Restore the Terraform provider cache' 'Restore the wheel cache' 'Install shared dependencies' 'Save the wheel cache')
# The steps that a job of ci.yml writes itself under a shared name, with fewer tools, each as job=step name. Every other step of these names is the anchored one.
# The own steps found in the file and this list are compared as two sets that must be equal: an exception for a whole job was passed by a job that replaced a
# shared step it still used, and a rule applied job by job by an entry for a job that is gone.
own_setup_steps=(
  'hook_samples_combine=Restore the wheel cache' 'hook_samples_combine=Install shared dependencies' 'hook_samples_combine=Save the wheel cache'
  'acquisition_shard=Setup Terraform' 'acquisition_shard=Setup Python' 'acquisition_shard=Restore the wheel cache'
  'acquisition_shard=Install shared dependencies' 'acquisition_shard=Save the wheel cache'
  'acquisition=Setup Terraform' 'acquisition=Setup Python' 'acquisition=Restore the wheel cache' 'acquisition=Install shared dependencies'
  'acquisition=Save the wheel cache'
)
image_setup_steps_are_the_shared_ones() {
  "${python_bin:-.venv/bin/python}" - "$workflow" "$1" "$(printf '%s\n' "${own_setup_steps[@]}")" "${shared_steps[@]}" << 'PYTHON'
import sys

import yaml

ci_path, image_path, own, *names = sys.argv[1:]


def entry(mapping, name):
    found = [value for key, value in mapping.value if key.value == name] if isinstance(mapping, yaml.MappingNode) else []
    if len(found) > 1:
        sys.exit(f"the key {name} stands more than once in one mapping")
    return found[0] if found else None


def job_steps(path):
    with open(path, encoding="utf-8", newline="") as handle:
        jobs = entry(yaml.compose(handle, Loader=yaml.SafeLoader), "jobs")
    return {key.value: getattr(entry(body, "steps"), "value", []) for key, body in jobs.value}


def named(step):
    return getattr(entry(step, "name"), "value", None)


def plain(node):
    if isinstance(node, yaml.MappingNode):
        return sorted(((plain(key), plain(value)) for key, value in node.value), key=lambda pair: pair[0])
    if isinstance(node, yaml.SequenceNode):
        return [plain(item) for item in node.value]
    return (node.tag, node.value)


ci, image = job_steps(ci_path), job_steps(image_path)
problems = []
written = set()
# An alias is the same node as its anchor, so a shared step of ci.yml is a step node that more than one place uses.
uses = {}
for steps in ci.values():
    for step in steps:
        uses.setdefault(id(step), [step, 0])[1] += 1
shared = {}
for step, count in uses.values():
    if count > 1:
        shared.setdefault(str(named(step)), []).append(step)
if sorted(shared) != sorted(names) or any(len(steps) != 1 for steps in shared.values()):
    sys.exit(f"the shared steps of {ci_path} are {sorted(shared)}, each once, not the nine listed here")
for job, steps in ci.items():
    for name in names:
        with_name = [step for step in steps if named(step) == name]
        if len(with_name) > 1:
            problems.append(f"job {job} of {ci_path} has more than one step named '{name}'")
        if any(step is not shared[name][0] for step in with_name):
            written.add(f"{job}={name}")
if written != set(own.splitlines()) or len(own.splitlines()) != len(written):
    problems.append(f"the own steps of {ci_path} and the list here differ: {sorted(written ^ set(own.splitlines()))}")
if len(image) != 1:
    problems.append(f"{image_path} has {len(image)} jobs, not one")
for name in names:
    copies = [step for steps in image.values() for step in steps if named(step) == name]
    if len(copies) != 1 or plain(copies[0]) != plain(shared[name][0]):
        problems.append(f"{image_path} does not hold the step '{name}' of {ci_path} exactly once and unchanged")
for problem in problems:
    print(problem, file=sys.stderr)
sys.exit(1 if problems else 0)
PYTHON
}
check "the image workflow's setup steps are the shared steps of ci.yml, key for key" image_setup_steps_are_the_shared_ones "$image_workflow"

# Each defect is planted in a copy of the workflow, and the case that should see it must fail.
planted_dir="$(mktemp -d)"
plant() { sed -E "$1" "$workflow" > "$planted_dir/ci.yml"; }
refuses() { ! "$@" "$planted_dir/ci.yml"; }
plant "s#'dbt/package-lock.yml'#'dbt/package-lock.yaml'#"
check "a key input that is not a tracked file is refused" refuses every_key_input_is_tracked
plant "s#key: dbt-archive-.*#key: dbt-archive-v1#"
check "a constant cache key is refused" refuses no_cache_has_a_constant_key
plant "s#TF_PLUGIN_CACHE_DIR=\\\$HOME/.terraform.d/plugin-cache#TF_PLUGIN_CACHE_DIR=\\\$HOME/.terraform.d/other#"
check "a Terraform cache path that the setup step does not export is refused" refuses terraform_cache_path_is_the_one_exported
plant "s#path: data/analytics/dbt/package_archive#path: data/analytics/dbt/archive#"
check "a dbt cache path that is not the archive folder is refused" refuses dbt_cache_path_is_the_archive_folder
plant "s#'infra/\*/.terraform.lock.hcl'#'infra/iam/.terraform.lock.hcl'#"
check "a provider key that leaves out a tracked lock file is refused" refuses provider_key_names_every_lock_file
save_refused_for() { ! providers_are_saved_only_after_a_checked_fill "$planted_dir/ci.yml" 2> "$planted_dir/reason" && grep -qF -- "$1" "$planted_dir/reason"; }
awk '/name: Restore the Terraform provider cache/ {on = 1} on && sub(/actions\/cache\/restore@/, "actions/cache@") {on = 0} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a shared provider step that also saves at the end of a job is refused" save_refused_for "restores and saves the providers in one step"
awk '/^      - name: Fill and check the Terraform provider cache$/ {skip = 1; next} skip && /^      - / {skip = 0} !skip {print}' "$workflow" > "$planted_dir/ci.yml"
check "a save of the providers with no fill before it is refused" save_refused_for "without a restore and a checked fill"
plant '/provider_cache verify/d'
check "a save of providers that no check read is refused" save_refused_for "without a restore and a checked fill"
awk '/^      - name: Save the Terraform provider cache$/ {on = 1} on && /^        if: / {print "        if: ${{ always() }}"; on = 0; next} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a save of the providers after a failed fill is refused" save_refused_for "under another condition or key"
lock_without_one_host() { CACHE_LOCK_FILES="infra/.terraform.lock.hcl $planted_dir/host.lock.hcl" every_lock_file_covers_every_host 2> /dev/null; }
awk '/"h1:/ && !done {done = 1; next} {print}' infra/.terraform.lock.hcl > "$planted_dir/host.lock.hcl"
check "a lock file without the provider hash of one host is refused" refuses lock_without_one_host
awk '/"h1:/ && !first {first = $0; next} /"h1:/ && !done {print; print; done = 1; next} {print}' infra/.terraform.lock.hcl > "$planted_dir/host.lock.hcl"
check "a lock file that repeats the provider hash of one host in place of another is refused" refuses lock_without_one_host
printf '# no provider\n' > "$planted_dir/host.lock.hcl"
check "a lock file without a provider is refused" refuses lock_without_one_host
sed -E 's#go-version: "1\.27\.3"#go-version: "1.27.2"#' "$image_workflow" > "$planted_dir/ci.yml"
check "a setup step of the image workflow that differs from the shared one is refused" refuses image_setup_steps_are_the_shared_ones
# Each of these put a key into a step, or a second step into a job, in a way that a comparison of the text missed.
awk '{print} /terraform_wrapper: false/ {print ""; print "        if: github.event_name == \x27schedule\x27"}' "$image_workflow" > "$planted_dir/ci.yml"
check "a key added to a copied setup step after a blank line is refused" refuses image_setup_steps_are_the_shared_ones
awk '{print} /terraform_wrapper: false/ {print ""; print "        if: github.event_name == \x27schedule\x27"}' "$workflow" > "$planted_dir/ci.yml"
shared_steps_read_from() { local workflow="$1"; image_setup_steps_are_the_shared_ones "$image_workflow"; }
check "a key added to a shared setup step of ci.yml after a blank line is refused" refuses shared_steps_read_from
awk '{print} /terraform_wrapper: false/ {print "      # condition"; print "        if: github.event_name == \x27schedule\x27"}' "$image_workflow" > "$planted_dir/ci.yml"
check "a key added to a copied setup step after a less-indented comment is refused" refuses image_setup_steps_are_the_shared_ones
awk '{print} /terraform_wrapper: false/ {print "      # condition"; print "        if: github.event_name == \x27schedule\x27"}' "$workflow" > "$planted_dir/ci.yml"
check "a key added to a shared setup step of ci.yml after a less-indented comment is refused" refuses shared_steps_read_from
awk '/^        name: Setup Terraform$/ {print "        if: github.event_name == \x27schedule\x27"} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a key added to a shared setup step of ci.yml before its name is refused" refuses shared_steps_read_from
awk '/^      - name: Setup Terraform$/ {print "      - if: github.event_name == \x27schedule\x27"; print "        name: Setup Terraform"; next} {print}' "$image_workflow" > "$planted_dir/ci.yml"
check "a key added to a copied setup step before its name is refused" refuses image_setup_steps_are_the_shared_ones
awk '{print} /terraform_wrapper: false/ {printf "\r\n"; print "        if: github.event_name == \x27schedule\x27"}' "$image_workflow" > "$planted_dir/ci.yml"
check "a key added to a copied setup step after a blank line with a carriage return is refused" refuses image_setup_steps_are_the_shared_ones
awk '{print} /terraform_wrapper: false/ {printf "\r\n"; print "        if: github.event_name == \x27schedule\x27"}' "$workflow" > "$planted_dir/ci.yml"
check "a key added to a shared setup step of ci.yml after a blank line with a carriage return is refused" refuses shared_steps_read_from
second_setup='      - name: Setup Terraform\n        uses: hashicorp/setup-terraform@v3\n        with:\n          terraform_version: "1.15.1"'
awk -v step="$second_setup" '/^      - name: Setup Node.js$/ {print step} {print}' "$image_workflow" > "$planted_dir/ci.yml"
check "a second step with a shared name in the image job is refused" refuses image_setup_steps_are_the_shared_ones
awk -v step="$second_setup" '/^      - \*setup_tf$/ && !done {print; print step; done = 1; next} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a second step with a shared name in a job of ci.yml is refused" refuses shared_steps_read_from
awk '/^      - name: Setup Go$/ {skip = 1; next} skip && /^      - / {skip = 0} !skip {print}' "$image_workflow" > "$planted_dir/ci.yml"
check "an image job without one of the shared steps is refused" refuses image_setup_steps_are_the_shared_ones
# A step that ci.yml newly shares between jobs must be listed here, so that the image workflow is checked for it.
awk '{print} /^      - \*setup_tf$/ {seen += 1; if (seen == 1) {print "      - &tenth_step"; print "        name: A tenth shared step"; print "        run: \"true\""} if (seen == 2) print "      - *tenth_step"}' "$workflow" > "$planted_dir/ci.yml"
check "a shared step of ci.yml that is not listed here is refused" refuses shared_steps_read_from
# A job of ci.yml that writes a step with a shared name itself, where it used the shared step, runs something else.
awk '/^      - \*setup_tf$/ && !done {print "      - name: Setup Terraform"; print "        uses: hashicorp/setup-terraform@v3"; done = 1; next} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a job of ci.yml that replaces a shared step with its own step of that name is refused" refuses shared_steps_read_from
# YAML 1.1 reads off as false, and GitHub hands an action the word as written, so the spelling of a value is compared too.
sed -E 's/^( +cache: )false$/\1off/' "$image_workflow" > "$planted_dir/ci.yml"
check "a value of a copied setup step that is spelled another way is refused" refuses image_setup_steps_are_the_shared_ones
sed -E 's/^( +cache: )false$/\1off/' "$workflow" > "$planted_dir/ci.yml"
check "a value of a shared setup step of ci.yml that is spelled another way is refused" refuses shared_steps_read_from
awk -v step="$second_setup" '/^  acquisition:$/ {inside = 1} inside && /^      - name: Setup Python$/ {print step; inside = 0} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a second step with a shared name in a job of ci.yml that writes its own setup steps is refused" refuses shared_steps_read_from
{ cat "$image_workflow"; printf '  second_job:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: "true"\n'; } > "$planted_dir/ci.yml"
check "a second job in the image workflow is refused" refuses image_setup_steps_are_the_shared_ones
# A job that writes some shared names itself still takes its other shared steps from the anchor.
awk '/^  hook_samples_combine:$/ {inside = 1} inside && /^      - \*setup_py$/ {print "      - name: Setup Python"; print "        id: python"; print "        run: echo changed"; inside = 0; next} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a job that writes some setup steps itself and replaces a shared step it used is refused" refuses shared_steps_read_from
awk '/^  acquisition_shard:$/ {inside = 1} inside && /^      - \*setup_dbt_cache$/ {print "      - name: Restore the dbt package archive"; print "        run: echo changed"; inside = 0; next} {print}' "$workflow" > "$planted_dir/ci.yml"
check "a job that writes some setup steps itself and replaces the shared archive step is refused" refuses shared_steps_read_from
# An own step that is listed here and is the shared one again must leave the list, so the list stays the exact exceptions.
awk '/^  acquisition:$/ {inside = 1} inside && /^      - name: Setup Python$/ {skip = 1; inside = 0; print "      - *setup_py"; next} skip && /^      - |^$/ {skip = 0} !skip {print}' "$workflow" > "$planted_dir/ci.yml"
check "a listed own step that became the shared step is refused" refuses shared_steps_read_from
# An entry of the list for a job that is gone, or that never was, excepts nothing and must leave the list.
awk '/^  hook_samples_combine:$/ {skip = 1; next} skip && /^  [a-z_]+:$/ {skip = 0} !skip {print}' "$workflow" > "$planted_dir/ci.yml"
check "a listed own step of a job that is gone is refused" refuses shared_steps_read_from
listed_steps=("${own_setup_steps[@]}")
own_setup_steps+=('retired_job=Setup Python')
check "a listed own step of a job that never was is refused" refuses image_setup_steps_are_the_shared_ones "$image_workflow"
own_setup_steps=("${listed_steps[@]}" "${listed_steps[0]}")
check "an own step listed twice is refused" refuses image_setup_steps_are_the_shared_ones "$image_workflow"
own_setup_steps=("${listed_steps[@]}")
rm -rf "$planted_dir"

# --- the job listing check of the CI Checks job ---------------------------------------------------------------------------------------------------
# Every run is a full run: the listing must hold exactly the names of the registry, each once, and every job must have succeeded.
gate_dir="$(mktemp -d)"
printf '["CI Checks", "CI Headroom Report", "Job A", "Job B (shard 1 of 2)", "Job B (shard 2 of 2)"]\n' > "$gate_dir/registry.json"
gate_listing() { printf '%s\n' "$@" | tr '|' '\t' > "$gate_dir/jobs.tsv"; JOBS_REGISTRY="$gate_dir/registry.json" GATE_JOBS_FILE="$gate_dir/jobs.tsv" bash .github/scripts/ci_gate_jobs.sh; }
gate_passes() { gate_listing "$@" > /dev/null 2>&1; }
gate_fails_naming() { local name="$1"; shift; local output; output="$(gate_listing "$@" 2>&1)" && return 1; grep -qF -- "$name" <<< "$output"; }
all_green=("CI Checks|completed|success" "Job A|completed|success" "Job B (shard 1 of 2)|completed|success" "Job B (shard 2 of 2)|completed|success")
check "the job listing check passes when every registry job succeeded" gate_passes "${all_green[@]}"
check "the job listing check fails and names a missing matrix leg" gate_fails_naming "Job B (shard 2 of 2): expected" "${all_green[@]:0:3}"
check "the job listing check fails and names a job that is not in the registry" gate_fails_naming "Job C: listed, but not in" "${all_green[@]}" "Job C|completed|success"
check "the job listing check fails and names a job listed twice" gate_fails_naming "Job A: listed more than once" "${all_green[@]}" "Job A|completed|success"
check "the job listing check fails and names a skipped job" gate_fails_naming "Job A: conclusion 'skipped'" "CI Checks|completed|success" "Job A|completed|skipped" "${all_green[@]:2}"
check "the job listing check fails and names a failed job" gate_fails_naming "Job A: conclusion 'failure'" "CI Checks|completed|success" "Job A|completed|failure" "${all_green[@]:2}"
check "the job listing check fails and names a job that has not completed" gate_fails_naming "Job A: status 'in_progress'" "CI Checks|completed|success" "Job A|in_progress|" "${all_green[@]:2}"
check "the job listing check fails for an empty listing and names every expected job" gate_fails_naming "Job A: expected" "CI Checks|completed|success"
# The headroom report runs after this job and is not gating: the listing may omit it or hold it unfinished.
check "the job listing check leaves out the headroom report job when it is not listed" gate_passes "${all_green[@]}"
check "the job listing check leaves out the headroom report job when it has not finished" gate_passes "${all_green[@]}" "CI Headroom Report|in_progress|"
rm -rf "$gate_dir"

# --- the push workflow's own settings --------------------------------------------------------------------------------------------------------------
# The Docker ID is a secret of the job's environment, because GitHub prints a variable in the public log. The Secrets Manager name of the Docker read token is a repository
# variable. A step takes every input and setting through its env block: an expression inside a script would put the owner's text into the shell. The sign-in step names both
# settings and reads the token with the image push role from Secrets Manager.
push_workflow=.github/workflows/push_image.yml
push_scripts() { awk '/^        run: \|$/ {run = 1; next} run && /^      - / {run = 0} run' "$push_workflow"; }
push_scripts_hold_no_expression() { [[ -n "$(push_scripts)" ]] && ! push_scripts | grep -qF "${dollar}{{"; }
push_sign_in_names_both_settings() {
  grep -qxF "          DHI_USERNAME: ${dollar}{{ secrets.DHI_USERNAME }}" "$push_workflow" && grep -qxF "          DHI_TOKEN_SECRET_NAME: ${dollar}{{ vars.DHI_TOKEN_SECRET_NAME }}" "$push_workflow"
}
push_reads_the_token_from_secrets_manager() {
  grep -qF "aws secretsmanager get-secret-value --secret-id=\"${dollar}DHI_TOKEN_SECRET_NAME\" --output json" "$push_workflow" && ! grep -q 'ssm get-parameter' "$push_workflow"
}
check "the push workflow's scripts hold no expression: every input and setting comes through env" push_scripts_hold_no_expression
check "the push workflow's sign-in step takes the Docker ID from the environment secret and the token's secret name from the repository variable" push_sign_in_names_both_settings
check "the push workflow reads the token from Secrets Manager by the variable's name and reads no parameter" push_reads_the_token_from_secrets_manager

# --- the hardened image sign-in of the Orchestration Image Checks job -------------------------------------------------------------------------------
# The job is in the reusable workflow image_checks.yml, which ci.yml calls: the CI image role trusts that file (job_workflow_ref) and the job's environment (infra/iam/github_oidc.tf).
# The job builds on a hardened base from dhi.io, which refuses an anonymous pull. It assumes the CI image role and signs in with the push workflow's own
# step before the build; .github/scripts/delivery_cases.sh runs that step's script against stand-ins, so an identical script here carries those cases.
image_job() { awk '/^  airflow_image:$/ {on = 1; next} on && /^  [a-z_]+:$/ {exit} on' "$image_workflow" 2> /dev/null || true; }
image_call() { awk '/^  orchestration_image:$/ {on = 1; next} on && /^  [a-z_]+:$/ {exit} on && !/^ *(#|$)/' "$workflow"; }
image_line() { image_job | grep -nxF -- "      - name: $1" | cut -d: -f1; }
image_step() { image_job | awk -v name="      - name: $1" '$0 == name {on = 1; print; next} on && /^      - / {exit} on {print}'; }
step_script() { awk '/^        run: \|$/ {run = 1; next} run && /^      - / {exit} run && /^          / {print}'; }
sign_in='Sign in to the hardened image registry'
push_sign_in() { awk -v name="      - name: $sign_in" '$0 == name {on = 1; print; next} on && /^      - / {exit} on {print}' "$push_workflow"; }
image_sign_in_precedes_the_build() {
  local setting role login build
  setting="$(image_line 'Check the CI image role secret')" role="$(image_line 'Assume the CI image role')" login="$(image_line "$sign_in")" build="$(image_line 'Build the thin Airflow image')"
  [[ -n "$setting" && -n "$role" && -n "$login" && -n "$build" ]] && ((setting < role && role < login && login < build))
}
image_scripts_hold_no_expression() {
  local name script
  for name in 'Check the CI image role secret' "$sign_in"; do
    script="$(image_step "$name" | step_script)"
    [[ -n "$script" ]] || return 1
    if grep -qF "${dollar}{{" <<< "$script"; then return 1; fi
  done
}
image_sign_in_takes_every_input_through_env() {
  local setting
  for setting in vars.AWS_REGION secrets.DHI_USERNAME vars.DHI_TOKEN_SECRET_NAME; do
    image_step "$sign_in" | grep -qxF "          ${setting#*.}: ${dollar}{{ $setting }}" || return 1
  done
  ! image_step "$sign_in" | step_script | grep -qF "${dollar}{{"
}
image_reads_the_token_by_the_variables_name() {
  image_step "$sign_in" | grep -qF "aws secretsmanager get-secret-value --secret-id=\"${dollar}DHI_TOKEN_SECRET_NAME\" --output json" && ! image_job | grep -qE 'ssm get-parameter|secrets\.DHI_TOKEN|dhi_token'
}
image_sign_in_is_the_push_workflows() { [[ -n "$(push_sign_in | step_script)" && "$(image_step "$sign_in" | step_script)" == "$(push_sign_in | step_script)" ]]; }
image_action_is_the_push_workflows_pin() {
  local pin
  pin="$(grep -E '^        uses: aws-actions/configure-aws-credentials@[0-9a-f]{40} ' "$push_workflow")"
  [[ -n "$pin" && "$(image_step 'Assume the CI image role' | grep -E '^        uses:')" == "$pin" ]] && image_step 'Assume the CI image role' | grep -qxF '          mask-aws-account-id: true'
}
image_job_runs_in_its_environment() { [[ "$(image_job | grep -E '^    environment:')" == '    environment: ci-image-checks' ]]; }
image_job_permissions_are_the_two() { [[ "$(image_job | awk '/^    permissions:$/ {on = 1; next} on && /^      / {print; next} on {exit}')" == $'      contents: read\n      id-token: write' ]]; }
# The call is the whole job: it grants the two permissions (a called workflow can only lower them), passes no input and passes the two environment secrets by name. GitHub gives the
# called job an empty value for an environment secret that the caller does not pass, and "secrets: inherit" would pass every repository secret as well.
image_call_is_exact() { [[ "$(image_call)" == $'    name: Orchestration Image Checks\n    needs: start_order\n    permissions:\n      contents: read\n      id-token: write\n    uses: ./.github/workflows/image_checks.yml\n    secrets:\n      AWS_ROLE_CI_IMAGE: ${{ secrets.AWS_ROLE_CI_IMAGE }}\n      DHI_USERNAME: ${{ secrets.DHI_USERNAME }}' ]]; }
image_workflow_only_runs_when_called() { [[ "$(awk '/^on:$/ {on = 1; next} on && /^[^ ]/ {exit} on && !/^ *(#|$)/' "$image_workflow" 2> /dev/null)" == $'  workflow_call:\n    secrets:\n      AWS_ROLE_CI_IMAGE:\n        required: true\n      DHI_USERNAME:\n        required: true' ]]; }
image_workflow_holds_one_job() { [[ "$(awk '/^jobs:$/ {on = 1; next} on && /^  [A-Za-z0-9_-]+:/ {print}' "$image_workflow" 2> /dev/null)" == '  airflow_image:' ]] && grep -qxF 'permissions: {}' "$image_workflow"; }
github_secrets_of() { grep -ohE '\$\{\{[^}]*secrets[^}]*\}\}' "$1" | sort | uniq -c | awk '{$1 = $1; print}'; }
image_files_read_only_the_two_secrets() {
  [[ "$(github_secrets_of "$workflow")" == $'1 ${{ secrets.AWS_ROLE_CI_IMAGE }}\n1 ${{ secrets.DHI_USERNAME }}' && "$(github_secrets_of "$image_workflow")" == $'2 ${{ secrets.AWS_ROLE_CI_IMAGE }}\n1 ${{ secrets.DHI_USERNAME }}' ]]
}
no_other_ci_job_gets_a_token() { [[ "$(grep -c 'id-token:' "$workflow")" -eq 1 && "$(grep -c 'configure-aws-credentials@' "$workflow")" -eq 0 && "$(grep -cE '^    environment:' "$workflow")" -eq 0 ]] && [[ "$(awk '/^permissions:$/ {on = 1; next} on && /^  / {print; next} on {exit}' "$workflow")" == '  contents: read' ]]; }
check "the image job checks the role secret, assumes the role and signs in before it builds the image" image_sign_in_precedes_the_build
check "the image job's sign-in scripts hold no expression" image_scripts_hold_no_expression
check "the image job's sign-in step takes the region, the Docker ID and the token's secret name through env" image_sign_in_takes_every_input_through_env
check "the image job reads the token from Secrets Manager by the variable's name and holds no copy of it" image_reads_the_token_by_the_variables_name
check "the image job signs in with exactly the push workflow's script" image_sign_in_is_the_push_workflows
check "the image job assumes the role with the push workflow's pinned action and masks the account" image_action_is_the_push_workflows_pin
check "the image job runs in the ci-image-checks environment that the role trusts" image_job_runs_in_its_environment
check "the image job's permissions are contents: read and id-token: write" image_job_permissions_are_the_two
check "ci.yml calls the image workflow with the two permissions, passes the two environment secrets by name and passes no input" image_call_is_exact
check "the image workflow runs only when another workflow calls it, takes no input and requires the two secrets" image_workflow_only_runs_when_called
check "the image workflow holds the image job alone and grants nothing outside it" image_workflow_holds_one_job
check "the two workflows read and pass no other GitHub secret" image_files_read_only_the_two_secrets
check "no other job of ci.yml gets an OIDC token, assumes a role or names an environment" no_other_ci_job_gets_a_token

# --- the account and the Docker ID stay out of the public logs --------------------------------------------------------------------------------------
# GitHub prints the env and with values of a step before it runs. It masks a secret there and prints a variable in clear. A role ARN holds the AWS account number and the Docker
# ID names a person, so each is a secret of the environment that its job names.
identifying_settings=("ci-image-checks|$image_workflow|airflow_image|AWS_ROLE_CI_IMAGE DHI_USERNAME" "image-push|$push_workflow|push|AWS_ROLE_IMAGE_PUSH DHI_USERNAME"
  "model-api-deploy|.github/workflows/deploy_model_api.yml|deploy|AWS_ROLE_DEPLOY" "code-staging|.github/workflows/stage_code.yml|stage|AWS_ROLE_CODE_STAGING")
# .github/scripts/workflow_roles.py parses every workflow and composite action below the .github folder of a root and holds each place that assumes a role against the rows above.
role_operations() { "${python_bin:-.venv/bin/python}" .github/scripts/workflow_roles.py "$@" "${identifying_settings[@]}"; }
# The credentials action takes an empty role as no role and looks for other credentials, so its failure names no secret. The step right before it checks the role secret, which is
# the first name of the row. The script of that step runs here with the secret set, empty and unset.
unset_role_stops_with_the_owner_task() {
  local environment="$1" file="$2" name="$3" script output
  script="$(role_operations . --check-script "$file")" && [[ -n "$script" ]] || return 1
  env "$name=set" bash -euo pipefail -c "$script" || return 1
  for output in "$(env "$name=" bash -euo pipefail -c "$script" 2>&1 && echo PASSED)" "$(env -u "$name" bash -euo pipefail -c "$script" 2>&1 && echo PASSED)"; do
    [[ "$output" == "Owner task: set the secret $name of the GitHub environment $environment to "* && "$output" != *PASSED ]] || { echo "$file: an unset $name gives: $output" >&2; return 1; }
  done
}
check "every role is assumed by a listed job, in the environment whose secrets it reads, from its secret and right after the check of that secret, and no file reads a variable that is not listed" role_operations .
# Each defect is planted in a copy of the four role workflows, and the refusal must name it. A plant is an awk program over one file and text for its end. A new file starts empty.
role_dir="$(mktemp -d)"
role_copy() {
  local row file
  rm -rf "$role_dir/.github" && mkdir -p "$role_dir/.github/workflows" "$role_dir/.github/actions/new_role" || return 1
  for row in "${identifying_settings[@]}"; do
    IFS='|' read -r _ file _ <<< "$row"
    cp "$file" "$role_dir/$file" || return 1
  done
}
plant_role() {
  role_copy && touch "$role_dir/$1" && awk "$2" "$role_dir/$1" > "$role_dir/planted" && printf '%s' "${3:-}" >> "$role_dir/planted" || return 1
  ! cmp -s "$role_dir/planted" "$role_dir/$1" && mv "$role_dir/planted" "$role_dir/$1"
}
role_plant_passes() { plant_role "$@" && role_operations "$role_dir"; }
role_plant_is_refused() {
  local message="$1" output
  shift
  plant_role "$@" || return 1
  output="$(role_operations "$role_dir" 2>&1)" && return 1
  grep -qF -- "$message" <<< "$output" || { echo "refused for another reason: $output" >&2; return 1; }
}
drop_step='function flush() {if (index(step, ENVIRON["step_line"]) == 0) printf "%s", step; step = ""} /^      - / {flush()} {step = step '"$dollar"'0 "\n"} END {flush()}'
for row in "${identifying_settings[@]}"; do
  IFS='|' read -r environment file job names <<< "$row"
  name="${names%% *}"
  check "an unset $name stops ${file##*/} before the credentials action and names the owner task" unset_role_stops_with_the_owner_task "$environment" "$file" "$name"
  step_line="          $name: ${dollar}{{ secrets.$name }}" check "the case refuses ${file##*/} without the step that checks $name" \
    role_plant_is_refused "no step checks the secret $name right before" "$file" "$drop_step"
  step_line='          role-to-assume: ' check "the case refuses ${file##*/} without the step that assumes the role" \
    role_plant_is_refused "job $job assumes a role 0 times" "$file" "$drop_step"
done
role_file=.github/workflows/deploy_model_api.yml
new_secret="${dollar}{{ secrets.AWS_ROLE_NEW }}"
listed_secret="${dollar}{{ secrets.AWS_ROLE_DEPLOY }}"
twice='job deploy assumes a role 2 times'
unlisted='assumes a role and is not in identifying_settings'
direct='assumes a role outside the credentials action'
check "a second credentials step with a quoted action name is refused" role_plant_is_refused "$twice" "$role_file" 1 $'\n      - uses: "aws-actions/configure-aws-credentials@v0"\n        with:\n          role-to-assume: '"$new_secret"$'\n'
check "a second credentials step with a quoted key is refused" role_plant_is_refused "$twice" "$role_file" 1 $'\n      - "uses": aws-actions/configure-aws-credentials@v0\n        with:\n          role-to-assume: '"$new_secret"$'\n'
check "a second credentials step in flow style, of another owner and in another case, is refused" role_plant_is_refused "$twice" "$role_file" 1 $'\n      - {uses: Example/Configure-AWS-Credentials@v0, with: {aws-region: us-west-2}}\n'
check "a second step that takes a role under another action name is refused" role_plant_is_refused "$twice" "$role_file" 1 $'\n      - uses: example/sign-in@v0\n        with:\n          Role-To-Assume: '"$new_secret"$'\n'
check "a second credentials step with the listed secret and no check of its own is refused" role_plant_is_refused 'no step checks the secret AWS_ROLE_DEPLOY right before' "$role_file" 1 $'\n      - uses: "aws-actions/configure-aws-credentials@v0"\n        with:\n          role-to-assume: '"$listed_secret"$'\n'
check "a role from a variable is refused" role_plant_is_refused 'does not assume secrets.AWS_ROLE_DEPLOY' "$role_file" '/role-to-assume:/ {sub(/secrets\./, "vars.")} {print}'
check "a check step that another step follows is refused" role_plant_is_refused 'no step checks the secret AWS_ROLE_DEPLOY right before' "$role_file" '/^      - name: Assume the deploy role$/ {print "      - run: echo between"} {print}'
check "a check step with a condition is refused" role_plant_is_refused 'no step checks the secret AWS_ROLE_DEPLOY right before' "$role_file" '{print} /^      - name: Check the deploy role secret$/ {print "        \"if\": false"}'
check "a job environment written as a mapping with the listed name passes" role_plant_passes "$role_file" '/^    environment: / {print "    environment:"; print "      name: \"model-api-deploy\""; next} {print}'
variable='reads a variable that is not listed, which GitHub prints in the public log'
check "the Docker ID from a variable is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ID: '"${dollar}{{ vars.DHI_USERNAME }}"$'\n'
check "the Docker ID from a variable in an expression over two lines is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ID: >-\n            '"${dollar}{{ vars["$'\n            '"'DHI_USERNAME'] }}"$'\n'
check "a role ARN from a variable in another case and with spaces is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ID: '"${dollar}{{ VARS [ 'aws_role_deploy' ] }}"$'\n'
check "every variable at once is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ALL: '"${dollar}{{ toJSON(vars) }}"$'\n'
check "a variable with a computed name is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ONE: '"${dollar}{{ vars[format('{0}_USERNAME', 'DHI')] }}"$'\n'
check "a variable in the name of an environment value is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          "'"${dollar}{{ vars.DHI_USERNAME }}"$'": set\n'
check "a variable in a condition with a key in capitals is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        IF: vars.DHI_USERNAME != \'\'\n'
check "a variable name in capitals is refused" role_plant_is_refused "$variable" "$role_file" 1 $'\n      - run: "true"\n        env:\n          ID: '"${dollar}{{ VARS.DHI_USERNAME }}"$'\n'
check "a credentials action under a key in capitals is refused" role_plant_is_refused 'names the credentials action or its role input outside a role operation' "$role_file" 1 $'\n      - USES: aws-actions/configure-aws-credentials@v5\n'
check "a role input under a key in capitals is refused" role_plant_is_refused 'names the credentials action or its role input outside a role operation' "$role_file" 1 $'\n      - uses: other/action@v1\n        WITH:\n          role-to-assume: any\n'
check "a credentials step that does not mask the account number is refused" role_plant_is_refused 'does not mask the account number' "$role_file" '/mask-aws-account-id:/ {sub(/true/, "false")} {print}'
check "a variable that names nobody passes" role_plant_passes "$role_file" 1 $'\n      - run: "true"\n        env:\n          REGION: '"${dollar}{{ vars.AWS_REGION }}"$'\n'
for condition in 'always()' 'failure()' "${dollar}{{ !cancelled() }}"; do
  check "a credentials step with the condition $condition is refused" role_plant_is_refused 'the credentials step holds more than a name, an ID, its action and its inputs' "$role_file" "{print} /^      - name: Assume the deploy role\$/ {print \"        if: $condition\"}"
done
# YAML 1.1 reads each of these pairs of names as one truth value. GitHub reads two jobs.
for names in "on yes" "yes true" "no off"; do
  check "a role job is read when the next job is named as in $names" role_plant_is_refused "$unlisted" "$role_file" 1 $'\n  '"${names% *}"$':\n    runs-on: ubuntu-24.04\n    steps:\n      - uses: aws-actions/configure-aws-credentials@v0\n        with:\n          role-to-assume: '"$new_secret"$'\n  '"${names#* }"$':\n    runs-on: ubuntu-24.04\n    steps:\n      - run: "true"\n'
done
other_job() { printf '\n  other:\n    runs-on: ubuntu-24.04\n%s    steps:\n      - %s\n' "$1" "$2"; }
other_environment="$(other_job $'    environment: model-api-deploy\n' 'run: "true"')"
check "a role job without its environment is refused, also when another job names it" role_plant_is_refused "job deploy runs in the environment None, not model-api-deploy" "$role_file" '!/^    environment: /' "$other_environment"
check "a role job in another environment is refused, also when another job names the listed one" role_plant_is_refused "job deploy runs in the environment 'other', not model-api-deploy" "$role_file" '/^    environment: / {print "    environment: {name: other}"; next} {print}' "$other_environment"
check "a job that reads the Docker ID in place of the listed job is refused" role_plant_is_refused 'job push does not read secrets.DHI_USERNAME' "$push_workflow" '!/secrets\.DHI_USERNAME/' "$(other_job '' "{run: \"true\", env: {DHI_USERNAME: \"${dollar}{{ secrets.DHI_USERNAME }}\"}}")"
check "a credentials step that another job takes by an alias is refused" role_plant_is_refused "$unlisted" "$role_file" '/^      - name: Assume the deploy role$/ {print "      - &sign_in"; print "        name: Assume the deploy role"; next} {print}' "$(other_job '' '*sign_in')"
check "a role that stands twice in one step is refused" role_plant_is_refused 'the key role-to-assume stands more than once in one mapping' "$role_file" "/role-to-assume:/ {print \"          role-to-assume: $new_secret\"} {print}"
check "a workflow that does not parse is refused" role_plant_is_refused '.github/workflows/new_role.yaml: ' .github/workflows/new_role.yaml 1 $'jobs: [\n'
check "an empty workflow file is refused" role_plant_is_refused '.github/workflows/new_role.yaml: ' .github/workflows/new_role.yaml 1 $'# nothing\n'
check "a listed job that runs a direct command is refused" role_plant_is_refused "$direct" "$role_file" 1 $'\n      - run: aws sts assume-role --role-arn "$ROLE" --role-session-name ci\n'
# A new file that assumes a role is refused under either file ending and as a composite action, by the credentials action and by a direct command.
for file in workflows/new_role.yml workflows/new_role.yaml actions/new_role/action.yml actions/new_role/action.yaml; do
  if [[ "$file" == actions/* ]]; then head=$'runs:\n  using: composite\n  steps:\n'; else head=$'on: push\njobs:\n  new:\n    steps:\n'; fi
  check "a new role file $file without a tested check is refused" role_plant_is_refused "$unlisted" ".github/$file" 1 "$head"$'      - uses: aws-actions/configure-aws-credentials@v0\n        with:\n          role-to-assume: '"$new_secret"$'\n'
  for command in 'aws sts assume-role --role-arn role --role-session-name ci' 'aws --region us-west-2 sts assume-role-with-web-identity' 'aws sts assume-role-with-saml' 'curl "https://sts.amazonaws.com/?Action=AssumeRole"' 'python -c "client.assume_role()"'; do
    check "a new file $file that runs $command is refused" role_plant_is_refused "$direct" ".github/$file" 1 "$head"$'      - run: |\n          '"$command"$'\n'
  done
done
rm -rf "$role_dir"

# --- the headroom report of the CI Headroom Report job ---------------------------------------------------------------------------------------------
# It is not a gating job: it fails and names each leg that used over 80% of its timeout (whole job time from the jobs API), is missing from the run or has no limit.
headroom_dir="$(mktemp -d)"
printf '{"jobs": [{"job": "Job A", "timeout_minutes": 10}, {"job": "Job B (shard 1 of 2)", "timeout_minutes": 20}, {"job": "Job B (shard 2 of 2)", "timeout_minutes": 20}, {"job": "CI Headroom Report", "timeout_minutes": 5}]}\n' > "$headroom_dir/limits.json"
headroom_listing() { printf '%s\n' "$@" | tr '|' '\t' > "$headroom_dir/jobs.tsv"; HEADROOM_LIMITS="$headroom_dir/limits.json" HEADROOM_JOBS_FILE="$headroom_dir/jobs.tsv" bash .github/scripts/ci_headroom.sh; }
headroom_passes() { headroom_listing "$@" > /dev/null 2>&1; }
headroom_fails_naming() { local name="$1"; shift; local output; output="$(headroom_listing "$@" 2>&1)" && return 1; grep -qF -- "$name" <<< "$output"; }
within=("Job A|2026-12-08T10:00:00Z|2026-12-08T10:08:00Z" "Job B (shard 1 of 2)|2026-12-08T10:00:00Z|2026-12-08T10:10:00Z" "Job B (shard 2 of 2)|2026-12-08T10:00:00Z|2026-12-08T10:16:00Z")
check "the headroom report passes when every leg used at most 80% of its timeout (exactly 80% passes)" headroom_passes "${within[@]}"
check "the headroom report ignores its own job" headroom_passes "${within[@]}" "CI Headroom Report|2026-12-08T10:00:00Z|"
check "the headroom report fails and names a leg over 80% of its timeout" headroom_fails_naming "Job A: used 90% of its 10 minute timeout" "Job A|2026-12-08T10:00:00Z|2026-12-08T10:09:00Z" "${within[@]:1}"
check "the headroom report fails and names a completed job that has no entry in the limits" headroom_fails_naming "Job C: in the jobs of this run, but not in" "${within[@]}" "Job C|2026-12-08T10:00:00Z|2026-12-08T10:01:00Z"
check "the headroom report fails and names a leg that is missing from the run" headroom_fails_naming "Job B (shard 2 of 2): not in the jobs of this run" "${within[@]:0:2}"
check "the headroom report fails and names a leg without a finish time" headroom_fails_naming "Job A: no start or finish time" "Job A|2026-12-08T10:00:00Z|" "${within[@]:1}"
printf '{"jobs": [{"job": "Job A"}, {"job": "Job B (shard 1 of 2)", "timeout_minutes": 0}]}\n' > "$headroom_dir/limits.json"
check "the headroom report fails and names a leg without a limit" headroom_fails_naming "Job A: has no timeout limit" "${within[@]}"
check "the headroom report fails and names a leg with a zero limit" headroom_fails_naming "Job B (shard 1 of 2): has no timeout limit" "${within[@]}"
rm -rf "$headroom_dir"

# The 44 HUD workbooks and the 6 WONDER copies of the seed folder are 84 MB in Git LFS. Three jobs read them: the acquisition shards, the job that combines
# the shards (it runs the whole seed check) and the staging of the code archive. Every other checkout leaves them out through the Git setting
# lfs.fetchexclude, so it holds their pointer files. The jobs are read as GitHub merges the environment: workflow, then job, then step.
seed_readers=('ci.yml=acquisition' 'ci.yml=acquisition_shard' 'stage_code.yml=stage')
workbooks_are_fetched_only_where_they_are_read() {
  "${python_bin:-.venv/bin/python}" - "$1" "${seed_readers[@]}" << 'PYTHON'
import json
import sys
from collections import Counter
from fnmatch import fnmatchcase
from pathlib import Path

import yaml

folder, *readers = sys.argv[1:]
seed = "config/acquisition/bootstrap_seed/"
paths = [seed + item["path"] for item in json.loads(Path(seed, "manifest.json").read_text(encoding="utf-8"))["files"]]
problems, fetching = [], set()
for path in sorted(Path(folder).glob("*.yml")):
    workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
    for name, job in workflow["jobs"].items():
        for step in job.get("steps", []):
            if not str(step.get("uses", "")).startswith("actions/checkout@") or not step.get("with", {}).get("lfs"):
                continue
            place, env = f"{path.name}={name}", {**(workflow.get("env") or {}), **(job.get("env") or {}), **(step.get("env") or {})}
            if str(env.get("GIT_CONFIG_COUNT", "0")) == "0":
                fetching.add(place)
                continue
            patterns = str(env.get("GIT_CONFIG_VALUE_0")).split(",")
            left_out = Counter(item.split("/")[4].split("__")[0] for item in paths if any(fnmatchcase(item, pattern + "/*") for pattern in patterns))
            if (str(env["GIT_CONFIG_COUNT"]), env.get("GIT_CONFIG_KEY_0")) != ("1", "lfs.fetchexclude"):
                problems.append(f"{place} sets another Git setting than lfs.fetchexclude")
            elif left_out != {"HUD_XLSX": 44, "WONDER_EXPORT": 6}:
                problems.append(f"{place} leaves out {left_out.total()} seed files, not the 44 HUD workbooks and the 6 WONDER copies")
if fetching != set(readers):
    problems.append(f"the jobs that fetch the workbooks and the jobs that read them differ: {sorted(fetching ^ set(readers))}")
for problem in problems:
    print(problem, file=sys.stderr)
sys.exit(1 if problems else 0)
PYTHON
}
check "only the jobs that read the HUD workbooks and the WONDER copies of the seed folder fetch them" workbooks_are_fetched_only_where_they_are_read .github/workflows
workflows_dir="$(mktemp -d)"
workbook_plant_is_refused() {
  local reason="$1" file="$2" edit="$3" output
  rm -f "$workflows_dir"/*.yml
  cp .github/workflows/*.yml "$workflows_dir"
  awk "$edit" ".github/workflows/$file" > "$workflows_dir/$file"
  output="$(workbooks_are_fetched_only_where_they_are_read "$workflows_dir" 2>&1)" && return 1
  grep -qF -- "$reason" <<< "$output"
}
check "a workflow that fetches the workbooks for every job is refused" workbook_plant_is_refused 'image_checks.yml=airflow_image' image_checks.yml '!/GIT_CONFIG_/'
check "a shard job that lacks the workbooks it reads is refused" workbook_plant_is_refused "['ci.yml=acquisition_shard']" ci.yml '/^  acquisition_shard:$/ {inside = 1} /^  acquisition:$/ {inside = 0} !(inside && /GIT_CONFIG_COUNT: "0"/)'
check "a combine job that lacks the workbooks its seed check reads is refused" workbook_plant_is_refused "['ci.yml=acquisition']" ci.yml '/^  acquisition:$/ {inside = 1} !(inside && /GIT_CONFIG_COUNT: "0"/)'
check "a staging job that lacks the workbooks it packs is refused" workbook_plant_is_refused "['stage_code.yml=stage']" stage_code.yml '{print} /^    env:$/ {print "      GIT_CONFIG_COUNT: \"1\"\n      GIT_CONFIG_KEY_0: lfs.fetchexclude\n      GIT_CONFIG_VALUE_0: config/acquisition/bootstrap_seed/manual_units/HUD_XLSX__*"}'
check "a pattern that also leaves out the AHRQ and HHS files is refused" workbook_plant_is_refused 'leaves out 61 seed files' ci.yml '{sub(/HUD_XLSX__\*/, "[AH]*"); print}'
check "a pattern that leaves the HUD workbooks in is refused" workbook_plant_is_refused 'leaves out 6 seed files' push_image.yml '{sub(/HUD_XLSX__\*/, "HUD__*"); print}'
check "a pattern that leaves the WONDER copies in is refused" workbook_plant_is_refused 'leaves out 44 seed files' ci.yml '{sub(/,[^,]*WONDER_EXPORT__\*/, ""); print}'
check "another Git setting is refused" workbook_plant_is_refused 'sets another Git setting' ci.yml '{sub(/lfs\.fetchexclude/, "lfs.fetchinclude"); print}'
rm -rf "$workflows_dir"

[[ $failures -eq 0 ]]
