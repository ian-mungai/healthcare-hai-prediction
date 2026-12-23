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
# workflow for what a local run can prove: every key input is a tracked file, no cache has a constant key, the provider key follows every lock file and the cache
# paths are the folders the jobs read. A hosted run proves the rest (see "first hosted run" in the issue register): the first run on main saves each entry, the next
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
# The key line of each actions/cache step: the first key after the step's uses line.
cache_keys() { awk '/uses: actions\/cache@/ {on = 1; next} on && /^ +key:/ {print; on = 0}' "$1"; }
no_cache_has_a_constant_key() {
  local keys
  keys="$(cache_keys "$1")"
  [[ -n "$keys" && "$(grep -c 'hashFiles(' <<< "$keys")" -eq "$(grep -c '' <<< "$keys")" ]]
}
lock_files() { if [[ -n "${CACHE_LOCK_FILES:-}" ]]; then tr ' ' '\n' <<< "$CACHE_LOCK_FILES"; else git ls-files '*.terraform.lock.hcl'; fi; }
# The provider key names some lock files. Another stack's lock file may stand outside the key only when it is byte for byte equal to one the key names, since the
# stacks then need the same providers.
provider_key_follows_every_lock_file() {
  local key named file same
  key="$(cache_keys "$1" | grep 'terraform-providers')"
  named="$(grep -oE "'[^']+'" <<< "$key" | tr -d "'" | grep 'terraform.lock.hcl' || true)"
  [[ -n "$named" ]] || return 1
  while IFS= read -r file; do
    grep -qxF "$file" <<< "$named" && continue
    same=0
    while IFS= read -r other; do
      cmp -s "$file" "$other" && same=1
    done <<< "$named"
    [[ $same -eq 1 ]] || return 1
  done < <(lock_files)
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

check "every key input and cache dependency path of the workflow is a tracked file" every_key_input_is_tracked "$workflow"
check "no hosted cache has a constant key" no_cache_has_a_constant_key "$workflow"
check "the Terraform provider key follows every lock file" provider_key_follows_every_lock_file "$workflow"
check "every lock file holds a provider hash for every supported host" every_lock_file_covers_every_host
check "the Terraform cache path is the folder the setup step exports" terraform_cache_path_is_the_one_exported "$workflow"
check "the dbt cache path is the folder of the package archive" dbt_cache_path_is_the_archive_folder "$workflow"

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
printf 'one\n' > "$planted_dir/a.lock.hcl"
printf 'two\n' > "$planted_dir/b.lock.hcl"
plant "s#hashFiles\\('infra/.terraform.lock.hcl', 'infra/iam/.terraform.lock.hcl'\\)#hashFiles('infra/.terraform.lock.hcl')#"
different_lock_outside_the_key() { CACHE_LOCK_FILES="infra/.terraform.lock.hcl $planted_dir/b.lock.hcl" provider_key_follows_every_lock_file "$1"; }
check "a lock file that differs from the ones the provider key names is refused" refuses different_lock_outside_the_key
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
# The Docker ID and the Secrets Manager name of the Docker read token are repository variables. A step takes every input and variable
# through its env block: an expression inside a script would put the owner's text into the shell. The sign-in step names both variables and reads the token with the
# image push role from Secrets Manager.
push_workflow=.github/workflows/push_image.yml
push_scripts() { awk '/^        run: \|$/ {run = 1; next} run && /^      - / {run = 0} run' "$push_workflow"; }
push_scripts_hold_no_expression() { [[ -n "$(push_scripts)" ]] && ! push_scripts | grep -qF "${dollar}{{"; }
push_sign_in_names_both_variables() {
  grep -qxF "          DHI_USERNAME: ${dollar}{{ vars.DHI_USERNAME }}" "$push_workflow" && grep -qxF "          DHI_TOKEN_SECRET_NAME: ${dollar}{{ vars.DHI_TOKEN_SECRET_NAME }}" "$push_workflow"
}
push_reads_the_token_from_secrets_manager() {
  grep -qF "aws secretsmanager get-secret-value --secret-id=\"${dollar}DHI_TOKEN_SECRET_NAME\" --output json" "$push_workflow" && ! grep -q 'ssm get-parameter' "$push_workflow"
}
check "the push workflow's scripts hold no expression: every input and variable comes through env" push_scripts_hold_no_expression
check "the push workflow's sign-in step takes the Docker ID and the token's secret name from the two repository variables" push_sign_in_names_both_variables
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
  local variable role login build
  variable="$(image_line 'Check the CI image role variable')" role="$(image_line 'Assume the CI image role')" login="$(image_line "$sign_in")" build="$(image_line 'Build the thin Airflow image')"
  [[ -n "$variable" && -n "$role" && -n "$login" && -n "$build" ]] && ((variable < role && role < login && login < build))
}
image_scripts_hold_no_expression() {
  local name script
  for name in 'Check the CI image role variable' "$sign_in"; do
    script="$(image_step "$name" | step_script)"
    [[ -n "$script" ]] || return 1
    if grep -qF "${dollar}{{" <<< "$script"; then return 1; fi
  done
}
image_sign_in_takes_every_input_through_env() {
  local name
  for name in AWS_REGION DHI_USERNAME DHI_TOKEN_SECRET_NAME; do
    image_step "$sign_in" | grep -qxF "          $name: ${dollar}{{ vars.$name }}" || return 1
  done
  ! image_step "$sign_in" | step_script | grep -qF "${dollar}{{"
}
image_reads_the_token_by_the_variables_name() {
  image_step "$sign_in" | grep -qF "aws secretsmanager get-secret-value --secret-id=\"${dollar}DHI_TOKEN_SECRET_NAME\" --output json" && ! image_job | grep -qE 'ssm get-parameter|secrets\.|dhi_token'
}
image_sign_in_is_the_push_workflows() { [[ -n "$(push_sign_in | step_script)" && "$(image_step "$sign_in" | step_script)" == "$(push_sign_in | step_script)" ]]; }
image_role_is_the_repository_variable() {
  image_step 'Assume the CI image role' | grep -qxF "          role-to-assume: ${dollar}{{ vars.AWS_ROLE_CI_IMAGE }}" &&
    image_step 'Check the CI image role variable' | grep -qxF "          AWS_ROLE_CI_IMAGE: ${dollar}{{ vars.AWS_ROLE_CI_IMAGE }}" &&
    image_step 'Check the CI image role variable' | grep -qF 'Owner task: set the GitHub Actions repository variable AWS_ROLE_CI_IMAGE'
}
image_action_is_the_push_workflows_pin() {
  local pin
  pin="$(grep -E '^        uses: aws-actions/configure-aws-credentials@[0-9a-f]{40} ' "$push_workflow")"
  [[ -n "$pin" && "$(image_step 'Assume the CI image role' | grep -E '^        uses:')" == "$pin" ]] && image_step 'Assume the CI image role' | grep -qxF '          mask-aws-account-id: true'
}
image_job_runs_in_its_environment() { [[ "$(image_job | grep -E '^    environment:')" == '    environment: ci-image-checks' ]]; }
image_job_permissions_are_the_two() { [[ "$(image_job | awk '/^    permissions:$/ {on = 1; next} on && /^      / {print; next} on {exit}')" == $'      contents: read\n      id-token: write' ]]; }
# The call is the whole job: it grants the two permissions (a called workflow can only lower them) and passes no input and no secret.
image_call_is_exact() { [[ "$(image_call)" == $'    name: Orchestration Image Checks\n    permissions:\n      contents: read\n      id-token: write\n    uses: ./.github/workflows/image_checks.yml' ]]; }
image_workflow_only_runs_when_called() { [[ "$(awk '/^on:$/ {on = 1; next} on && /^[^ ]/ {exit} on && !/^ *(#|$)/' "$image_workflow" 2> /dev/null)" == '  workflow_call:' ]]; }
image_workflow_holds_one_job() { [[ "$(awk '/^jobs:$/ {on = 1; next} on && /^  [A-Za-z0-9_-]+:/ {print}' "$image_workflow" 2> /dev/null)" == '  airflow_image:' ]] && grep -qxF 'permissions: {}' "$image_workflow"; }
no_image_file_reads_a_github_secret() { [[ -f "$image_workflow" ]] && ! grep -qE '^ *secrets:|\$\{\{[^}]*secrets' "$workflow" "$image_workflow"; }
no_other_ci_job_gets_a_token() { [[ "$(grep -c 'id-token:' "$workflow")" -eq 1 && "$(grep -c 'configure-aws-credentials@' "$workflow")" -eq 0 && "$(grep -cE '^    environment:' "$workflow")" -eq 0 ]] && [[ "$(awk '/^permissions:$/ {on = 1; next} on && /^  / {print; next} on {exit}' "$workflow")" == '  contents: read' ]]; }
check "the image job checks the role variable, assumes the role and signs in before it builds the image" image_sign_in_precedes_the_build
check "the image job's sign-in scripts hold no expression" image_scripts_hold_no_expression
check "the image job's sign-in step takes the region, the Docker ID and the token's secret name through env" image_sign_in_takes_every_input_through_env
check "the image job reads the token from Secrets Manager by the variable's name and names no secret itself" image_reads_the_token_by_the_variables_name
check "the image job signs in with exactly the push workflow's script" image_sign_in_is_the_push_workflows
check "the image job's role is the repository variable AWS_ROLE_CI_IMAGE, and an unset variable names the owner task" image_role_is_the_repository_variable
check "the image job assumes the role with the push workflow's pinned action and masks the account" image_action_is_the_push_workflows_pin
check "the image job runs in the ci-image-checks environment that the role trusts" image_job_runs_in_its_environment
check "the image job's permissions are contents: read and id-token: write" image_job_permissions_are_the_two
check "ci.yml calls the image workflow with the two permissions and passes no input and no secret" image_call_is_exact
check "the image workflow runs only when another workflow calls it, and takes no input and no secret" image_workflow_only_runs_when_called
check "the image workflow holds the image job alone and grants nothing outside it" image_workflow_holds_one_job
check "neither workflow reads or passes a GitHub secret" no_image_file_reads_a_github_secret
check "no other job of ci.yml gets an OIDC token, assumes a role or names an environment" no_other_ci_job_gets_a_token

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

[[ $failures -eq 0 ]]
