#!/usr/bin/env bash
# Install this checkout: the environment, the pinned tools, the hash-locked host dependencies, the hooks, the push gate and a first .env file.
#
#   bash scripts/install.sh
#   bash scripts/install.sh --native-only  # Standalone tools and the TFLint AWS plugin only.
#
# Safe to run again: an installed checkout changes nothing and the script succeeds. Each step stops the script and names itself when it fails. It never
# overwrites an existing .env. It checks its prerequisites first and names every one that is missing. The environment is built by one configured builder,
# never a python found on PATH: HAI_PYTHON_BUILDER, else the first line of config/python_builder.txt, an absolute path that must report the full banner
# "Python 3.13.<patch>" and lie outside .venv, .venvs and .tools, as named and at every link on the way to its real path; a refusal names the setting and
# never its value. The builder also runs the Python helper (scripts/quality/python_version.py) that checks the builder, switches the link and cleans up, so
# no platform's mv or ln flags are involved. Steps 1 and 2 run the pinned-tool installer and the host lock export on the builder. Step 3 names the
# environment .venvs/py313-<key>, where the key hashes the builder's path, its banner and the exported requirements, and builds it there with the builder
# unless .venv already links to a folder of that key whose python reports 3.13 on an interpreter outside the environment folders and whose installed
# distributions equal the lock exactly (a missing, extra or other-version package is not current: the next generation, -r2, -r3, is built beside it).
# Steps 4 and 5 install the hash-locked dependencies into the new folder and check them; step 6 checks it again and makes .venv name it in one rename of a
# new link. Nothing is moved or rewritten after the build. Every build gets a fresh folder made by one exclusive mkdir in a real .venvs (the helper's
# --create-generation, which records the run token in it in the same call; a name that anything
# occupies is skipped for -r2, -r3; an occupied folder is never used, replaced or emptied). A failure or an interrupt before the switch removes only the folder
# this run made (marked with the run token); at any failure, in any later step too, every public link (.venv and the links of .tools) is put back as it was (the helper's --snapshot before
# the first step, --restore on the way out). Each switch writes a journal beside its link that names this run's token, and this run confirms or rolls back
# only its own. A journal that an earlier run left (a killed run) stops this one before anything changes, in a linked worktree too when it is the owner's,
# and names the --resolve-journal command, which deletes no environment folder. A folder that a public link or alias names is never removed. Nothing removes a prior generation: owner decision A, Dec 11 2026, rule 42. The last action (the helper's --report)
# only lists the entries of .venvs and .tools, which generation folders a link reaches (by filesystem identity) and which none does; it prints no deletion
# command. A linked worktree builds, switches, removes and installs nothing in the owner checkout's
# .venv, .venvs or .tools, and keeps pre-commit's store in its own .pre_commit_cache (resolved to its real path, which must lie inside the worktree): it
# uses the owner's environments as they are when they are current and stops, naming the problem, when they are missing or not current.
# A .venv folder (an install from before .venv was a link) or file is named and left alone: scripts/quality/upgrade_environments.py moves the folders aside.
# HAI_DOCKER_APP names another Docker Desktop folder (the install tests set it).
set -euo pipefail
# No step writes bytecode: a linked worktree runs the owner checkout's Python here, and a .pyc file would be a write into the owner's environment.
export PYTHONDONTWRITEBYTECODE=1

# Follow a symbolic link to the real script first (old Bash on macOS has no readlink -f), then take the repository root from the real location.
source_path="${BASH_SOURCE[0]}"
while [[ -L "$source_path" ]]; do
  link_directory="$(cd -P "$(dirname "$source_path")" && pwd)"
  source_path="$(readlink "$source_path")"
  [[ "$source_path" == /* ]] || source_path="$link_directory/$source_path"
done
repo_root="$(cd -P "$(dirname "$source_path")/.." && pwd)"
cd "$repo_root"
environment="$repo_root/.venv"
python="$environment/bin/python"
builder_config="config/python_builder.txt"
terraform_version="1.16.1" # the stacks require "~> 1.16.1": this release or a later 1.16 release
node_major="22"
# the first Session Manager plugin that signs its data channel requests; AWS refuses unsigned ones from May 28, 2027
plugin_minimum="1.2.764.0"
git_minimum="2.54" # the same minimum as MINIMUM_GIT in scripts/quality/pre_push.py (the push gate refuses an older Git)

# Every prerequisite check is read-only. A problem goes on the list and the script names the whole list before it installs anything.
missing=()
tool_output=""
tool_state="absent"
# probe <program> <arguments...>: run a version command. tool_state becomes absent (no such program), failed (the command failed) or ok (tool_output holds
# its first output line). It always returns 0, so a failing probe never stops the script before the message.
probe() {
  tool_output=""
  if ! command -v "$1" > /dev/null 2>&1; then
    tool_state="absent"
    return 0
  fi
  if tool_output="$("$@" 2> /dev/null)"; then
    tool_state="ok"
    tool_output="${tool_output%%$'\n'*}"
  else
    tool_state="failed"
  fi
  return 0
}
# version_order <a.b.c.d>: one number that grows with the version, or nothing for any other text. Each part is decimal (10#), so 08 is eight.
version_order() {
  local pattern='^([0-9]{1,4})\.([0-9]{1,4})\.([0-9]{1,4})\.([0-9]{1,4})$'
  if [[ "$1" =~ $pattern ]]; then
    printf '%s' "$((((10#${BASH_REMATCH[1]} * 10000 + 10#${BASH_REMATCH[2]}) * 10000 + 10#${BASH_REMATCH[3]}) * 10000 + 10#${BASH_REMATCH[4]}))"
  fi
}
# unusable <name> <requirement>: add the problem found by the last probe (absent or failed) to the list.
unusable() {
  if [[ "$tool_state" == "absent" ]]; then
    missing+=("$1 (not found)")
  else
    missing+=("$1 (its version command failed)")
  fi
}

# reported_minor: the X.Y of the last probe's "Python X.Y.Z" line, or nothing; a diagnostic shows only this, never other output.
reported_minor() {
  printf '%s\n' "$tool_output" | sed -n 's/^Python \([0-9][0-9]*\.[0-9][0-9]*\)\.[0-9][0-9]*.*/\1/p'
}
# project_python: whether the last probe printed the full banner of the project Python, "Python 3.13.<patch>" with an optional suffix such as a release
# candidate's (the form scripts/quality/python_version.py accepts).
project_banner='^Python 3\.13\.[0-9]+[^[:space:]]*$'
project_python() {
  [[ "$tool_state" == "ok" && "$tool_output" =~ $project_banner ]]
}

# The Python helper that the configured builder runs (checks, the link switch, the snapshot and restore of the public links and the report). The builder is checked before it runs the helper.
helper() {
  "$builder" -m scripts.quality.python_version "$@"
}
# environment_folder <path>: whether <path>, or any link on the way to its real path, lies in .venv, .venvs or .tools (the helper's exit 0; exit 2, a
# path the helper cannot follow, counts as inside).
environment_folder() {
  local status=0
  helper --inside "$1" 2> /dev/null || status=$?
  [[ "$status" -ne 1 ]]
}

# A linked worktree: its .git is a file that names a folder under a worktrees folder of the owner checkout.
worktree=false
if [[ -f .git && ! -L .git ]] && grep -q '^gitdir: .*/worktrees/' .git; then
  worktree=true
fi

# The one configured builder, checked before anything changes. A refusal names the setting that supplies it, never its value.
builder="${HAI_PYTHON_BUILDER:-}"
builder_source="HAI_PYTHON_BUILDER"
if [[ -z "$builder" ]]; then
  builder_source="$builder_config"
  if [[ -f "$builder_config" ]]; then
    IFS= read -r builder < "$builder_config" || true
  fi
fi
builder_fix="set the absolute path of a Python 3.13 interpreter in $builder_config or HAI_PYTHON_BUILDER"
builder_banner=""
if [[ -z "$builder" ]]; then
  missing+=("the Python builder (none is configured; $builder_fix)")
elif [[ "$builder" != /* ]]; then
  missing+=("the Python builder ($builder_source) (not an absolute path; $builder_fix)")
elif [[ ! -f "$builder" || ! -x "$builder" ]]; then
  missing+=("the Python builder ($builder_source) (not found; $builder_fix)")
else
  probe "$builder" --version
  if ! project_python; then
    found_minor="$(reported_minor)"
    missing+=("the Python builder ($builder_source) (it reports ${found_minor:+Python }${found_minor:-no readable version}, not Python 3.13; $builder_fix)")
  elif builder_banner="$(helper --check-builder 2>&1)"; then
    :
  else
    missing+=("$builder_banner")
    builder_banner=""
  fi
fi

# --native-only needs only the builder: the .venv checks below belong to the full install.
if (( $# )); then
  if [[ $# != 1 || "$1" != --native-only ]]; then
    printf 'Usage: bash scripts/install.sh [--native-only]\n' >&2
    exit 2
  fi
  if (( ${#missing[@]} )); then
    printf 'install: missing prerequisite: %s\n' "${missing[0]}" >&2
    exit 1
  fi
  "$builder" scripts/quality/install_tools.py
  exec .tools/bin/tflint --init --config .tflint.hcl
fi

# .venv is absent, a link to a folder in .venvs (this script's), another link or, in a linked worktree, any folder (both used as they are, read only), or
# something else (named and left alone).
venv_state="absent"
venv_target=""
read_only_venv() {
  venv_state="linked"
  probe "$python" --version
  if ! project_python; then
    found_minor="$(reported_minor)"
    missing+=(".venv (a link or folder whose python reports ${found_minor:+Python }${found_minor:-no readable version}, not Python 3.13; a linked worktree never builds it: run bash scripts/install.sh in the checkout that owns it)")
  fi
}
if [[ -L .venv ]]; then
  venv_target="$(readlink .venv)"
  if [[ "$worktree" != true && "$venv_target" =~ ^\.venvs/py313-[0-9a-f]{16}(-r[0-9]+)?$ ]]; then
    venv_state="ours"
  else
    read_only_venv
  fi
elif [[ -d .venv ]]; then
  if [[ "$worktree" == true ]]; then
    read_only_venv
  else
    missing+=(".venv (a folder, not a link: environments are now built in .venvs and .venv links to one; run the upgrade script, the configured builder with -m scripts.quality.upgrade_environments --apply, which moves each environment folder aside, then run bash scripts/install.sh again)")
  fi
elif [[ -e .venv ]]; then
  missing+=(".venv (not a folder or a link, so it is left as it is; move it away and run bash scripts/install.sh again)")
elif [[ "$worktree" == true ]]; then
  missing+=(".venv (missing: a linked worktree never builds it; run bash scripts/install.sh in the checkout that owns it and link .venv to its .venv)")
fi

probe git --version
if [[ "$tool_state" != "ok" ]]; then
  unusable git
else
  git_found="$(printf '%s\n' "$tool_output" | sed -n 's/^git version \([0-9][0-9]*\)\.\([0-9][0-9]*\).*/\1 \2/p')"
  read -r git_major git_minor <<< "$git_found" || true
  if [[ -z "$git_found" ]]; then
    missing+=("git (its version could not be read)")
  elif ((git_major < ${git_minimum%%.*} || (git_major == ${git_minimum%%.*} && git_minor < ${git_minimum##*.}))); then
    missing+=("Git $git_minimum or later (found $git_major.$git_minor)")
  fi
fi

probe terraform version
if [[ "$tool_state" != "ok" ]]; then
  unusable terraform
else
  # Only the full banner "Terraform v<major>.<minor>.<patch>" counts: a bare version, a prerelease or a longer or shorter version is refused. The patch is
  # decimal (10#), so 08 is eight and not a bad octal number.
  terraform_minor="${terraform_version%.*}"
  terraform_pattern='^Terraform v([0-9]+\.[0-9]+)\.([0-9]{1,4})$'
  if [[ ! "$tool_output" =~ $terraform_pattern ]] || [[ "${BASH_REMATCH[1]}" != "$terraform_minor" ]] || ((10#${BASH_REMATCH[2]} < 10#${terraform_version##*.})); then
    missing+=("terraform $terraform_version or a later $terraform_minor release (found ${tool_output#Terraform v})")
  fi
fi

probe aws --version
if [[ "$tool_state" != "ok" ]]; then
  unusable aws
elif [[ "$tool_output" != aws-cli/2.* ]]; then
  missing+=("AWS CLI v2 (found ${tool_output%% *})")
fi

probe session-manager-plugin --version
if [[ "$tool_state" != "ok" ]]; then
  unusable session-manager-plugin
else
  plugin_found="$(version_order "$tool_output")"
  if [[ -z "$plugin_found" ]] || ((plugin_found < $(version_order "$plugin_minimum"))); then
    missing+=("session-manager-plugin $plugin_minimum or later (found ${tool_output:-nothing})")
  fi
fi

probe node --version
if [[ "$tool_state" != "ok" ]]; then
  unusable node
else
  node_found="$(printf '%s\n' "$tool_output" | sed -n 's/^v\([0-9][0-9]*\)\..*/\1/p')"
  if [[ -z "$node_found" ]]; then
    missing+=("node (its version could not be read)")
  elif ((node_found < node_major)); then
    missing+=("node $node_major or later (found $node_found)")
  fi
fi

# Only macOS keeps Docker Desktop in an application folder. Only the launcher may run the Docker command (scripts/quality/docker_calls.py), so another host gets a notice.
if [[ -n "${HAI_DOCKER_APP:-}" || "$(uname -s)" == "Darwin" ]]; then
  docker_app="${HAI_DOCKER_APP:-/Applications/Docker.app}"
  [[ -d "$docker_app" ]] || missing+=("Docker Desktop (not found at $docker_app)")
else
  printf 'install: Docker is not checked on this host. Container runs need a Docker daemon that this shell can reach.\n'
fi

# Git LFS can be installed and not set up. The clone then holds a small pointer file in place of each LFS file, and uv.lock is the first one that is read.
if [[ -f uv.lock ]] && grep -q -m 1 '^version https://git-lfs' uv.lock; then
  missing+=("the Git LFS files (uv.lock is a pointer file; run git lfs install, then git lfs pull)")
fi

if ((${#missing[@]})); then
  printf 'install: missing prerequisites:\n' >&2
  printf '  %s\n' "${missing[@]}" >&2
  exit 1
fi

# Every checkout checks, a linked worktree included: its .venv and .tools lead to the owner's, whose journals stop it here, before it writes anything.
helper --check-journals .venv .tools/sqlfluff .tools/dvc .tools/import-linter .tools/check-jsonschema .tools/checkov || exit 1

run_token="$(helper --run-token)" || exit 1
export HAI_INSTALL_RUN_TOKEN="$run_token"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/hai_install.XXXXXX")"
folder=""
building=false
# On every way out: a failure first puts every public link back from the snapshot, then reconciles this run's own switch journals against the restored
# links. A folder is removed only when this run created it (its marker and journal) and no public link or alias names it. No prior generation is ever touched.
leave() {
  local status=$?
  if [[ "$status" -ne 0 ]]; then
    if [[ -f "$scratch/links.json" ]]; then
      if helper --restore "$scratch/links.json"; then
        printf 'install: failed; every public link (.venv and the links of .tools) was put back as it was\n' >&2
      else
        printf 'install: failed, and the public links could not be put back automatically: .venv and .tools hold the new links; the old folders are all still there\n' >&2
      fi
    fi
    if [[ "$worktree" != true && -n "${run_token:-}" ]]; then
      helper --rollback .tools/checkov .tools/check-jsonschema .tools/import-linter .tools/dvc .tools/sqlfluff .venv --token "$run_token" || true
    fi
    if [[ "$building" == true && -n "$folder" && -e "$repo_root/$folder" ]]; then
      helper --discard "$repo_root/$folder" --token "$run_token" || true
      if [[ ! -e "$repo_root/$folder" ]]; then
        printf 'install: .venv is left as it was; the new environment %s that this run made was removed\n' "$folder" >&2
      fi
    fi
  fi
  rm -rf "$scratch"
}
trap leave EXIT
trap 'exit 130' INT TERM
total=15
number=0

# step <name> <command...>: run one command, name it first, and stop the script with its name when it fails. Bash ignores errexit inside a command
# that is the condition of an if, so a step function returns the status of each command that can fail itself. The exit runs ``leave``.
step() {
  local name="$1"
  shift
  number=$((number + 1))
  printf 'install: step %d of %d: %s\n' "$number" "$total" "$name"
  if ! "$@"; then
    printf 'install: FAILED at step %d of %d (%s). Fix the cause and run bash scripts/install.sh again.\n' "$number" "$total" "$name" >&2
    exit 1
  fi
}

export_lock() {
  "$builder" -m scripts.quality.lock_env export host --output "$scratch/host_lock"
}
# environment_key: the first 16 hex digits of the SHA-256 of the builder's path, the banner it prints and the exported host requirements.
environment_key() {
  local digest
  digest="$({ printf 'builder %s\nversion %s\nrequirements.txt\n' "$builder" "$builder_banner" && cat "$scratch/host_lock/requirements.txt"; } | shasum -a 256)" || return 1
  printf '%s\n' "${digest:0:16}"
}
# built: whether the environment at $folder runs the project Python on an interpreter (the home of its pyvenv.cfg) outside .venv, .venvs and .tools;
# names the problem otherwise.
built() {
  local home
  probe "$repo_root/$folder/bin/python" --version
  if ! project_python; then
    found_minor="$(reported_minor)"
    printf 'install: the new .venv runs %s, not Python 3.13\n' "${found_minor:+Python }${found_minor:-no readable version}" >&2
    return 1
  fi
  home="$(sed -n 's/^home *= *//p' "$repo_root/$folder/pyvenv.cfg" 2> /dev/null)"
  if [[ -z "$home" || "$home" == *$'\n'* ]] || environment_folder "$home"; then
    printf 'install: the new .venv does not run on an interpreter outside .venv, .venvs and .tools (or names none in its pyvenv.cfg home)\n' >&2
    return 1
  fi
}
# matches_lock: whether the distributions installed in $folder equal the exported host requirements, both ways; names each difference otherwise.
matches_lock() {
  helper --installed "$repo_root/$folder" "$scratch/host_lock/requirements.txt"
}
# keep_as_it_is: use .venv as it is (read only), when it is current for this checkout's lock; refuse otherwise. A linked worktree never builds.
keep_as_it_is() {
  folder=".venv"
  if built 2> /dev/null && matches_lock 2> /dev/null; then
    printf 'install: .venv is current, and this checkout uses it as it is: nothing is built, installed, switched or removed\n'
    folder=""
    return 0
  fi
  folder=""
  printf 'install: .venv is not current for the lock of this checkout, and a linked worktree never builds, switches or removes an environment in the owner checkout; run bash scripts/install.sh in the checkout that owns it\n' >&2
  return 1
}
make_environment() {
  local base candidate number
  if [[ "$venv_state" == "linked" ]]; then
    keep_as_it_is
    return
  fi
  key="$(environment_key)" || return 1
  base=".venvs/py313-$key"
  folder="$base"
  if [[ "$venv_state" == "ours" && ( "$venv_target" == "$base" || "$venv_target" == "$base"-r[0-9]* ) && ( -e "$venv_target" || -L "$venv_target" ) ]]; then
    folder="$venv_target"
    if built 2> /dev/null && matches_lock 2> /dev/null; then
      printf 'install: .venv links to %s, which is current, so nothing is built\n' "$folder"
      folder=""
      return 0
    fi
    printf 'install: .venv links to %s, which has the current inputs but fails its checks; building a fresh folder beside it\n' "$venv_target"
  fi
  if [[ -L .venvs || ( -e .venvs && ! -d .venvs ) ]]; then
    printf 'install: .venvs is not a real folder of this checkout (a link or a file), so nothing is built in it and nothing was changed\n' >&2
    folder=""
    return 1
  fi
  mkdir -p .venvs || return 1
  candidate="$base"
  number=1
  while [[ -e "$candidate" || -L "$candidate" ]]; do
    number=$((number + 1))
    candidate="$base-r$number"
    if ((number > 9999)); then
      printf 'install: every generation name of %s is taken; nothing was changed\n' "$base" >&2
      folder=""
      return 1
    fi
  done
  folder="$candidate"
  # building is set first, so an interrupt right after the folder is made still discards it; --discard removes only a folder that this run's token created.
  building=true
  if ! helper --create-generation "$repo_root/$folder" --token "$run_token"; then
    folder=""
    return 1
  fi
  python="$repo_root/$folder/bin/python"
  printf 'install: building the environment in %s\n' "$folder"
  "$builder" -m venv "$repo_root/$folder" || return 1
  built
}
install_host_dependencies() {
  if [[ "$building" != true ]]; then
    printf 'install: no new environment, so nothing is installed\n'
    return 0
  fi
  "$python" -m pip install --no-cache-dir --require-hashes --only-binary=:all: -r "$scratch/host_lock/requirements.txt"
}
switch_environment() {
  if [[ "$building" != true ]]; then
    printf 'install: no new environment, so .venv is not switched\n'
    return 0
  fi
  built || return 1
  matches_lock || return 1
  helper --switch .venv "$folder" --token "$run_token" || return 1
  python="$environment/bin/python"
}
# pinned_tools and markdownlint write to .tools, which a linked worktree shares with the owner checkout, so there they are left to the owner.
pinned_tools() {
  if [[ "$worktree" == true ]]; then
    printf 'install: a linked worktree uses the owner checkout'"'"'s .tools, so nothing is installed here\n'
    return 0
  fi
  "$builder" scripts/quality/install_tools.py
}
install_markdownlint() {
  if [[ "$worktree" == true ]]; then
    printf 'install: a linked worktree uses the owner checkout'"'"'s .tools, so nothing is installed here\n'
    return 0
  fi
  "$python" -m scripts.quality.install_markdownlint
}
# TFLint keeps its rulesets in the home folder, so the hooks of a linked worktree find the one that the owner checkout installed.
install_tflint_ruleset() {
  if [[ "$worktree" == true ]]; then
    printf 'install: a linked worktree uses the owner checkout'"'"'s .tools, so nothing is installed here\n'
    return 0
  fi
  .tools/bin/tflint --init --config .tflint.hcl
}
fetch_dbt_archive() {
  "$python" -m scripts.lakehouse.dbt_package_archive verify > /dev/null 2>&1 || "$python" -m scripts.lakehouse.dbt_package_archive fetch
}
# install_hooks: pre-commit's store is in .tools of an owner checkout and in .pre_commit_cache of a linked worktree, whose .tools links to the owner's. The
# helper resolves the folder to its real path first: one that leaves this checkout (through a link) is refused and nothing is written.
install_hooks() {
  local cache="$repo_root/.tools/pre_commit_cache"
  if [[ "$worktree" == true ]]; then
    cache="$repo_root/.pre_commit_cache"
  fi
  if ! helper --contained "$cache"; then
    printf 'install: the pre-commit cache must be a folder of unshared files inside this checkout, resolved through every link; it is not\n' >&2
    return 1
  fi
  PRE_COMMIT_HOME="$cache" "$python" -m pre_commit install
}
make_env_file() {
  [[ -e .env || -L .env ]] || cp .env.example .env
}

if [[ "$worktree" != true ]]; then
  helper --snapshot "$scratch/links.json" || exit 1
fi
step "pinned tools (install_tools)" pinned_tools
step "host lock export" export_lock
step "virtual environment" make_environment
step "pip install" install_host_dependencies
step "pip check" "$python" -m pip check
step "switch .venv to the new environment" switch_environment
step "install_markdownlint" install_markdownlint
step "dbt package archive" fetch_dbt_archive
step "install_sqlfluff" "$python" -m scripts.quality.install_sqlfluff
step "install_dvc" "$python" -m scripts.quality.install_dvc
step "install_lint_tools" "$python" -m scripts.quality.install_lint_tools
step "TFLint AWS ruleset" install_tflint_ruleset
step "pre-commit hooks" install_hooks
step ".env file" make_env_file
step "push gate (pre_push install-shim)" "$python" -m scripts.quality.pre_push install-shim

# The whole run has succeeded. Nothing is removed: the report lists what .venvs and .tools hold and which generation folders no link reaches (a linked
# worktree checks the shared environments read only instead).
if [[ "$worktree" == true ]]; then
  printf 'install: checking the shared environments and tools, read only\n'
  "$python" -m scripts.quality.check_tools || {
    printf 'install: FAILED the read-only check of the shared environments and tools. Fix the cause and run bash scripts/install.sh again.\n' >&2
    exit 1
  }
else
  helper --confirm .tools/checkov .tools/check-jsonschema .tools/import-linter .tools/dvc .tools/sqlfluff .venv --token "$run_token"
  printf 'install: listing the environment folders (nothing is removed)\n'
  helper --report
fi

printf 'install: done. Fill every value in .env (Git ignores it); .env.example lists the settings.\n'
