#!/usr/bin/env bash
# The configuration_owner_checks check group of scripts/run_ci.sh: the owner scripts E2E without the two moves, split from configuration_host_checks so the groups run side by side (the same checks, each once). The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

configuration_owner_checks() {
  timed "configuration_owner_checks: owner scripts E2E" "$python_bin" -m scripts.infrastructure.run_owner_scripts_e2e --part scripts --out "$quality_output/owner_scripts"
}
