#!/usr/bin/env bash
# The configuration_pytest_policy check group of scripts/run_ci.sh: the pytest run with coverage of the policy, IAM and role boundary tests, split from configuration_pytest_checks so the groups run side by side (each test once). The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

configuration_pytest_policy() {
  # The pytest groups run side by side in local CI, so each has its own coverage data and none writes the shared cache folder.
  export COVERAGE_FILE="$scratch/configuration_pytest_policy.coverage"
  timed "configuration_pytest_policy: policy tests with coverage" "$python_bin" -m pytest --cov=scripts.infrastructure --cov-report=term-missing -q -p no:cacheprovider tests/test_policy_*.py tests/test_iam_*.py tests/test_role_boundary_*.py
}
