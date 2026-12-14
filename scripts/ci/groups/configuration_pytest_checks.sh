#!/usr/bin/env bash
# The configuration_pytest_checks check group of scripts/run_ci.sh: the pytest run with coverage (without the ingestion registry tests, which are the registry_checks group), split from configuration_policy_checks because the policy E2E and the pytest run together passed the 45 minute target of a hosted job (the same command, once). The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

configuration_pytest_checks() {
  timed "configuration_pytest_checks: pytest with coverage" "$python_bin" -m pytest --cov=scripts.infrastructure --cov-report=term-missing -q --ignore-glob="tests/test_ingestion_registry*.py"
}
