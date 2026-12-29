#!/usr/bin/env bash
# The configuration_pytest_checks check group of scripts/run_ci.sh: the pytest run with coverage without the ingestion registry tests (the registry_checks group), the policy tests (configuration_pytest_policy), the IAM and role boundary tests (configuration_pytest_iam), the data key, ingestion scope, KMS and manifest tests (configuration_pytest_data) and the glossary tests (configuration_pytest_glossary), so no hosted job passes the 45 minute target and each test runs once. The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

configuration_pytest_checks() {
  # The pytest groups run side by side in local CI, so each has its own coverage data and none writes the shared cache folder.
  export COVERAGE_FILE="$scratch/configuration_pytest_checks.coverage"
  timed "configuration_pytest_checks: pytest with coverage" "$python_bin" -m pytest --cov=scripts.infrastructure --cov-report=term-missing -q -p no:cacheprovider --ignore-glob="tests/test_ingestion_registry*.py" --ignore-glob="tests/test_data_*.py" --ignore-glob="tests/test_ingestion_s*.py" --ignore-glob="tests/test_kms_*.py" --ignore-glob="tests/test_manifest_*.py" --ignore-glob="tests/test_policy_*.py" --ignore-glob="tests/test_iam_*.py" --ignore-glob="tests/test_role_boundary_*.py" --ignore-glob="tests/test_layer_*.py" --ignore-glob="tests/test_glossary_*.py"
}
