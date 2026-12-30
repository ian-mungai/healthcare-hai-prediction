#!/usr/bin/env bash
# The lakehouse_silver check group of scripts/run_ci.sh. The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

lakehouse_silver() {
  # The silver suites must match the kept-model contract, the moved checks and the baselines they are generated from.
  timed "lakehouse_silver: suite check" "$python_bin" -m scripts.lakehouse.run_silver_e2e --check-suites
  # No model or test may be disabled by a ref to a missing model: dbt then skips the check with a warning and no failure.
  timed "lakehouse_silver: dbt disabled nodes" "$python_bin" -m scripts.lakehouse.dbt_disabled_nodes
  timed "lakehouse_silver: dbt disabled nodes cases" "$python_bin" -m scripts.lakehouse.run_dbt_disabled_nodes_e2e
  # The bronze job refuses a loaded table that lacks a column a silver model reads, from config/lakehouse/bronze_consumer_columns.json. That file is derived from the
  # compiled models, so it is checked here, in the group that every model, macro, seed, test and project-file change selects (a staging-only or intermediate-only
  # change selects this group but not lakehouse_bronze): it fails on a drift, on a staged table with no declaration and on a gold model that reads staging.
  timed "lakehouse_silver: bronze consumer columns" "$python_bin" -m scripts.lakehouse.bronze_consumer_columns
  # The column classification map lists each person-treated source column, its dbt readers and its published carriers, and forbids pseudonym outputs in any publish contract.
  timed "lakehouse_silver: column classification" "$python_bin" -m scripts.lakehouse.column_classification
  timed "lakehouse_silver: column classification E2E" "$python_bin" -m scripts.lakehouse.run_column_classification_e2e
  # The bounded dbt profiles against a real spill and a second cursor, with the pinned adapter from .tools/sqlfluff (DuckDB and dbt are not in .venv).
  timed "lakehouse_silver: DuckDB spill cases" "$repo_root/.tools/sqlfluff/bin/python" -m scripts.lakehouse.run_duckdb_spill_cases
  # A real silver layer build, with the selection that the build step passes, must keep its build marker: validation reads it first.
  timed "lakehouse_silver: build marker cases" "$repo_root/.tools/sqlfluff/bin/python" -m scripts.lakehouse.run_build_marker_cases
  # Whole-layer silver carry: the carry decision and its records, the carry step of silver_publish on a stand-in catalog, and gold's pin of a carried run.
  timed "lakehouse_silver: silver carry cases" "$python_bin" -m scripts.lakehouse.run_silver_carry_cases
}
