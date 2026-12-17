#!/usr/bin/env bash
# The headroom report of the CI Headroom Report job of .github/workflows/ci.yml. It is not a gating job: CI Checks does not need it. It reads one line per job of the run (name,
# started_at and completed_at, separated by tabs, from gh api .../actions/runs/<run>/jobs?filter=latest) and the limits of config/quality/job_durations.json (HEADROOM_LIMITS), and
# it fails and names each job of the run that has no entry in the limits, and each leg that used over 80% of its timeout, is missing from the listing, is listed more than once, has no start
# or finish time or has no timeout limit. Both directions of membership are checked first: every listed job has an entry and every entry is listed.
# The time is the whole job, from the jobs API, so setup and post-steps such as cache saves count. The job CI Headroom Report itself is left out: it is still running.
# HEADROOM_JOBS_FILE names a file to read instead of standard input (for the cases of .github/scripts/workflow_input_cases.sh).
set -euo pipefail
export LC_ALL=C

input="${HEADROOM_JOBS_FILE:-/dev/stdin}"
limits="${HEADROOM_LIMITS:-config/quality/job_durations.json}"
self="CI Headroom Report"

listing="$(jq -R -s '[split("\n")[] | select(length > 0) | split("\t") | {name: .[0], started: (.[1] // ""), completed: (.[2] // "")}]' "$input")"
report="$(jq -r --argjson run "$listing" --arg self "$self" '
  (. as $table | ($table.jobs | map(.job)) as $known | $run[] | select(.name != $self and (.name as $name | $known | index($name) | not)) | "FAIL  \(.name): in the jobs of this run, but not in the limits"),
  (.jobs[] | select(.job != $self) | . as $leg
  | ($run | map(select(.name == $leg.job))) as $found
  | if (($leg.timeout_minutes | type) != "number") or $leg.timeout_minutes <= 0 then "FAIL  \($leg.job): has no timeout limit"
    elif ($found | length) == 0 then "FAIL  \($leg.job): not in the jobs of this run"
    elif ($found | length) > 1 then "FAIL  \($leg.job): listed more than once"
    elif ($found[0].started == "" or $found[0].completed == "") then "FAIL  \($leg.job): no start or finish time"
    else
      (($found[0].completed | fromdateiso8601) - ($found[0].started | fromdateiso8601)) as $used
      | ($leg.timeout_minutes * 60) as $limit
      | (($used * 100 / $limit) | floor) as $percent
      | if $used * 10 > $limit * 8 then "FAIL  \($leg.job): used \($percent)% of its \($leg.timeout_minutes) minute timeout"
        else "ok    \($leg.job): used \($percent)% of its \($leg.timeout_minutes) minute timeout" end
    end)
' "$limits")"

checked="$(grep -c . <<<"$report" || true)"
failed="$(grep '^FAIL' <<<"$report" | sed 's/^FAIL  /  /' || true)"
if [[ -n "$failed" ]]; then
  {
    echo "These legs of this run have no headroom, so the report fails (it is not a gating job):"
    echo "$failed"
  } | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
  exit 1
fi
echo "All $checked legs of this run used at most 80% of their timeout." | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
