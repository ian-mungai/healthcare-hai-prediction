#!/usr/bin/env bash
# Alert email at bootstrap, step 8 of 11: Plan the alerts root (project profile).
# Nothing in this step has run against AWS. Run it from any folder of the main checkout. It runs one call of the helper scripts.infrastructure.alert_email,
# which reads .env and the Terraform outputs, checks every result, stops at the first failed or unexpected read or argument and prints status words only
# (<subject>: <status>). Exit code 0 means the step is done, 1 means it stopped and 3 means a subscription is still pending. The identity and exit status of
# every command (never their output) go to the ignored file plans/alert_email/last_run.log.
# The first plan adds one aws_sns_topic_subscription.email for the budget alerts topic and, when run_alert_email in infra/alerts/variables.tf is on, one for the
# alerts topic of failed runs. After run_alert_email is turned off, the plan removes the one for the alerts topic ("removal planned"). The helper stops on any
# other change, on any replace and on a removal of the budget subscription.
set -euo pipefail
trap 'echo "step: stopped"' ERR
cd "$(dirname "$0")/../../.."
.venv/bin/python -m scripts.infrastructure.alert_email plan alerts
