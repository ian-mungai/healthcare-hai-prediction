locals {
  logs_keyed   = contains(var.data_key_services, "logs")
  alerts_keyed = contains(var.data_key_services, "alerts")
}

# Seven-day retention keeps logs within the CloudWatch free allowance (owner-accepted budget design).
resource "aws_cloudwatch_log_group" "platform" {
  #checkov:skip=CKV_AWS_338:Seven-day retention is the owner-accepted budget design; logs are not the record of any result.
  for_each = local.log_groups

  name              = format(local.name, each.key)
  retention_in_days = var.log_retention_days
  kms_key_id        = local.logs_keyed ? var.data_key_arn : null

  lifecycle {
    precondition {
      condition     = !local.logs_keyed || var.data_key_arn != null
      error_message = "Selecting logs in data_key_services requires data_key_arn."
    }
  }
}

# The run-failure alerts topic. The budget has its own topic, which the IAM stack owns.
resource "aws_sns_topic" "alerts" {
  name              = format(local.name, "alerts")
  kms_master_key_id = local.alerts_keyed ? var.data_key_arn : null

  lifecycle {
    precondition {
      condition     = !local.alerts_keyed || var.data_key_arn != null
      error_message = "Selecting alerts in data_key_services requires data_key_arn."
    }
  }
}
