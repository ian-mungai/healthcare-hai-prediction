mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["eu-west-1c", "eu-west-1b", "eu-west-1-example-1a", "eu-west-1a"]
    }
  }

  mock_resource "aws_sns_topic" {
    defaults = {
      arn = "arn:aws:sns:eu-west-1:111111111111:example_project_budget_alerts_dev"
    }
  }

  mock_resource "aws_autoscaling_group" {
    defaults = {
      arn = "arn:aws:autoscaling:eu-west-1:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev"
    }
  }
}

override_resource {
  target          = aws_launch_template.host
  override_during = plan
  values = {
    id             = "lt-0123456789abcdef0"
    latest_version = 1
  }
}

override_resource {
  target          = aws_iam_instance_profile.ecs_host
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:instance-profile/example_project_ecs_host_dev"
  }
}

override_resource {
  target          = aws_vpc.platform
  override_during = plan
  values = {
    id = "vpc-0123456789abcdef0"
  }
}

override_resource {
  target          = aws_security_group.host
  override_during = plan
  values = {
    id = "sg-0000000000000host0"
  }
}

override_resource {
  target          = aws_internet_gateway.platform
  override_during = plan
  values = {
    id = "igw-0123456789abcdef0"
  }
}

override_resource {
  target          = aws_subnet.public
  override_during = plan
  values = {
    id = "subnet-0123456789abcdef0"
  }
}

override_resource {
  target          = aws_iam_role.task_execution
  override_during = plan
  values          = { id = "example_project_task_execution_dev" }
}

variables {
  aws_profile                = "example_project_dev"
  environment                = "dev"
  admin_profile              = "example_admin"
  aws_region                 = "eu-west-1"
  expected_account_id        = "111111111111"
  github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  data_bucket_name           = "example-project-ci-bucket"
  project_name               = "example_project"
  owner_ip_cidrs             = ["192.0.2.10/32"]
  host_ingress_ports         = [8443]
  data_bucket_kms_key_arn    = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
}

# Failure modes pinned before the change:
# - the budget alerts topic names a KMS key while budget_alerts is off or only host_root is on;
# - turning budget_alerts on leaves aws_sns_topic.budget_alerts unkeyed, names an alias or another key, or alters topic policy or budget notifications;
# - enabling budget_alerts without data_bucket_kms_key_arn silently leaves the topic unkeyed instead of failing the plan;
# - the platform switch ("alerts") is accepted on infra/iam or keys aws_sns_topic.budget_alerts;
# - budget.tf retains obsolete CKV_AWS_26, AWS-0095 or the stale cost comment.

run "budget_alerts_off_leaves_budget_topic_unkeyed" {
  command = plan

  assert {
    condition = (
      aws_sns_topic.budget_alerts.kms_master_key_id == null &&
      aws_sns_topic.budget_alerts.name == "example_project_budget_alerts_dev" &&
      output.budget.alerts_topic == aws_sns_topic.budget_alerts.arn
    )
    error_message = "With budget_alerts off, aws_sns_topic.budget_alerts stays unkeyed with its existing name and output ARN."
  }
}

run "host_root_only_leaves_budget_topic_unkeyed" {
  command = plan

  variables {
    data_key_services = ["host_root"]
  }

  assert {
    condition     = aws_sns_topic.budget_alerts.kms_master_key_id == null
    error_message = "Selecting host_root alone must leave aws_sns_topic.budget_alerts unkeyed."
  }
}

run "budget_alerts_on_names_recorded_data_key_and_keeps_policy_and_budget" {
  command = plan

  variables {
    data_key_services = ["budget_alerts"]
  }

  assert {
    condition = (
      aws_sns_topic.budget_alerts.kms_master_key_id == var.data_bucket_kms_key_arn &&
      !strcontains(aws_sns_topic.budget_alerts.kms_master_key_id, ":alias/") &&
      aws_sns_topic.budget_alerts.name == "example_project_budget_alerts_dev" &&
      output.budget.alerts_topic == aws_sns_topic.budget_alerts.arn &&
      jsondecode(aws_sns_topic_policy.budget_alerts.policy).Statement[0].Principal == { Service = "budgets.amazonaws.com" } &&
      jsondecode(aws_sns_topic_policy.budget_alerts.policy).Statement[0].Condition.StringEquals["aws:SourceAccount"] == "111111111111" &&
      alltrue([
        for notification in aws_budgets_budget.platform.notification :
        notification.subscriber_sns_topic_arns == toset([aws_sns_topic.budget_alerts.arn])
      ]) &&
      alltrue([
        for device in aws_launch_template.host.block_device_mappings :
        one(device.ebs).kms_key_id == null
      ])
    )
    error_message = "With budget_alerts on, aws_sns_topic.budget_alerts names var.data_bucket_kms_key_arn (not an alias) and keeps its policy and budget intact while host_root stays unkeyed."
  }
}

run "budget_alerts_follows_supplied_data_bucket_kms_key_arn" {
  command = plan

  variables {
    data_key_services       = ["budget_alerts"]
    data_bucket_kms_key_arn = "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition     = aws_sns_topic.budget_alerts.kms_master_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
    error_message = "aws_sns_topic.budget_alerts must read var.data_bucket_kms_key_arn directly, never a literal key or alias."
  }
}

run "reject_platform_switch_on_iam_stack" {
  command = plan

  variables {
    data_key_services = ["alerts"]
  }

  expect_failures = [var.data_key_services]
}

run "reject_alias_as_data_bucket_kms_key_arn" {
  command = plan

  variables {
    data_key_services       = ["budget_alerts"]
    data_bucket_kms_key_arn = "arn:aws:kms:eu-west-1:111111111111:alias/example_project_data_dev"
  }

  expect_failures = [var.data_bucket_kms_key_arn]
}

run "no_budget_topic_encryption_skips_or_stale_comment_remain" {
  command = plan

  assert {
    condition = (
      !strcontains(file("${path.module}/budget.tf"), "CKV_AWS_26") &&
      !strcontains(file("${path.module}/budget.tf"), "AWS-0095") &&
      !strcontains(file("${path.module}/budget.tf"), "a customer-managed key adds cost")
    )
    error_message = "budget.tf must remove obsolete CKV_AWS_26 and AWS-0095 skips and the stale customer-managed key cost comment."
  }
}

run "reject_budget_alerts_without_data_bucket_kms_key_arn" {
  command = plan

  variables {
    data_key_services       = ["budget_alerts"]
    data_bucket_kms_key_arn = null
  }

  expect_failures = [output.data_key_gaps]
}
