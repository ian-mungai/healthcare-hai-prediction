mock_provider "aws" {
  override_during = plan

  mock_data "aws_vpc" {
    defaults = {
      id         = "vpc-0123456789abcdef0"
      cidr_block = "10.40.0.0/16"
    }
  }

  mock_data "aws_subnet" {
    defaults = {
      id                = "subnet-0123456789abcdef0"
      availability_zone = "eu-west-1a"
    }
  }

  mock_data "aws_security_group" {
    defaults = {
      id = "sg-0000000000000host0"
    }
  }

  mock_data "aws_autoscaling_group" {
    defaults = {
      arn = "arn:aws:autoscaling:eu-west-1:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev"
    }
  }

  mock_resource "aws_ebs_volume" {
    defaults = {
      id          = "vol-0123456789abcdef0"
      kms_key_id  = ""
      snapshot_id = ""
    }
  }

  mock_resource "aws_eip" {
    defaults = {
      allocation_id = "eipalloc-0123456789abcdef0"
    }
  }

  mock_resource "aws_sns_topic" {
    defaults = {
      arn = "arn:aws:sns:eu-west-1:111111111111:example_project_alerts_dev"
    }
  }

  mock_resource "aws_ecs_cluster" {
    defaults = {
      arn = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev"
    }
  }
}

override_data {
  target          = data.aws_subnet.public["1"]
  override_during = plan
  values = {
    id                = "subnet-0fedcba9876543210"
    availability_zone = "eu-west-1b"
  }
}

override_data {
  target          = data.aws_network_interface.host_address
  override_during = plan
  values = {
    id         = "eni-0123456789abcdef0"
    private_ip = "10.40.0.20"
  }
}

variables {
  aws_profile         = "example_project_dev"
  environment         = "dev"
  aws_region          = "eu-west-1"
  expected_account_id = "111111111111"
  project_name        = "example_project"
}

# Failure modes pinned before the change:
# - turning logs on leaves any log group unkeyed, names an alias or another key, changes retention or tags, or keys the alerts topic;
# - turning alerts on leaves aws_sns_topic.alerts unkeyed, names an alias or another key, changes its name or output, or keys log groups;
# - turning other platform services on (volumes, registry) keys log groups or alerts while logs and alerts are off;
# - enabling logs or alerts without data_key_arn silently leaves resources unkeyed instead of failing the plan;
# - monitoring.tf keeps obsolete CKV_AWS_158, AWS-0017, CKV_AWS_26 or AWS-0095 skips.

run "switches_off_keeps_existing_log_groups_and_alerts_topic" {
  command = plan

  variables {
    data_key_arn = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      length(aws_cloudwatch_log_group.platform) == 8 &&
      alltrue([
        for name, group in aws_cloudwatch_log_group.platform :
        group.kms_key_id == null &&
        group.retention_in_days == 7 &&
        group.tags == null
      ]) &&
      aws_sns_topic.alerts.kms_master_key_id == null &&
      aws_sns_topic.alerts.name == "example_project_alerts_dev" &&
      output.alerts_topic_arn == aws_sns_topic.alerts.arn
    )
    error_message = "With logs and alerts off, every log group and the alerts topic stay unkeyed with existing retention, tags and ARN."
  }
}

run "other_platform_services_leave_logs_and_alerts_unkeyed" {
  command = plan

  variables {
    data_key_services = ["volumes", "registry"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      alltrue([for name, group in aws_cloudwatch_log_group.platform : group.kms_key_id == null]) &&
      aws_sns_topic.alerts.kms_master_key_id == null
    )
    error_message = "Selecting volumes or registry must leave all log groups and the alerts topic off the project KMS key."
  }
}

run "logs_on_names_recorded_data_key_and_leaves_alerts_unkeyed" {
  command = plan

  variables {
    data_key_services = ["logs"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      toset(keys(aws_cloudwatch_log_group.platform)) == toset(["airflow", "jobs", "openmetadata", "mlflow", "monitoring", "polaris", "postgres", "redis"]) &&
      alltrue([
        for name, group in aws_cloudwatch_log_group.platform :
        group.kms_key_id == var.data_key_arn &&
        !strcontains(group.kms_key_id, ":alias/") &&
        group.retention_in_days == 7 &&
        group.tags == null
      ]) &&
      aws_sns_topic.alerts.kms_master_key_id == null
    )
    error_message = "With logs on, all eight log groups name var.data_key_arn (not an alias) and keep retention and tags, while alerts stays unkeyed."
  }
}

run "alerts_on_names_recorded_data_key_and_leaves_logs_unkeyed" {
  command = plan

  variables {
    data_key_services = ["alerts"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      aws_sns_topic.alerts.kms_master_key_id == var.data_key_arn &&
      !strcontains(aws_sns_topic.alerts.kms_master_key_id, ":alias/") &&
      aws_sns_topic.alerts.name == "example_project_alerts_dev" &&
      output.alerts_topic_arn == aws_sns_topic.alerts.arn &&
      alltrue([for name, group in aws_cloudwatch_log_group.platform : group.kms_key_id == null])
    )
    error_message = "With alerts on, aws_sns_topic.alerts names var.data_key_arn (not an alias) and keeps its name and output, while log groups stay unkeyed."
  }
}

run "logs_and_alerts_follow_supplied_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["logs", "alerts"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition = (
      alltrue([
        for name, group in aws_cloudwatch_log_group.platform :
        group.kms_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
      ]) &&
      aws_sns_topic.alerts.kms_master_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
    )
    error_message = "Every log group and the alerts topic must read var.data_key_arn directly, never a literal key or alias."
  }
}

run "monitoring_disabled_keys_remaining_seven_log_groups" {
  command = plan

  variables {
    monitoring_enabled = false
    data_key_services  = ["logs"]
    data_key_arn       = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      length(aws_cloudwatch_log_group.platform) == 7 &&
      alltrue([for name, group in aws_cloudwatch_log_group.platform : group.kms_key_id == var.data_key_arn])
    )
    error_message = "With monitoring disabled and logs on, all seven remaining log groups name var.data_key_arn."
  }
}

run "no_monitoring_encryption_skips_remain" {
  command = plan

  assert {
    condition = (
      !strcontains(file("${path.module}/monitoring.tf"), "CKV_AWS_158") &&
      !strcontains(file("${path.module}/monitoring.tf"), "AWS-0017") &&
      !strcontains(file("${path.module}/monitoring.tf"), "CKV_AWS_26") &&
      !strcontains(file("${path.module}/monitoring.tf"), "AWS-0095") &&
      strcontains(file("${path.module}/monitoring.tf"), "CKV_AWS_338")
    )
    error_message = "monitoring.tf must remove obsolete encryption skips (CKV_AWS_158, AWS-0017, CKV_AWS_26, AWS-0095) while keeping CKV_AWS_338."
  }
}

run "reject_logs_and_alerts_without_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["logs", "alerts"]
    data_key_arn      = null
  }

  expect_failures = [aws_cloudwatch_log_group.platform, aws_sns_topic.alerts]
}
