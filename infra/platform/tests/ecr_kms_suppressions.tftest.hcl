mock_provider "aws" {
  override_during = plan

  mock_data "aws_autoscaling_group" {
    defaults = {
      arn = "arn:aws:autoscaling:eu-west-1:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev"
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

variables {
  aws_profile         = "example_project_dev"
  environment         = "dev"
  aws_region          = "eu-west-1"
  expected_account_id = "111111111111"
  project_name        = "example_project"
}

run "no_ecr_encryption_skips_remain" {
  command = plan

  assert {
    condition = (
      !strcontains(file("${path.module}/registry.tf"), "CKV_AWS_136") &&
      !strcontains(file("${path.module}/registry.tf"), "AWS-0033")
    )
    error_message = "registry.tf must not retain obsolete CKV_AWS_136 or AWS-0033 skips."
  }
}
