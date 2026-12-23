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
# - turning volumes on omits kms_key_id on either volume, ignores the snapshot, or reads a key other than var.data_key_arn;
# - turning another service on (such as logs) changes the EBS volumes while volumes is off;
# - enabling volumes without data_key_arn silently falls back to the AWS-managed key;
# - supplying a snapshot while volumes is off is accepted instead of refused;
# - aws_ebs_volume.data lacks prevent_destroy or keeps obsolete CKV_AWS_189 / AWS-0027 skips.

run "volumes_off_keeps_existing_volume_configuration" {
  command = plan

  variables {
    data_key_arn = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      aws_ebs_volume.data.encrypted &&
      aws_ebs_volume.data.kms_key_id == "" &&
      aws_ebs_volume.data.snapshot_id == "" &&
      aws_ebs_volume.scratch.encrypted &&
      aws_ebs_volume.scratch.kms_key_id == ""
    )
    error_message = "With volumes off, both EBS volumes stay encrypted without a customer-managed key or snapshot."
  }
}

run "other_platform_service_leaves_volumes_unkeyed" {
  command = plan

  variables {
    data_key_services = ["logs"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      aws_ebs_volume.data.kms_key_id == "" &&
      aws_ebs_volume.data.snapshot_id == "" &&
      aws_ebs_volume.scratch.kms_key_id == ""
    )
    error_message = "Selecting another platform service must leave both EBS volumes without a customer-managed key."
  }
}

run "volumes_on_creates_keyed_data_from_snapshot_and_keyed_scratch" {
  command = plan

  variables {
    data_key_services       = ["volumes"]
    data_key_arn            = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
    data_volume_snapshot_id = "snap-0123456789abcdef0"
  }

  assert {
    condition = (
      aws_ebs_volume.data.encrypted &&
      aws_ebs_volume.data.kms_key_id == var.data_key_arn &&
      aws_ebs_volume.data.snapshot_id == "snap-0123456789abcdef0" &&
      aws_ebs_volume.data.tags["Name"] == "example_project_host_data_dev" &&
      aws_ebs_volume.data.tags["Project"] == "example_project" &&
      aws_ebs_volume.scratch.encrypted &&
      aws_ebs_volume.scratch.kms_key_id == var.data_key_arn &&
      aws_ebs_volume.scratch.tags["Name"] == "example_project_host_scratch_dev" &&
      aws_ebs_volume.scratch.tags["Project"] == "example_project"
    )
    error_message = "With volumes on, the data volume is created from the snapshot under var.data_key_arn and the scratch volume names var.data_key_arn."
  }
}

run "volumes_follow_the_supplied_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["volumes"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition = (
      aws_ebs_volume.data.kms_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555" &&
      aws_ebs_volume.data.snapshot_id == "" &&
      aws_ebs_volume.scratch.kms_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
    )
    error_message = "Both volumes must read var.data_key_arn directly and allow a fresh keyed deployment with no snapshot."
  }
}

run "reject_volumes_without_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["volumes"]
    data_key_arn      = null
  }

  expect_failures = [aws_ebs_volume.data, aws_ebs_volume.scratch]
}

run "reject_snapshot_when_volumes_is_off" {
  command = plan

  variables {
    data_key_services       = []
    data_volume_snapshot_id = "snap-0123456789abcdef0"
  }

  expect_failures = [aws_ebs_volume.data]
}

run "reject_alias_as_data_key_arn" {
  command = plan

  variables {
    data_key_arn = "arn:aws:kms:eu-west-1:111111111111:alias/example_project_data_dev"
  }

  expect_failures = [var.data_key_arn]
}

run "reject_other_region_as_data_key_arn" {
  command = plan

  variables {
    data_key_arn = "arn:aws:kms:us-east-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  expect_failures = [var.data_key_arn]
}

run "reject_malformed_snapshot_id" {
  command = plan

  variables {
    data_volume_snapshot_id = "vol-0123456789abcdef0"
  }

  expect_failures = [var.data_volume_snapshot_id]
}

run "data_volume_keeps_prevent_destroy_and_no_volume_skips_remain" {
  command = plan

  assert {
    condition = (
      can(regex("\\blifecycle \\{\\s*prevent_destroy\\s*=\\s*true\\n", split("\n}\n", split("resource \"aws_ebs_volume\" \"data\" {\n", file("${path.module}/compute.tf"))[1])[0])) &&
      !strcontains(file("${path.module}/compute.tf"), "CKV_AWS_189") &&
      !strcontains(file("${path.module}/compute.tf"), "AWS-0027")
    )
    error_message = "aws_ebs_volume.data must carry prevent_destroy and compute.tf must not retain CKV_AWS_189 or AWS-0027 skips."
  }
}
