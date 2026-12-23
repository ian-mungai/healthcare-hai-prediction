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
# - turning registry on leaves repositories on AES256 or sets KMS without kms_key (the AWS-managed key);
# - turning registry on reads a key other than var.data_key_arn or changes scan_on_push, immutability, force_delete or lifecycle rules;
# - turning another service on (such as volumes or logs) changes ECR encryption while registry is off;
# - enabling registry without data_key_arn silently falls back to the AWS-managed ECR KMS key;
# - registry.tf keeps obsolete CKV_AWS_136 or AWS-0033 skips.

run "registry_off_keeps_existing_repository_configuration" {
  command = plan

  variables {
    data_key_arn = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = alltrue([
      for name, repository in aws_ecr_repository.image :
      length(repository.encryption_configuration) == 0 &&
      repository.image_tag_mutability == "IMMUTABLE" &&
      one(repository.image_scanning_configuration).scan_on_push &&
      !repository.force_delete
    ])
    error_message = "With registry off, every ECR repository keeps default AES256 (no KMS block), immutability, scan_on_push and force_delete=false."
  }
}

run "other_platform_service_leaves_registry_unkeyed" {
  command = plan

  variables {
    data_key_services = ["volumes"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = alltrue([
      for name, repository in aws_ecr_repository.image :
      length(repository.encryption_configuration) == 0
    ])
    error_message = "Selecting another platform service must leave every ECR repository off the project KMS key."
  }
}

run "registry_on_names_the_recorded_data_key_and_keeps_scan_and_lifecycle" {
  command = plan

  variables {
    data_key_services = ["registry"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition = (
      length(aws_ecr_repository.image) == 25 &&
      alltrue([
        for name, repository in aws_ecr_repository.image :
        length(repository.encryption_configuration) == 1 &&
        one(repository.encryption_configuration).encryption_type == "KMS" &&
        one(repository.encryption_configuration).kms_key == var.data_key_arn &&
        repository.image_tag_mutability == "IMMUTABLE" &&
        one(repository.image_scanning_configuration).scan_on_push &&
        !repository.force_delete
      ])
    )
    error_message = "With registry on, all 25 ECR repositories set KMS with var.data_key_arn and keep immutability, scan_on_push and force_delete=false."
  }

  assert {
    condition = (
      length(aws_ecr_lifecycle_policy.image) == 25 &&
      alltrue([
        for policy in aws_ecr_lifecycle_policy.image :
        length(jsondecode(policy.policy).rules) == 2 &&
        jsondecode(policy.policy).rules[0].selection.tagStatus == "untagged" &&
        jsondecode(policy.policy).rules[0].selection.countNumber == 1 &&
        jsondecode(policy.policy).rules[1].selection.tagStatus == "any" &&
        jsondecode(policy.policy).rules[1].selection.countType == "imageCountMoreThan" &&
        jsondecode(policy.policy).rules[1].selection.countNumber == 5
      ])
    )
    error_message = "With registry on, every repository keeps both lifecycle rules unchanged."
  }
}

run "registry_follows_the_supplied_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["registry"]
    data_key_arn      = "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition = alltrue([
      for name, repository in aws_ecr_repository.image :
      one(repository.encryption_configuration).encryption_type == "KMS" &&
      one(repository.encryption_configuration).kms_key == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
    ])
    error_message = "Every ECR repository must read var.data_key_arn directly."
  }
}

run "reject_registry_without_data_key_arn" {
  command = plan

  variables {
    data_key_services = ["registry"]
    data_key_arn      = null
  }

  expect_failures = [aws_ecr_repository.image]
}
