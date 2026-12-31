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
# - the launch template root volume names the project KMS key while host_root is off or only budget_alerts is on;
# - the launch template root volume omits kms_key_id or reads another key when host_root is on;
# - enabling host_root without data_bucket_kms_key_arn silently falls back to the AWS-managed key instead of failing the plan.

run "host_root_off_leaves_root_volume_without_custom_key" {
  command = plan

  assert {
    condition = alltrue([
      for device in aws_launch_template.host.block_device_mappings :
      device.device_name == "/dev/xvda" &&
      one(device.ebs).encrypted == "true" &&
      one(device.ebs).kms_key_id == null &&
      one(device.ebs).volume_size == 80 &&
      one(device.ebs).volume_type == "gp3" &&
      one(device.ebs).delete_on_termination == "true"
    ])
    error_message = "With host_root off, the launch template root volume stays encrypted with no customer-managed key."
  }
}

run "other_iam_service_switch_leaves_host_root_unkeyed" {
  command = plan

  variables {
    data_key_services = ["budget_alerts"]
  }

  assert {
    condition = alltrue([
      for device in aws_launch_template.host.block_device_mappings :
      one(device.ebs).encrypted == "true" && one(device.ebs).kms_key_id == null
    ])
    error_message = "Selecting budget_alerts alone must not name a KMS key on the host root volume."
  }
}

run "host_root_on_names_the_recorded_data_key" {
  command = plan

  variables {
    data_key_services = ["host_root"]
  }

  assert {
    condition = alltrue([
      for device in aws_launch_template.host.block_device_mappings :
      device.device_name == "/dev/xvda" &&
      one(device.ebs).encrypted == "true" &&
      one(device.ebs).kms_key_id == var.data_bucket_kms_key_arn &&
      one(device.ebs).volume_size == 80 &&
      one(device.ebs).volume_type == "gp3" &&
      one(device.ebs).delete_on_termination == "true"
    ])
    error_message = "With host_root on, the launch template root volume names var.data_bucket_kms_key_arn."
  }
}

run "host_root_follows_the_supplied_data_key_arn" {
  command = plan

  variables {
    data_key_services       = ["host_root"]
    data_bucket_kms_key_arn = "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition = alltrue([
      for device in aws_launch_template.host.block_device_mappings :
      one(device.ebs).kms_key_id == "arn:aws:kms:eu-west-1:111111111111:key/11111111-2222-3333-4444-555555555555"
    ])
    error_message = "The host root volume must read its key ARN from var.data_bucket_kms_key_arn, not a literal or another input."
  }
}

run "reject_host_root_without_data_key_arn" {
  command = plan

  variables {
    data_key_services       = ["host_root"]
    data_bucket_kms_key_arn = null
  }

  expect_failures = [aws_launch_template.host, output.data_key_gaps]
}
