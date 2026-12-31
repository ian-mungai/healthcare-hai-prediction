# The fixture of the generated plans of scripts/infrastructure/role_boundary_matrix.py (not a plan test: terraform test does not run this file). Each case that
# config/iam/activation_cases.json declares is one generated test file in a scratch copy of this folder: this text first, then its runs.
#   plan       plans the stack with the inputs of the case on the first mock provider, which has no role mock, so every computed value of a role stays unknown and
#              a policy or an ARN that is unknown at plan time is refused, not read as no grant;
#   omitted    plans the same inputs on the second mock provider (alias omitted), whose role mock returns a known value for an omitted managed_policy_arns and
#              a generated value for every other computed value of a role;
#   formatted  plans them on the third mock provider (alias formatted), which also gives each role a well-formed arn, id and unique_id;
#   <run>_grants after each of those three runs hands the outputs of its plan to the boundary evaluator tests/boundary_requests, which decides every grant of
#              every instance of that plan against the boundary of its role and echoes the outputs it was given (decided_inputs). A root plan whose
#              outputs no evaluator echoes fails the case, whatever either run is called.
# This file holds no run: a run here would be a plan that no evaluator decides.
# Only the omitted and the formatted plan establish that no role names managed policies or inline policies. A role argument that depends on a computed value of
# a role has one value on one mock and another on the other, so the pair shows it. Each aws_iam_policy instance has its own mock ARN below, so a planned
# attachment names the one policy it attaches. A policy without one fails the check.
# No resource but a role and those policies has a mock value: a grant that names the ARN of any other resource is unknown at plan time and refused.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }
}

mock_provider "aws" {
  alias           = "omitted"
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }

  # A role that leaves managed_policy_arns out gets this known value, so the omitted run can tell it from a role that sets the argument, even from a value that
  # is only known after apply (scripts/infrastructure/role_boundary_checks.py: OMITTED_MANAGED_POLICIES, check_omitted). Every other computed value of a role is
  # generated. No other plan uses this provider.
  mock_resource "aws_iam_role" {
    defaults = {
      managed_policy_arns = ["arn:aws:iam::111111111111:policy/omitted_managed_policy_arns_sentinel"]
    }
  }
}

mock_provider "aws" {
  alias           = "formatted"
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }

  # The same known value for an omitted managed_policy_arns, and a well-formed arn, id and unique_id for each role, so an argument of a role that waits for a
  # computed value of a role takes another value here than on the provider omitted. No other plan uses this provider.
  mock_resource "aws_iam_role" {
    defaults = {
      managed_policy_arns = ["arn:aws:iam::111111111111:policy/omitted_managed_policy_arns_sentinel"]
      arn                 = "arn:aws:iam::111111111111:role/mock_role"
      id                  = "mock_role"
      unique_id           = "AROAMOCKROLEID0000000"
    }
  }
}

override_resource {
  target          = aws_iam_policy.airflow_launch_lineage_read[0]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_airflow_launch_lineage"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["owner_notice"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_owner_notice"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["pseudonym_key"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_pseudonym_key"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["run_record_writes"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_run_record_writes"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["run_records_read"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_run_records_read"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["source_lists"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_source_lists"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["source_objects_raw"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_source_objects_raw"
  }
}

override_resource {
  target          = aws_iam_policy.bronze_writer["source_objects_root"]
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:policy/mock_bronze_source_objects_root"
  }
}

variables {
  aws_region          = "us-west-2"
  admin_profile       = "example_admin"
  aws_profile         = "example_project_dev"
  expected_account_id = "111111111111"
  github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  project_name        = "example_project"
  environment         = "dev"
  data_bucket_name    = "example-data-bucket"
}
