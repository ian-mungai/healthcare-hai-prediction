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

# Owner decisions, Dec 9 and Dec 15 2026: every write to the data bucket names one customer managed key, so every role that reads the bucket needs kms:Decrypt on it and every
# role that writes needs kms:GenerateDataKey (and kms:Decrypt for multipart uploads and reads of its own objects). The grants are derived from the S3 statements of each role's policies.
run "readers_decrypt_and_writers_also_generate_data_keys" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.data_key["lakehouse_reader"].policy).Statement[0].Action == ["kms:Decrypt"] &&
      jsondecode(aws_iam_role_policy.data_key["lakehouse_reader"].policy).Statement[0].Resource == var.data_bucket_kms_key_arn
    )
    error_message = "The lakehouse reader holds kms:Decrypt on the data key and nothing else."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.data_key["lakehouse_writer"].policy).Statement[0].Action == ["kms:Decrypt", "kms:GenerateDataKey"] &&
      jsondecode(aws_iam_role_policy.data_key["polaris_task"].policy).Statement[0].Action == ["kms:Decrypt", "kms:GenerateDataKey"]
    )
    error_message = "A role that writes the bucket holds kms:Decrypt and kms:GenerateDataKey on the data key."
  }

  assert {
    condition = alltrue([
      for key, policy in aws_iam_role_policy.data_key :
      jsondecode(policy.policy).Statement[0].Resource == var.data_bucket_kms_key_arn && length(jsondecode(policy.policy).Statement) == 1 && contains(keys(output.data_key_roles), policy.role)
    ])
    error_message = "Every key grant is one statement on the data key, attached to the role it names."
  }

  assert {
    condition = alltrue([
      for key, policy in aws_iam_role_policy.data_key :
      jsondecode(policy.policy).Statement[0].Condition.StringEquals["kms:ViaService"] == "s3.eu-west-1.amazonaws.com"
    ])
    error_message = "A role may use the key only through S3 in the project region."
  }

  assert {
    condition     = !anytrue([for policy in aws_iam_role_policy.data_key : contains(["example_project_ecs_host_dev", "example_project_snapshots_dev"], policy.role)])
    error_message = "A role without data bucket access holds no key grant."
  }

  assert {
    condition     = length(output.data_key_gaps) == 0
    error_message = "No role with data bucket access lacks its key grant."
  }
}

run "no_key_no_grants" {
  command = plan

  variables {
    data_bucket_kms_key_arn = null
  }

  assert {
    condition     = length(aws_iam_role_policy.data_key) == 0 && length(output.data_key_gaps) == 0
    error_message = "Until the owner supplies the key ARN, no key grant is created."
  }
}

# A selected service encrypts with the data key, so no plan may select one while the stack holds no key: each selected service is a fault on its own.
run "the_host_root_needs_the_data_key" {
  command = plan

  variables {
    data_bucket_kms_key_arn = null
    data_key_services       = ["host_root"]
  }

  expect_failures = [aws_launch_template.host, output.data_key_gaps]
}

run "the_budget_alerts_need_the_data_key" {
  command = plan

  variables {
    data_bucket_kms_key_arn = null
    data_key_services       = ["budget_alerts"]
  }

  expect_failures = [output.data_key_gaps]
}

run "the_selected_services_plan_with_the_data_key" {
  command = plan

  variables {
    data_key_services = ["budget_alerts", "host_root"]
  }

  assert {
    condition     = length(output.data_key_gaps) == 0
    error_message = "With the data key set, a selected service is no fault."
  }
}

run "the_key_arn_must_be_a_key_in_the_project_account_and_region" {
  command = plan

  variables {
    data_bucket_kms_key_arn = "arn:aws:kms:us-east-1:111111111111:key/00000000-0000-0000-0000-000000000000"
  }

  expect_failures = [var.data_bucket_kms_key_arn]
}

# The lineage reads of the launch role are a managed policy, attached beside its inline policies. The key check reads that policy too, so its bucket reads count
# as the role's own, while its size stays outside the role's inline quota.
run "the_launch_roles_needs_come_from_its_managed_policy_too" {
  command = plan

  variables {
    airflow_launch_prepared = true
  }

  assert {
    condition = (
      local.data_key_documents["managed/airflow_launch_lineage_read/0"].role == "example_project_airflow_launch_task_dev" &&
      local.data_key_documents["managed/airflow_launch_lineage_read/0"].statements == jsondecode(aws_iam_policy.airflow_launch_lineage_read[0].policy).Statement
    )
    error_message = "The key check reads the managed lineage policy as a policy of the launch role."
  }

  assert {
    condition = (
      anytrue([for reach in local.data_key_statement_reaches["managed/airflow_launch_lineage_read/0"] : reach.read]) &&
      !anytrue([for reach in local.data_key_statement_reaches["managed/airflow_launch_lineage_read/0"] : reach.write])
    )
    error_message = "The managed lineage policy makes the launch role a reader of the data bucket and not a writer."
  }

  assert {
    condition     = output.data_key_roles["example_project_airflow_launch_task_dev"] == "write" && length(output.data_key_gaps) == 0
    error_message = "The launch role, which also writes its launch records, holds the matching key grant."
  }

  assert {
    condition     = local.data_key_policy_chars["example_project_airflow_launch_task_dev"] == output.airflow_launch_inline_policy_chars
    error_message = "Only the inline policies of the launch role count against its inline quota."
  }
}

# Every parameter reader and writer that the statements name is in the committed lists (infra/kms_key_roles.json), or the plan fails: the project name moves the
# role names, so a role that the lists miss is a fault by name. The launch role reads only the String parameters, so its hold and lock need no key.
run "a_role_that_reads_a_secret_parameter_is_named" {
  command = plan

  variables {
    airflow_launch_prepared         = true
    host_launch_hold_parameter_name = "/example_project/host_launch_hold"
  }

  assert {
    condition = (
      contains(output.data_key_service_roles.parameter_reader_role, "example_project_task_execution_dev") &&
      !contains(output.data_key_service_roles.parameter_reader_role, "example_project_airflow_launch_task_dev") &&
      length(output.data_key_gaps) == 0
    )
    error_message = "The task execution role injects secrets and is a parameter reader; the launch role reads only String parameters and is none: ${jsonencode(output.data_key_service_roles)}"
  }
}

# The launch role reads whatever name the hold input gives it. A name of the String parameters is no secret; the hold under any other statement would be.
run "the_string_parameters_are_named_exactly" {
  command = plan

  variables {
    airflow_launch_prepared = true
  }

  assert {
    condition = local.data_key_string_parameters == [
      "arn:aws:ssm:eu-west-1:111111111111:parameter${var.host_launch_hold_parameter_name}",
      "arn:aws:ssm:eu-west-1:111111111111:parameter${var.services_apply_lock_parameter_name}",
      "arn:aws:ssm:eu-west-1:111111111111:parameter/example_project/current_code_run",
    ]
    error_message = "The three String parameters by their whole ARN: ${jsonencode(local.data_key_string_parameters)}"
  }
}

# A String input that names a secret would hide a role that reads the secret without the key: the name counts as a secret, and the launch role is a gap.
run "a_string_input_that_names_a_secret_is_a_gap" {
  command = plan

  variables {
    airflow_launch_prepared         = true
    host_launch_hold_parameter_name = "/example_project/postgres_password"
    postgres_password_name          = "/example_project/postgres_password"
  }

  expect_failures = [output.data_key_gaps]
}

# The committed inputs: every switch of the committed preparation (config/aws/iam_preparation.json), read from the file, and the committed defaults
# of every other switch, the delivery roles included (the plan role is off). The roles compared here are the roles that exist after the committed IAM apply,
# and the storage stack's key policy names exactly these (the golden map is rendered from the same project role table), so KMS never meets a role that does
# not exist.
run "every_prepared_role_with_bucket_access_has_its_grant" {
  command = plan

  variables {
    project_name     = "healthcare_hai_prediction"
    aws_profile      = "healthcare_hai_prediction_dev"
    alerts_topic_arn = "arn:aws:sns:eu-west-1:111111111111:healthcare_hai_prediction_alerts_dev"
    publisher_secret_arns = {
      census_api_key = "arn:aws:secretsmanager:eu-west-1:111111111111:secret:census_api_key-??????"
      bls_api_key    = "arn:aws:secretsmanager:eu-west-1:111111111111:secret:bls_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:eu-west-1:111111111111:secret:hud_api_key-??????"
    }
    github_oidc_deploy_services     = ["healthcare_hai_prediction_model_api_dev"]
    airflow_launch_prepared         = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_prepared
    airflow_launch_families         = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_families
    airflow_lineage_prepared        = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_lineage_prepared
    athena_mirror_prepared          = jsondecode(file("../../config/aws/iam_preparation.json")).athena_mirror_prepared
    athena_owner_user               = "example_owner"
    bronze_writer_prepared          = jsondecode(file("../../config/aws/iam_preparation.json")).bronze_writer_prepared
    bronze_qualification_collection = jsondecode(file("../../config/aws/iam_preparation.json")).bronze_qualification_collection
    bronze_live_locations = {
      bronze            = "s3://example-project-ci-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-project-ci-bucket/lakehouse/bronze_dictionary/"
    }
    drift_prepared                   = jsondecode(file("../../config/aws/iam_preparation.json")).drift_prepared
    evidently_ui_prepared            = jsondecode(file("../../config/aws/iam_preparation.json")).evidently_ui_prepared
    host_catalog_setup_prepared      = jsondecode(file("../../config/aws/iam_preparation.json")).host_catalog_setup_prepared
    host_code_fetch_prepared         = jsondecode(file("../../config/aws/iam_preparation.json")).host_code_fetch_prepared
    job_endpoints_enabled            = jsondecode(file("../../config/aws/iam_preparation.json")).job_endpoints_enabled
    job_features_image_prepared      = jsondecode(file("../../config/aws/iam_preparation.json")).job_features_image_prepared
    job_layer_runs_prepared          = jsondecode(file("../../config/aws/iam_preparation.json")).job_layer_runs_prepared
    job_lineage_prepared             = jsondecode(file("../../config/aws/iam_preparation.json")).job_lineage_prepared
    job_writer_e2e_prepared          = jsondecode(file("../../config/aws/iam_preparation.json")).job_writer_e2e_prepared
    job_writer_layers_prepared       = jsondecode(file("../../config/aws/iam_preparation.json")).job_writer_layers_prepared
    model_api_manifest_prefix        = jsondecode(file("../../config/aws/iam_preparation.json")).model_api_manifest_prefix
    model_api_prediction_writes      = jsondecode(file("../../config/aws/iam_preparation.json")).model_api_prediction_writes
    model_api_prepared               = jsondecode(file("../../config/aws/iam_preparation.json")).model_api_prepared
    model_api_registry_key           = jsondecode(file("../../config/aws/iam_preparation.json")).model_api_registry_key
    monitoring_enabled               = jsondecode(file("../../config/aws/iam_preparation.json")).monitoring_enabled
    openmetadata_persistent_prepared = jsondecode(file("../../config/aws/iam_preparation.json")).openmetadata_persistent_prepared
    openmetadata_prepared            = jsondecode(file("../../config/aws/iam_preparation.json")).openmetadata_prepared
    prometheus_history_prepared      = jsondecode(file("../../config/aws/iam_preparation.json")).prometheus_history_prepared
    publisher_job_enabled            = jsondecode(file("../../config/aws/iam_preparation.json")).publisher_job_enabled
    publisher_keys_enabled           = jsondecode(file("../../config/aws/iam_preparation.json")).publisher_keys_enabled
    restore_after_teardown_prepared  = jsondecode(file("../../config/aws/iam_preparation.json")).restore_after_teardown_prepared
    serve_prepared                   = jsondecode(file("../../config/aws/iam_preparation.json")).serve_prepared
    source_raw_root_enabled          = jsondecode(file("../../config/aws/iam_preparation.json")).source_raw_root_enabled
    training_prepared                = jsondecode(file("../../config/aws/iam_preparation.json")).training_prepared
  }

  assert {
    condition     = jsonencode(output.data_key_service_roles) == jsonencode(jsondecode(file("tests/data_key_service_roles.golden.json")))
    error_message = "Every service role must match the committed service lists."
  }

  # The parameter lists come from the statements too: a role that puts a secret parameter is a writer, a role that only reads one is a reader, and a role that
  # reaches only the plain String parameters (the launch hold, the apply lock and the current code run) is neither.
  assert {
    condition = (
      length(setintersection(output.data_key_service_roles.parameter_reader_role, output.data_key_service_roles.parameter_writer_role)) == 0 &&
      !anytrue([
        for name in concat(output.data_key_service_roles.parameter_reader_role, output.data_key_service_roles.parameter_writer_role) :
        contains(["healthcare_hai_prediction_airflow_launch_task_dev", "healthcare_hai_prediction_gh_code_staging_dev", "healthcare_hai_prediction_ecs_host_dev"], name)
      ])
    )
    error_message = "A role is a parameter reader or a parameter writer, never both, and a role that reaches only String parameters is neither: ${jsonencode(output.data_key_service_roles)}"
  }

  assert {
    condition     = output.data_key_roles == jsondecode(file("tests/data_key_roles.golden.json"))
    error_message = "These roles, and only these, read or write the data bucket, so each holds a key grant: a reader holds kms:Decrypt and a writer also kms:GenerateDataKey. They are the roles that the storage stack's key policy names (infra/iam/tests/data_key_roles.golden.json, rendered from infra/kms_key_roles.json by scripts/infrastructure/data_key_policy.py): a role added or dropped here, or a delivery switch default other than the table's, fails until the table and its golden files change too."
  }

  assert {
    condition     = length(output.data_key_gaps) == 0
    error_message = "Every role with data bucket access holds the matching key grant."
  }

  # The bucket policy denies a put that names an encryption other than the data key, and Athena names the workgroup's encryption on every result it writes.
  assert {
    condition = (
      aws_athena_workgroup.athena_mirror[0].configuration[0].result_configuration[0].encryption_configuration[0].encryption_option == "SSE_KMS" &&
      aws_athena_workgroup.athena_mirror[0].configuration[0].result_configuration[0].encryption_configuration[0].kms_key_arn == var.data_bucket_kms_key_arn
    )
    error_message = "With the data key set, Athena writes its results with the data key (SSE_KMS), which the bucket policy allows."
  }
}

# A delivery role that uses the data bucket holds a key grant like every other role, and that grant is decided like every other grant: project_role_policies lists
# it and project_role_boundaries lists the delivery role with its own boundary. The delivery roles without data bucket access are listed in neither.
run "the_delivery_roles_key_grants_are_listed_with_their_own_boundaries" {
  command = plan

  variables {
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = alltrue([
      for suffix in ["gh_code_staging", "gh_terraform_plan"] :
      length([for entry in output.project_role_policies : entry if entry.role == "example_project_${suffix}_dev" && strcontains(entry.policy, "UseTheDataBucketKeyThroughS3")]) == 1
    ])
    error_message = "project_role_policies lists the key grant of the code staging role and of the plan role, one each."
  }

  assert {
    condition = (
      lookup(output.project_role_boundaries, "example_project_gh_code_staging_dev", "") == "arn:aws:iam::111111111111:policy/example_project_code_staging_boundary" &&
      lookup(output.project_role_boundaries, "example_project_gh_terraform_plan_dev", "") == "arn:aws:iam::111111111111:policy/example_project_delivery_boundary"
    )
    error_message = "Each delivery role with a key grant is listed with the boundary it carries: ${jsonencode(output.project_role_boundaries)}"
  }

  assert {
    condition     = !anytrue([for name in ["example_project_gh_image_push_dev", "example_project_gh_deploy_dev"] : contains(keys(output.project_role_boundaries), name)])
    error_message = "A delivery role without a key grant is not a listed project role."
  }
}

run "the_delivery_roles_key_grants_are_inside_their_boundaries" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.the_delivery_roles_key_grants_are_listed_with_their_own_boundaries.project_boundary_policies
    role_policies   = run.the_delivery_roles_key_grants_are_listed_with_their_own_boundaries.project_role_policies
    role_boundaries = run.the_delivery_roles_key_grants_are_listed_with_their_own_boundaries.project_role_boundaries
    requests        = []
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A key grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }
}
