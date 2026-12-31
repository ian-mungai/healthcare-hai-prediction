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

# The inputs of config/aws/iam_preparation.json, as the render of scripts/infrastructure/render_project_config.py builds them: the committed flags and lists
# as they are, the four derived inputs (alerts topic, Athena owner user, publisher secret ARNs, data key) from the names below, and the bronze locations from the bucket.
# The file is read here, so a changed flag changes this run and a key the run does not map fails the run every_preparation_input_is_mapped.
# Every grant of every role that these inputs prepare must sit inside the boundary of its role.
variables {
  aws_region                       = "us-west-2"
  admin_profile                    = "example_admin"
  aws_profile                      = "example_project_dev"
  expected_account_id              = "111111111111"
  github_oidc_subject_prefix       = "repo:example-owner@111/example-repository@222"
  project_name                     = "example_project"
  environment                      = "dev"
  data_bucket_name                 = "example-data-bucket"
  airflow_launch_families          = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_families
  airflow_launch_prepared          = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_prepared
  airflow_lineage_prepared         = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_lineage_prepared
  alerts_topic_arn                 = jsondecode(file("../../config/aws/iam_preparation.json")).alerts_topic_enabled ? "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev" : null
  athena_mirror_prepared           = jsondecode(file("../../config/aws/iam_preparation.json")).athena_mirror_prepared
  athena_owner_user                = jsondecode(file("../../config/aws/iam_preparation.json")).athena_owner_is_project_user ? "example_project_dev" : ""
  bronze_live_locations            = jsondecode(file("../../config/aws/iam_preparation.json")).bronze_live_locations ? { bronze = "s3://example-data-bucket/lakehouse/bronze/", bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/" } : {}
  bronze_qualification_collection  = jsondecode(file("../../config/aws/iam_preparation.json")).bronze_qualification_collection
  bronze_writer_prepared           = jsondecode(file("../../config/aws/iam_preparation.json")).bronze_writer_prepared
  data_bucket_kms_key_arn          = jsondecode(file("../../config/aws/iam_preparation.json")).data_key_enabled ? "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000" : null
  data_key_services                = jsondecode(file("../../config/aws/iam_preparation.json")).data_key_services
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
  publisher_secret_arns = jsondecode(file("../../config/aws/iam_preparation.json")).publisher_secret_arns_enabled ? {
    bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
    census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
    hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
  } : {}
  restore_after_teardown_prepared  = jsondecode(file("../../config/aws/iam_preparation.json")).restore_after_teardown_prepared
  serve_prepared                   = jsondecode(file("../../config/aws/iam_preparation.json")).serve_prepared
  source_raw_root_enabled          = jsondecode(file("../../config/aws/iam_preparation.json")).source_raw_root_enabled
  training_prepared                = jsondecode(file("../../config/aws/iam_preparation.json")).training_prepared
  owner_ip_cidrs                   = ["192.0.2.10/32"]
  host_ingress_ports               = [8443]
  drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
  openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
}

# The preparation file and the variables block above name the same inputs. A key added to the file fails this run until the variables block maps it and the list
# below names it; a key removed from the file fails it too.
run "every_preparation_input_is_mapped" {
  command = plan

  assert {
    condition = length(output.project_role_boundaries) > 0 && toset(keys(jsondecode(file("../../config/aws/iam_preparation.json")))) == toset([
      "airflow_launch_families",
      "airflow_launch_prepared",
      "airflow_lineage_prepared",
      "alerts_topic_enabled",
      "athena_mirror_prepared",
      "athena_owner_is_project_user",
      "bronze_live_locations",
      "bronze_qualification_collection",
      "bronze_writer_prepared",
      "data_key_enabled",
      "data_key_services",
      "drift_prepared",
      "evidently_ui_prepared",
      "host_catalog_setup_prepared",
      "host_code_fetch_prepared",
      "job_endpoints_enabled",
      "job_features_image_prepared",
      "job_layer_runs_prepared",
      "job_lineage_prepared",
      "job_writer_e2e_prepared",
      "job_writer_layers_prepared",
      "model_api_manifest_prefix",
      "model_api_prediction_writes",
      "model_api_prepared",
      "model_api_registry_key",
      "monitoring_enabled",
      "openmetadata_persistent_prepared",
      "openmetadata_prepared",
      "prometheus_history_prepared",
      "publisher_job_enabled",
      "publisher_keys_enabled",
      "publisher_secret_arns_enabled",
      "restore_after_teardown_prepared",
      "serve_prepared",
      "source_raw_root_enabled",
      "training_prepared",
    ])
    error_message = "config/aws/iam_preparation.json and the inputs of this test differ: map each key in the variables block and list it here: ${jsonencode(sort(keys(jsondecode(file("../../config/aws/iam_preparation.json")))))}"
  }
}

run "prepared_as_committed" {
  command = plan


  assert {
    condition = length(output.project_role_boundaries) > 20 && length(aws_iam_role_policy.host_state_read) == 1 && length(aws_iam_policy.bronze_writer) > 0 && length([
      for policy in output.project_role_policies : policy if policy.role == "example_project_job_write_bronze_task_dev" && jsondecode(policy.policy) == {
        Version   = "2012-10-17"
        Statement = [{ Sid = "PublishOwnerNotices", Effect = "Allow", Action = "sns:Publish", Resource = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev" }]
      }
    ]) == 1
    error_message = "The committed preparation plans the monitoring reads and the carried-over notice: ${jsonencode(keys(output.project_role_boundaries))}"
  }
}

# The resources a boundary builds from an input, for fixed inputs. tests/test_iam_policy_scripts.py holds the render of the administrator to the same
# file with the same inputs, so the plan test and the applied boundaries name the same resources.
run "boundary_names_of_fixed_inputs" {
  command = plan

  variables {
    alerts_topic_arn                 = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    model_api_manifest_prefix        = "serving/deployments"
    model_api_registry_key           = "lakehouse/feast/registry.pb"
    publisher_job_enabled            = true
    publisher_keys_enabled           = true
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
  }

  assert {
    condition = alltrue(flatten([
      for family, statements in jsondecode(file("../../tests/fixtures/iam_boundary_names.json")) : [
        for sid, resources in statements : toset(resources) == toset(flatten([
          for statement in jsondecode(output.project_boundary_policies["arn:aws:iam::111111111111:policy/example_project_dev_${family}_boundary"]).Statement :
          flatten([statement.Resource]) if try(statement.Sid, "") == sid
        ]))
      ]
    ]))
    error_message = "A boundary names another resource than tests/fixtures/iam_boundary_names.json: ${jsonencode(output.project_boundary_policies)}"
  }
}

run "committed_preparation_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.prepared_as_committed.project_boundary_policies
    role_policies   = run.prepared_as_committed.project_role_policies
    role_boundaries = run.prepared_as_committed.project_role_boundaries
    requests        = []
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A grant of the committed preparation is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }
}

# The project's own names: the project name is also the folder of its parameters, so the folder list holds one entry, and the lakehouse roles take the
# project prefix.
run "committed_preparation_real_names" {
  command = plan

  variables {
    aws_profile                      = "healthcare_hai_prediction_dev"
    project_name                     = "healthcare_hai_prediction"
    alerts_topic_arn                 = jsondecode(file("../../config/aws/iam_preparation.json")).alerts_topic_enabled ? "arn:aws:sns:us-west-2:111111111111:healthcare_hai_prediction_alerts_dev" : null
    athena_owner_user                = "healthcare_hai_prediction_dev"
    drift_mlflow_admin_password_name = "/healthcare_hai_prediction/mlflow_admin_password"
    openmetadata_admin_password_name = "/healthcare_hai_prediction/openmetadata_admin_password"
  }

  assert {
    condition     = length(output.project_role_boundaries) > 20 && alltrue([for name, arn in output.project_role_boundaries : startswith(arn, "arn:aws:iam::111111111111:policy/healthcare_hai_prediction_dev_") if name != "healthcare_hai_prediction_gh_code_staging_dev"])
    error_message = "Every role of the committed preparation carries a boundary named for the project and environment: ${jsonencode(output.project_role_boundaries)}"
  }

  assert {
    condition     = lookup(output.project_role_boundaries, "healthcare_hai_prediction_gh_code_staging_dev", "") == "arn:aws:iam::111111111111:policy/healthcare_hai_prediction_code_staging_boundary"
    error_message = "The code staging role holds a key grant, so it is listed with the delivery boundary of its own: ${jsonencode(output.project_role_boundaries)}"
  }
}

run "committed_preparation_real_name_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.committed_preparation_real_names.project_boundary_policies
    role_policies   = run.committed_preparation_real_names.project_role_policies
    role_boundaries = run.committed_preparation_real_names.project_role_boundaries
    requests        = []
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A grant of the committed preparation under the project's own names is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }
}
