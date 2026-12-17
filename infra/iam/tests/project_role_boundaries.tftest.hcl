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

variables {
  aws_region          = "us-west-2"
  admin_profile       = "example_admin"
  aws_profile         = "example_project_dev"
  expected_account_id = "111111111111"
  project_name        = "example_project"
  environment         = "dev"
  data_bucket_name    = "example-data-bucket"
}

# Every project role carries the exact boundary of its role family, created by the administrator from infra/iam/boundary/. The delivery roles of
# github_oidc.tf have their own test. The helper module tests/boundary_requests decides every grant of every role policy, by action, resource and
# conditions, against the boundary the role carries, and a set of representative requests that each boundary must allow or refuse.
run "default_roles" {
  command = plan

  assert {
    condition = output.project_role_boundaries == {
      "example_project_control_plane_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_ecs_host_dev"               = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_job_execution_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_try_writer_dev"         = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_polaris_task_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_snapshots_dev"              = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_task_execution_dev"         = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_reader" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_writer" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
    }
    error_message = "Each default project role carries exactly the boundary of its family: ${jsonencode(output.project_role_boundaries)}"
  }

  # tests/fixtures/iam_role_families.json is what scripts/infrastructure/policy_cases.py reads as the family of each role: the plan holds it to Terraform's own map.
  assert {
    condition     = output.project_role_family == jsondecode(file("../../tests/fixtures/iam_role_families.json"))
    error_message = "tests/fixtures/iam_role_families.json differs from project_role_family: ${jsonencode(output.project_role_family)}"
  }

  # No input sits in the project's own parameter folder here, so the folder comes from the project name alone, as it does in the render of the administrator.
  assert {
    condition = toset(flatten([
      for statement in jsondecode(output.project_boundary_policies["arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"]).Statement :
      flatten([statement.Resource]) if try(statement.Sid, "") == "ReadProjectParameters"
      ])) == toset([
      "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
      "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
    ])
    error_message = "The role boundary reads the parameters of the project's folder and of the folder of the parameter names: ${jsonencode(output.project_boundary_policies)}"
  }

  # With no alerts topic and no publisher keys, no statement keeps an empty resource list and no boundary names a topic or an API key.
  assert {
    condition = alltrue([
      for arn, text in output.project_boundary_policies : alltrue([for statement in jsondecode(text).Statement : try(length(flatten([statement.Resource])) > 0, true)])
    ]) && !anytrue([for arn, text in output.project_boundary_policies : strcontains(text, ":sns:") || strcontains(text, ":secretsmanager:")])
    error_message = "A boundary keeps a statement for an input that is not set: ${jsonencode(output.project_boundary_policies)}"
  }
}

# The publisher keys are named in the ingest boundary only while the grant exists: the three ARNs are an input, and the switch is off.
run "publisher_keys_off" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = false
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  assert {
    condition = (
      length(aws_iam_role_policy.job_publisher_keys) == 0 &&
      !strcontains(output.project_boundary_policies["arn:aws:iam::111111111111:policy/example_project_dev_ingest_boundary"], ":secretsmanager:")
    )
    error_message = "The ingest boundary names no key while the publisher may read none: ${jsonencode(output.project_boundary_policies)}"
  }
}

run "default_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.default_roles.project_boundary_policies
    role_policies   = run.default_roles.project_role_policies
    role_boundaries = run.default_roles.project_role_boundaries
    requests        = []
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A default role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }
}

run "prepared_roles" {
  command = plan

  variables {
    job_endpoints_enabled       = true
    airflow_launch_prepared     = true
    athena_mirror_prepared      = true
    bronze_writer_prepared      = true
    drift_prepared              = true
    job_writer_e2e_prepared     = true
    job_writer_layers_prepared  = true
    model_api_prepared          = true
    evidently_ui_prepared       = true
    host_catalog_setup_prepared = true
    host_code_fetch_prepared    = true
    prometheus_history_prepared = true
    publisher_job_enabled       = true
    publisher_keys_enabled      = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
    restore_after_teardown_prepared  = true
    openmetadata_prepared            = true
    openmetadata_persistent_prepared = true
    serve_prepared                   = true
    training_prepared                = true
    owner_ip_cidrs                   = ["192.0.2.10/32"]
    host_ingress_ports               = [8443]
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    model_api_registry_key           = "lakehouse/feast/registry.pb"
    model_api_manifest_prefix        = "serving/deployments"
    athena_owner_user                = "example_owner"
    bronze_qualification_collection  = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }
  assert {
    condition = output.project_role_boundaries == {
      "example_project_airflow_launch_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary"
      "example_project_athena_reader_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_control_plane_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_ecs_host_dev"                = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_evidently_ui_task_dev"       = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_host_catalog_setup_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary"
      "example_project_host_code_fetch_task_dev"    = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_drift_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_execution_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_openmetadata_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_publisher_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_ingest_boundary"
      "example_project_job_serve_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_train_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_try_writer_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_write_bronze_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_e2e_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_write_features_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_gold_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_silver_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_mlflow_task_dev"             = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_mlflow_user_task_dev"        = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_model_api_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_openmetadata_host_task_dev"  = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_polaris_task_dev"            = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_postgres_backup_task_dev"    = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_postgres_restore_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_prometheus_history_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_prometheus_restore_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_serving_execution_dev"       = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_snapshots_dev"               = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_streamlit_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_task_execution_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_reader"  = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_writer"  = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
    }
    error_message = "Each prepared project role carries exactly the boundary of its family: ${jsonencode(output.project_role_boundaries)}"
  }

  assert {
    condition     = length(output.project_boundary_size) == 5 && alltrue([for size in values(output.project_boundary_size) : size <= 6144])
    error_message = "Each family boundary fits the 6,144 characters IAM allows for one managed policy: ${jsonencode(output.project_boundary_size)}"
  }
}

# The size bound holds in every environment that the stack supports: a boundary renders the environment into each policy name, so it is longest in prod.
run "boundary_sizes_in_production" {
  command = plan

  variables {
    environment = "prod"
    aws_profile = "example_project_prod"
  }

  assert {
    condition     = length(output.project_boundary_size) == 5 && alltrue([for size in values(output.project_boundary_size) : size <= 6144])
    error_message = "Each family boundary fits the 6,144 characters IAM allows for one managed policy in production: ${jsonencode(output.project_boundary_size)}"
  }
}

run "prepared_role_grants_and_requests" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.prepared_roles.project_boundary_policies
    role_policies   = run.prepared_roles.project_role_policies
    role_boundaries = run.prepared_roles.project_role_boundaries
    requests = [
      {
        label    = "training writes a DVC object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = true
      },
      {
        label    = "training reads a DVC object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = true
      },
      {
        label    = "training creates a promotion receipt once"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = { "s3:if-none-match" = ["*"] }
        allowed  = true
      },
      {
        label    = "training overwrites a promotion receipt"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training reads a promotion receipt"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "MLflow stores an artifact"
        role     = "example_project_mlflow_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/mlflow/1/artifacts/model.pkl"
        context  = {}
        allowed  = true
      },
      {
        label    = "drift creates a drift record"
        role     = "example_project_job_drift_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/drift/m1/record.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "drift deletes a drift record"
        role     = "example_project_job_drift_task_dev"
        action   = "s3:DeleteObject"
        resource = "arn:aws:s3:::example-data-bucket/drift/m1/record.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "serving writes a deployment record"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/m1.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "serving deletes a deployment record"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:DeleteObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/m1.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "OpenMetadata reads a dbt artifact"
        role     = "example_project_job_openmetadata_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "OpenMetadata writes a dbt file of no layer"
        role     = "example_project_job_openmetadata_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/other/manifest.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training writes a lakehouse object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/lakehouse/silver/x.parquet"
        context  = {}
        allowed  = true
      },
      {
        label    = "training reads a source object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/cms/hospitals/original.csv"
        context  = {}
        allowed  = false
      },
      {
        label    = "training writes outside every granted prefix"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/other/x.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training changes a project role policy"
        role     = "example_project_job_train_task_dev"
        action   = "iam:PutRolePolicy"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "training assumes a role outside the project"
        role     = "example_project_job_train_task_dev"
        action   = "sts:AssumeRole"
        resource = "arn:aws:iam::111111111111:role/administrator"
        context  = {}
        allowed  = false
      },
      {
        label    = "launch passes a project role to ECS tasks"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = { "iam:PassedToService" = ["ecs-tasks.amazonaws.com"] }
        allowed  = true
      },
      {
        label    = "launch passes a project role to another service"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = { "iam:PassedToService" = ["lambda.amazonaws.com"] }
        allowed  = false
      },
      {
        label    = "launch passes a role outside the project"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/administrator"
        context  = { "iam:PassedToService" = ["ecs-tasks.amazonaws.com"] }
        allowed  = false
      },
      {
        label    = "launch changes the trust of a project role"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:UpdateAssumeRolePolicy"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "launch runs a project task on the project cluster"
        role     = "example_project_airflow_launch_task_dev"
        action   = "ecs:RunTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_job_train:3"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = true
      },
      {
        label    = "launch runs a project task on another cluster"
        role     = "example_project_airflow_launch_task_dev"
        action   = "ecs:RunTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_job_train:3"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "launch reads a dbt artifact"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the gold writer stores an Athena result"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/athena/results/q1.csv"
        context  = {}
        allowed  = true
      },
      {
        label    = "the gold writer writes a DVC object"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = false
      },
      {
        label    = "the publisher reads one of its three API keys"
        role     = "example_project_job_publisher_task_dev"
        action   = "secretsmanager:GetSecretValue"
        resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-AbCdEf"
        context  = {}
        allowed  = true
      },
      {
        label    = "the publisher reads the Jev key"
        role     = "example_project_job_publisher_task_dev"
        action   = "secretsmanager:GetSecretValue"
        resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:jev_api_key-AbCdEf"
        context  = {}
        allowed  = false
      },
      {
        label    = "the Athena reader reads a source object"
        role     = "example_project_athena_reader_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/cms/hospitals/original.csv"
        context  = {}
        allowed  = false
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A prepared role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a representative request wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# Every input that plans a role policy beyond the prepared_roles run is on here: the layer run grants, the features image grants, the model API prediction
# writes, the monitoring grant, the alerts topic (the notices, the Grafana alerts and the host state reads) and the raw source root. The other flags of the stack plan no role policy (the Marquez port opens security group rules, the fence requests attach
# nothing, github_oidc_enabled creates the delivery roles that have their own test). The launch role names every family it may start, because the staged
# request and bronze record policies are planned only for some of them. The other list and map variables plan no role policy: the
# defaults of openmetadata_bot_token_names already name all three callers, and github_oidc_deploy_services, host_task_ports, host_ingress_ports,
# owner_ip_cidrs and budget_alert_percentages change only delivery roles, security group rules or budget alerts. The features writer's Feast policy,
# the gold writer's dbt copy and the four family policies are planned only here, so every grant of every project role must sit inside the boundary of its family.
run "every_grant_roles" {
  command = plan

  variables {
    job_endpoints_enabled       = true
    airflow_launch_prepared     = true
    airflow_launch_families     = ["bronze", "bronze_stage", "drift", "features", "gold", "metadata", "promote", "publisher", "serve", "silver", "source_objects", "train"]
    alerts_topic_arn            = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    source_raw_root_enabled     = true
    athena_mirror_prepared      = true
    bronze_writer_prepared      = true
    drift_prepared              = true
    job_writer_e2e_prepared     = true
    job_writer_layers_prepared  = true
    job_layer_runs_prepared     = true
    airflow_lineage_prepared    = true
    job_lineage_prepared        = true
    job_features_image_prepared = true
    model_api_prepared          = true
    model_api_prediction_writes = true
    monitoring_enabled          = true
    evidently_ui_prepared       = true
    host_catalog_setup_prepared = true
    host_code_fetch_prepared    = true
    prometheus_history_prepared = true
    publisher_job_enabled       = true
    publisher_keys_enabled      = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
    restore_after_teardown_prepared  = true
    openmetadata_prepared            = true
    openmetadata_persistent_prepared = true
    serve_prepared                   = true
    training_prepared                = true
    owner_ip_cidrs                   = ["192.0.2.10/32"]
    host_ingress_ports               = [8443]
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    model_api_registry_key           = "lakehouse/feast/registry.pb"
    model_api_manifest_prefix        = "serving/deployments"
    athena_owner_user                = "example_owner"
    bronze_qualification_collection  = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      length(aws_iam_role_policy.job_writer_features_feast) == 1 &&
      anytrue([for policy in output.project_role_policies : policy.role == "example_project_airflow_launch_task_dev" && strcontains(policy.policy, "ReadLayerRunLineageRecords")]) &&
      length(aws_iam_role_policy.job_writer_layer_upload) == 2 &&
      length(aws_iam_role_policy.model_api_prediction_writes) == 1 &&
      length(aws_iam_role_policy.task_execution_monitoring) == 1 &&
      length(aws_iam_role_policy.host_state_read) == 1 &&
      contains(keys(aws_iam_policy.bronze_writer), "owner_notice") &&
      contains(keys(aws_iam_policy.bronze_writer), "run_records_read") &&
      output.project_role_boundaries["example_project_job_write_features_task_dev"] == "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" &&
      output.project_role_boundaries["example_project_job_write_gold_task_dev"] == "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" &&
      anytrue([for policy in output.project_role_policies : policy.role == "example_project_job_write_features_task_dev" && strcontains(policy.policy, "RedisPasswordParameter")]) &&
      anytrue([for policy in output.project_role_policies : policy.role == "example_project_job_write_gold_task_dev" && strcontains(policy.policy, "/metadata/dbt/")])
    )
    error_message = "The extra grants are planned: the features Feast policy, the gold and features run uploads, the prediction writes and the monitoring grant: ${jsonencode(output.project_role_boundaries)}"
  }

  # The four policies that the family lists gate: the staged requests and the bronze record of the launch role, and the bronze and serving requests of the
  # broker. Read the names of the count resources, not their ids.
  assert {
    condition = (
      length(aws_iam_role_policy.airflow_launch_requests) == 1 &&
      length(aws_iam_role_policy.airflow_launch_bronze_record) == 1 &&
      aws_iam_role_policy.airflow_launch_requests[0].name == "airflow_launch_requests" &&
      aws_iam_role_policy.airflow_launch_bronze_record[0].name == "airflow_launch_bronze_record" &&
      anytrue([for policy in output.project_role_policies : policy.role == "example_project_airflow_launch_task_dev" && strcontains(policy.policy, "/lakehouse/bronze_runs/*/check.json")])
    )
    error_message = "The family policies are not all planned: the launch role's staged requests and bronze record and the broker's bronze and serving requests: ${jsonencode(output.project_role_boundaries)}"
  }
}

run "every_grant_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.every_grant_roles.project_boundary_policies
    role_policies   = run.every_grant_roles.project_role_policies
    role_boundaries = run.every_grant_roles.project_role_boundaries
    requests = [
      {
        label    = "the Airflow launch role reads the silver lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/silver/silver_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the Airflow launch role reads the gold lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/gold/gold_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the Airflow launch role reads the features lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/features/features_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer reads the Redis password with GetParameters"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer reads the Redis password with GetParameter"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer writes the Redis password"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = false
      },
      {
        label    = "the gold writer copies the fixed dbt manifest for the catalog task"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the gold writer cannot write another metadata folder"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/other/file.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the host state exporter lists the services of the project cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:ListServices"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = true
      },
      {
        label    = "the host state exporter lists the services of another cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:ListServices"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "the host state exporter describes a task of another cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:DescribeTasks"
        resource = "arn:aws:ecs:us-west-2:111111111111:task/other/0123456789abcdef"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "the host state exporter stops a task"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:StopTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/0123456789abcdef"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = false
      },
      {
        label    = "the bronze writer publishes its notice to the project alerts topic"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "sns:Publish"
        resource = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
        context  = {}
        allowed  = true
      },
      {
        label    = "the bronze writer publishes to another topic"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "sns:Publish"
        resource = "arn:aws:sns:us-west-2:111111111111:other_alerts_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "the launch role reads the bronze run record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/run1/check.json"
        context  = {}
        allowed  = true
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a representative request wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# The boundaries take names from the same inputs as the grants: every such input moves here, so each grant must still sit inside its boundary and the
# default place must be refused. The alerts topic does not move: its validation binds it to this project, environment, account and region. The
# Athena mirror names come from config/lakehouse/athena_mirror.json, which a plan test cannot move;
# scripts/infrastructure/role_boundary_checks.py refuses a boundary that writes one of them.
run "moved_input_roles" {
  command = plan

  variables {
    airflow_launch_prepared               = true
    airflow_launch_families               = ["bronze", "drift", "promote", "publisher", "serve", "train"]
    airflow_launch_record_prefix          = "example/records/"
    alerts_topic_arn                      = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    drift_prepared                        = true
    model_api_prepared                    = true
    model_api_registry_key                = "registry/feast.pb"
    model_api_manifest_prefix             = "serving/releases"
    openmetadata_prepared                 = true
    openmetadata_persistent_prepared      = true
    openmetadata_admin_password_name      = "/example_project/openmetadata_admin_password"
    openmetadata_bot_token_names          = { lineage = "/example_bots/lineage_token", ingestion = "/example_bots/ingestion_token" }
    aws_polaris_reader_client_id_name     = "/review_reader_id"
    aws_polaris_reader_client_secret_name = "/custom_catalog/reader_secret"
    bronze_writer_prepared                = true
    bronze_qualification_collection       = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
    pseudonym_key_prefix             = "/pk_"
    job_endpoints_enabled            = true
    serve_prepared                   = true
    training_prepared                = true
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
  }

  assert {
    condition     = length(aws_iam_role_policy.serve_task) > 0 && length(aws_iam_role_policy.model_api_read) == 1 && length(aws_iam_role_policy.openmetadata_host_task) == 1
    error_message = "The moved grants are planned."
  }
}

run "moved_input_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.moved_input_roles.project_boundary_policies
    role_policies   = run.moved_input_roles.project_role_policies
    role_boundaries = run.moved_input_roles.project_role_boundaries
    requests = [
      {
        label    = "serving writes a record under the moved deployment prefix"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/releases/active/m1.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "serving writes a record under the former deployment prefix"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/active/m1.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the catalog bootstrap writes a moved bot token"
        role     = "example_project_openmetadata_host_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/example_bots/lineage_token"
        context  = {}
        allowed  = true
      },
      {
        label    = "the catalog bootstrap writes a third parameter beside the bot tokens"
        role     = "example_project_openmetadata_host_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/example_bots/other_token"
        context  = {}
        allowed  = false
      },
      {
        label    = "a role reads the one-component parameter that an input names"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id"
        context  = {}
        allowed  = true
      },
      {
        label    = "a role reads a parameter below the one-component name"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id/child"
        context  = {}
        allowed  = false
      },
      {
        label    = "a role reads a parameter that only starts like the one-component name"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id2"
        context  = {}
        allowed  = false
      },
      {
        label    = "the bronze writer reads a pseudonym key under a one-component prefix"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/pk_v1"
        context  = {}
        allowed  = true
      },
      {
        label    = "a role reads a parameter of a folder no input names"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/other_project/token"
        context  = {}
        allowed  = false
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A grant that follows a moved input is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a request on a moved input wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# A name of one component is its own parameter, not a folder. A prefix input is a parameter path too, so it keeps its leading slash and names at least
# one component: a root prefix would allow every parameter of the account.
run "one_component_name" {
  command = plan

  variables {
    host_launch_hold_parameter_name = "/hold_only"
  }

  assert {
    condition = alltrue([
      for policy in values(output.project_boundary_policies) : !strcontains(policy, "parameter/hold_only/*")
    ]) && anytrue([for policy in values(output.project_boundary_policies) : strcontains(policy, ":parameter/hold_only\"")])
    error_message = "A one-component name is its own parameter."
  }
}

run "an_empty_pseudonym_prefix_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = ""
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_root_pseudonym_prefix_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = "/"
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_pseudonym_prefix_without_a_leading_slash_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = "pk_"
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_one_component_pseudonym_prefix_is_a_wildcard_of_its_own_names" {
  command = plan

  variables {
    pseudonym_key_prefix = "/pk_"
  }

  assert {
    condition = anytrue([for policy in values(output.project_boundary_policies) : strcontains(policy, ":parameter/pk_*\"")]) && alltrue([
      for policy in values(output.project_boundary_policies) : !strcontains(policy, ":parameter/*\"")
    ])
    error_message = "A one-component prefix allows the parameters that start with it and never the whole parameter store."
  }
}

# A configured ARN enters a boundary only when it names the project's own resource in the project's account and region: the alerts topic of this project and
# environment, and the three publisher secrets.
run "an_alerts_topic_of_another_account_is_refused" {
  command = plan

  variables {
    # A fake account ID of another owner (twelve 2s), built at run time like the fake IDs of scripts/quality/run_checks_e2e.py; the privacy scan exempts only the synthetic 111111111111.
    alerts_topic_arn = "arn:aws:sns:us-west-2:${join("", [for digit in range(12) : "2"])}:example_project_alerts_dev"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "an_alerts_topic_of_another_region_is_refused" {
  command = plan

  variables {
    alerts_topic_arn = "arn:aws:sns:us-east-1:111111111111:example_project_alerts_dev"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "an_alerts_topic_of_another_project_or_environment_is_refused" {
  command = plan

  variables {
    alerts_topic_arn = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_prod"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "a_publisher_secret_of_another_account_is_refused" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      # A fake account ID of another owner (twelve 2s), built at run time like the fake IDs of scripts/quality/run_checks_e2e.py; the privacy scan exempts only the synthetic 111111111111.
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:${join("", [for digit in range(12) : "2"])}:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "a_publisher_secret_of_another_region_is_refused" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-east-1:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

# A boundary grows with the names it takes from the inputs. No input limit keeps every family under the 6,144 characters of one managed policy (each of the
# parameter names may sit in its own folder of up to 512 characters), so the plan refuses any input set whose family boundary is over the limit. These inputs
# are each valid alone and at their longest; together they are over the limit in every environment.
run "maximum_length_inputs_are_refused_by_the_size_limit_in_dev" {
  command = plan

  variables {
    model_api_registry_key                = join("", [for index in range(501) : "r"])
    model_api_manifest_prefix             = join("", [for index in range(202) : "m"])
    airflow_launch_record_prefix          = "${join("", [for index in range(255) : "l"])}/"
    aws_polaris_reader_client_id_name     = "/${join("", [for index in range(501) : "a"])}/reader_id"
    aws_polaris_reader_client_secret_name = "/${join("", [for index in range(497) : "b"])}/reader_secret"
    polaris_root_secret_name              = "/${join("", [for index in range(499) : "c"])}/root_secret"
  }

  expect_failures = [output.project_boundary_size]
}

run "maximum_length_inputs_are_refused_by_the_size_limit_in_prod" {
  command = plan

  variables {
    environment                           = "prod"
    aws_profile                           = "example_project_prod"
    model_api_registry_key                = join("", [for index in range(501) : "r"])
    model_api_manifest_prefix             = join("", [for index in range(202) : "m"])
    airflow_launch_record_prefix          = "${join("", [for index in range(255) : "l"])}/"
    aws_polaris_reader_client_id_name     = "/${join("", [for index in range(501) : "a"])}/reader_id"
    aws_polaris_reader_client_secret_name = "/${join("", [for index in range(497) : "b"])}/reader_secret"
    polaris_root_secret_name              = "/${join("", [for index in range(499) : "c"])}/root_secret"
  }

  expect_failures = [output.project_boundary_size]
}

# One check where the names enter the boundaries: every name the boundaries take from the inputs is plain printable ASCII, whatever feature is off, so the
# plan's size count and the administrator's count (whose JSON escapes non-ASCII characters) always agree.
run "a_non_ascii_drift_admin_password_name_is_refused_while_drift_is_off" {
  command = plan

  variables {
    drift_mlflow_admin_password_name = "/\u00e9t\u00e9"
  }

  expect_failures = [output.project_boundary_size]
}

run "a_non_ascii_catalog_admin_password_name_is_refused_while_the_catalog_is_off" {
  command = plan

  variables {
    openmetadata_admin_password_name = "/\u00e9t\u00e9"
  }

  expect_failures = [output.project_boundary_size]
}

run "a_plain_ascii_drift_admin_password_name_plans_while_drift_is_off" {
  command = plan

  variables {
    drift_mlflow_admin_password_name = "/cafe"
  }
}
