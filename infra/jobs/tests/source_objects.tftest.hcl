mock_provider "aws" {}

# The source_objects job: the inventory of every captured object version, between the bronze stage job and the bronze load. It is a host family of its own under
# the bronze writer role, with the bronze writer's catalog pair because it commits an Iceberg table, and it reserves its own size.
variables {
  aws_profile         = "example_project_dev"
  aws_region          = "us-west-2"
  expected_account_id = "111111111111"
  project_name        = "example_project"
  environment         = "dev"
  data_bucket_name    = "example-project-data-dev"
  images = {
    spark = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project_spark_dev@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
  }
  job_role_arns = {
    execution         = "arn:aws:iam::111111111111:role/example_project_job_execution_dev"
    write_bronze_task = "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev"
  }
  writer_parameter_names = {
    write_bronze_task = ["/example_project/aws_polaris_bronze_client_id", "/example_project/aws_polaris_bronze_client_secret"]
  }
  log_group_name      = "example_project_jobs_dev"
  host_job_memory_mib = 23552
  # TEST FIXTURE ONLY, not measured values: the services output host_capacity_binding for a 30720 MiB usable host.
  host_capacity_binding = "job_memory_mib=23552 usable_memory_mib=30720 system_reserve_mib=2048 service_reservations_mib=5120"
  host_jobs_enabled     = true
  host_jobs             = ["bronze", "bronze_stage", "source_objects"]
  bronze_job_enabled    = true
  train_enabled         = false
  drift_enabled         = false
  promote_enabled       = false
  serve_enabled         = false
  layer_jobs_enabled    = false
  publisher_job_enabled = false
}

run "the_inventory_job_is_one_host_task_under_the_bronze_writer_role" {
  command = plan

  assert {
    condition = (
      aws_ecs_task_definition.host["source_objects"].family == "example_project_dev_job_source_objects_host" &&
      aws_ecs_task_definition.host["source_objects"].task_role_arn == "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev" &&
      aws_ecs_task_definition.host["source_objects"].execution_role_arn == "arn:aws:iam::111111111111:role/example_project_job_execution_dev" &&
      aws_ecs_task_definition.host["source_objects"].network_mode == "bridge" && aws_ecs_task_definition.host["source_objects"].skip_destroy
    )
    error_message = "The inventory job is one host definition with the execution role and only the bronze writer role."
  }

  assert {
    condition = (
      aws_ecs_task_definition.host["source_objects"].cpu == "1024" && aws_ecs_task_definition.host["source_objects"].memory == "4096" &&
      aws_ecs_task_definition.host["bronze"].memory == "23552" && aws_ecs_task_definition.host["bronze_stage"].memory == "2048" &&
      output.host_dispatch_contract.family_memory_mib["source_objects"] == 4096 && output.host_dispatch_contract.family_cpu_units["source_objects"] == 1024 &&
      output.host_dispatch_contract.family_networks["source_objects"] == "lakehouse"
    )
    error_message = "The inventory job reserves the 1024 units and 4096 MiB of its row in host_jobs.json, and the two bronze jobs keep their sizes."
  }

  assert {
    condition = (
      strcontains([for container in jsondecode(output.host_container_definitions["source_objects"]) : container if container.name == "init"][0].dockerLabels["hai.host_capacity"], "job_memory_mib=4096 ") &&
      output.host_run_tasks["source_objects"].task_role_key == "write_bronze_task" && output.host_run_tasks["source_objects"].dry_run_variable == null
    )
    error_message = "The init container carries the capacity binding sized to the job's own memory, the run task names the bronze writer role and the job has no dry run override."
  }
}

run "the_inventory_containers_follow_the_direct_job_table" {
  command = plan

  assert {
    condition = (
      [for container in jsondecode(output.host_container_definitions["source_objects"]) : container.name] == ["init", "fetch", "inventory"] &&
      toset([for container in jsondecode(output.host_container_definitions["source_objects"]) : container.name if container.name != "init"]) == toset(keys(jsondecode(file("${path.module}/../../config/orchestration/direct_jobs.json")).jobs.source_objects.containers))
    )
    error_message = "The inventory containers run in phase order after the volume ownership step and are the ones the direct job table names."
  }

  assert {
    condition = alltrue([for container in jsondecode(output.host_container_definitions["source_objects"]) : (
      container.name == "init" || toset([for variable in container.environment : variable.name if variable.value == ""]) == toset(jsondecode(file("${path.module}/../../config/orchestration/direct_jobs.json")).jobs.source_objects.containers[container.name])
    )])
    error_message = "The empty variables of every inventory container equal the direct job table."
  }

  assert {
    condition = (
      [for container in jsondecode(output.host_container_definitions["source_objects"]) : container.essential] == [false, false, true] &&
      alltrue([for index, container in jsondecode(output.host_container_definitions["source_objects"]) : (
        index == 0 ? length(container.dependsOn) == 0 : (
          length(container.dependsOn) == 1 && container.dependsOn[0].containerName == jsondecode(output.host_container_definitions["source_objects"])[index - 1].name && container.dependsOn[0].condition == "SUCCESS"
        )
      )])
    )
    error_message = "Only the inventory container is essential, and every container starts after the success of the one before."
  }
}

run "only_the_inventory_phase_holds_the_bronze_catalog_pair" {
  command = plan

  assert {
    condition = (
      jsondecode(output.host_container_definitions["source_objects"])[2].command == ["(cd /workspace/code && python -m scripts.lakehouse.source_objects_run inventory --run \"$RUN_ID\") && find /workspace /tmp -mindepth 1 -delete"] &&
      jsondecode(output.host_container_definitions["source_objects"])[1].command == ["python -I /opt/hai/stage_fetch.py"] &&
      alltrue([for container in jsondecode(output.host_container_definitions["source_objects"]) : container.name == "init" || container.image == var.images.spark])
    )
    error_message = "The fetch step downloads the staged code, the inventory phase runs the job module with the run ID only and then the scratch cleanup, and every phase runs in the Spark image."
  }

  assert {
    condition = (
      toset([for secret in jsondecode(output.host_container_definitions["source_objects"])[2].secrets : secret.valueFrom]) == toset([
        "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/aws_polaris_bronze_client_id",
        "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/aws_polaris_bronze_client_secret",
      ]) &&
      alltrue([for container in jsondecode(output.host_container_definitions["source_objects"]) : container.name == "inventory" || length(container.secrets) == 0])
    )
    error_message = "The inventory phase receives the bronze writer's catalog pair and no other container holds a secret."
  }

  assert {
    condition     = length(output.host_secret_flow.violations) == 0 && contains(output.host_secret_flow.containers_checked, "host_source_objects/inventory")
    error_message = "The secret flow check covers the inventory phase and finds nothing."
  }
}

run "the_raw_read_environment_reaches_the_inventory_phase" {
  command = plan

  variables {
    bronze_read_environment = { HAI_READ_RAW_ROOT = "true" }
  }

  assert {
    condition = (
      contains(jsondecode(output.host_container_definitions["source_objects"])[2].environment, { name = "HAI_READ_RAW_ROOT", value = "true" }) &&
      !contains(jsondecode(output.host_container_definitions["source_objects"])[0].environment, { name = "HAI_READ_RAW_ROOT", value = "true" }) &&
      !strcontains(jsonencode(jsondecode(output.host_container_definitions["source_objects"])), "ALERTS_TOPIC_ARN")
    )
    error_message = "The inventory phase receives the raw read environment of the bronze writer contract, the init step does not and the job sends no notice."
  }
}

run "the_inventory_job_needs_the_bronze_inputs" {
  command = plan

  variables {
    bronze_job_enabled = false
  }

  expect_failures = [var.host_jobs]
}
