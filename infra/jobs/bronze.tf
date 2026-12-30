variable "bronze_job_enabled" {
  description = "Supply the inputs of the bronze host definition. It needs the spark image digest, the execution role, the bronze writer role and its pair, and the jobs log group. The tables, the target and the dry run flag arrive at dispatch."
  type        = bool
  default     = true
  nullable    = false

  validation {
    condition = !var.bronze_job_enabled || (
      contains(keys(var.images), "spark") &&
      contains(keys(var.job_role_arns), "execution") &&
      contains(keys(var.job_role_arns), "write_bronze_task") &&
      contains(keys(var.writer_parameter_names), "write_bronze_task") &&
      var.log_group_name != null
    )
    error_message = "The bronze job needs the spark image digest, the execution role, the bronze writer role and pair, and the jobs log group."
  }
}

variable "bronze_read_environment" {
  description = "The read environment the IAM bronze_writer_contract states when the raw read grant is on. The bronze job runs under that writer role, so every bronze phase receives it. In a set whose bucket started empty the renderer adds HAI_RAW_WITHOUT_HISTORY."
  type        = map(string)
  default     = { HAI_READ_RAW_ROOT = "true" }
  nullable    = false

  validation {
    condition = alltrue([for name, value in var.bronze_read_environment : contains(["HAI_READ_RAW_ROOT", "HAI_RAW_WITHOUT_HISTORY"], name) && value == "true"]) && (
      contains(keys(var.bronze_read_environment), "HAI_READ_RAW_ROOT") || length(var.bronze_read_environment) == 0
    )
    error_message = "Only HAI_READ_RAW_ROOT, alone or with HAI_RAW_WITHOUT_HISTORY, and only the value true are accepted."
  }
}

locals {
  bronze_job_enabled = var.bronze_job_enabled ? toset(["bronze"]) : toset([])
  bronze_role        = "write_bronze_task"
  # The container names and their empty variables equal config/orchestration/ecs_broker_jobs.json; a Terraform test compares them with the file.
  bronze_run_variables = {
    fetch = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "HAI_DEADLINE_UTC"]
    pin   = ["RUN_ID", "POLARIS_URI", "CODE_SHA256", "BRONZE_TABLES", "BRONZE_TARGET", "BRONZE_DRY_RUN", "BRONZE_REQUEST_SHA256", "BRONZE_INVENTORY_SHA256", "HAI_DEADLINE_UTC"]
    load  = ["RUN_ID", "POLARIS_URI", "BRONZE_TABLES", "BRONZE_TARGET", "BRONZE_DRY_RUN", "BRONZE_REQUEST_SHA256", "HAI_DEADLINE_UTC"]
    check = ["RUN_ID", "BRONZE_TABLES", "BRONZE_TARGET", "BRONZE_DRY_RUN", "BRONZE_REQUEST_SHA256", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
  }
  # The bronze stage job (scripts.lakehouse.bronze_run stage) runs before the bronze job under the same run ID: it writes the run's request and source inventory
  # with the bronze task role. It has no catalog, so it holds no pair and no Polaris address. It shares the bronze enable flag, image, role and read environment.
  bronze_stage_run_variables = {
    fetch = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "HAI_DEADLINE_UTC"]
    stage = ["RUN_ID", "HAI_DEADLINE_UTC"]
  }
  # The source_objects job (scripts.lakehouse.source_objects_run) runs between the stage job and the bronze job under the same run ID: it lists every captured object
  # version and commits the inventory table bronze.source_objects, so its one phase holds the bronze writer's pair as the load phase does.
  source_objects_run_variables = {
    fetch     = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "HAI_DEADLINE_UTC"]
    inventory = ["RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
  }
  bronze_driver         = "cd /workspace/code && python -m scripts.lakehouse.bronze_run %s --run \"$RUN_ID\""
  source_objects_driver = "cd /workspace/code && python -m scripts.lakehouse.source_objects_run %s --run \"$RUN_ID\""
  bronze_phase_sets = {
    bronze         = { phases = ["fetch", "pin", "load", "check"], variables = local.bronze_run_variables, driver = local.bronze_driver }
    bronze_stage   = { phases = ["fetch", "stage"], variables = local.bronze_stage_run_variables, driver = local.bronze_driver }
    source_objects = { phases = ["fetch", "inventory"], variables = local.source_objects_run_variables, driver = local.source_objects_driver }
  }
  bronze_steps_of = {
    for family, set in local.bronze_phase_sets : family => length(local.bronze_job_enabled) == 0 ? [] : concat(
      [{ name = "init", script = "chown 10001:10001 /workspace /tmp" }],
      [for phase in set.phases : {
        name   = phase
        script = phase == "fetch" ? "python -I ${local.stage_fetch_path}" : format(set.driver, phase)
      }]
    )
  }
  bronze_family_containers = { for family, steps in local.bronze_steps_of : family => [
    for index, step in steps : {
      name                   = step.name
      image                  = lookup(var.images, "spark", "invalid")
      essential              = index == length(steps) - 1
      privileged             = false
      readonlyRootFilesystem = true
      user                   = step.name == "init" ? "0:0" : "10001:10001"
      workingDirectory       = "/workspace"
      # Every phase starts through the in-image deadline runner, which stops the process group at the one absolute deadline the launch sets in HAI_DEADLINE_UTC.
      entryPoint      = step.name == "init" ? ["sh", "-c"] : ["/opt/hai/deadline_run", "sh", "-c"]
      command         = [step.script]
      stopTimeout     = 90
      linuxParameters = { capabilities = { add = [], drop = step.name == "init" ? local.host_init_drop : ["ALL"] }, initProcessEnabled = true }
      ulimits         = [{ name = "core", softLimit = 0, hardLimit = 0 }]
      dependsOn       = index == 0 ? [] : [{ containerName = steps[index - 1].name, condition = "SUCCESS" }]
      environment = concat(
        [
          { name = "AWS_REGION", value = var.aws_region },
          { name = "AWS_DEFAULT_REGION", value = var.aws_region },
          { name = "AWS_EC2_METADATA_DISABLED", value = "true" },
          { name = "DATA_BUCKET_NAME", value = var.data_bucket_name },
          { name = "DATA_KEY_ARN", value = coalesce(var.data_key_arn, "-") },
          { name = "HOME", value = "/tmp" },
          { name = "PYTHONHASHSEED", value = "0" },
          { name = "PYTHONDONTWRITEBYTECODE", value = "1" },
          { name = "HAI_SPARK_LOCAL_DIRECTORY", value = "/workspace/spill" },
        ],
        [for name in lookup(local.bronze_phase_sets[family].variables, step.name, []) : { name = name, value = "" }],
        step.name == "init" ? [] : [for name, value in var.bronze_read_environment : { name = name, value = value }],
        # The check phase names the files that no run of the ingestion retry period captured: it reads the run records under the capture root (raw/, only while the
        # raw read is on) and publishes the owner notice to the alerts topic, once the stack is told it (the way the promote task gets it).
        step.name == "check" && contains(keys(var.bronze_read_environment), "HAI_READ_RAW_ROOT") ? [{ name = "HAI_CAPTURE_ROOT", value = "raw/" }] : [],
        step.name == "check" && var.alerts_topic_arn != null ? [{ name = "ALERTS_TOPIC_ARN", value = var.alerts_topic_arn }] : [],
        # The check phase sends the lineage events of the data dictionaries the load rebuilt, with the settings of the layer jobs' pin and upload containers.
        step.name == "check" ? local.layer_lineage_environment : []
      )
      secrets = concat(
        contains(["load", "inventory"], step.name) ? lookup(local.writer_parameters, local.bronze_role, []) : [],
        step.name == "check" ? local.layer_lineage_secrets : []
      )
      mountPoints = [
        { sourceVolume = "workspace", containerPath = "/workspace", readOnly = false },
        { sourceVolume = "tmp", containerPath = "/tmp", readOnly = false }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = var.log_group_name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = family
          mode                  = "non-blocking"
          max-buffer-size       = "16m"
        }
      }
    }
  ] }
  bronze_containers = local.bronze_family_containers["bronze"]
}
