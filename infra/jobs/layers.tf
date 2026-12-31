variable "layer_jobs_enabled" {
  description = "Supply the inputs of the silver, gold and features host definitions. They need the spark, analytics and quality image digests, the execution role, each enabled layer's writer role and pair, the jobs log group and, for features, the feature store image and the host Redis address."
  type        = bool
  default     = true
  nullable    = false

  validation {
    condition = !var.layer_jobs_enabled || (
      alltrue([for name in ["analytics", "quality", "spark"] : contains(keys(var.images), name)]) &&
      contains(keys(var.job_role_arns), "execution") &&
      alltrue([for layer in var.layer_jobs : contains(keys(var.job_role_arns), "write_${layer}_task") && contains(keys(var.writer_parameter_names), "write_${layer}_task")]) &&
      (!contains(var.layer_jobs, "features") || contains(keys(var.train_images), "feature_store")) &&
      var.log_group_name != null
    )
    error_message = "Layer jobs need the three image digests, the execution role, the writer role and pair of every enabled layer, the feature store image for features and the jobs log group."
  }
}

variable "layer_jobs" {
  description = "The layers whose host definition can be registered while layer_jobs_enabled is true. Gold runs only after the silver publish passes, so the owner can register one layer at a time."
  type        = set(string)
  default     = ["silver", "gold", "features"]
  nullable    = false

  validation {
    condition     = length(setsubtract(var.layer_jobs, toset(["silver", "gold", "features"]))) == 0
    error_message = "Select only silver, gold or features."
  }
}

variable "extended_schema_load_enabled" {
  description = "Let the features job load a model set online at once when its table only gained columns over the schema of each Production model of the set. The same setting governs the release and the reload of a set. False keeps such a load held until every type is promoted to the new schema. Deploy a model API image that reads the covered schemas of the set marker before this is true: an older image answers 503 for the models on the old schema."
  type        = bool
  default     = false
  nullable    = false
}

locals {
  layer_jobs = var.layer_jobs_enabled ? var.layer_jobs : toset([])
  layer_roles = {
    silver   = "write_silver_task"
    gold     = "write_gold_task"
    features = "write_features_task"
  }
  # The container names and their empty variables equal config/orchestration/ecs_broker_jobs.json; a Terraform test compares them with the file.
  layer_run_variables = {
    silver = {
      fetch    = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256"]
      pin      = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "POLARIS_URI", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
      build    = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
      validate = ["RUN_ID", "CODE_RUN_ID", "HAI_DEADLINE_UTC"]
      verify   = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
      export   = ["RUN_ID", "CODE_RUN_ID", "HAI_DEADLINE_UTC"]
      publish  = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
      upload   = ["RUN_ID", "CODE_RUN_ID", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
    }
    gold = {
      fetch    = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256"]
      pin      = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "POLARIS_URI", "INPUT_RUN_ID", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
      build    = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
      validate = ["RUN_ID", "CODE_RUN_ID", "HAI_DEADLINE_UTC"]
      export   = ["RUN_ID", "CODE_RUN_ID", "HAI_DEADLINE_UTC"]
      publish  = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
      upload   = ["RUN_ID", "CODE_RUN_ID", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
      maintain = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "HAI_DEADLINE_UTC"]
    }
    # LAYER_PHASE tells a phase which one phase the launch runs: empty for a features build; release or reload for a launch whose only work is the last container,
    # feast, which then releases or reloads the online load of a model set instead of applying Feast (scripts/lakehouse/layer_run.py). ECS allows 10 containers
    # in a task definition, so the release and the reload are no container of their own. That launch has no pin and no feature set: it takes the model set
    # (RELEASE_MODEL) and, for a release, the features run (FEATURES_RUN) whose held online load it releases.
    features = {
      fetch    = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256"]
      pin      = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256", "POLARIS_URI", "INPUT_RUN_ID", "FEATURE_SET", "LAYER_PHASE", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
      build    = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "FEATURE_SET", "LAYER_PHASE", "HAI_DEADLINE_UTC"]
      validate = ["RUN_ID", "CODE_RUN_ID", "FEATURE_SET", "LAYER_PHASE", "HAI_DEADLINE_UTC"]
      export   = ["RUN_ID", "CODE_RUN_ID", "FEATURE_SET", "LAYER_PHASE", "HAI_DEADLINE_UTC"]
      publish  = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "FEATURE_SET", "LAYER_PHASE", "HAI_DEADLINE_UTC"]
      upload   = ["RUN_ID", "CODE_RUN_ID", "FEATURE_SET", "LAYER_PHASE", "LINEAGE_INVOCATION", "HAI_DEADLINE_UTC"]
      feast    = ["RUN_ID", "CODE_RUN_ID", "POLARIS_URI", "FEATURE_SET", "FEATURES_RUN", "RELEASE_MODEL", "LAYER_PHASE", "HAI_DEADLINE_UTC"]
    }
  }
  # The lineage events of a layer job (orchestration/job_lineage.py) leave from two containers only: the pin (the task's START, and its FAIL) and the upload (one
  # START and one COMPLETE per published table, and its FAIL). They hold the HTTP transport settings of the scheduler (the type value only tells the job that
  # they are HTTP settings, it imports no transport) at the host address, and the lineage bot token as an ECS secret of the shared job execution role. With
  # job_lineage_enabled false they hold neither, so the job sends nothing; the launch fills LINEAGE_INVOCATION either way, like every variable of the catalog.
  layer_lineage_phases = ["pin", "upload"]
  layer_lineage_environment = var.job_lineage_enabled ? [
    { name = "OPENLINEAGE__TRANSPORT__TYPE", value = "hai_lineage.http_transport.UtcHttpTransport" },
    { name = "OPENLINEAGE__TRANSPORT__URL", value = local.host_lineage_url },
  ] : []
  layer_lineage_secrets = var.job_lineage_enabled ? [
    { name = "OPENLINEAGE__TRANSPORT__AUTH__API_KEY", valueFrom = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${var.openmetadata_lineage_token_name}" },
  ] : []
  layer_driver = "cd /workspace/code && python -m scripts.lakehouse.layer_run %s --layer %s --run \"$RUN_ID\""
  # The task has no code before the first step. Its fetch downloads the staged archive, checks it against CODE_SHA256 and unpacks it (services/hai/stage_fetch.py); the
  # pin phase checks it again.
  layer_phase_images = { fetch = "spark", pin = "spark", build = "analytics", validate = "quality", verify = "spark", export = "quality", publish = "spark", upload = "spark", maintain = "spark", feast = "feature_store" }
  # The silver build reads the catalog through dbt, whose profile names the pair DBT_ENV_SECRET_POLARIS_CLIENT_ID and _SECRET so that dbt scrubs them from its logs.
  layer_build_secrets = [for item in local.reader_parameters : { name = "DBT_ENV_SECRET_${item.name}", valueFrom = item.valueFrom }]
  # Gold maintenance commits snapshot removal to the catalog, so it holds the gold writer pair; it is a gold phase only.
  layer_phase_secrets = {
    pin      = "reader"
    verify   = "reader"
    feast    = "reader"
    publish  = "writer"
    maintain = "writer"
  }
  layer_phases = {
    silver   = ["fetch", "pin", "build", "validate", "verify", "export", "publish", "upload"]
    gold     = ["fetch", "pin", "build", "validate", "export", "publish", "upload", "maintain"]
    features = ["fetch", "pin", "build", "validate", "export", "publish", "upload", "feast"]
  }
  # The init step and the Spark phases run in the Spark image, which keeps its shell. The phases of the analytics, quality and feature store images have no shell:
  # their entry point is the step program (/opt/hai/task_step.py in each of these images) with the same working folder and run variable.
  layer_shell_free_images = ["analytics", "quality", "feature_store"]
  layer_steps = {
    for layer in local.layer_jobs : layer => concat(
      [{ name = "init", entry = ["sh", "-c"], command = ["date +%s > /workspace/task_started && chown 10001:10001 /workspace /tmp /workspace/task_started"] }],
      [for phase in local.layer_phases[layer] : {
        name  = phase
        entry = contains(local.layer_shell_free_images, local.layer_phase_images[phase]) ? local.task_step_entry : ["sh", "-c"]
        command = contains(local.layer_shell_free_images, local.layer_phase_images[phase]) ? [
          "layer", "--cwd", "/workspace/code", "--", phase, "--layer", layer, "--run", "$RUN_ID"
          ] : [
          phase == "fetch" ? "timeout 1800 python -I ${local.stage_fetch_path}" : format(local.layer_driver, phase, layer)
        ]
      }]
    )
  }
  layer_containers = {
    for layer, steps in local.layer_steps : layer => [
      for index, step in steps : {
        name                   = step.name
        image                  = step.name == "init" ? lookup(var.images, "spark", "invalid") : (local.layer_phase_images[step.name] == "feature_store" ? lookup(var.train_images, "feature_store", "invalid") : lookup(var.images, local.layer_phase_images[step.name], "invalid"))
        essential              = index == length(steps) - 1
        privileged             = false
        readonlyRootFilesystem = true
        user                   = step.name == "init" ? "0:0" : "10001:10001"
        workingDirectory       = "/workspace"
        entryPoint             = step.entry
        command                = step.command
        stopTimeout            = 90
        linuxParameters        = { capabilities = { add = [], drop = step.name == "init" ? local.host_init_drop : ["ALL"] }, initProcessEnabled = true }
        ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
        dependsOn              = index == 0 ? [] : [{ containerName = steps[index - 1].name, condition = "SUCCESS" }]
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
            # The spill folders are paths. The Spark heap, the DuckDB memory, the threads and the DuckDB spill cap are derived from the capacity of the task when a
            # phase starts (scripts/lakehouse/task_capacity.py), so no value here fixes them.
            { name = "HAI_SPARK_LOCAL_DIRECTORY", value = "/workspace/spill" },
            { name = "HAI_DUCKDB_TEMP_DIRECTORY", value = "/workspace/duckdb_spill" },
          ],
          [for name in lookup(local.layer_run_variables[layer], step.name, []) : { name = name, value = "" }],
          step.name == "feast" ? [
            { name = "FEAST_PROFILE", value = "aws" },
            { name = "FEAST_REGISTRY_BUCKET", value = var.data_bucket_name },
          ] : [],
          step.name == "feast" && var.extended_schema_load_enabled ? [{ name = "EXTENDED_SCHEMA_LOAD", value = "true" }] : [],
          contains(local.layer_lineage_phases, step.name) ? local.layer_lineage_environment : []
        )
        secrets = concat(
          layer == "silver" && step.name == "build" ? local.layer_build_secrets : (lookup(local.layer_phase_secrets, step.name, "") == "reader" ? local.reader_parameters : (lookup(local.layer_phase_secrets, step.name, "") == "writer" ? lookup(local.writer_parameters, local.layer_roles[layer], []) : [])),
          contains(local.layer_lineage_phases, step.name) ? local.layer_lineage_secrets : []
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
            awslogs-stream-prefix = layer
            mode                  = "non-blocking"
            max-buffer-size       = "16m"
          }
        }
      }
    ]
  }
}

# A phase that exits with an error does not stop the task: the phases after it wait for its success and never start, and the one essential container (the last
# phase) never runs, so the task stays PENDING until somebody stops it. The guard is a second essential container with no dependency. It reads the task metadata
# endpoint and exits with an error as soon as a phase has failed, which stops the whole task (services/hai/task_guard.py, which the Spark image holds at /opt/hai/task_guard.py). It also ends the task 900 seconds
# after the job deadline of the job catalog (config/orchestration/ecs_broker_jobs.json), so a hand-started task has a limit too. The deadline counts from the init
# container and covers the fetch phase and every other phase, so the order is: the driver stops a phase at the deadline, the guard stops the task 900 seconds later
# and the owner's last resort in the guide is 900 seconds after that. The driver also derives the time of the features build from the deadline that is left.
locals {
  layer_guard_seconds = { for layer in local.layer_jobs : layer => jsondecode(file("${path.module}/../../config/orchestration/ecs_broker_jobs.json")).jobs[layer].deadline_seconds + 900 }
  layer_guards = {
    for layer in local.layer_jobs : layer => {
      name                   = "guard"
      image                  = lookup(var.images, "spark", "invalid")
      essential              = true
      privileged             = false
      readonlyRootFilesystem = true
      user                   = "10001:10001"
      entryPoint             = ["python", "-I"]
      command                = ["/opt/hai/task_guard.py"]
      stopTimeout            = 5
      linuxParameters        = { capabilities = { add = [], drop = ["ALL"] }, initProcessEnabled = true }
      ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
      dependsOn              = []
      environment = [
        { name = "GUARD_SECONDS", value = tostring(local.layer_guard_seconds[layer]) },
        { name = "GUARD_INTERVAL_SECONDS", value = "10" },
        { name = "PYTHONDONTWRITEBYTECODE", value = "1" },
      ]
      secrets     = []
      mountPoints = []
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = var.log_group_name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = layer
          mode                  = "non-blocking"
          max-buffer-size       = "16m"
        }
      }
    }
  }
}
