variable "promote_enabled" {
  description = "Supply the inputs of the promotion host definition that model_promotion_dag launches. It reuses the training image, the execution role, the training task role and the MLflow administrator password, and it needs the jobs log group."
  type        = bool
  default     = true
  nullable    = false

  validation {
    condition     = !var.promote_enabled || (var.train_enabled && var.log_group_name == "${var.project_name}_jobs_${var.environment}")
    error_message = "The promotion task needs the training task registered and the merged platform jobs log group."
  }
}

variable "alerts_topic_arn" {
  description = "ARN of the platform alerts topic (the alerts_topic_arn output of infra/platform). The notify phase of the promote task publishes the outcome of a challenger to it, and its task role may publish to this one topic only. Null leaves the variable out of the definition, so the notify phase refuses by name."
  type        = string
  default     = null

  validation {
    condition     = var.alerts_topic_arn == null || can(regex("^arn:aws:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]{1,256}$", var.alerts_topic_arn))
    error_message = "Supply the ARN of an SNS topic: arn:aws:sns:<region>:<account>:<name>."
  }
}

locals {
  # Two steps after the volume hand-over: fetch the run's code, then run one phase. The promote task runs the phase its PHASE variable names (promote, research,
  # canary or notify), which the launch library sets for each step (config/orchestration/ecs_broker_jobs.json). The phase logs in to MLflow as the train step does.
  # The canary phase replays known rows against the model API with a key of its own, which the project's setup command creates (create_serving_secrets).
  # The training image has no shell: the init step and the phase are the step program of the image (services/hai/task_step.py) and the fetch runs the image's installer.
  promote_phase = ["training", "--cwd", "/workspace/code", "--", "$PHASE", "--run", "$RUN_ID"]
  promote_steps = [
    { name = "init", entry = local.task_step_entry, command = local.task_step_hand_over, secrets = [], variables = [] },
    { name = "fetch", entry = local.task_step_fetch.entry, command = local.task_step_fetch.command, secrets = [], variables = ["RUN_ID", "CODE_RUN_ID", "CODE_SHA256"] },
    {
      name    = "promote"
      entry   = local.task_step_entry
      command = local.promote_phase
      secrets = [
        { name = "MLFLOW_TRACKING_PASSWORD", valueFrom = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${var.mlflow_admin_password_name}" },
        { name = "MODEL_API_KEY", valueFrom = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter/${var.project_name}/canary_replay_model_api_key" }
      ]
      variables = ["RUN_ID", "CODE_SHA256", "TRAINING_PARAMETERS", "MLFLOW_TRACKING_URI", "PHASE"]
    },
  ]
  promote_containers = var.promote_enabled ? [
    for index, step in local.promote_steps : {
      name                   = step.name
      image                  = lookup(var.train_images, "training", "invalid")
      essential              = step.name == "promote"
      privileged             = false
      readonlyRootFilesystem = true
      user                   = step.name == "init" ? "0:0" : "10001:10001"
      workingDirectory       = "/workspace"
      entryPoint             = step.entry
      command                = step.command
      stopTimeout            = 90
      linuxParameters        = { capabilities = { add = [], drop = step.name == "init" ? local.host_init_drop : ["ALL"] }, initProcessEnabled = true }
      ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
      dependsOn              = index == 0 ? [] : [{ containerName = local.promote_steps[index - 1].name, condition = "SUCCESS" }]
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
        ],
        [for name in step.variables : { name = name, value = "" }],
        step.name == "promote" ? [{ name = "MLFLOW_TRACKING_USERNAME", value = "admin" }] : [],
        step.name == "promote" && var.alerts_topic_arn != null ? [{ name = "ALERTS_TOPIC_ARN", value = var.alerts_topic_arn }] : []
      )
      secrets = step.secrets
      mountPoints = [
        { sourceVolume = "workspace", containerPath = "/workspace", readOnly = false },
        { sourceVolume = "tmp", containerPath = "/tmp", readOnly = false }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = var.log_group_name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "promote"
          mode                  = "non-blocking"
          max-buffer-size       = "16m"
        }
      }
    }
  ] : []
}
