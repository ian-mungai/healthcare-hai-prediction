variable "host_jobs_enabled" {
  description = "Register the host definition of each selected job family: an EC2 bridge task definition named <project>_job_<family>_host_<environment> for the host capacity provider. Every job runs on the host, so the stack registers no other kind of job definition."
  type        = bool
  default     = true
  nullable    = false
}

variable "host_jobs" {
  description = "The job families whose host definition is registered while host_jobs_enabled is true. Each needs the inputs of its containers: the images, the roles, the parameter names and its own enable flag."
  type        = set(string)
  default     = ["bronze", "bronze_stage", "drift", "features", "features_m1", "features_m2", "features_m3", "features_m4", "features_m5", "features_m6", "gold", "metadata", "promote", "serve", "silver", "source_objects", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
  nullable    = false

  validation {
    condition     = alltrue([for family in var.host_jobs : contains(var.host_jobs, lookup(local.host_set_families, family, family))])
    error_message = "A model set family (features_m1 to features_m6) is registered only with the features family and a training family (train_m1, train_m2, train_m4, train_m5, train_m6) only with the train family: it has the containers and roles of that job."
  }

  validation {
    condition     = length(setsubtract(var.host_jobs, toset(local.host_families))) == 0
    error_message = "Select only the eleven job families (bronze, bronze_stage, drift, features, gold, metadata, promote, serve, silver, source_objects and train), the six model sets features_m1 to features_m6 and the training families train_m1, train_m2, train_m4, train_m5 and train_m6."
  }

  validation {
    condition     = !var.host_jobs_enabled || alltrue([for family in var.host_jobs : lookup(local.host_source_ready, lookup(local.host_set_families, family, family), false)])
    error_message = "Every selected family needs its own enable flag and inputs (layer_jobs_enabled with the layer in layer_jobs, bronze_job_enabled (also for bronze_stage and source_objects), train_enabled, drift_enabled, promote_enabled or serve_enabled) and, for metadata, the ingestion image, the catalog roles and the jobs log group."
  }
}

variable "host_scratch_root" {
  description = "Folder on the host's scratch volume: /data/job_scratch, where boot mounts that volume, or a folder inside it. Each family gets <root>/<family>/<volume> for its task volumes. The job wipes it at start and after success."
  type        = string
  default     = "/data/job_scratch"
  nullable    = false

  validation {
    condition     = can(regex("^/data/job_scratch(/[A-Za-z0-9_]([A-Za-z0-9_./-]*[A-Za-z0-9_])?)?$", var.host_scratch_root)) && !strcontains(var.host_scratch_root, "..") && !strcontains(var.host_scratch_root, "//")
    error_message = "Use /data/job_scratch, where boot mounts the scratch volume, or a folder inside it, without a trailing slash, a parent step or a double slash. Any other folder is on the snapshotted data volume."
  }
}

variable "host_job_memory_mib" {
  description = "Memory MiB of every host job, the publisher included: the services stack output host_job_memory_mib (its host job cap host_job_cap_mib, which fits the memory the always-on services leave), rendered by scripts/infrastructure/render_jobs_config.py. A family without a row of its own in config/orchestration/host_jobs.json gets the whole room and its engines derive their limits from their task."
  type        = number
  default     = null
  nullable    = true

  validation {
    condition     = var.host_job_memory_mib == null ? !(var.host_jobs_enabled || var.publisher_job_enabled) : (var.host_job_memory_mib >= 4096 && var.host_job_memory_mib < 32768 && var.host_job_memory_mib == floor(var.host_job_memory_mib))
    error_message = "Host jobs and the publisher need host_job_memory_mib from the services stack output: a whole number of MiB from 4096 up to below the 32768 MiB host."
  }
}

variable "host_capacity_binding" {
  description = "The services stack output host_capacity_binding, rendered by scripts/infrastructure/render_jobs_config.py: job_memory_mib=<host_job_memory_mib> usable_memory_mib=<n> system_reserve_mib=<n> service_reservations_mib=<n>. The init container of every host revision, the publisher's included, carries it as the label hai.host_capacity, and the launch preflight runs a host job only from a revision bound to the current usable-memory inputs (owner decision A, Nov 10 2026)."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.host_capacity_binding == null ? !(var.host_jobs_enabled || var.publisher_job_enabled) : try(
      [for parts in [regex("^job_memory_mib=([1-9][0-9]*) usable_memory_mib=([1-9][0-9]*) system_reserve_mib=([0-9]+) service_reservations_mib=([0-9]+)$", var.host_capacity_binding)] :
      tonumber(parts[0]) <= tonumber(parts[1]) - tonumber(parts[2]) - tonumber(parts[3])][0],
      false
    )
    error_message = "Host jobs and the publisher need host_capacity_binding from the services stack output: job_memory_mib=<n> usable_memory_mib=<n> system_reserve_mib=<n> service_reservations_mib=<n>, where the job memory is at most the usable memory less the reserve and the reservations."
  }
}

variable "host_private_ip" {
  description = "Private IPv4 address of the container host: the platform stack's host_private_ip output, which scripts/infrastructure/render_jobs_config.py reads, never typed by hand and never part of the reviewed preparation file. The bridge tasks reach the host's services at this address (the persistent OpenMetadata catalog on port 8585, path /api) and the host firewall opens the catalog port for it. Loopback is the task's own address in bridge mode, and the bridge gateway is not one of the addresses the firewall rules name. Required while the metadata host task is selected."
  type        = string
  default     = null

  validation {
    condition = var.host_private_ip == null ? !(var.host_jobs_enabled && contains(var.host_jobs, "metadata")) : try(
      [
        for captures in [regex("^(([0-9]{1,3})\\.([0-9]{1,3})\\.([0-9]{1,3})\\.([0-9]{1,3}))$", var.host_private_ip)] : [
          for octets in [[for part in slice(captures, 1, 5) : tonumber(part)]] : (
            alltrue([for octet in octets : octet <= 255]) &&
            captures[0] == format("%d.%d.%d.%d", octets...) &&
            (octets[0] == 10 || (octets[0] == 172 && octets[1] >= 16 && octets[1] <= 31) || (octets[0] == 192 && octets[1] == 168))
          )
        ][0]
      ][0],
      false
    )
    error_message = "Supply the platform output host_private_ip: a private IPv4 address in 10.0.0.0/8, 172.16.0.0/12 or 192.168.0.0/16 with octets from 0 to 255 and no leading zero, while the metadata host task is selected, because the task sends its bot token to the catalog there."
  }
}

variable "host_repo_path" {
  description = "Absolute host path of the repository checkout that the metadata host task mounts read-only to run the ingestion script and read its configuration. Use the checkout that Airflow mounts. Required while the metadata host task is selected."
  type        = string
  default     = "/data/repo"

  validation {
    condition     = var.host_repo_path == null ? !(var.host_jobs_enabled && contains(var.host_jobs, "metadata")) : can(regex("^/[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$", var.host_repo_path)) && !strcontains(var.host_repo_path, "..")
    error_message = "Supply an absolute path without a trailing slash or a parent step while the metadata host task is selected."
  }
}

locals {
  # The persistent catalog on the host: always port 8585, path /api, at the address of the platform output.
  host_catalog_api = var.host_private_ip == null ? null : "http://${var.host_private_ip}:8585/api"
  # The same catalog without the path: the lineage events of the layer jobs go to its OpenLineage route, which the sender appends.
  host_lineage_url = var.host_private_ip == null ? null : "http://${var.host_private_ip}:8585"
  host_families    = concat(["bronze", "bronze_stage", "drift", "features", "gold", "metadata", "promote", "serve", "silver", "source_objects", "train"], keys(local.host_set_families))
  # The capacity provider that infra/platform registers: format("<project>_%s_<environment>", "host").
  host_provider = "${var.project_name}_host_${var.environment}"
  # The host has 4096 CPU units. Jobs share 3072 of them: a family without a row of its own gets all 3072 units and the host job cap (host_job_memory_mib, from the services stack).
  # A job derives its threads, memory and spill cap from these task-level limits when it starts, so the host rewrites no engine value.
  host_cpu_cap    = 3072
  host_memory_cap = var.host_job_memory_mib
  # The init container of every host revision carries the capacity binding it was sized from; orchestration/ecs_preflight.py reads this label.
  host_capacity_label = "hai.host_capacity"
  # The two volumes of every job become host folders; a volume that is not named here keeps its own name as the folder.
  host_volume_directories = { workspace = "work" }
  host_source_ready = {
    silver   = var.layer_jobs_enabled && contains(var.layer_jobs, "silver")
    gold     = var.layer_jobs_enabled && contains(var.layer_jobs, "gold")
    features = var.layer_jobs_enabled && contains(var.layer_jobs, "features")
    bronze   = var.bronze_job_enabled
    # The stage job and the inventory job run the bronze image under the bronze role, so they need the bronze inputs and no flag of their own.
    bronze_stage   = var.bronze_job_enabled
    source_objects = var.bronze_job_enabled
    train          = var.train_enabled
    drift          = var.drift_enabled
    promote        = var.promote_enabled
    serve          = var.serve_enabled
    metadata       = contains(keys(var.openmetadata_images), "ingestion") && contains(keys(var.openmetadata_roles), "execution") && contains(keys(var.openmetadata_roles), "openmetadata_task") && var.log_group_name != null
  }
  # Roles and network class of each host definition (the class of config/orchestration/ecs_broker_jobs.json, which a Terraform test compares).
  host_specs = {
    silver       = { execution = lookup(var.job_role_arns, "execution", ""), task_key = local.layer_roles.silver, task = lookup(var.job_role_arns, local.layer_roles.silver, ""), network = "lakehouse" }
    gold         = { execution = lookup(var.job_role_arns, "execution", ""), task_key = local.layer_roles.gold, task = lookup(var.job_role_arns, local.layer_roles.gold, ""), network = "lakehouse" }
    features     = { execution = lookup(var.job_role_arns, "execution", ""), task_key = local.layer_roles.features, task = lookup(var.job_role_arns, local.layer_roles.features, ""), network = "lakehouse" }
    bronze       = { execution = lookup(var.job_role_arns, "execution", ""), task_key = local.bronze_role, task = lookup(var.job_role_arns, local.bronze_role, ""), network = "lakehouse" }
    bronze_stage = { execution = lookup(var.job_role_arns, "execution", ""), task_key = local.bronze_role, task = lookup(var.job_role_arns, local.bronze_role, ""), network = "lakehouse" }
    source_objects = {
      execution = lookup(var.job_role_arns, "execution", ""), task_key = local.bronze_role, task = lookup(var.job_role_arns, local.bronze_role, ""), network = "lakehouse"
    }
    train    = { execution = lookup(var.train_roles, "execution", ""), task_key = "train_task", task = lookup(var.train_roles, "train_task", ""), network = "training" }
    drift    = { execution = lookup(var.drift_roles, "execution", ""), task_key = "drift_task", task = lookup(var.drift_roles, "drift_task", ""), network = "training" }
    promote  = { execution = lookup(var.train_roles, "execution", ""), task_key = "train_task", task = lookup(var.train_roles, "train_task", ""), network = "training" }
    serve    = { execution = lookup(var.train_roles, "execution", ""), task_key = "serve_task", task = lookup(var.serve_roles, "serve_task", ""), network = "training" }
    metadata = { execution = lookup(var.openmetadata_roles, "execution", ""), task_key = "openmetadata_task", task = lookup(var.openmetadata_roles, "openmetadata_task", ""), network = "lakehouse" }
  }
  host_selected = {
    for family, spec in merge(local.host_specs, { for family, base in local.host_set_families : family => local.host_specs[base] }) : family => spec
    if var.host_jobs_enabled && contains(var.host_jobs, family) && contains(var.host_jobs, lookup(local.host_set_families, family, family))
  }
  host_layer_containers = { for layer in local.layer_jobs : layer => concat(local.layer_containers[layer], [local.layer_guards[layer]]) }
  host_job_containers = merge(local.host_layer_containers, {
    bronze         = local.bronze_containers
    bronze_stage   = local.bronze_family_containers["bronze_stage"]
    source_objects = local.bronze_family_containers["source_objects"]
    train          = local.train_containers
    drift          = local.drift_containers
    promote        = local.promote_containers
    serve          = local.serve_containers
    metadata       = local.host_metadata_containers
  })
  host_source_containers = merge(local.host_job_containers, { for family, base in local.host_set_families : family => lookup(local.host_job_containers, base, []) })
  # The persistent catalog runs as a service on the host. The metadata job is only its client: after the init step, one container sends the Glue mirror and dbt metadata to the catalog API.
  host_repo_mount = "/opt/hai/repo"
  host_metadata_mounts = [
    { sourceVolume = "workspace", containerPath = "/workspace", readOnly = false },
    { sourceVolume = "tmp", containerPath = "/tmp", readOnly = false },
  ]
  host_metadata_log = {
    logDriver = "awslogs"
    options = {
      awslogs-group         = var.log_group_name
      awslogs-region        = var.aws_region
      awslogs-stream-prefix = "metadata"
      mode                  = "non-blocking"
      max-buffer-size       = "16m"
    }
  }
  # The init step of the metadata job is the one every other job has: it runs as root, so the common host wipe below deletes what the last attempt left and hands the two folders to the job user.
  host_metadata_containers = [
    {
      name                   = "init"
      image                  = lookup(var.openmetadata_images, "ingestion", "invalid")
      essential              = false
      privileged             = false
      readonlyRootFilesystem = true
      user                   = "0:0"
      workingDirectory       = "/workspace"
      entryPoint             = ["sh", "-c"]
      command                = ["chown 10001:10001 /workspace /tmp"]
      stopTimeout            = 60
      linuxParameters        = { capabilities = { add = [], drop = local.host_init_drop }, initProcessEnabled = true }
      ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
      dependsOn              = []
      environment            = []
      secrets                = []
      mountPoints            = local.host_metadata_mounts
      logConfiguration       = local.host_metadata_log
    },
    {
      name                   = "ingest"
      image                  = lookup(var.openmetadata_images, "ingestion", "invalid")
      essential              = true
      privileged             = false
      readonlyRootFilesystem = true
      user                   = "10001:0" # group 0 reads the image's Python environment, which the airflow user's home folder keeps at mode 770 airflow:root; boto3 and the metadata command are there
      workingDirectory       = local.host_repo_mount
      entryPoint             = ["sh", "-c"]
      command                = ["python -m scripts.infrastructure.openmetadata_host_ingest --config-dir ${local.host_repo_mount}/config/metadata/ingestion --work-dir /workspace glue dbt raw_files mlflow mlmodel_edges dictionary_edges lineage_check"]
      stopTimeout            = 60
      linuxParameters        = { capabilities = { add = [], drop = ["ALL"] }, initProcessEnabled = true }
      ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
      dependsOn              = [{ containerName = "init", condition = "SUCCESS" }]
      environment = concat(local.om_common_environment, [
        { name = "OM_API", value = coalesce(local.host_catalog_api, "unset") },
        { name = "RUN_ID", value = "" },
        { name = "POLARIS_URI", value = "" },
        # The ID of the features run whose chain the dbt source ingests. The launch fills it from the metadata DAG's required features_run parameter; the task
        # refuses an empty value and never falls back to a latest run (scripts/infrastructure/openmetadata_host_ingest.py).
        { name = "FEATURES_RUN", value = "" },
        # The MLflow source and the model edge step read the registry as the read-only metadata_reader: the launch fills the registry address (the host's private
        # address on port 5100), the user name is fixed here and the password is the secret below (scripts/infrastructure/mlflow_reader_setup.py creates both).
        { name = "MLFLOW_TRACKING_URI", value = "" },
        { name = "MLFLOW_TRACKING_USERNAME", value = "metadata_reader" },
      ])
      secrets = [
        { name = "OM_INGESTION_TOKEN", valueFrom = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${var.openmetadata_ingestion_token_name}" },
        { name = "MLFLOW_TRACKING_PASSWORD", valueFrom = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${var.mlflow_metadata_reader_password_name}" },
      ]
      mountPoints      = concat(local.host_metadata_mounts, [{ sourceVolume = "repo", containerPath = local.host_repo_mount, readOnly = true }])
      logConfiguration = local.host_metadata_log
    },
  ]
  # A host folder keeps what the last job left, so the init step of each job first deletes the contents of its two folders. Root can
  # delete the job user's files only with DAC_OVERRIDE and FOWNER, so the init step keeps those two and drops the rest of the default list.
  # Host bind mounts are created owned by root, and the job user is 10001: the init step then hands the two volumes to the job user.
  #
  # The same deletion ends the last phase of the job, after the whole phase has succeeded. A task stops as soon as its essential container
  # ends, so a later container would never start, and that is why the phase runs the deletion itself: the group keeps the phase command
  # unchanged, && makes the deletion follow only an exit code of zero, and a failed phase leaves its files for diagnosis until the next job
  # of the family wipes them at its start. Both deletions name only /workspace and /tmp, the mounts of the family's own two folders.
  host_scratch_wipe = "find /workspace /tmp -mindepth 1 -delete"
  host_init_wipe    = "${local.host_scratch_wipe} && "
  # A container of a hardened image has no shell and no find or chown, so the same deletion is an option of its step program (services/hai/task_step.py), placed
  # before the target: the init container empties the two folders first, and the last phase empties them after the phase ended with status 0.
  host_wipe_first = ["--wipe-first", "/workspace", "--wipe-first", "/tmp"]
  host_wipe_after = ["--wipe-after", "/workspace", "--wipe-after", "/tmp"]
  # The step program is the command of every container of these images except the fetch. Every job image holds it at /opt/hai/task_step.py (services/hai/task_step.py,
  # copied in the final stage), so no container depends on the code archive: a publisher retry reuses the archive of its original run, and an older archive has
  # no copy of it. The init container hands the two folders to the job user as chown did. The fetch runs the installer that the training image holds. The
  # publisher, layer and bronze jobs fetch the staged code archive with /opt/hai/stage_fetch.py (services/hai/stage_fetch.py), which the analytics and Spark images hold.
  # The step starts through /opt/hai/subreaper_exec (services/hai/subreaper_exec.go, in each image that holds the step), which makes it the child subreaper of
  # everything its program starts and replaces itself with it; the step refuses to run its program when it is not one.
  stage_fetch_path    = "/opt/hai/stage_fetch.py"
  task_step_path      = "/opt/hai/task_step.py"
  task_step_entry     = ["/opt/hai/subreaper_exec", "python", "-I", local.task_step_path]
  task_step_fetch     = { entry = ["python", "-I"], command = ["/opt/hai/fetch_code.py"] }
  task_step_hand_over = ["none", "--owner", "10001:10001", "--chown", "/workspace", "--chown", "/tmp"]
  host_init_drop      = ["FSETID", "MKNOD", "NET_RAW", "SETGID", "SETUID", "SETFCAP", "SETPCAP", "NET_BIND_SERVICE", "SYS_CHROOT", "KILL", "AUDIT_WRITE"]
  host_phase_names = {
    for family in keys(local.host_selected) : family => [for container in lookup(local.host_source_containers, family, []) : container.name if container.name != "guard"]
  }
  host_last_phase = { for family, names in local.host_phase_names : family => length(names) > 0 ? names[length(names) - 1] : "" }
  # The job code pushes its own metrics to the Pushgateway on the host (scripts/metrics_push.py): the address is the host private IP and port 9091, and the job
  # family is the family name, or the family it is like. A model set also names its set (m1 to m6) so each set has its own Pushgateway group; a training family groups by the model of its own parameters. No address leaves the containers as they were. The environment adds no container.
  host_metrics_environment = {
    for family in keys(local.host_selected) : family => var.host_private_ip == null ? [] : concat(
      [
        { name = "PUSHGATEWAY_URL", value = "http://${var.host_private_ip}:9091" },
        { name = "HAI_JOB", value = contains(["bronze_stage", "source_objects"], family) ? "bronze" : lookup(local.host_set_families, family, family) },
      ],
      lookup(local.host_set_families, family, "") == "features" ? [{ name = "HAI_JOB_SET", value = trimprefix(family, "features_") }] : []
    )
  }
  # A set with the short names has no such variable, so its task definitions stay what they are.
  host_glue_environment = var.glue_name_format == "%s" ? [] : [{ name = "HAI_GLUE_NAME_FORMAT", value = var.glue_name_format }]
  host_containers = {
    for family in keys(local.host_selected) : family => [
      for container in lookup(local.host_source_containers, family, []) : merge(
        container,
        { environment = concat(lookup(container, "environment", []), local.host_metrics_environment[family], local.host_glue_environment) },
        { for key, value in {
          command      = contains(container.entryPoint, "sh") ? tolist([format("%s%s", local.host_init_wipe, container.command[0])]) : tolist(concat(local.host_wipe_first, container.command))
          dockerLabels = { (local.host_capacity_label) = local.host_family_binding[family] }
        } : key => value if container.name == "init" },
        { for key, value in {
          command = contains(container.entryPoint, "sh") ? tolist([format("(%s) && %s", container.command[0], local.host_scratch_wipe)]) : tolist(concat(local.host_wipe_after, container.command))
        } : key => value if container.name == local.host_last_phase[family] }
      )
    ]
  }
  host_volumes = {
    for family in keys(local.host_selected) : family => {
      for name in distinct(flatten([for container in local.host_containers[family] : [for mount in container.mountPoints : mount.sourceVolume]])) :
      name => name == "repo" ? coalesce(var.host_repo_path, "/unset") : "${var.host_scratch_root}/${family}/${lookup(local.host_volume_directories, name, name)}"
    }
  }
  host_resources = {
    for family, spec in local.host_selected : family => {
      cpu    = local.host_family_cpu[family]
      memory = local.host_family_memory[family]
    }
  }
  host_run_variables = {
    silver         = local.layer_run_variables.silver
    gold           = local.layer_run_variables.gold
    features       = local.layer_run_variables.features
    bronze         = local.bronze_run_variables
    bronze_stage   = local.bronze_stage_run_variables
    source_objects = local.source_objects_run_variables
    train          = local.train_run_variables
    drift          = local.drift_run_variables
    promote        = { for step in local.promote_steps : step.name => step.variables if length(step.variables) > 0 }
    serve          = { for step in local.serve_steps : step.name => step.variables if length(step.variables) > 0 }
    metadata       = { ingest = ["RUN_ID", "POLARIS_URI", "FEATURES_RUN", "MLFLOW_TRACKING_URI"] }
  }
  host_dry_run = {
    silver   = { variable = "LAYER_DRY_RUN", value = "1" }
    gold     = { variable = "LAYER_DRY_RUN", value = "1" }
    features = { variable = "LAYER_DRY_RUN", value = "1" }
    bronze   = { variable = "BRONZE_DRY_RUN", value = "1" }
  }
}

resource "aws_ecs_task_definition" "host" {
  for_each = local.host_selected

  family                   = format(local.name, "job_${each.key}_host")
  requires_compatibilities = ["EC2"]
  network_mode             = "bridge"
  cpu                      = tostring(local.host_resources[each.key].cpu)
  memory                   = tostring(local.host_resources[each.key].memory)
  execution_role_arn       = each.value.execution
  task_role_arn            = each.value.task
  container_definitions    = jsonencode(local.host_containers[each.key])
  skip_destroy             = true
  enable_fault_injection   = false
  tags                     = local.tags

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  lifecycle {
    # A replacement registers the new revision before it retires the old one, so a registration that ECS refuses keeps the old revision in the state. skip_destroy keeps it in ECS.
    create_before_destroy = true

    precondition {
      condition     = try(regex("^job_memory_mib=([0-9]+) ", var.host_capacity_binding)[0], "") == tostring(var.host_job_memory_mib)
      error_message = "The capacity binding gives another job memory than host_job_memory_mib. Render both from the same services output with render_jobs_config."
    }

    precondition {
      condition     = local.host_family_memory[each.key] <= local.host_memory_cap && local.host_family_cpu[each.key] <= local.host_cpu_cap
      error_message = "A host family may not reserve more than the job room: its row in config/orchestration/host_jobs.json asks for more memory than host_job_memory_mib or more than 3072 CPU units."
    }
  }

  dynamic "volume" {
    for_each = local.host_volumes[each.key]
    content {
      name                = volume.key
      host_path           = volume.value
      configure_at_launch = false
    }
  }
}

module "host_flow" {
  source      = "../services/tests/flow"
  definitions = { for family, task in aws_ecs_task_definition.host : "host_${family}" => task.container_definitions }
  tasks = {
    for family, task in aws_ecs_task_definition.host : "host_${family}" => {
      for attribute, value in task : attribute => try(tolist(value), value)
      if attribute != "container_definitions" && !contains(local.task_attributes_assigned_at_apply, attribute)
    }
  }
}

output "host_task_definition_arns" {
  description = "Registered host task revisions, keyed by family. Null while host_jobs_enabled is false."
  value       = var.host_jobs_enabled ? { for family, task in aws_ecs_task_definition.host : family => task.arn } : null
}

output "host_container_definitions" {
  description = "Complete container JSON of each host task, keyed by family, for review and mocked plan assertions."
  value       = var.host_jobs_enabled ? { for family, task in aws_ecs_task_definition.host : family => task.container_definitions } : null
}

output "host_secret_flow" {
  description = "Secret-flow and pin results of the shared flow module for the host tasks."
  value = var.host_jobs_enabled ? {
    violations             = module.host_flow.violations
    alias_chains_converged = module.host_flow.alias_chains_converged
    containers_checked     = module.host_flow.containers_checked
    mutation_mismatches    = module.host_flow.mutation_mismatches
    mutations_checked      = module.host_flow.mutations_checked
  } : null
}

output "host_run_tasks" {
  description = "What the launcher's run-task call needs for each registered host task. The call sends the capacity provider strategy and no network configuration. Registration starts nothing."
  value = var.host_jobs_enabled ? {
    for family, task in aws_ecs_task_definition.host : family => {
      task_definition       = task.family
      task_role_key         = local.host_selected[family].task_key
      capacity_provider     = local.host_provider
      network_mode          = "bridge"
      network               = local.host_selected[family].network
      propagate_tags        = "TASK_DEFINITION"
      container_environment = local.host_run_variables_of[family]
      dry_run_variable      = try(local.host_dry_run_of[family].variable, null)
      dry_run_value         = try(local.host_dry_run_of[family].value, null)
      scratch               = local.host_volumes[family]
    }
  } : null
}

output "host_dispatch_contract" {
  description = "Where a host job runs and what bounds it. The host firewall bounds the network, so the contract carries each family's class and no security group. Registration dispatches nothing."
  value = var.host_jobs_enabled ? {
    capacity_provider = local.host_provider
    network_mode      = "bridge"
    propagate_tags    = "TASK_DEFINITION"
    jobs_at_a_time    = 1
    cpu_units_cap     = local.host_cpu_cap
    memory_mib_cap    = local.host_memory_cap
    family_cpu_units  = local.host_family_cpu
    family_memory_mib = local.host_family_memory
    families          = sort(keys(local.host_selected))
    family_networks   = { for family, spec in local.host_selected : family => spec.network }
    writers = {
      for family, spec in local.host_selected : family => {
        task_role_key   = spec.task_key
        parameter_names = lookup(var.writer_parameter_names, spec.task_key, [])
      }
      if startswith(spec.task_key, "write_")
    }
  } : null
}
