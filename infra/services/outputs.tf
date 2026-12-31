output "service_names" {
  description = "ECS service name of each control-plane service."
  value       = merge({ for key, service in aws_ecs_service.service : key => service.name }, { for key, service in aws_ecs_service.catalog : key => service.name }, { for key, service in aws_ecs_service.serving : key => service.name })

  # A first services apply that stopped is repeated as a first apply only while this output is still to be created, so it waits for the one-shot definitions too.
  depends_on = [aws_ecs_task_definition.one_shot]
}

output "task_definition_arns" {
  description = "Task definition ARN of each control-plane service and of the one-shot host preparation and Polaris bootstrap tasks."
  value       = merge({ for key, definition in aws_ecs_task_definition.service : key => definition.arn }, { for key, definition in aws_ecs_task_definition.one_shot : key => definition.arn })
}

output "parameter_names_used" {
  description = "Every Parameter Store name the task definitions read; the execution role needs ssm:GetParameters on exactly these."
  value       = local.secret_names_used
}

output "serving_parameter_arns_used" {
  description = "The Parameter Store ARNs the model API and dashboard task definitions inject: the serving execution role reads exactly these."
  value       = local.serving_secret_arns
}

output "control_plane_parameter_arns_used" {
  description = "The Parameter Store ARNs the other task definitions inject, the model API's Redis password among them because the Redis task creates its user from it: the shared execution role reads these."
  value       = local.other_secret_arns
}

output "parameter_arns_used" {
  description = "The full Parameter Store ARNs the task definitions inject (arn:aws:ssm:<region>:<account>:parameter/<name without its leading slash>), built from the names."
  value       = local.secret_arns_used
}

output "one_shot_run_task" {
  description = "Arguments for each manual aws ecs run-task call. IAM requires the explicit Project request tag. Propagation also copies the task definition tags."
  value = {
    for key, definition in aws_ecs_task_definition.one_shot : key => {
      cluster                 = var.cluster_name
      task_definition         = definition.family
      capacity_provider       = var.ec2_capacity_provider_name
      propagate_tags          = local.task_tag_source
      enable_ecs_managed_tags = true
      tags                    = { Project = var.project_tag }
    }
  }
}

output "host_ports_reachable_from_jobs" {
  description = "Host ports the foundation security group opens to the job tasks: Polaris REST (8181), Redis (6379), while mlflow_enabled is true MLflow (5100) while openmetadata_persistent_enabled is true the OpenMetadata API (8585) and while monitoring_enabled is true the Pushgateway (9091), where each host job pushes its own metrics, and while model_api_enabled is true the model API (8000), against which the canary phase of the promote job replays known rows. Every other port is loopback or closed."
  value       = merge({ polaris = 8181, redis = 6379 }, var.mlflow_enabled ? { mlflow = 5100 } : {}, local.om_on ? { openmetadata = local.om_api_port } : {}, var.monitoring_enabled ? { pushgateway = 9091 } : {}, var.model_api_enabled ? { model_api = local.model_api_port } : {})
}

output "reserved_memory_mib" {
  description = "Sum of the memory reservations of the always-on control-plane containers."
  value       = local.reserved_memory_mib
}

output "host_job_memory_mib" {
  description = "Memory MiB one job gets on the host: the host job cap host_job_cap_mib. It must fit the room that the usable (ECS registered) memory leaves after the safety margin host_system_reserve_mib and the always-on service reservations. render_jobs_config passes it to the jobs stack as host_job_memory_mib."
  value       = local.host_job_memory_mib

  precondition {
    condition     = local.host_job_memory_mib >= var.host_job_memory_floor_mib
    error_message = "The host job cap host_job_cap_mib is below host_job_memory_floor_mib, the smallest job memory the services may leave."
  }

  precondition {
    condition     = local.host_job_memory_mib + local.reserved_memory_mib + var.host_system_reserve_mib <= var.host_usable_memory_mib
    error_message = "The host job cap host_job_cap_mib, the always-on service reservations and the safety margin together exceed the memory ECS can place on the host. Lower host_job_cap_mib or the reservations."
  }
}

output "host_capacity_binding" {
  description = "The host capacity binding: job_memory_mib=<host_job_memory_mib> usable_memory_mib=<n> system_reserve_mib=<n> service_reservations_mib=<n>. render_jobs_config passes it to the jobs stack, which labels the init container of every host revision with it (hai.host_capacity); the launch preflight refuses a host revision whose label does not carry the current usable-memory inputs (owner decision A, Nov 10 2026)."
  value       = local.host_capacity_binding
}

output "container_definitions" {
  description = "The container definitions JSON of every task definition, keyed by task name, for review and for the secret-flow test."
  value       = { for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : key => definition.container_definitions }
}

locals {
  # AWS or the provider assigns these at apply, so they are unknown at plan and are not configuration.
  task_attributes_assigned_at_apply = ["arn", "arn_without_revision", "id", "region", "revision", "tags_all"]
}

output "task_definition_settings" {
  description = "Every configured attribute of every task definition except container_definitions (see container_definitions), keyed by task name, for the approval pin. Nothing is picked by name: only the attributes AWS assigns at apply are left out. Sets (volumes, compatibilities) are lists in Terraform's stable set order."
  value = {
    for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : key => {
      for attribute, value in definition : attribute => try(tolist(value), value)
      if attribute != "container_definitions" && !contains(local.task_attributes_assigned_at_apply, attribute)
    }
  }
}

output "monitoring" {
  description = "Whether the monitoring task is planned, its ports on the host loopback, its memory limits in MiB and its retention. Reach Grafana and Prometheus through the Session Manager tunnel."
  value = {
    enabled    = var.monitoring_enabled
    ports      = { grafana = 3001, prometheus = 9090, statsd_exporter_web = 9102, statsd_udp = 9125 }
    memory_mib = var.monitoring_memory_mib
    retention  = { days = var.prometheus_retention_days, size_mb = var.prometheus_retention_size_mb }
  }
}
