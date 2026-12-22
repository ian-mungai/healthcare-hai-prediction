output "platform_role_arns" {
  description = "Roles the platform stack and its tasks use; the platform stack builds the same ARNs from the same names."
  value = {
    host               = aws_iam_role.ecs_host.arn
    task_execution     = aws_iam_role.task_execution.arn
    polaris_task       = aws_iam_role.polaris_task.arn
    control_plane_task = aws_iam_role.control_plane_task.arn
    snapshots          = aws_iam_role.snapshots.arn
  }
}

output "host_instance_profile_arn" {
  description = "Instance profile of the container host."
  value       = aws_iam_instance_profile.ecs_host.arn
}

output "host_launch_template" {
  description = "The host's launch template and the version the Auto Scaling group runs, as a number."
  value = {
    id      = aws_launch_template.host.id
    name    = aws_launch_template.host.name
    version = tostring(aws_launch_template.host.latest_version)
  }
}

output "host_autoscaling_group_name" {
  description = "Auto Scaling group that runs the container host: 0 or 1 instances, set by the project user with SetDesiredCapacity."
  value       = aws_autoscaling_group.host.name
}

output "platform_network" {
  description = "The network the platform stack finds by tag: the VPC, the two public subnets and the host security group."
  value = {
    vpc_id                 = aws_vpc.platform.id
    cidr_block             = aws_vpc.platform.cidr_block
    public_subnet_ids      = aws_subnet.public[*].id
    host_security_group_id = aws_security_group.host.id
  }
}

output "budget" {
  description = "The quarterly cost budget and the topic that carries its alerts."
  value = {
    name          = aws_budgets_budget.platform.name
    alerts_topic  = aws_sns_topic.budget_alerts.arn
    project_tag   = local.platform_project_tag
    limit_dollars = var.budget_limit_usd
  }
}

output "lakehouse_role_arns" {
  description = "The two roles whose short sessions the launcher gives to pipeline jobs."
  value = {
    reader = aws_iam_role.lakehouse_reader.arn
    writer = aws_iam_role.lakehouse_writer.arn
  }
}

output "project_secret_names" {
  description = "The names the project user's policy files grant: the five shared secrets in Secrets Manager, the four API keys and the Docker read token (the project user reads all five and writes none; the image push role reads only the Docker read token), the project parameters in Parameter Store (read), the managed ones among them (written), the ten AWS Polaris pair names, the two catalog password names the project user sets up and the registry reader password name it creates and reads."
  value = {
    shared_secrets     = local.shared_secret_names
    read_parameters    = local.read_parameter_names
    managed_parameters = local.managed_parameter_names
    aws_polaris_pairs = [
      var.aws_polaris_reader_client_id_name, var.aws_polaris_reader_client_secret_name,
      var.aws_polaris_e2e_client_id_name, var.aws_polaris_e2e_client_secret_name,
      var.aws_polaris_bronze_client_id_name, var.aws_polaris_bronze_client_secret_name,
      var.aws_polaris_silver_client_id_name, var.aws_polaris_silver_client_secret_name,
      var.aws_polaris_gold_client_id_name, var.aws_polaris_gold_client_secret_name,
    ]
    openmetadata_passwords          = [var.openmetadata_admin_password_name, var.openmetadata_db_password_name]
    mlflow_metadata_reader_password = var.mlflow_metadata_reader_password_name
  }

  precondition {
    condition = length(distinct(concat(
      local.shared_secret_names, local.read_parameter_names,
      [var.aws_polaris_silver_client_id_name, var.aws_polaris_silver_client_secret_name, var.aws_polaris_gold_client_id_name, var.aws_polaris_gold_client_secret_name],
    ))) == length(local.shared_secret_names) + length(local.read_parameter_names) + 4
    error_message = "Each secret name must be different."
  }
}

output "host_private_ip" {
  description = "Persistent private address of the container host: the address of its tagged network interface, which boot attaches. The platform stack finds the interface by tag and exports the same address."
  value       = aws_network_interface.host_address.private_ip
}

output "apply_profile" {
  description = "The AWS profile this stack runs as: the project profile, the project's administrator inside the permissions boundary, unless a bootstrap apply names an administrator profile."
  value       = local.apply_profile
}
