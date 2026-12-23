# Container Insights publishes paid custom metrics; the budget design keeps CloudWatch within the free allowance.
#trivy:ignore:AWS-0034
resource "aws_ecs_cluster" "platform" {
  #checkov:skip=CKV_AWS_65:Container Insights publishes paid custom metrics; the budget design keeps CloudWatch within the free allowance.
  name = format(local.name, "cluster")

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_eip" "host" {
  #checkov:skip=CKV2_AWS_19:The host associates this address itself at boot, because the Auto Scaling group owns the instance.
  domain = "vpc"

  tags = {
    Name = format(local.name, "host")
  }
}

locals {
  volumes_keyed = contains(var.data_key_services, "volumes")
}

# The data volume outlives the instance: a resize or a replaced instance attaches the same volume at boot, which finds it
# by its Name and Project tags. While volumes is in data_key_services, new creates encrypt with the project KMS key (from
# data_volume_snapshot_id during the attended swap, or empty on a fresh deployment); prevent_destroy blocks in-place
# replacement so the old volume stays intact until the swapped volume passes live checks. No final snapshot: the project
# profile has no permission to create one, so a destroy would fail on it. The daily snapshots of the schedule below and
# the catalog backups in S3 are the recovery path. While the volume is on the project key, a restore names a daily snapshot
# in data_volume_snapshot_id, as the swap does. The project profile may create a volume only from a snapshot with the
# Project tag, which the schedule adds.
resource "aws_ebs_volume" "data" {
  availability_zone = data.aws_subnet.public["0"].availability_zone
  type              = "gp3"
  size              = var.data_volume_gb
  encrypted         = true
  kms_key_id        = local.volumes_keyed ? var.data_key_arn : null
  snapshot_id       = local.volumes_keyed ? var.data_volume_snapshot_id : null
  final_snapshot    = false

  # The tags are explicit, not only default tags, so they appear in the create call itself: the project profile may create
  # a volume only when the request carries the exact key Project with the project value.
  tags = merge(local.tags, {
    Name = format(local.name, "host_data")
  })

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [snapshot_id]

    precondition {
      condition     = !local.volumes_keyed || var.data_key_arn != null
      error_message = "Selecting volumes in data_key_services requires data_key_arn."
    }

    precondition {
      condition     = var.data_volume_snapshot_id == null || local.volumes_keyed
      error_message = "Supply data_volume_snapshot_id only when volumes is selected in data_key_services."
    }
  }
}

# The scratch volume holds the job work folders, mounted under the data mount. Its Name differs from the data volume's, so the
# snapshot schedule below (which targets only the data volume's Name) never takes it and boot finds each volume by its own tag.
# It carries intermediate job files that a job wipes at start and after success, so nothing here needs a backup. Its size follows
# the peak a complete dry run measures. A size change replaces the volume with a new, empty one instead of growing it in
# place: the size is held in terraform_data below, and replace_triggered_by fires when that value changes. It does not fire
# when terraform_data is first created, so adding it replaces nothing. The host attaches the volume at boot, so an apply that
# replaces it needs the host stopped first, because AWS does not delete an attached volume.
resource "terraform_data" "scratch_size" {
  input = var.scratch_volume_gb
}

resource "terraform_data" "scratch_key" {
  input = local.volumes_keyed ? var.data_key_arn : null
}

resource "aws_ebs_volume" "scratch" {
  availability_zone = data.aws_subnet.public["0"].availability_zone
  type              = "gp3"
  size              = var.scratch_volume_gb
  encrypted         = true
  kms_key_id        = local.volumes_keyed ? var.data_key_arn : null
  final_snapshot    = false

  tags = merge(local.tags, {
    Name = format(local.name, "host_scratch")
  })

  lifecycle {
    replace_triggered_by = [terraform_data.scratch_size.output, terraform_data.scratch_key.output]

    precondition {
      condition     = !local.volumes_keyed || var.data_key_arn != null
      error_message = "Selecting volumes in data_key_services requires data_key_arn."
    }
  }
}

resource "aws_ecs_capacity_provider" "host" {
  name = format(local.name, "host")

  auto_scaling_group_provider {
    auto_scaling_group_arn         = data.aws_autoscaling_group.host.arn
    managed_termination_protection = "DISABLED"
    managed_draining               = "DISABLED"

    managed_scaling {
      status = "DISABLED"
    }
  }
}

resource "aws_ecs_cluster_capacity_providers" "platform" {
  cluster_name       = aws_ecs_cluster.platform.name
  capacity_providers = [aws_ecs_capacity_provider.host.name]

  default_capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.host.name
    weight            = 1
  }
}

resource "aws_dlm_lifecycle_policy" "data" {
  description        = "Daily snapshots of the container host data volume"
  execution_role_arn = "${local.role_arn_prefix}${local.snapshot_role_name}"
  state              = "ENABLED"

  policy_details {
    resource_types = ["VOLUME"]

    target_tags = {
      Name = format(local.name, "host_data")
    }

    # The snapshot role deletes only snapshots that carry this schedule name; both stacks' tests pin it.
    schedule {
      name      = "daily"
      copy_tags = true

      create_rule {
        interval      = 24
        interval_unit = "HOURS"
        times         = [var.snapshot_time_utc]
      }

      retain_rule {
        count = var.snapshot_retain_count
      }

      # The snapshot role creates snapshots only with this Project request tag, so the schedule supplies it itself
      # instead of relying on tag copying.
      tags_to_add = {
        Project         = local.project_tag
        SnapshotCreator = "DataLifecycleManager"
      }
    }
  }
}
