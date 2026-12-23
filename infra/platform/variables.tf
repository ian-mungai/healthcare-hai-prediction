variable "aws_profile" {
  description = "Only the project deployment profile may run this stack; IAM administration is a separate root."
  type        = string
  nullable    = false

  validation {
    condition     = var.aws_profile == "${var.project_name}_${var.environment}" && length(var.aws_profile) <= 64
    error_message = "AWS_PROFILE must be PROJECT_NAME, an underscore and ENVIRONMENT, and a valid IAM username; use iam/ for permission updates."
  }
}

variable "environment" {
  description = "Deployment environment; also the suffix of the project profile and its IAM user."
  type        = string
  nullable    = false

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "ENVIRONMENT must be dev or prod."
  }
}

variable "project_name" {
  description = "Underscore project identifier supplied from .env."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,79}$", var.project_name))
    error_message = "Use a lowercase project name containing letters, digits and underscores."
  }
}

variable "aws_region" {
  description = "User-selected AWS region; the platform runs in the same region as the data bucket."
  type        = string

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.aws_region))
    error_message = "Supply an AWS region code such as eu-west-1, without surrounding whitespace."
  }
}

variable "expected_account_id" {
  description = "Account verified through the project profile before planning or applying."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "Supply the verified 12-digit AWS account ID."
  }
}

variable "data_volume_gb" {
  description = "Size of the host's gp3 data volume, mounted at the data mount path."
  type        = number
  default     = 60

  validation {
    condition     = var.data_volume_gb >= 1 && var.data_volume_gb <= 1024
    error_message = "Use a data volume size from 1 to 1024 GB."
  }
}

variable "scratch_volume_gb" {
  description = "Size of the host's gp3 scratch volume for job work folders, mounted below the data mount and never snapshotted. Set it after the peak of a complete dry run."
  type        = number
  default     = 60

  validation {
    condition     = var.scratch_volume_gb >= 1 && var.scratch_volume_gb <= 1024
    error_message = "Use a scratch volume size from 1 to 1024 GB."
  }
}

variable "snapshot_retain_count" {
  description = "Number of daily data-volume snapshots kept."
  type        = number
  default     = 7

  validation {
    condition     = var.snapshot_retain_count >= 1 && var.snapshot_retain_count <= 30
    error_message = "Keep from 1 to 30 daily snapshots."
  }
}

variable "snapshot_time_utc" {
  description = "Daily snapshot start time in UTC, as HH:MM."
  type        = string
  default     = "09:00"

  validation {
    condition     = can(regex("^([01][0-9]|2[0-3]):[0-5][0-9]$", var.snapshot_time_utc))
    error_message = "Write the snapshot time as HH:MM in 24-hour UTC."
  }
}

variable "monitoring_enabled" {
  description = "Keep the ECR repositories and the log group of the monitoring stack. False leaves them out. The live stack has them."
  type        = bool
  default     = true
  nullable    = false
}

variable "serving_enabled" {
  description = "Keep the ECR repositories of the model API and the page. False leaves them out. The live stack has them."
  type        = bool
  default     = true
  nullable    = false
}

variable "ecr_keep_images" {
  description = "Number of most recent images each repository keeps."
  type        = number
  default     = 5

  validation {
    condition     = var.ecr_keep_images >= 1 && var.ecr_keep_images <= 50
    error_message = "Keep from 1 to 50 images."
  }
}

variable "log_groups" {
  description = "Log group names for the host's services and the run tasks; the monitoring group is added while monitoring_enabled is true."
  type        = set(string)
  default     = ["airflow", "jobs", "openmetadata", "mlflow", "polaris", "postgres", "redis"]

  validation {
    condition     = length(var.log_groups) > 0 && alltrue([for name in var.log_groups : can(regex("^[a-z][a-z0-9_]{1,40}$", name))])
    error_message = "Log group names use lowercase letters, digits and underscores."
  }
}

variable "log_retention_days" {
  description = "Days CloudWatch keeps platform logs."
  type        = number
  default     = 7

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30], var.log_retention_days)
    error_message = "Use a CloudWatch retention of 1, 3, 5, 7, 14 or 30 days."
  }
}

variable "allow_destructive_teardown" {
  description = "Allow terraform destroy to delete ECR repositories that still hold images. Set true only for an approved teardown."
  type        = bool
  default     = false
  nullable    = false
}

variable "data_key_services" {
  description = "Select services for the recorded project KMS key (volumes encrypts the host data and scratch volumes, logs the log groups of the platform stack and alerts the alert topic; registry waits for its card)."
  type        = set(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for service in var.data_key_services : contains(["volumes", "registry", "logs", "alerts"], service)])
    error_message = "Select only supported services for the data key."
  }
}

variable "data_key_arn" {
  description = "ARN of the project KMS key, from the storage stack output data_key_arn. Required while data_key_services is nonempty; null while every service stays off the key."
  type        = string
  default     = null

  validation {
    condition     = var.data_key_arn == null || can(regex("^arn:aws:kms:${var.aws_region}:${var.expected_account_id}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", coalesce(var.data_key_arn, "-")))
    error_message = "Use the ARN of a key in the project account and region, as arn:aws:kms:REGION:ACCOUNT:key/KEY_ID. An alias ARN does not name a key."
  }
}

variable "data_volume_snapshot_id" {
  description = "EBS snapshot ID used when creating the KMS-encrypted host data volume during the attended swap. Null on a fresh deployment or while volumes is off."
  type        = string
  default     = null

  validation {
    condition     = var.data_volume_snapshot_id == null || can(regex("^snap-[0-9a-f]{8,17}$", coalesce(var.data_volume_snapshot_id, "-")))
    error_message = "Use an EBS snapshot ID such as snap-0123456789abcdef0."
  }
}
