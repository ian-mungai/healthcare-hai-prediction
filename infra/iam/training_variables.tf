variable "training_prepared" {
  description = "Prepare the training roles, the training security group and the MLflow rules. The roles hold no lakehouse write. The MLflow role reads and writes the mlflow/ prefix only."
  type        = bool
  default     = false
  nullable    = false
}

variable "alerts_topic_arn" {
  description = "ARN of the platform alerts topic (the alerts_topic_arn output of infra/platform). The training task role, which the promote family runs with, may publish to this one topic, for the owner notice of the promotion chain. Null grants no publish. Only that topic of this project, environment, region and account is accepted: the grants and the family boundaries copy it."
  type        = string
  default     = null

  validation {
    condition     = var.alerts_topic_arn == null || var.alerts_topic_arn == "arn:aws:sns:${var.aws_region}:${var.expected_account_id}:${var.project_name}_alerts_${var.environment}"
    error_message = "Supply the alerts_topic_arn output of the applied platform stack: the project's alerts topic in this account, region and environment, or null."
  }
}
