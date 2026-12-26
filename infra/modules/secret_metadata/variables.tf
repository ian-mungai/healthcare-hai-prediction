variable "secret_names" {
  description = "Parameter Store names by key; the module owns the metadata of each parameter and never its value."
  type        = map(string)
}

variable "project_name" {
  description = "Underscore project identifier; every name must be under /<project_name>/."
  type        = string
}

variable "writes" {
  description = "KMS key and value_wo_version of each parameter, by the keys of secret_names. Empty: the AWS managed key of Parameter Store and version 1."
  type        = map(object({ key_id = string, value_wo_version = number }))
  default     = {}
  nullable    = false
}

variable "aws_region" {
  description = "Region of the parameters."
  type        = string
}

variable "expected_account_id" {
  description = "Account of the parameters, for the ARN that the ephemeral read uses."
  type        = string
}
