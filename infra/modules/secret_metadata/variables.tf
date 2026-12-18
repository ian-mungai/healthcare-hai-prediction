variable "secret_names" {
  description = "Parameter Store names by key; the module owns the metadata of each parameter and never its value."
  type        = map(string)
}

variable "project_name" {
  description = "Underscore project identifier; every name must be under /<project_name>/."
  type        = string
}

variable "aws_region" {
  description = "Region of the parameters."
  type        = string
}

variable "expected_account_id" {
  description = "Account of the parameters, for the ARN that the ephemeral read uses."
  type        = string
}
