variable "boundaries" {
  description = "Each project family boundary as rendered JSON, keyed by the policy ARN a role names as its permissions boundary."
  type        = map(string)
}

variable "role_policies" {
  description = "Every inline policy of a project role, as the role name and the policy JSON."
  type = list(object({
    role   = string
    policy = string
  }))
}

variable "role_boundaries" {
  description = "The permissions boundary ARN that each project role carries, keyed by role name."
  type        = map(string)
}

variable "requests" {
  description = "Representative requests decided by the boundary of the named role alone: action, resource ARN, the condition keys AWS sends with their values and whether the boundary allows it."
  type = list(object({
    label    = string
    role     = string
    action   = string
    resource = string
    context  = map(list(string))
    allowed  = bool
  }))
}
