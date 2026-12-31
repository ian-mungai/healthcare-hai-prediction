variable "github_oidc_enabled" {
  description = "Create the GitHub OpenID Connect provider and the five delivery roles. On by default: the committed default is the live setting, and false plans the removal of all of them."
  type        = bool
  default     = true
  nullable    = false
}

variable "github_oidc_subject_prefix" {
  description = "The one GitHub repository whose workflows may assume the delivery roles, as the subject prefix GitHub sends for it when its immutable subject setting is on: repo:<owner>@<owner id>/<name>@<repository id>. Every role trusts <prefix>:environment:<name>. The name form repo:<owner>/<name> never matches an immutable-subject token. No default: each deployment names its own repository in .env (GITHUB_REPOSITORY) and the render asks GitHub for its prefix, so a checkout never trusts the repository of another person."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^repo:[A-Za-z0-9_.-]+@[0-9]+/[A-Za-z0-9_.-]+@[0-9]+$", var.github_oidc_subject_prefix))
    error_message = "Use the ID form repo:<owner>@<owner id>/<name>@<repository id>, with digits for both ids and no pattern characters or trailing claim."
  }
}

variable "github_oidc_provider_arn" {
  description = "ARN of a GitHub OpenID Connect provider that already exists in this account (AWS allows one per issuer). Empty creates it. The delivery roles trust it, so a provider of another account is refused."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = var.github_oidc_provider_arn == "" || var.github_oidc_provider_arn == "arn:aws:iam::${var.expected_account_id}:oidc-provider/token.actions.githubusercontent.com"
    error_message = "Use the ARN of the token.actions.githubusercontent.com provider of this account or leave it empty."
  }
}

variable "github_oidc_plan_role_enabled" {
  description = "Create the read-only Terraform plan role, its policy and its trust of the terraform-plan environment. Off until the remote state protection and the state move to the project bucket are done: the role reads state there. Needs github_oidc_enabled."
  type        = bool
  default     = false
  nullable    = false
}

variable "github_oidc_deploy_serving_enabled" {
  description = "Let the deploy role update the two serving services of the project cluster, named <project>_model_api_<environment> and <project>_streamlit_<environment> as the services stack names them. False removes that grant. github_oidc_deploy_services adds further names."
  type        = bool
  default     = true
  nullable    = false
}

variable "github_oidc_deploy_services" {
  description = "Names of further ECS services in the project cluster that the deploy role may update, besides the two serving services that github_oidc_deploy_serving_enabled grants. The deploy boundary allows only <project>_model_api_<environment> and <project>_streamlit_<environment>, so any other name fails the plan."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for name in var.github_oidc_deploy_services : can(regex("^[A-Za-z0-9_-]{1,255}$", name))])
    error_message = "Use exact ECS service names, without pattern characters."
  }
}
