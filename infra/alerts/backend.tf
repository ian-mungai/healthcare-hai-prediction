# Remote state of the alerts stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/alerts/terraform.tfstate"
    workspace_key_prefix = "terraform_state/alerts/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
