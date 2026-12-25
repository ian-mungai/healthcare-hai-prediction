# Remote state of the platform stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/platform/terraform.tfstate"
    workspace_key_prefix = "terraform_state/platform/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
