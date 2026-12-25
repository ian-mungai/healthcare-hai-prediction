# Remote state of the iam stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/iam/terraform.tfstate"
    workspace_key_prefix = "terraform_state/iam/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
