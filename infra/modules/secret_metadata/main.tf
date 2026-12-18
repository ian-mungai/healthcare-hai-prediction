# One Parameter Store SecureString per name, owned by metadata only. The value is opened by an ephemeral resource for the write-only argument and appears in no
# state, plan or output. The import blocks are in the calling root (Terraform allows them only there). Used by infra/secrets and by the live proof
# (scripts/infrastructure/secret_metadata_proof.py), so both run the same resource.
#
# value_wo_version stays 1. The first apply after the import writes the value back unchanged once, which is what records the write-only mode in state, and
# no later apply writes it. Setup code changes a value; Terraform never does.
#
# That one rewrite puts back the value the ephemeral read saw, so a secret that someone changed between the read and the write is undone. This is detected,
# not blocked: the owner stops the host first. secret_metadata_apply refuses to apply while the host or a task runs, and compares each parameter version
# before and after the apply, so a parameter that was written meanwhile is named for the owner to rewrite.
ephemeral "aws_ssm_parameter" "secret" {
  for_each = var.secret_names

  arn             = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${each.value}"
  with_decryption = true
}

resource "aws_ssm_parameter" "secret" {
  for_each = var.secret_names

  name             = each.value
  type             = "SecureString"
  value_wo         = ephemeral.aws_ssm_parameter.secret[each.key].value
  value_wo_version = 1

  lifecycle {
    prevent_destroy = true

    precondition {
      condition     = startswith(each.value, "/${var.project_name}/") && !startswith(lower(each.value), "/aws") && !startswith(lower(each.value), "/ssm")
      error_message = "A secret name must be under the project prefix and outside /aws and /ssm."
    }
  }
}
