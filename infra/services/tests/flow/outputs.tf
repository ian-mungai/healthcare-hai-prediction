output "violations" {
  description = "Every script line through which an injected secret, or a variable that received it, reaches a file, a command argument, the log or the process environment dump."
  value       = local.violations
}

output "containers_checked" {
  description = "The containers that receive at least one secret and were followed."
  value       = sort(keys(local.with_secrets))
}

output "alias_chains_converged" {
  description = "True when one more assignment pass finds no new variable, so no alias chain is longer than the passes followed."
  value       = local.converged
}

output "execution_digests" {
  description = "SHA-256 of each container's complete definition (less the named exclusions) and the task settings its execution depends on, to compare with the approved versions."
  value       = local.execution_digests
}

output "mutation_mismatches" {
  description = "Mutations whose effect on the digest differs from the expectation: a bound field or referenced volume that left the digest unchanged, or an excluded field that changed it."
  value       = local.mutation_mismatches
}

output "mutations_checked" {
  description = "Number of mutated variants compared with the base digest."
  value       = length(local.mutated)
}

output "excluded_fields_exercised" {
  description = "Excluded container fields for which at least one mutation was applied and left the digest unchanged."
  value       = sort(distinct([for variant in local.mutated : variant.field if variant.part == "container" && !variant.changed && !variant.expected]))
}

output "mutation_paths" {
  description = "For each container, every path that a mutation replaced: fields as a whole, then keys and elements inside them, then keys inside those."
  value = {
    for id, subject in local.subjects : id => sort([for variant in local.mutated : variant.path if variant.id == id])
  }
}

output "credential_named_environment" {
  description = "Every plain environment entry whose name suggests a credential, as task/container: name (never the value). One exception (owner, Dec 16 2026): a KMS key ARN is an identifier, so the exact name DATA_KEY_ARN passes while its whole value is a key ARN or the placeholder - of a stack without the key."
  value = flatten([
    for key, json in var.definitions : [
      for container in jsondecode(json) : [
        for entry in lookup(container, "environment", []) : "${key}/${container.name}: ${entry.name}"
        if can(regex("(?i)(password|secret|token|key|credential)", entry.name)) && !can(regex("_CMD$", entry.name)) && !(
          entry.name == "DATA_KEY_ARN" && (
            entry.value == "-" || can(regex("^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", entry.value))
          )
        )
      ]
    ]
  ])
}
