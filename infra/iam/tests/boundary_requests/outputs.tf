output "grants_outside_boundary" {
  description = "Each action and resource a role policy allows, as role: action on resource, that the role's own boundary refuses or does not allow with the role's conditions."
  value = sort([
    for decision in local.decisions.grants : "${decision.label}${length(decision.denies) > 0 ? " (denied by ${join(", ", decision.denies)})" : ""}"
    if !decision.known || length(decision.allows) == 0 || length(decision.denies) > 0
  ])
}

output "roles_without_boundary" {
  description = "Roles that hold a policy but carry no boundary of the given family boundaries."
  value       = sort(distinct([for request in local.role_requests : request.role if !contains(keys(local.boundary_statements), request.boundary)]))
}

output "wrong_requests" {
  description = "Representative requests the attached boundary decides against their expectation, with the deciding statements."
  value = sort([
    for index, decision in local.decisions.probes :
    "${decision.label}: expected ${var.requests[index].allowed ? "allow" : "deny"}, allow by [${join(", ", decision.allows)}], deny by [${join(", ", decision.denies)}]"
    if !decision.known || var.requests[index].allowed != (length(decision.allows) > 0 && length(decision.denies) == 0)
  ])
}

output "unsupported" {
  description = "Policy elements this evaluator does not model, including a role condition operator on a key the boundary tests and every ARN comparison that holds only when a wildcard crosses an ARN component, whatever the decision; the test requires none, so no decision rests on a guess."
  value       = local.unsupported
}

output "narrowing_role_conditions" {
  description = "Role conditions with an operator the evaluator does not model, on a key the role's boundary never tests: they only narrow the grant, so the decision does not depend on them."
  value       = local.narrowing_role_conditions
}

output "grants_checked" {
  description = "How many role grants were decided, so an empty policy list cannot pass."
  value       = length(local.role_requests)
}

output "decided_inputs" {
  description = "The boundaries, role policies and role boundaries this evaluator decided, as it received them, so a caller binds its decisions to the plan whose outputs they are, not to a run name."
  value = {
    boundaries      = var.boundaries
    role_policies   = var.role_policies
    role_boundaries = var.role_boundaries
  }
}
