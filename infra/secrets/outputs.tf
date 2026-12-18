output "secret_parameter_names" {
  description = "The names of the parameters this root owns the metadata of, sorted. No value."
  value       = sort(values(local.secret_names))
}
