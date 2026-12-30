variable "bronze_writer_prepared" {
  description = "Prepare the separate bronze role after the owner approves the reviewed IAM batch. This never activates the layer."
  type        = bool
  default     = false
  nullable    = false
}

variable "bronze_live_locations" {
  description = "Live reader evidence for the bronze and dictionary namespace locations. Leave empty until both complete location inventories are verified."
  type        = map(string)
  default     = {}
  nullable    = false
}

variable "bronze_qualification_collection" {
  description = "The one existing source collection selected for qualification after the coordinating agent verifies which mapped collection is smallest."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = var.bronze_qualification_collection == "" || can(regex("^[a-z0-9_]+/[a-z0-9_]+$", var.bronze_qualification_collection))
    error_message = "Use a mapped publisher/collection name or leave the unprepared candidate empty."
  }
}

variable "source_raw_root_enabled" {
  description = "Let the bronze writer and qualification roles read under raw/ as well as at the bucket root: the files of the collections in config/lakehouse/raw_read_collections.json, the manifests of every other mapped collection and the ingestion records. Existing root objects stay readable."
  type        = bool
  default     = false
  nullable    = false
}

variable "raw_without_history_enabled" {
  description = "For a new bucket, set by BRONZE_RAW_WITHOUT_HISTORY in .env: bronze reads each mapped collection that never had a manifest under the bucket root from raw/, and the bronze writer and qualification roles may read the files of every mapped collection there. Off, only the collections in config/lakehouse/raw_read_collections.json are read from raw/."
  type        = bool
  default     = false
  nullable    = false

  validation {
    condition     = !var.raw_without_history_enabled || var.source_raw_root_enabled
    error_message = "Reading collections without root history from raw/ needs source_raw_root_enabled."
  }
}

variable "pseudonym_key_prefix" {
  description = "Parameter Store name prefix of the SecureString pseudonym keys. The key version of config/lakehouse/person_policies.json is appended. Must equal PARAMETER_PREFIX in scripts/pseudonym_core.py."
  type        = string
  default     = "/healthcare_hai_prediction/pseudonym_key_"
  nullable    = false

  validation {
    condition     = can(regex("^/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]*)*$", var.pseudonym_key_prefix))
    error_message = "Use a parameter path prefix that starts with a slash and names at least one component, such as /healthcare_hai_prediction/pseudonym_key_. An empty prefix, a slash alone or a prefix without its leading slash would let a boundary allow every parameter of the account or none."
  }
}
