variable "name_prefix" {
  description = "Prefix for table names: tables are <prefix>-log, -snapshots, -leases, -members. \"aether\" gives the NODE-CONTRACT defaults."
  type        = string
  default     = "aether"

  validation {
    condition     = can(regex("^[A-Za-z0-9_.-]{1,200}$", var.name_prefix))
    error_message = "name_prefix must be 1-200 characters of letters, digits, '_', '.' or '-'."
  }
}

variable "kms_key_arn" {
  description = "Customer-managed KMS key ARN for table encryption. null uses the AWS-owned key."
  type        = string
  default     = null
}

variable "pitr_recovery_period_days" {
  description = "Point-in-time recovery window, in days, for the log and snapshot tables."
  type        = number
  default     = 35

  validation {
    condition     = var.pitr_recovery_period_days >= 1 && var.pitr_recovery_period_days <= 35
    error_message = "pitr_recovery_period_days must be between 1 and 35."
  }
}

variable "tags" {
  description = "Tags added to every table."
  type        = map(string)
  default     = {}
}
