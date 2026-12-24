variable "name" {
  description = "IAM role name."
  type        = string
}

variable "auth_mode" {
  description = "How pods get the role: \"irsa\" (EKS OIDC web identity; annotate the service account) or \"pod_identity\" (EKS Pod Identity association)."
  type        = string
  default     = "irsa"

  validation {
    condition     = contains(["irsa", "pod_identity"], var.auth_mode)
    error_message = "auth_mode must be \"irsa\" or \"pod_identity\"."
  }
}

variable "oidc_provider_arn" {
  description = "IAM OIDC provider ARN of the EKS cluster (arn:aws:iam::<account>:oidc-provider/oidc.eks.<region>.amazonaws.com/id/<id>). Required for irsa."
  type        = string
  default     = null

  validation {
    condition     = var.auth_mode != "irsa" || can(regex("^arn:aws[a-z-]*:iam::[0-9]{12}:oidc-provider/.+$", var.oidc_provider_arn))
    error_message = "auth_mode \"irsa\" needs oidc_provider_arn set to an IAM OIDC provider ARN."
  }
}

variable "cluster_name" {
  description = "EKS cluster name. Required for pod_identity."
  type        = string
  default     = null

  validation {
    condition     = var.auth_mode != "pod_identity" || (var.cluster_name != null && var.cluster_name != "")
    error_message = "auth_mode \"pod_identity\" needs cluster_name."
  }
}

variable "namespace" {
  description = "Kubernetes namespace of the aether-node service account."
  type        = string
  default     = "aether"
}

variable "service_account" {
  description = "Kubernetes service account aether-node runs as."
  type        = string
  default     = "aether-node"
}

variable "table_arns" {
  description = "ARNs of the tables the pods may read and write."
  type        = list(string)

  validation {
    condition     = length(var.table_arns) > 0 && alltrue([for a in var.table_arns : !strcontains(a, "*")])
    error_message = "table_arns must name tables exactly: at least one, and no wildcards."
  }
}

variable "dynamodb_actions" {
  description = "Item-level DynamoDB actions granted on table_arns. The default is what the logstore, coord and membership adapters call."
  type        = list(string)
  default = [
    "dynamodb:BatchWriteItem",
    "dynamodb:ConditionCheckItem",
    "dynamodb:DeleteItem",
    "dynamodb:GetItem",
    "dynamodb:PutItem",
    "dynamodb:Query",
    "dynamodb:Scan",
    "dynamodb:TransactWriteItems",
    "dynamodb:UpdateItem",
  ]

  validation {
    condition     = alltrue([for a in var.dynamodb_actions : can(regex("^dynamodb:[A-Za-z]+$", a))])
    error_message = "dynamodb_actions must be exact dynamodb:<Action> names, no wildcards."
  }
}

variable "kms_key_arns" {
  description = "Customer-managed KMS keys the tables are encrypted with. Empty when they use AWS-owned keys."
  type        = list(string)
  default     = []
}

variable "permissions_boundary_arn" {
  description = "Optional permissions boundary for the role."
  type        = string
  default     = null
}

variable "tags" {
  description = "Tags added to every resource."
  type        = map(string)
  default     = {}
}
