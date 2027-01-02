variable "name" {
  description = "Name prefix for the endpoint's Name tag."
  type        = string
}

variable "region" {
  description = "Region of the VPC and the tables (the endpoint's service name is com.amazonaws.<region>.dynamodb)."
  type        = string

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]$", var.region))
    error_message = "region must be an AWS region name such as ap-south-1."
  }
}

variable "vpc_id" {
  description = "VPC of the EKS cluster."
  type        = string

  validation {
    condition     = can(regex("^vpc-[0-9a-f]+$", var.vpc_id))
    error_message = "vpc_id must look like vpc-0123456789abcdef0."
  }
}

variable "route_table_ids" {
  description = "Route tables of the private subnets the aether-node pods run in (one per AZ). The endpoint adds a DynamoDB prefix-list route to each."
  type        = list(string)

  validation {
    condition     = length(var.route_table_ids) > 0 && alltrue([for id in var.route_table_ids : can(regex("^rtb-[0-9a-f]+$", id))])
    error_message = "Give at least one route table id (rtb-...): a gateway endpoint with no route tables routes nothing."
  }
}

variable "tags" {
  description = "Tags for the endpoint."
  type        = map(string)
  default     = {}
}
