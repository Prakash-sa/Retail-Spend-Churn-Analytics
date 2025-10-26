variable "region" {
  type        = string
  description = "AWS region to deploy resources into."
  default     = "us-east-1"
}

variable "project" {
  type        = string
  description = "Project prefix used for naming."
  default     = "retail-pwc"
}

variable "environment" {
  type        = string
  description = "Environment name (e.g., prod, staging) used for tagging."
  default     = "prod"
}

variable "tags" {
  type        = map(string)
  description = "Additional tags to apply to resources."
  default     = {}
}

variable "raw_bucket" {
  type        = string
  description = "Name of the S3 bucket that stores raw data."
}

variable "curated_bucket" {
  type        = string
  description = "Name of the S3 bucket that stores curated data."
}

variable "vpc_id" {
  type        = string
  description = "ID of the VPC where private subnets and MSK will be provisioned."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnet IDs for MSK brokers."
}

variable "msk_allowed_ingress_security_group_ids" {
  type        = list(string)
  description = "Security group IDs that are allowed to access MSK brokers over TLS."
  default     = []
}

variable "msk_allowed_ingress_cidr_blocks" {
  type        = list(string)
  description = "CIDR blocks that are allowed to access MSK brokers over TLS."
  default     = []
  validation {
    condition     = length(var.msk_allowed_ingress_security_group_ids) + length(var.msk_allowed_ingress_cidr_blocks) > 0
    description   = "Provide at least one security group ID or CIDR block for MSK access."
  }
}

variable "msk_kms_key_arn" {
  type        = string
  description = "KMS key ARN for encrypting MSK data at rest. Leave null to use the AWS managed key."
  default     = null
}
