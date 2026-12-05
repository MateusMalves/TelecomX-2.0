variable "project" {
  description = "Project name used as a prefix for all resources."
  type        = string
  default     = "telecomx"
}

variable "environment" {
  description = "Environment name (dev / prod)."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for all resources."
  type        = string
  default     = "sa-east-1"
}

variable "glue_worker_type" {
  description = "Glue worker type for the ETL job."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers for the ETL job."
  type        = number
  default     = 2
}
