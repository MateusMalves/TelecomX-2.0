terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Remote state is intentionally NOT configured here.
  # Before `terraform apply`, configure an S3 + DynamoDB backend
  # (see README.md) so state is not kept only on your laptop.
}
