terraform {
  required_version = ">= 1.8, < 2.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.25.0"
    }
  }
}

variable "aws_region" {
  type        = string
  description = "AWS region that hosts the archive."
}

variable "archive_bucket" {
  type        = string
  description = "Globally unique S3 bucket name."
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "archive" {
  bucket = var.archive_bucket
  tags = {
    Project = "payment-reconciliation"
  }
}

resource "aws_s3_bucket_public_access_block" "archive" {
  bucket                  = aws_s3_bucket.archive.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "archive" {
  bucket = aws_s3_bucket.archive.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "archive" {
  bucket = aws_s3_bucket.archive.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

output "delta_receipts_path" {
  value = "s3a://${aws_s3_bucket.archive.id}/bronze/receipts"
}
