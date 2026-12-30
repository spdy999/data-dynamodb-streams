terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# DynamoDB Table with Streams Enabled
resource "aws_dynamodb_table" "products" {
  name             = "products-${var.environment}"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "product_id"
  stream_enabled   = true
  stream_view_type = "NEW_AND_OLD_IMAGES"

  attribute {
    name = "product_id"
    type = "S"
  }

  tags = {
    Name        = "products"
    Environment = var.environment
    Purpose     = "DynamoDB Streams Demo"
  }
}

output "table_name" {
  value       = aws_dynamodb_table.products.name
  description = "DynamoDB Table Name"
}

output "stream_arn" {
  value       = aws_dynamodb_table.products.stream_arn
  description = "DynamoDB Stream ARN"
}

output "stream_label" {
  value       = aws_dynamodb_table.products.stream_label
  description = "DynamoDB Stream Label"
}
