output "s3_bucket_name" {
  description = "Name of the adopted S3 bucket."
  value       = aws_s3_bucket.raw.bucket
}

output "s3_bucket_arn" {
  description = "ARN of the adopted S3 bucket."
  value       = aws_s3_bucket.raw.arn
}

output "glue_database_name" {
  description = "Name of the adopted Glue database."
  value       = aws_glue_catalog_database.weather.name
}

output "glue_database_arn" {
  description = "ARN of the adopted Glue database."
  value       = aws_glue_catalog_database.weather.arn
}

output "glue_crawler_role_name" {
  description = "Name of the unmanaged IAM role used by the crawler."
  value       = data.aws_iam_role.crawler.name
}

output "glue_crawler_role_arn" {
  description = "ARN of the unmanaged IAM role used by the crawler."
  value       = data.aws_iam_role.crawler.arn
}

