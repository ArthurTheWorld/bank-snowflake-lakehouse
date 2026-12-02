output "bucket_name" {
  value = aws_s3_bucket.lake.bucket
}

output "snowflake_role_arn" {
  description = "Use em STORAGE_AWS_ROLE_ARN no 02_ingestion.sql."
  value       = aws_iam_role.snowflake.arn
}
