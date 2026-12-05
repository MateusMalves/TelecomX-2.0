output "raw_bucket" {
  description = "S3 bucket for the raw (bronze) JSON."
  value       = aws_s3_bucket.raw.bucket
}

output "curated_bucket" {
  description = "S3 bucket for silver/gold Parquet and Athena results."
  value       = aws_s3_bucket.curated.bucket
}

output "glue_database" {
  description = "Glue database name."
  value       = aws_glue_catalog_database.telecomx.name
}

output "glue_job_name" {
  description = "Glue ETL job name."
  value       = aws_glue_job.etl.name
}

output "athena_workgroup" {
  description = "Athena workgroup name."
  value       = aws_athena_workgroup.telecomx.name
}

output "athena_results_location" {
  description = "S3 location where Athena writes query results."
  value       = "s3://${aws_s3_bucket.curated.bucket}/athena-results/"
}
