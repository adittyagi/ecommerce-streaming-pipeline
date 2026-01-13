output "s3_bucket_raw" {
  value = aws_s3_bucket.raw.bucket
}

output "s3_bucket_processed" {
  value = aws_s3_bucket.processed.bucket
}

output "s3_bucket_scripts" {
  value = aws_s3_bucket.scripts.bucket
}

output "kinesis_stream_clickstream" {
  value = aws_kinesis_stream.clickstream.name
}

output "kinesis_stream_transactions" {
  value = aws_kinesis_stream.transactions.name
}

output "emr_cluster_id" {
  value = aws_emr_cluster.main.id
}

output "emr_master_dns" {
  value = aws_emr_cluster.main.master_public_dns
}

output "glue_database" {
  value = aws_glue_catalog_database.main.name
}

output "region" {
  value = var.aws_region
}
