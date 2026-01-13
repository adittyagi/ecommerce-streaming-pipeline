# Kinesis Data Streams
resource "aws_kinesis_stream" "clickstream" {
  name             = "${local.name_prefix}-clickstream"
  shard_count      = var.kinesis_shard_count
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Name = "${local.name_prefix}-clickstream"
  }
}

resource "aws_kinesis_stream" "transactions" {
  name             = "${local.name_prefix}-transactions"
  shard_count      = var.kinesis_shard_count
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Name = "${local.name_prefix}-transactions"
  }
}

# CloudWatch Log Group for Firehose
resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/firehose/${local.name_prefix}"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_stream" "clickstream_firehose" {
  name           = "clickstream-delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

resource "aws_cloudwatch_log_stream" "transactions_firehose" {
  name           = "transactions-delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

# Kinesis Firehose - Clickstream
resource "aws_kinesis_firehose_delivery_stream" "clickstream" {
  name        = "${local.name_prefix}-clickstream-delivery"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.clickstream.arn
    role_arn           = aws_iam_role.firehose_role.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose_role.arn
    bucket_arn          = aws_s3_bucket.raw.arn
    prefix              = "clickstream/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    error_output_prefix = "errors/clickstream/"
    buffering_size      = var.firehose_buffer_size
    buffering_interval  = var.firehose_buffer_interval
    compression_format  = "GZIP"

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.clickstream_firehose.name
    }
  }
}

# Kinesis Firehose - Transactions
resource "aws_kinesis_firehose_delivery_stream" "transactions" {
  name        = "${local.name_prefix}-transactions-delivery"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.transactions.arn
    role_arn           = aws_iam_role.firehose_role.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose_role.arn
    bucket_arn          = aws_s3_bucket.raw.arn
    prefix              = "transactions/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    error_output_prefix = "errors/transactions/"
    buffering_size      = var.firehose_buffer_size
    buffering_interval  = var.firehose_buffer_interval
    compression_format  = "GZIP"

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.transactions_firehose.name
    }
  }
}
