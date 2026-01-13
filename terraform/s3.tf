resource "random_string" "bucket_suffix" {
  length  = 8
  special = false
  upper   = false
}

resource "aws_s3_bucket" "raw" {
  bucket        = "${local.name_prefix}-raw-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name  = "${local.name_prefix}-raw"
    Layer = "raw"
  }
}

resource "aws_s3_bucket" "processed" {
  bucket        = "${local.name_prefix}-processed-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name  = "${local.name_prefix}-processed"
    Layer = "processed"
  }
}

resource "aws_s3_bucket" "curated" {
  bucket        = "${local.name_prefix}-curated-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name  = "${local.name_prefix}-curated"
    Layer = "curated"
  }
}

resource "aws_s3_bucket" "scripts" {
  bucket        = "${local.name_prefix}-scripts-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name = "${local.name_prefix}-scripts"
  }
}

resource "aws_s3_bucket" "logs" {
  bucket        = "${local.name_prefix}-logs-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name = "${local.name_prefix}-logs"
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket = aws_s3_bucket.raw.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "processed" {
  bucket = aws_s3_bucket.processed.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket = aws_s3_bucket.curated.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "scripts" {
  bucket = aws_s3_bucket.scripts.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "logs" {
  bucket = aws_s3_bucket.logs.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
