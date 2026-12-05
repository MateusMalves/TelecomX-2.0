# TelecomX 2.0 — AWS data lake (S3 + Glue + Athena)
#
# NOT applied yet. Deploy manually, after review:
#   cd terraform && terraform init && terraform plan && terraform apply
# See terraform/README.md for the cost estimate and the steps.

provider "aws" {
  region = var.aws_region
}

data "aws_caller_identity" "current" {}

locals {
  name_prefix    = "${var.project}-${var.environment}"
  glue_catalog   = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog"
  glue_database  = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.project}_${var.environment}"
  glue_tables    = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.project}_${var.environment}/*"
  raw_bucket     = "${local.name_prefix}-raw-${data.aws_caller_identity.current.account_id}"
  curated_bucket = "${local.name_prefix}-curated-${data.aws_caller_identity.current.account_id}"
  tags = {
    Project     = var.project
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ---------------------------------------------------------------- S3
resource "aws_s3_bucket" "raw" {
  bucket = local.raw_bucket
  tags   = local.tags
}

resource "aws_s3_bucket" "curated" {
  bucket = local.curated_bucket
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket                  = aws_s3_bucket.curated.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "curated" {
  bucket = aws_s3_bucket.curated.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_versioning" "curated" {
  bucket = aws_s3_bucket.curated.id
  versioning_configuration {
    status = "Enabled"
  }
}

# ---------------------------------------------------------------- IAM
# Glue crawler role — least privilege: read raw, write Glue catalog,
# write logs. No access to the curated bucket.
resource "aws_iam_role" "glue_crawler" {
  name = "${local.name_prefix}-glue-crawler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "glue_crawler" {
  name = "${local.name_prefix}-glue-crawler"
  role = aws_iam_role.glue_crawler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.raw.arn, "${aws_s3_bucket.raw.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]
        Resource = [local.glue_catalog, local.glue_database, local.glue_tables]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:log-group:/aws-glue/*"
      },
    ]
  })
}

# Glue ETL job role — read raw, write curated, write logs.
# Deliberately NO s3:DeleteObject: nothing in this pipeline deletes
# objects (overwrites use PutObject; bucket versioning retains old
# versions). s3:GetObject on curated is kept because Spark/Glue
# checks existing output before writing; ListBucket is required by
# S3 access patterns on both buckets.
resource "aws_iam_role" "glue_job" {
  name = "${local.name_prefix}-glue-job"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "glue_job" {
  name = "${local.name_prefix}-glue-job"
  role = aws_iam_role.glue_job.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadRaw"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.raw.arn, "${aws_s3_bucket.raw.arn}/*"]
      },
      {
        Sid      = "WriteCurated"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.curated.arn, "${aws_s3_bucket.curated.arn}/*"]
      },
      {
        Sid      = "GlueCatalogThisDatabaseOnly"
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]
        Resource = [local.glue_catalog, local.glue_database, local.glue_tables]
      },
      {
        Sid      = "GlueLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:log-group:/aws-glue/*"
      },
    ]
  })
}

# ---------------------------------------------------------------- Glue
resource "aws_glue_catalog_database" "telecomx" {
  name = "${var.project}_${var.environment}"
}

# Silver table: one clean row per customer (Parquet, written by the ETL).
# Columns mirror src/etl.py COLUMN_MAP plus the derived fields.
resource "aws_glue_catalog_table" "customers_silver" {
  name          = "customers_silver"
  database_name = aws_glue_catalog_database.telecomx.name

  table_type = "EXTERNAL_TABLE"

  parameters = {
    classification = "parquet"
    EXTERNAL       = "TRUE"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.curated.bucket}/silver/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "customer_id"
      type = "string"
    }
    columns {
      name = "churn"
      type = "string"
    }
    columns {
      name = "churn_flag"
      type = "int"
    }
    columns {
      name = "gender"
      type = "string"
    }
    columns {
      name = "senior_citizen"
      type = "int"
    }
    columns {
      name = "tenure"
      type = "int"
    }
    columns {
      name = "contract"
      type = "string"
    }
    columns {
      name = "payment_method"
      type = "string"
    }
    columns {
      name = "internet_service"
      type = "string"
    }
    columns {
      name = "monthly_charges"
      type = "double"
    }
    columns {
      name = "total_charges"
      type = "double"
    }
    columns {
      name = "avg_historical_monthly_charges"
      type = "double"
    }
    columns {
      name = "tenure_band"
      type = "string"
    }
    columns {
      name = "monthly_band"
      type = "string"
    }
  }
}

resource "aws_glue_crawler" "raw" {
  name          = "${local.name_prefix}-raw-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.telecomx.name

  s3_target {
    path = "s3://${aws_s3_bucket.raw.bucket}/raw/"
  }

  tags = local.tags
}

# PLANNED, NOT IMPLEMENTED: skeleton Glue job. The script
# (terraform/files/glue_etl.py) only logs its input/output paths; it
# does not read, transform or write any data. There is no functional
# AWS pipeline yet — src/etl.py (Pandas, local) is the implementation.
# See docs/adr/0003-pandas-source-of-truth.md.
resource "aws_glue_job" "etl" {
  name              = "${local.name_prefix}-etl"
  role_arn          = aws_iam_role.glue_job.arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  max_retries       = 1
  timeout           = 30

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.raw.bucket}/scripts/glue_etl.py"
    python_version  = "3"
  }

  default_arguments = {
    "--TempDir"        = "s3://${aws_s3_bucket.curated.bucket}/tmp/"
    "--job-language"   = "python"
    "--RAW_BUCKET"     = aws_s3_bucket.raw.bucket
    "--CURATED_BUCKET" = aws_s3_bucket.curated.bucket
    "--enable-metrics" = "true"
  }

  tags = local.tags
}

# ---------------------------------------------------------------- Athena
resource "aws_athena_workgroup" "telecomx" {
  name = "${local.name_prefix}-wg"

  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.curated.bucket}/athena-results/"
    }
  }

  tags = local.tags
}
