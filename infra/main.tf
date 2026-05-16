terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

# ── Variables ─────────────────────────────────────────────────────────────────

variable "region"       { default = "us-east-1" }
variable "stream_name"  { default = "streamflow-events" }
variable "shard_count"  { default = 2 }
variable "project"      { default = "streamflow" }

locals {
  tags = { Project = var.project, ManagedBy = "terraform" }
}

# ── S3 Buckets ────────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "raw" {
  bucket = "${var.project}-raw-${data.aws_caller_identity.current.account_id}"
  tags   = local.tags
}

resource "aws_s3_bucket" "curated" {
  bucket = "${var.project}-curated-${data.aws_caller_identity.current.account_id}"
  tags   = local.tags
}

resource "aws_s3_bucket" "scripts" {
  bucket = "${var.project}-scripts-${data.aws_caller_identity.current.account_id}"
  tags   = local.tags
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.scripts.id
  key    = "streamflow/etl_job.py"
  source = "${path.module}/../glue/etl_job.py"
  etag   = filemd5("${path.module}/../glue/etl_job.py")
}

# ── Kinesis Data Stream ───────────────────────────────────────────────────────

resource "aws_kinesis_stream" "events" {
  name             = var.stream_name
  shard_count      = var.shard_count
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
  tags             = local.tags
}

# ── Lambda ────────────────────────────────────────────────────────────────────

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

data "archive_file" "consumer" {
  type        = "zip"
  source_dir  = "${path.module}/../consumer"
  output_path = "${path.module}/.build/consumer.zip"
}

resource "aws_lambda_function" "consumer" {
  function_name    = "${var.project}-consumer"
  filename         = data.archive_file.consumer.output_path
  source_code_hash = data.archive_file.consumer.output_base64sha256
  handler          = "handler.lambda_handler"
  runtime          = "python3.11"
  timeout          = 60
  memory_size      = 512
  role             = aws_iam_role.lambda_exec.arn

  environment {
    variables = {
      RAW_BUCKET = aws_s3_bucket.raw.bucket
      DLQ_BUCKET = aws_s3_bucket.raw.bucket
    }
  }

  dead_letter_config {
    target_arn = aws_sqs_queue.consumer_dlq.arn
  }

  tags = local.tags
}

resource "aws_lambda_event_source_mapping" "kinesis" {
  event_source_arn                   = aws_kinesis_stream.events.arn
  function_name                      = aws_lambda_function.consumer.arn
  starting_position                  = "LATEST"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5
  bisect_batch_on_function_error     = true

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.consumer_dlq.arn
    }
  }
}

# ── DLQ ───────────────────────────────────────────────────────────────────────

resource "aws_sqs_queue" "consumer_dlq" {
  name                      = "${var.project}-consumer-dlq"
  message_retention_seconds = 1209600
  tags                      = local.tags
}

# ── Glue ──────────────────────────────────────────────────────────────────────

resource "aws_glue_catalog_database" "streamflow" {
  name = var.project
}

resource "aws_glue_job" "etl" {
  name         = "${var.project}-etl"
  role_arn     = aws_iam_role.glue_exec.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/streamflow/etl_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--RAW_BUCKET"       = aws_s3_bucket.raw.bucket
    "--CURATED_BUCKET"   = aws_s3_bucket.curated.bucket
    "--GLUE_DATABASE"    = aws_glue_catalog_database.streamflow.name
    "--GLUE_TABLE"       = "events"
    "--LOOKBACK_HOURS"   = "2"
    "--enable-metrics"   = ""
    "--enable-auto-scaling" = ""
  }

  tags = local.tags
}

resource "aws_glue_trigger" "hourly" {
  name     = "${var.project}-hourly"
  type     = "SCHEDULED"
  schedule = "cron(0 * * * ? *)"

  actions {
    job_name = aws_glue_job.etl.name
  }

  tags = local.tags
}

# ── IAM Roles ─────────────────────────────────────────────────────────────────

resource "aws_iam_role" "lambda_exec" {
  name = "${var.project}-lambda-exec"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "lambda_policy" {
  name   = "${var.project}-lambda-policy"
  role   = aws_iam_role.lambda_exec.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["kinesis:GetRecords", "kinesis:GetShardIterator",
                    "kinesis:DescribeStream", "kinesis:ListShards"]
        Resource = aws_kinesis_stream.events.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = ["${aws_s3_bucket.raw.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = aws_sqs_queue.consumer_dlq.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

resource "aws_iam_role" "glue_exec" {
  name = "${var.project}-glue-exec"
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

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_exec.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "${var.project}-glue-s3"
  role = aws_iam_role.glue_exec.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
      Resource = [
        aws_s3_bucket.raw.arn, "${aws_s3_bucket.raw.arn}/*",
        aws_s3_bucket.curated.arn, "${aws_s3_bucket.curated.arn}/*",
        aws_s3_bucket.scripts.arn, "${aws_s3_bucket.scripts.arn}/*",
      ]
    }]
  })
}

# ── Outputs ───────────────────────────────────────────────────────────────────

output "stream_arn"      { value = aws_kinesis_stream.events.arn }
output "raw_bucket"      { value = aws_s3_bucket.raw.bucket }
output "curated_bucket"  { value = aws_s3_bucket.curated.bucket }
output "lambda_name"     { value = aws_lambda_function.consumer.function_name }
output "glue_job_name"   { value = aws_glue_job.etl.name }
