# Infrastructure for running the detection pipeline on AWS (Chapter 3, Section 3.5).
# Creates: encrypted S3 bucket, Kinesis data stream, EMR cluster with Spark, IAM roles,
# CloudWatch log group and cost-allocation tags. Deploy into an isolated account only.
# NOTE: written and statically reviewed in this project; it was not applied (no AWS account
# was available in the analysis environment). Run `terraform validate` and `terraform plan` first.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.70" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "cloudtrail-rt-detection", RunId = var.run_id, Owner = var.owner }
  }
}

data "aws_caller_identity" "me" {}

# ---------------- Storage (prepared data, models, alerts) ----------------
resource "aws_s3_bucket" "data" {
  bucket        = "${var.name_prefix}-${data.aws_caller_identity.me.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "aws:kms" }
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ---------------- Stages 1-2: telemetry ingestion ----------------
resource "aws_kinesis_stream" "events" {
  name             = "${var.name_prefix}-events"
  shard_count      = var.shard_count
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
  stream_mode_details { stream_mode = "PROVISIONED" }
}

# ---------------- Stages 3-5: EMR cluster running Spark Structured Streaming ----------------
resource "aws_iam_role" "emr_service" {
  name = "${var.name_prefix}-emr-service"
  assume_role_policy = jsonencode({
    Version = "2012-10-17",
    Statement = [{ Effect = "Allow", Principal = { Service = "elasticmapreduce.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_service" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

resource "aws_iam_role" "emr_ec2" {
  name = "${var.name_prefix}-emr-ec2"
  assume_role_policy = jsonencode({
    Version = "2012-10-17",
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

# Least privilege: only this bucket and this stream
resource "aws_iam_role_policy" "emr_ec2" {
  role = aws_iam_role.emr_ec2.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:DeleteObject"],
        Resource = [aws_s3_bucket.data.arn, "${aws_s3_bucket.data.arn}/*"] },
      { Effect = "Allow", Action = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream*",
                                    "kinesis:ListShards", "kinesis:SubscribeToShard"],
        Resource = aws_kinesis_stream.events.arn },
      { Effect = "Allow", Action = ["cloudwatch:PutMetricData", "logs:CreateLogStream", "logs:PutLogEvents"], Resource = "*" }
    ]
  })
}

resource "aws_iam_instance_profile" "emr_ec2" {
  name = "${var.name_prefix}-emr-ec2"
  role = aws_iam_role.emr_ec2.name
}

resource "aws_emr_cluster" "spark" {
  name          = "${var.name_prefix}-spark-${var.core_nodes}n"
  release_label = var.emr_release
  applications  = ["Spark"]
  service_role  = aws_iam_role.emr_service.arn
  log_uri       = "s3://${aws_s3_bucket.data.bucket}/emr-logs/"
  termination_protection            = false
  keep_job_flow_alive_when_no_steps = true
  auto_termination_policy { idle_timeout = 1800 }   # stop paying for idle clusters

  ec2_attributes {
    instance_profile = aws_iam_instance_profile.emr_ec2.arn
    subnet_id        = var.subnet_id
  }
  master_instance_group { instance_type = var.instance_type }
  core_instance_group {
    instance_type  = var.instance_type
    instance_count = var.core_nodes
  }
  configurations_json = jsonencode([
    { Classification = "spark-defaults",
      Properties = { "spark.sql.streaming.stateStore.providerClass" = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
                     "spark.sql.session.timeZone" = "UTC" } }
  ])
}

resource "aws_cloudwatch_log_group" "pipeline" {
  name              = "/${var.name_prefix}/pipeline"
  retention_in_days = 14
}

output "bucket" { value = aws_s3_bucket.data.bucket }
output "stream" { value = aws_kinesis_stream.events.name }
output "emr_cluster_id" { value = aws_emr_cluster.spark.id }
