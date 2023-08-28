data "aws_iam_policy_document" "emr_job_assume" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "emr_job" {
  name               = "${var.project}-${var.environment}-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_job_assume.json
  tags               = local.tags
}

data "aws_iam_policy_document" "emr_job" {
  statement {
    sid     = "S3ObjectAccess"
    effect  = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts"
    ]
    resources = [
      "${aws_s3_bucket.raw.arn}/*",
      "${aws_s3_bucket.curated.arn}/*"
    ]
  }

  statement {
    sid     = "S3BucketAccess"
    effect  = "Allow"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation"
    ]
    resources = [
      aws_s3_bucket.raw.arn,
      aws_s3_bucket.curated.arn
    ]
  }

  statement {
    sid     = "GlueCatalog"
    effect  = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:CreatePartition",
      "glue:BatchCreatePartition",
      "glue:BatchDeletePartition"
    ]
    resources = ["*"]
  }

  statement {
    sid     = "Logging"
    effect  = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:DescribeLogStreams",
      "logs:PutLogEvents"
    ]
    resources = ["${aws_cloudwatch_log_group.emr_serverless.arn}:*"]
  }

  statement {
    sid     = "Metrics"
    effect  = "Allow"
    actions = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }
}

resource "aws_iam_policy" "emr_job" {
  name        = "${var.project}-${var.environment}-emr-job"
  description = "Permissions for EMR Serverless Spark jobs."
  policy      = data.aws_iam_policy_document.emr_job.json
  tags        = local.tags
}

resource "aws_iam_role_policy_attachment" "emr_job" {
  role       = aws_iam_role.emr_job.name
  policy_arn = aws_iam_policy.emr_job.arn
}
