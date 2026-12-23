# Server access logs of the project bucket (approved: replaces the acquisition-stage logging deferral once the owner turns it on). One bucket (owner decision B,
# Dec 15 2026): the logs go under data_bucket_logs/ of the project bucket itself, expire after 30 days (main.tf) and can be read only by the owner's administrator
# path. The log delivery service may write under data_bucket_logs/ for the project bucket of this account and nothing else; it writes with the bucket default,
# SSE-S3, because AWS delivers server access logs only to a target whose default encryption is SSE-S3 (so the default of this bucket stays SSE-S3 and every other
# writer names the data key). The project profile needs s3:PutBucketLogging on the project bucket before an apply. The owner turns it on with
# scripts/infrastructure/terraform.sh --access-logging role/NAME; the wrapper then keeps the approved reader (plans/access_logging/access_logging.json), so
# every later storage plan carries it. Listing stays open to the project profile, because a bucket head needs s3:ListBucket for every refresh. Log objects cannot
# be read by it.
locals {
  logs_prefix      = "data_bucket_logs/"
  logs_objects     = "${aws_s3_bucket.data.arn}/${local.logs_prefix}*"
  logs_reader_arns = [for name in var.access_logging_reader_principals : "arn:aws:iam::${var.expected_account_id}:${name}"]
  # Before the data key exists, the logs still go to the earlier logging bucket, which this stack no longer declares, and this bucket has no log prefix yet.
  logs_in_data_bucket = var.access_logging_enabled && var.data_key_enabled
  logs_bucket_name    = var.data_key_enabled ? aws_s3_bucket.data.id : "${var.data_bucket_name}-logs"

  # The statements of the log prefix in the bucket policy. The first closes the prefix to every writer but the log delivery service, with or without the key: an
  # identity that holds s3:PutObject there is refused, so nobody else can write SSE-S3. The other two exist while the logs are on.
  log_statements = concat([for statement in [
    {
      Sid       = "DenyLogPrefixWritesExceptLogDelivery"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["s3:PutObject"]
      Resource  = [local.logs_objects]
      Condition = { StringNotEquals = { "aws:PrincipalServiceName" = "logging.s3.amazonaws.com" } }
    }
    ] : statement if var.data_key_enabled], [for statement in [
    {
      Sid       = "AllowLogDeliveryFromTheProjectBucket"
      Effect    = "Allow"
      Principal = { Service = "logging.s3.amazonaws.com" }
      Action    = "s3:PutObject"
      Resource  = local.logs_objects
      Condition = {
        ArnLike      = { "aws:SourceArn" = aws_s3_bucket.data.arn }
        StringEquals = { "aws:SourceAccount" = var.expected_account_id }
      }
    },
    {
      Sid       = "DenyLogReadsToEveryoneElse"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging"]
      Resource  = [local.logs_objects]
      Condition = { ArnNotLike = { "aws:PrincipalArn" = local.logs_reader_arns } }
    }
  ] : statement if local.logs_in_data_bucket])
}

resource "aws_s3_bucket_logging" "data" {
  count = var.access_logging_enabled ? 1 : 0

  bucket        = aws_s3_bucket.data.id
  target_bucket = local.logs_bucket_name
  target_prefix = local.logs_prefix

  depends_on = [aws_s3_bucket_policy.tls]

  # A storage plan without the logging inputs (a checkout without the approved reader) would remove this setting and so stop the delivery of the logs.
  # Terraform refuses such a plan. To turn the logs off on purpose, remove this block in a reviewed commit first.
  lifecycle {
    prevent_destroy = true
  }
}
