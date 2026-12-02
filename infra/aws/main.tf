data "aws_caller_identity" "current" {}

# ----------------------------------------------------------------- Bucket
resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name

  # Lake de demonstração: permite `terraform destroy` mesmo com arquivos dentro.
  # Em um lake de produção, remova isto.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# -------------------------------------- Role que o Snowflake assume (leitura)
locals {
  # Fase 1: sem o principal do Snowflake ainda, a role confia na própria conta
  # (inofensivo: ninguém externo consegue assumi-la). Fase 2 troca pelo
  # principal real e passa a exigir o external id.
  trust_principal = var.snowflake_iam_user_arn != "" ? var.snowflake_iam_user_arn : "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
}

data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [local.trust_principal]
    }

    dynamic "condition" {
      for_each = var.snowflake_external_id != "" ? [1] : []

      content {
        test     = "StringEquals"
        variable = "sts:ExternalId"
        values   = [var.snowflake_external_id]
      }
    }
  }
}

resource "aws_iam_role" "snowflake" {
  name               = "${var.bucket_name}-snowflake-read"
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

# Menor privilégio: só leitura, só no prefixo bank/.
data "aws_iam_policy_document" "read_bank" {
  statement {
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.lake.arn}/bank/*"]
  }

  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["bank/*", "bank/"]
    }
  }
}

resource "aws_iam_role_policy" "read_bank" {
  name   = "read-bank-prefix"
  role   = aws_iam_role.snowflake.id
  policy = data.aws_iam_policy_document.read_bank.json
}

# ------------------------------- Notificação S3 -> SQS do Snowpipe (fase 3)
resource "aws_s3_bucket_notification" "snowpipe" {
  count  = var.snowpipe_sqs_arn != "" ? 1 : 0
  bucket = aws_s3_bucket.lake.id

  queue {
    queue_arn     = var.snowpipe_sqs_arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "bank/"
  }
}
