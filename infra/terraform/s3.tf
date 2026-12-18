# Attachments use the claim check pattern. The publisher uploads the file here
# and the Kafka event carries only the bucket, the key, the file name, the
# content type and the size. This service streams the object while it sends.
# Kafka messages stay small. Objects are deleted after 30 days, the same
# retention as events and status rows.

resource "aws_s3_bucket" "attachments" {
  bucket = var.attachments_bucket_name
}

# ACLs are off. Ownership stays with the bucket, so a publisher cannot mark an
# object public with an ACL.
resource "aws_s3_bucket_ownership_controls" "attachments" {
  bucket = aws_s3_bucket.attachments.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

# Four switches, all on. Together they reject a public ACL, a public policy,
# and a request that tries to ignore that.
resource "aws_s3_bucket_public_access_block" "attachments" {
  bucket                  = aws_s3_bucket.attachments.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Encrypt every object with an S3-managed key. Publishers do not choose a key.
resource "aws_s3_bucket_server_side_encryption_configuration" "attachments" {
  bucket = aws_s3_bucket.attachments.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# 30 days, then the object is gone. That matches the design retention. The app
# does not delete the file itself. Incomplete multipart uploads are aborted
# sooner so a failed upload does not sit there until the 30 day rule.
resource "aws_s3_bucket_lifecycle_configuration" "attachments" {
  bucket = aws_s3_bucket.attachments.id

  rule {
    id     = "delete-attachments-after-30-days"
    status = "Enabled"

    filter {}

    expiration {
      days = 30
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# One prefix per publishing service. A key looks like "order-service/invoice.pdf",
# where the first path segment is the source service name from the event.
# This service reads any prefix, because it sends mail for every publisher.
# Each publisher, when listed in attachment_publishers, may write only its own
# prefix. Publishers not listed here are granted access by their own stack.
# Cross-account publishers also need s3:PutObject on their own role.
resource "aws_s3_bucket_policy" "attachments" {
  bucket = aws_s3_bucket.attachments.id
  policy = data.aws_iam_policy_document.attachments.json

  depends_on = [aws_s3_bucket_public_access_block.attachments]
}

# The policy document behind the bucket. Deny cleartext, then one write grant
# per publisher prefix when attachment_publishers is set.
data "aws_iam_policy_document" "attachments" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.attachments.arn,
      "${aws_s3_bucket.attachments.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  dynamic "statement" {
    for_each = var.attachment_publishers

    content {
      effect = "Allow"
      actions = [
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts",
      ]
      resources = ["${aws_s3_bucket.attachments.arn}/${statement.key}/*"]

      principals {
        type        = "AWS"
        identifiers = [statement.value]
      }
    }
  }

  dynamic "statement" {
    for_each = var.attachment_publishers

    content {
      effect    = "Allow"
      actions   = ["s3:ListBucket"]
      resources = [aws_s3_bucket.attachments.arn]

      principals {
        type        = "AWS"
        identifiers = [statement.value]
      }

      condition {
        test     = "StringLike"
        variable = "s3:prefix"
        values   = ["${statement.key}/*", statement.key]
      }
    }
  }
}
