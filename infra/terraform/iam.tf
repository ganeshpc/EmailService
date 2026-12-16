# Two roles, both assumed by ECS, and no access keys anywhere.
# The execution role is for the ECS agent: pull the image, write logs, read the
# two secrets it injects. The task role is what the Java process can do with the
# temporary credentials ECS mounts into the container. The process never sees
# the execution role.

# Account id for the alarm topic policy. Read at plan time from the caller.
# It is not written into this configuration.
data "aws_caller_identity" "current" {}

# Both roles use this trust. ECS assumes them at task start and hands out
# short-lived credentials. There is no IAM user and no access key in this stack.
data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  name               = "${local.name}-execution"
  description        = "ECS agent role: pull the email image, write its logs, read the two injected secrets."
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

# Scoped to this repository, this log group and two secrets. GetAuthorizationToken
# has no resource-level ARN; AWS requires "*". The database secret is included
# because ECS, not the app, reads it in order to inject SPRING_DATASOURCE_PASSWORD.
# A customer-managed KMS key on either secret also needs kms:Decrypt for this role.
data "aws_iam_policy_document" "execution" {
  statement {
    sid = "PullThisImage"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:GetDownloadUrlForLayer",
      "ecr:BatchGetImage",
    ]
    resources = [aws_ecr_repository.service.arn]
  }

  statement {
    sid       = "AuthorizeEcrPull"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid = "WriteThisLogGroup"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.service.arn}:*"]
  }

  statement {
    sid     = "ReadInjectedSecrets"
    actions = ["secretsmanager:GetSecretValue"]
    resources = [
      aws_secretsmanager_secret.smtp_password.arn,
      one(aws_db_instance.postgres.master_user_secret).secret_arn,
    ]
  }
}

resource "aws_iam_role_policy" "execution" {
  name   = "execution"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.execution.json
}

resource "aws_iam_role" "task" {
  name               = "${local.name}-task"
  description        = "Application role: read attachments, publish alarms, and optionally talk to MSK."
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

# The app reads attachment objects by key. It does not upload, and it cannot
# read any other bucket. An event that names a different bucket must be rejected
# in the app. PutMetricData is what lets Micrometer publish the three alarm
# metrics; the condition pins that to the one namespace. If a collector publishes
# those metrics instead, this statement is unused.
data "aws_iam_policy_document" "task" {
  statement {
    sid       = "ReadAttachments"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.attachments.arn}/*"]
  }

  statement {
    sid       = "PublishAlarms"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }

  statement {
    sid       = "PublishAppMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = [var.app_metrics_namespace]
    }
  }
}

resource "aws_iam_role_policy" "task" {
  name   = "task"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task.json
}

# MSK IAM auth. Created only when the platform has confirmed it. The service
# consumes the two main topics and the three retry topics, and produces to the
# retry topics, back to the matching main topic, and to the dead letter topic.
# Read on the dead letter topic is included so a replay using this same role can
# see those events.
data "aws_iam_policy_document" "task_msk" {
  count = var.enable_msk_iam_auth ? 1 : 0

  statement {
    sid = "ConnectToCluster"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
    ]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid = "ReadAndWriteServiceTopics"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData",
    ]
    resources = [for topic in local.kafka_topics : "${local.msk_topic_arn_prefix}/${topic}"]
  }

  # The service uses more than one consumer group: one for each main topic and
  # one for the retry consumers. The exact names are not final, so the grant is
  # every group whose name starts with var.kafka_consumer_group.
  statement {
    sid = "UseConsumerGroup"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = ["${local.msk_group_arn_prefix}/${var.kafka_consumer_group}*"]
  }
}

resource "aws_iam_role_policy" "task_msk" {
  count = var.enable_msk_iam_auth ? 1 : 0

  name   = "msk"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task_msk[0].json

  lifecycle {
    precondition {
      condition     = can(regex("^arn:aws:kafka:[a-z0-9-]+:[0-9]{12}:cluster/.+/.+$", var.msk_cluster_arn))
      error_message = "enable_msk_iam_auth is true, so msk_cluster_arn must be the MSK cluster ARN."
    }
  }
}
