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
  description        = "ECS agent role: pull the email image, write its logs, read the injected secrets."
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

# Scoped to this repository, this log group and the injected secrets. GetAuthorizationToken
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
      aws_secretsmanager_secret.gateway.arn,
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

# MSK IAM auth. Created only when enable_msk_iam_auth is true, which also sets
# EMAILSERVICE_KAFKA_AUTH=msk-iam. The service consumes both main topics and the
# three retry topics, and produces to the retry topics, back to both main topics,
# and to the dead letter topic. The producer sets enable.idempotence, so Kafka
# 2.8+ needs WriteDataIdempotently on the cluster (MSK IAM does not imply it
# from WriteData on a named topic). The lag probe's admin client calls
# describeTopics (DescribeTopic), listOffsets (ReadData, the READ ACL) and
# listConsumerGroupOffsets (DescribeGroup). Groups are <prefix>-normal,
# <prefix>-high and <prefix>-retry.
data "aws_iam_policy_document" "task_msk" {
  count = var.enable_msk_iam_auth ? 1 : 0

  statement {
    sid = "ConnectToCluster"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
      # Idempotent produce. Cluster resource, not a topic. See the MSK IAM guide.
      "kafka-cluster:WriteDataIdempotently",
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

  # Idempotent writes also need transactional-id access on MSK, even though this
  # service does not open a Kafka transaction. The id is chosen by the client.
  statement {
    sid = "IdempotentProducerTransactionalId"
    actions = [
      "kafka-cluster:DescribeTransactionalId",
      "kafka-cluster:AlterTransactionalId",
    ]
    resources = ["${local.msk_transactional_id_arn_prefix}/*"]
  }

  statement {
    sid = "UseConsumerGroup"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = ["${local.msk_group_arn_prefix}/${var.kafka_consumer_group}*"]
  }
}

# Identity policy a publisher role needs in order to call this HTTP API.
# Same-account roles can be granted by this policy alone. HTTP APIs have no
# resource policy, so a role in another account cannot be granted that way.
# See docs/deployment.md.
data "aws_iam_policy_document" "invoke_api" {
  statement {
    sid     = "InvokeEmailHttpApi"
    actions = ["execute-api:Invoke"]
    resources = [
      "arn:aws:execute-api:${var.aws_region}:${data.aws_caller_identity.current.account_id}:${aws_apigatewayv2_api.service.id}/$default/*",
      "arn:aws:execute-api:${var.aws_region}:${data.aws_caller_identity.current.account_id}:${aws_apigatewayv2_api.service.id}/$default/*/*",
    ]
  }
}

resource "aws_iam_policy" "invoke_api" {
  name        = "${local.name}-invoke-api"
  description = "Allows execute-api:Invoke on the email HTTP API stage named $default."
  policy      = data.aws_iam_policy_document.invoke_api.json

  lifecycle {
    precondition {
      condition = !var.attach_api_invoke_policy || alltrue([
        for arn in values(var.api_callers) :
        startswith(arn, "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/")
      ])
      error_message = "attach_api_invoke_policy can only attach roles in this account. A caller in another account must assume a role here."
    }
  }
}

# Optional. The role argument is the name, which is the last path segment of the ARN.
resource "aws_iam_role_policy_attachment" "api_callers" {
  for_each = var.attach_api_invoke_policy ? var.api_callers : {}

  role       = element(split("/", each.value), length(split("/", each.value)) - 1)
  policy_arn = aws_iam_policy.invoke_api.arn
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
