# Names and values derived from inputs. Resource files consume these so the
# same string is not reassembled, slightly differently, in ten places.

locals {
  # Stem for names AWS caps at 32 characters (the load balancer and its target group).
  # name_prefix is validated to keep "${name_prefix}-email-alb" inside that cap.
  name = "${var.name_prefix}-email"

  # The six topics the platform team creates. This service does not create them.
  # Order is the order used in the IAM policy and in the task environment.
  kafka_topics = [
    var.kafka_topic_names.normal,
    var.kafka_topic_names.high,
    var.kafka_topic_names.retry_30s,
    var.kafka_topic_names.retry_5m,
    var.kafka_topic_names.retry_1h,
    var.kafka_topic_names.dead_letter,
  ]

  # MSK IAM ARNs share the cluster name and id. Only the resource type changes.
  # cluster: arn:aws:kafka:region:account:cluster/name/uuid
  # topic:   arn:aws:kafka:region:account:topic/name/uuid/<topic>
  # group:   arn:aws:kafka:region:account:group/name/uuid/<consumer-group>
  # Empty when IAM auth is off; the policy that would use these is not created then.
  msk_topic_arn_prefix = replace(var.msk_cluster_arn, ":cluster/", ":topic/")
  msk_group_arn_prefix = replace(var.msk_cluster_arn, ":cluster/", ":group/")

  # Memory sizes (MiB) Fargate accepts for each vCPU setting. 1024 CPU units = 1 vCPU.
  fargate_memory_mib = {
    256  = [512, 1024, 2048]
    512  = [1024, 2048, 3072, 4096]
    1024 = [2048, 3072, 4096, 5120, 6144, 7168, 8192]
    2048 = [for n in range(4, 17) : n * 1024]
    4096 = [for n in range(8, 31) : n * 1024]
  }

  # Non-secret settings this stack knows better than a tfvars file does.
  # merge() lets these win over the same keys in var.app_environment, so the
  # process cannot drift from the task count (the rate limit is divided by it),
  # the database, the bucket, the alarm topic or the token issuer.
  # Rename a key here when the Java service binds a different Spring property.
  managed_environment = {
    EMAIL_INSTANCE_COUNT                                 = tostring(var.desired_count)
    SPRING_MAIL_PORT                                     = tostring(var.mail_server_port)
    SPRING_DATASOURCE_URL                                = "jdbc:postgresql://${aws_db_instance.postgres.address}:${aws_db_instance.postgres.port}/${aws_db_instance.postgres.db_name}?sslmode=require"
    SPRING_DATASOURCE_USERNAME                           = var.db_username
    ALERTS_SNS_TOPIC_ARN                                 = aws_sns_topic.alerts.arn
    ATTACHMENTS_S3_BUCKET                                = aws_s3_bucket.attachments.bucket
    SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI = var.jwt_issuer
    KAFKA_TOPIC_NORMAL                                   = var.kafka_topic_names.normal
    KAFKA_TOPIC_HIGH                                     = var.kafka_topic_names.high
    KAFKA_TOPIC_RETRY_30S                                = var.kafka_topic_names.retry_30s
    KAFKA_TOPIC_RETRY_5M                                 = var.kafka_topic_names.retry_5m
    KAFKA_TOPIC_RETRY_1H                                 = var.kafka_topic_names.retry_1h
    KAFKA_TOPIC_DEAD_LETTER                              = var.kafka_topic_names.dead_letter
    # Prefix only. The app builds one group name per main topic and per retry consumer.
    KAFKA_CONSUMER_GROUP = var.kafka_consumer_group
  }

  app_environment = merge(var.app_environment, local.managed_environment)
}
