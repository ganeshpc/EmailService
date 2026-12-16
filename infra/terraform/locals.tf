# Names and values derived from inputs. Resource files consume these so the
# same string is not reassembled, slightly differently, in ten places.
# Environment variable names are the ones ProductionEnvironmentBindingTest locks.
# See docs/configuration.md. Do not invent a second spelling.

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
  # cluster:          arn:aws:kafka:region:account:cluster/name/uuid
  # topic:            arn:aws:kafka:region:account:topic/name/uuid/<topic>
  # group:            arn:aws:kafka:region:account:group/name/uuid/<consumer-group>
  # transactional-id: arn:aws:kafka:region:account:transactional-id/name/uuid/<id>
  msk_topic_arn_prefix            = replace(var.msk_cluster_arn, ":cluster/", ":topic/")
  msk_group_arn_prefix            = replace(var.msk_cluster_arn, ":cluster/", ":group/")
  msk_transactional_id_arn_prefix = replace(var.msk_cluster_arn, ":cluster/", ":transactional-id/")

  # Memory sizes (MiB) Fargate accepts for each vCPU setting. 1024 CPU units = 1 vCPU.
  fargate_memory_mib = {
    256  = [512, 1024, 2048]
    512  = [1024, 2048, 3072, 4096]
    1024 = [2048, 3072, 4096, 5120, 6144, 7168, 8192]
    2048 = [for n in range(4, 17) : n * 1024]
    4096 = [for n in range(8, 31) : n * 1024]
  }

  # Second connector. The API load balancer does not route here.
  # Production reads metrics from CloudWatch. 8081 is the service default.
  metrics_port = 8081

  # 587 is STARTTLS. 465 is TLS from the first byte. mail_server_port only allows those two.
  smtp_transport = var.mail_server_port == 465 ? "SMTPS" : "SMTP_TLS"

  # Settings this stack knows, under the names the service actually binds.
  # merge() lets these win over the same keys in var.app_environment.
  # The gateway and the service check the same single audience. jwt_audience
  # is a list because API Gateway wants a list; the service property is one string.
  managed_environment = {
    EMAILSERVICE_CAPACITY_INSTANCES                     = tostring(var.desired_count)
    EMAILSERVICE_SMTP_PORT                              = tostring(var.mail_server_port)
    EMAILSERVICE_SMTP_TRANSPORT                         = local.smtp_transport
    EMAILSERVICE_SMTP_FROMADDRESS                       = var.smtp_from_address
    SPRING_DATASOURCE_URL                               = "jdbc:postgresql://${aws_db_instance.postgres.address}:${aws_db_instance.postgres.port}/${aws_db_instance.postgres.db_name}?sslmode=require"
    SPRING_DATASOURCE_USERNAME                          = var.db_username
    EMAILSERVICE_ATTACHMENTS_BUCKET                     = aws_s3_bucket.attachments.bucket
    EMAILSERVICE_ATTACHMENTS_REGION                     = var.aws_region
    EMAILSERVICE_OBSERVABILITY_ALERTTOPICARN            = aws_sns_topic.alerts.arn
    EMAILSERVICE_OBSERVABILITY_ALERTREGION              = var.aws_region
    EMAILSERVICE_OBSERVABILITY_METRICSPORT              = tostring(local.metrics_port)
    EMAILSERVICE_TOPICS_NORMAL                          = var.kafka_topic_names.normal
    EMAILSERVICE_TOPICS_HIGH                            = var.kafka_topic_names.high
    EMAILSERVICE_TOPICS_RETRY30S                        = var.kafka_topic_names.retry_30s
    EMAILSERVICE_TOPICS_RETRY5M                         = var.kafka_topic_names.retry_5m
    EMAILSERVICE_TOPICS_RETRY1H                         = var.kafka_topic_names.retry_1h
    EMAILSERVICE_TOPICS_DLT                             = var.kafka_topic_names.dead_letter
    EMAILSERVICE_CONSUMERGROUPPREFIX                    = var.kafka_consumer_group
    SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUERURI = var.jwt_issuer
    EMAILSERVICE_SECURITY_AUDIENCE                      = one(var.jwt_audience)
    MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_ENABLED        = "true"
    MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_NAMESPACE      = var.app_metrics_namespace
    MANAGEMENT_TRACING_SAMPLING_PROBABILITY             = tostring(var.tracing_sampling_probability)
  }

  # Empty unless IAM auth is on. An empty value in the service means plaintext.
  # Do not also set the msk-iam Spring profile. The two must not be combined with local.
  kafka_auth_environment = var.enable_msk_iam_auth ? { EMAILSERVICE_KAFKA_AUTH = "msk-iam" } : {}

  app_environment = merge(var.app_environment, local.managed_environment, local.kafka_auth_environment)
}
