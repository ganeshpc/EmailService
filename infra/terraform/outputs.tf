# Values the deploy and the platform team need after apply. Passwords are not
# outputs. Secret ARNs identify the box, not the value inside it.

# Push the service image here. The tag is var.image_tag, not this URL.
output "ecr_repository_url" {
  description = "Registry URL for the service image, without a tag."
  value       = aws_ecr_repository.service.repository_url
}

output "ecs_cluster_name" {
  description = "Cluster the service runs in."
  value       = aws_ecs_cluster.service.name
}

output "ecs_service_name" {
  description = "Fargate service name. Desired count is fixed. The task reads it as EMAILSERVICE_CAPACITY_INSTANCES."
  value       = aws_ecs_service.service.name
}

# Give this id to the platform team so the MSK broker security group can allow it inbound.
output "service_security_group_id" {
  description = "Security group attached to the tasks. MSK must allow this group on the broker port."
  value       = aws_security_group.service.id
}

output "alb_dns_name" {
  description = "Private DNS name of the internal load balancer. Callers use the API Gateway URL, not this name."
  value       = aws_lb.service.dns_name
}

# Publishers sign HTTPS requests to this host with SigV4. The hostname is on the public internet.
output "api_endpoint" {
  description = "Base URL of the HTTP API. Callers sign requests with SigV4."
  value       = aws_apigatewayv2_api.service.api_endpoint
}

# Give this ARN to the team that owns a publisher role in this account. They attach it. This module does not attach it unless attach_api_invoke_policy is true.
output "api_invoke_policy_arn" {
  description = "Customer-managed policy that allows execute-api:Invoke on this API."
  value       = aws_iam_policy.invoke_api.arn
}

output "rds_address" {
  description = "Postgres hostname. The task already receives the JDBC URL."
  value       = aws_db_instance.postgres.address
}

output "rds_master_user_secret_arn" {
  description = "Secrets Manager ARN of the RDS-managed master password. ECS injects the password field."
  value       = one(aws_db_instance.postgres.master_user_secret).secret_arn
}

# Put the mail password into this secret as a plain string before tasks can start.
output "smtp_password_secret_arn" {
  description = "Secrets Manager ARN of the mail server password. Terraform does not store the value."
  value       = aws_secretsmanager_secret.smtp_password.arn
}

output "attachments_bucket_name" {
  description = "Bucket publishers upload to, under one prefix per service. Objects expire after 30 days."
  value       = aws_s3_bucket.attachments.bucket
}

output "alerts_topic_arn" {
  description = "SNS topic for CloudWatch alarms and for alerts the app publishes itself."
  value       = aws_sns_topic.alerts.arn
}

output "log_group_name" {
  description = "CloudWatch log group for the tasks. Retention is 30 days."
  value       = aws_cloudwatch_log_group.service.name
}

output "task_role_arn" {
  description = "Role the Java process receives. It can read attachments, publish to the alarm topic, and optionally talk to MSK."
  value       = aws_iam_role.task.arn
}

output "execution_role_arn" {
  description = "Role the ECS agent uses to pull the image, write logs and read the injected secrets."
  value       = aws_iam_role.execution.arn
}

# Echoed so a platform ticket can copy the names this stack's IAM policy allows.
output "kafka_topic_names" {
  description = "Topic names the platform team creates. This stack does not create them."
  value       = var.kafka_topic_names
}
