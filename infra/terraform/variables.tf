# Inputs for the email notification service. Account ids, the real network and
# hostnames come from a gitignored tfvars file (copy example.tfvars). Nothing
# in this file is a secret.

# Region for every resource. No default, so a plan cannot land in the wrong place.
variable "aws_region" {
  type        = string
  description = "AWS region, for example eu-west-1."
}

# Short prefix on resource names. Kept small because the load balancer name has a 32 character limit.
variable "name_prefix" {
  type        = string
  description = "Lowercase prefix for resource names, 1-20 characters. Example: email."

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,18}[a-z0-9]$", var.name_prefix)) || can(regex("^[a-z]$", var.name_prefix))
    error_message = "name_prefix must be 1-20 characters, start with a letter, end with a letter or digit, and use only lowercase letters, digits and hyphens."
  }
}

# The company VPC already exists. This module does not create a network.
variable "vpc_id" {
  type        = string
  description = "Id of the existing VPC the tasks, load balancer and database join."

  validation {
    condition     = startswith(var.vpc_id, "vpc-")
    error_message = "vpc_id must be a VPC id (vpc-...)."
  }
}

# Private subnets, at least two Availability Zones, for tasks, the internal load balancer, the VPC link and RDS.
variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnet ids in at least two Availability Zones. Tasks and the internal load balancer run here and do not get public addresses."

  validation {
    condition     = length(var.private_subnet_ids) >= 2 && alltrue([for id in var.private_subnet_ids : startswith(id, "subnet-")])
    error_message = "Provide at least two private subnet ids (subnet-...), in different Availability Zones."
  }
}

# Fixed task count. The app divides the 50 emails/second budget and the 20 SMTP connections by this number.
# Autoscaling would make those slices wrong, so the value is only allowed to be 3 or 4.
variable "desired_count" {
  type        = number
  description = "How many Fargate tasks to run. Must be 3 or 4. There is no autoscaling."
  default     = 3

  validation {
    condition     = contains([3, 4], var.desired_count)
    error_message = "desired_count must be 3 or 4. The send rate and the SMTP pool are split by this number, so it cannot move on its own."
  }
}

# API and /actuator/health. The load balancer targets this port. Prometheus is 8081 and is not routed here.
variable "container_port" {
  type        = number
  description = "Port for the API and the actuator health endpoint. The load balancer forwards only this port."
  default     = 8080

  validation {
    condition     = var.container_port == 8080
    error_message = "The service listens on 8080. Port 8081 is Prometheus and is not the load balancer port."
  }
}

# Fargate sizes. 1024 CPU units is one vCPU. Memory must be a legal partner for that CPU (checked on the task definition).
variable "task_cpu" {
  type        = number
  description = "Fargate CPU units for one task. 1024 is one vCPU. Allowed: 256, 512, 1024, 2048, 4096."
  default     = 1024

  validation {
    condition     = contains([256, 512, 1024, 2048, 4096], var.task_cpu)
    error_message = "task_cpu must be 256, 512, 1024, 2048 or 4096."
  }
}

variable "task_memory" {
  type        = number
  description = "Fargate memory in MiB for one task. Must be a legal pair with task_cpu. Default 2048 suits one vCPU while streaming attachments."
  default     = 2048
}

# The image architecture. A mismatch makes every task fail at startup.
variable "cpu_architecture" {
  type        = string
  description = "CPU architecture of the published image: X86_64 or ARM64."
  default     = "X86_64"

  validation {
    condition     = contains(["X86_64", "ARM64"], var.cpu_architecture)
    error_message = "cpu_architecture must be X86_64 or ARM64."
  }
}

# Tag pushed to ECR. Use a git sha in a real deploy. The repository is mutable so a tag can be replaced while the pipeline is still young.
variable "image_tag" {
  type        = string
  description = "Image tag in the ECR repository this stack creates. Use a git sha."

  validation {
    condition     = length(var.image_tag) > 0 && !strcontains(var.image_tag, " ")
    error_message = "image_tag must be a non-empty tag with no spaces."
  }
}

# Non-secret settings Terraform does not own: broker list, mail host and username,
# and the OTLP endpoint. Names are in docs/configuration.md. Passwords do not belong here.
variable "app_environment" {
  type        = map(string)
  description = "Extra environment variables. Set SPRING_KAFKA_BOOTSTRAPSERVERS, EMAILSERVICE_SMTP_HOST, EMAILSERVICE_SMTP_USERNAME and MANAGEMENT_OTLP_TRACING_ENDPOINT. Keys in locals.tf are overwritten with real resource values."
  default     = {}

  validation {
    condition = alltrue([
      for key in keys(var.app_environment) : !can(regex("(?i)password|secret", key))
    ])
    error_message = "Do not put passwords or secrets in app_environment. The mail and database passwords are injected from Secrets Manager."
  }
}

# Env var for email-service.smtp.password. The value comes from Secrets Manager, not from this map.
variable "smtp_password_env_name" {
  type        = string
  description = "Environment variable holding the mail server password, injected from Secrets Manager. The service binds EMAILSERVICE_SMTP_PASSWORD."
  default     = "EMAILSERVICE_SMTP_PASSWORD"
}

# Env var that receives the RDS master password. RDS stores that password; ECS injects one JSON field from it.
variable "db_password_env_name" {
  type        = string
  description = "Environment variable holding the database password, injected from the RDS-managed secret."
  default     = "SPRING_DATASOURCE_PASSWORD"
}

# Publishers that may call the REST API. The key is the service name the app
# uses for ownership. The value is that publisher's IAM role ARN. The event
# parser stores a source service name of at most 64 characters and does not
# check the alphabet. This map uses a lowercase slug so the name is safe to
# compare and to use as an S3 prefix.
variable "api_callers" {
  type        = map(string)
  description = "Map of publishing service name to the IAM role ARN allowed to call the API. The task receives the pairs as a comma-separated list. At least one entry: the service refuses to start in gateway-iam mode with no callers."

  validation {
    condition     = length(var.api_callers) > 0
    error_message = "api_callers needs at least one publisher. The service will not start in gateway-iam mode without a caller mapping."
  }

  validation {
    condition     = length(distinct(values(var.api_callers))) == length(var.api_callers)
    error_message = "Each role ARN may appear once in api_callers. One role mapping to two service names is ambiguous, and the service rejects it."
  }

  validation {
    condition = alltrue([
      for name, arn in var.api_callers :
      can(regex("^[a-z0-9][a-z0-9-]{0,63}$", name)) &&
      can(regex("^arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$", arn)) &&
      !strcontains(arn, "*")
    ])
    error_message = "Each api_callers key must be a 1-64 character lowercase slug. Each value must be an IAM role ARN with no wildcard."
  }
}

# Publisher roles usually belong to another stack. Attaching here only works for roles in this account.
variable "attach_api_invoke_policy" {
  type        = bool
  description = "When true, attach the execute-api invoke policy to each role in api_callers. Leave false when those roles are managed elsewhere. Roles in another account cannot be attached from here."
  default     = false
}

# Where the company mail server lives on the network. The hostname is EMAILSERVICE_SMTP_HOST in app_environment. The CIDR is only the security group.
variable "mail_server_cidr_blocks" {
  type        = list(string)
  description = "CIDR blocks of the mail server. Tasks may open SMTP only to these addresses. Prefer a /32 per host."

  validation {
    condition     = length(var.mail_server_cidr_blocks) > 0 && alltrue([for c in var.mail_server_cidr_blocks : can(cidrhost(c, 0))])
    error_message = "mail_server_cidr_blocks must be one or more CIDR blocks, for example 10.1.2.3/32."
  }
}

# 587 is STARTTLS (SMTP_TLS). 465 is TLS from the first byte (SMTPS). The task transport is chosen from this port.
variable "mail_server_port" {
  type        = number
  description = "TCP port of the mail server. 587 sets EMAILSERVICE_SMTP_TRANSPORT to SMTP_TLS. 465 sets SMTPS."
  default     = 587

  validation {
    condition     = contains([465, 587], var.mail_server_port)
    error_message = "mail_server_port must be 587 (STARTTLS) or 465 (SMTPS)."
  }
}

# Placeholder until the company domain replaces notification@companyname.com. The service uses this as the From address when the event omits one.
variable "smtp_from_address" {
  type        = string
  description = "Default From address, injected as EMAILSERVICE_SMTP_FROMADDRESS. Replace the placeholder domain before a real deploy."
  default     = "notification@companyname.com"

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.smtp_from_address))
    error_message = "smtp_from_address must look like an email address."
  }
}

# Fraction of traces to export. 0.1 is the service default: about 5 traces a second at 50 emails a second.
variable "tracing_sampling_probability" {
  type        = number
  description = "MANAGEMENT_TRACING_SAMPLING_PROBABILITY. 1 exports every trace. 0.1 is the production default."
  default     = 0.1

  validation {
    condition     = var.tracing_sampling_probability >= 0 && var.tracing_sampling_probability <= 1
    error_message = "tracing_sampling_probability must be between 0 and 1."
  }
}

# MSK is reached over the private network. Prefer the brokers' security group. CIDRs are the fallback when the group is not known yet.
variable "msk_security_group_id" {
  type        = string
  description = "Security group on the MSK brokers. Leave null only if msk_broker_cidr_blocks is set. The platform team must allow this service's security group inbound on the brokers."
  default     = null

  validation {
    condition     = var.msk_security_group_id == null || startswith(var.msk_security_group_id, "sg-")
    error_message = "msk_security_group_id must be null or a security group id (sg-...)."
  }
}

variable "msk_broker_cidr_blocks" {
  type        = list(string)
  description = "Optional broker CIDRs, used when the MSK security group id is not available. Set the security group, these CIDRs, or both."
  default     = []

  validation {
    condition     = alltrue([for c in var.msk_broker_cidr_blocks : can(cidrhost(c, 0))])
    error_message = "msk_broker_cidr_blocks must be CIDR blocks."
  }
}

# 9098 is IAM auth on MSK. 9096 is SASL/SCRAM. The open item is which one the platform enabled.
variable "msk_broker_port" {
  type        = number
  description = "Broker port. 9098 for MSK IAM auth, 9096 for username and password."
  default     = 9098

  validation {
    condition     = var.msk_broker_port > 0 && var.msk_broker_port < 65536
    error_message = "msk_broker_port must be between 1 and 65535."
  }
}

# Preferred Kafka auth: the task role, no stored password. Off until the platform confirms IAM auth is enabled.
variable "enable_msk_iam_auth" {
  type        = bool
  description = "When true, the task role may connect, read and write the six topics and every consumer group whose name starts with kafka_consumer_group. When false, no MSK IAM permissions are created."
  default     = false
}

variable "msk_cluster_arn" {
  type        = string
  description = "MSK cluster ARN. Required only when enable_msk_iam_auth is true. Shape: arn:aws:kafka:region:account:cluster/name/uuid."
  default     = ""
}

# Topic names the platform creates. Partition counts and retention are documented in docs/deployment.md, not created here.
variable "kafka_topic_names" {
  type = object({
    normal      = string
    high        = string
    retry_30s   = string
    retry_5m    = string
    retry_1h    = string
    dead_letter = string
  })
  description = "Names of the six Kafka topics. normal and high are the main topics. The three retry topics are shared by both priorities. dead_letter is for permanent failures."
  default = {
    normal      = "email.events.normal"
    high        = "email.events.high"
    retry_30s   = "email.retry.30s"
    retry_5m    = "email.retry.5m"
    retry_1h    = "email.retry.1h"
    dead_letter = "email.dlt"
  }

  validation {
    condition = length(distinct([
      var.kafka_topic_names.normal,
      var.kafka_topic_names.high,
      var.kafka_topic_names.retry_30s,
      var.kafka_topic_names.retry_5m,
      var.kafka_topic_names.retry_1h,
      var.kafka_topic_names.dead_letter,
      ])) == 6 && alltrue([
      for name in [
        var.kafka_topic_names.normal,
        var.kafka_topic_names.high,
        var.kafka_topic_names.retry_30s,
        var.kafka_topic_names.retry_5m,
        var.kafka_topic_names.retry_1h,
        var.kafka_topic_names.dead_letter,
      ] : can(regex("^[A-Za-z0-9._-]{1,249}$", name))
    ])
    error_message = "The six topic names must be distinct, 1-249 characters, using letters, digits, dots, underscores and hyphens."
  }
}

# The service appends -normal, -high and -retry. IAM allows the prefix plus anything after it.
variable "kafka_consumer_group" {
  type        = string
  description = "Prefix of the Kafka consumer groups. The service uses <prefix>-normal, <prefix>-high and <prefix>-retry. The MSK policy allows every group name that starts with this value. Injected as EMAILSERVICE_CONSUMERGROUPPREFIX."
  default     = "email-service"

  validation {
    condition     = can(regex("^[A-Za-z0-9._-]{1,249}$", var.kafka_consumer_group))
    error_message = "kafka_consumer_group must be 1-249 characters of letters, digits, dots, underscores and hyphens."
  }
}

# Globally unique bucket name. Publishers and this service must agree on it. The event carries the bucket and the key.
variable "attachments_bucket_name" {
  type        = string
  description = "Name of the shared attachments bucket. One prefix per publishing service, for example order-service/file.pdf."

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.attachments_bucket_name))
    error_message = "attachments_bucket_name must be a DNS-style S3 name, 3-63 characters."
  }
}

# Optional grants so each publisher can upload only under its own prefix. Empty means those grants live in another stack.
variable "attachment_publishers" {
  type        = map(string)
  description = "Map of publishing service name (the key prefix) to the IAM role ARN allowed to upload under that prefix. This service's task role can read the whole bucket and is not listed here."
  default     = {}

  validation {
    condition = alltrue([
      for prefix, arn in var.attachment_publishers :
      can(regex("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$", prefix)) && startswith(arn, "arn:aws:iam::")
    ])
    error_message = "Each attachment_publishers key must be a service name and each value must be an IAM ARN."
  }
}

# Initial database Postgres creates. Templates and the send-status table live here. The app creates the tables.
variable "db_name" {
  type        = string
  description = "Postgres database name."
  default     = "email"

  validation {
    condition     = can(regex("^[a-zA-Z][a-zA-Z0-9_]{0,62}$", var.db_name))
    error_message = "db_name must start with a letter and contain only letters, digits and underscores."
  }
}

variable "db_username" {
  type        = string
  description = "Postgres master username. The password is managed by RDS in Secrets Manager, not set here."
  default     = "email_service"

  validation {
    condition     = can(regex("^[a-zA-Z][a-zA-Z0-9_]{0,62}$", var.db_username))
    error_message = "db_username must start with a letter and contain only letters, digits and underscores."
  }
}

# A major version such as "16" is passed through. If apply rejects it, set the full version the region offers.
variable "db_engine_version" {
  type        = string
  description = "Postgres engine version, for example 16 or 16.8. Confirm it with the region before a real apply."
  default     = "16"
}

variable "db_instance_class" {
  type        = string
  description = "RDS instance size. Templates and status rows are small. db.t4g.small is a starting point, not a capacity promise."
  default     = "db.t4g.small"
}

variable "db_allocated_storage" {
  type        = number
  description = "Initial Postgres storage in GiB. gp3 requires at least 20."
  default     = 20
}

variable "db_max_allocated_storage" {
  type        = number
  description = "Upper bound RDS may grow the disk to, in GiB. Growth is storage, not a second instance."
  default     = 100
}

# A failure of one Availability Zone should not take the templates and the status table with it.
variable "db_multi_az" {
  type        = bool
  description = "Run a synchronous standby in another Availability Zone."
  default     = true
}

# Stops terraform destroy from deleting the database until a human turns this off.
variable "db_deletion_protection" {
  type        = bool
  description = "When true, the database cannot be deleted until this is set to false and applied."
  default     = true
}

# How many images to keep. Scan-on-push still runs on every push; this only limits storage.
variable "ecr_keep_image_count" {
  type        = number
  description = "How many images to retain in ECR. Older ones are expired."
  default     = 20

  validation {
    condition     = var.ecr_keep_image_count >= 5 && var.ecr_keep_image_count <= 100
    error_message = "ecr_keep_image_count must be between 5 and 100."
  }
}

# Same string is written to MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_NAMESPACE and used by the alarms.
variable "app_metrics_namespace" {
  type        = string
  description = "CloudWatch namespace for the service metrics. The task turns export on and may call PutMetricData only in this namespace."
  default     = "email-service"
}

# Micrometer appends .value to the gauge email.circuit.breaker.open. Dimension breaker=smtp is fixed on the alarm.
variable "metric_circuit_breaker_open_name" {
  type        = string
  description = "Gauge that is 1 while the SMTP circuit breaker is open and 0 when it is closed or half-open. Dimension breaker=smtp."
  default     = "email.circuit.breaker.open.value"
}

# Maximum > 0 over 60 seconds is right only when this metric is a per-period
# count: events dead-lettered in that minute. A cumulative total stays above
# zero after the first event, and the alarm would never clear. Micrometer's
# CloudWatch registry publishes counters as per-step deltas, which is the
# intended source. A gauge of topic depth would need a different alarm.
variable "metric_dead_letter_count_name" {
  type        = string
  description = "Per-period count of events dead-lettered in the alarm window. Micrometer names the counter email.dlt.count. Do not point this at a cumulative total."
  default     = "email.dlt.count"
}

variable "metric_failure_rate_name" {
  type        = string
  description = "Gauge email.send.failure.rate.value: percent of SMTP outcomes that failed in the last 60 seconds on one instance. No dimensions."
  default     = "email.send.failure.rate.value"
}

# The design says to set this after real traffic. 10 is a placeholder, not a tuned SLO.
variable "failure_rate_threshold_percent" {
  type        = number
  description = "Alarm when the failure-rate metric is at or above this percentage."
  default     = 10

  validation {
    condition     = var.failure_rate_threshold_percent > 0 && var.failure_rate_threshold_percent <= 100
    error_message = "failure_rate_threshold_percent must be between 0 and 100, exclusive of 0."
  }
}

variable "alb_5xx_per_minute_threshold" {
  type        = number
  description = "Alarm when the internal load balancer and its targets together return at least this many 5xx responses in one minute."
  default     = 5

  validation {
    condition     = var.alb_5xx_per_minute_threshold >= 1
    error_message = "alb_5xx_per_minute_threshold must be at least 1."
  }
}

# Empty in production. Metrics are published to CloudWatch. A scrape of port 8081 is only opened for these CIDRs.
variable "prometheus_scraper_cidr_blocks" {
  type        = list(string)
  description = "CIDRs allowed to scrape Prometheus on port 8081. Leave empty. The load balancer and the VPC link never reach that port."
  default     = []

  validation {
    condition     = alltrue([for c in var.prometheus_scraper_cidr_blocks : can(cidrhost(c, 0))])
    error_message = "prometheus_scraper_cidr_blocks must be CIDR blocks."
  }
}

# Teams delivery is optional here. Authorizing the Teams tenant is a one-time click in the AWS Chatbot console, which this code cannot do.
variable "enable_chatbot_teams" {
  type        = bool
  description = "When true, create an AWS Chatbot Microsoft Teams channel that receives the alarm topic. The Teams client must already be authorized in the console."
  default     = false
}

variable "chatbot_team_id" {
  type        = string
  description = "Microsoft Teams team id, copied from the AWS Chatbot console after the tenant is authorized. Required only when enable_chatbot_teams is true."
  default     = ""
}

variable "chatbot_tenant_id" {
  type        = string
  description = "Microsoft Teams tenant id. Required only when enable_chatbot_teams is true."
  default     = ""
}

variable "chatbot_channel_id" {
  type        = string
  description = "Microsoft Teams channel id that should receive alarms. Required only when enable_chatbot_teams is true."
  default     = ""
}

# Leaving this unset would give the channel AdministratorAccess, which is the provider default. Read-only is enough to show an alarm.
variable "chatbot_guardrail_policy_arns" {
  type        = list(string)
  description = "IAM policies that limit what the Teams channel is allowed to do. The AWS default is AdministratorAccess, so this is set to read-only on purpose."
  default     = ["arn:aws:iam::aws:policy/CloudWatchReadOnlyAccess"]
}

# awsvpc tasks use the link-local Amazon DNS resolver. Override if the VPC uses a different resolver address.
variable "dns_resolver_cidr" {
  type        = string
  description = "CIDR of the DNS resolver tasks may query. The default is the resolver Fargate tasks use."
  default     = "169.254.169.253/32"

  validation {
    condition     = can(cidrhost(var.dns_resolver_cidr, 0))
    error_message = "dns_resolver_cidr must be a CIDR block."
  }
}

# Tracing export. Empty means the collector is reached on HTTPS 443 (already allowed) or is not deployed yet.
variable "otlp_exporter_cidr_blocks" {
  type        = list(string)
  description = "Optional CIDRs of an OpenTelemetry collector that is not on port 443. Leave empty to skip the extra rule."
  default     = []

  validation {
    condition     = alltrue([for c in var.otlp_exporter_cidr_blocks : can(cidrhost(c, 0))])
    error_message = "otlp_exporter_cidr_blocks must be CIDR blocks."
  }
}

variable "otlp_exporter_port" {
  type        = number
  description = "Port of the OpenTelemetry collector, used only when otlp_exporter_cidr_blocks is not empty. 4318 is OTLP over HTTP."
  default     = 4318

  validation {
    condition     = var.otlp_exporter_port > 0 && var.otlp_exporter_port < 65536
    error_message = "otlp_exporter_port must be between 1 and 65535."
  }
}
