# Security groups for an existing VPC. This file does not create a VPC, subnets,
# a NAT gateway or VPC endpoints.
#
# Rules are separate resources, and each group starts with no rules, so two
# groups can point at each other without a dependency cycle. Security groups are
# stateful: a reply to an allowed outbound connection is allowed back in. Do not
# add inbound rules "for the reply".

# Tasks. The only inbound path is the internal load balancer, on the app port.
resource "aws_security_group" "service" {
  name                   = "${local.name}-tasks"
  description            = "Email service tasks. Inbound only from the internal load balancer."
  vpc_id                 = var.vpc_id
  revoke_rules_on_delete = true
  egress                 = []

  lifecycle {
    precondition {
      condition     = var.msk_security_group_id != null || length(var.msk_broker_cidr_blocks) > 0
      error_message = "Set msk_security_group_id or msk_broker_cidr_blocks so the tasks can reach Kafka."
    }
  }
}

resource "aws_vpc_security_group_ingress_rule" "service_from_alb" {
  security_group_id            = aws_security_group.service.id
  description                  = "API and actuator health from the internal load balancer only. Port 8081 is not included."
  referenced_security_group_id = aws_security_group.alb.id
  ip_protocol                  = "tcp"
  from_port                    = var.container_port
  to_port                      = var.container_port
}

# Production publishes metrics to CloudWatch and leaves this empty, so nothing
# in the VPC, including the load balancer and the VPC link, can open 8081.
resource "aws_vpc_security_group_ingress_rule" "service_prometheus" {
  for_each = toset(var.prometheus_scraper_cidr_blocks)

  security_group_id = aws_security_group.service.id
  description       = "Prometheus scrape of the metrics port. Not used by the API load balancer."
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = local.metrics_port
  to_port           = local.metrics_port
}

resource "aws_vpc_security_group_egress_rule" "service_to_rds" {
  security_group_id            = aws_security_group.service.id
  description                  = "Postgres, and only Postgres."
  referenced_security_group_id = aws_security_group.rds.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_vpc_security_group_egress_rule" "service_to_mail" {
  for_each = toset(var.mail_server_cidr_blocks)

  security_group_id = aws_security_group.service.id
  description       = "Company mail server."
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = var.mail_server_port
  to_port           = var.mail_server_port
}

resource "aws_vpc_security_group_egress_rule" "service_to_msk_sg" {
  count = var.msk_security_group_id == null ? 0 : 1

  security_group_id            = aws_security_group.service.id
  description                  = "MSK brokers. The broker security group must allow this group inbound on the same port."
  referenced_security_group_id = var.msk_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = var.msk_broker_port
  to_port                      = var.msk_broker_port
}

resource "aws_vpc_security_group_egress_rule" "service_to_msk_cidr" {
  for_each = toset(var.msk_broker_cidr_blocks)

  security_group_id = aws_security_group.service.id
  description       = "MSK broker subnet, used when the broker security group id is not available."
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = var.msk_broker_port
  to_port           = var.msk_broker_port
}

# HTTPS to AWS APIs: ECR, S3 (if there is no gateway endpoint), Secrets Manager,
# SNS, CloudWatch, STS for MSK IAM, and an OTLP collector that listens on 443.
# The private subnets need a NAT route for this, or interface VPC endpoints with
# private DNS plus an S3 gateway endpoint. Endpoints are not created here; they
# belong to the shared VPC. See docs/deployment.md.
resource "aws_vpc_security_group_egress_rule" "service_https" {
  security_group_id = aws_security_group.service.id
  description       = "HTTPS to AWS APIs and other 443 endpoints. Requires NAT or VPC endpoints."
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "service_dns_udp" {
  security_group_id = aws_security_group.service.id
  description       = "DNS, so tasks can resolve the mail server, Kafka and AWS endpoints."
  cidr_ipv4         = var.dns_resolver_cidr
  ip_protocol       = "udp"
  from_port         = 53
  to_port           = 53
}

resource "aws_vpc_security_group_egress_rule" "service_dns_tcp" {
  security_group_id = aws_security_group.service.id
  description       = "DNS over TCP, for answers that do not fit in one UDP packet."
  cidr_ipv4         = var.dns_resolver_cidr
  ip_protocol       = "tcp"
  from_port         = 53
  to_port           = 53
}

resource "aws_vpc_security_group_egress_rule" "service_to_otlp" {
  for_each = toset(var.otlp_exporter_cidr_blocks)

  security_group_id = aws_security_group.service.id
  description       = "OpenTelemetry collector, when it is not served on HTTPS 443."
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = var.otlp_exporter_port
  to_port           = var.otlp_exporter_port
}

# Internal load balancer. Its only ingress rule is the one below: the VPC link
# security group, on listener port 80. The tasks listen on 8080, and their only
# API ingress is the load balancer security group. A caller cannot open 8080
# on a task, or port 80 on the load balancer, except through the gateway.
# TLS ends at API Gateway.
resource "aws_security_group" "alb" {
  name                   = "${local.name}-alb"
  description            = "Internal load balancer. Inbound only from the API Gateway VPC link."
  vpc_id                 = var.vpc_id
  revoke_rules_on_delete = true
  egress                 = []
}

resource "aws_vpc_security_group_ingress_rule" "alb_from_vpc_link" {
  security_group_id            = aws_security_group.alb.id
  description                  = "HTTP from API Gateway. TLS has already been terminated at the gateway."
  referenced_security_group_id = aws_security_group.vpc_link.id
  ip_protocol                  = "tcp"
  from_port                    = 80
  to_port                      = 80
}

resource "aws_vpc_security_group_egress_rule" "alb_to_service" {
  security_group_id            = aws_security_group.alb.id
  description                  = "Forward to the tasks, including the actuator health check."
  referenced_security_group_id = aws_security_group.service.id
  ip_protocol                  = "tcp"
  from_port                    = var.container_port
  to_port                      = var.container_port
}

# ENIs that API Gateway places in the private subnets. They have no inbound
# rule; the gateway service opens the connection itself.
resource "aws_security_group" "vpc_link" {
  name                   = "${local.name}-vpclink"
  description            = "API Gateway VPC link. Egress only to the internal load balancer."
  vpc_id                 = var.vpc_id
  revoke_rules_on_delete = true
  egress                 = []
}

resource "aws_vpc_security_group_egress_rule" "vpc_link_to_alb" {
  security_group_id            = aws_security_group.vpc_link.id
  description                  = "Reach the internal load balancer on HTTP."
  referenced_security_group_id = aws_security_group.alb.id
  ip_protocol                  = "tcp"
  from_port                    = 80
  to_port                      = 80
}

# Database. Inbound only from the tasks, on the Postgres port. No egress: the
# database does not open connections of its own.
resource "aws_security_group" "rds" {
  name                   = "${local.name}-db"
  description            = "Postgres. Inbound only from the email service tasks."
  vpc_id                 = var.vpc_id
  revoke_rules_on_delete = true
  egress                 = []
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_service" {
  security_group_id            = aws_security_group.rds.id
  description                  = "Postgres from the email service tasks only."
  referenced_security_group_id = aws_security_group.service.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}
