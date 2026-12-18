# Placeholder values for a first reading of the stack. Copy this file to
# terraform.tfvars (that copy is gitignored), replace every placeholder, and
# only then plan. Do not apply this file as it stands. There are no real
# account ids, networks or secrets here.
#
# Defaults for database size, task size, metric names and the Teams switch
# live in variables.tf. Override them in terraform.tfvars when you need to.

aws_region  = "eu-west-1"
name_prefix = "svc"

vpc_id = "vpc-00000000000000000"
private_subnet_ids = [
  "subnet-0000000000000000a",
  "subnet-0000000000000000b",
]

# 3 or 4. The app divides the mail server budget by this number.
desired_count = 3

# Use the git sha you pushed to ECR.
image_tag = "git-sha-here"

# Service name to the publisher role that may call the API. The name is what
# the service uses for ownership. Leave attach_api_invoke_policy false unless
# that role is in this account and this stack should attach the invoke policy.
api_callers = {
  order-service = "arn:aws:iam::111122223333:role/order-service-role"
}
attach_api_invoke_policy = false

# One /32 per mail host. A wide CIDR lets the tasks reach every host on that port.
mail_server_cidr_blocks = ["10.1.2.3/32"]
mail_server_port        = 587

# The platform team must allow the task security group inbound on this port.
# The group id is the output service_security_group_id.
msk_security_group_id = "sg-00000000000000000"
msk_broker_port       = 9098

# Turn on only after the platform confirms MSK IAM authentication, and set
# msk_cluster_arn to the real cluster ARN at the same time.
enable_msk_iam_auth = false

attachments_bucket_name = "example-company-email-attachments"

# Uncomment when publisher roles exist. The key is the S3 prefix and the
# publishing service name. Each role can write only under its own prefix.
# attachment_publishers = {
#   order-service = "arn:aws:iam::111122223333:role/order-service"
# }

# Settings Terraform does not know. Names are locked in docs/configuration.md.
# Do not put a password here. Terraform overwrites capacity, SMTP port and
# transport, From address, the JDBC URL and username, the bucket and its region,
# the alert topic and its region, the metrics port, the six topic names, the
# consumer-group prefix, the security mode and caller list, CloudWatch export, and sampling.
# Port 587 in this file makes the transport SMTP_TLS.
# The OTLP URL below is HTTP on 4318. Set otlp_exporter_cidr_blocks or the
# tasks cannot reach it. An https collector on 443 needs no extra rule.
app_environment = {
  SPRING_KAFKA_BOOTSTRAPSERVERS    = "b-1.example.kafka.amazonaws.com:9098,b-2.example.kafka.amazonaws.com:9098"
  EMAILSERVICE_SMTP_HOST           = "smtp.internal.example"
  EMAILSERVICE_SMTP_USERNAME       = "email-service"
  MANAGEMENT_OTLP_TRACING_ENDPOINT = "http://otel-collector.internal.example:4318/v1/traces"
}

# Replace the placeholder domain before a real deploy.
smtp_from_address = "notification@companyname.com"

# Teams delivery. Leave false until a person has authorized the tenant in the
# AWS Chatbot console and copied the ids. A webhook subscription is the other
# option and is not represented by a variable.
enable_chatbot_teams = false
