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

# Open item: JWT versus a Lambda authorizer is not confirmed. These are the
# JWT settings used until the platform decides.
jwt_issuer   = "https://issuer.example.com/"
jwt_audience = ["email-service"]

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

# Non-secret settings. Do not put a password in this map.
# Terraform overwrites EMAIL_INSTANCE_COUNT, SPRING_MAIL_PORT,
# SPRING_DATASOURCE_URL, SPRING_DATASOURCE_USERNAME, ALERTS_SNS_TOPIC_ARN,
# ATTACHMENTS_S3_BUCKET, the JWT issuer variable, the six topic names and the
# consumer-group prefix. Rename those keys in locals.tf when the Java service picks
# its final property names. The values below for the overwritten keys are
# documentation, not what the process will see.
app_environment = {
  SPRING_KAFKA_BOOTSTRAP_SERVERS = "b-1.example.kafka.amazonaws.com:9098,b-2.example.kafka.amazonaws.com:9098"
  SPRING_MAIL_HOST               = "smtp.internal.example"
  OTEL_EXPORTER_OTLP_ENDPOINT    = "https://otel-collector.internal.example:443"

  EMAIL_INSTANCE_COUNT                                 = "3"
  SPRING_DATASOURCE_URL                                = "jdbc:postgresql://placeholder:5432/email?sslmode=require"
  ALERTS_SNS_TOPIC_ARN                                 = "arn:aws:sns:eu-west-1:111122223333:placeholder"
  ATTACHMENTS_S3_BUCKET                                = "example-company-email-attachments"
  SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI = "https://issuer.example.com/"
}

# Teams delivery. Leave false until a person has authorized the tenant in the
# AWS Chatbot console and copied the ids. A webhook subscription is the other
# option and is not represented by a variable.
enable_chatbot_teams = false
