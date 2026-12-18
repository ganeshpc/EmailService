# Restarts the tasks when the RDS master password changes.
#
# Confirmed against the AWS docs:
# - RDS rotates a managed master password every 7 days by default, writes a new
#   secret version, and changes the database password to match that version
#   (RDS User Guide, "Password management with Amazon RDS and AWS Secrets Manager").
# - ECS injects a Secrets Manager value when the container starts. A later
#   rotation does not update a running container. The service must force a new
#   deployment (ECS Developer Guide, "Pass Secrets Manager secrets through
#   Amazon ECS environment variables").
#
# Pooled connections that are already open keep working. Every new connection
# from a task that still has the old password fails. This rule closes that gap
# by replacing the tasks after the new password is the current one.
#
# Turning rotation off was the other option. The RDS guide lets you change the
# schedule and rotate immediately. It does not offer an off switch that keeps
# the managed secret. The provider argument that disables rotation
# (rotation_enabled on aws_secretsmanager_secret_rotation) arrived in AWS
# provider 6.62, and this module is pinned to 5.100. A restart on the
# AWSCURRENT change is the mitigation that works here.
#
# The app should later use its own database user, not the master user. That
# user is not created here. Alternating-users rotation is the pattern for it,
# and the process would still need a new task or a fresh secret read.

# Secrets Manager publishes this event to the default bus with no CloudTrail
# trail. AWSCURRENT is the version ECS reads. The resources filter is the RDS
# secret, so a change to the mail password does not restart the service.
resource "aws_cloudwatch_event_rule" "db_password_current" {
  name        = "${local.name}-db-password-current"
  description = "RDS master password is now the AWSCURRENT secret version. Tasks must be restarted to see it."

  event_pattern = jsonencode({
    source      = ["aws.secretsmanager"]
    detail-type = ["Secret Label Updated"]
    resources   = [one(aws_db_instance.postgres.master_user_secret).secret_arn]
    detail = {
      labelUpdated = ["AWSCURRENT"]
    }
  })
}

# The function only calls UpdateService. It does not read the password.
# It stays out of the VPC: UpdateService is an AWS API, and the tasks' security
# group is not involved.
data "archive_file" "db_password_redeploy" {
  type        = "zip"
  source_file = "${path.module}/files/db_password_redeploy.py"
  output_path = "${path.module}/files/db_password_redeploy.zip"
}

data "aws_iam_policy_document" "db_password_redeploy_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "db_password_redeploy" {
  name               = "${local.name}-db-redeploy"
  description        = "Lets the password-rotation function start a new deployment of the email service."
  assume_role_policy = data.aws_iam_policy_document.db_password_redeploy_assume.json
}

data "aws_iam_policy_document" "db_password_redeploy" {
  statement {
    sid = "WriteOwnLogs"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.db_password_redeploy.arn}:*"]
  }

  statement {
    sid       = "ForceNewDeployment"
    actions   = ["ecs:UpdateService"]
    resources = [aws_ecs_service.service.id]
  }
}

resource "aws_iam_role_policy" "db_password_redeploy" {
  name   = "redeploy"
  role   = aws_iam_role.db_password_redeploy.id
  policy = data.aws_iam_policy_document.db_password_redeploy.json
}

resource "aws_cloudwatch_log_group" "db_password_redeploy" {
  # Same 30 day retention as the service logs. This group is how you see
  # whether a password change actually started a deployment.
  name              = "/aws/lambda/${local.name}-db-redeploy"
  retention_in_days = 30
}

resource "aws_lambda_function" "db_password_redeploy" {
  function_name    = "${local.name}-db-redeploy"
  description      = "Forces a new ECS deployment when the RDS master password's current version changes."
  role             = aws_iam_role.db_password_redeploy.arn
  runtime          = "python3.12"
  handler          = "db_password_redeploy.handler"
  filename         = data.archive_file.db_password_redeploy.output_path
  source_code_hash = data.archive_file.db_password_redeploy.output_base64sha256
  timeout          = 30
  memory_size      = 128

  environment {
    variables = {
      ECS_CLUSTER = aws_ecs_cluster.service.name
      ECS_SERVICE = aws_ecs_service.service.name
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.db_password_redeploy,
    aws_iam_role_policy.db_password_redeploy,
  ]
}

resource "aws_lambda_permission" "db_password_current" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.db_password_redeploy.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.db_password_current.arn
}

resource "aws_cloudwatch_event_target" "db_password_redeploy" {
  rule = aws_cloudwatch_event_rule.db_password_current.name
  arn  = aws_lambda_function.db_password_redeploy.arn

  # The invoke permission has to exist before EventBridge can call the function.
  depends_on = [aws_lambda_permission.db_password_current]

  # A failed call is retried. If the retries are exhausted, run the
  # force-new-deployment command in docs/deployment.md by hand.
  retry_policy {
    maximum_event_age_in_seconds = 3600
    maximum_retry_attempts       = 2
  }
}
