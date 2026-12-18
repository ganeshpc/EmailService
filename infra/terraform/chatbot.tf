# Optional Microsoft Teams delivery for the alarm topic.
# AWS Chatbot can only attach a channel after a person authorizes the Teams
# tenant in the AWS Chatbot console. This file cannot do that click. Leave
# enable_chatbot_teams false and subscribe the topic some other way (a webhook
# subscription, created outside this module) if that is the chosen path.
# The guardrail policy is set because the provider would otherwise attach
# AdministratorAccess to the channel.

data "aws_iam_policy_document" "chatbot_assume" {
  count = var.enable_chatbot_teams ? 1 : 0

  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["chatbot.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "chatbot" {
  count = var.enable_chatbot_teams ? 1 : 0

  name               = "${local.name}-chatbot"
  description        = "Role AWS Chatbot assumes for the email alarm channel. Read alarms only."
  assume_role_policy = data.aws_iam_policy_document.chatbot_assume[0].json
}

resource "aws_iam_role_policy" "chatbot" {
  count = var.enable_chatbot_teams ? 1 : 0

  name = "read-alarms"
  role = aws_iam_role.chatbot[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadAlarmState"
        Effect = "Allow"
        Action = [
          "cloudwatch:DescribeAlarms",
          "cloudwatch:DescribeAlarmHistory",
        ]
        # DescribeAlarms does not accept a resource ARN.
        Resource = "*"
      }
    ]
  })
}

resource "aws_chatbot_teams_channel_configuration" "alerts" {
  count = var.enable_chatbot_teams ? 1 : 0

  configuration_name = "${local.name}-alerts"
  iam_role_arn       = aws_iam_role.chatbot[0].arn
  team_id            = var.chatbot_team_id
  tenant_id          = var.chatbot_tenant_id
  channel_id         = var.chatbot_channel_id
  channel_name       = "email-alerts"
  sns_topic_arns     = [aws_sns_topic.alerts.arn]
  logging_level      = "ERROR"
  # Without this, Chatbot attaches AdministratorAccess to the channel.
  guardrail_policy_arns = var.chatbot_guardrail_policy_arns

  lifecycle {
    precondition {
      condition = (
        var.chatbot_team_id != "" &&
        var.chatbot_tenant_id != "" &&
        var.chatbot_channel_id != ""
      )
      error_message = "Set chatbot_team_id, chatbot_tenant_id and chatbot_channel_id. The Teams tenant must already be authorized in the AWS Chatbot console."
    }
  }
}
