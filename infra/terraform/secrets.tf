# The mail server password. Terraform creates the secret (the named box) and
# never the value. Put the password in after apply, as a plain string, not JSON:
#   aws secretsmanager put-secret-value --secret-id <arn> --secret-string '<password>'
# ECS reads it with the execution role and injects it into the task. The Java
# process does not get a Secrets Manager permission of its own for this.

resource "aws_secretsmanager_secret" "smtp_password" {
  name                    = "${var.name_prefix}/email-service/smtp-password"
  description             = "Password for the company mail server. The value is set out of band and is not in Terraform."
  recovery_window_in_days = 30
}
