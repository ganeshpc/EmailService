# Postgres holds templates and the send-status rows. It is private: no public
# address, encrypted disk, and a security group that accepts only the tasks.
# The master password is created by RDS and stored in Secrets Manager. Terraform
# never sees the password. RDS rotates it every 7 days and changes the live
# database password. ECS only injects that password when a task starts, so
# rotation.tf replaces the tasks when the new version becomes current. Status
# rows expire after about 30 days in application code. The seven-day backup
# retention below is crash recovery, not that expiry. The app should later use
# its own database user. This instance still has only the master user.

resource "aws_db_subnet_group" "postgres" {
  name        = "${local.name}-db"
  description = "Private subnets for the email service database."
  subnet_ids  = var.private_subnet_ids
}

resource "aws_db_instance" "postgres" {
  identifier     = local.name
  engine         = "postgres"
  engine_version = var.db_engine_version
  instance_class = var.db_instance_class

  allocated_storage     = var.db_allocated_storage
  max_allocated_storage = var.db_max_allocated_storage
  storage_type          = "gp3"
  storage_encrypted     = true

  db_name  = var.db_name
  username = var.db_username
  # RDS generates the password, stores it in Secrets Manager, and rotates it.
  # Do not set password here. The task definition reads the secret's password field.
  manage_master_user_password = true

  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  publicly_accessible    = false
  multi_az               = var.db_multi_az

  backup_retention_period   = 7
  copy_tags_to_snapshot     = true
  deletion_protection       = var.db_deletion_protection
  skip_final_snapshot       = false
  final_snapshot_identifier = "${local.name}-final"

  auto_minor_version_upgrade  = true
  allow_major_version_upgrade = false

  lifecycle {
    precondition {
      condition     = var.db_allocated_storage >= 20
      error_message = "db_allocated_storage must be at least 20 GiB for gp3."
    }
    precondition {
      condition     = var.db_max_allocated_storage >= var.db_allocated_storage
      error_message = "db_max_allocated_storage must be at least db_allocated_storage."
    }
  }
}
