# Fargate service for the email sender. The task count is fixed at 3 or 4.
# Each task has its own rate limiter and its own SMTP pool, sized by dividing
# the mail server's 50 emails/second and 20 connections by desired_count. That
# number is passed in as EMAILSERVICE_CAPACITY_INSTANCES. Autoscaling is intentionally
# absent: a new task would not know to take a smaller slice, and the fleet
# would exceed the mail server.

resource "aws_cloudwatch_log_group" "service" {
  # 30 days matches the design retention for events, status rows and traces.
  # The app must still avoid logging bodies and full recipient lists. A log
  # group cannot enforce that.
  name              = "/ecs/${local.name}"
  retention_in_days = 30
}

resource "aws_ecs_cluster" "service" {
  name = local.name

  # Container Insights publishes RunningTaskCount, which the low-task alarm uses.
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

# Declares that this cluster runs Fargate. The service below uses launch_type
# FARGATE, which is the simple switch. There is no EC2 capacity in this cluster.
resource "aws_ecs_cluster_capacity_providers" "service" {
  cluster_name       = aws_ecs_cluster.service.name
  capacity_providers = ["FARGATE"]

  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
  }
}

resource "aws_ecs_task_definition" "service" {
  family                   = local.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = tostring(var.task_cpu)
  memory                   = tostring(var.task_memory)
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = var.cpu_architecture
  }

  container_definitions = jsonencode([
    {
      name      = "email-service"
      image     = "${aws_ecr_repository.service.repository_url}:${var.image_tag}"
      essential = true

      # ECS sends SIGTERM, then SIGKILL after this many seconds. The service
      # finishes the in-flight email inside 50s (spring.lifecycle.timeout-per-shutdown-phase,
      # which covers the 45s listener shutdown). 60s leaves that phase room to
      # exit before SIGKILL. The app defaults are left in place. See docs/configuration.md.
      stopTimeout = 60

      # 8080 is the API and /actuator/health. 8081 is Prometheus only.
      # The load balancer target group and its security group use 8080.
      # 8081 is closed unless prometheus_scraper_cidr_blocks is set.
      portMappings = [
        {
          containerPort = var.container_port
          hostPort      = var.container_port
          protocol      = "tcp"
        },
        {
          containerPort = local.metrics_port
          hostPort      = local.metrics_port
          protocol      = "tcp"
        }
      ]

      # The image must contain curl. The load balancer health check does not.
      # /actuator/health must stay up when the mail circuit breaker is open.
      # If the breaker flips this endpoint to DOWN, ECS replaces every task
      # during a mail outage, which is the opposite of pausing the listener.
      healthCheck = {
        command     = ["CMD-SHELL", "curl -fsS http://localhost:${var.container_port}/actuator/health || exit 1"]
        interval    = 30
        timeout     = 5
        retries     = 3
        startPeriod = 120
      }

      environment = [
        for key, value in local.app_environment : {
          name  = key
          value = value
        }
      ]

      # Secrets are injected by the ECS agent with the execution role, and only
      # when the task starts. A later rotation does not update a running task.
      # rotation.tf replaces the tasks when the database password's current
      # version changes. They are not in app_environment, and they are not in
      # the task definition as plain text. The gateway secret's value is in
      # Terraform state because API Gateway stores it on the integration. The
      # database valueFrom suffix ":password::" reads the AWSCURRENT password
      # field. The mail secret is a plain string. The gateway secret is too.
      secrets = [
        {
          name      = var.smtp_password_env_name
          valueFrom = aws_secretsmanager_secret.smtp_password.arn
        },
        {
          name      = var.db_password_env_name
          valueFrom = "${one(aws_db_instance.postgres.master_user_secret).secret_arn}:password::"
        },
        {
          name      = "EMAILSERVICE_SECURITY_GATEWAYSECRET"
          valueFrom = aws_secretsmanager_secret.gateway.arn
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.service.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "email"
        }
      }
    }
  ])

  lifecycle {
    precondition {
      condition     = contains(local.fargate_memory_mib[var.task_cpu], var.task_memory)
      error_message = "task_memory is not a valid Fargate size for task_cpu. With 1024 CPU units, use 2048, 3072, 4096, 5120, 6144, 7168 or 8192."
    }
    # ECS rejects a task definition that sets the same name as both an
    # environment variable and a secret.
    precondition {
      condition = (
        var.smtp_password_env_name != var.db_password_env_name &&
        !contains(keys(local.app_environment), var.smtp_password_env_name) &&
        !contains(keys(local.app_environment), var.db_password_env_name)
      )
      error_message = "smtp_password_env_name and db_password_env_name must be different from each other and from every app_environment key."
    }
  }
}

resource "aws_ecs_service" "service" {
  name            = "${local.name}-service"
  cluster         = aws_ecs_cluster.service.id
  task_definition = aws_ecs_task_definition.service.arn
  desired_count   = var.desired_count
  launch_type     = "FARGATE"

  # REPLICA plus a fixed desired_count is the whole scaling story. Do not add
  # an aws_appautoscaling target. See the comment at the top of this file.
  scheduling_strategy = "REPLICA"

  # maximum 100 keeps the running count from going above desired_count, so a
  # deploy cannot exceed the mail server budget. minimum 66 (rounded up) lets
  # ECS stop one task and start its replacement. A deploy therefore runs one
  # task short, and the running-task alarm can fire for that window.
  deployment_minimum_healthy_percent = 66
  deployment_maximum_percent         = 100

  # This circuit breaker rolls back a bad image. It is not the Resilience4j
  # breaker that pauses sending when the mail server is down.
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  # Spring Boot can take a couple of minutes. Without this grace period the
  # load balancer would kill tasks that are still starting.
  health_check_grace_period_seconds = 180

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.service.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.service.arn
    container_name   = "email-service"
    container_port   = var.container_port
  }

  depends_on = [
    aws_lb_listener.http,
    aws_iam_role_policy.execution,
    aws_iam_role_policy.task,
    aws_iam_role_policy.task_msk,
  ]
}
