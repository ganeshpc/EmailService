# Internal Application Load Balancer. "Internal" means its address is only in
# the VPC. API Gateway is the only caller, enforced by the load balancer
# security group. TLS ends at API Gateway; on this private hop the listener is
# plain HTTP.

resource "aws_lb" "service" {
  name                       = "${local.name}-alb"
  internal                   = true
  load_balancer_type         = "application"
  subnets                    = var.private_subnet_ids
  security_groups            = [aws_security_group.alb.id]
  drop_invalid_header_fields = true
}

# target_type ip is required for Fargate. The tasks register themselves by
# private address. The health check hits Spring Boot actuator directly, not
# through API Gateway, so a bad token cannot make a healthy task look dead.
resource "aws_lb_target_group" "service" {
  name        = "${local.name}-tg"
  port        = var.container_port
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    enabled             = true
    path                = "/actuator/health"
    protocol            = "HTTP"
    matcher             = "200"
    interval            = 30
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
    port                = "traffic-port"
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.service.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.service.arn
  }
}
