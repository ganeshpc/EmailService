# HTTP API in front of the internal load balancer. Callers on the network hit
# this API, not the tasks. The gateway checks the token. The service checks the
# token again and reads the caller's service name from it.
#
# Open item: the design has not confirmed JWT versus a Lambda authorizer, nor
# which claim carries the calling service name. This file uses a JWT authorizer
# (issuer and audience are variables). A Lambda authorizer would replace
# aws_apigatewayv2_authorizer.jwt and the route authorization_type. The claim
# that names the caller is enforced in the Java service, not in this authorizer.
# The authorizer only proves the token was issued by the expected issuer for the
# expected audience.

resource "aws_apigatewayv2_api" "service" {
  name          = "${local.name}-http"
  protocol_type = "HTTP"
  description   = "JWT-protected front door for the email service REST API. Kafka does not pass through here."
}

# The VPC link is the private path from API Gateway to the load balancer.
# Its ENIs sit in the private subnets and use the VPC link security group.
resource "aws_apigatewayv2_vpc_link" "service" {
  name               = local.name
  subnet_ids         = var.private_subnet_ids
  security_group_ids = [aws_security_group.vpc_link.id]
}

resource "aws_apigatewayv2_authorizer" "jwt" {
  api_id           = aws_apigatewayv2_api.service.id
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]
  name             = "jwt"

  jwt_configuration {
    issuer   = var.jwt_issuer
    audience = var.jwt_audience
  }
}

# integration_uri is the listener ARN, not a URL. HTTP_PROXY forwards the method
# and path unchanged, so the app sees /templates and /emails as the caller sent them.
resource "aws_apigatewayv2_integration" "alb" {
  api_id             = aws_apigatewayv2_api.service.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.service.id
  integration_uri    = aws_lb_listener.http.arn
}

# ANY /{proxy+} does not match the bare root, so the root has its own route.
# Both require a valid token. This is a service-to-service API, so there is no
# browser CORS configuration. The proxy also forwards /actuator to a caller who
# already has a valid token. The Java service should not enable actuator
# endpoints that dump the environment or the heap. The load balancer health
# check calls the tasks directly and does not go through this proxy.
resource "aws_apigatewayv2_route" "root" {
  api_id             = aws_apigatewayv2_api.service.id
  route_key          = "ANY /"
  authorization_type = "JWT"
  authorizer_id      = aws_apigatewayv2_authorizer.jwt.id
  target             = "integrations/${aws_apigatewayv2_integration.alb.id}"
}

resource "aws_apigatewayv2_route" "proxy" {
  api_id             = aws_apigatewayv2_api.service.id
  route_key          = "ANY /{proxy+}"
  authorization_type = "JWT"
  authorizer_id      = aws_apigatewayv2_authorizer.jwt.id
  target             = "integrations/${aws_apigatewayv2_integration.alb.id}"
}

# $default is the stage callers use when the URL has no stage name. auto_deploy
# publishes route changes without a separate deployment object.
resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.service.id
  name        = "$default"
  auto_deploy = true
  description = "Only stage. The execute-api hostname is reachable on the internet; the JWT authorizer rejects anonymous calls."
}
