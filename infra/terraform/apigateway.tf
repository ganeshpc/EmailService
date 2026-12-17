# HTTP API in front of the internal load balancer. A publisher signs each
# request with SigV4 using its own role. API Gateway allows the call only when
# that role may execute-api:Invoke. The integration then writes two headers:
# the caller's verified ARN, and a secret only this gateway knows. The service
# (mode gateway-iam) trusts the ARN only when the secret matches, and maps the
# role to a service name. Kafka does not pass through here.
#
# The AWS parameter-mapping docs do not say that overwrite removes a header the
# client sent itself. The secret is what stops a caller who reaches the load
# balancer some other way from inventing the ARN header. The load balancer
# security group also accepts only the VPC link.

resource "aws_apigatewayv2_api" "service" {
  name          = "${local.name}-http"
  protocol_type = "HTTP"
  description   = "IAM-signed front door for the email service REST API. Kafka does not pass through here."
}

# The VPC link is the private path from API Gateway to the load balancer.
# Its ENIs sit in the private subnets and use the VPC link security group.
resource "aws_apigatewayv2_vpc_link" "service" {
  name               = local.name
  subnet_ids         = var.private_subnet_ids
  security_group_ids = [aws_security_group.vpc_link.id]
}

# integration_uri is the listener ARN, not a URL. HTTP_PROXY forwards the method
# and path unchanged. overwrite: is the mapping form from "Transform API requests
# for HTTP APIs in API Gateway". userArn is the effective caller after SigV4.
# For a role, that is the STS assumed-role ARN.
resource "aws_apigatewayv2_integration" "alb" {
  api_id             = aws_apigatewayv2_api.service.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.service.id
  integration_uri    = aws_lb_listener.http.arn

  request_parameters = {
    "overwrite:header.x-email-caller-arn"     = "$context.identity.userArn"
    "overwrite:header.x-email-gateway-secret" = random_password.gateway.result
  }
}

# ANY /{proxy+} does not match the bare root, so the root has its own route.
# Both require SigV4. This is a service-to-service API, so there is no browser
# CORS configuration. The proxy also forwards /actuator to a caller who already
# may invoke the API. Do not enable actuator endpoints that dump the environment
# or the heap. The load balancer health check calls the tasks directly and does
# not go through this proxy.
resource "aws_apigatewayv2_route" "root" {
  api_id             = aws_apigatewayv2_api.service.id
  route_key          = "ANY /"
  authorization_type = "AWS_IAM"
  target             = "integrations/${aws_apigatewayv2_integration.alb.id}"
}

resource "aws_apigatewayv2_route" "proxy" {
  api_id             = aws_apigatewayv2_api.service.id
  route_key          = "ANY /{proxy+}"
  authorization_type = "AWS_IAM"
  target             = "integrations/${aws_apigatewayv2_integration.alb.id}"
}

# $default is the stage callers use when the URL has no stage name. auto_deploy
# publishes route changes without a separate deployment object.
resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.service.id
  name        = "$default"
  auto_deploy = true
  description = "Only stage. The execute-api hostname is on the internet. AWS_IAM rejects a call that is not signed by a role allowed to invoke this API."
}
