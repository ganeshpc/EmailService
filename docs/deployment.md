# Deploying the email notification service

Terraform for this service lives in `infra/terraform/`. It is one root module, not a stack of nested modules: there is a single production shape, and a person new to AWS can read the files in that directory from top to bottom. Differences between environments are variable values, not copies of the resources.

Nothing in that directory is applied from this checkout. There are no AWS credentials here, and `terraform plan` or `apply` must not be run until a real account, network and approval exist. `example.tfvars` holds placeholders only.

## What gets created

| Piece | Why it exists |
| --- | --- |
| ECR repository | Stores the service image. Images are scanned on push. A lifecycle rule keeps the most recent images and expires the rest. |
| ECS cluster and Fargate service | Runs the image. The desired count is a variable locked to 3 or 4. There is no autoscaling. |
| Task definition | Container port, actuator health check, CloudWatch logs kept for 30 days, non-secret environment variables, mail password and database password injected from Secrets Manager. |
| Execution role | Used by ECS itself to pull the image, write logs and read those two secrets. |
| Task role | Used by the Java process. It can read the attachments bucket, publish to the alarm topic, publish metrics in one CloudWatch namespace, and, only when `enable_msk_iam_auth` is true, connect to MSK. No access keys are created. |
| Security groups | Tasks accept traffic only from the internal load balancer. Egress is limited to Postgres, the mail server, MSK, DNS, HTTPS, and an optional OpenTelemetry port. |
| Internal Application Load Balancer | Private address only, in the existing private subnets. Health check is `GET /actuator/health`. |
| API Gateway HTTP API | AWS IAM (SigV4) on every route, then a VPC link to the internal load balancer. Kafka does not pass through the gateway. |
| RDS Postgres | Private, encrypted, not publicly accessible. RDS stores the master password in Secrets Manager and rotates it. A rotation restarts the tasks. The database security group allows only the tasks. |
| S3 bucket | Attachments. Public access blocked, encrypted, objects deleted after 30 days. One prefix per publishing service. |
| Secrets Manager secret | The mail server password. The secret is created empty. Terraform never stores the value. |
| SNS topic and CloudWatch alarms | Running task count below desired, load balancer 5xx, and three app metrics (circuit breaker open, dead letter count above zero, failure rate). |
| Optional AWS Chatbot Teams channel | Created only when `enable_chatbot_teams` is true. |

The module does not create a VPC, subnets, a NAT gateway, VPC endpoints, Kafka topics, the mail password value, or publisher IAM roles.

## How the pieces connect

```mermaid
flowchart LR
  publishers[Publishing services]
  apigw[API Gateway HTTP API]
  link[VPC link]
  alb[Internal load balancer]
  tasks[ECS Fargate tasks]
  msk[Amazon MSK]
  rds[(RDS Postgres)]
  s3[S3 attachments]
  smtp[Mail server]
  secrets[Secrets Manager]
  cw[CloudWatch]
  sns[SNS alarm topic]
  teams[Microsoft Teams]

  publishers -->|HTTPS signed with SigV4| apigw
  apigw --> link --> alb --> tasks
  publishers -->|events, not via the API| msk
  msk <-->|consume, retry, dead letter| tasks
  tasks --> rds
  publishers -->|upload under their prefix| s3
  tasks -->|read objects| s3
  tasks --> smtp
  secrets -->|inject passwords at start| tasks
  tasks --> cw
  cw -->|alarms| sns
  tasks -->|publish an alert| sns
  sns -.->|Chatbot or a webhook, outside the app| teams
```

The execute-api hostname is on the public internet. Each route requires a SigV4 signature, and the tasks have no inbound path except the load balancer. The load balancer security group accepts only the VPC link, on port 80. The task security group accepts the load balancer only on 8080. The proxy forwards every path, including `/actuator`, to a caller who may invoke the API. Do not enable actuator endpoints that print the environment or a heap dump. The load balancer's health check calls the tasks directly and does not go through the gateway.

TLS ends at API Gateway. The hop from the gateway to the load balancer is HTTP inside the private subnets. The load balancer security group allows only the VPC link.

## Why the task count is fixed

The mail server allows 50 emails per second and 20 concurrent SMTP connections, for the whole service. Each task has its own limiter and its own connection pool, and the budget is divided by the task count. At 4 tasks that is about 12 emails per second and 5 connections each. At 3 tasks it is about 16 emails per second and about 6 connections each. The count is passed to the process as `EMAILSERVICE_CAPACITY_INSTANCES`.

If the service scaled itself, a new task would still be configured for the old slice and the fleet would go over 50 per second, or a removed task would leave capacity unused until someone edited the config. `desired_count` is therefore validated to 3 or 4, and there is no autoscaling resource.

A deploy uses `maximum_percent` 100 and `minimum_healthy_percent` 66. ECS replaces one task at a time and never runs more than the desired count, so a deploy cannot exceed the mail server budget. It does run one task short while a replacement starts, and the running-task alarm can fire during that window.

## Database password rotation

RDS creates the master password in Secrets Manager and rotates it every 7 days. The rotation writes a new secret version and changes the database password to match that version. ECS copies `SPRING_DATASOURCE_PASSWORD` into the container only when the task starts. After a rotation, connections that are already open in the pool keep working, and every new connection from a task that still has the old password fails.

`rotation.tf` is the mitigation. Secrets Manager publishes a `Secret Label Updated` event to EventBridge when the `AWSCURRENT` label moves, which is when the new password is the one a new task will read. The rule matches that event for the RDS secret only. A small Lambda calls `ecs:UpdateService` with a forced new deployment. EventBridge retries a failed call for an hour.

The replacement is still one task at a time, so there is a short window where some tasks have the new password and some have the old one. New connections from the old tasks fail during that window, and the running-task alarm can fire. If the rule does not run, do the same thing by hand:

```bash
aws ecs update-service \
  --cluster "$ECS_CLUSTER" \
  --service "$ECS_SERVICE" \
  --force-new-deployment
```

`$ECS_CLUSTER` and `$ECS_SERVICE` are the outputs `ecs_cluster_name` and `ecs_service_name`. To rotate on purpose, which also moves `AWSCURRENT` and trips the rule:

```bash
aws rds modify-db-instance \
  --db-instance-identifier "$DB_IDENTIFIER" \
  --rotate-master-user-password \
  --apply-immediately
```

This is preferred to turning rotation off. The RDS guide describes changing the schedule and rotating immediately. It does not describe an off switch that keeps the secret under RDS. The Terraform argument that disables rotation arrived in AWS provider 6.62, and this module is pinned to 5.100. Turning Secrets Manager management off would put the master password in Terraform.

Follow-up, not built: the application should use its own database user, with only the rights it needs, instead of the RDS master user. Secrets Manager's alternating-users rotation is the pattern that keeps the previous password working until the app has switched. The process would still have to read the new password, which a running ECS task will not do on its own.

## Network that must already exist

Pass `vpc_id` and at least two private subnet ids in different Availability Zones. The tasks do not get public IP addresses.

Those subnets need a way out to AWS APIs, or image pulls, secret reads, logs, metrics and alarms fail. Either:

- a NAT gateway (or similar route) on the private subnets, which is what the HTTPS egress rule expects, or
- VPC endpoints, which this module does not create because they are shared VPC infrastructure. The useful ones are interface endpoints for ECR API, ECR Docker, Secrets Manager, CloudWatch Logs, SNS, STS (for MSK IAM), and CloudWatch monitoring, plus a gateway endpoint for S3. ECR stores image layers in S3, so the S3 endpoint matters for pulls as well as for attachments. Private DNS on the interface endpoints should be on, or the AWS SDK will keep using the public names.

The mail server and the MSK brokers must be routable from these subnets (same VPC, peering, or a transit gateway). This module opens egress. Someone who owns the broker security group still has to allow the task security group inbound on the broker port. That id is the output `service_security_group_id`.

DNS egress is limited to the resolver Fargate uses (`169.254.169.253`). Override `dns_resolver_cidr` if the VPC resolver is elsewhere.

If the OpenTelemetry collector listens on something other than 443, set `otlp_exporter_cidr_blocks` and `otlp_exporter_port`. An `https` collector on 443 is already covered by the HTTPS rule.

## Kafka topics

The platform team creates these topics. Terraform only records the names (so the optional MSK IAM policy matches) and passes them to the task. Retention is 30 days, the same window as status rows, attachment objects and traces. In broker settings that is `retention.ms` = `2592000000` and a delete cleanup policy. Use the cluster's usual replication factor.

Partition counts follow the design. A partition is read by one task at a time inside the consumer group, so a topic the service consumes should have at least as many partitions as tasks (4). Normal traffic starts at 12, which is the design's starting point and can be raised later to 24. Partitions can be added and cannot be removed.

| Topic | Default name | Partitions | Retention | Who produces | Who consumes |
| --- | --- | --- | --- | --- | --- |
| Main, normal priority | `email.events.normal` | 12, up to 24 later | 30 days | Publishing services, and this service when a retry returns to the main topic | This service, group `<prefix>-normal` |
| Main, high priority | `email.events.high` | 6 | 30 days | Publishers who are allowed to send high priority mail, and this service when a retry returns | This service, group `<prefix>-high` |
| Retry, 30 seconds | `email.retry.30s` | 6 | 30 days | This service | This service |
| Retry, 5 minutes | `email.retry.5m` | 6 | 30 days | This service | This service |
| Retry, 1 hour | `email.retry.1h` | 6 | 30 days | This service | This service |
| Dead letter | `email.dlt` | 3 | 30 days | This service, after a permanent failure or the last retry | People inspecting and replaying. Not a steady-state consumer |

High priority is a separate topic so OTP and password-reset mail is not stuck behind bulk mail. The three retry topics are shared by both priorities. When a delay has passed, the event is written back to the main topic that matches its priority. The dead letter topic is how the team sees events that will not be retried. Publishers learn about failures by polling the status API, not from a status topic.

Names are `var.kafka_topic_names`. Change them there if the platform uses different names, and keep the IAM policy and the task environment on that same variable.

The service uses three consumer groups, built from `kafka_consumer_group` (default `email-service`): `<prefix>-normal`, `<prefix>-high` and `<prefix>-retry`. The retry group reads all three retry topics. When `enable_msk_iam_auth` is true, the task gets `EMAILSERVICE_KAFKA_AUTH=msk-iam` and the task role may use every group whose name starts with that prefix. The role may also describe those groups and topics and read their end offsets, because the lag probe's admin client does. The producer is idempotent, so the role has `kafka-cluster:WriteDataIdempotently` on the cluster and transactional-id access, which MSK requires for that producer even though this service does not open a Kafka transaction. Property names and the rest of the client settings are in [configuration.md](configuration.md).

## Attachments

Publishers upload to one shared bucket. The object key starts with the publishing service name (`order-service/invoice.pdf`). The event carries the bucket, the key, the file name, the content type and the size. This service streams the object with its task role and does not hold an access key.

`attachment_publishers` is an optional map of service name to IAM role ARN. Each listed role may write only under its own prefix. Leave the map empty when those grants live in the publishers' own stacks. The bucket policy also denies requests that are not on HTTPS. Objects expire after 30 days. Public access is blocked.

## Task environment

Every name the service binds is in [configuration.md](configuration.md). This module sets the ones that have to match a resource it creates, and leaves the rest at the service defaults.

The operator sets `SPRING_KAFKA_BOOTSTRAPSERVERS`, `EMAILSERVICE_SMTP_HOST`, `EMAILSERVICE_SMTP_USERNAME` and `MANAGEMENT_OTLP_TRACING_ENDPOINT` in `app_environment`. The mail password is `EMAILSERVICE_SMTP_PASSWORD` and the database password is `SPRING_DATASOURCE_PASSWORD`, both injected from Secrets Manager. The task runs with `EMAILSERVICE_SECURITY_MODE=gateway-iam`. `EMAILSERVICE_SECURITY_IAMCALLERS` is built from `api_callers`. The gateway secret is injected as `EMAILSERVICE_SECURITY_GATEWAYSECRET` and is not a plain environment value. Port 587 selects `SMTP_TLS`. Port 465 selects `SMTPS`.

The task listens on 8080 and 8081. The load balancer and the VPC link use 8080 only, and the health check is `GET /actuator/health`. Port 8081 is Prometheus. Production does not scrape it. `prometheus_scraper_cidr_blocks` defaults to empty, so the task security group does not accept 8081 from anywhere. Metrics for the alarms go to CloudWatch because the task sets `MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_ENABLED=true`.

Left at the service defaults, on purpose: listener shutdown 45s, lifecycle shutdown phase 50s (the ECS stop timeout stays 60s so that phase can finish), graceful HTTP shutdown, listener concurrency 1, the `service_name` claim, retention 30d. Do not set an S3 endpoint or access key, and do not set an SNS endpoint or key. Empty values are what make the task role the credential.

## Alarms and Microsoft Teams

The alarm topic is `alerts_topic_arn`. CloudWatch publishes the alarms below. The application can publish its own alerts to the same topic. That path does not use the mail server, so an alarm still goes out when mail is down.

| Alarm | What it watches |
| --- | --- |
| Running tasks | Container Insights `RunningTaskCount` below `desired_count`. |
| Load balancer 5xx | Sum of load-balancer 5xx and target 5xx in one minute. |
| Circuit breaker | `email.circuit.breaker.open.value`, dimension `breaker=smtp`. Maximum `>= 1`. Maximum, because any one task at 1 means that task has paused sending. |
| Dead letter | `email.dlt.count`, no dimensions. Sum over 60 seconds `> 0`. Sum, because each task publishes its own per-step delta and the alarm should count all of them. A cumulative total would never clear. |
| Failure rate | `email.send.failure.rate.value`, no dimensions. Maximum at or above `failure_rate_threshold_percent` (default 10) for five minutes. Each sample is one task's own last-60-second percent. Maximum is the worst task. Average would hide one task at 100 percent. |

The namespace is `app_metrics_namespace` (default `email-service`), the same value as `MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_NAMESPACE`. The task role may call `cloudwatch:PutMetricData` only in that namespace. Missing data is not a breach, so a new service does not alarm before the first point.

Consumer lag is published by the service (`email.consumer.lag` and `email.retry.depth`) and is not a CloudWatch alarm here. The design named lag as an alert and did not fix a threshold.

Teams is not wired unless you opt in. Two AWS-side options, neither of which needs a Java change:

- AWS Chatbot. A person authorizes the Microsoft Teams tenant once in the AWS Chatbot console, copies the team id, tenant id and channel id, and sets `enable_chatbot_teams` plus those three ids. The channel guardrail is CloudWatch read-only. Leaving it unset would attach AdministratorAccess, which is the provider default, so the variable sets the read-only policy on purpose.
- An HTTPS webhook (or any other SNS subscription) created outside this module. Unsubscribe and resubscribe there without changing the service.

## Calling the API

A publisher signs the request with SigV4 and the service name `execute-api`. With the AWS CLI credentials of the publisher role:

```bash
curl --aws-sigv4 "aws:amz:${AWS_REGION}:execute-api" \
  --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
  -H "x-amz-security-token: $AWS_SESSION_TOKEN" \
  "$API_ENDPOINT/emails/some-event-id/status"
```

`$API_ENDPOINT` is the output `api_endpoint`. An AWS SDK does the same signing when the client is built with that role's credentials and the request host is the execute-api hostname. No extra header is required from the caller. The gateway overwrites `x-email-caller-arn` with `$context.identity.userArn` and `x-email-gateway-secret` with the shared secret.

To add a publisher, add one entry to `api_callers`: the service name, then its IAM role ARN. Apply. If the role is in this account and another stack owns it, give that stack the output `api_invoke_policy_arn` and let it attach the policy. Set `attach_api_invoke_policy` only when this stack should attach the policy itself, and only for roles in this account.

A request that skips the gateway cannot present the secret, and the task security group does not accept it on 8080 anyway. The service, in mode `gateway-iam`, accepts the caller ARN only when the secret matches, then maps the role to the service name in `api_callers`.

### Callers in another AWS account

Two AWS pages fix the limit:

- "Control access to HTTP APIs with IAM authorization in API Gateway" says resource policies are not currently supported for HTTP APIs.
- "How API Gateway resource policies affect authorization workflow" says that when the caller and the API are in different accounts, both the caller's identity policy and an API resource policy must allow the call. If either is silent, the call is denied (Table B). That page describes REST APIs, which can have a resource policy.

This HTTP API cannot attach the resource policy Table B requires. An identity policy in the other account that allows `execute-api:Invoke` is not enough, because there is no resource policy here to allow that account. The supported path is the one in the AWS re:Post article "Provide cross-account IAM authorization for API Gateway HTTP APIs": create a role in this account, attach `api_invoke_policy_arn` to it, trust the other account, and have the publisher call `sts:AssumeRole` and sign with those temporary credentials. The assumed-role ARN is what the gateway puts in `x-email-caller-arn`, so `api_callers` must list that role in this account, not the role in the other account. This module does not create that trust.

The developer guide does not itself spell that AssumeRole workaround. The "not supported directly" conclusion is the two pages above plus that re:Post article. It is not an unverified guess about the missing resource policy. What is unverified here is the live behavior of a cross-account SigV4 call, because this checkout cannot call AWS.

### Rotating the gateway secret

`random_password.gateway` is the value. It is stored in Secrets Manager, copied into the API Gateway integration, and therefore also stored in Terraform state. State for this stack must stay in the encrypted backend.

```bash
terraform apply -replace=random_password.gateway
aws ecs update-service \
  --cluster "$ECS_CLUSTER" \
  --service "$ECS_SERVICE" \
  --force-new-deployment
```

The task definition refers to the secret ARN, not a version, so the new value does not roll the tasks by itself. Until the new tasks are running, the gateway sends a secret the old tasks do not know.

## How to deploy

The image is built from the Java service checkout, not from this repository. It contains `curl`. The container health check and the load balancer both call `GET /actuator/health` on port 8080. That endpoint stays up when the mail circuit breaker is open, so ECS does not replace tasks during a mail outage. Port 8081 is not on the load balancer.

1. Copy `infra/terraform/example.tfvars` to `infra/terraform/terraform.tfvars` and replace the placeholders. `terraform.tfvars` is gitignored.
2. For a real deploy, uncomment the S3 backend in `infra/terraform/versions.tf` and point it at a state bucket this account owns. State holds resource ids and secret ARNs. Do not commit state.
3. From `infra/terraform/`:

```bash
terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

`init -backend=false` is only for checking this module without a backend. A deploy that should keep state uses a real backend and a plain `terraform init`.

4. ECR and the empty mail secret are created early. RDS takes much longer, and the task definition waits for RDS because it needs the database secret ARN. Use that window. Push the image, then put the mail password in as a plain string (not JSON):

```bash
aws ecr get-login-password --region "$AWS_REGION" \
  | docker login --username AWS --password-stdin "$ECR_REGISTRY"

docker build -t "$ECR_URL:$GIT_SHA" .
docker push "$ECR_URL:$GIT_SHA"

aws secretsmanager put-secret-value \
  --secret-id "$SMTP_SECRET_ARN" \
  --secret-string "$SMTP_PASSWORD"
```

`$ECR_URL` is the output `ecr_repository_url`. `$SMTP_SECRET_ARN` is `smtp_password_secret_arn`. Set `image_tag` to that git sha before apply if the first apply has not created the service yet. If the service starts before the image or the secret exists, tasks fail and the deployment circuit breaker rolls the deployment back.

5. Ask the platform team to create the six topics and to allow `service_security_group_id` on the MSK brokers. Set `enable_msk_iam_auth` and `msk_cluster_arn` only after they confirm IAM authentication. If they use a username and password instead, that secret is not in this module yet.
6. Confirm the API with a token:

```bash
curl -sS -H "Authorization: Bearer $TOKEN" "$API_ENDPOINT/emails/some-event-id/status"
```

`$API_ENDPOINT` is the output `api_endpoint`.

To check the module without AWS, from `infra/terraform/`:

```bash
terraform init -backend=false
terraform validate
terraform fmt -check -recursive
```

## Open items that block a real deploy

From the design, still unresolved:

- Kafka is believed to be Amazon MSK. The platform team still has to confirm that, confirm whether authentication is IAM or a username and password, and say who creates the topics and who grants publisher write, including write on the high priority topic.
- Whether the mail server restricts the From address. A rejection would be a permanent failure in the app. Replace `smtp_from_address` (`notification@companyname.com`) with the real company address.
- The event JSON schema still has to be shared with publishing teams.

Also required before apply, from this module:

- An existing VPC, private subnets in two Availability Zones, and NAT or the VPC endpoints listed above.
- The `api_callers` map, one entry per publishing service.
- The mail server CIDR, port 587 or 465, and `EMAILSERVICE_SMTP_HOST` plus `EMAILSERVICE_SMTP_USERNAME` in `app_environment`.
- A Postgres engine version the region actually offers. The default `16` may need a full minor version.
- The container image, `curl`, and a health endpoint that does not report down solely because SMTP is down.
- The mail password written into the secret outside Terraform.
- The six topics, and broker security group ingress.
- A decision on Teams (Chatbot, after the console authorization, or a webhook).
- `enable_msk_iam_auth` once the platform confirms IAM. Until then the service speaks plaintext Kafka and the MSK policy is absent. SASL/SCRAM, if chosen instead, is three environment variables in [configuration.md](configuration.md) and is not wired here.

## Reading the Terraform

| File | What it is |
| --- | --- |
| `versions.tf` | Terraform `>= 1.6`, AWS provider `~> 5.100`, archive provider for the rotation function, commented S3 backend. |
| `variables.tf` | Inputs, each with what it is for and the checks that protect a bad value. |
| `locals.tf` | Names, the Fargate memory table, and the environment variables Terraform overwrites. |
| `ecr.tf` | Image repository, scan on push, keep-recent lifecycle rule. |
| `networking.tf` | Security groups. No VPC. |
| `iam.tf` | Execution role and task role. |
| `secrets.tf` | Mail password secret, without a value. |
| `s3.tf` | Attachments bucket and the prefix convention. |
| `rds.tf` | Private Postgres. The rotation limit is commented on the database. |
| `rotation.tf` | EventBridge rule and Lambda that restart tasks when the database password's current version changes. |
| `files/db_password_redeploy.py` | The function that rotation deploys. |
| `alb.tf` | Internal load balancer and the actuator health check. |
| `apigateway.tf` | HTTP API, VPC link, IAM authorization, and the two request headers. |
| `ecs.tf` | Cluster, task definition, fixed-count service. |
| `alarms.tf` | SNS topic and the five alarms. |
| `chatbot.tf` | Optional Teams channel. |
| `outputs.tf` | Ids and ARNs needed after apply. |
| `example.tfvars` | Placeholders. |
