# Deployment, Terraform, and AWS

Questions about how the service is packaged and what `infra/terraform` creates. Nothing in that directory is applied from this checkout.

## Image and runtime

**Q1. What does the image contain, and what does the build skip?** [basic]

A: `Dockerfile` builds with `eclipse-temurin:21-jdk-jammy` and `./mvnw -q -DskipTests package`, then copies `email-service.jar` onto `eclipse-temurin:21-jre-jammy`. Tests run in `./mvnw verify`, not in the image build. The runtime user is `appuser` (uid 10001). Ports 8080 and 8081 are exposed. `curl` is installed because the ECS health check calls it. *See `Dockerfile`, `docs/deployment.md`.*

**Q2. Which JVM flags are baked in, and why those two?** [intermediate]

A: `-XX:MaxRAMPercentage=75.0` sizes the heap from the Fargate task limit instead of a fixed `-Xmx`. `-XX:+ExitOnOutOfMemoryError` ends the process so ECS replaces it. There is no `-Xms` override and no GC-algorithm flag in the entrypoint. *See `Dockerfile`.*

**Q3. What does Compose run, and what does it deliberately not run?** [basic]

A: `docker-compose.yml` runs Kafka, Postgres, Mailpit, LocalStack (`localstack/localstack:4.14.0`), Jaeger, Prometheus, and Grafana. `kafka-init` creates the six topics and stays up so Compose can mark it healthy. The app runs on the host with the `local` profile, not as a Compose service. Prometheus scrapes `host.docker.internal:8081`. *See `README.md`, `docker-compose.yml`.*

**Q4. Why is LocalStack pinned to 4.14.0?** [basic]

A: Later images exit unless `LOCALSTACK_AUTH_TOKEN` is set. This stack uses LocalStack for S3, SNS, and SQS only. `scripts/create-bucket.sh` and `scripts/create-alerts.sh` are the init hooks. The Java client enables path-style access and checksums only when required, because LocalStack rejects the SDK's default flexible checksum headers. *See `README.md`, `AttachmentConfig.java`.*

## Terraform shape

**Q5. Why is Terraform one root module?** [basic]

A: `infra/terraform/` is a single production shape a new reader can follow file by file. Environments differ by variable values, not by copied resources. `example.tfvars` holds placeholders. `terraform plan` or `apply` must not be run until a real account, network, and approval exist. There are no AWS credentials in this checkout. *See `docs/deployment.md`.*

**Q6. What does the module create, in one list?** [basic]

A: An ECR repository, an ECS cluster and Fargate service, a task definition, execution and task roles, security groups, an internal ALB, an API Gateway HTTP API with a VPC link, RDS Postgres, an attachments bucket, a mail-password secret, an SNS topic, CloudWatch alarms, and an optional Chatbot Teams channel. It does not create a VPC, subnets, NAT, VPC endpoints, Kafka topics, the mail password value, or publisher roles. *See `docs/deployment.md`.*

**Q7. Why is `desired_count` only 3 or 4, with no autoscaling?** [intermediate]

A: `variables.tf` rejects any other count. Each task's rate and pool are `total / instances`, passed as `EMAILSERVICE_CAPACITY_INSTANCES`. A fifth task configured for the old slice would exceed 50 emails/s or 20 connections. `ecs.tf` sets `deployment_maximum_percent` 100 and `deployment_minimum_healthy_percent` 66, so a deploy never runs more than the desired count and replaces one task at a time. *See `infra/terraform/variables.tf`, `infra/terraform/ecs.tf`, `infra/terraform/locals.tf`.*

**Q8. What does the task definition set for shutdown and health?** [intermediate]

A: `stopTimeout` is 60 seconds, longer than `spring.lifecycle.timeout-per-shutdown-phase` (50s) and the listener shutdown (45s). The container health check is `curl -fsS http://localhost:8080/actuator/health`. The ALB health check is the same path, healthy threshold 2, unhealthy threshold 3, and it does not go through API Gateway. `health_check_grace_period_seconds` is 180. *See `infra/terraform/ecs.tf`, `infra/terraform/alb.tf`.*

**Q9. Which environment values does Terraform set, and which does the operator set?** [intermediate]

A: The module sets values that must match resources it creates, including `EMAILSERVICE_CAPACITY_INSTANCES`, `EMAILSERVICE_SECURITY_MODE=gateway-iam`, and `EMAILSERVICE_SECURITY_IAMCALLERS` from `api_callers`. The operator sets `SPRING_KAFKA_BOOTSTRAPSERVERS`, `EMAILSERVICE_SMTP_HOST`, `EMAILSERVICE_SMTP_USERNAME`, and `MANAGEMENT_OTLP_TRACING_ENDPOINT` in `app_environment`. Port 587 selects `SMTP_TLS`. Port 465 selects `SMTPS`. *See `docs/deployment.md`, `infra/terraform/locals.tf`.*

**Q10. What is left at the application default on purpose?** [intermediate]

A: Listener shutdown 45s, lifecycle phase 50s, graceful HTTP shutdown, listener concurrency 1, the `service_name` claim, and retention 30 days. S3 endpoint and keys stay empty so the task role is the credential. SNS endpoint and keys stay empty for the same reason. The gateway secret is a secret injection, not a plain environment value. *See `docs/deployment.md`, `docs/configuration.md`.*

## Data stores and rotation

**Q11. How is RDS locked down?** [intermediate]

A: Private, encrypted, not publicly accessible. `manage_master_user_password` is true, so RDS stores the master password in Secrets Manager and rotates it every 7 days. `backup_retention_period` is 7 days, which is crash recovery, not the 30-day status expiry. The database security group allows only the tasks. The app currently uses that master user. A dedicated user with alternating-users rotation is documented as not built. *See `infra/terraform/rds.tf`, `docs/deployment.md`.*

**Q12. Why does a password rotation force a new deployment?** [advanced]

A: ECS copies `SPRING_DATASOURCE_PASSWORD` only when the task starts. After rotation, open pooled connections keep working, and every new connection from a task that still has the old password fails. `rotation.tf` matches the Secrets Manager `Secret Label Updated` event for the RDS secret when `AWSCURRENT` moves, and a Lambda calls `ecs:UpdateService` with a forced new deployment. EventBridge retries a failed call for an hour. The provider is pinned below the version that can disable that rotation. *See `docs/deployment.md`, `infra/terraform/rotation.tf`.*

**Q13. What is the blast radius of that forced deployment?** [intermediate]

A: The service still replaces one task at a time, so some tasks have the new password and some have the old one for a short window. New connections from the old tasks fail, and the running-task alarm can fire. If the rule does not run, the same `aws ecs update-service --force-new-deployment` is the manual fix, using outputs `ecs_cluster_name` and `ecs_service_name`. *See `docs/deployment.md`.*

**Q14. What is the attachments bucket's lifecycle?** [basic]

A: `aws_s3_bucket_lifecycle_configuration.attachments` expires objects after 30 days (`delete-attachments-after-30-days`) and aborts incomplete multipart uploads after 7 days. That matches status retention. An event still retrying after the object is gone gets `NoSuchKey`, which is temporary until the retry topics are exhausted, then a dead letter. *See `infra/terraform/s3.tf`, `AttachmentStore.java`.*

**Q15. What does ECR do on push?** [basic]

A: The repository scans images on push. A lifecycle policy keeps the most recent images and expires the rest. The module does not build or push the image. That is a separate pipeline step against this repository. *See `infra/terraform/ecr.tf`, `docs/deployment.md`.*

## Network, Kafka, and the API edge

**Q16. What network must already exist?** [intermediate]

A: `vpc_id` and at least two private subnet ids in different Availability Zones. Tasks get no public IP. Those subnets need a NAT route or VPC endpoints this module does not create: ECR API, ECR Docker, Secrets Manager, CloudWatch Logs, SNS, STS for MSK IAM, CloudWatch monitoring, and a gateway endpoint for S3. Image layers live in S3, so the S3 endpoint matters for pulls as well as attachments. *See `docs/deployment.md`.*

**Q17. How is egress constrained?** [intermediate]

A: The task security group allows Postgres, the mail server, MSK, DNS, HTTPS, and an optional OpenTelemetry port. DNS is limited to the Fargate resolver `169.254.169.253` unless `dns_resolver_cidr` is overridden. An OTLP collector on something other than 443 needs `otlp_exporter_cidr_blocks` and `otlp_exporter_port`. HTTPS on 443 is already covered. Someone who owns the MSK security group must still allow `service_security_group_id` inbound. *See `docs/deployment.md`, `infra/terraform/networking.tf`.*

**Q18. How does a publisher reach the REST API?** [intermediate]

A: SigV4 against the execute-api hostname, service name `execute-api`. The gateway sends the request through a VPC link to the internal load balancer, which forwards to port 8080. TLS ends at the gateway. The internal hop is HTTP. Kafka producers do not use this path. They reach MSK on the private network. *See `docs/deployment.md`, `infra/terraform/apigateway.tf`.*

**Q19. What is the difference between local topic partitions and the production note?** [advanced]

A: `scripts/create-topics.sh` uses 12 partitions for `email.events.normal` and 3 for high, each retry topic, and `email.dlt`, replication factor 1. `docs/deployment.md` tells the platform to create normal with 12 (up to 24 later), high and each retry topic with 6, and the dead letter with 3, replication of the cluster's usual factor, retention 30 days (`retention.ms` 2592000000). Terraform stores names in `var.kafka_topic_names` and does not create topics. Adding partitions later reshuffles keys, which this service accepts because email order does not matter. *See `scripts/create-topics.sh`, `docs/deployment.md`.*

**Q20. What does `enable_msk_iam_auth` change on the task?** [intermediate]

A: The task gets `EMAILSERVICE_KAFKA_AUTH=msk-iam`, which `MskIamEnvironmentPostProcessor` turns into SASL_SSL and `AWS_MSK_IAM`. The task role may use every consumer group whose name starts with `kafka_consumer_group` (default `email-service`), describe those groups and topics, and read end offsets for the lag probe. Leave the flag false and the process speaks plaintext, which is only correct for local Kafka. *See `docs/deployment.md`, `MskIamEnvironmentPostProcessor.java`, `infra/terraform/iam.tf`.*

**Q21. Why does the idempotent producer need extra IAM on MSK?** [advanced]

A: Kafka 2.8+ idempotent producers need `kafka-cluster:WriteDataIdempotently` on the cluster. MSK IAM does not imply it, and it also requires transactional-id access even though this service never starts a Kafka transaction. `application.yml` sets `enable.idempotence: true` and `acks: all` and does not set a transactional id. *See `infra/terraform/iam.tf`, `application.yml`.*

## Alarms and operations

**Q22. Which five alarms exist?** [intermediate]

A: Running task count below `desired_count` (Container Insights), the sum of load-balancer 5xx and target 5xx in one minute, `email.circuit.breaker.open.value` maximum at least 1, `email.dlt.count` sum over 60 seconds greater than 0, and `email.send.failure.rate.value` maximum at or above `failure_rate_threshold_percent` (default 10) for five minutes. The namespace is `app_metrics_namespace`, default `email-service`. Missing data is not a breach. *See `docs/deployment.md`, `infra/terraform/alarms.tf`.*

**Q23. Why is the breaker alarm a maximum, the dead-letter alarm a sum, and the failure-rate alarm a maximum?** [advanced]

A: Any one task at 1 means that task has paused sending, so maximum is the right statistic for the breaker gauge. Each task exports its own dead-letter delta, and a cumulative counter would never clear, so the alarm sums the per-step deltas. Failure rate is each task's own last-60-second percent. Maximum is the worst task. Average would hide one task at 100 percent. *See `docs/deployment.md`.*

**Q24. Why is consumer lag not an alarm?** [intermediate]

A: The service publishes `email.consumer.lag` and `email.retry.depth`, and `TopicLagProbe` fills them every 30 seconds. The design named lag as an alert and did not fix a threshold, so Terraform does not alarm on it. A stuck partition shows up as growing lag on the Prometheus gauges, or indirectly as a dead-letter or failure-rate alarm if processing is failing. *See `TopicLagProbe.java`, `docs/deployment.md`.*

**Q25. How do alerts reach Teams without using the mail server?** [intermediate]

A: The process publishes to one SNS topic (`email-service.observability.alert-topic-arn`). CloudWatch alarms publish to that same topic. The subscription is either AWS Chatbot, when `enable_chatbot_teams` and the team, tenant, and channel ids are set, or an HTTPS webhook created outside the module. The Java path has a 2 second timeout and drops alerts when the queue of 32 is full. It does not call SMTP. *See `AlertPublisher.java`, `docs/deployment.md`.*

**Q26. What does a deploy do to in-flight mail?** [advanced]

A: ECS stops a task with SIGTERM and waits up to 60 seconds. The process stops polling, waits up to 45 seconds for the current email to finish and commit, then drains HTTP inside the 50 second lifecycle phase. A partition the retry listener had paused is uncommitted, so the new task reads it again. During the rollout the fleet is one task short, and that task's 12/s or 16/s sits unused. *See `docs/configuration.md`, `infra/terraform/ecs.tf`.*

**Q27. What breaks if `EMAILSERVICE_CAPACITY_INSTANCES` does not match `desired_count`?** [advanced]

A: The rate and the pool are divided by the number the process sees, not by the number of tasks ECS is running. Four tasks each configured as 3 instances would each take 16/s and 6 connections, and the fleet would exceed both mail-server caps. Terraform sets the variable from `desired_count` so they match. An override of `email-service.capacity.rate-per-second` or `connections` replaces only that one number. *See `CapacityPlan.java`, `infra/terraform/locals.tf`, `README.md`.*

**Q28. Where do logs go, and for how long?** [basic]

A: The task's `awslogs` driver writes to a CloudWatch log group kept for 30 days. The rotation Lambda has its own group, also 30 days. The application writes one JSON object per line when `logging.structured.format.console` is `logstash`. The `local` profile turns that off. Traces go to whatever `MANAGEMENT_OTLP_TRACING_ENDPOINT` points at, sampled at `management.tracing.sampling.probability` (default 0.1). *See `infra/terraform/ecs.tf`, `application.yml`, `docs/deployment.md`.*

**Q29. What is the production metrics path, as opposed to the laptop path?** [intermediate]

A: Laptops scrape Prometheus on 8081. Production sets `MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_ENABLED=true` and does not open 8081 unless scraper CIDRs are configured. The three alarms read CloudWatch, not Prometheus. Micrometer appends `.value` and `.count`. The task role may publish only in that namespace. *See `docs/deployment.md`, `application.yml`.*

**Q30. What is still a human step after Terraform applies?** [intermediate]

A: Create the six Kafka topics and the publisher ACLs, including who may write `email.events.high`. Put the real mail password into the empty secret. Allow the task security group on the MSK brokers and the mail server. Point `app_environment` at the broker, the SMTP host, and the OTLP endpoint. Replace `notification@companyname.com` when the company domain is known. Share the event schema with publishers. *See `docs/design.md`, `docs/deployment.md`.*

**Q31. Why does the ALB health check bypass API Gateway?** [intermediate]

A: The target group calls tasks directly. A gateway secret or a SigV4 failure must not mark a healthy task unhealthy. `/actuator/health` is permitted with no headers, and it does not read the circuit breaker, so a mail outage does not flap the target group. The execute-api stage is what rejects unsigned callers. *See `infra/terraform/alb.tf`, `ApiSecurityConfig.java`.*

**Q32. What happens to attachments and status rows on a 30-day boundary?** [intermediate]

A: The S3 lifecycle deletes the object. The expiry job deletes the `send_status` row once `updated_at` is older than 30 days, including an old `PENDING`. A publisher that reuses the event id gets a new row and a new Message-ID. Kafka retention is also 30 days, so the original event may be gone from the log at the same time. Those three clocks are aligned on purpose and are not the same mechanism. *See `infra/terraform/s3.tf`, `StatusExpiryJob.java`, `docs/deployment.md`.*
