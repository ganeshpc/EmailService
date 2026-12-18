# Architecture and design decisions

Questions about what this service is, how one event moves, and why the design is shaped this way.

## Role and boundaries

**Q1. What does this service do, and what does it refuse to do?** [basic]

A: Publishing services put an email event on Kafka. This process validates it, optionally renders a template, streams S3 attachments, sends through the company SMTP server, and records `PENDING`, `SENT`, or `FAILED` on `send_status`. It does not look up users, check consent, confirm inbox delivery, call publishers back, or publish a status topic. Publishers poll. *See `README.md`, `docs/design.md`.*

**Q2. Why is there one service with two entry points instead of a send worker plus an API service?** [intermediate]

A: The design keeps a single process: Kafka listeners for delivery, and a REST API for templates and status, so template rows and status rows live next to the sender that writes them. A second send queue was considered and dropped for the first version. The cost is that a deploy restarts consumers and the API together. *See `docs/design.md`, `EmailServiceApplication.java`.*

**Q3. Who owns consent, unsubscribes, and the recipient list?** [basic]

A: The publisher. The service validates address shape, size caps, and HTML, then sends the raw addresses it was given. It stores no user directory and does not apply preferences. A bounce after SMTP acceptance is also outside this version. *See `README.md`, `docs/design.md`.*

**Q4. What does `SENT` mean, and why is that not "delivered"?** [intermediate]

A: `SENT` means the mail server accepted the message (the SMTP success reply). It does not mean the mailbox stored it. A bounce arrives later at the return-path mailbox and is not applied to the row. The design leaves bounce matching on the stored `message_id` as a future status. *See `SendStatusRepository.java`, `docs/design.md`.*

**Q5. Why Kafka rather than RabbitMQ or SQS?** [intermediate]

A: Kafka is already operated at the company. It gives partition-level parallelism, a retained log that can be replayed for about 30 days, and separate topics so high-priority mail is not stuck behind bulk mail. RabbitMQ or SQS could carry the same events. They would not give this partition and retention model for free. *See `docs/design.md`.*

**Q6. Why are there no callbacks and no status topic?** [intermediate]

A: Publishers learn outcomes by polling `GET /emails/{eventId}/status` and `GET /emails/failures`. A callback or a status topic would add another delivery path and another failure mode in the first version. The design says a status topic can be added later. The cost is that publishers must poll, and they are rate limited while they do. *See `StatusController.java`, `docs/design.md`.*

## Topics, groups, and the main path

**Q7. Which six topics exist, and who produces and consumes each?** [basic]

A: Publishers write `email.events.normal` and `email.events.high`. This service consumes both, produces `email.retry.30s`, `email.retry.5m`, and `email.retry.1h`, and consumes those on `RetryListener`. It produces `email.dlt` and nothing in the process consumes that topic. Names are `email-service.topics.*` on `EmailServiceProperties`. *See `application.yml`, `docs/concepts.md`.*

**Q8. Why can high and normal mail not share one topic?** [intermediate]

A: Kafka will not let a later record pass an earlier one inside a partition. An OTP behind a bulk campaign would wait for that campaign. Separate topics give separate consumer groups (`{prefix}-normal` and `{prefix}-high`) and a permit gate that serves high waiters first. *See `HighPriorityListener.java`, `docs/concepts.md`.*

**Q9. Why three consumer groups instead of one group with three listeners?** [intermediate]

A: A shared group rebalanced every container when any listener started, including the normal listener losing partitions when the retry container joined. `ConsumerGroupNames` therefore builds `{prefix}-normal`, `{prefix}-high`, and `{prefix}-retry` from `email-service.consumer-group-prefix` (default `email-service`). Offsets are independent. *See `ConsumerGroupNames.java`.*

**Q10. Walk one successful normal event from the listener to the offset commit.** [advanced]

A: `NormalPriorityListener` (`id` `email-normal`) calls `EmailEventProcessor`. The processor parses, checks fairness, takes a permit in `ProtectedSend.ensureCapacity`, inserts a `PENDING` row, renders or sanitizes, streams attachments, sends inside the bulkhead and breaker, marks `SENT`, then `acknowledgment.acknowledge()`. The commit is manual and synchronous. *See `EmailEventProcessor.java`, `KafkaConsumerConfig.java`.*

**Q11. Why is the Kafka message key the event id?** [intermediate]

A: The key selects the partition, so a redelivery of one event stays on the same partition. `EmailEventParser` rejects a key that does not equal `eventId` as a permanent failure, and still stores the row under the body id. The key is not what makes the send idempotent. The `send_status` primary key is. *See `EmailEventParser.java`, `docs/concepts.md`.*

**Q12. What is the local partition layout, and how does that differ from the production note?** [advanced]

A: `scripts/create-topics.sh` creates `email.events.normal` with 12 partitions and the other five topics with 3, replication factor 1. `docs/deployment.md` tells the platform team to use 12 (later up to 24) for normal, 6 for high and each retry topic, and 3 for `email.dlt`, retention 30 days. Terraform records names and does not create topics. *See `scripts/create-topics.sh`, `docs/deployment.md`.*

**Q13. What caps consumer parallelism?** [intermediate]

A: Inside a group, one partition is read by one member. Twelve normal partitions means at most 12 busy normal consumers. Listener threads are `email-service.protection.listener-concurrency` and `high-listener-concurrency`, both default 1, and should stay at or below the partition count. Extra threads still share one SMTP pool. *See `application.yml`, `KafkaConsumerConfig.java`.*

## Capacity, protection, and data stores

**Q14. How is the mail server's budget split across tasks?** [intermediate]

A: The server allows 50 emails per second and 20 SMTP connections for the whole service. `CapacityPlan` integer-divides those totals by `email-service.capacity.instances` (default 4): 12/s and 5 connections at 4 instances, 16/s and 6 at 3. There is no shared Redis limiter and no autoscaling. A dead instance leaves its share unused until the configured count changes. *See `CapacityPlan.java`, `application.yml`.*

**Q15. Why is the task count fixed at 3 or 4?** [intermediate]

A: Each process is configured with `total / instances`. If ECS added a fifth task without changing that divisor, the fleet would exceed 50 emails/s or 20 connections. Terraform validates `desired_count` to 3 or 4 and sets no autoscaling. The Java plan accepts 1 to 4 and rejects anything else at startup. *See `CapacityPlan.java`, `infra/terraform/variables.tf`, `infra/terraform/ecs.tf`.*

**Q16. Why is Postgres the dedupe store instead of a Kafka transactional consume?** [advanced]

A: SMTP acceptance and a database commit cannot be one transaction, and this service does not open a Kafka transaction. `INSERT … ON CONFLICT (event_id) DO NOTHING` makes one winner for a new id. The producer is idempotent (`acks=all`, `enable.idempotence=true`) only so a retry or dead-letter publish is not duplicated by the producer itself. A crash after that ack and before the consumer commit can still publish once more. *See `application.yml`, `SendStatusRepository.java`.*

**Q17. Why do attachments not travel inside the Kafka record?** [intermediate]

A: This is the claim-check pattern. A file can be 10 MB and Kafka's default max message is about 1 MB, and a large payload would be copied onto every retry. The publisher uploads to S3. The event carries bucket, key, file name, content type, and optional `sizeBytes`. `AttachmentStore` downloads after the claim. *See `AttachmentStore.java`, `docs/concepts.md`.*

**Q18. Why is the attachment cap 17 MB when the mail server allows 25 MB?** [intermediate]

A: `email-service.limits.max-attachments-total-bytes` is 17825792. Base64 and line breaks inflate bytes by about 37 percent, so that raw total stays under the 25 MB on-the-wire limit. Each file is also capped at 10485760 bytes. A larger raw total would be rejected by the mail server after the service had already downloaded it. *See `application.yml`, `docs/design.md`.*

**Q19. Why is the SMTP pool the same size as the bulkhead?** [intermediate]

A: `ProtectedSend` builds a Resilience4j bulkhead named `smtp-send` with `maxConcurrentCalls` equal to `CapacityPlan.connections()`. `MailerConfig` sets the Simple Java Mail pool max to that same number, core size 0. Listener threads then cannot open more sockets than this instance was given. Spring's `JavaMailSender` is not used because it opens a connection per send. *See `ProtectedSend.java`, `MailerConfig.java`.*

**Q20. Why does an open circuit breaker not fail the health check?** [intermediate]

A: `/actuator/health` does not look at the breaker. If it went DOWN, ECS would replace the task during a mail outage, and the replacement would open its own breaker. The process is alive. The open state is the gauge `email.circuit.breaker.open` and an SNS alert, not liveness. *See `ProtectedSend.java`, `application.yml`.*

## API, security shape, and deployment shape

**Q21. How do callers authenticate in production versus on a laptop?** [intermediate]

A: Production sets `email-service.security.mode=gateway-iam`. API Gateway checks SigV4 and injects `x-email-caller-arn` and `x-email-gateway-secret`. The app maps the role to a service name. The default mode is `jwt`, used by the `local` profile and the tests, with a dev HMAC secret. `gateway-iam` does not decode a JWT. *See `ApiSecurityConfig.java`, `application-local.yml`.*

**Q22. Why is Prometheus on a second port?** [intermediate]

A: The internal load balancer and API Gateway forward every path on 8080, so `/actuator/prometheus` cannot live there. `MetricsPortConfig` opens `email-service.observability.metrics-port` (8081). The API chain denies that path on 8080. The metrics chain permits only `/actuator/prometheus` when `localPort` is 8081. *See `application.yml`, `ApiSecurityConfig.java`.*

**Q23. Where does the service run in AWS, and what is deliberately not in Terraform?** [basic]

A: ECS Fargate in private subnets, image in ECR, internal ALB, API Gateway HTTP API with a VPC link, RDS Postgres, S3, Secrets Manager, CloudWatch alarms, and optional Chatbot. The module does not create the VPC, NAT, VPC endpoints, Kafka topics, the mail password value, or publisher IAM roles. *See `docs/deployment.md`.*

**Q24. Why does a deploy use `maximum_percent` 100 and `minimum_healthy_percent` 66?** [advanced]

A: ECS then never runs more tasks than `desired_count`, so a rolling deploy cannot exceed the mail-server budget, and it replaces one task at a time. The fleet is one task short while a replacement starts, and the running-task alarm can fire in that window. The ECS `stopTimeout` is 60 seconds. *See `infra/terraform/ecs.tf`.*

## Trade-offs the code actually chose

**Q25. The design lists the rate-limit permit inside the send step. Where does the code take it, and why?** [advanced]

A: `EmailEventProcessor` calls `ensureCapacity` before `statuses.claim`, and before render and S3. A timeout then has no row to roll back. The design text puts the permit next to SMTP. The README records the difference. The bulkhead and the breaker still wrap only the SMTP call, so a template or S3 failure spends a permit but does not open the breaker. *See `EmailEventProcessor.java`, `README.md`.*

**Q26. Why is delivery at-least-once instead of exactly-once?** [advanced]

A: The row is marked `SENT` only after SMTP accepts, and the offset is committed only after that update. A crash in between, or a drop after DATA and before the 250 reply, leaves `PENDING` and the next delivery sends again. The same `message_id` is reused so a mailbox that deduplicates on Message-ID can hide the copy. A server that rewrites the header does not. *See `EmailEventProcessor.java`, `SendStatusRepository.java`.*

**Q27. Why are retries separate topics instead of `Thread.sleep` in the consumer?** [intermediate]

A: A sleep blocks every later record on that partition, and the one-hour delay exceeds the default `max.poll.interval.ms` of five minutes, which would kick the consumer out of the group. `RetryListener` seeks back, pauses only that partition, and a daemon scheduler resumes it at `email-due-at`. *See `RetryListener.java`, `docs/concepts.md`.*

**Q28. Why is per-service fairness a deferral, not a drop or a smaller rate limiter per publisher?** [intermediate]

A: `ServiceFairness` counts accepted sends on this instance. Over the share, the processor writes `PENDING` and publishes the original JSON to `email.retry.30s` with `email-deferral: fairness`, then commits. The event is not failed and `email-attempt` does not increase. A durable isolation for a heavy publisher would be its own topic, group, and rate. This service does not create those topics. `fairness.shares` is the valve until then. *See `ServiceFairness.java`, `README.md`.*

**Q29. Why Handlebars instead of Thymeleaf or FreeMarker?** [intermediate]

A: Templates are uploaded by other teams. Handlebars is limited to `if`, `unless`, `each`, and `with`. `TemplateEngine` rejects partials, decorators, and subexpressions, and the loader refuses classpath or disk reads. Thymeleaf and FreeMarker were rejected as too powerful for that upload path. *See `TemplateEngine.java`, `docs/design.md`.*

**Q30. Why is there no from-address allow-list?** [basic]

A: Publishers may set any `from`. When it is absent, `SmtpEmailSender` uses `email-service.smtp.from-address` (default `notification@companyname.com`). A server that rejects the address is an ordinary permanent SMTP failure. The placeholder domain is still an open item in the design. *See `SmtpEmailSender.java`, `docs/design.md`.*

**Q31. What happens to a poison record that has no usable event id?** [intermediate]

A: `storageId()` is null, so there is no `send_status` row to insert. The processor classifies the validation failure, publishes the bytes to `email.dlt`, and commits. The partition is not stuck, and a later replay is a new publish of that value to a main topic. *See `EmailEventProcessor.java`.*

**Q32. What is still open in the design, and what was closed?** [basic]

A: Closed: MSK auth is IAM on the task role, API auth is SigV4 at API Gateway, and from addresses are unrestricted. Still open: who creates topics and grants publisher `WRITE`, including write on `email.events.high`, replacing the placeholder domain, sharing the JSON schema with publishers, and bounce handling. *See `docs/design.md`.*

**Q33. The design once says five instances get four connections each. What does the code do?** [advanced]

A: `CapacityPlan` divides 20 by the instance count and rounds down: 4 instances get 5 connections, 3 get 6. It rejects a count outside 1 to 4. The "five instances get four" sentence in `docs/design.md` does not match `CapacityPlan` or the limits table in that same document. Terraform only allows `desired_count` 3 or 4. *See `CapacityPlan.java`, `docs/design.md`, `infra/terraform/variables.tf`.*
