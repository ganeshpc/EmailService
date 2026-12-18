# Email notification service design

Dec 16, 2026 · @Ganesh

## Overview

A single-responsibility email sending service: other services publish events to Kafka, and this service delivers the email through the company's own mail server. It is designed for production scale from the start, at millions of emails per day (roughly 10 to 50 per second on average, with spikes as the real challenge).

- **Stack:** Spring Boot, Spring Kafka, Simple Java Mail (SMTP with built-in connection pooling), Handlebars.java for templates, Resilience4j for circuit breaker and rate limiting, a relational database, object storage for attachments.
- **One service, two entry points:** a Kafka consumer for events, and a small REST API for templates and status.
- **Single queue:** the consumer reads an event, renders if needed, and sends. A second send queue was considered and dropped to keep the first version simple.
- **No user data:** the service does not look up users or check preferences. Publishers send raw addresses and own consent and unsubscribes.

## Event contract

Each event is one Kafka message. The key is the event id, so a retry of the same event lands on the same partition. The value is JSON.

| Field | Required | Notes |
| --- | --- | --- |
| eventId | Yes | Unique per event. Also the idempotency (dedupe) key. |
| sourceService | Yes | Name of the publishing service. Used for limits and status queries. |
| schemaVersion | Yes | Version of the event format. |
| correlationId | No | Publisher's own reference, such as an order id. Stored and returned with status. |
| priority | No | Either high or normal. A missing value means normal. Must match the topic the publisher writes to, and publishers cannot exceed their allowed level. |
| to, cc, bcc | to required | Raw email addresses. |
| from | No | Sender address. Publishers may set any address. Defaults to notification@companyname.com when absent. |
| Content | Yes | One of the two modes below. |
| attachments | No | References to files in object storage, not file bytes. |

**Content mode 1, template:** templateId, templateVersion, and a data map with the values to fill in. Both id and version are required, so nothing silently picks up the latest version.

**Content mode 2, full content:** the finished subject and body (HTML, optionally plain text).

**Publisher responsibilities:** unsubscribes, consent and deciding who to send to. The service does not check any of these.

**What the service still owns:** validation (address format, size caps, sanitized HTML) and per-service rate limits.

## Processing flow

The Kafka listener handles each event in this order:

1. **Validate:** address format, size caps, sanitized HTML, attachment references.
2. **Dedupe:** insert a pending row keyed by the event id. The insert also stores a Message-ID this service generated (`<uuid@domain>`). A row that is already sent or failed is skipped. A row that is still pending is continued, and the stored Message-ID is reused. Publishers do not supply the id.
3. **Render:** in template mode, load the template (cache first, then database), check all required variables are present, and render with Handlebars.java. In full content mode, skip this step.
4. **Fetch attachments:** download from object storage as streams, checking the 10 MB per file and 17 MB per email caps.
5. **Send:** take a permit from the rate limiter, pass through the circuit breaker, and send over SMTP using pooled connections. The message carries the Message-ID stored on the row.
6. **Record:** mark the status row as sent only after the mail server accepts the email, then commit the Kafka offset.

Delivery is at-least-once. The mail server and the database cannot commit together. If the process dies after the server accepts the message and before the row is marked sent, or the SMTP connection drops after DATA and before the 250 reply, the retry sends again. Every attempt of one event carries the same Message-ID, so a mailbox that deduplicates on that header (Gmail often does) hides the second copy. A server that ignores or rewrites Message-ID does not get that benefit. Nothing else changes. Rows expire after about 30 days, so a publisher that reuses an event id after that gets a new row and a new random Message-ID.

## Templates

Publishing services register their own templates through a REST API on the same service. Templates are stored in the database with an in-memory cache in front, since they never change once registered.

**Structure of a template**

| Field | Example |
| --- | --- |
| id | order-shipped |
| version | 1 |
| owning service | order-service |
| subject | Your order number {{orderNumber}} has shipped |
| HTML body | Hi {{name}}, your order is on its way. Track it here: {{trackingLink}} |
| text body (optional) | Plain text version |
| required variables | orderNumber, name, trackingLink |

**Rules**

- Templates are immutable. A change creates a new version, so events already in the queue still render as intended.
- Each template belongs to one service, and only that service can add versions to it. Ids are namespaced by service.
- An event missing a required variable is rejected instead of sending an email with a blank.
- A preview endpoint lets a service send sample data and see the rendered email before using it.

**Engine:** Handlebars.java. It is logic-light (no arbitrary code execution) but supports `{{#if}}` and `{{#each}}`. Values are HTML-escaped by default; triple braces disable escaping and are for trusted content only. Thymeleaf and FreeMarker were rejected as too powerful for templates uploaded by other teams.

## Attachments

Attachments go through object storage, not Kafka. Kafka messages should stay small (the default limit is about 1 MB), and attachments can reach 10 MB. This is the claim check pattern.

1. The publishing service uploads the file to shared object storage.
2. The event carries only a reference: storage location, file name, content type and size.
3. This service streams the file down just before sending and attaches it.

**Guards**

- Check each file against the 10 MB per file cap and the total against the 17 MB per email cap. The company mail server rejects a message over 25 MB as transmitted. Base64 and line breaks inflate attachments by about 37 percent, so 17 MB of raw attachment bytes (17825792) stays under that limit. A larger raw total would go over it on the wire.
- Stream the download so several large emails at once do not exhaust memory.
- An S3 lifecycle rule deletes files after 30 days, matching retention.
- For files larger than the cap, publishers send a download link instead.

**Storage (confirmed):** Amazon S3. Publishers upload to one shared bucket with a prefix per service. The event carries bucket, key, file name, content type and size. This service reads through its IAM role, with no stored keys, and streams the download with the S3 SDK.

## Failures and retries

Failures split into three cases, each handled differently.

| Case | Examples | Handling |
| --- | --- | --- |
| Permanent failure | Bad address, rejected recipient, attachment too large | No retry. Mark failed with the reason and publish to the dead letter topic. |
| Temporary failure on one email | Timeout, dropped connection, "try again later" | Publish to the next retry topic. |
| Mail server down | Most sends failing in a row | Circuit breaker opens and pauses the listener. Events wait in the main topic. |

**Retry topics.** Kafka has no built-in delay, so there is one topic per delay: 30 seconds, 5 minutes, then 1 hour. A consumer on each topic waits until the delay has passed, then retries. After the last one fails, the event goes to the dead letter topic. When a delay expires, the event returns to the main topic that matches its priority, so a retried high priority email does not wait behind normal ones. A returned email joins the back of its main topic, which is accepted because the retry delay already exceeds the extra wait. The three retry topics are shared by both priorities. Delays are exponential, carry random jitter so failed emails do not retry in lockstep, and are configurable.

Retrying in place with a sleep is avoided because a sleeping consumer blocks everything behind it in the partition.

**Circuit breaker.** Resilience4j watches the failure rate. When it opens, Spring Kafka pauses the listener container. While open, a single test email is allowed through about every 30 seconds. If it succeeds, the breaker closes and consumers resume. The rule of thumb: failures specific to one email go to retry topics; failures across all emails pause everything.

**Dead letter topic.** For the team to inspect and replay. Publishers learn about failures through the status endpoints below.

## Failure classification

The consumer sorts every failure into one of three buckets, which decides what is retried.

| Failure | Bucket | Action |
| --- | --- | --- |
| SMTP reply code starting with 4 | Temporary | Retry topics |
| Connection error or timeout | Temporary | Retry topics |
| S3 download error | Temporary | Retry topics |
| SMTP reply code starting with 5 | Permanent | Mark failed, dead letter topic |
| Malformed address, rejected recipient | Permanent | Mark failed, dead letter topic |
| Attachment over the size cap | Permanent | Mark failed, dead letter topic |
| Unknown template, missing variables, bad event format | Permanent | Mark failed, dead letter topic |
| Mail server down or refusing every email | Systemic | Circuit breaker pauses the listener |

Edge cases: a 5xx reply that hits every email is a server problem and is treated as systemic. When a failure cannot be classified, retry a limited number of times, then dead letter it.

## Rate limiting and priority

The limits sit in the send step, right before the call to the mail server.

- **Global send rate:** a Resilience4j RateLimiter set to the mail server's per-second limit. Each instance has its own limiter, so divide the budget by the instance count. At most 3 or 4 instances are planned, so each gets an equal static slice: about 12 per second at 4 instances or about 16 at 3, with the 20 connections split the same way (5 each at 4 instances). A shared Redis limiter is not used. The cost is that capacity drops if an instance dies, and the config changes when instances are added. Within each instance, high priority consumers take limiter permits first and normal gets what is left.
- **Connections:** a bulkhead and a pooled SMTP connection set, capped at 20 connections in total across all instances.
- **Per-service fairness:** track sends per publishing service per minute. A service over its share is slowed, not dropped, for example by moving heavy senders to separate topics or partitions.
- **Priority:** two main topics, high and normal. High is for time-sensitive mail such as OTPs and password resets. It has its own consumers and first claim on the shared 50 per second limit, so it never waits behind bulk mail. Kafka reads each partition strictly in order, so the priorities cannot share one topic. Publishers write to the topic for their priority. The contract's priority field records which topic the event was written to.

**Mail server limits (confirmed):** 50 emails per second, no daily cap, and 25 MB per message as transmitted. At full speed that is about 4.3 million emails a day, so average load must stay well under 50 per second and spikes queue in Kafka. The limiter is set to 50 per second across all instances. The mail server allows 20 concurrent connections in total, which sets the SMTP pool size. The 25 MB limit is why the raw attachment cap is 17 MB: base64 and line breaks add about 37 percent.

## Status tracking and polling

Publishers poll the service for results; there are no callbacks and no status topic in the first version (a status topic can be added later for services that prefer it). Every email gets a row in a status table, written as pending when the event is consumed and updated to sent or failed.

| Endpoint | Purpose |
| --- | --- |
| Get status by event id | A publisher checks one email. |
| Get failures by service name | Time range, optional status filter, paginated. For publishers sweeping up anything that failed. |

**Notes**

- Sent means the mail server accepted the email, not that it reached the inbox. A bounce is not a dead letter. It arrives later, at the return-path mailbox, after acceptance. Bounce handling is a future feature: a later version could match the bounce to the stored Message-ID and set a bounced status.
- Rate limit both endpoints, and tell publishers to poll with backoff.
- The status table doubles as the audit trail of what was sent.

## Topics and database tables

**Kafka topics**

| Topic | Purpose |
| --- | --- |
| Main topic: normal | Normal priority events from all publishers. Also the default when priority is missing. |
| Main topic: high | Time-sensitive mail such as OTPs and password resets, with its own consumers and first claim on the rate limit. |
| Retry topics (3) | 30 seconds, 5 minutes, 1 hour delays. Shared by both priorities. Events return to the main topic matching their priority. |
| Dead letter topic | Events that failed permanently or exhausted retries. |

**Database tables**

| Table | Contents |
| --- | --- |
| templates | Template id, version, owning service, subject, HTML body, optional text body, required variables. Immutable once written. |
| send status | Event id, source service, correlation id, status (pending, sent, failed), message id, timestamp, failure reason. The message id is the RFC 5322 Message-ID (`<uuid@domain>`), stored at claim time and reused on every retry. It is null on rows from before that column existed. Indexed by event id and by service plus time. Rows expire after about 30 days. |

Kafka is already operated at the company, which is the main reason to use it here. RabbitMQ or SQS would also work; Kafka adds partition-based scaling and replay of retained events.

## Sending and SMTP

- **Library:** Simple Java Mail, which pools SMTP connections. Spring's plain JavaMailSender is not used: it opens and closes a connection for every send.
- **Pool size:** set from the mail server's limit of 20 concurrent connections in total, split across instances (5 instances get 4 each), and configurable. At 50 emails per second that is 2 to 3 per connection per second, so the rate limit is the bottleneck, not the connections. One connection carries many emails.
- **Liveness:** the pool checks a connection is alive before use and replaces dead ones, because the mail server closes idle connections.
- **Timeouts:** connect and read timeouts are always set, so a hung server cannot freeze consumer threads.
- **No batching:** each email is sent on its own with its own result, so retries and status stay per message.
- **From address:** there is no allow-list. Publishers may set any from address. A mail server that rejects one does so as a normal permanent SMTP failure.
- **Message-ID:** this service generates `<uuid@domain>` and stores it on the status row before the first send. Simple Java Mail is told to keep that value (`fixingMessageId`). A retry of the same row sends the same header.
- **Rate:** 50 emails per second in total across all instances.

## REST API

Paths are proposed; the coding agent may adjust them consistently.

| Method and path | Purpose | Authorization |
| --- | --- | --- |
| POST /templates/{templateId}/versions | Register a new immutable template version | Caller must be the owning service. The first registration claims the template id for that service. |
| GET /templates/{templateId}/versions/{version} | Read a template | Owning service only |
| POST /templates/{templateId}/versions/{version}/preview | Render with sample data and return the email | Owning service only |
| GET /emails/{eventId}/status | Status of one email | Caller must be the event's source service |
| GET /emails/failures | Failures by service, with from, to, status filter and pagination | Caller can only query its own service |

Both status endpoints are rate limited. Publishers are told to poll with backoff.

## Security and deployment

- **Hosting:** the service runs on AWS and reads S3 through its IAM role, with no stored keys.
- **API access:** the REST API uses AWS IAM (SigV4) at Amazon API Gateway. There is no identity provider. A publisher signs with its own role. The gateway allows the call only when that role may `execute-api:Invoke`. The integration adds `x-email-caller-arn` (`$context.identity.userArn`, the STS assumed-role ARN) and `x-email-gateway-secret`. The service, in mode `gateway-iam`, trusts the ARN only when the secret matches, because the mapping docs do not promise that `overwrite` removes a header the client sent. The internal load balancer accepts traffic only from the VPC link. `jwt` mode remains for a laptop and the tests.
- **Authorization:** the gateway proves which role called. The service maps that role (account and role name; the IAM path is ignored) to a service name and enforces ownership, as in the table above. A service sees only its own templates and statuses.
- **Kafka access:** events do not pass through the gateway. Kafka is Amazon MSK, reached over the private network with security group rules. Authentication is IAM through the task role. No Kafka password is stored. Who creates the topics and grants publisher write permission, including write on the high priority topic, is still open. Each publisher may write only to the input topics. Publishers are assumed to be able to reach Kafka and S3 directly. This service does not proxy those calls.
- **Content safety:** sanitize HTML for every publisher in full content mode with the OWASP Java HTML Sanitizer (it strips scripts and event handlers and keeps normal formatting), validate input, cap sizes, and HTML-escape template values by default.
- **Privacy:** never log email bodies or full recipient lists.

## Observability

**Logging.** SLF4J with Logback, as structured JSON. At the start of handling each event, put eventId, sourceService, correlationId and templateId into the MDC, so every line carries them. Log each state change: received, validated, rendered, sent, failed, retried, dead lettered. Failures include the reason and the SMTP reply code. Recipient addresses are masked.

**Metrics.** Micrometer and Actuator, exposed to Prometheus and Grafana or the company's equivalent, tagged by source service:

- Consumer lag on the main and high priority topics
- Send rate and send latency
- Failure rate, split into temporary and permanent
- Retry topic depth and dead letter topic count
- Circuit breaker state

**Alerts.** Lag growing for more than a few minutes, circuit breaker open, failure rate above a set percentage, and any event reaching the dead letter topic. Alarms go through CloudWatch to an SNS topic, which forwards to a Microsoft Teams channel. The service itself only publishes alerts to one SNS topic, whose name is set in configuration. How the topic reaches Teams (AWS Chatbot or a webhook) is AWS-side setup and can change without touching the code. This path does not use the company mail server, so alerts still arrive when the mail server is down. Thresholds are set after real traffic is seen.

**Tracing.** Micrometer Tracing with the OpenTelemetry bridge. The trace context travels in Kafka message headers, with observation enabled on Kafka listeners. Render, S3 download and SMTP send are child spans. Spans export to Jaeger or Tempo. A publisher's trace continues into this service only if the publisher also has tracing on.

**Retention.** 30 days for events, status rows and traces. Kafka retention is set to 30 days so events can be replayed.

## Kafka partitioning

Partitions cap parallelism: within a consumer group, each partition is read by one instance at a time. Required partitions are target throughput divided by one instance's speed, plus headroom. One instance is estimated at 10 to 30 emails per second, and the mail server caps the whole system at 50 per second, so a few instances suffice.

- **Main topic:** for the normal topic, start with 12 partitions, up to 24 if growth is expected. Partitions can be added later but never removed, and adding them reshuffles keys, which is harmless here because email order does not matter.
- **High priority topic:** fewer partitions, since volume is lower.
- **Retry and dead letter topics:** a small number of partitions each.
- The partition count should be at least the number of consumer threads planned.

## Testing

Develop test first. Testcontainers provides a real Kafka, and GreenMail provides a fake SMTP server. A fake mail server that can be told to fail on demand covers retries and the circuit breaker.

- First test: a duplicate event results in exactly one email.
- Failure tests: each row of the classification table ends in the right action.
- Retry tests: delays, jitter, and the dead letter topic after the last retry.
- Circuit breaker tests: the listener pauses when the server fails everything, then resumes after a successful test email.
- Template tests: missing variables rejected, versions immutable, owner-only registration.

## Build order

Build in thin slices, each working end to end before the next.

1. **Tracer bullet:** one topic, one publisher sending full content, consume and send with Simple Java Mail, dedupe on event id, status row.
2. **Failure handling:** classification, retry topics with backoff and jitter, dead letter topic.
3. **Protection:** rate limiter at 50 per second, circuit breaker with listener pause, connection pool sized to the server.
4. **Status polling:** the two endpoints and the 30 day expiry.
5. **Attachments:** S3 download, streaming, size checks.
6. **Templates:** registry API, versioning, Handlebars rendering, preview endpoint.
7. **Observability:** metrics, alerts, structured logs, tracing.
8. **High priority topic (own consumers, first claim on the rate limit) and per-service limits,** once real traffic shows they are needed.

## Limits and defaults

| Setting | Value |
| --- | --- |
| Send rate | 50 emails per second in total, split equally across instances |
| SMTP connections | 20 in total, split equally across instances |
| Instances | Fixed at 3 or 4, no autoscaling |
| Email body | At most 500 KB, measured in bytes |
| Attachment | At most 10 MB per file and 17 MB per email (17825792 bytes). The mail server rejects a message over 25 MB as transmitted |
| Recipients | At most 50 per email, counting to, cc and bcc together |
| Retention | 30 days for events, status rows and traces |
| Retry delays | 30 seconds, 5 minutes, 1 hour, with jitter |
| Default from address | notification@companyname.com (placeholder domain) |
| HTML sanitizing | Every full content body, for every publisher |
| Priority | high or normal. Missing means normal. |

## Event JSON schema

This is the exact shape of the Kafka message value. The coding agent validates incoming events against it, and publishers build against it. A failed validation is a permanent failure.

The service loads this schema from [`src/main/resources/schemas/email-event.schema.json`](../src/main/resources/schemas/email-event.schema.json). That file is the copy used at startup. Keep it identical to the schema below.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "EmailEvent",
  "type": "object",
  "additionalProperties": false,
  "required": ["eventId", "sourceService", "schemaVersion", "to"],
  "properties": {
    "eventId": { "type": "string", "minLength": 1, "maxLength": 128 },
    "sourceService": { "type": "string", "minLength": 1, "maxLength": 64 },
    "schemaVersion": { "type": "integer", "minimum": 1 },
    "correlationId": { "type": "string", "maxLength": 128 },
    "priority": { "enum": ["high", "normal"], "default": "normal" },
    "from": { "type": "string", "format": "email" },
    "to": { "type": "array", "minItems": 1, "maxItems": 50, "items": { "type": "string", "format": "email" } },
    "cc": { "type": "array", "maxItems": 50, "items": { "type": "string", "format": "email" } },
    "bcc": { "type": "array", "maxItems": 50, "items": { "type": "string", "format": "email" } },
    "templateId": { "type": "string", "minLength": 1 },
    "templateVersion": { "type": "integer", "minimum": 1 },
    "data": { "type": "object" },
    "subject": { "type": "string", "minLength": 1 },
    "bodyHtml": { "type": "string", "minLength": 1 },
    "bodyText": { "type": "string" },
    "attachments": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["bucket", "key", "fileName"],
        "properties": {
          "bucket": { "type": "string" },
          "key": { "type": "string" },
          "fileName": { "type": "string" },
          "contentType": { "type": "string" },
          "sizeBytes": { "type": "integer", "minimum": 0, "maximum": 10485760 }
        }
      }
    }
  },
  "oneOf": [
    {
      "required": ["templateId", "templateVersion", "data"],
      "not": { "anyOf": [{ "required": ["subject"] }, { "required": ["bodyHtml"] }] }
    },
    {
      "required": ["subject", "bodyHtml"],
      "not": { "anyOf": [{ "required": ["templateId"] }, { "required": ["templateVersion"] }, { "required": ["data"] }] }
    }
  ]
}
```

**Rules the schema cannot express, enforced in code**

- The total of to, cc and bcc is at most 50.
- bodyHtml is at most 500 KB in bytes, and the total attachment size is at most 17 MB (17825792 bytes). The sizeBytes value is checked against the real file size. The 17 MB cap keeps the base64 expansion under the mail server's 25 MB limit.
- A missing priority means normal. Only publishers granted write permission on the high topic can publish there, so Kafka access control keeps publishers from exceeding their allowed level.
- The Kafka message key is the eventId. Trace context travels in Kafka headers, not in the body.
- Template mode needs every variable the template declares, or the event fails permanently.

**Example, template mode**

```json
{
  "eventId": "7d1c2f0e-4a1b-4c55-9d3e-0b6f2a9e1c11",
  "sourceService": "order-service",
  "schemaVersion": 1,
  "correlationId": "order-1042",
  "priority": "normal",
  "to": ["ganesh@example.com"],
  "templateId": "order-shipped",
  "templateVersion": 1,
  "data": { "orderNumber": "1042", "name": "Ganesh", "trackingLink": "https://example.com/track/1042" }
}
```

## Deployment on AWS

- **Runtime:** a Docker image stored in ECR, run as an ECS service on Fargate. The task count is fixed at 3 or 4, with no autoscaling, because the rate limit and connection pool slices are divided by a fixed instance count that lives in configuration.
- **Task role:** an IAM role that lets the service read S3 and, if IAM authentication is chosen, connect to MSK. No keys are stored.
- **Network:** tasks run in private subnets. Security groups allow traffic to MSK, the mail server, the database and the internal load balancer. Amazon API Gateway reaches the service through a private link to the internal load balancer, so the gateway is the only way in.
- **Database:** RDS Postgres for templates and the send status table.
- **Secrets:** the mail server password lives in Secrets Manager.
- **Logs and alerts:** logs go to CloudWatch. Alarms go through CloudWatch to SNS, which posts to a Microsoft Teams channel.
- **Infrastructure as code:** Terraform defines all of the above, so the setup is repeatable.
- **Kafka topics:** created by the platform team: the normal and high main topics, three retry topics, and the dead letter topic.

## Code documentation standard

The code must be readable by someone new to this project and, possibly, new to Kafka, Resilience4j or Spring. Every piece of code is commented to that standard.

- Every class, method and non-trivial block has a comment saying what it does and why it exists, not only what the next line does.
- Every REST endpoint is commented with its purpose, inputs, outputs, error cases and who may call it.
- Every Kafka topic constant and configuration property is commented with its purpose, units and default value. For topics, say who produces to it and who consumes from it.
- Every concept is explained in plain words where it is first used, and short reminders where it matters later. Concepts to cover include: idempotency and the dedupe key, the claim check pattern for attachments, consumer groups and partitions, offset commits, retry topics with backoff and jitter, the dead letter topic, the circuit breaker, the token bucket rate limiter, connection pooling, MDC logging context, trace context in Kafka headers, template versioning and immutability, HTML escaping and sanitizing, and the meaning of SMTP 4xx and 5xx replies.
- Tests are commented with the scenario they cover and the expected outcome.
- Comments are kept in step with the code, so they never describe behavior that has changed.

## Open items and next steps

- [x] MSK authentication is IAM through the task role. No Kafka password is stored.
- [ ] Who creates the topics and grants publisher write permission, including permission to write to the high priority topic, is still open. Publishers are assumed to be able to reach Kafka and S3 directly.
- [x] API authentication is IAM SigV4 at Amazon API Gateway. There is no identity provider. The service maps the caller's role to a service name. The private path is the VPC link to the internal load balancer.
- [x] From addresses are not restricted. Publishers may set any from address. The service does not keep an allow-list.
- [ ] Replace the placeholder domain in notification@companyname.com with the real company domain.
- [ ] Share the event JSON schema with publishing teams.
- [ ] Bounce handling. A bounce is not a dead letter. It arrives later at the return-path mailbox, after the mail server has already accepted the message. A future version could match the bounce to the stored Message-ID and set a BOUNCED status.
