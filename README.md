# Email service

## What this service does

Other services publish an email event to Kafka. This service validates it, sends it through the company mail server, and records whether the send worked. Publishers own consent, unsubscribes, and who should receive the mail. This service does not look up users or check preferences.

It sends two kinds of mail. Full content is a finished subject and HTML body. Template mail names a registered template version and supplies the values to fill in. Either kind can carry attachments by reference (the file lives in S3) and can be normal or high priority. High priority is a separate topic for time-sensitive mail such as one-time passwords.

Around that send path the service deduplicates on the event id, retries temporary failures, parks permanent failures on a dead letter topic, limits how fast each instance talks to the mail server, serves high mail first, slows a publisher that is crowding out others, and opens a circuit breaker when the mail server itself is failing. A small REST API registers templates and reports status. Logs, metrics, alerts, and traces record what happened.

The design is in [docs/design.md](docs/design.md). Ideas that are easy to meet for the first time (idempotency, claim checks, consumer groups, the breaker, and the rest) are explained in [docs/concepts.md](docs/concepts.md).

## What this service does not do

- It does not decide who may be emailed, and it does not store a user directory.
- It does not confirm that a message reached an inbox. `SENT` means the mail server accepted it. Bounces, if the mail server reports them, arrive later and are not applied here.
- It does not call publishers back, and it does not publish a status topic. Publishers poll.
- It does not host the files it attaches. Publishers upload to S3 first. The event carries a reference.
- It does not choose the latest template version. The event names the version.
- It does not share one rate limit across instances. Each process has a fixed share of the mail server's 50 emails per second and 20 connections. There is no autoscaling: the task count is 3 or 4, and that count is configuration.

## Architecture

```mermaid
flowchart TD
  pub[Publishing service]
  pub -->|JSON event| normal[email.events.normal]
  pub -->|JSON event, priority high| high[email.events.high]
  pub -->|file bytes under sourceService/| s3[(S3)]
  pub -->|SigV4 via API Gateway; dev JWT locally| api[Templates and status API]

  normal --> nlis[Consumer group prefix-normal]
  high --> hlis[Consumer group prefix-high]
  nlis --> proc[Validate, claim, render, fetch, send]
  hlis --> proc

  proc --> db[(Postgres: send_status and templates)]
  proc --> s3
  proc --> gate[Permit gate and rate limiter]
  gate --> pool[Bulkhead and SMTP pool]
  pool --> mail[Mailpit or the company mail server]

  proc -->|temporary failure| r30[email.retry.30s]
  proc -->|fails again| r5[email.retry.5m]
  proc -->|fails again| r1[email.retry.1h]
  proc -->|over fairness share| r30
  proc -->|permanent, or retries used up| dlt[email.dlt]
  r30 --> rlis[Consumer group prefix-retry]
  r5 --> rlis
  r1 --> rlis
  rlis -->|after the delay, back to that priority's topic| normal
  rlis --> high

  proc --> logs[Structured logs]
  proc --> prom[Prometheus on port 8081]
  prom --> graf[Grafana]
  proc --> jaeger[Jaeger]
  proc --> sns[SNS alerts]
```

One event moves through [`EmailEventProcessor`](src/main/java/com/company/emailservice/consumer/EmailEventProcessor.java):

1. Validate the JSON against `src/main/resources/schemas/email-event.schema.json`, then the rules the schema cannot express, and sanitize HTML when the body is full content.
2. If the event is sendable, check per-service fairness. Over the share, park it on `email.retry.30s` and commit. No permit is taken.
3. Take a send permit, high mail first. An open circuit breaker, or no permit within a second, leaves the offset uncommitted. No status row is written.
4. Insert a `PENDING` row keyed by the event id, and store a Message-ID generated here on that same insert. A row that is already `SENT` or `FAILED` stops here. A `PENDING` row is continued and keeps the stored Message-ID. Nothing is rendered and nothing is downloaded when the row is already finished.
5. In template mode, load that version and render it. Full content skips this step.
6. Stream each attachment from S3 into a temp file.
7. Send through the bulkhead and the SMTP pool. The message carries the Message-ID stored on the row. Delete the temp files either way.
8. Mark the row `SENT` only after the mail server accepts the message, then commit the Kafka offset.

A validation or template failure is `FAILED` and is published to `email.dlt`. No mail is sent. The offset is committed only after that publish is acknowledged and the row is updated.

## Code walkthrough

Six short recordings of the source, in the order one email event moves through the code. Each frame is the file as it is in this repository, with the lines under discussion marked. Rebuild them with [scripts/walkthrough/README.md](scripts/walkthrough/README.md).

### One event, end to end

![One event through EmailEventProcessor](docs/walkthrough/01-one-event.gif)

Validate, then fairness, a permit, the claim, render or sanitize, attachments, send, and only then mark the row SENT and commit the offset. The flow is [`EmailEventProcessor`](src/main/java/com/company/emailservice/consumer/EmailEventProcessor.java).

### The PENDING claim

![The PENDING claim and the stored Message-ID](docs/walkthrough/02-dedupe.gif)

One insert wins per event id. A later delivery reuses the Message-ID stored on that row. [`Claim`](src/main/java/com/company/emailservice/status/Claim.java), [`SendStatusRepository`](src/main/java/com/company/emailservice/status/SendStatusRepository.java), and [`MessageIds`](src/main/java/com/company/emailservice/status/MessageIds.java).

### Failures, retries, and the dead letter topic

![Failure classification, retry topics, and the dead letter topic](docs/walkthrough/03-failures.gif)

A 4xx waits on the retry topics. A 5xx or a validation failure goes to `email.dlt`. A database or Kafka failure is not dead-lettered. [`EmailEventProcessor`](src/main/java/com/company/emailservice/consumer/EmailEventProcessor.java), [`FailureClassifier`](src/main/java/com/company/emailservice/failure/FailureClassifier.java), [`RetrySchedule`](src/main/java/com/company/emailservice/failure/RetrySchedule.java), and [`RetryListener`](src/main/java/com/company/emailservice/failure/RetryListener.java).

### Permits, the breaker, and fairness

![Permit gate, rate limiter, bulkhead, circuit breaker, and fairness](docs/walkthrough/04-protection.gif)

High mail takes the next permit. The bulkhead and the SMTP pool share one connection cap. An open breaker pauses both main listeners. Over a publisher's share, the event is deferred, not failed. [`ProtectedSend`](src/main/java/com/company/emailservice/send/ProtectedSend.java), [`PriorityPermitGate`](src/main/java/com/company/emailservice/send/PriorityPermitGate.java), [`MailerConfig`](src/main/java/com/company/emailservice/config/MailerConfig.java), and [`ServiceFairness`](src/main/java/com/company/emailservice/send/ServiceFairness.java).

### Template versions

![Immutable template versions, rendering, escaping, and sanitizing](docs/walkthrough/05-templates.gif)

A version is inserted, never updated. The owner row is locked so two registrations cannot take the same number. `{{name}}` is escaped, and the sanitizer is a separate step. [`TemplateRepository`](src/main/java/com/company/emailservice/template/TemplateRepository.java), [`TemplateRenderer`](src/main/java/com/company/emailservice/template/TemplateRenderer.java), [`TemplateEngine`](src/main/java/com/company/emailservice/template/TemplateEngine.java), and [`HtmlBodySanitizer`](src/main/java/com/company/emailservice/event/HtmlBodySanitizer.java).

### Attachments and the status API

![Attachment claim checks and status API authentication](docs/walkthrough/06-attachments-status.gif)

The event carries an S3 reference, and the key has to stay under the publisher's prefix. Callers see only their own rows, with a dev JWT or the API Gateway headers. [`AttachmentStore`](src/main/java/com/company/emailservice/attachment/AttachmentStore.java), [`StatusController`](src/main/java/com/company/emailservice/api/StatusController.java), [`PollRateLimiter`](src/main/java/com/company/emailservice/api/PollRateLimiter.java), [`GatewayIamFilter`](src/main/java/com/company/emailservice/config/GatewayIamFilter.java), and [`ApiSecurityConfig`](src/main/java/com/company/emailservice/config/ApiSecurityConfig.java).

## Quick start

Prerequisites: Java 21, Docker with Compose, and Python 3 (the publish and token scripts use it). The Maven wrapper is in the repo (`./mvnw`), so a separate Maven install is optional.

From the repo root.

### Start the dependencies

```bash
docker compose up -d --wait
```

Wait until that command returns. It blocks until every container is healthy. `kafka-init` creates the six topics and then stays running so Compose can report it healthy. If a health check is slow the first time images are pulled, give it a few minutes, or run `docker compose up -d --wait --wait-timeout 180`.

### Run the app

In a second terminal, from the repo root:

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

Wait until the log says `Started EmailServiceApplication`. The `local` profile points at the compose ports, turns on readable logs, samples every trace, and installs a dev signing key for the API. Do not use that profile in production.

Leave the app running. The commands below go in a third terminal, from the repo root. The consumer is asynchronous. If a check is empty, wait a couple of seconds and run it again.

### Send a full-content email

```bash
scripts/publish samples/full-content-valid.json
curl -s localhost:8025/api/v1/messages
```

`scripts/publish` uses the event id as the Kafka key and publishes to `email.events.normal` unless you pass a topic. Mailpit is the local mail server. The message list should include subject `Your order has shipped`, from `notification@companyname.com` to `ganesh@example.com`. The same inbox is at http://localhost:8025.

### Register a template and send it

```bash
scripts/register-template order-service order-shipped samples/order-shipped.template.json
scripts/publish samples/template-order-shipped.json
curl -s localhost:8025/api/v1/messages
```

The register call prints `HTTP 201`. The server assigns version 1. Mailpit gains a message whose subject is `Your order number 1042 has shipped`.

### Upload an attachment and send it

```bash
scripts/upload-attachment order-service samples/receipt.txt receipt.txt
scripts/upload-attachment order-service samples/dot.png dot.png
scripts/publish samples/with-attachment.json
curl -s localhost:8025/api/v1/messages
```

The upload prints `uploaded s3://email-attachments/order-service/...`. The Mailpit message `Your receipt` has `receipt.txt` and `dot.png`. Open the message in the Mailpit UI to see the parts. The event omits `sizeBytes` so any small file matches. A declared size that does not match the object fails permanently.

### Send a high-priority email

```bash
scripts/publish samples/high-otp.json email.events.high
curl -s localhost:8025/api/v1/messages
```

The subject is `Your sign-in code`. The JSON says `"priority": "high"`, and the topic has to match. Publishing that file to the normal topic is a permanent failure.

### Read the status API

`scripts/mint-token` prints a one-hour dev JWT. The claim `service_name` is the caller. A caller sees only its own rows.

```bash
ORDER=$(scripts/mint-token order-service)
curl -sS -H "Authorization: Bearer $ORDER" \
  http://localhost:8080/emails/sample-full-content-1/status
curl -sS -H "Authorization: Bearer $ORDER" \
  http://localhost:8080/emails/7d1c2f0e-4a1b-4c55-9d3e-0b6f2a9e1c11/status
curl -sS -H "Authorization: Bearer $ORDER" \
  http://localhost:8080/emails/sample-attachment-1/status
curl -sS -H "Authorization: Bearer $(scripts/mint-token auth-service)" \
  http://localhost:8080/emails/sample-high-otp-1/status
curl -sS -H "Authorization: Bearer $ORDER" \
  "http://localhost:8080/emails/failures?from=2026-12-16T00:00:00Z&to=2026-12-18T00:00:00Z"
curl -sS http://localhost:8080/actuator/health
```

Each status document has `"status":"SENT"`. `failureReason` is null. Change `from` and `to` if they do not cover today. They are inclusive ISO-8601 instants, and `to - from` may be at most 7 days. The failures call defaults to `FAILED`, so an empty page is expected when every sample succeeded. Health is `{"status":"UP"}` with no token.

A token for `billing-service` asked for `sample-full-content-1` is 404, the same body as an unknown id. A call with no token is 401.

### Open the dashboard and a trace

Grafana is http://localhost:3000 (admin/admin; anonymous viewers can open the provisioned dashboard). Prometheus is http://localhost:9090. Jaeger is http://localhost:16686.

```bash
curl -s http://localhost:3000/api/dashboards/uid/email-service
curl -sG http://localhost:9090/api/v1/query --data-urlencode 'query=email_send_total'
curl -sG http://localhost:16686/api/v3/traces \
  --data-urlencode 'query.serviceName=email-service' \
  --data-urlencode 'query.startTimeMin=2026-01-01T00:00:00Z' \
  --data-urlencode 'query.startTimeMax=2027-01-01T00:00:00Z' \
  --data-urlencode 'query.searchDepth=20'
```

The dashboard document's title is `Email service` and its uid is `email-service`. Prometheus returns a sample for `email_send_total` once a scrape has run (the scrape interval is short; if the result is empty, wait 15 seconds). The Jaeger document lists traces for service `email-service`. The consumer span is named `<topic> receive` (for example `email.events.normal receive`). Render, S3, and SMTP are child spans `email.render`, `email.s3`, and `email.smtp`. Jaeger 2 serves this API at `/api/v3`, not the older `/api/traces` path.

### Stop

Stop the app with Ctrl-C in the terminal that is running it, then:

```bash
docker compose down -v
```

`-v` removes the Postgres volume, so the next start is empty.

### Ports

| Service | Address | What it is for |
| --- | --- | --- |
| App API | http://localhost:8080 | status, templates, and `/actuator/health`. Prometheus on this port is refused |
| App metrics | http://localhost:8081 | `/actuator/prometheus`. Not routed by the API load balancer |
| Kafka | `localhost:9092` | the app and `scripts/publish` |
| Postgres | `localhost:5432` | database `emailservice`, user and password `emailservice` |
| Mailpit | SMTP `localhost:1025`, web http://localhost:8025 | the local mail server |
| LocalStack | http://localhost:4566 | S3, SNS, and SQS. Image `localstack/localstack:4.14.0`. Later images exit unless `LOCALSTACK_AUTH_TOKEN` is set |
| Jaeger | http://localhost:16686 | traces. OTLP HTTP is `localhost:4318` |
| Prometheus | http://localhost:9090 | scrapes the app on host port 8081 |
| Grafana | http://localhost:3000 | user `admin`, password `admin` |

These passwords are for the local stack only. Production reads the mail password from Secrets Manager and does not store keys for S3.

Topic partition counts on the local broker: `email.events.normal` 12, `email.events.high` 3, each retry topic 3, `email.dlt` 3. Retention is 30 days.

## Event contract

Each event is one Kafka message. The key is the event id. The value is JSON, validated against [`src/main/resources/schemas/email-event.schema.json`](src/main/resources/schemas/email-event.schema.json). A failed validation is permanent.

| Field | Required | Notes |
| --- | --- | --- |
| `eventId` | yes | Unique per event. Also the dedupe key. 1 to 128 characters. |
| `sourceService` | yes | Publishing service. Used for fairness, attachments, and status queries. 1 to 64 characters. |
| `schemaVersion` | yes | Integer, at least 1. |
| `correlationId` | no | Publisher's own reference, such as an order id. Stored and returned with status. |
| `priority` | no | `high` or `normal`. Missing means normal. Must match the topic. |
| `to`, `cc`, `bcc` | `to` required | Email addresses. At most 50 recipients across the three lists. |
| `from` | no | Sender. Defaults to `notification@companyname.com`. |
| content | yes | One of the two modes below. Not both. |
| `attachments` | no | References, not file bytes. See [Attachments](#attachments). |

Template mode requires `templateId`, `templateVersion`, and `data`, and must not include `subject` or `bodyHtml`. Full content requires `subject` and `bodyHtml`, and must not include the template fields. `bodyText` is optional full-content plain text.

Rules the schema cannot express, enforced in code:

- `bodyHtml` is at most 500 KB, measured as 512000 bytes (`500 * 1024`).
- Declared attachment sizes add up to at most 17 MB (17825792 bytes), and each file to at most 10 MB. The download checks the real object size again. The mail server rejects a message over 25 MB as transmitted, and base64 plus line breaks inflate attachments by about 37 percent, so the raw cap is 17 MB.
- Trace context travels in Kafka headers, not in the body.

Sample files live in `samples/`. `samples/invalid-missing-to.json` is a permanent failure: a `FAILED` row, no mail, and a record on `email.dlt`.

## Processing flow

The listener calls [`EmailEventProcessor`](src/main/java/com/company/emailservice/consumer/EmailEventProcessor.java). The steps in [Architecture](#architecture) are the order in the code. Two details are easy to miss.

The permit is taken before the status row, the render, and the S3 download. A refusal then has nothing to roll back. The design lists the permit inside the send step. The code checks earlier so a delay does not write a row. The bulkhead and the circuit breaker still wrap the SMTP call itself. A template or S3 failure after the permit was taken has spent that permit. It does not open the breaker.

The event id is the idempotency key. [`SendStatusRepository`](src/main/java/com/company/emailservice/status/SendStatusRepository.java) inserts `PENDING`. The database allows one row per id.

- `SENT` or `FAILED`: send nothing.
- `PENDING`: a previous attempt did not finish. Try again.
- No usable id: publish to the dead letter topic, commit, and write no row, so the partition is not stuck.

You will not get a second email after a success or a permanent failure has been saved. You can still get two if the process dies after the mail server has accepted the message and before the `SENT` update is saved, or if the SMTP connection drops after the message body and before the 250 reply. SMTP and the database cannot commit as one action. The service is at-least-once.

A Message-ID is a header on the email, shaped like `<random-uuid@domain>`. The service generates it, stores it on the status row when the row is claimed, and puts that same header on every send attempt of the event. A mailbox that deduplicates on Message-ID (Gmail often does) hides the second copy. A server that ignores or rewrites the header does not. See [docs/concepts.md](docs/concepts.md#at-least-once-delivery).

Kafka offsets are committed by hand, and only after the status row is durable and any retry or dead-letter publish has been acknowledged. A database outage or a failed publish does not commit and does not dead-letter the event. The error handler waits and Kafka delivers it again.

Logs never include the body, the recipient list, the template data, or attachment bytes. An address that has to appear is masked (`g***@example.com`).

## Failures and retries

SMTP reply codes have three digits. A code starting with 4 means the server refused the message for now (the mailbox is busy, or it asked us to come back later). A code starting with 5 means the server rejected the message and will reject the same message again (no such recipient, or a policy refusal). Connection failures and timeouts are treated like a 4xx: the message never reached a decision. How the classifier walks the exception chain is in [docs/concepts.md](docs/concepts.md#smtp-4xx-and-5xx-replies).

| Failure | What happens |
| --- | --- |
| SMTP 4xx, connection error, timeout | Next retry topic |
| S3 error, including a missing key or `AccessDenied` | Next retry topic. Does not open the breaker. The publisher may upload after the event is on the topic |
| SMTP 5xx, rejected recipient, bad address | `FAILED` and `email.dlt` |
| Validation, unknown template, missing variable, bad attachment reference, oversize attachment | `FAILED` and `email.dlt` |
| Could not classify | Same retry topics, at most `max-unknown-attempts` (default 3), then the dead letter topic |
| Mail server failing across sends | Circuit breaker pauses both main listeners. Events wait on the main topic |
| Database or Kafka publish failure | Offset not committed. Not a dead letter |
| No permit, or the breaker refuses the call | Offset not committed. Not a failure |

```mermaid
flowchart LR
  main["email.events.normal or email.events.high"]
  r30[email.retry.30s]
  r5[email.retry.5m]
  r1[email.retry.1h]
  dlt[email.dlt]
  main -->|"temporary, or unknown under the cap"| r30
  r30 -->|"after the delay, back to the priority's main topic"| main
  main -->|"fails again"| r5
  r5 --> main
  main -->|"fails again"| r1
  r1 --> main
  main -->|"permanent, or retries used up"| dlt
```

Kafka has no delay, so each wait is its own topic. The retry consumer does not sleep. It pauses only that partition until `email-due-at`, then republishes the original JSON to the main topic that matches the event's priority. Jitter spreads each delay by ±20% so a burst of failures does not retry together. The delays and the jitter ratio are configuration, so tests use short delays.

Headers on a retry or dead-letter record:

| Header | Meaning |
| --- | --- |
| `email-attempt` | Retry-topic publishes already done. `1` on the first retry topic. `3` on a dead letter after all three. `0` when the first failure was permanent. |
| `email-due-at` | Epoch millis when the retry consumer may republish. Retry topics only. |
| `email-failure-reason` | Why it failed. Addresses are masked. |
| `email-failure-bucket` | `TEMPORARY`, `PERMANENT`, or `UNKNOWN`. |
| `email-failure-kind` | Which row matched, such as `SMTP_4XX` or `REJECTED_RECIPIENT`. |
| `email-smtp-reply` | The SMTP reply code, omitted when there was none. |
| `email-original-topic` | The main topic the publisher used. |
| `email-dead-lettered-at` | Epoch millis. Dead letter topic only. |
| `email-deferral` | `fairness` when the event was slowed, not failed. The attempt does not increase. |

```bash
scripts/read-topic email.retry.30s
scripts/read-topic email.dlt
```

A crash after the broker has the retry or dead-letter record and before the offset commit can publish a second copy. That is visible. Replay from the dead letter topic is a new publish of the same value to the main topic.

Retry settings live under `email-service.retry` in `application.yml`. Defaults: `delay-30s` 30 seconds, `delay-5m` 5 minutes, `delay-1h` 1 hour, `jitter-ratio` 0.2, `max-unknown-attempts` 3.

Each send failure carries `circuitBreakerSignal`. The breaker counts only the failures that raise it. One bad address does not. When the mail server is failing every send, both main listeners pause and later events stay on the main topic.

### Watch the breaker locally

Stop Mailpit, then publish several events with new event ids (five is enough; the third systemic failure opens the breaker and later ones stay on the topic):

```bash
docker compose stop mailpit
scripts/publish samples/full-content-valid.json
```

Change `eventId` in a copy of the file before each publish. Reusing `sample-full-content-1` after a success does not send again. The log shows `circuit breaker CLOSED_TO_OPEN` and `pausing the normal and high listeners`. Lag on the normal group is the events still waiting:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group email-service-normal
```

Start Mailpit. Within about 30 seconds the log shows the breaker leaving OPEN, the listeners resuming, and the waiting mail arriving. Events that were already attempted can arrive via `email.retry.30s`. Each event ends as one Mailpit message and a `SENT` row.

```bash
docker compose start mailpit
curl -s localhost:8025/api/v1/messages
```

## Protection

The mail server allows 50 emails per second and 20 SMTP connections, for the whole service. The task count is fixed at 3 or 4, with no autoscaling, so each process takes a static share: `total / instances`, rounded down.

| Instances | Emails per second | SMTP connections |
| --- | --- | --- |
| 4 | 12 | 5 |
| 3 | 16 | 6 |

There is no shared limiter. If an instance dies, its share sits unused until the instance count in configuration changes. Set `email-service.capacity.rate-per-second` or `email-service.capacity.connections` to override one number. Startup logs both the derived share and the effective one.

The normal, high, and retry listeners use different consumer groups, `{prefix}-normal`, `{prefix}-high`, and `{prefix}-retry`. The prefix (`email-service.consumer-group-prefix`, default `email-service`) is the only group setting.

### Rate limiter

Just before the claim, the send takes one permit. Resilience4j refills a fixed count at the start of each second and does not save unused permits. A classic token bucket would add permits steadily and allow a saved burst. This is that idea with a stricter refill: at most `rate` sends begin in any one second. A caller waits up to `email-service.protection.permit-timeout` (default 1 second). If no permit arrives, the event is left uncommitted. That is not a send failure. High priority takes the next permit ahead of normal when both are waiting. See [Priority and fairness](#priority-and-fairness) and [docs/concepts.md](docs/concepts.md#the-token-bucket-and-resilience4js-rate-limiter).

A bulkhead caps concurrent SMTP calls at the pool size, for both priorities together, and the Simple Java Mail pool uses that same number. Listener concurrency (`email-service.protection.listener-concurrency`, default 1) is how many threads read `email.events.normal`. `email-service.protection.high-listener-concurrency` (default 1) is the same for `email.events.high`. Keep each at or below that topic's partition count (12 normal and 3 high locally). Extra threads still share the one pool.

### Circuit breaker

```mermaid
stateDiagram-v2
  Closed --> Open: systemic failures reach the threshold
  Open --> HalfOpen: open wait elapses
  HalfOpen --> Closed: the one test email is accepted
  HalfOpen --> Open: the test email fails
```

Closed is normal sending. Open means calls are refused before SMTP and both main listeners are paused. Half-open lets one test email through (default every 30 seconds, `open-wait`). The window is the last 10 calls. The breaker will not open before 3 calls. Three systemic failures in a row are a 100 percent failure rate, above the 50 percent threshold, so the breaker opens on the third. Those three were real attempts: a generic 5xx is dead-lettered, a connection error goes to a retry topic. Replay the dead-lettered ones from `email.dlt` after the server recovers.

`/actuator/health` stays on the application port and does not look at the breaker. An open breaker does not mark it DOWN. Prometheus is on a second port. See [Observability](#observability).

## Priority and fairness

High priority is for time-sensitive mail such as one-time passwords and password resets. Kafka reads a partition in order, so high and normal cannot share a topic. Publishers write high mail to `email.events.high` with `"priority": "high"`. A missing priority means normal, and the field has to match the topic. High on the normal topic, or normal on the high topic, is a permanent failure.

Who may publish there is a Kafka ACL, not a check in this service. The platform grants `WRITE` on `email.events.high` only to the services that send that mail. Other publishers get `WRITE` on `email.events.normal` only. This service's consumer-group prefix needs `READ` on both topics and the three retry topics, and `WRITE` on the retry topics and the dead letter topic.

The high listener uses group `{prefix}-high` and its own thread count. It runs the same processor. A retried high event is published back to `email.events.high`. The circuit breaker pauses and resumes both listeners together. The retry listener stays up. It only republishes.

### Permit gate

There is one rate limiter per instance. Listener threads do not call it. They wait on a gate. One dispatcher thread is the only caller. When a permit arrives, it goes to the high event that has been waiting longest. If no high event is waiting, it goes to the oldest normal event.

- While high events are waiting, a normal event does not take a permit ahead of them.
- When high is idle, normal uses the full instance rate. High does not reserve permits it is not waiting for.
- A trickle of high mail below the rate takes one permit per waiting event. Normal takes the rest.

The bulkhead and the SMTP pool are shared. A thread that waits longer than `email-service.protection.permit-timeout` leaves the queue. The processor writes no status row and does not commit the offset. That is a delay, not a failure and not a deferral. See [docs/concepts.md](docs/concepts.md#the-priority-permit-gate).

### Per-service fairness

The service counts accepted sends per `sourceService` on this instance, in a window (`email-service.fairness.window`, default 1 minute). The same count is the `email.service.sends` counter. `increase(email_service_sends_total[1m])` is the per-minute view.

Capacity for the window is this instance's emails per second times the window length. At the default 12 per second and one minute, that is 720. A service that is the only sender in the window may use all of it. When a second service has also sent in that window, each service may use its share. The default share is `email-service.fairness.default-share` (0.5). A map overrides it per service:

```yaml
email-service:
  fairness:
    default-share: 0.5
    window: 1m
    shares:
      billing-service: 0.8
```

`1.0` turns deferral off for that service. A share has to be in `(0, 1]`.

Over the share, the event is deferred, not dropped and not failed. The processor writes the `PENDING` row (or leaves the existing one), publishes the original JSON to `email.retry.30s` with header `email-deferral: fairness`, and commits the offset. It does not take a rate-limiter permit, does not increment `email-attempt`, and logs `deferred` rather than `retried` or `failed`. The retry listener waits out the 30-second delay and puts the event back on its main topic. If the service is still over its share, it is deferred again. The row stays `PENDING` until that send. The listener does not sleep, so the next event on the same partition is handled immediately.

High priority is not deferred, and it does not count as the second service that turns the cap on. A high publisher that floods still has first claim on permits. If that is wrong, remove its `WRITE` ACL on the high topic.

Deferral only slows a publisher. The durable fix for a service that should send more than its share, for a long time, is a topic only it can write, a consumer group of its own, and a rate of its own. Raising the normal topic's partition count does not isolate it: the message key is the event id, so one service's mail already spreads across every partition. This service does not create per-publisher topics. `fairness.shares` is the valve while that topic is being added.

## Templates

A template is registered by the service that owns it, then named by id and version on later events. The event carries the values to fill in, not the HTML. Both id and version are required.

### Versioning

A version is a row the service only inserts. There is no update and no delete. Changing the wording means registering a new version. An event already in Kafka names the version it was published with, so it still renders as it was intended when it was queued.

The server assigns the version number. The first registration of an id is version 1. The next is one higher than the highest row stored. The caller does not send a number. Registrations of the same id take a lock on the owner row, so two of them cannot pick the same number.

The first registration claims the id for that service. A different service that posts the same id gets **409 Conflict** (`template id is already claimed by another service`). The response does not name the owner. GET and preview by a non-owner are **404**, the same body as a missing version.

### API

All three routes use the same authentication as the status API. Locally (the default `jwt` mode) that is a bearer token whose `service_name` claim is the caller; mint one with `scripts/mint-token <service>`. In production the caller is the publisher's IAM role, mapped to a service name (see [Status API and authentication](#status-api-and-authentication)).

Register the next version. 201, with `Location: /templates/{id}/versions/{version}`.

```bash
scripts/register-template order-service order-shipped samples/order-shipped.template.json
```

That is this call:

```bash
curl -sS -D - -X POST http://localhost:8080/templates/order-shipped/versions \
  -H "Authorization: Bearer $(scripts/mint-token order-service)" \
  -H 'Content-Type: application/json' \
  --data-binary @samples/order-shipped.template.json
```

Read it back (owner only):

```bash
curl -sS http://localhost:8080/templates/order-shipped/versions/1 \
  -H "Authorization: Bearer $(scripts/mint-token order-service)"
```

Preview renders with sample data and returns the subject, HTML, and text as they would be sent. It does not send mail. A missing required variable is 400 and the detail lists the names.

```bash
curl -sS -X POST http://localhost:8080/templates/order-shipped/versions/1/preview \
  -H "Authorization: Bearer $(scripts/mint-token order-service)" \
  -H 'Content-Type: application/json' \
  -d '{"data":{"orderNumber":"1042","name":"Ganesh","trackingLink":"https://example.com/track/1042"}}'
```

A bad id, HTML over 500 KB (512000 bytes), a subject over 500 characters, a plain-text body over 500 KB, a template that does not compile, or a partial (`{{> name}}`) is 400. Nothing is stored.

### Escaping and sanitizing

Escaping turns `<` into `&lt;` so a value is text, not markup. `{{name}}` does that. A name of `<b>Ganesh</b>` shows up as the characters `<b>Ganesh</b>`, not as bold. The subject and the plain-text part are not HTML, so they are not escaped. A line break in the rendered subject is rejected.

Sanitizing deletes tags that are not on an allow-list (scripts, event handlers) and keeps normal formatting. Triple braces (`{{{note}}}`) skip escaping on purpose. The rendered HTML still goes through the same OWASP sanitizer as a full-content body, so a `<script>` in that value is removed. See [docs/concepts.md](docs/concepts.md#html-escaping-and-sanitizing).

`{{> name}}` is rejected at registration. The only helpers are `if`, `unless`, `each`, and `with`. Values are read as map keys. A template cannot call Java methods or load a file. The rendered HTML and text are checked against the 500 KB cap.

The render cache keeps 500 versions (`email-service.templates.cache-size`). A version never changes, so an entry does not expire for freshness. A miss is not cached. When the cache is full, the least recently used version is dropped and the next render reads it from the database.

An event that names another service's template, an unknown id, or an unknown version is a permanent failure, the same as an event that omits a required variable.

## Attachments

An attachment uses the claim check pattern. The publishing service uploads the file to S3 first. The Kafka event carries a reference only: bucket, key, file name, content type, and size. See [docs/concepts.md](docs/concepts.md#the-claim-check-pattern).

The download happens after the dedupe claim and before SMTP. A duplicate whose row is already `SENT` or `FAILED` returns before that step and does not call S3.

### Guards

The configured bucket is the only one an event may name (`email-service.attachments.bucket`, default `email-attachments`). Any other bucket is a permanent failure.

Each publisher uploads under its own prefix, and the key must start with `<sourceService>/`. A key with an empty, `.`, or `..` segment is refused too, so `order-service/../billing-service/file` cannot sneak out. This is permanent. There is one bucket and one IAM role that can read every prefix. The prefix is the only thing that ties an object to the publisher. Without it, `order-service` could attach `billing-service/payroll.csv` and mail it out.

Size caps are 10 MB per file and 17 MB per email (`email-service.limits.max-attachment-bytes` and `max-attachments-total-bytes`, 17825792 bytes). The mail server rejects a message over 25 MB as transmitted. Base64 and line breaks inflate attachments by about 37 percent, so a raw total of 17 MB stays under that limit. The parser adds up declared `sizeBytes` first. The download then reads the real size with `HeadObject` and checks it against both caps and, when `sizeBytes` is present, against that declaration. A mismatch or an over-cap object is permanent, and the body is not downloaded. The same caps are applied again while the bytes are copied, so an object that grows between the size check and the download cannot land a larger file on disk.

The copy uses one 8 KB buffer into a temp file. The file is what the mail library reads, and it can be read twice in the same send (a stream from S3 cannot be rewound). The file's name is a random id, not the publisher's file name. The directory is `email-service.attachments.temp-dir` (default `${java.io.tmpdir}/email-service-attachments`). The file is deleted when the send returns, including when the send throws. Files named `es-att-*` left by a crash are deleted at startup.

The file name on the message is the last path segment only, with control characters, quotes, semicolons, and slashes removed, so a name cannot inject a header. A content type is kept when it is a single `type/subtype` (`text/plain`, `text/csv`, `image/png`, `application/pdf`). Anything else, including a missing type, becomes `application/octet-stream`. The type is a label for the mail client. The part is base64. The bytes are copied from the temp file. A PNG still previews, and line endings stay as they were in S3.

Memory was measured by sending through `SmtpEmailSender` into an SMTP server that discards the DATA bytes. Three sends at once, each with a 10,481,664-byte file, overlapped their DATA commands, and about 43,032,000 bytes were received (the base64 expansion). Heap used, sampled every 5 ms, grew by 12 MiB. The same three-way send with 256 KB files grew by 10 MiB, so the extra payload added about 2 MB of heap, not a copy of each file. The test fails if the growth reaches 16 MB, which is less than two of those files. The bulkhead still caps how many sends run at once.

### Failures

S3 errors are temporary and go to the retry topics: throttling, HTTP 5xx, network errors, a missing `Content-Length`, and also `NoSuchKey` and `AccessDenied`. When the retries are used up the event is dead-lettered. A wrong bucket, a bad prefix, a size cap, and a `sizeBytes` mismatch are permanent. None of these count toward the SMTP circuit breaker.

Objects are kept for 30 days by an S3 lifecycle rule. Terraform owns that rule. This application does not expire objects.

Production uses the default credential chain (the ECS task role). The `local` profile sets the LocalStack endpoint, path-style URLs, and the dummy keys `test` / `test`. Those keys are rejected unless an endpoint is set, and an endpoint is rejected without them. The default configuration stores no keys.

An event whose key is under another service's prefix is permanent. Nothing is mailed:

```bash
scripts/publish samples/attachment-other-prefix.json
scripts/read-topic email.dlt
```

## Status API and authentication

Publishers poll for results. There is no callback. Production does not use a JWT. Amazon API Gateway authorizes each call with AWS IAM (SigV4). A publisher signs with its own role. There is no identity provider. The ideas are in [docs/concepts.md](docs/concepts.md#authentication-and-authorization).

The gateway writes two headers the service trusts only together, in `email-service.security.mode=gateway-iam`:

- `x-email-caller-arn` is `$context.identity.userArn`. For a role that is the STS assumed-role ARN, such as `arn:aws:sts::123456789012:assumed-role/order-service-role/session-name`.
- `x-email-gateway-secret` is a random secret of at least 32 characters. Terraform gives the same value to the task, from Secrets Manager, as `EMAILSERVICE_SECURITY_GATEWAYSECRET`. It is not a plain environment value in the task definition.

The service compares the secret in constant time. Missing or wrong is 401, and the body does not say which check failed. It then reads the ARN. An assumed-role ARN and a role ARN both work. The match is account plus role name, so a path on the configured ARN (`role/team/order-service-role`) still matches an assumed-role ARN that has no path. `EMAILSERVICE_SECURITY_IAMCALLERS` is a comma-separated list of `roleArn=serviceName`. An IAM user, the account root, a malformed ARN, or two ARNs joined by a comma is 401. A role that is not in the list is 403. `Authorization` is ignored. Health stays open.

A caller then sees only its own rows. Another service's event is 404, the same body as a missing id. The poll limit is still per service.

The local profile leaves the mode at `jwt`. `scripts/mint-token` still signs a dev JWT with the local HMAC key. That is the path the samples below use. Do not deploy that key.

To try the gateway path on a laptop, leave `application-local.yml` as it is and export the mode for one run. The secret below is an example for that shell, not a value stored for the app:

```bash
export EMAILSERVICE_SECURITY_MODE=gateway-iam
export EMAILSERVICE_SECURITY_GATEWAYSECRET='local-gateway-secret-at-least-32-characters'
export EMAILSERVICE_SECURITY_IAMCALLERS='arn:aws:iam::123456789012:role/order-service-role=order-service,arn:aws:iam::123456789012:role/billing-service-role=billing-service'
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

`scripts/call-api-as-gateway` sends the two headers. It reads the secret from the environment. Point the ARN at the assumed-role form the gateway would send:

```bash
scripts/call-api-as-gateway \
  'arn:aws:sts::123456789012:assumed-role/order-service-role/local' \
  GET /emails/sample-full-content-1/status
```

A different secret in the environment for that one command is a 401. The app keeps the secret it was started with. An assumed-role ARN whose role is not in the list is 403.

`jwt` mode, when you do use it, checks the token again:

- `iss` is who minted the token. Set `spring.security.oauth2.resourceserver.jwt.issuer-uri` (`SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUERURI`). It is required in that mode even when `jwk-set-uri` supplies the signing keys. `gateway-iam` does not set it and does not fetch a key set.
- `aud` is which API the token was minted for. Set `email-service.security.audience` (`EMAILSERVICE_SECURITY_AUDIENCE`). A token for another audience, or a token with no `aud`, is 401.
- Expiry and not-before are checked as well.

The default configuration has no issuer, no audience, and no signing key, and the mode is `jwt`, so the process refuses to start. The `local` profile sets `email-service.security.dev-hmac-secret` and `email-service.security.audience` (`email-service`). `scripts/mint-token` signs with that key and that audience. `--audience other-api` mints a token this service rejects. Dev tokens are not issuer-checked. Audience is still required.

The claim that names the calling service in `jwt` mode is `email-service.security.service-name-claim` (default `service_name`). A token without it is 401.

| Method and path | Who | Success | Errors |
| --- | --- | --- | --- |
| `GET /emails/{eventId}/status` | The event's source service | 200, one status row | 401 bad token, 404 unknown or not yours, 429 |
| `GET /emails/failures?from=&to=&status=&page=&size=` | The caller, for its own rows only | 200, one page | 400 bad query, 401, 429 |
| `POST /templates/{templateId}/versions` | Owning service. The first call claims the id | 201 and `Location` | 400 invalid template, 401, 409 id taken by another service |
| `GET /templates/{templateId}/versions/{version}` | Owning service | 200, the stored version | 400 bad id or version, 401, 404 missing or not yours |
| `POST /templates/{templateId}/versions/{version}/preview` | Owning service | 200, rendered subject, HTML, and text | 400 missing variables or a bad render, 401, 404 missing or not yours |
| `GET /actuator/health` | Anyone, no token | 200 `{"status":"UP"}` | |

Template GET and preview use one 404 for a missing version and for another service's template (`No template for that id and version.`). Registration is the exception: 409 tells the caller the id is already claimed, without naming the owner. Template routes are not on the poll limiter. Curl examples are in [Templates](#templates).

A non-owner and an unknown event id both get 404 with the same problem body (`No status for that event.`). Status values are `PENDING`, `SENT`, and `FAILED`. `updatedAt` is when the status last changed. `createdAt` is when the row was claimed. `failureReason` is null unless the row is `FAILED`. `messageId` is the Message-ID header stored for that event, or null when the row has none (a row from before that column existed, or a failure that never claimed a row). The same field is on each item in the failures page. `SENT` means the mail server accepted the message.

`from` and `to` are required ISO-8601 instants, inclusive. `to - from` may be at most 7 days (`email-service.api.max-range`). Omit `status` and the filter is `FAILED`. `PENDING` and `SENT` are allowed, so a publisher can look for stuck sends. `page` starts at 0. `size` defaults to 50 and must be from 1 to 100. Rows are newest `updatedAt` first, then `event_id`. The page has no total count. A full page means ask for the next one. The query uses the `(source_service, updated_at)` index.

Errors are RFC 7807 problem documents (`application/problem+json`): 400, 401, 404, and 429. 429 includes `Retry-After` (the limit's refresh period, default 1 second). Each calling service gets 10 polls per second (`email-service.api.permits-per-period` per `limit-refresh`). Unused permits are not saved. Another service has its own bucket. On 429, wait at least `Retry-After` and slow down.

Rows last 30 days (`email-service.retention.period`), measured from `updated_at`. A job runs every hour on every instance. One instance takes a Postgres advisory lock and deletes. The others skip that run. Deletes are 1000 rows at a time (`batch-size`), each statement its own commit. Young `PENDING` rows stay. `PENDING` rows whose last update is older than 30 days are deleted along with old `SENT` and `FAILED` rows. A send still pending after the retention window is abandoned.

```bash
TOKEN=$(scripts/mint-token order-service)
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/emails/sample-full-content-1/status
curl -sS -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8080/emails/failures?from=2026-12-16T00:00:00Z&to=2026-12-18T00:00:00Z"
curl -sS -o /dev/null -w '%{http_code}\n' \
  http://localhost:8080/emails/sample-full-content-1/status
```

The call with no token is 401. Adjust `from` and `to` so they cover today and stay within 7 days.

## Observability

### Logs

Production writes one JSON object per line, using Spring Boot's built-in `logstash` formatter (`logging.structured.format.console=logstash`). Each object has `@timestamp`, `message`, `logger_name`, `level`, the MDC fields, and any key-value pairs from that line.

The `local` profile turns structured logging off and prints one readable line. To see the production JSON locally:

```bash
LOGGING_STRUCTURED_FORMAT_CONSOLE=logstash ./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

MDC is a map stored on the thread. Every log line written on that thread can include it. At the start of each event the service puts in `eventId`, `sourceService`, `correlationId`, and `templateId` when the event names a template. The map is cleared when handling finishes. See [docs/concepts.md](docs/concepts.md#mdc-logging-context).

Each state is one line, and the message is the state name: `received`, `validated`, `rendered`, `sent`, `failed`, `retried`, `deferred`, `dead lettered`, `refused-by-breaker`, `no-permit`. A `sent` line also has `messageId`, the header stored for that event. A failure also has `reason`, `smtpReply` (the code, or `-`), and `bucket`. A retry also has `attempt` and `nextTopic`. A deferral has `nextTopic` and is not a failure.

### Metrics

Micrometer meters, scraped by Prometheus. Where a meter is tagged `sourceService`, the value is whatever the publisher wrote. After `email-service.observability.max-source-services` names (default 50), further names are recorded as `other`. Names already accepted stay themselves. A blank name is `unknown`.

| Meter | Prometheus name | Type | Tags | Meaning |
| --- | --- | --- | --- | --- |
| `email.send` | `email_send_total` | counter | `sourceService`, `priority` | Accepted SMTP sends |
| `email.service.sends` | `email_service_sends_total` | counter | `sourceService` | Accepted sends per publisher. Per-minute view: `increase(email_service_sends_total[1m])` |
| `email.smtp` | `email_smtp_seconds_*` | histogram | `sourceService`, `outcome`, `priority` | How long the SMTP call took. The trace span is also `email.smtp`. The observation that creates the span is named `smtp.call` and is denied, so it is not a second export |
| `email.failure` | `email_failure_total` | counter | `bucket`, `sourceService` | `TEMPORARY`, `PERMANENT`, or `UNKNOWN` |
| `email.dlt` | `email_dlt_total` | counter | none | Publishes to the dead letter topic. Nothing consumes that topic, so this is not lag |
| `email.send.failure.rate` | `email_send_failure_rate_percent` | gauge | none | Percent of SMTP outcomes that failed in the last 60 seconds on this instance |
| `email.circuit.breaker.open` | `email_circuit_breaker_open` | gauge | `breaker=smtp` | 1 when OPEN, 0 when closed or half-open |
| `email.consumer.lag` | `email_consumer_lag` | gauge | `topic=normal` or `high` | End offset minus the group's committed offset |
| `email.retry.depth` | `email_retry_depth` | gauge | `topic=retry-30s`, `retry-5m`, or `retry-1h` | The same measurement on the retry group |

Render and the S3 download also export `email_render_seconds` and `email_s3_seconds` (count, sum, and max, tag `error` only), plus the long-task timers `email_render_active_seconds` and `email_s3_active_seconds`.

The three production alarms read CloudWatch, not Prometheus. The CloudWatch registry is off unless `management.cloudwatch.metrics.export.enabled=true`. The namespace is `management.cloudwatch.metrics.export.namespace` (default `email-service`). Micrometer appends `.value` to a gauge and `.count` to a counter:

| Alarm | CloudWatch metric | Reading |
| --- | --- | --- |
| Breaker open | `email.circuit.breaker.open.value` | Gauge, dimension `breaker=smtp`. 1 means open |
| Dead letters per minute | `email.dlt.count` | Counter. Use the per-step delta, not the lifetime total |
| Send failure rate | `email.send.failure.rate.value` | Gauge, percent, last 60 seconds on this instance |

The API gateway and the internal load balancer forward every path on the application port, so `/actuator/prometheus` cannot live there. Health stays on that port. The process opens a second connector on `email-service.observability.metrics-port` (default 8081). On port 8080, `/actuator/health` is open and `/actuator/prometheus` is refused (401 without a token, 403 with one). On port 8081, only `/actuator/prometheus` is open. Local Prometheus scrapes `host.docker.internal:8081`. The app runs on the host, not in Compose.

### Alerts

The service publishes to one SNS topic, `email-service.observability.alert-topic-arn`. An empty ARN disables the path. Publishing uses the default credential chain. It does not call the mail server. A failed or slow publish is logged and dropped. It does not fail the send and it does not hold the listener. The call has a 2 second timeout and runs on one background thread. A full queue (32) drops the alert.

- Circuit breaker: one alert when it opens, one when it closes. Half-open does not send another. Subjects: `circuit breaker open`, `circuit breaker closed`.
- Dead letters: the first event in a quiet period is published immediately. Further events inside `email-service.observability.alert-window` (default 1 minute; 15 seconds in the local profile) add to a count. When the window has elapsed, one alert carries that leftover count. Subject: `dead letter`. The text is `N email event(s) reached the dead letter topic`.

Alert text has no recipient address and no body. In AWS the topic fans out to Teams. That subscription is Terraform. CloudWatch alarms on the three metrics above go to SNS the same way.

Locally the topic is LocalStack. `scripts/create-alerts.sh` creates `email-service-alerts` and an SQS queue of the same name subscribed to it. After a dead-lettered event (for example `samples/invalid-missing-to.json`):

```bash
docker compose exec localstack awslocal sqs receive-message \
  --queue-url http://localhost:4566/000000000000/email-service-alerts
```

The first dead letter publishes immediately. A second one in the same window shows up after the local window (15 seconds), as a count.

### Tracing

Micrometer Tracing with the OpenTelemetry bridge. Spans go to Jaeger over OTLP (`management.otlp.tracing.endpoint`, default `http://localhost:4318/v1/traces`). The trace id is the Kafka header `traceparent`. See [docs/concepts.md](docs/concepts.md#trace-context-in-kafka-headers).

Sampling is `management.tracing.sampling.probability`. Production default is 0.1. The local profile sets 1.0. A sampled incoming `traceparent` is kept. Actuator requests and the scheduled alert flush and lag probe are left out of tracing. HTTP API requests and the Kafka event spans follow the sample rate.

### Look locally

| What | Where |
| --- | --- |
| Grafana, dashboard "Email service" | http://localhost:3000 |
| Prometheus targets and queries | http://localhost:9090 |
| Jaeger | http://localhost:16686 |
| Health | http://localhost:8080/actuator/health |
| Prometheus text | http://localhost:8081/actuator/prometheus |

```bash
curl -sG http://localhost:9090/api/v1/query --data-urlencode 'query=email_send_total'
curl -sG http://localhost:9090/api/v1/query --data-urlencode 'query=email_failure_total'
curl -s http://localhost:9090/api/v1/targets
curl -s 'http://localhost:3000/api/search?type=dash-db'
curl -s http://localhost:16686/api/v3/services
```

The dashboard panels are send rate, SMTP latency (p95 of successful calls over 5 minutes), failures by bucket, the dead-letter count, consumer lag, retry depth, and whether the breaker is open. When nothing was sent in that window the latency quantile is empty. That is an empty panel, not a zero.

## Configuration

Topic names, limits, timeouts, SMTP settings, retry delays, and the template cache are `email-service.*` in [`src/main/resources/application.yml`](src/main/resources/application.yml). Defaults match the design's limits table. The `local` profile ([`application-local.yml`](src/main/resources/application-local.yml)) points at the compose ports, sets the LocalStack endpoint and the dev signing key, samples every trace, and shortens the alert window to 15 seconds.

The producer uses `acks=all` and idempotence, and gives up a metadata wait after 10 seconds (`max.block.ms`) so a down broker redelivers the event instead of pinning the listener.

Every property's purpose, unit, and default is on the matching `@ConfigurationProperties` class (`EmailServiceProperties`, `AttachmentSettings`, `RetrySettings`, `CapacitySettings`, `ProtectionSettings`, `FairnessSettings`, `SecuritySettings`, `ApiSettings`, `RetentionSettings`, `TemplateSettings`, `ObservabilitySettings`). Production environment variables, MSK IAM, the SCRAM alternative, SMTP TLS, and the 60 second shutdown are in [docs/configuration.md](docs/configuration.md).

## Deployment

The service runs as a Docker image on ECS Fargate, in private subnets, behind an internal load balancer. API Gateway is the only public path to the REST API. The task role reads S3 and, when IAM auth is selected, connects to MSK. No cloud keys are stored in the image. The image is the root `Dockerfile` (`EXPOSE 8080 8081`, `curl` for the ECS health check).

Task count, network, RDS, the bucket lifecycle, alarms, and the SNS subscription are Terraform. How to stand that up is in [docs/deployment.md](docs/deployment.md). Kafka topics are created by the platform team: the two main topics, three retry topics, and the dead letter topic.

## Testing

Tests start their own Kafka and Postgres with Testcontainers. Delivery tests use GreenMail. Failure tests use a small in-process SMTP server that can reply with a chosen code. Docker must be running. Stop the app with Ctrl-C and stop the compose stack (`docker compose down`) before `verify`. The tests start their own Kafka, Postgres, and SMTP, and they are written to run without the compose stack.

```bash
./mvnw verify
```

`./mvnw -q verify` is the same suite without the progress log. The suite is 168 tests.

## Project layout

Packages are by feature, not by layer. The base package is `com.company.emailservice`.

| Path | What lives there |
| --- | --- |
| `EmailServiceApplication` | Process entry. Turns off the generated local user so the API is bearer-token only. |
| `consumer/` | `NormalPriorityListener`, `HighPriorityListener`, and `EmailEventProcessor`, the per-event flow from raw record to committed offset. |
| `event/` | Schema validation, the rules the schema cannot express, HTML sanitizing, address masking, and the parsed event. |
| `status/` | The `send_status` row, the dedupe insert, the status read model, and the 30-day expiry job. |
| `template/` | Immutable versions, the owner lock, Handlebars rendering, the render cache, and registration rules. |
| `attachment/` | S3 download, size caps, temp files, and the file name and content type put on the message. |
| `failure/` | Classification, retry scheduling, the retry listener, header names, and publishes to the retry topics and the dead letter topic. |
| `send/` | Pooled SMTP, the rate limiter, the priority permit gate, the bulkhead, the circuit breaker, and per-service fairness. |
| `api/` | Status polling, the template registry, the per-caller poll limiter, and RFC 7807 errors. |
| `config/` | Typed settings, Kafka commit behaviour, the SMTP pool, the capacity split, JWT, and the MSK IAM client properties. |
| `observe/` | MDC, state log lines, meters, the Prometheus port, SNS alerts, topic lag, and which observations are traced. |
| `src/main/resources/schemas/` | The event JSON Schema loaded at startup. |
| `src/main/resources/db/migration/` | Flyway: `send_status`, its list index, then `template_owner` and `template_version`. |
| `src/test/java/` | Testcontainers, GreenMail, and the scripted SMTP server. |
| `docker-compose.yml` | Kafka, Postgres, Mailpit, LocalStack, Jaeger, Prometheus, and Grafana. The app runs on the host. |
| `docker/` | Prometheus scrape config, the Grafana dashboard, and the Jaeger image health check. |
| `scripts/publish` | Send one event file. Key is the event id. |
| `scripts/read-topic` | Print a topic, including headers. |
| `scripts/mint-token` | Print a one-hour dev JWT. `jwt` mode. |
| `scripts/call-api-as-gateway` | Call the local API with the two headers API Gateway would add. `gateway-iam` mode. |
| `scripts/register-template` | Register one template version as a service. |
| `scripts/upload-attachment` | Upload a local file to `<service>/<name>`. |
| `scripts/create-topics.sh` | The six topics. Used by compose. |
| `scripts/create-bucket.sh` | LocalStack hook for the attachments bucket. |
| `scripts/create-alerts.sh` | LocalStack hook for the alert topic and its queue. |
| `samples/` | Full-content, high-priority, template, invalid, and attachment events, plus the template body and the two attachment files. |

## Troubleshooting

**`docker compose up --wait` does not return.** Run `docker compose ps` and read the unhealthy service's logs with `docker compose logs <service>`. The first start builds the local Jaeger image and pulls the others. Kafka's health check lists topics, and `kafka-init` is healthy only after `/tmp/topics-ready` exists.

**The app exits at startup talking about an issuer or an audience.** The default configuration refuses to start so an unsigned token cannot be accepted. Add `-Dspring-boot.run.profiles=local`.

**`scripts/publish` fails to reach Kafka.** The compose stack is not up, or the app and the script are not using `localhost:9092`. Publish does not need the app. Delivery does.

**Mailpit stays empty.** Wait a few seconds and curl the message API again. Then check the row:

```bash
docker compose exec -T postgres \
  psql -U emailservice -d emailservice \
  -c "SELECT event_id, status, failure_reason FROM send_status ORDER BY created_at;"
```

`FAILED` means the reason is on that row and the record is on `email.dlt` (`scripts/read-topic email.dlt`). `PENDING` means a retry or a fairness deferral is waiting, or the permit gate has not let it through. No row means the event was refused before the claim (no permit, or the breaker is open) or the listener is not running. Publishing the same `eventId` again after `SENT` does not send a second copy.

**Template publish is `FAILED` with an unknown template.** Register the template before publishing, as the same service that owns the event (`order-service` for `samples/template-order-shipped.json`). A 409 on register means that id is already claimed. Pick another id, or mint the token as the owner.

**Attachment publish is `FAILED` or keeps retrying.** The object must exist at `order-service/<file>` in bucket `email-attachments` before the retries run out. `scripts/upload-attachment` does that. A key under another service's prefix is permanent.

**High-priority mail never arrives, and the row is `FAILED`.** The topic and the `priority` field disagree. Use `scripts/publish samples/high-otp.json email.events.high`.

**Status calls return 401.** The token is missing, expired, for another audience, or has no `service_name`. Mint a new one with `scripts/mint-token`. A 404 with a valid token means the id is unknown or belongs to another service. The body is the same in both cases.

**Grafana has no points, or Prometheus shows the target down.** The app must be running on the host. Prometheus scrapes `host.docker.internal:8081`. `curl -s http://localhost:8081/actuator/prometheus` should return text. Port 8080 refuses that path.

**Jaeger has no traces.** The app must have started with the `local` profile (sample rate 1.0) and Jaeger must have been up before the send. Query `/api/v3/traces`, not `/api/traces`. The service name is `email-service`.

**`./mvnw verify` cannot start containers.** Docker is not running, or another Testcontainers session is wedged. The compose stack can stay up. Stop the Spring Boot app first if Maven needs to rebuild classes the app has loaded. On a laptop with little memory, Testcontainers plus compose can make a broker slow to start. The suite's own timeout is a few minutes.

## Where to read next

- [docs/concepts.md](docs/concepts.md) explains each mechanism in plain words and points at the class that implements it.
- The [code walkthrough](#code-walkthrough) is six short recordings of the source, in the order one event moves through it.
- [docs/configuration.md](docs/configuration.md) is the production environment-variable list, MSK IAM, and SMTP TLS.
- [docs/deployment.md](docs/deployment.md) is how the service is stood up on AWS.
- [docs/design.md](docs/design.md) is the design the service was built from, including the limits table and the event schema.




