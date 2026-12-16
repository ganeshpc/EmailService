# Email service

Other services publish an email event to Kafka. This service validates it, sends it through the company mail server, and records whether the send worked. Publishers own consent and unsubscribes. This service does not look up users.

This repository is slices 1 to 8 of the design in `docs/design.md`: full-content and template mail, a high-priority topic with its own consumers, dedupe, retries, a dead letter topic, a per-instance rate limit that serves high mail first, per-service fairness, a circuit breaker that pauses both main listeners, a status API, S3 attachments, a template registry, and observability (structured logs, metrics, alerts, tracing).

## Architecture

```mermaid
flowchart LR
  publisher[Publishing service] -->|email.events.normal or email.events.high| kafka[Kafka]
  publisher -->|upload under sourceService/| s3[S3]
  kafka --> consumer[Consumer]
  consumer --> validate[Validate and sanitize]
  validate --> db[(Postgres send_status)]
  consumer -->|after the claim| s3
  consumer --> smtp[Pooled SMTP]
  smtp --> mail[Mailpit or the company mail server]
```

For one event the consumer:

1. Validates the JSON against `src/main/resources/schemas/email-event.schema.json`, then the rules the schema cannot express (including the declared attachment total), and sanitizes HTML.
2. Refuses the call when the rate limiter or an open circuit breaker says not to send. No row is written.
3. Inserts a `PENDING` row whose primary key is the event id. A row that is already `SENT` or `FAILED` stops here.
4. In template mode, loads that version (memory cache, then the database) and renders it. See [Templates](#templates). Full content skips this step. A duplicate stops before it.
5. Streams each attachment from S3. See [Attachments](#attachments). A duplicate stops before this step, so it downloads nothing.
6. Sends the message with Simple Java Mail, attachments included.
7. Deletes the temp files, marks the row `SENT` only after the mail server accepts the message, and commits the Kafka offset only after that update.

An event that fails validation, or whose template is unknown, owned by another service, or missing a required variable, is marked `FAILED` with a reason and published to the dead letter topic. No mail is sent. Attachment failures are in [Attachments](#attachments).

### Dedupe, in plain words

The event id is the idempotency key. The service tries to insert a row with that id. The database allows only one row per id, so two consumers cannot both win the insert.

- If the row is already `SENT` or `FAILED`, the service sends nothing.
- If the row is still `PENDING`, a previous attempt did not finish (the process died, or the send failed). The service tries again.

You will not get a second email after a success or a permanent failure has been saved. You can still get two emails if the process dies in the gap after the mail server has accepted the message and before the `SENT` update is saved. The next delivery sees `PENDING` and sends again. SMTP and the database cannot commit as one action, so the service is at-least-once, not exactly-once.

The design's processing section says "skip if already seen." That would also skip a `PENDING` row left by a crash. This slice continues a `PENDING` row, because that is the case the crash leaves behind.

Kafka offsets are committed by hand, and only after the status row is durable and any retry or dead-letter publish has been acknowledged by the broker. A database outage or a failed publish does not commit and does not dead-letter the event: the error handler waits and Kafka delivers it again. See [Failures and retries](#failures-and-retries).

Logs never include the body or the recipient list. An address that has to appear in a log line is masked (`g***@example.com`).

## Templates

A template is registered by the service that owns it, then named by id and version on later events. The event carries the values to fill in, not the HTML. Both id and version are required, so nothing silently uses whatever version was registered last.

### Versioning and immutability

A version is a row the service only inserts. There is no update and no delete. Changing the wording means registering a new version. An event already in Kafka names the version it was published with, so it still renders as it was intended when it was queued. The queue does not pick up an edit made after the event was published.

The server assigns the version number. The first registration of an id is version 1. The next is one higher than the highest row stored. The caller does not send a number. Registrations of the same id take a lock on the owner row, so two of them cannot pick the same number, and a number is never reused because rows are never removed.

The first registration claims the id for that service. A different service that posts the same id gets **409 Conflict** (`template id is already claimed by another service`). The response does not name the owner. GET and preview by a non-owner are **404**, the same body as a missing version, so another team's subject and HTML are not returned.

### API

All three routes use the same bearer token as the status API. The token's `service_name` claim is the caller. Mint one with `scripts/mint-token <service>`.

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

Preview renders with sample data and returns the subject, HTML and text as they would be sent. It does not send mail. A missing required variable is 400 and the detail lists the names.

```bash
curl -sS -X POST http://localhost:8080/templates/order-shipped/versions/1/preview \
  -H "Authorization: Bearer $(scripts/mint-token order-service)" \
  -H 'Content-Type: application/json' \
  -d '{"data":{"orderNumber":"1042","name":"Ganesh","trackingLink":"https://example.com/track/1042"}}'
```

A bad id, HTML over 500 KB (512000 bytes), a subject over 500 characters, a plain-text body over 500 KB, a template that does not compile, or a partial (`{{> name}}`) is 400. Nothing is stored.

### Escaping and sanitizing

These are different steps.

Escaping turns `<` into `&lt;` so a value is text, not markup. `{{name}}` does that. A name of `<b>Ganesh</b>` shows up as the characters `<b>Ganesh</b>`, not as bold. The subject and the plain-text part are not HTML, so they are not escaped. A line break in the rendered subject is rejected: it would start a second mail header.

Sanitizing deletes tags that are not on an allow-list (scripts, event handlers) and keeps normal formatting. Triple braces (`{{{note}}}`) skip escaping on purpose, for a value the publisher trusts. The rendered HTML still goes through the same OWASP sanitizer as a full-content body, so a `<script>` in that value is removed anyway.

`{{> name}}` is rejected at registration. The loader behind a partial does not read the classpath or the disk. The only helpers are `if`, `unless`, `each` and `with`. Values are read as map keys from the JSON object. A template cannot call Java methods or load a file.

The rendered HTML and text are checked against the 500 KB cap.

The render cache keeps 500 versions (`email-service.templates.cache-size`). A version never changes, so an entry does not expire for freshness. A miss is not cached, so a template registered a moment later is visible on the next attempt. When the cache is full, the least recently used version is dropped and the next render reads it from the database.

### Try it locally

Start the stack and the app, then register, preview, and publish.

```bash
docker compose up -d --wait --wait-timeout 180
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

In another terminal:

```bash
scripts/register-template order-service order-shipped samples/order-shipped.template.json
curl -sS -X POST http://localhost:8080/templates/order-shipped/versions/1/preview \
  -H "Authorization: Bearer $(scripts/mint-token order-service)" \
  -H 'Content-Type: application/json' \
  -d '{"data":{"orderNumber":"1042","name":"Ganesh","trackingLink":"https://example.com/track/1042"}}'
scripts/register-template billing-service order-shipped samples/order-shipped.template.json
scripts/publish samples/template-order-shipped.json
curl -s localhost:8025/api/v1/messages
scripts/publish samples/template-missing-name.json
docker compose exec -T postgres \
  psql -U emailservice -d emailservice \
  -c "SELECT event_id, status, failure_reason FROM send_status ORDER BY created_at;"
```

The first register is 201 version 1. The preview subject is `Your order number 1042 has shipped`. The billing register is 409. Mailpit shows that subject for `template-order-shipped`, and the row is `SENT`. The event that omits `name` is `FAILED` and the reason lists `name`.

An event that names another service's template, an unknown id, or an unknown version is permanent in the same way.

## Attachments

An attachment uses the claim check pattern. The publishing service uploads the file to S3 first. The Kafka event carries a reference only: bucket, key, file name, content type and size. It never carries the bytes. Kafka messages have to stay small (the broker default is about 1 MB) and a file may be 10 MB, so the bytes go from S3 to the mail server just before the send, not through the topic.

The download happens after the dedupe claim and before SMTP. A duplicate whose row is already `SENT` or `FAILED` returns before that step and does not call S3.

### Guards

The configured bucket is the only one an event may name (`email-service.attachments.bucket`, default `email-attachments`). Any other bucket is a permanent failure.

Each publisher uploads under its own prefix, and the key must start with `<sourceService>/`. A key with an empty, `.` or `..` segment is refused too, so `order-service/../billing-service/file` cannot sneak out. This is permanent. The reason: there is one bucket and one IAM role that can read every prefix. The prefix is the only thing that ties an object to the publisher. Without it, `order-service` could attach `billing-service/payroll.csv` and mail it out. Kafka access control does not apply to S3 keys.

Size caps are 10 MB per file and 20 MB per email (`email-service.limits.max-attachment-bytes` and `max-attachments-total-bytes`). The parser adds up declared `sizeBytes` first. The download then reads the real size with `HeadObject` and checks it against both caps and, when `sizeBytes` is present, against that declaration. A mismatch or an over-cap object is permanent, and the body is not downloaded. The same caps are applied again while the bytes are copied, so an object that grows between the size check and the download cannot land a larger file on disk.

The copy uses one 8 KB buffer into a temp file. The file is what the mail library reads, and it can be read twice in the same send (a stream from S3 cannot be rewound). The file's name is a random id, not the publisher's file name. The directory is `email-service.attachments.temp-dir` (default `${java.io.tmpdir}/email-service-attachments`). The file is deleted when the send returns, including when the send throws. Files named `es-att-*` left by a crash are deleted at startup.

The file name on the message is sanitized: the last path segment only, with control characters, quotes, semicolons and slashes removed, so a name cannot inject a header. A content type is kept when it is a single `type/subtype` (`text/plain`, `text/csv`, `image/png`, `application/pdf`). Anything else, including a missing type, becomes `application/octet-stream`. The type is a label for the mail client. Nothing security-relevant branches on it. The part is base64. `DataHandler.writeTo` copies the file through an 8 KB buffer and does not run the text or image content handlers, so a PNG still previews and line endings stay as they were in S3.

Memory, measured through `SmtpEmailSender` into an SMTP server that discards the DATA bytes. Three sends at once, each with a 10,481,664-byte file. All three DATA commands overlapped, and about 43,032,000 bytes were received (the base64 expansion). Heap used, sampled every 5 ms, went from about 13.5 MB to about 26.2 MB. The growth was exactly 12 MiB on three runs. The same three-way send with 256 KB files grew by exactly 10 MiB, so the extra payload added about 2 MB of heap, not a copy of each file. The test fails if the growth reaches 16 MB, which is less than two of those files. The bulkhead still caps how many sends run at once (5 on a 4-instance split).

### Failures

S3 errors are temporary and go to the retry topics: throttling, HTTP 5xx, network errors, a missing `Content-Length`, and also `NoSuchKey` and `AccessDenied`. A publisher may upload the object after the event is already on the topic, and an IAM change can show up late. Retries give that time. When the retries are used up the event is dead-lettered, so a key that never appears does not retry forever.

A wrong bucket, a bad prefix, a size cap and a `sizeBytes` mismatch are permanent: dead letter and `FAILED`. None of these, and none of the S3 errors, count toward the SMTP circuit breaker. The download runs outside the breaker.

Objects are kept for 30 days by an S3 lifecycle rule. Terraform owns that rule, next to the bucket. This application does not expire objects.

### Try it locally

Start the stack. The LocalStack init hook creates `email-attachments`. Upload a file under `order-service/`, then publish the sample. `sizeBytes` is omitted in the sample so any small file matches; a declared size that does not match the object fails permanently.

```bash
docker compose up -d --wait --wait-timeout 180
docker compose exec -T localstack awslocal s3 ls
scripts/upload-attachment order-service samples/receipt.txt receipt.txt
scripts/upload-attachment order-service samples/dot.png dot.png
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

In another terminal:

```bash
scripts/publish samples/with-attachment.json
curl -s localhost:8025/api/v1/messages
docker compose exec -T postgres \
  psql -U emailservice -d emailservice \
  -c "SELECT event_id, status FROM send_status WHERE event_id = 'sample-attachment-1';"
```

The Mailpit message has `receipt.txt` (`text/plain`) and `dot.png` (`image/png`). The row is `SENT`.

An event whose key is `billing-service/...` is permanent. Nothing is mailed. The dead letter topic has the record:

```bash
scripts/publish samples/attachment-other-prefix.json
scripts/read-topic email.dlt
```

Production uses the default credential chain (the ECS task role). The `local` profile sets the LocalStack endpoint, path-style URLs, and the dummy keys `test` / `test`. Those keys are rejected unless an endpoint is set, and an endpoint is rejected without them. The default configuration stores no keys.

## Failures and retries

SMTP reply codes have three digits. A code starting with 4 means the server refused the message for now and it is worth trying again (the mailbox is busy, or the server asked us to come back later). A code starting with 5 means the server rejected the message and will reject the same message again (no such recipient, or a policy refusal). Connection failures and timeouts are treated like a 4xx: the message never reached a decision. Validation failures, a rejected recipient, an oversized attachment, a bad attachment reference, an S3 error (temporary), and template errors follow the table in the design. S3 errors do not open the circuit breaker.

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

Kafka has no delay, so each wait is its own topic. The retry consumer does not sleep. Sleeping would block every later event on that partition, and a one-hour sleep is longer than Kafka allows between polls. It pauses only that partition until the due time in the header, then republishes the original JSON to the main topic that matches the event's priority (`high` goes to `email.events.high`, anything else to `email.events.normal`). The body is not modified. Attempt count, due time, reason, classification and the original topic travel in headers.

Jitter spreads each delay by ±20% so a burst of failures does not retry in the same instant. The delays and the jitter ratio are configuration, so tests use short delays. Unknown failures use the same topics, but only up to `max-unknown-attempts` (default 3).

The dead letter topic is for the team to inspect and replay. Nothing consumes it. A row is `FAILED` when there was an id to store. An event with no usable id is still published there, with no status row, so it does not block the partition. Replay is a new publish of the same value to the main topic.

A crash after the broker has the retry or dead-letter record and before the offset commit can publish a second copy. That is visible. The service does not drop the event, and it does not dead-letter an event when the database or Kafka publish failed.

Each send failure is classified with a flag, `circuitBreakerSignal`. The breaker in [Protection](#protection) counts only the failures that raise it. When the mail server is failing every send, the main listener pauses and later events stay on the main topic. One bad address does not raise the flag.

Headers:

| Header | Meaning |
| --- | --- |
| `email-attempt` | Retry-topic publishes already done. `1` on the first retry topic. `3` on a dead letter after all three retries. `0` when the first failure was permanent. |
| `email-due-at` | Epoch millis when the retry consumer may republish. Only on a retry topic. |
| `email-failure-reason` | Why it failed. Addresses are masked. |
| `email-failure-bucket` | `TEMPORARY`, `PERMANENT`, or `UNKNOWN`. |
| `email-failure-kind` | Which row of the classification table matched, such as `SMTP_4XX` or `REJECTED_RECIPIENT`. |
| `email-smtp-reply` | The SMTP reply code, omitted when there was none. |
| `email-original-topic` | The main topic the publisher used. |
| `email-dead-lettered-at` | Epoch millis. Only on the dead letter topic. |

To print dead-letter or retry records locally, including headers:

```bash
scripts/read-topic email.retry.30s
scripts/read-topic email.dlt
```

Retry settings live under `email-service.retry` in `application.yml`. Defaults: `delay-30s` 30 seconds, `delay-5m` 5 minutes, `delay-1h` 1 hour, `jitter-ratio` 0.2, `max-unknown-attempts` 3.

## Protection

The mail server allows 50 emails per second and 20 SMTP connections, for the whole service. The task count is fixed at 3 or 4, with no autoscaling, so each process takes a static slice: `total / instances`, rounded down.

| Instances | Emails per second | SMTP connections |
| --- | --- | --- |
| 4 | 12 | 5 |
| 3 | 16 | 6 |

There is no shared Redis limiter. If an instance dies, its slice sits unused until the instance count in configuration changes. Set `email-service.capacity.rate-per-second` or `email-service.capacity.connections` to override one number. Startup logs both the derived slice and the effective one.

The normal, high and retry listeners use different consumer groups, `{prefix}-normal`, `{prefix}-high` and `{prefix}-retry`. The prefix (`email-service.consumer-group-prefix`, default `email-service`) is the only group setting. Sharing one group made either container's start rebalance the other.

### Rate limiter

Just before SMTP, the send takes one permit. Resilience4j refills a fixed count at the start of each second and does not save unused permits. A classic token bucket would add permits steadily and allow a saved burst. This is that idea with a stricter refill: at most `rate` sends begin in any one second. A caller waits up to `email-service.protection.permit-timeout` (default 1 second). If no permit arrives, the event is left uncommitted. That is not a send failure, so it does not go to a retry topic or the dead letter topic, and no status row is written. Kafka delivers it again. High priority takes the next permit ahead of normal when both are waiting. See [Priority](#priority).

A bulkhead caps concurrent SMTP calls at the pool size, for both priorities together, and the Simple Java Mail pool uses that same number. Listener concurrency (`email-service.protection.listener-concurrency`, default 1) is how many threads read `email.events.normal`. `email-service.protection.high-listener-concurrency` (default 1) is the same for `email.events.high`. Keep each at or below that topic's partition count (12 normal and 3 high in the local stack). Extra threads still share the one pool.

## Priority

High priority is for time-sensitive mail such as one-time passwords and password resets. Kafka reads a partition in order, so high and normal cannot share a topic: a high event would sit behind bulk mail. Publishers write high mail to `email.events.high` with `"priority": "high"`. A missing priority means normal, and the field has to match the topic. High on the normal topic is a permanent failure. Normal on the high topic is the same.

Who may publish there is a Kafka ACL, not a check in this service. The platform grants `WRITE` on `email.events.high` only to the services that send that mail (for example the auth service). Other publishers get `WRITE` on `email.events.normal` only. This service's consumer-group prefix needs `READ` on both topics, the three retry topics, and `WRITE` on the retry topics and the dead letter topic. A publisher that does not have the high-topic ACL cannot exceed its level, whatever it puts in the JSON.

The high listener uses group `{prefix}-high` and its own thread count. It runs the same processor as the normal listener. A retried high event is published back to `email.events.high`, not the normal topic, so it does not wait behind bulk mail. The circuit breaker pauses and resumes both listeners together. The retry listener stays up; it only republishes.

### Permit gate

There is still one rate limiter per instance. Listener threads do not call it. They wait on a gate. One dispatcher thread is the only caller of the limiter. When a permit arrives, it goes to the high event that has been waiting longest. If no high event is waiting, it goes to the oldest normal event. So:

- While high events are waiting, a normal event does not take a permit ahead of them.
- When high is idle, normal uses the full instance rate. High does not reserve permits it is not waiting for.
- A trickle of high mail below the rate takes one permit per waiting event. Normal takes the rest, so it is not stopped.

The total cannot exceed the instance rate, because the limiter is unchanged. The bulkhead and the SMTP pool are also shared.

The permit timeout is unchanged. A thread that waits longer than `email-service.protection.permit-timeout` leaves the queue. The processor writes no status row and does not commit the offset. Kafka delivers the event again. That is a delay, not a failure, not a retry, and not a deferral.

```bash
scripts/publish samples/high-otp.json email.events.high
```

## Per-service fairness

The service counts accepted sends per `sourceService` on this instance, in a window (`email-service.fairness.window`, default 1 minute). The same count is the `email.service.sends` counter; `increase(...[1m])` is the per-minute view. The cap on the metric tag is the same 50-name cap as the other publisher tags.

Capacity for the window is this instance's emails per second times the window length. At the default 12 per second and one minute, that is 720. A service that is the only sender in the window may use all of it, so one publisher under normal load is not slowed. When a second service has also sent in that window, each service may use its share of the capacity. The default share is `email-service.fairness.default-share` (0.5). A map overrides it per service:

```yaml
email-service:
  fairness:
    default-share: 0.5
    window: 1m
    shares:
      billing-service: 0.8
```

`1.0` turns deferral off. A share has to be in `(0, 1]`.

Over the share, the event is deferred, not dropped and not failed. The processor writes the PENDING row (or leaves the existing one), publishes the original JSON to `email.retry.30s` with header `email-deferral: fairness`, and commits the offset. It does not take a rate-limiter permit, so a flood of deferred events does not spend the rate another service needs. It does not increment `email-attempt`, does not touch the failure counters, and logs `deferred` rather than `retried` or `failed`. The retry listener waits out the 30-second delay and puts the event back on its main topic. If the service is still over its share, it is deferred again. When the window rolls, or the other traffic stops, the event is sent. The row stays PENDING until that send.

The listener does not sleep, so the next event on the same partition — another service's mail — is handled immediately.

High priority is not deferred, and it does not count as the "second service" that turns the cap on. An OTP must not wait 30 seconds, and one password reset must not cut a bulk sender in half. A high publisher that floods still has first claim on permits. If that is wrong, remove its `WRITE` ACL on the high topic.

Deferral only slows a publisher. The design's durable fix for a service that should send more than its share, for a long time, is to move it off the shared topic. Give it a topic only it can write (ACL), a consumer group of its own, and a rate slice of its own. Raising the normal topic's partition count does not isolate it: the message key is the event id, so one service's mail already spreads across every partition. This service does not create per-publisher topics. `fairness.shares` is the temporary valve while that topic is being added.

### Circuit breaker

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Open: systemic failures reach the threshold
  Open --> HalfOpen: open wait elapses
  HalfOpen --> Closed: the one test email is accepted
  HalfOpen --> Open: the test email fails
```

Closed is normal sending. The breaker counts only failures that point at the server: connection errors, timeouts, and generic 4xx or 5xx. A rejected recipient, a bad event, and a template error do not count. Open means calls are refused before SMTP, and the normal and high listeners are paused so events wait on their topics. The retry listener keeps running. Half-open lets one test email through (default every 30 seconds, `open-wait`). Success closes the breaker and both listeners resume. Failure opens it again.

The window is the last 10 calls (`sliding-window-size`). The breaker will not open before 3 calls (`minimum-number-of-calls`). Three systemic failures in a row are a 100 percent failure rate, which is above the 50 percent threshold, so the breaker opens on the third. Those three were real attempts: a generic 5xx is dead-lettered, a connection error goes to a retry topic. Replay the dead-lettered ones from `email.dlt` after the server recovers. A 5xx that hits every email is treated as the server being down, so it does open the breaker. The same 5xx aimed at one rejected recipient does not.

A permit timeout and a call the breaker refuses (`CallNotPermittedException`) are not send failures. The offset is not committed.

`/actuator/health` stays on the application port and does not look at the breaker. An open breaker does not mark it DOWN. ECS would replace the task during a mail outage, and the replacement would fail the same way. The process is up. An open breaker is an alert, not a failed health check. Prometheus is on a second port. See [Observability](#observability).

### Watch the breaker locally

Stop Mailpit, then publish several events (five is enough; the third systemic failure opens the breaker and later ones stay on the topic):

```bash
docker compose stop mailpit
scripts/publish samples/full-content-valid.json
```

Use a new event id for each publish. The log shows `circuit breaker CLOSED_TO_OPEN` and `pausing the normal and high listeners`. Lag on the normal group is the events still waiting:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group email-service-normal
```

Start Mailpit. Within about 30 seconds the log shows the breaker leaving OPEN, the listener resuming, and the waiting mail arriving. Events that were already attempted can arrive via `email.retry.30s`. Each event ends as one Mailpit message and a `SENT` row.

```bash
docker compose start mailpit
curl -s localhost:8025/api/v1/messages
```

## Observability

### Logs

Production writes one JSON object per line, using Spring Boot's built-in `logstash` formatter (`logging.structured.format.console=logstash`). Each object has `@timestamp`, `message`, `logger_name`, `level`, the MDC fields, and any key-value pairs from that line. No extra encoder library.

The `local` profile turns structured logging off and prints one readable line, with the MDC map and the key-value pairs at the end. To see the production JSON locally:

```bash
LOGGING_STRUCTURED_FORMAT_CONSOLE=logstash ./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

MDC (mapped diagnostic context) is a small map stored on the thread. Every log line written on that thread copies the map in, so the ids do not have to be repeated in the message. At the start of each event, on the main topics and on the retry topic, the service puts in:

| Field | When it is set |
| --- | --- |
| `eventId` | always; the Kafka key if the body has no usable id |
| `sourceService` | always; empty when the event has none |
| `correlationId` | always; empty when the event has none |
| `templateId` | only when the event names a template |

The map is cleared when handling finishes, including when the method throws and when a retry is republished. The next event on the same thread does not keep the previous ids.

Each state is one line, and the message is the state name: `received`, `validated`, `rendered`, `sent`, `failed`, `retried`, `deferred`, `dead lettered`, `refused-by-breaker`, `no-permit`. A failure also has `reason`, `smtpReply` (the code, or `-`), and `bucket` (`TEMPORARY`, `PERMANENT`, or `UNKNOWN`). A retry also has `attempt` and `nextTopic`. A deferral has `nextTopic` and is not a failure.

Recipient addresses are masked (`g***@example.com`), including addresses that appear inside a failure reason. The body, the rendered output, the template data, and attachment bytes are not logged.

### Metrics

Micrometer meters, scraped by Prometheus. Where a meter is tagged `sourceService`, the value is whatever the publisher wrote. Each distinct value is its own time series, so a publisher that invents a new name per event would fill the metrics backend. After `email-service.observability.max-source-services` names (default 50), further names are recorded as `other`. Names already accepted stay themselves. A blank name is `unknown`.

| Meter | Prometheus name | Type | Tags | Meaning |
| --- | --- | --- | --- | --- |
| `email.send` | `email_send_total` | counter | `sourceService`, `priority` (`high` or `normal`) | Accepted SMTP sends. The send rate. |
| `email.service.sends` | `email_service_sends_total` | counter | `sourceService` | Accepted SMTP sends per publisher. The per-minute count is `increase(email_service_sends_total[1m])`. Always on, including high priority. |
| `email.smtp` | `email_smtp_seconds_bucket`, `_count`, `_sum`, `_max` | histogram timer | `sourceService`, `outcome` (`success` or `failure`), `priority` (`high` or `normal`) | How long the SMTP call took. Buckets are on, so a p95 is possible. The trace span is also called `email.smtp`. The observation that creates the span is named `smtp.call` and is denied, so it is not exported. One name for both made Micrometer keep only a timer tagged `error` and drop this histogram. |
| `email.failure` | `email_failure_total` | counter | `bucket`, `sourceService` | Failures split into `TEMPORARY`, `PERMANENT`, and `UNKNOWN`. |
| `email.dlt` | `email_dlt_total` | counter | none | Events published to the dead letter topic. Nothing consumes that topic, so this is not a lag. |
| `email.send.failure.rate` | `email_send_failure_rate_percent` | gauge | none | Percent of SMTP outcomes that failed in the last 60 seconds on this instance. The Prometheus name ends in `_percent` because the meter's base unit is `percent`. |
| `email.circuit.breaker.open` | `email_circuit_breaker_open` | gauge | `breaker=smtp` | 1 when the breaker is OPEN, 0 when it is closed or half-open. |
| `email.consumer.lag` | `email_consumer_lag` | gauge | `topic=normal` or `high` | End offset minus the group's committed offset. `topic=high` is the `{prefix}-high` group on `email.events.high`. |
| `email.retry.depth` | `email_retry_depth` | gauge | `topic=retry-30s`, `retry-5m`, or `retry-1h` | The same measurement on the retry group. |

Render and the S3 download also export the timers Micrometer creates for those observations: `email_render_seconds` and `email_s3_seconds` (count, sum, and max, tag `error` only, no histogram buckets), plus the long-task timers `email_render_active_seconds` and `email_s3_active_seconds`. No second meter is registered under those names, so they do not collide.

The three production alarms (Terraform, another branch) read CloudWatch, not Prometheus. The CloudWatch registry is off unless `management.cloudwatch.metrics.export.enabled=true`. The namespace is `management.cloudwatch.metrics.export.namespace` (default `email-service`). Micrometer appends `.value` to a gauge and `.count` to a counter, so the alarm metrics are:

| Alarm | CloudWatch metric | Dimensions | Reading |
| --- | --- | --- | --- |
| Breaker open | `email.circuit.breaker.open.value` | `breaker=smtp` | Gauge. 1 means open. Alarm at `>= 1`. |
| Dead letters per minute | `email.dlt.count` | none | Counter. Use the per-step delta, not the lifetime total. |
| Send failure rate | `email.send.failure.rate.value` | none | Gauge, percent, last 60 seconds on this instance. |

A lifetime ratio would not match a per-minute alarm. The same numbers can be rebuilt in CloudWatch metric math as `100 * DIFF(email.failure) / (DIFF(email.failure) + DIFF(email.send))` if a gauge on one instance is the wrong shape. The gauge is what this service publishes.

### Where metrics are exposed

The API gateway and the internal load balancer forward every path on the application port, so `/actuator/prometheus` cannot live there. Health has to stay on that port, because that is what the load balancer calls. The process opens a second connector on `email-service.observability.metrics-port` (default 8081). Same application, two ports. The load balancer does not route to 8081.

On port 8080, `/actuator/health` is open and `/actuator/prometheus` is refused (401 without a token, 403 with one). On port 8081, only `/actuator/prometheus` is open. Setting `management.server.port` was not used, because that would move health off the application port as well.

Local Prometheus scrapes `host.docker.internal:8081`. The app runs on the host, not in Compose.

### Alerts

The service publishes to one SNS topic, `email-service.observability.alert-topic-arn`. An empty ARN disables the path. Publishing uses the AWS SDK default credential chain (the task role in production). It does not call the mail server. A failed or slow publish is logged and dropped. It does not fail the send and it does not hold the listener. The call has a 2 second timeout and runs on one background thread. A full queue (32) drops the alert.

Coalescing, so a burst is not one message per event:

- Circuit breaker: one alert when it opens, one when it closes. Half-open does not send another. Subjects: `circuit breaker open`, `circuit breaker closed`.
- Dead letters: the first event in a quiet period is published immediately, with a count of 1. Further events inside `email-service.observability.alert-window` (default 1 minute; 15 seconds in the local profile) only add to a count. When the window has elapsed, one alert carries that leftover count. A burst is at most two alerts, a window apart. Subject: `dead letter`. The text is `N email event(s) reached the dead letter topic`.

Alert text has no recipient address and no body.

In AWS the topic fans out to Teams (that subscription is Terraform, not this service). CloudWatch alarms on the three metrics above go to SNS the same way, from the alarm, not from the app.

Locally the topic is LocalStack. `scripts/create-alerts.sh` creates `email-service-alerts` and an SQS queue of the same name subscribed to it. After a dead-lettered event (for example `samples/invalid-missing-to.json`):

```bash
docker compose exec localstack awslocal sqs receive-message \
  --queue-url http://localhost:4566/000000000000/email-service-alerts
```

The first dead letter publishes immediately. A second one in the same window shows up after the local window (15 seconds), as a count.

### Tracing

Micrometer Tracing with the OpenTelemetry bridge. Spans go to Jaeger over OTLP (`management.otlp.tracing.endpoint`, default `http://localhost:4318/v1/traces`).

The trace id is not in the JSON. It is a Kafka header named `traceparent` (the W3C form: version, trace id, parent span id, flags). The listener is in an observation, so it reads that header and starts its span in the same trace. The Kafka template is also in an observation, and the retry publisher writes `traceparent` from the span that is handling the event. A retry, and the later republish to the main topic, stay on the publisher's trace.

Render, the S3 download, and the SMTP send are child spans named `email.render`, `email.s3`, and `email.smtp`.

Sampling is `management.tracing.sampling.probability`. Production default is `0.1` (about 5 traces a second at 50 emails a second). The local profile sets `1.0` so one send is visible. A sampled incoming `traceparent` is kept.

Actuator requests on either port are left out of tracing. A request whose path starts with `/actuator` is skipped, including the security observations created while that request is on the thread, so a Prometheus scrape on 8080 or 8081 does not become a trace. Scheduled tasks are left out the same way (`task ...` and `tasks.scheduled...`): the alert flush and the lag probe. Skipping the observation exports no span. The jobs still run, still log, and still update the lag gauges and publish alerts. HTTP API requests and the Kafka event spans stay in tracing and follow the sample rate above.

### Look locally

With the compose stack and the app on the `local` profile:

| What | Where |
| --- | --- |
| Grafana, dashboard "Email service" | http://localhost:3000 (admin/admin; anonymous viewers can open it) |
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
curl -sG http://localhost:16686/api/v3/traces \
  --data-urlencode 'query.serviceName=email-service' \
  --data-urlencode 'query.startTimeMin=2026-12-16T00:00:00Z' \
  --data-urlencode 'query.startTimeMax=2026-12-17T23:59:59Z' \
  --data-urlencode 'query.searchDepth=20'
```

Jaeger 2.23 serves traces on `/api/v3`, not the older `/api/traces` path. The UI is still http://localhost:16686. The consumer span is named `<topic> receive` (for example `email.events.normal receive`). Render, S3 and SMTP are child spans `email.render`, `email.s3` and `email.smtp`.

The dashboard has send rate, SMTP latency (p95), failures by bucket, the dead-letter count, consumer lag and retry depth, and whether the breaker is open. The latency panel is `histogram_quantile(0.95, sum by (le) (rate(email_smtp_seconds_bucket{outcome="success"}[5m])))`, the p95 of successful SMTP calls over the last 5 minutes. When nothing was sent in that window the quantile is undefined and the panel shows a gap, which is the honest answer: there was no latency to measure. (A quantile over all buckets since start-up would never be empty, but it would also hide a recent slowdown behind hours of history.)

## REST API

Publishers poll for results. There is no callback. A bearer token is a string the caller puts in the `Authorization` header on every request (`Authorization: Bearer <token>`). It is not a password and there is no session cookie.

The token is a JWT: three parts (header, claims, signature) separated by dots. The signature is how the service knows an issuer wrote the claims and that nobody edited them. This service is a resource server. It does not log the caller in. It checks the token and reads the caller's name from a claim.

The company gateway checks the token once at the edge. This service checks it again. The gateway's check is not a promise that every request arrived through the gateway, and a token the identity provider minted for some other API is still a valid signature. The second check is what makes the token mean "this caller, for this API":

- `iss` is who minted the token. Production must set `spring.security.oauth2.resourceserver.jwt.issuer-uri`. That is the environment variable `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI`. It is required even when `jwk-set-uri` supplies the signing keys. A key set proves the signature. It does not prove the issuer named in the token. A token whose `iss` is missing or different is 401.
- `aud` is which API the token was minted for. Production must set `email-service.security.audience` (environment variable `EMAIL_SERVICE_SECURITY_AUDIENCE`). There is no default. A token for another audience, or a token with no `aud`, is 401. Startup fails if an issuer or a JWK set is configured and the audience is missing.
- Expiry and not-before are checked as well.

```yaml
spring.security.oauth2.resourceserver.jwt.issuer-uri: https://login.example.com/
email-service.security.audience: email-service
```

`jwk-set-uri` is optional. When it is set, the keys come from that URL and `iss` is still checked against `issuer-uri`. When only `issuer-uri` is set, the service learns the key URL from the issuer's discovery document. That fetch happens on the first request, not at startup. An identity-provider blip during a deploy does not crash the process, so ECS does not restart the task in a loop. A request during the blip fails, and the next request tries discovery again.

The default configuration has no issuer, no audience and no signing key. The process refuses to start, so an unsigned token cannot be accepted by accident. The `local` profile sets `email-service.security.dev-hmac-secret` and `email-service.security.audience` (`email-service`). `scripts/mint-token` signs with that key and that audience. `--audience other-api` mints a token this service rejects. Do not deploy the key. Dev tokens are not issuer-checked: there is no identity provider on a laptop, and the shared secret is the trust. Audience is still required, so local behaves like production on that check.

The claim that names the calling service is `email-service.security.service-name-claim` (default `service_name`). A token without it is 401: the signature may be valid, but the service still does not know who is calling.

| Method and path | Who | Success | Errors |
| --- | --- | --- | --- |
| `GET /emails/{eventId}/status` | The event's source service | 200, one status row | 401 bad token, 404 unknown or not yours, 429 |
| `GET /emails/failures?from=&to=&status=&page=&size=` | The caller, for its own rows only | 200, one page | 400 bad query, 401, 429 |
| `POST /templates/{templateId}/versions` | Owning service. The first call claims the id | 201 and `Location` | 400 invalid template, 401, 409 id taken by another service |
| `GET /templates/{templateId}/versions/{version}` | Owning service | 200, the stored version | 400 bad id or version, 401, 404 missing or not yours |
| `POST /templates/{templateId}/versions/{version}/preview` | Owning service | 200, rendered subject, HTML and text | 400 missing variables or a bad render, 401, 404 missing or not yours |
| `GET /actuator/health` | Anyone, no token | 200 `{"status":"UP"}` | |

Template GET and preview use one 404 for a missing version and for another service's template (`No template for that id and version.`). Registration is the exception: 409 tells the caller the id is already claimed, without naming the owner. Template routes are not on the poll limiter. Details and curl examples are in [Templates](#templates).

A non-owner and an unknown event id both get 404 with the same problem body (`No status for that event.`). The response does not say whether some other service has that id.

Status values in the JSON are `PENDING`, `SENT` and `FAILED`. `updatedAt` is when the status last changed. `createdAt` is when the row was claimed. `failureReason` is null unless the row is `FAILED`. `SENT` means the mail server accepted the message, not that the inbox has it.

`from` and `to` are required ISO-8601 instants, inclusive. `to - from` may be at most 7 days (`email-service.api.max-range`). Omit `status` and the filter is `FAILED`. `PENDING` and `SENT` are allowed, so a publisher can look for stuck sends. `page` starts at 0. `size` defaults to 50 and must be from 1 to 100. Rows are newest `updatedAt` first, then `event_id`, so a tie does not jump between pages. The page has no total count. A full page means ask for the next one. The query is this caller's `source_service` plus the `updated_at` range, which is the `(source_service, updated_at)` index.

Errors are RFC 7807 problem documents (`application/problem+json`): 400 bad parameters, 401 missing or invalid token, 404 as above, 429 when the caller is over its poll limit. 429 includes `Retry-After` (the limit's refresh period, default 1 second).

Each calling service gets 10 polls per second (`email-service.api.permits-per-period` per `limit-refresh`). Unused permits are not saved. Another service has its own bucket. Poll with backoff. On 429, wait at least `Retry-After` and slow down. Do not tight-loop.

Rows last 30 days (`email-service.retention.period`), measured from `updated_at`. A job runs every hour on every instance. One instance takes a Postgres advisory lock and deletes; the others skip that run. Deletes are 1000 rows at a time (`batch-size`), each statement its own commit, so a purge does not hold row locks across the whole table. Young `PENDING` rows stay, including one created weeks ago and updated by a retry yesterday. `PENDING` rows whose last update is older than 30 days are deleted along with old `SENT` and `FAILED` rows. A send still pending after the retention window is abandoned, and keeping it would grow the table without a bound. During those 30 days, `status=PENDING` finds stuck events.

Mint a token and call the API (the app listens on port 8080):

```bash
TOKEN=$(scripts/mint-token order-service)
# scripts/mint-token order-service --audience other-api   # 401: wrong aud
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/emails/sample-full-content-1/status
curl -sS -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8080/emails/failures?from=2026-12-16T00:00:00Z&to=2026-12-18T00:00:00Z"
curl -sS -H "Authorization: Bearer $(scripts/mint-token billing-service)" \
  http://localhost:8080/emails/sample-full-content-1/status
curl -sS -o /dev/null -w '%{http_code}\n' \
  http://localhost:8080/emails/sample-full-content-1/status
curl -sS http://localhost:8080/actuator/health
```

Adjust `from` and `to` so they cover today and stay within 7 days. The billing-service call is 404. The call with no token is 401.

## Local setup

Prerequisites: Java 21, Docker, and Python 3 (the publish script uses it). The Maven wrapper is in the repo, so a separate Maven install is only needed if you regenerate the wrapper.

From the repo root:

```bash
docker compose up -d --wait --wait-timeout 180
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

Wait until `docker compose ps` shows every container healthy before starting the app. `kafka-init` creates the topics and then stays running so Compose can report it healthy.

In another terminal:

```bash
scripts/publish samples/full-content-valid.json
```

The message key is the `eventId`. The default topic is `email.events.normal`.

Open Mailpit at http://localhost:8025. You should see one message from `notification@companyname.com` to `ganesh@example.com`. The same check from the API:

```bash
curl -s localhost:8025/api/v1/messages
```

The status row:

```bash
docker compose exec -T postgres \
  psql -U emailservice -d emailservice \
  -c "SELECT event_id, status, failure_reason FROM send_status;"
```

`sample-full-content-1` should be `SENT`. Publishing `samples/invalid-missing-to.json` records a `FAILED` row and does not send mail.

Stop the app with Ctrl-C, then:

```bash
docker compose down -v
```

### Ports

| Service | Address | What it is for |
| --- | --- | --- |
| App API | http://localhost:8080 | status API and `/actuator/health`. Prometheus on this port is refused |
| App metrics | http://localhost:8081 | `/actuator/prometheus`, scraped by Prometheus. Not routed by the API load balancer |
| Kafka | `localhost:9092` | The app and `scripts/publish` |
| Postgres | `localhost:5432` | database `emailservice`, user and password `emailservice` |
| Mailpit | SMTP `localhost:1025`, web http://localhost:8025 | the local mail server |
| LocalStack | http://localhost:4566 | S3, for the attachments slice. Image `localstack/localstack:4.14.0`: later images exit unless `LOCALSTACK_AUTH_TOKEN` is set |
| Jaeger | http://localhost:16686 | traces. OTLP HTTP is `localhost:4318` |
| Prometheus | http://localhost:9090 | scrapes the app on host port 8081 |
| Grafana | http://localhost:3000 | user `admin`, password `admin`. Anonymous viewers can open the provisioned dashboard |

These passwords are for the local stack only. Production reads the mail password from Secrets Manager and does not store keys for S3.

Topic partition counts, set for a laptop and matching the design's shape: `email.events.normal` 12, `email.events.high` 3, each retry topic 3, `email.dlt` 3. Retention on the local broker is 30 days.

## Tests

Tests start their own Kafka and Postgres with Testcontainers. Delivery tests use GreenMail. Failure tests use a small in-process SMTP server that can reply with a chosen code. Docker must be running. The compose stack must not be.

```bash
./mvnw verify
```

## Project layout

```
src/main/java/com/company/emailservice/
  config/          typed settings, Kafka commits, SMTP pool, capacity split, JWT
  api/             status polling and the template registry
  event/           schema validation, code rules, HTML sanitizing, attachment references
  template/        immutable versions, Handlebars rendering, render cache
  attachment/      S3 download, size caps, temp files, MIME file names
  failure/         classification, retry topics, dead letter topic
  status/          send_status row, dedupe insert, 30 day expiry
  send/            SMTP, rate limiter, bulkhead, circuit breaker
  observe/         structured logs, meters, SNS alerts, topic lag
  consumer/        normal-topic listener and the per-event flow
src/main/resources/schemas/email-event.schema.json
src/main/resources/db/migration/   Flyway: send_status, then template_owner and template_version
src/test/java/                     Testcontainers and GreenMail
docker-compose.yml                 Kafka, Postgres, Mailpit, LocalStack, Jaeger, Prometheus, Grafana
scripts/publish                    send one event file
scripts/read-topic                 print a topic, including headers
scripts/mint-token                 print a one-hour dev JWT for the local API
scripts/register-template          register one template version as a service
scripts/create-topics.sh           the six topics, used by compose
scripts/create-bucket.sh           LocalStack ready-hook for the attachments bucket
scripts/create-alerts.sh           LocalStack ready-hook for the alert topic and its queue
scripts/upload-attachment          upload a local file to <service>/<name>
samples/                           full-content, high-priority, template, invalid, and attachment events
```

Packages are by feature, not by layer. The base package is `com.company.emailservice`.

## Configuration

Topic names, limits, timeouts, SMTP settings, retry delays and the template cache are `email-service.*` in `application.yml`. Defaults match the design table. The render cache holds 500 versions (`email-service.templates.cache-size`). A subject template is at most 500 characters (`max-subject-chars`). The plain-text body cap is 512000 bytes (`max-text-bytes`), the same 500 KB as HTML. The `local` profile points at the compose ports on localhost. The producer uses `acks=all` and idempotence, and gives up a metadata wait after 10 seconds so a down broker redelivers the event instead of pinning the listener.

The HTML body limit is 500 KB measured as 512000 bytes (`500 * 1024`). Connect timeout defaults to 5 seconds and read timeout to 10 seconds; the design requires the timeouts and does not pick the numbers. Each instance's SMTP pool is the capacity split: 5 connections when four instances share the server's 20. The pool size is set by `email-service.capacity` (see "Protection").

Observability settings are `email-service.observability.*` (source-service cap, alert topic, coalesce window, lag interval, metrics port). Tracing sample rate is `management.tracing.sampling.probability` (0.1 in production, 1.0 locally). CloudWatch export is `management.cloudwatch.metrics.export.enabled`, default false. Fairness settings are `email-service.fairness.*` (default share, window, per-service overrides). See [Observability](#observability) and [Per-service fairness](#per-service-fairness).

Production environment variables, MSK IAM, the SCRAM alternative, SMTP TLS, and the 60 second shutdown are in [docs/configuration.md](docs/configuration.md). The image is the root `Dockerfile` (`EXPOSE 8080 8081`, `curl` for the ECS health check).
