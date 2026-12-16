# Email service

Other services publish an email event to Kafka. This service validates it, sends it through the company mail server, and records whether the send worked. Publishers own consent and unsubscribes. This service does not look up users.

This repository is slices 1 to 6 of the design in `docs/design.md`: full-content and template mail on the normal topic, with dedupe, retries, a dead letter topic, a per-instance rate limit, a circuit breaker that pauses the main listener, a status API, S3 attachments, and a template registry. Tracing and the high-priority consumer are not built yet. The project layout and the local stack already have a place for them.

## Architecture

```mermaid
flowchart LR
  publisher[Publishing service] -->|email.events.normal| kafka[Kafka]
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

The normal listener and the retry listener use different consumer groups, `{prefix}-normal` and `{prefix}-retry`. The prefix (`email-service.consumer-group-prefix`, default `email-service`) is the only group setting. Slice 8 adds `{prefix}-high`. Sharing one group made either container's start rebalance the other.

### Rate limiter

Just before SMTP, the send takes one permit. Resilience4j refills a fixed count at the start of each second and does not save unused permits. A classic token bucket would add permits steadily and allow a saved burst. This is that idea with a stricter refill: at most `rate` sends begin in any one second. A caller waits up to `email-service.protection.permit-timeout` (default 1 second). If no permit arrives, the event is left uncommitted. That is not a send failure, so it does not go to a retry topic or the dead letter topic, and no status row is written. Kafka delivers it again. Slice 8 will let high priority take permits first. The call already passes the priority.

A bulkhead caps concurrent SMTP calls at the pool size, and the Simple Java Mail pool uses that same number. Listener concurrency (`email-service.protection.listener-concurrency`, default 1) is how many threads read `email.events.normal`. Keep it at or below that topic's partition count (12 in the local stack). Extra threads still share the one pool.

### Circuit breaker

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Open: systemic failures reach the threshold
  Open --> HalfOpen: open wait elapses
  HalfOpen --> Closed: the one test email is accepted
  HalfOpen --> Open: the test email fails
```

Closed is normal sending. The breaker counts only failures that point at the server: connection errors, timeouts, and generic 4xx or 5xx. A rejected recipient, a bad event, and a template error do not count. Open means calls are refused before SMTP, and the main listener is paused so events wait in `email.events.normal`. The retry listener keeps running. Half-open lets one test email through (default every 30 seconds, `open-wait`). Success closes the breaker and the listener resumes. Failure opens it again.

The window is the last 10 calls (`sliding-window-size`). The breaker will not open before 3 calls (`minimum-number-of-calls`). Three systemic failures in a row are a 100 percent failure rate, which is above the 50 percent threshold, so the breaker opens on the third. Those three were real attempts: a generic 5xx is dead-lettered, a connection error goes to a retry topic. Replay the dead-lettered ones from `email.dlt` after the server recovers. A 5xx that hits every email is treated as the server being down, so it does open the breaker. The same 5xx aimed at one rejected recipient does not.

A permit timeout and a call the breaker refuses (`CallNotPermittedException`) are not send failures. The offset is not committed.

`/actuator/health` is the only actuator endpoint for now. An open breaker does not mark it DOWN. ECS would replace the task during a mail outage, and the replacement would fail the same way. The process is up. An open breaker is an alert, not a failed health check. Metrics arrive in slice 7.

### Watch the breaker locally

Stop Mailpit, then publish several events (five is enough; the third systemic failure opens the breaker and later ones stay on the topic):

```bash
docker compose stop mailpit
scripts/publish samples/full-content-valid.json
```

Use a new event id for each publish. The log shows `circuit breaker CLOSED_TO_OPEN` and `pausing the main listener`. Lag on the normal group is the events still waiting:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group email-service-normal
```

Start Mailpit. Within about 30 seconds the log shows the breaker leaving OPEN, the listener resuming, and the waiting mail arriving. Events that were already attempted can arrive via `email.retry.30s`. Each event ends as one Mailpit message and a `SENT` row.

```bash
docker compose start mailpit
curl -s localhost:8025/api/v1/messages
```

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
| App | http://localhost:8080 | status API and `/actuator/health`, once the process is running |
| Kafka | `localhost:9092` | The app and `scripts/publish` |
| Postgres | `localhost:5432` | database `emailservice`, user and password `emailservice` |
| Mailpit | SMTP `localhost:1025`, web http://localhost:8025 | the local mail server |
| LocalStack | http://localhost:4566 | S3, for the attachments slice. Image `localstack/localstack:4.14.0`: later images exit unless `LOCALSTACK_AUTH_TOKEN` is set |
| Jaeger | http://localhost:16686 | traces, for the observability slice |
| Prometheus | http://localhost:9090 | metrics, for the observability slice |
| Grafana | http://localhost:3000 | user `admin`, password `admin` |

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
scripts/upload-attachment          upload a local file to <service>/<name>
samples/                           full-content, template, invalid, and attachment events
```

Packages are by feature, not by layer. The base package is `com.company.emailservice`.

## Configuration

Topic names, limits, timeouts, SMTP settings, retry delays and the template cache are `email-service.*` in `application.yml`. Defaults match the design table. The render cache holds 500 versions (`email-service.templates.cache-size`). A subject template is at most 500 characters (`max-subject-chars`). The plain-text body cap is 512000 bytes (`max-text-bytes`), the same 500 KB as HTML. The `local` profile points at the compose ports on localhost. The producer uses `acks=all` and idempotence, and gives up a metadata wait after 10 seconds so a down broker redelivers the event instead of pinning the listener.

The HTML body limit is 500 KB measured as 512000 bytes (`500 * 1024`). Connect timeout defaults to 5 seconds and read timeout to 10 seconds; the design requires the timeouts and does not pick the numbers. Each instance's SMTP pool is the capacity split: 5 connections when four instances share the server's 20. The pool size is set by `email-service.capacity` (see "Protection").
