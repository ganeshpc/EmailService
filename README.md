# Email service

Other services publish an email event to Kafka. This service validates it, sends it through the company mail server, and records whether the send worked. Publishers own consent and unsubscribes. This service does not look up users.

This repository is slices 1 to 3 of the design in `docs/design.md`: full-content mail on the normal topic, with dedupe, retries, a dead letter topic, a per-instance rate limit and a circuit breaker that pauses the main listener. Template rendering, attachments, the status API, tracing and the high-priority consumer are not built yet. The project layout and the local stack already have a place for them.

## Architecture

```mermaid
flowchart LR
  publisher[Publishing service] -->|email.events.normal| kafka[Kafka]
  kafka --> consumer[Consumer]
  consumer --> validate[Validate and sanitize]
  validate --> db[(Postgres send_status)]
  validate --> smtp[Pooled SMTP]
  smtp --> mail[Mailpit or the company mail server]
```

For one event the consumer:

1. Validates the JSON against `src/main/resources/schemas/email-event.schema.json`, then the rules the schema cannot express, and sanitizes HTML.
2. Inserts a `PENDING` row whose primary key is the event id.
3. Sends a full-content message with Simple Java Mail.
4. Marks the row `SENT` only after the mail server accepts it.
5. Commits the Kafka offset only after that update.

An event that fails validation, or that uses template mode or attachments, is marked `FAILED` with a reason and published to the dead letter topic. No mail is sent.

### Dedupe, in plain words

The event id is the idempotency key. The service tries to insert a row with that id. The database allows only one row per id, so two consumers cannot both win the insert.

- If the row is already `SENT` or `FAILED`, the service sends nothing.
- If the row is still `PENDING`, a previous attempt did not finish (the process died, or the send failed). The service tries again.

You will not get a second email after a success or a permanent failure has been saved. You can still get two emails if the process dies in the gap after the mail server has accepted the message and before the `SENT` update is saved. The next delivery sees `PENDING` and sends again. SMTP and the database cannot commit as one action, so the service is at-least-once, not exactly-once.

The design's processing section says "skip if already seen." That would also skip a `PENDING` row left by a crash. This slice continues a `PENDING` row, because that is the case the crash leaves behind.

Kafka offsets are committed by hand, and only after the status row is durable and any retry or dead-letter publish has been acknowledged by the broker. A database outage or a failed publish does not commit and does not dead-letter the event: the error handler waits and Kafka delivers it again. See [Failures and retries](#failures-and-retries).

Logs never include the body or the recipient list. An address that has to appear in a log line is masked (`g***@example.com`).

## Failures and retries

SMTP reply codes have three digits. A code starting with 4 means the server refused the message for now and it is worth trying again (the mailbox is busy, or the server asked us to come back later). A code starting with 5 means the server rejected the message and will reject the same message again (no such recipient, or a policy refusal). Connection failures and timeouts are treated like a 4xx: the message never reached a decision. Validation failures, a rejected recipient, an oversized attachment, and template errors are permanent.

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

When the health endpoint arrives in slice 7, an open breaker must not mark it DOWN. ECS would replace the task during a mail outage, and the replacement would fail the same way. The process is up. An open breaker is an alert, not a failed health check.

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
  config/          typed settings, Kafka commits, SMTP pool, capacity split
  event/           schema validation, code rules, HTML sanitizing
  failure/         classification, retry topics, dead letter topic
  status/          send_status row and the dedupe insert
  send/            SMTP, rate limiter, bulkhead, circuit breaker
  consumer/        normal-topic listener and the per-event flow
src/main/resources/schemas/email-event.schema.json
src/main/resources/db/migration/   Flyway. Templates table comes with the template slice.
src/test/java/                     Testcontainers and GreenMail
docker-compose.yml                 Kafka, Postgres, Mailpit, LocalStack, Jaeger, Prometheus, Grafana
scripts/publish                    send one event file
scripts/read-topic                 print a topic, including headers
scripts/create-topics.sh           the six topics, used by compose
samples/                           a valid full-content event and an invalid one
```

Packages are by feature, not by layer. The base package is `com.company.emailservice`.

## Configuration

Topic names, limits, timeouts, SMTP settings and retry delays are `email-service.*` in `application.yml`. Defaults match the design table. The `local` profile points at the compose ports on localhost. The producer uses `acks=all` and idempotence, and gives up a metadata wait after 10 seconds so a down broker redelivers the event instead of pinning the listener.

The HTML body limit is 500 KB measured as 512000 bytes (`500 * 1024`). Connect timeout defaults to 5 seconds and read timeout to 10 seconds; the design requires the timeouts and does not pick the numbers. Each instance's SMTP pool is the capacity split: 5 connections when four instances share the server's 20. The pool size is set by `email-service.capacity` (see "Protection").
