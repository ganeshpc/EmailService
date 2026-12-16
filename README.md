# Email service

Other services publish an email event to Kafka. This service validates it, sends it through the company mail server, and records whether the send worked. Publishers own consent and unsubscribes. This service does not look up users.

This repository is slice 1 of the design in `docs/design.md`: full-content mail on the normal topic, with dedupe and a status row. Template rendering, attachments, retries, the status API, rate limiting, tracing and the high-priority consumer are not built yet. The project layout and the local stack already have a place for them.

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

An event that fails validation, or that uses template mode or attachments, is marked `FAILED` with a reason. No mail is sent. The dead-letter topic is created locally but nothing publishes to it yet.

### Dedupe, in plain words

The event id is the idempotency key. The service tries to insert a row with that id. The database allows only one row per id, so two consumers cannot both win the insert.

- If the row is already `SENT` or `FAILED`, the service sends nothing.
- If the row is still `PENDING`, a previous attempt did not finish (the process died, or the send failed). The service tries again.

You will not get a second email after a success or a permanent failure has been saved. You can still get two emails if the process dies in the gap after the mail server has accepted the message and before the `SENT` update is saved. The next delivery sees `PENDING` and sends again. SMTP and the database cannot commit as one action, so the service is at-least-once, not exactly-once.

The design's processing section says "skip if already seen." That would also skip a `PENDING` row left by a crash. This slice continues a `PENDING` row, because that is the case the crash leaves behind.

Kafka offsets are committed by hand, and only after the status row is `SENT` or `FAILED` (or was already one of those). A send that throws leaves the row `PENDING` and does not commit, so Kafka delivers the event again. Sorting that failure into a retry topic or the dead-letter topic is the next slice. Until then, a mail server that rejects one address will be retried until it stops rejecting it.

Logs never include the body or the recipient list. An address that has to appear in a log line is masked (`g***@example.com`).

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

Tests start their own Kafka and Postgres with Testcontainers, and an in-process GreenMail SMTP server. Docker must be running. The compose stack must not be.

```bash
./mvnw verify
```

## Project layout

```
src/main/java/com/company/emailservice/
  config/          typed settings, Kafka commits, SMTP pool
  event/           schema validation, code rules, HTML sanitizing
  status/          send_status row and the dedupe insert
  send/            Simple Java Mail
  consumer/        normal-topic listener and the per-event flow
src/main/resources/schemas/email-event.schema.json
src/main/resources/db/migration/   Flyway. Templates table comes with the template slice.
src/test/java/                     Testcontainers and GreenMail
docker-compose.yml                 Kafka, Postgres, Mailpit, LocalStack, Jaeger, Prometheus, Grafana
scripts/publish                    send one event file
scripts/create-topics.sh           the six topics, used by compose
samples/                           a valid full-content event and an invalid one
```

Packages are by feature, not by layer. The base package is `com.company.emailservice`.

## Configuration

Topic names, limits, timeouts and SMTP settings are `email-service.*` in `application.yml`. Defaults match the design table. The `local` profile points at the compose ports on localhost.

The HTML body limit is 500 KB measured as 512000 bytes (`500 * 1024`). Connect timeout defaults to 5 seconds and read timeout to 10 seconds; the design requires the timeouts and does not pick the numbers. The pool maximum defaults to 5 connections, the 20-connection server cap split across the planned 4 instances.
