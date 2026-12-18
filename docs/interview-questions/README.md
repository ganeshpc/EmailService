# Interview question bank

Use this bank to prepare for questions about this service, or to quiz its author. Each section file is a list of questions with a short answer that names the class, property, topic, or limit in this repo. Read the question, answer out loud, then check the `A:` line and the file it points at. Where `docs/design.md` and the code disagree, the answer follows the code.

Other services publish one email event to Kafka (`email.events.normal` or `email.events.high`).
This process validates the JSON, then claims a `send_status` row keyed by the event id.
It renders a Handlebars template or sanitizes full-content HTML, streams S3 attachments to temp files, and sends on a pooled SMTP connection.
High mail is its own topic and takes a send permit before normal mail.
A temporary failure hops `email.retry.30s`, then `email.retry.5m`, then `email.retry.1h`, and then `email.dlt`.
A fairness deferral uses only the 30-second topic and is not a failure.
The mail server budget is 50 emails/s and 20 connections, split across a fixed 3 or 4 tasks.
Publishers poll a templates and status API: a dev JWT locally, and AWS IAM (SigV4 at API Gateway, mode `gateway-iam`) in production.

| File | Questions | What it covers |
| --- | --- | --- |
| [01-architecture.md](01-architecture.md) | 33 | Role, topics, capacity, and why the shape is what it is |
| [02-implementation.md](02-implementation.md) | 34 | Parse, claim, SMTP, retries, attachments, templates, and the API |
| [03-deep-dive.md](03-deep-dive.md) | 34 | Idempotency, Message-ID, the 17 MB cap, offsets, shutdown, permits, breaker |
| [04-concepts.md](04-concepts.md) | 32 | SMTP, MIME, DKIM/SPF/DMARC, bounces, and Kafka delivery semantics |
| [05-spring-boot.md](05-spring-boot.md) | 32 | Auto-configuration, properties, listener factories, Flyway, Actuator, security |
| [06-java.md](06-java.md) | 32 | Records, concurrency, IO, JDBC, and attachment memory |
| [07-design-patterns.md](07-design-patterns.md) | 32 | Claim check, idempotent consumer, breaker, bulkhead, and what was rejected |
| [08-security.md](08-security.md) | 32 | JWT, gateway IAM, ownership, and the task role |
| [09-deployment.md](09-deployment.md) | 32 | Image, Compose, Terraform, rotation, alarms, and the fixed task count |
| [10-testing-observability.md](10-testing-observability.md) | 32 | Tests, logs, metrics, traces, alerts, and day-to-day checks |
| [11-scenarios.md](11-scenarios.md) | 34 | What changes when a dependency, a crash, or a load shift hits this code |

359 questions in total.
