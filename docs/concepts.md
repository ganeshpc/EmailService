# Concepts

Plain-language notes for someone new to this service, and possibly new to Kafka, Resilience4j, or Spring. Each section says what the idea is, then where this codebase uses it. The guide describes the system as it runs today. The design that produced it is [design.md](design.md).

## Idempotency and the dedupe key

Idempotency means doing the same operation twice has the same result as doing it once. Here the operation is "send this email", and the key is the event id.

Kafka can deliver a message more than once. Two instances can also read different copies. The service needs a single winner. [`SendStatusRepository`](../src/main/java/com/company/emailservice/status/SendStatusRepository.java) inserts a `send_status` row whose primary key is the event id (`INSERT … ON CONFLICT (event_id) DO NOTHING`). The database allows one row per id, so only one insert succeeds.

- A new row is `PENDING`. This attempt continues.
- A row that is already `SENT` or `FAILED` is finished. This attempt sends nothing and commits the offset.
- A row that is still `PENDING` means a previous attempt did not finish (the process died, or the send failed and a retry is resuming it). This attempt continues that row, and it reuses the Message-ID stored on the row.

The Kafka message key is the same event id, so a redelivery of one event stays on the same partition. That is not what makes the send idempotent. The row is.

## At-least-once delivery

At-least-once means the service would rather send a duplicate than lose an event. Exactly-once would mean "accepted by the mail server" and "row marked `SENT`" commit together. SMTP and Postgres cannot do that.

[`EmailEventProcessor`](../src/main/java/com/company/emailservice/consumer/EmailEventProcessor.java) marks the row `SENT` only after the mail server accepts the message, and commits the Kafka offset only after that update (and after any retry or dead-letter publish has been acknowledged). A crash in the gap after SMTP acceptance and before the `SENT` update leaves the row `PENDING`. The next delivery sends again. The same thing happens when the SMTP connection drops after the message body has been sent and before the server's 250 reply arrives: the server may already have the message, and the retry sends it again.

A Message-ID is a header on the email. It looks like `<3f1c2a7e-9b04-4d55-8e21-0a6c9b7e4d18@companyname.com>`: angle brackets, a random id, `@`, and a domain. Mailbox providers can use that header to notice that two deliveries are the same message. Gmail often hides the second copy. A server that ignores the header, or replaces it with one of its own, does not hide the duplicate. The send still happens, and nothing else about the retry changes.

The service makes the Message-ID itself. Publishers do not supply one. [`MessageIds`](../src/main/java/com/company/emailservice/status/MessageIds.java) builds `<uuid@domain>`. The domain is `email-service.smtp.message-id-domain` when that is set, and otherwise the domain of the configured from address. A value that is not a hostname fails startup. The id is chosen when the `PENDING` row is claimed and written by that same insert, so the normal path does not take another database round trip. A retry that continues the row reads the stored `message_id` and puts that header on the next attempt. A `PENDING` row from before the column existed has NULL. The resume assigns one with an update that matches only while the column is still null, then reads the column back, so two instances cannot send that event with two different ids. Rows expire after 30 days. A publisher that reuses an old event id after that gets a new row and a new random Message-ID.

A crash after a retry publish is acknowledged and before the offset commit can put a second copy on the retry topic. That copy is visible. The service does not drop the event to avoid these gaps.

A database outage or a failed Kafka publish is not turned into a dead letter. The processor throws, the error handler waits, and Kafka delivers the same record again.

## The claim check pattern

A claim check is a small ticket that stands in for a large payload. The ticket moves through the queue. The payload stays in storage until someone is ready to use it.

An attachment can be 10 MB. Kafka's default message limit is about 1 MB, and a big message would also be copied to every retry. The publishing service uploads the file to S3 first. The event carries only a reference: bucket, key, file name, content type, and size. [`AttachmentStore`](../src/main/java/com/company/emailservice/attachment/AttachmentStore.java) downloads the object after the dedupe claim and before SMTP, into a temp file the mail library can read twice. A duplicate whose row is already `SENT` or `FAILED` returns before that download.

The configured bucket is the only one an event may name. The key must start with `<sourceService>/`, because one IAM role can read the whole bucket and the prefix is what ties an object to the publisher. A wrong bucket, a bad prefix, or a size mismatch is permanent. An S3 error, including a missing key, is temporary: the publisher may upload after the event is already on the topic.

## Kafka topics, partitions, consumer groups, and offset commits

A topic is a named log of messages. This service uses six:

| Topic | Who produces | Who consumes |
| --- | --- | --- |
| `email.events.normal` | Publishers, for normal mail. Also the default when priority is omitted. | [`NormalPriorityListener`](../src/main/java/com/company/emailservice/consumer/NormalPriorityListener.java), group `{prefix}-normal` |
| `email.events.high` | Publishers allowed to send time-sensitive mail (OTPs, password resets). | [`HighPriorityListener`](../src/main/java/com/company/emailservice/consumer/HighPriorityListener.java), group `{prefix}-high` |
| `email.retry.30s`, `email.retry.5m`, `email.retry.1h` | This service, after a temporary failure or a fairness deferral (30s only). | [`RetryListener`](../src/main/java/com/company/emailservice/failure/RetryListener.java), group `{prefix}-retry` |
| `email.dlt` | This service, for permanent failures and exhausted retries. | Nobody. People inspect and replay it. |

Names live on [`EmailServiceProperties.Topics`](../src/main/java/com/company/emailservice/config/EmailServiceProperties.java). The local broker creates them in [`scripts/create-topics.sh`](../scripts/create-topics.sh): 12 partitions on the normal topic, 3 on the others.

A partition is one ordered slice of a topic. Kafka will not let a later message pass an earlier one inside the same partition. That is why high and normal cannot share a topic: a one-time password would sit behind a bulk campaign. Order across partitions is not guaranteed, and this service does not need it. The message key is the event id, so one publisher's mail spreads across partitions. Adding partitions later reshuffles keys. That is harmless here.

A consumer group is a set of processes sharing one topic. Inside a group, each partition is read by one member at a time. That is the parallelism cap: 12 normal partitions means at most 12 normal consumers are busy at once. This service uses three groups on purpose. One shared group made starting one listener rebalance the others. The prefix is `email-service.consumer-group-prefix` (default `email-service`), so the groups are `email-service-normal`, `email-service-high`, and `email-service-retry`.

An offset is the group's bookmark in a partition: every message before this one is done. [`KafkaConsumerConfig`](../src/main/java/com/company/emailservice/config/KafkaConsumerConfig.java) turns auto-commit off. The processor commits only after the status row is durable and any retry or dead-letter publish has been acknowledged. If processing throws, the bookmark stays put and Kafka delivers the record again. The retry listener fetches one record per poll so a later record in the same batch cannot be committed while an earlier one is still waiting for its due time.

## Retry topics, backoff, and jitter

Kafka has no "deliver this later" feature. Sleeping inside the consumer would block every later message on that partition, and a one-hour sleep is longer than Kafka allows between polls. Each delay is its own topic.

[`RetrySchedule`](../src/main/java/com/company/emailservice/failure/RetrySchedule.java) picks the next topic. A temporary failure goes to `email.retry.30s`, then `email.retry.5m`, then `email.retry.1h`, then the dead letter topic. The delays grow (backoff). Jitter multiplies a delay by a random factor in `1 ± jitter-ratio` (default ±20%, `email-service.retry.jitter-ratio`) so a burst of failures does not retry in the same instant. The due time is an epoch-millis header, `email-due-at`. [`RetryListener`](../src/main/java/com/company/emailservice/failure/RetryListener.java) pauses only that partition until the due time, then republishes the original JSON to the main topic that matches the event's priority. The body is not modified. A retried high event returns to `email.events.high`, so it does not wait behind bulk mail.

Unknown failures use the same topics, but only up to `email-service.retry.max-unknown-attempts` (default 3). A permanent failure skips the retry topics.

A fairness deferral also uses `email.retry.30s`, with header `email-deferral: fairness`. It does not increment `email-attempt`. See [Fairness deferral](#fairness-deferral).

## The dead letter topic

A dead letter topic (DLT) is where messages go when retrying them is pointless or used up, so a person can look and decide. Nothing in this service consumes `email.dlt`. [`FailurePublisher`](../src/main/java/com/company/emailservice/failure/FailurePublisher.java) writes the original JSON plus headers: attempt count, masked reason, bucket, kind, SMTP reply code when there was one, the original topic, and `email-dead-lettered-at`.

The status row is `FAILED` when there was an id to store. An event with no usable id is still published there, with no row, so a poison message does not block the partition. Replay is a new publish of the same value to the main topic. Publishers learn about failures by polling the status API, not by reading the DLT.

`scripts/read-topic email.dlt` prints records and headers on the local broker.

## The circuit breaker

A circuit breaker stops calling a dependency that is failing, instead of letting every caller wait on it. [`ProtectedSend`](../src/main/java/com/company/emailservice/send/ProtectedSend.java) wraps SMTP in a Resilience4j breaker named `smtp-send`.

- **Closed.** Normal sending. The breaker counts failures that point at the server: connection errors, timeouts, and generic 4xx or 5xx. A rejected recipient, a bad event, a template error, an attachment error, and an S3 error do not count. The download and the render run outside the breaker.
- **Open.** Calls are refused before SMTP. Both main listeners pause, so events wait on `email.events.normal` and `email.events.high`. The retry listener keeps running. The threshold is 50 percent of the last 10 calls, and the breaker will not open before 3 calls (`email-service.protection.*`). Three systemic failures in a row are enough.
- **Half-open.** After `open-wait` (default 30 seconds) one test email is allowed through. Success closes the breaker and both listeners resume. Failure opens it again.

A refusal (`CallNotPermittedException`) is not a send failure. No retry topic, no dead letter. The offset stays put.

`/actuator/health` does not look at the breaker. An open breaker during a mail outage must not make ECS replace the task. The replacement would fail the same way. The open state is an alert.

## The token bucket and Resilience4j's rate limiter

A token bucket holds permits. Each send spends one. Permits are added at a steady rate, and unused permits can sit in the bucket so a short burst can go faster than the average rate.

The mail server allows 50 emails per second for the whole service. Each instance has its own limiter, set to `total / instances` (12 per second at 4 instances, 16 at 3). There is no shared Redis bucket. If an instance dies, its share sits unused until the configured instance count changes.

Resilience4j's `RateLimiter` (configured in [`ProtectedSend`](../src/main/java/com/company/emailservice/send/ProtectedSend.java)) is that idea with a stricter refill. It grants a fixed count at the start of each second and does not save unused permits. A quiet second cannot be spent later. At most `rate` sends begin in any one second on that instance.

The permit is taken in `ensureCapacity`, before a status row is inserted and before render or S3. A timeout (`email-service.protection.permit-timeout`, default 1 second) throws [`SendPermitUnavailableException`](../src/main/java/com/company/emailservice/send/SendPermitUnavailableException.java). That is a delay, not a failure: no row, no retry topic, no dead letter, offset not committed. Kafka delivers the event again. Listener threads do not call the limiter themselves. The [priority permit gate](#the-priority-permit-gate) does.

The status API has a separate limiter, [`PollRateLimiter`](../src/main/java/com/company/emailservice/api/PollRateLimiter.java): 10 requests per second per calling service, also not saved across the second. Template routes are not on it. A refused poll is HTTP 429 with `Retry-After`.

## The bulkhead and connection pooling

A bulkhead is a wall that keeps one kind of work from using every resource. Here the resource is SMTP connections. The mail server allows 20 connections in total. [`CapacityPlan`](../src/main/java/com/company/emailservice/config/CapacityPlan.java) divides that by the instance count (5 connections at 4 instances, 6 at 3). [`ProtectedSend`](../src/main/java/com/company/emailservice/send/ProtectedSend.java) puts a Resilience4j bulkhead of that size around the SMTP call, shared by both priorities. A caller that cannot enter within the permit timeout gets `BulkheadFullException`, which is treated like a missing permit: the offset stays put, and the event is not failed.

Connection pooling means keeping SMTP connections open and reusing them. Opening a TCP connection per email would waste the 20-connection budget and add a handshake to every send. [`MailerConfig`](../src/main/java/com/company/emailservice/config/MailerConfig.java) builds a Simple Java Mail pool of the same size as the bulkhead. The pool checks that a connection is alive before use, because the mail server closes idle ones, and replaces dead ones. Connect timeout defaults to 5 seconds and read timeout to 10 seconds, so a hung server cannot hold a consumer thread forever. Spring's `JavaMailSender` is not used: it opens and closes a connection per send.

The bulkhead caps how many sends run at once. The pool caps how many sockets exist. They are set to the same number so listener threads cannot open more connections than this instance was given.

## The priority permit gate

High and normal share one rate limiter per instance. If both listener threads called it, a normal thread could take the next permit while a high thread was already waiting. [`PriorityPermitGate`](../src/main/java/com/company/emailservice/send/PriorityPermitGate.java) is the only caller of the limiter. Listener threads wait on two queues. One dispatcher thread, when a permit arrives, hands it to the high waiter that has waited longest. If no high mail is waiting, it hands it to the oldest normal waiter.

High does not reserve permits it is not waiting for. A quiet high topic leaves the full rate to normal. A trickle of high mail takes one permit per waiting event, and normal takes the rest. The total cannot exceed the instance rate, because nothing else takes permits.

A waiter that hits the permit timeout leaves the queue. Same outcome as a limiter timeout: no status row, offset not committed. That is a delay, not a deferral and not a failure.

Who may publish to `email.events.high` is a Kafka ACL, not a check in this service. The JSON `priority` field has to match the topic. High on the normal topic, or normal on the high topic, is a permanent failure.

## Fairness deferral

A rate limit protects the mail server. It does not stop one publisher from using the whole rate and making every other publisher wait. [`ServiceFairness`](../src/main/java/com/company/emailservice/send/ServiceFairness.java) counts accepted sends per `sourceService` on this instance, inside a window (`email-service.fairness.window`, default 1 minute).

Capacity for the window is this instance's emails per second times the window length (720 at 12 per second and one minute). While only one service has sent in the window, it may use all of that. When a second service has also sent, each service may use its share. The default share is 0.5. `email-service.fairness.shares` overrides it per service. `1.0` turns deferral off for that service. A share must be in `(0, 1]`.

Over the share, the processor writes the `PENDING` row (or leaves the existing one), publishes the original JSON to `email.retry.30s` with header `email-deferral: fairness`, and commits the offset. It does not take a rate-limiter permit, does not increment `email-attempt`, and does not count a failure. The retry listener puts the event back on its main topic after the delay. If the service is still over its share, it is deferred again. The row stays `PENDING` until a send actually happens. The listener does not sleep, so another service's mail on the same partition is handled immediately.

High priority is never deferred, and a high send does not count as the "second service" that turns the cap on. One password reset must not cut a bulk sender in half, and an OTP must not wait 30 seconds. A high publisher that floods still has first claim on permits. The durable fix for a publisher that should send more than its share for a long time is a topic only it can write, its own consumer group, and its own rate. This service does not create those topics. `fairness.shares` is the valve while that topic is being added. Raising the normal topic's partition count does not isolate a publisher: the message key is the event id, so that publisher's mail is already on every partition.

## MDC logging context

MDC (mapped diagnostic context) is a small map stored on the current thread. A log line written on that thread can copy the map in, so the ids do not have to be repeated in the message text.

[`EventMdc`](../src/main/java/com/company/emailservice/observe/EventMdc.java) puts four keys in at the start of each event, on the main topics and on the retry topic: `eventId`, `sourceService`, `correlationId`, and `templateId` when the event names a template. The map is cleared when handling finishes, including when the method throws. The Kafka listener reuses the thread for the next record. Without the clear, the next event would be logged with the previous ids.

Production writes one JSON object per line (`logging.structured.format.console=logstash`). The `local` profile prints one readable line with the MDC map at the end. The body, the rendered output, the template data, and attachment bytes are not logged. An address that has to appear is masked (`g***@example.com`) by [`EmailAddressMasker`](../src/main/java/com/company/emailservice/event/EmailAddressMasker.java).

## Trace context in Kafka headers

A trace is one request's path across processes. A span is one step on that path. The id of the trace has to travel with the message, or the consumer starts a new trace and the publisher's view stops at the produce call.

The id is not in the JSON. It is a Kafka header named `traceparent`, the W3C form: version, trace id, parent span id, flags. [`KafkaConsumerConfig`](../src/main/java/com/company/emailservice/config/KafkaConsumerConfig.java) turns listener observation on, so the consumer reads that header and starts its span in the same trace. The Kafka template observation is on as well, and [`FailurePublisher`](../src/main/java/com/company/emailservice/failure/FailurePublisher.java) writes `traceparent` from the span that is handling the event. A retry, and the later republish to the main topic, stay on the publisher's trace. A publisher that does not send the header starts a new trace here.

Render, the S3 download, and the SMTP send are child spans named `email.render`, `email.s3`, and `email.smtp`. Sampling is `management.tracing.sampling.probability` (0.1 in production, 1.0 on the `local` profile). [`TraceSampling`](../src/main/java/com/company/emailservice/observe/TraceSampling.java) drops actuator requests and the scheduled lag and alert jobs so a Prometheus scrape does not become a trace. Spans go to Jaeger over OTLP.

## Template versioning and immutability

A template version is a row the service only inserts. [`TemplateRepository`](../src/main/java/com/company/emailservice/template/TemplateRepository.java) has no update and no delete. Changing the wording means registering a new version. An event already in Kafka names the version it was published with, so it still renders as it was intended when it was queued. The queue does not pick up an edit made after the event was published.

The server assigns the version number. The first registration of an id is version 1. The next is one higher than the highest row stored. Registrations of the same id take a lock on the owner row, so two of them cannot pick the same number. The first registration claims the id for that service. A different service that posts the same id gets 409, and the response does not name the owner. GET and preview by a non-owner are 404, the same body as a missing version.

Both id and version are required on the event. Nothing silently uses whatever version was registered last. [`TemplateRenderer`](../src/main/java/com/company/emailservice/template/TemplateRenderer.java) keeps 500 versions in memory (`email-service.templates.cache-size`). A version never changes, so an entry does not expire for freshness. A miss is not cached, so a template registered a moment later is visible on the next attempt.

## HTML escaping and sanitizing

These are different steps, and both happen.

Escaping turns `<` into `&lt;` so a value is text, not markup. [`TemplateEngine`](../src/main/java/com/company/emailservice/template/TemplateEngine.java) does that for `{{name}}`. A name of `<b>Ganesh</b>` shows up as those characters, not as bold. The subject and the plain-text part are not HTML, so they are not escaped. A line break in the rendered subject is rejected: it would start a second mail header.

Sanitizing deletes tags that are not on an allow-list and keeps normal formatting. [`HtmlBodySanitizer`](../src/main/java/com/company/emailservice/event/HtmlBodySanitizer.java) uses the OWASP Java HTML Sanitizer (formatting, blocks, links, tables). Scripts and event handlers are removed. Full-content HTML takes only this path, because the publisher already wrote the markup. Triple braces (`{{{note}}}`) and `{{& note}}` skip escaping on purpose, for a value the publisher trusts. The rendered HTML still goes through the same sanitizer, so a `<script>` in that value is removed anyway.

`{{> name}}` is rejected at registration. The loader behind a partial does not read the classpath or the disk. The only helpers are `if`, `unless`, `each`, and `with`. Values are read as map keys. A template cannot call Java methods or load a file.

## SMTP 4xx and 5xx replies

SMTP answers with a three-digit code. The first digit is the outcome.

- **4xx** (400–499). The server refused the message for now. The mailbox is busy, the server is greylisting, or it asked us to come back later. The same message can succeed after a delay. [`FailureClassifier`](../src/main/java/com/company/emailservice/failure/FailureClassifier.java) treats this as temporary and the processor publishes to the next retry topic.
- **5xx** (500–599). The server rejected the message and will reject the same message again: no such recipient, or a policy refusal. Retrying only repeats the rejection. This is permanent: `FAILED` and the dead letter topic. A 5xx that hits every email is also a signal for the [circuit breaker](#the-circuit-breaker). A 5xx aimed at one rejected recipient is not.
- **Connection errors and timeouts** never got a decision. They are treated like a 4xx.

The classifier walks the cause chain because Simple Java Mail wraps the Jakarta Mail exception. It reads `getReturnCode()` without importing a particular SMTP implementation. A failure it cannot classify is `UNKNOWN`: the same retry topics, then the dead letter topic after `max-unknown-attempts`.

Addresses inside a reason are masked before the reason is stored or logged.

## Authentication and authorization

Authentication answers who is calling. Authorization answers what that caller may see. This service does both, and they are different steps.

Production authentication is AWS IAM at Amazon API Gateway. A publisher signs the HTTP request with SigV4 using its own role, the same kind of role it already uses for Kafka and S3. There is no identity provider and no JWT in that path. API Gateway allows the call only when that role's policy permits `execute-api:Invoke` on this API. The integration then writes two headers: `x-email-caller-arn` (the verified caller, an STS assumed-role ARN for a role) and `x-email-gateway-secret` (a random secret Terraform shares with the task).

The AWS mapping docs do not say that `overwrite` removes a header the client sent itself. A caller who reached the load balancer without the gateway could otherwise invent `x-email-caller-arn`. The secret is the check that the request came through the gateway: the service compares it in constant time and answers 401 when it is missing or wrong, with a body that does not say which. The load balancer security group also accepts traffic only from the VPC link.

`email-service.security.mode=gateway-iam` reads those headers and ignores `Authorization`. It accepts an assumed-role ARN or a role ARN, keeps the account and the role name, and drops any IAM path (an assumed-role ARN does not carry the path). The configured list `roleArn=serviceName` maps that pair to a publishing service. An IAM user, the account root, a malformed value, or two ARNs joined by a comma is 401. A role that is not in the list is 403. Health stays open, with no headers.

Authorization is unchanged after that. The authentication's name is the service. A caller reads its own templates and statuses. Another service's row is 404, the same body as a missing row. The poll limiter is still per service.

The local profile and the tests stay on `jwt` mode, described next. `scripts/mint-token` is that mode. `scripts/call-api-as-gateway` is the local stand-in for the two gateway headers. Do not put `gateway-iam` in `application-local.yml`. Pass the mode, the secret, and the caller list in the environment when you want to try it.

## JWT, bearer tokens, and resource servers

This is `email-service.security.mode=jwt`, the default. Production does not use it. A laptop and the test suite do.

A bearer token is a string the caller sends on every request in the `Authorization` header (`Authorization: Bearer <token>`). Possession of the token is the credential. There is no session cookie.

The token this service expects is a JWT: three base64url parts (header, claims, signature) separated by dots. The signature is how the service knows an issuer wrote the claims and that nobody edited them. Claims are the statements inside, such as who the caller is, which API the token is for (`aud`), who minted it (`iss`), and when it expires.

A resource server protects resources. It does not log the caller in and it does not mint tokens. [`ApiSecurityConfig`](../src/main/java/com/company/emailservice/config/ApiSecurityConfig.java) checks the token and reads the caller's name from the `service_name` claim (`email-service.security.service-name-claim`). A token without that claim is 401: the signature may be valid, and the service still does not know who is calling.

In `jwt` mode a token minted for some other API is still a valid signature. The audience and issuer checks are what make the token mean "this caller, for this API":

- `jwt` mode requires `spring.security.oauth2.resourceserver.jwt.issuer-uri` when it is used as a real issuer. A key set proves the signature. It does not prove the issuer named in the token. A token whose `iss` is missing or different is 401. `gateway-iam` does not set this and does not fetch keys.
- `jwt` mode requires `email-service.security.audience`. A token for another audience, or a token with no `aud`, is 401. Startup fails if an issuer or a JWK set is configured and the audience is missing.
- Expiry and not-before are checked as well.

The default configuration has no issuer, no audience, and no signing key, so the process refuses to start. The `local` profile sets a dev HMAC secret and the audience `email-service`. [`scripts/mint-token`](../scripts/mint-token) signs with that key. Dev tokens are not issuer-checked. Audience is still required. Do not deploy the dev key.

`/actuator/health` is open, with no token. Prometheus on the application port is refused. Scrapes use the metrics port.

Ownership is separate from authentication. A valid token names the caller. Status and template reads still return 404 when the row belongs to someone else, with the same body as a missing row.
