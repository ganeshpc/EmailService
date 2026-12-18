# Testing, observability, and operations

Questions about how the suite proves the pipeline, and how logs, metrics, traces, and alerts behave when something fails.

## How the suite is built

**Q1. What does `./mvnw verify` run against?** [basic]

A: The README documents 168 tests. They start their own Kafka and Postgres with Testcontainers, use GreenMail for delivery, and use `ScriptedSmtpServer` when a test needs a chosen SMTP reply. LocalStack's Testcontainers module is on the classpath for attachment tests. Docker must be running. The suite is written to run without the Compose stack. Stop the Spring Boot app first if Maven needs to rebuild classes the app has loaded. *See `README.md`, `pom.xml`, `src/test/java/com/company/emailservice/smtp/ScriptedSmtpServer.java`.*

**Q2. Why GreenMail for some tests and a scripted server for others?** [intermediate]

A: GreenMail is a real SMTP server, so `EmailDeliveryTest` can assert that a message arrived with the right subject and recipients. The scripted server answers with a chosen code, such as 451 or 550, so `FailureHandlingTest` can drive classification without depending on a particular mail-server implementation. The breaker drill in the README stops Mailpit in Compose. That is a manual check, not a unit test. *See `README.md`, `src/test/java/com/company/emailservice/FailureHandlingTest.java`.*

**Q3. What is the first behaviour the design said to lock in?** [basic]

A: A duplicate event results in exactly one email. The claim insert plus a terminal row is what makes that true after `SENT` or `FAILED`. `EmailDeliveryTest` and `EmailEventProcessorTest` cover the send path. A crash after SMTP acceptance is still allowed to send twice, and that is asserted by the Message-ID staying stable rather than by "never two SMTP calls." *See `docs/design.md`, `src/test/java/com/company/emailservice/status/MessageIdsTest.java`.*

**Q4. How do tests avoid waiting 30 seconds, 5 minutes, and 1 hour?** [intermediate]

A: `email-service.retry.delay-30s`, `delay-5m`, and `delay-1h` are configuration. Tests bind short durations. `RetrySchedule.dueAt` also takes a `DoubleSupplier`, so a test can pin the jitter draw at 0 and almost 1. The production defaults stay 30s, 5m, 1h, and `jitter-ratio` 0.2. *See `RetrySchedule.java`, `application.yml`, `src/test/java/com/company/emailservice/failure/RetryScheduleTest.java`.*

**Q5. How does a test move the fairness window without sleeping?** [intermediate]

A: `ServiceFairness` takes a `Clock`. Tests replace the `Clock` bean from `KafkaConsumerConfig` and call `clear()` so one scenario does not leave counts for the next. The window id is `epochMillis / windowMillis`. Moving the clock across that boundary drops the map. *See `ServiceFairness.java`, `KafkaConsumerConfig.java`, `src/test/java/com/company/emailservice/send/ServiceFairnessTest.java`.*

**Q6. What do the security tests refuse to start?** [intermediate]

A: `ProductionSecurityFailsTest` covers `jwt` mode with no issuer and no audience. `GatewayIamStartupTest` covers a `gateway-iam` process with a short secret or a bad caller list. `JwtValidationTest` covers audience, expiry, and a missing `service_name`. `GatewayIamSecurityTest` covers a wrong secret (401), an unknown role (403), and a caller reading only its own rows. *See `src/test/java/com/company/emailservice/api/`.*

**Q7. What does `ProductionEnvironmentBindingTest` lock?** [intermediate]

A: Every production environment variable in `docs/configuration.md` against Boot's relaxed binding, including `EMAILSERVICE_SMTP_FROMADDRESS` for `email-service.smtp.from-address`. A rename of a property that forgets the documented variable fails that test. The older `EMAIL_SERVICE_*` spelling still binds, and the test locks the names the docs publish. *See `docs/configuration.md`, `src/test/java/com/company/emailservice/config/ProductionEnvironmentBindingTest.java`.*

**Q8. How is the attachment heap bound tested without a 30 MB assertion on RSS?** [advanced]

A: `AttachmentHeapTest` sends three overlapping files through `SmtpEmailSender` into a server that discards DATA, samples heap every 5 ms, and fails if growth reaches 16 MB. The large file is 10481664 bytes. The small control is 256 KB. The test is about extra heap, not about the temp files on disk. `AttachmentStreamTest` asserts the copy buffer stays 8192. *See `README.md`, `src/test/java/com/company/emailservice/attachment/AttachmentHeapTest.java`.*

## Logs and traces

**Q9. What fields does a production log line have?** [basic]

A: One JSON object per line from Boot's `logstash` formatter: `@timestamp`, `message`, `logger_name`, `level`, the MDC map, and key-value pairs. The message is the state name (`received`, `validated`, `rendered`, `sent`, `failed`, `retried`, `deferred`, `dead lettered`, `refused-by-breaker`, `no-permit`). `sent` adds `messageId`. A failure adds `reason`, `smtpReply`, and `bucket`. *See `application.yml`, `EventSignals.java`, `README.md`.*

**Q10. How do you see that JSON on a laptop?** [basic]

A: The `local` profile clears `logging.structured.format.console` and uses a pattern with `%mdc` and `%kvp`. Setting `LOGGING_STRUCTURED_FORMAT_CONSOLE=logstash` on the same profile turns the JSON back on. The dev HMAC key is still installed. That combination is for reading logs, not for production. *See `application-local.yml`, `README.md`.*

**Q11. Which spans exist for one template send with an attachment?** [intermediate]

A: The consumer span is named `<topic> receive`, for example `email.events.normal receive`. Children are `email.render`, `email.s3`, and `email.smtp`. The observation that creates the SMTP span is named `smtp.call` and is denied as a meter so it does not collide with the `email.smtp` timer. Jaeger is queried at `/api/v3/traces`, not the older `/api/traces`. The service name is `email-service`. *See `README.md`, `ProtectedSend.java`, `EmailMetrics.java`.*

**Q12. What is sampled, and what is dropped before sampling matters?** [intermediate]

A: `management.tracing.sampling.probability` is 0.1 in the default yaml (about 5 traces a second at 50 emails/s) and 1.0 in the `local` profile. A sampled incoming `traceparent` is kept. `TraceSampling` drops any observation whose HTTP path starts with `/actuator`, and any observation named `task …` or `tasks.scheduled`, so a Prometheus scrape and the lag probe do not become traces. HTTP API calls and Kafka records follow the sample rate. *See `application.yml`, `TraceSampling.java`, `application-local.yml`.*

**Q13. What breaks the publisher's trace?** [intermediate]

A: The publisher must send `traceparent` on the Kafka record. The id is not in the JSON. Listener observation has to be copied onto the factories this app builds, which `KafkaConsumerConfig.observe` does. A retry republish writes a new `traceparent` from the current span, so the hop back to the main topic stays on that trace. A missing header starts a new trace here. *See `docs/concepts.md`, `FailurePublisher.java`, `KafkaConsumerConfig.java`.*

## Metrics and alerts

**Q14. Which Prometheus names correspond to the sends and the failures?** [basic]

A: `email_send_total` (tags `sourceService`, `priority`), `email_service_sends_total` (tag `sourceService`), `email_smtp_seconds` (tags `sourceService`, `outcome`, `priority`, with a percentile histogram), `email_failure_total` (tags `bucket`, `sourceService`), and `email_dlt_total` with no tags. Render and S3 also export `email_render_seconds` and `email_s3_seconds` tagged only with `error`, plus long-task timers. *See `EmailMetrics.java`, `README.md`.*

**Q15. Why is `sourceService` capped at 50?** [intermediate]

A: The value is publisher input. An uncapped tag is an unbounded time series in Prometheus and, if those meters were exported, in CloudWatch. `ServiceTag` keeps names already accepted and labels new ones `other` after `email-service.observability.max-source-services`. A blank name is `unknown`. The three alarm meters are not tagged with the publisher at all. *See `ServiceTag.java`, `ObservabilitySettings.java`, `application.yml`.*

**Q16. What does `email_send_failure_rate_percent` mean?** [intermediate]

A: The percent of SMTP outcomes that failed in the last 60 seconds on this instance. `EmailMetrics` keeps a `MinuteWindow` and registers gauge `email.send.failure.rate`. It is not the breaker failure rate, and it is not cluster-wide. CloudWatch sees it as `email.send.failure.rate.value`. The alarm fires when the worst task stays at or above 10 percent for five minutes. *See `EmailMetrics.java`, `docs/deployment.md`.*

**Q17. How do you read per-publisher rate for the last minute?** [basic]

A: `increase(email_service_sends_total[1m])`. That counter increments on every accepted send, including high priority, which fairness itself does not count. The fairness decision uses the in-memory window, not this Prometheus query. The query is the operator's view of the same accepts. *See `EmailMetrics.java`, `README.md`.*

**Q18. What does the breaker gauge do in each state?** [intermediate]

A: `email_circuit_breaker_open` with tag `breaker=smtp` is 1 when the state is `OPEN` and 0 when closed or half-open. `/actuator/health` does not read it. The SNS subject is `circuit breaker open` on the way to open and `circuit breaker closed` on the way to closed. Half-open does not send another alert. *See `ProtectedSend.java`, `AlertPublisher.java`.*

**Q19. How are dead-letter alerts coalesced?** [advanced]

A: The first event in a quiet period is published immediately. Further events inside `email-service.observability.alert-window` (1 minute, or 15 seconds in the `local` profile) add to a count. When the window elapses, one alert carries the leftover count. The subject is `dead letter`. The text is `N email event(s) reached the dead letter topic`. A burst is at most two alerts a window apart. The text has no recipient and no body. *See `AlertPublisher.java`, `application.yml`, `application-local.yml`.*

**Q20. What happens when SNS is down or slow?** [intermediate]

A: The publish runs on one background thread, times out after 2 seconds, and a queue of 32 drops further alerts with a warning. The send path does not fail and the listener is not held. An empty `email-service.observability.alert-topic-arn` disables the path. Locally the topic is LocalStack, and `scripts/create-alerts.sh` subscribes an SQS queue of the same name. *See `AlertConfig.java`, `AlertPublisher.java`, `README.md`.*

**Q21. How is lag computed when the group has never committed?** [intermediate]

A: `TopicLagProbe` sums, across partitions, the broker end offset minus the committed offset. A group that has never committed is behind by the whole log, because a missing commit is treated as offset 0. A failed admin call leaves the previous gauge and logs a warning. The probe opens an `AdminClient` from `KafkaProperties`, so MSK IAM properties apply to it too. The interval is `email-service.observability.lag-interval` (30s). *See `TopicLagProbe.java`.*

**Q22. What does the Grafana dashboard show, and when is a panel empty on purpose?** [basic]

A: The provisioned dashboard uid is `email-service`, title `Email service`, at `http://localhost:3000` (admin/admin, anonymous viewers allowed). Panels are send rate, SMTP latency as the p95 of successful calls over 5 minutes, failures by bucket, the dead-letter count, consumer lag, retry depth, and whether the breaker is open. An empty latency quantile means nothing was sent in the window. It is not a zero. *See `README.md`, `docker/grafana/dashboards/email-service.json`.*

## Operating the pipeline

**Q23. A publish produced no Mailpit message. Where do you look, in order?** [intermediate]

A: Wait a couple of seconds and query Mailpit again. Then `SELECT event_id, status, failure_reason FROM send_status`. `FAILED` means the reason is on the row and a record is on `email.dlt` (`scripts/read-topic`). `PENDING` means a retry, a fairness deferral, or a permit wait. No row means the event was refused before the claim (no permit, or the breaker is open) or the listener is not running. Reusing a `SENT` event id does not send again. *See `README.md`.*

**Q24. How do you watch the breaker open and close locally?** [intermediate]

A: `docker compose stop mailpit`, then publish several new event ids (five is enough). The third systemic failure opens the breaker. The log says `circuit breaker CLOSED_TO_OPEN` and `pausing the normal and high listeners`. Lag on group `email-service-normal` is the waiting events. `docker compose start mailpit`. Within about 30 seconds the listeners resume. Events already attempted can arrive via `email.retry.30s`. *See `README.md`, `ProtectedSend.java`.*

**Q25. What does a 401 on the status API mean locally?** [basic]

A: The token is missing, expired, for another audience, or has no `service_name`. `scripts/mint-token <service>` mints a one-hour token. A 404 with a valid token means the id is unknown or belongs to another service, and the body is the same in both cases. Health needs no token. Prometheus on port 8080 is refused. *See `README.md`, `ApiSecurityConfig.java`.*

**Q26. Why would Grafana show no points while the app is up?** [basic]

A: Prometheus scrapes `host.docker.internal:8081`. The app must be on the host, not only Compose. `curl http://localhost:8081/actuator/prometheus` should return text. Port 8080 refuses that path. The scrape interval is short. An empty `email_send_total` just after the first send needs one scrape, about 15 seconds. *See `README.md`, `docker/prometheus.yml`.*

**Q27. Why would Jaeger show no traces after a successful send?** [intermediate]

A: The app must have started with the `local` profile so the sample rate is 1.0, and Jaeger must have been up before the send. Query `/api/v3/traces` for service `email-service`. Actuator calls are dropped by `TraceSampling` and will not appear. A publisher that did not send `traceparent` still produces a consumer span. It just will not join the publisher's trace. *See `README.md`, `TraceSampling.java`.*

**Q28. What is the difference between `deferred` and `retried` in the log?** [intermediate]

A: `deferred` is fairness. The event is on `email.retry.30s` with `email-deferral: fairness`, the attempt did not increase, and the row is `PENDING`. `retried` is a classified temporary or unknown failure. It has `attempt` and `nextTopic`, and `email-attempt` increased. Neither line means the mail was sent. `failed` plus `dead lettered` means it will not be retried. *See `EventSignals.java`, `FailurePublisher.java`.*

**Q29. How do you replay a dead letter?** [intermediate]

A: Read the record with `scripts/read-topic email.dlt`. Publish the same JSON value to the main topic that matches `priority`, with the event id as the key. If the row is already `FAILED`, the claim is terminal and nothing is sent. Replay after a permanent failure therefore needs a new event id, or the row has to have expired. The service does not consume the dead-letter topic. *See `README.md`, `SendStatusRepository.java`, `FailurePublisher.java`.*

**Q30. What does `PENDING` older than 30 days mean operationally?** [intermediate]

A: The expiry job deletes it along with old `SENT` and `FAILED` rows. Until then, `GET /emails/failures?status=PENDING` can list it inside a 7-day window. A send still pending after retention is abandoned. A publisher that reuses the id after the delete gets a new attempt and a new Message-ID. Young `PENDING` rows, including ones updated by a retry, stay. *See `StatusExpiryJob.java`, `StatusController.java`.*

**Q31. Which CloudWatch metrics must exist before the alarms are useful?** [intermediate]

A: The task must run with `management.cloudwatch.metrics.export.enabled=true` and namespace `email-service`. The alarm metrics are `email.circuit.breaker.open.value` (dimension `breaker=smtp`), `email.dlt.count`, and `email.send.failure.rate.value`. Missing data is not a breach, so a new service does not alarm before the first point. Consumer lag is not in that set. *See `application.yml`, `docs/deployment.md`, `src/test/java/com/company/emailservice/observe/CloudWatchMetricNamesTest.java`.*

**Q32. What should you not do while diagnosing a mail outage?** [intermediate]

A: Do not treat an open breaker as a dead task. `/actuator/health` stays UP so ECS does not replace the task. Replacing it would open another breaker and would not drain the topic any faster. Look at `email_circuit_breaker_open`, the SNS subject `circuit breaker open`, and lag on `email-service-normal` and `email-service-high`. The retry listener should still be republishing. *See `ProtectedSend.java`, `README.md`.*
