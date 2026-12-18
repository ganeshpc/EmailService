# Implementation of each component

Questions about how the Java packages actually move one event, one template, and one status row.

## Parse and claim

**Q1. What does `EmailEventParser` validate, and with which library?** [intermediate]

A: It loads `/schemas/email-event.schema.json` once and validates with the networknt JSON Schema library, dialect draft 2020-12. External schema URLs are not fetched. After the schema passes, code checks the Kafka key equals `eventId`, the recipient total against `email-service.limits.max-recipients` (50), `bodyHtml` against `max-body-bytes` (512000), the declared attachment total against `max-attachments-total-bytes` (17825792), and that `priority` matches the topic. The first failure wins. *See `EmailEventParser.java`, `src/main/resources/schemas/email-event.schema.json`.*

**Q2. How does the schema force exactly one content mode?** [intermediate]

A: `oneOf` requires either `templateId`, `templateVersion`, and `data` with no `subject` or `bodyHtml`, or `subject` and `bodyHtml` with none of the template fields. `additionalProperties` is false. `priority` is an enum `high` or `normal`. A missing priority is treated as `normal` in code, matching the schema default. *See `email-event.schema.json`.*

**Q3. What are the three claim outcomes?** [basic]

A: `SendStatusRepository.claim` inserts `PENDING` with `ON CONFLICT (event_id) DO NOTHING`. One inserted row is `Claim.FRESH` and uses the id just generated. An existing `SENT` or `FAILED` row is `Claim.TERMINAL` and the processor commits without sending. An existing `PENDING` row is `Claim.RESUME` and reuses `message_id`. *See `SendStatusRepository.java`, `Claim.java`.*

**Q4. Why can two overlapping resumes both send?** [advanced]

A: The insert and the following read are two statements. Two resumes can both see `PENDING` if a rebalance hands the partition to another consumer while the first attempt is still in SMTP. The code accepts that duplicate. Holding a row lock for the whole send would pin a database connection during network I/O. *See `SendStatusRepository.java`.*

**Q5. What does `markSent` refuse to do?** [intermediate]

A: It updates only `WHERE status = 'PENDING'`, clears `failure_reason`, and sets `updated_at`. If the update count is not 1 it throws `IllegalStateException`, so the processor does not commit an offset for a write that did not happen. `markFailed` is the same shape, truncates the reason to 4000 characters, and also throws if the row was not `PENDING`. *See `SendStatusRepository.java`.*

**Q6. When is HTML sanitized relative to the claim?** [intermediate]

A: After a non-terminal claim. Full content goes through `HtmlBodySanitizer` (OWASP `FORMATTING`, `BLOCKS`, `LINKS`, `TABLES`). Template mode renders first and the rendered HTML is already sanitized inside `TemplateRenderer`. A template failure is permanent and does not call S3. A `TERMINAL` row returns before either step. *See `EmailEventProcessor.java`, `HtmlBodySanitizer.java`.*

## Send path

**Q7. What does `SmtpEmailSender` put on the wire?** [intermediate]

A: It builds one message with Simple Java Mail: `fixingMessageId` set to the stored id, `from` or `email-service.smtp.from-address`, subject, sanitized HTML, optional plain text, and To, Cc, Bcc as `Recipient` values. Attachments use `FileBackedSource` and `ContentTransferEncoding.BASE_64`. `mailer.sendMail(email, false)` blocks until the server accepts or the call fails. There is no batching. *See `SmtpEmailSender.java`.*

**Q8. How is the SMTP pool configured?** [intermediate]

A: `MailerConfig` uses `MailerBuilder` with pool core size 0, max size `plan.connections()`, claim timeout `email-service.smtp.pool-claim-timeout` (10s), and idle expiry `pool-idle-timeout` (60s). Connect timeout is 5s. Read and write timeouts are 10s (`mail.smtp.timeout` and `mail.smtp.writetimeout`). The `batch-module` dependency is what makes the pool real. *See `MailerConfig.java`, `application.yml`.*

**Q9. What do `SMTP`, `SMTP_TLS`, and `SMTPS` change?** [intermediate]

A: `SMTP` is plain text and the builder sets `TransportStrategy.SMTP.setOpportunisticTLS(false)` so Angus Mail does not try STARTTLS against Mailpit or GreenMail. `SMTP_TLS` sets `mail.smtp.starttls.enable` and `required` to true (usually port 587). `SMTPS` sets `mail.smtp.ssl.enable` (usually port 465). Both TLS modes set `ssl.checkserveridentity=true` and do not set `ssl.trust=*`. *See `MailerConfig.java`, `docs/configuration.md`.*

**Q10. Who is allowed to call the Resilience4j rate limiter?** [intermediate]

A: Only the dispatcher thread inside `PriorityPermitGate`, named `smtp-permit-gate`. Listener threads wait on two `ArrayDeque`s. The limiter is `RateLimiter.of("smtp-send")` with `limitForPeriod` equal to the instance rate, refresh 1 second, and `timeoutDuration` of `email-service.protection.permit-timeout` (1s). Unused permits are not saved. *See `PriorityPermitGate.java`, `ProtectedSend.java`.*

**Q11. What does the gate do when high and normal are both waiting?** [intermediate]

A: When a permit is in hand, `dispatch` polls the high deque first, then the normal deque. The choice is made when the permit arrives, so a high event that arrived during the wait beats a normal event that was already queued. High does not reserve permits while its queue is empty. A waiter past the deadline is removed and `acquire` returns false. *See `PriorityPermitGate.java`.*

**Q12. How does fairness decide the cap?** [advanced]

A: Window capacity is `ratePerSecond * windowMillis / 1000` (720 at 12/s and `email-service.fairness.window` of 1 minute). If no other service has a positive count, the caller may use the whole capacity. If another service has sent, the cap is `ceil(share * capacity)` with a floor of 1. Share is `fairness.shares.<service>` or `default-share` (0.5). A share outside `(0, 1]` fails startup. High priority always returns true and does not increment the map. *See `ServiceFairness.java`.*

**Q13. What is released versus kept on the fairness count?** [intermediate]

A: `tryReserve` stores a `ThreadLocal` `Hold` of service and window id. `release` decrements only if the window has not rolled, and is called on breaker refusal, permit timeout, bulkhead full, and classified failure. `keep` drops the hold without decrementing after SMTP accepts, even if `markSent` later throws. A deferral never reserved. *See `ServiceFairness.java`, `EmailEventProcessor.java`.*

## Failures, retries, and the dead letter

**Q14. Which exception types does the classifier treat as "redeliver, do not dead-letter"?** [advanced]

A: `FailureClassifier.redeliverInstead` is true for `DataAccessException`, Kafka's `KafkaException`, Spring Kafka's `KafkaException`, and `TimeoutException` anywhere in a cause chain of at most eight. The processor logs and rethrows. `DefaultErrorHandler` uses `FixedBackOff` of 1000 ms with unlimited attempts, `setAckAfterHandle(false)`, and `setCommitRecovered(false)`. *See `FailureClassifier.java`, `KafkaConsumerConfig.java`.*

**Q15. How does a 4xx differ from a 5xx in code?** [intermediate]

A: Reply codes come from `getReturnCode()` via reflection, so Angus Mail and `com.sun` are not imported. Series 4 is `FailureKind.SMTP_4XX`, bucket `TEMPORARY`, and `circuitBreakerSignal` true. Series 5 aimed at one address (`AddressException`, invalid addresses, or text such as `user unknown`) is `REJECTED_RECIPIENT`, permanent, signal false. Any other 5xx is `SMTP_5XX`, permanent, signal true. *See `FailureClassifier.java`.*

**Q16. Which failures are temporary storage errors, and which attachment failures are permanent?** [intermediate]

A: `ObjectStorageException`, `S3Exception`, `NoSuchKeyException`, `SdkClientException`, and `AmazonS3Exception` are `FailureKind.STORAGE`, temporary, and do not raise the breaker signal. `AttachmentTooLargeException` and `AttachmentRejectedException` are permanent `ATTACHMENT`. A wrong bucket, a bad prefix, a `sizeBytes` mismatch, and an object that changes size while streaming are rejected before or during the copy and are permanent. *See `FailureClassifier.java`, `AttachmentStore.java`.*

**Q17. How does `RetrySchedule` pick the next topic?** [intermediate]

A: `failureCount` 1, 2, and 3 map to `email.retry.30s`, `email.retry.5m`, and `email.retry.1h`. `PERMANENT` returns empty immediately. `UNKNOWN` returns empty once `failureCount` exceeds `email-service.retry.max-unknown-attempts` (3). A temporary failure ignores that cap and stops only after the third topic. Delays are `delay-30s` 30s, `delay-5m` 5m, `delay-1h` 1h. *See `RetrySchedule.java`.*

**Q18. How is jitter applied?** [intermediate]

A: `dueAt` maps a draw in `[0, 1)` onto `delay * (1 ± jitterRatio)`. `jitter-ratio` defaults to 0.2, so a 30s delay lands between 24s and 36s. The ratio is clamped to `[0, 1]`. The due instant is epoch millis in header `email-due-at`. A ratio of 0 means exactly `now + delay`. *See `RetrySchedule.java`, `application.yml`.*

**Q19. What does the retry listener do with a record that is not due yet?** [advanced]

A: It does not sleep. It `seek`s that partition back to the record offset, `pausePartition` on container `email-retry`, and schedules `resumePartition` on the daemon thread `retry-resume`. The factory sets `max.poll.records` to 1 so a later record in the same poll cannot be committed. A missing or unreadable due time is treated as already due. *See `RetryListener.java`, `KafkaConsumerConfig.java`.*

**Q20. Where does a due retry get republished?** [intermediate]

A: `FailurePublisher.republishToMain` reads `priority` from the original JSON. `high` goes to `email.events.high`. Anything else goes to `email.events.normal`. The body is unchanged. Retry headers except `email-due-at` travel with it, and a new `traceparent` is written from the current span. The offset on the retry topic is committed only after that publish returns. *See `FailurePublisher.java`, `RetryListener.java`.*

**Q21. Which headers are written on a dead-letter record?** [intermediate]

A: `email-attempt` (retries already done, 0 when the first failure is permanent), `email-failure-reason` (masked, capped at 2000 characters by the classifier), `email-failure-bucket`, `email-failure-kind`, `email-smtp-reply` when a code exists, `email-original-topic`, and `email-dead-lettered-at`. The processor publishes the dead letter before `markFailed`, then commits. *See `FailureHeaders.java`, `FailurePublisher.java`, `EmailEventProcessor.java`.*

**Q22. How is a fairness deferral different on the wire from a retry?** [intermediate]

A: `publishDeferral` copies an existing `email-attempt` without incrementing it, sets `email-deferral` to `fairness`, sets `email-original-topic` and `email-due-at`, and sets no failure reason or bucket. The topic is still `email.retry.30s`. The row stays `PENDING`. The log line is `deferred`, not `retried`. *See `FailurePublisher.java`, `EmailEventProcessor.java`.*

## Attachments, templates, and the API

**Q23. What is the attachment download sequence?** [intermediate]

A: `fetch` rejects a foreign bucket or a key that is not `<sourceService>/` plus safe segments, with no network call. It then `HeadObject`s every object, checks the real size against the per-file cap, the declared `sizeBytes` when present, and the running total. Only then does `GetObject` copy through an 8192-byte buffer into `es-att-*.bin` under `email-service.attachments.temp-dir`. A size change during the copy is `AttachmentRejectedException`. *See `AttachmentStore.java`.*

**Q24. How are attachment file names and content types made safe?** [intermediate]

A: `AttachmentNames.fileName` keeps the last path segment, drops controls, quotes, slashes, semicolons, and line separators, caps the name at 200 characters, and replaces empty, `.`, or `..` with `attachment`. `contentType` keeps a single `type/subtype` token up to 120 characters. Anything else, including a missing type, becomes `application/octet-stream`. The type is a label, not an access check. *See `AttachmentNames.java`.*

**Q25. Why a temp file instead of the S3 stream?** [intermediate]

A: Jakarta Mail may read a part twice in one send. An S3 stream cannot be rewound. `FileBackedSource.getInputStream` opens the file from the start each time, and `getEncoding` returns `base64` so the library does not scan the file to choose an encoding. `AttachmentStore.delete` runs in a `finally` before `markSent`. Startup deletes leftover `es-att-*` files. *See `FileBackedSource.java`, `EmailEventProcessor.java`.*

**Q26. How is the next template version number chosen?** [advanced]

A: `TemplateRepository.register` is `@Transactional`. It inserts `template_owner` with `ON CONFLICT DO NOTHING`, then `SELECT owning_service … FOR UPDATE`. A different owner throws `TemplateIdTakenException` (HTTP 409, and the body does not name the owner). The version is `max(version)+1`, starting at 1. There is no update and no delete. *See `TemplateRepository.java`, `V3__create_templates.sql`.*

**Q27. What does the render cache store, and what does it refuse to store?** [intermediate]

A: `TemplateRenderer` keeps an access-ordered `LinkedHashMap` of at most `email-service.templates.cache-size` (500) `StoredTemplate` rows, keyed by template id and version. A hit does not touch the database. A miss is loaded and inserted. A missing version is not cached, so a template registered a moment later is visible on the next attempt. Entries do not expire for freshness because versions are immutable. *See `TemplateRenderer.java`.*

**Q28. What does registration reject before anything is stored?** [intermediate]

A: `TemplateRules` requires a lowercase slug id of at most 64 characters, a subject of at most `max-subject-chars` (500) with no line break, HTML and optional text within the byte caps, and at most 50 variable names matching `[A-Za-z][A-Za-z0-9]*` that are not Handlebars reserved words. `TemplateEngine.check` rejects partials (`{{> name}}`), decorators, and subexpressions. A bad template is HTTP 400 and is not inserted. *See `TemplateRules.java`, `TemplateEngine.java`, `TemplateController.java`.*

**Q29. What does preview do, and what does it not do?** [basic]

A: `POST /templates/{templateId}/versions/{version}/preview` renders with the posted `data` and returns subject, HTML, and text. It does not send mail and it does not take a send permit. A missing required variable is 400 and the detail lists the names. A non-owner gets the same 404 as a missing version. *See `TemplateController.java`, `README.md`.*

**Q30. How does the status list query stay on the index?** [intermediate]

A: `GET /emails/failures` requires `from` and `to` as inclusive instants, with `to - from` at most `email-service.api.max-range` (7 days). The default status filter is `FAILED`. `page` starts at 0. `size` defaults to 50 and must be 1 to 100. The SQL filters `source_service`, then `updated_at`, then `status`, and orders by `updated_at DESC, event_id DESC`. That matches `send_status_source_service_updated_at_idx`. There is no total count. *See `StatusController.java`, `SendStatusRepository.java`.*

**Q31. How does the poll limiter differ from the SMTP limiter?** [intermediate]

A: `PollRateLimiter` builds one Resilience4j limiter per calling service: `email-service.api.permits-per-period` (10) per `limit-refresh` (1s), with `timeoutDuration` of zero, so the HTTP thread does not wait. A miss is HTTP 429 with `Retry-After`. Template routes are not on it. The SMTP limiter is per process, not per publisher, and the permit gate waits up to 1 second. *See `PollRateLimiter.java`, `application.yml`.*

**Q32. What does the expiry job delete, and how does it avoid two deleters?** [advanced]

A: `StatusExpiryJob` runs at `email-service.retention.run-delay` (1h) on every instance. One session takes `pg_try_advisory_lock(84031404)`. The others skip. It deletes rows whose `updated_at` is strictly before `now - retention.period` (30 days), 1000 rows at a time (`batch-size`), each statement its own commit, using `send_status_updated_at_idx`. Old `PENDING` rows are deleted too. *See `StatusExpiryJob.java`, `V2__send_status_updated_at_idx.sql`.*

**Q33. What do the state log lines actually say?** [basic]

A: `EventSignals` writes one line per state: `received`, `validated`, `rendered`, `sent`, `failed`, `retried`, `deferred`, `dead lettered`, `refused-by-breaker`, and `no-permit`. `sent` includes `messageId`. A failure includes `reason`, `smtpReply`, and `bucket`. Bodies, template data, recipient lists, and attachment bytes are not logged. Addresses in a reason are masked by `EmailAddressMasker` (`g***@example.com`). *See `EventSignals.java`, `EmailAddressMasker.java`, `README.md`.*

**Q34. Which meters are tagged by publisher, and which three are not?** [intermediate]

A: `email.send`, `email.service.sends`, `email.smtp`, and `email.failure` use a `sourceService` tag capped by `email-service.observability.max-source-services` (50). Past that, new names are `other`. A blank name is `unknown`. The alarm meters have no publisher tag: `email.circuit.breaker.open` (tag `breaker=smtp`), `email.dlt`, and `email.send.failure.rate` (percent over the last 60 seconds on this instance). *See `EmailMetrics.java`, `ServiceTag.java`.*
