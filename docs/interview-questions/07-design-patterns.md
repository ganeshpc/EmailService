# Design patterns

Questions about the patterns in this code, including the ones that were considered and rejected.

## Delivery patterns

**Q1. Where is the claim-check pattern, and what is the claim versus the check?** [basic]

A: The Kafka record is the claim: bucket, key, file name, content type, and optional size. S3 is the store. `AttachmentStore.fetch` is the check, after the dedupe claim and before SMTP. A `SENT` or `FAILED` row returns before any S3 call. The pattern exists because a 10 MB file does not belong in a log whose default max message is about 1 MB. *See `AttachmentStore.java`, `docs/concepts.md`.*

**Q2. Is the status row a transactional outbox?** [advanced]

A: No. An outbox would insert the outgoing message in the same database transaction as the business write, and a relay would publish it. This service does the opposite order on the success path: SMTP first, then `markSent`, then the Kafka offset. Retry and dead-letter publishes are direct `KafkaTemplate` sends, not rows in an outbox table. The gap between SMTP and `markSent` is accepted. *See `EmailEventProcessor.java`, `FailurePublisher.java`.*

**Q3. What pattern makes a duplicate event a no-op after success?** [intermediate]

A: Idempotent consumer, with the idempotency key in the database rather than in the consumer. `INSERT … ON CONFLICT (event_id) DO NOTHING` plus "terminal rows do not send" is the implementation. It is not Kafka exactly-once transactions, and it does not cover the crash after SMTP acceptance. *See `SendStatusRepository.java`, `docs/concepts.md`.*

**Q4. Why are delayed retries a set of topics instead of a delay queue inside the broker?** [intermediate]

A: Kafka has no per-record delay. One topic per delay (`email.retry.30s`, `email.retry.5m`, `email.retry.1h`) plus a due-time header is the usual workaround. `RetryListener` pauses the partition until `email-due-at`, then republishes to the priority's main topic. Sleeping in the consumer would block the partition and can exceed `max.poll.interval.ms`. *See `RetryListener.java`, `RetrySchedule.java`.*

**Q5. What is the dead-letter pattern here, and who is the consumer?** [basic]

A: Permanent failures and exhausted retries are published to `email.dlt` with the original JSON and diagnostic headers. No listener in this process subscribes to it. A person inspects it with `scripts/read-topic` and replays by publishing the value again. Publishers still learn the outcome from the status row, not from the topic. *See `FailurePublisher.java`, `README.md`.*

**Q6. How is the circuit breaker applied, and what is left outside it?** [intermediate]

A: `ProtectedSend` wraps only the SMTP call in Resilience4j breaker `smtp-send`. Render and S3 run before `send`. The breaker records an exception only when `FailureClassifier` sets `circuitBreakerSignal`. On open it pauses containers `email-normal` and `email-high`. That pause is hand-written. The service does not use Spring Cloud Circuit Breaker. *See `ProtectedSend.java`, `pom.xml`.*

**Q7. Where is the bulkhead, and what resource does it isolate?** [basic]

A: Resilience4j bulkhead `smtp-send`, with `maxConcurrentCalls` equal to this instance's SMTP connection slice (5 at 4 instances, 6 at 3). Both priorities share it. A caller that cannot enter within `permit-timeout` gets `BulkheadFullException`, which is treated like a missing permit: no dead letter, offset not committed. It does not isolate the database or S3. *See `ProtectedSend.java`, `CapacityPlan.java`.*

**Q8. Is the rate limiter a classic token bucket?** [intermediate]

A: The design uses that name. The code uses Resilience4j's `RateLimiter`, which grants `limitForPeriod` permits at the start of each 1 second refresh and drops unused ones. A classic token bucket would refill continuously and allow a saved burst. The comment in `ProtectedSend` states that difference. The poll limiter is the same refill rule, with a zero wait. *See `ProtectedSend.java`, `PollRateLimiter.java`, `docs/concepts.md`.*

## Priority, fairness, and coordination

**Q9. What pattern is the priority permit gate?** [intermediate]

A: A single-consumer dispatcher in front of two FIFO deques. Listeners are producers of waiters. The dispatcher is the only caller of the shared limiter and prefers the high deque. It is not a `PriorityBlockingQueue` with timestamps, and high does not hold a reserved quota while idle. The timeout path is "leave the queue and let Kafka redeliver." *See `PriorityPermitGate.java`.*

**Q10. What pattern is per-service fairness?** [intermediate]

A: A sliding-window quota with a deferral, not a rejection. While one publisher is alone it may use the whole window. When a second publisher appears, each is capped at its share. Over the share, the original event is parked on `email.retry.30s` with `email-deferral: fairness`. High priority is an exemption, not a separate quota. *See `ServiceFairness.java`.*

**Q11. Why is the expiry job a leader election and not a partitioned delete?** [intermediate]

A: Every task runs the same schedule. `pg_try_advisory_lock(84031404)` elects one session. The others skip. The lock dies with the connection if the holder dies. The delete is also safe if two ran, because each batch removes already-old rows, but the lock keeps the work on one task. It is not a Kafka consumer group, and it is not a row lock. *See `StatusExpiryJob.java`.*

**Q12. What pattern keeps template versions from colliding?** [advanced]

A: Optimistic insert of the owner (`ON CONFLICT DO NOTHING`) plus a pessimistic `SELECT … FOR UPDATE` on `template_owner` for the rest of the transaction, then `max(version)+1`. Two registrations of the same id serialize on that row. A different service loses with `TemplateIdTakenException`. Versions are append-only, which is what makes the render cache coherent without invalidation. *See `TemplateRepository.java`, `TemplateRenderer.java`.*

## Structure of the code

**Q13. Why are packages by feature instead of by layer?** [basic]

A: `consumer`, `event`, `status`, `template`, `attachment`, `failure`, `send`, `api`, `config`, and `observe` each hold the types for one feature. The processor depends on ports (`OutboundMail`) and repositories, but a new reader can stay inside one package. The README states this layout on purpose. *See `README.md`.*

**Q14. Where is a facade, and what does it hide?** [intermediate]

A: `ProtectedSend` implements `OutboundMail` and hides the rate limiter, the permit gate, the bulkhead, the breaker, the listener pause, and the SMTP timer. `EmailEventProcessor` calls `ensureCapacity` and `send`. Tests can still reach `rateLimiter()` and `circuitBreaker()` to drain or reset them. The processor does not construct Resilience4j objects. *See `ProtectedSend.java`, `send/OutboundMail.java`.*

**Q15. Where is an adapter?** [intermediate]

A: `SmtpEmailSender` adapts `EmailContent` and `StoredAttachment` to Simple Java Mail's `EmailBuilder` and `Mailer`. `FileBackedSource` adapts a temp file to Jakarta Activation's `DataSource` and `EncodingAware`. `GatewayIamFilter` adapts two HTTP headers into a Spring Security `Authentication`. None of those libraries appear in the processor. *See `SmtpEmailSender.java`, `FileBackedSource.java`, `GatewayIamFilter.java`.*

**Q16. Where is a strategy selected from configuration?** [basic]

A: `MailerConfig.strategy` maps `email-service.smtp.transport` onto `TransportStrategy.SMTP`, `SMTP_TLS`, or `SMTPS`. The session properties then follow that choice. Adding a fourth transport is a startup failure, not a runtime fallback. The classifier is closer to a table than a strategy object: one class walks the cause chain. *See `MailerConfig.java`, `FailureClassifier.java`.*

**Q17. Where is cache-aside, and why is there no TTL?** [intermediate]

A: `TemplateRenderer.load` reads the map, and on a miss reads `TemplateRepository.find` and puts the row. A miss that finds nothing is not stored. Versions are immutable, so an entry cannot become stale. The only eviction is least-recently-used when the map passes `email-service.templates.cache-size` (500). *See `TemplateRenderer.java`.*

**Q18. What pattern is `HtmlBodySanitizer` plus escaping?** [intermediate]

A: Two filters on untrusted HTML. Handlebars escaping is the default for `{{name}}`. The OWASP policy (`FORMATTING`, `BLOCKS`, `LINKS`, `TABLES`) is an allow-list applied to full-content HTML and to rendered HTML, including HTML that skipped escaping with triple braces. They are not substitutes. Escaping shows tags as text. Sanitizing deletes tags that are not on the list. *See `TemplateEngine.java`, `HtmlBodySanitizer.java`.*

**Q19. How does the breaker use the observer pattern?** [intermediate]

A: `circuitBreaker.getEventPublisher().onStateTransition` registers one listener in `@PostConstruct`. The listener pauses or resumes Kafka containers and calls `AlertPublisher`. The processor does not poll the breaker state except for the early check in `ensureCapacity`. Half-open does not emit an alert. Open and closed do. *See `ProtectedSend.java`, `AlertPublisher.java`.*

**Q20. What is the factory in the Kafka setup?** [basic]

A: `KafkaConsumerConfig` builds three `ConcurrentKafkaListenerContainerFactory` beans. The retry factory also builds its own `DefaultKafkaConsumerFactory` so `max.poll.records=1` is not applied to the main consumers. Spring's `KafkaListenerEndpointRegistry` is the registry those factories register containers in. `ProtectedSend` looks containers up by id. *See `KafkaConsumerConfig.java`.*

**Q21. Why is `GatewayIamFilter` a `OncePerRequestFilter`?** [intermediate]

A: It must run at most once per request, skip `/actuator/health`, and either set `SecurityContextHolder` or write a problem body and stop. `addFilterBefore(..., AuthorizationFilter.class)` places it where an authenticated request is required. It does not verify SigV4. That already happened at API Gateway. The filter only checks the shared secret and the role map. *See `GatewayIamFilter.java`, `ApiSecurityConfig.java`.*

## Choices that look like a pattern and are not

**Q22. Is fairness a weighted fair queue?** [advanced]

A: No. A weighted fair queue would schedule packets from each flow in proportion to a weight on every dequeue. This code counts completed accepts in a time window and, once a second service has appeared, defers further events from a service over its share. High mail bypasses the count. Order inside a partition is still Kafka's order, except that a deferred event leaves and comes back later. *See `ServiceFairness.java`.*

**Q23. Is the permit gate a semaphore?** [intermediate]

A: The bulkhead is the semaphore: a fixed number of concurrent SMTP calls. The gate is a priority queue in front of a rate limiter. A semaphore would not refill every second and would not prefer high waiters. Confusing them would let 5 concurrent sends ignore the 12 emails/s cap, or would let the rate limiter ignore the connection cap. Both limits exist because the mail server sets both. *See `ProtectedSend.java`, `docs/design.md`.*

**Q24. Why was a second internal send queue rejected?** [intermediate]

A: The design's first version is one consumer that validates, renders, and sends. A second queue would decouple intake from SMTP but would need its own consumer, its own retry story, and a decision about when the offset commits. The Kafka topic is already the buffer. The cost is that a slow SMTP call occupies the partition's listener thread. *See `docs/design.md`, `EmailEventProcessor.java`.*

**Q25. Why is there no repository interface for status?** [basic]

A: `SendStatusRepository` is a concrete `@Repository`. Tests use Testcontainers Postgres rather than a fake. The one seam in front of SMTP is `OutboundMail`, because the send path needs a test double for the limiter and the breaker. The database behaviour, especially `ON CONFLICT` and the advisory lock, is the thing under test. *See `SendStatusRepository.java`, `send/OutboundMail.java`.*

**Q26. What pattern keeps logs correlated without passing ids through every method?** [basic]

A: Mapped diagnostic context. `EventMdc` writes four keys on the current thread and removes them in `finally`. Production's logstash formatter turns that map into JSON fields. It is not a correlation object passed as a method argument. A thread pool that forgot to copy MDC would drop the ids. The alert executor does not log the event body. *See `EventMdc.java`, `application.yml`.*

**Q27. How is tracing a decorator on the existing calls?** [intermediate]

A: `Observation.createNotStarted(...).observe(() -> ...)` wraps render, S3, and SMTP without changing their return types. The Kafka listener observation is configured on the container, not in the listener method. `TraceSampling`'s `ObservationPredicate` drops actuator and scheduled-task observations so a scrape does not become a trace. *See `EmailEventProcessor.java`, `TraceSampling.java`.*

**Q28. What is the saga here, if any?** [advanced]

A: There is no compensating saga. A failed send does not undo an SMTP acceptance, because the service cannot pull a message back out of the mail server. The compensations it does have are local: delete temp files, `fairness.release()` when the send will not count, and leave the row `PENDING` so a retry can continue. A `SENT` row is never moved back to `PENDING`. *See `EmailEventProcessor.java`, `SendStatusRepository.java`.*

**Q29. Why is classification a chain of responsibility over the cause list rather than one exception per bucket?** [intermediate]

A: Simple Java Mail wraps the Jakarta Mail exception, and the reply code may sit on a type this module does not import. The classifier walks up to eight causes, remembers the first `getReturnCode()`, and then applies a fixed priority: storage, template, attachment, SMTP code, address, connection, else unknown. Callers throw the original exception. They do not catch a homemade hierarchy except for the attachment and template types. *See `FailureClassifier.java`.*

**Q30. What would a shared Redis token bucket change?** [advanced]

A: The design rejected it. A shared bucket would keep the fleet at 50/s when a task dies, and it would add a dependency that fails open or closed on its own outage. The static split needs no network hop and goes over budget only if `instances` is wrong. The cost is idle capacity and a config change whenever the task count changes. Terraform locks that count to 3 or 4 so the divisor matches. *See `docs/design.md`, `CapacityPlan.java`, `infra/terraform/ecs.tf`.*

**Q31. Is the gateway filter an authentication provider?** [intermediate]

A: It plays that role without implementing `AuthenticationProvider`. It does not authenticate a password. It checks a pre-shared secret and maps a role ARN to a service name, then installs a `GatewayCaller`. `jwt` mode uses Spring's resource-server filter instead, and that bean is conditional so the two chains are not both registered. *See `GatewayIamFilter.java`, `ApiSecurityConfig.java`.*

**Q32. What pattern is the bounded `sourceService` tag?** [intermediate]

A: A cardinality guard. `ServiceTag` keeps the first `email-service.observability.max-source-services` names (50) and labels the rest `other`. A blank name is `unknown`. Without it, publisher-controlled strings would create unbounded Prometheus and CloudWatch time series. The three alarm meters omit the tag entirely so their dimensions stay stable. *See `ServiceTag.java`, `EmailMetrics.java`.*
