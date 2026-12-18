# Java internals in this service

Questions about the Java 21 language and library features this code actually uses, and the memory behaviour of attachments.

## Records, enums, and the type model

**Q1. Where are records used as the domain model, and what do they buy?** [basic]

A: `IncomingEmail`, `EmailContent`, `AttachmentRef`, `Claimed`, `StatusView`, `StoredTemplate`, `RenderedEmail`, `CapacityPlan`, `FailurePage`, and `IamCallerDirectory.RoleKey` are records. They are immutable carriers with generated accessors, so a parsed event cannot be half-updated. `EmailContent.withRendered` returns a new record after template rendering instead of mutating the parsed one. *See `event/EmailContent.java`, `status/Claimed.java`, `config/CapacityPlan.java`.*

**Q2. Why is `Claim` an enum and not a boolean?** [intermediate]

A: Three outcomes are not two. `FRESH` means this attempt inserted the row. `RESUME` means the row is still `PENDING` and the stored Message-ID must be reused. `TERMINAL` means `SENT` or `FAILED` and the offset may be committed with no send. A boolean would hide the resume path, which is the at-least-once case. *See `Claim.java`, `SendStatusRepository.java`.*

**Q3. What do `FailureBucket` and `FailureKind` split?** [intermediate]

A: The bucket is what the processor acts on: `TEMPORARY`, `PERMANENT`, or `UNKNOWN`. The kind is the table row stored in `email-failure-kind`, such as `SMTP_4XX`, `CONNECTION`, `STORAGE`, `SMTP_5XX`, `REJECTED_RECIPIENT`, `ATTACHMENT`, `TEMPLATE`, `VALIDATION`, or `UNKNOWN`. `ClassifiedFailure` is the record that carries both, plus the masked reason, the optional reply code, and `circuitBreakerSignal`. *See `FailureKind.java`, `FailureBucket.java`, `ClassifiedFailure.java`.*

**Q4. Where does the code use a switch expression rather than a chain of ifs?** [basic]

A: `RetrySchedule.nextTopic` switches on `failureCount` to pick `retry-30s`, `retry-5m`, or `retry-1h`. `MailerConfig.strategy` switches on `SMTP`, `SMTP_TLS`, and `SMTPS` and throws for anything else. Both are exhaustive for the values they accept. A new transport that is only added to yaml would fail startup in the default arm. *See `RetrySchedule.java`, `MailerConfig.java`.*

**Q5. Why are the SQL statements text blocks?** [basic]

A: Java 21 text blocks keep the `INSERT`, the `ON CONFLICT`, and the `FOR UPDATE` readable inside `JdbcTemplate.update` and `query`. The SQL is still ordinary JDBC placeholders (`?`), not string concatenation of event ids. `SendStatusRepository` and `TemplateRepository` are the two places that talk to Postgres. *See `SendStatusRepository.java`, `TemplateRepository.java`.*

## Concurrency

**Q6. How does `PriorityPermitGate` wait without a `BlockingQueue`?** [advanced]

A: Two `ArrayDeque<Waiter>`s sit behind one intrinsic lock. `acquire` adds the waiter, `notifyAll`, then `wait`s in slices of at most 50 ms until `granted` or the nano deadline. The dispatcher thread is the only one that calls the Resilience4j limiter. `wait`/`notify` is used because the grant has to happen under the same lock that checks the deadline, so a timeout and a grant cannot both believe they own the waiter. *See `PriorityPermitGate.java`.*

**Q7. Why is the permit dispatcher a daemon thread?** [intermediate]

A: `new Thread(..., "smtp-permit-gate")` then `setDaemon(true)`. A daemon does not keep a test JVM alive after the last non-daemon thread exits. `close`, from `@PreDestroy`, sets `running` false, interrupts the thread, and `notifyAll`. A permit already handed out is not revoked. The retry resume scheduler is also a daemon, named `retry-resume`, built with `Executors.newSingleThreadScheduledExecutor`. *See `PriorityPermitGate.java`, `RetryListener.java`.*

**Q8. What does `ServiceFairness` put in a `ThreadLocal`, and why is that safe?** [advanced]

A: A `Hold` record of the service name and the window id, on the listener thread that called `tryReserve`. The Kafka container handles one record at a time on that thread, so the next event cannot see the previous hold unless `release` or `keep` forgot to remove it. Both paths call `hold.remove()`. The count map itself is a plain `HashMap` guarded by `synchronized (counts)`, not a concurrent map. *See `ServiceFairness.java`.*

**Q9. Why `LongAdder` on the attachment counters?** [intermediate]

A: `metadataReads` and `downloads` are incremented on whatever listener thread is inside `fetch`. A `LongAdder` spreads the increments across cells so those threads do not bounce one cache line the way a single `AtomicLong` does under contention. `sum()` is only for tests and diagnostics. `EmailMetrics` still uses `AtomicLong` for lag gauges, which are written by the single lag-probe thread. *See `AttachmentStore.java`, `EmailMetrics.java`.*

**Q10. How is the template cache both LRU and safe for concurrent renders?** [advanced]

A: The map is `Collections.synchronizedMap` around a `LinkedHashMap` constructed with `accessOrder` true. `removeEldestEntry` drops the least recently used entry once the size passes `email-service.templates.cache-size` (500). Every `get` and `put` on a synchronized map locks the whole map. That is correct at this size. It would be the wrong structure if render were on the HTTP threads at high QPS and the lock showed up in a profile. *See `TemplateRenderer.java`.*

**Q11. How does the alert path avoid blocking the listener?** [intermediate]

A: `AlertConfig` builds a `ThreadPoolExecutor` with one thread and an `ArrayBlockingQueue` of 32. The rejection handler logs and drops the alert. SNS calls use `apiCallTimeout` and `apiCallAttemptTimeout` of 2 seconds. A full queue or a slow topic does not fail the send and does not hold the Kafka thread. The executor is injected into `AlertPublisher` with `@Qualifier("alertExecutor")`. *See `AlertConfig.java`, `AlertPublisher.java`.*

**Q12. What happens if the permit waiter is interrupted?** [intermediate]

A: `acquire` removes the waiter, restores the interrupt flag with `Thread.currentThread().interrupt()`, and returns whether a grant already happened. Swallowing the interrupt would hide shutdown. The dispatcher treats interrupt plus `running == false` as a reason to stop, including when `limiter.acquirePermission` itself was interrupted. *See `PriorityPermitGate.java`.*

## Streams, IO, and JDBC

**Q13. Which streams does the attachment copy actually use?** [intermediate]

A: `S3Client.getObject` returns a `ResponseInputStream`. `Files.newOutputStream` writes the temp file. `AttachmentStore.copy` reads into one `byte[8192]` and writes only the bytes just read. It does not use `InputStream.readAllBytes`, `ByteArrayOutputStream`, or a `BufferedReader`. `FileBackedSource.getInputStream` later returns a new `FileInputStream` per read. *See `AttachmentStore.java`, `FileBackedSource.java`.*

**Q14. Why is the body-size check `getBytes(UTF_8).length` and not `String.length()`?** [intermediate]

A: `email-service.limits.max-body-bytes` is 512000 bytes, not characters. A string of 500000 emoji can be far more than 500 KB of UTF-8. `EmailEventParser` measures `bodyHtml` that way after the schema has accepted the string. The schema itself cannot express a byte length. The same byte check is applied to rendered HTML and text in `TemplateRenderer`. *See `EmailEventParser.java`, `application.yml`, `TemplateRenderer.java`.*

**Q15. How does reflection read an SMTP code without importing Angus Mail?** [advanced]

A: `FailureClassifier.returnCode` calls `getMethod("getReturnCode")` and invokes it only when the return type is `int`. A missing method returns null and the walk continues. That keeps the classifier on the Jakarta Mail types it already catches (`SendFailedException`, `AddressException`) plus JDK network exceptions, without a compile dependency on `com.sun.mail` or Angus. The cause walk stops at eight throwables or a cycle, using an `IdentityHashMap`. *See `FailureClassifier.java`.*

**Q16. Why `IdentityHashMap` for the cause chain?** [intermediate]

A: `Throwable` equality is not identity. A cause chain that loops, or two different exceptions that compare equal, would either spin or drop a frame. `IdentityHashMap` keys on `==`. The cap of eight still bounds a hostile chain that does not loop. The deepest non-blank message is the one stored, so a wrapper's generic text does not hide the SMTP reply. *See `FailureClassifier.java`.*

**Q17. How are secret comparisons done in constant time?** [advanced]

A: `GatewayIamFilter` hashes the configured secret and the header with SHA-256 and compares the digests with `MessageDigest.isEqual`. It does not use `String.equals`, which returns on the first differing character. A missing header is hashed as the empty string, so the comparison still runs. The raw secret is not kept on the filter after construction, and `GatewayCaller.getCredentials` returns an empty string so the secret is not stored on the security context. *See `GatewayIamFilter.java`.*

**Q18. What does `JdbcTemplate` do with a `SQLException`?** [intermediate]

A: It translates it into a `DataAccessException` subtype. `FailureClassifier.redeliverInstead` treats that as infrastructure: the processor rethrows, the error handler does not commit, and the event is not dead-lettered. A unique-key violation on the claim insert does not surface that way, because the statement uses `ON CONFLICT DO NOTHING` and the update count is zero. *See `SendStatusRepository.java`, `FailureClassifier.java`.*

**Q19. Why is the expiry delete on a raw `Connection`?** [advanced]

A: `pg_try_advisory_lock` is session scoped. `StatusExpiryJob` takes the lock and the deletes on the same connection from `JdbcTemplate.execute(ConnectionCallback)`. `SendStatusRepository.deleteOlderThan` prepares the `DELETE … WHERE event_id IN (SELECT … LIMIT ?)` on that connection. Each batch commits on its own because the connection is in autocommit. The lock is held across batches and released with `pg_advisory_unlock`. *See `StatusExpiryJob.java`, `SendStatusRepository.java`.*

**Q20. What time types cross the JDBC boundary?** [intermediate]

A: The columns are `TIMESTAMPTZ`. Reads use `ResultSet.getObject(..., OffsetDateTime.class)` and convert to `Instant`. Binds use `OffsetDateTime.ofInstant(instant, ZoneOffset.UTC)`. The expiry cutoff is `clock.instant().minus(retention.period)`. The `Clock` bean is `Clock.systemUTC()`, replaceable in tests. *See `SendStatusRepository.java`, `KafkaConsumerConfig.java`.*

## Memory, GC, and the attachment path

**Q21. What does the JVM actually get in the production image?** [basic]

A: The runtime stage is `eclipse-temurin:21-jre-jammy`. The entrypoint is `java -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError -jar /app/email-service.jar`. The heap is 75 percent of the container limit, not a fixed `-Xmx`. An `OutOfMemoryError` kills the process so ECS replaces it instead of continuing in a wedged state. The process runs as uid 10001. *See `Dockerfile`.*

**Q22. Where would a 10 MB attachment land if the code buffered it?** [intermediate]

A: On the heap, once per concurrent send, plus the base64 expansion the mail library writes. `AttachmentStore.copy` allocates only the 8192-byte buffer. The file lives on disk under `${java.io.tmpdir}/email-service-attachments`. The mail library may still buffer the one message it is writing. The bulkhead caps how many of those overlap at `CapacityPlan.connections()` (5 at 4 instances). *See `AttachmentStore.java`, `README.md`.*

**Q23. What did the overlapping-send measurement show about GC pressure?** [advanced]

A: Three simultaneous 10481664-byte attachments expanded to about 43032000 bytes on the wire, and heap sampled every 5 ms grew by 12 MiB. Three 256 KB files grew by 10 MiB, so the extra payload added about 2 MB of heap rather than a copy of each file. The test fails at 16 MB of growth, which is less than two of the large files. A regression that called `readAllBytes` would fail that test. *See `README.md`, `src/test/java/com/company/emailservice/attachment/AttachmentHeapTest.java`.*

**Q24. What else is a large, short-lived allocation on this path?** [intermediate]

A: The event JSON is already a `String` from the Kafka deserializer. Schema validation and the Jackson tree walk that string. Rendered HTML is another string, capped at 512000 bytes, then sanitized into a new string. Those are ordinary young-generation garbage at 12 emails/s per instance. The attachment bytes are the allocation the design refused to put there. *See `EmailEventParser.java`, `TemplateRenderer.java`.*

**Q25. Why is `ExitOnOutOfMemoryError` preferable to catching `OutOfMemoryError`?** [intermediate]

A: An `Error` after a failed allocation leaves the process in an undefined state: a half-updated metric, a stuck lock, or a listener thread that will not return. The flag ends the process. ECS starts a replacement, which has its own empty fairness window and its own breaker. The service does not try to catch `OutOfMemoryError` in `EmailEventProcessor`. *See `Dockerfile`.*

**Q26. What is the lifecycle of a temp file across a crash?** [intermediate]

A: `Files.createTempFile(tempDir, "es-att-", ".bin")` creates it. `fetch` deletes partial files on failure. The processor deletes the finished list in `finally`. A crash between create and delete leaks the file. `@PostConstruct prepareTempDir` deletes `es-att-*` in that directory at startup and does not touch other names. A file still being sent in this process does not exist yet at that moment. *See `AttachmentStore.java`.*

## Small language choices that matter

**Q27. Why `UUID.randomUUID` for Message-IDs?** [intermediate]

A: It is a 122-bit random version-4 UUID, hex, with the domain appended. `MessageIds` documents that two calls do not match, which is what a fresh row after expiry needs. It is not a hash of the event id, so two events never share a header by construction, and a reused event id after the row expires gets a new header. The id is generated before the insert. A lost insert wastes that UUID and does not store it. *See `MessageIds.java`, `SendStatusRepository.java`.*

**Q28. How are email addresses found for masking?** [intermediate]

A: `EmailAddressMasker` uses a regex over the failure text and replaces each match with the first character, `***`, and the domain (`g***@example.com`). An address that does not match the expected shape becomes `***`. The classifier runs this before the reason is logged or stored, and caps the result at 2000 characters. The status column then truncates again at 4000. *See `EmailAddressMasker.java`, `FailureClassifier.java`.*

**Q29. What does `Pattern` compilation at class init reject for a Message-ID domain?** [intermediate]

A: `MessageIds.HOSTNAME` is compiled once. It requires 1 to 253 characters, labels of 1 to 63, and no leading or trailing hyphen. Construction throws `IllegalStateException` with at most 80 characters of the bad value. That is a startup failure, not a per-email failure, so a bad `email-service.smtp.message-id-domain` cannot emit headers a mailbox will not parse. *See `MessageIds.java`.*

**Q30. Why is `Math.clamp` used for jitter?** [basic]

A: `RetrySchedule.dueAt` clamps `jitterRatio` to `[0, 1]` before mapping the unit draw onto `1 ± ratio`. A negative configured ratio cannot invert the window, and a ratio above 1 cannot make the delay negative. The resulting millis are `max(0, round(delay * factor))`, then added to `now`. This is Java 21's `Math.clamp`. *See `RetrySchedule.java`.*

**Q31. Which collections are intentionally not concurrent?** [intermediate]

A: The fairness `HashMap` is guarded by one lock because every update also rolls the window. The permit deques are guarded by the gate lock. The template cache uses a synchronized wrapper rather than `ConcurrentHashMap`, because LRU order needs a single owner of access order. Using `ConcurrentHashMap` there would lose the eldest-entry eviction. *See `ServiceFairness.java`, `TemplateRenderer.java`.*

**Q32. Does this service use virtual threads for listeners or JDBC?** [advanced]

A: No. `application.yml` does not switch the embedded Tomcat or the Kafka listener containers onto virtual threads. Listener threads are the container's platform threads: `email-service.protection.listener-concurrency` and `high-listener-concurrency`, both default 1, plus the retry factory's single thread. A send blocks that thread until SMTP returns. The caps on that wait are `permit-timeout` (1s) at the gate, the bulkhead, and `email-service.smtp.read-timeout` (10s). *See `KafkaConsumerConfig.java`, `ProtectedSend.java`, `application.yml`.*
