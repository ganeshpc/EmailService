# Deep dives

Questions that stay on one mechanism: idempotency, Message-ID, attachments, retries, classification, offsets, shutdown, fairness, permits, and the breaker.

## Idempotency and Message-ID

**Q1. What is the idempotency key, and what is it not?** [basic]

A: The event id, stored as `send_status.event_id VARCHAR(128) PRIMARY KEY`. The Kafka key is the same string so redeliveries stay on one partition, but two consumers can still see two copies. Only the insert `ON CONFLICT (event_id) DO NOTHING` elects a single new row. A `SENT` or `FAILED` row is never sent again. *See `SendStatusRepository.java`, `V1__create_send_status.sql`.*

**Q2. When is the Message-ID chosen, and who is allowed to supply one?** [intermediate]

A: Publishers do not supply it. `MessageIds.generate` returns `<uuid@domain>` before the claim insert, and that value is written in the same `INSERT`. The winner of the conflict is the only attempt that uses the id it generated. A loser of the insert reads the stored `message_id` and, if the row is terminal, does not send. *See `MessageIds.java`, `SendStatusRepository.java`.*

**Q3. Where does the domain in the Message-ID come from?** [intermediate]

A: `email-service.smtp.message-id-domain` when it is set. Otherwise the domain of `email-service.smtp.from-address`, including a display-name form such as `Notifications <notify@host>`, which keeps only the host. The hostname pattern allows single-label names such as `localhost`, rejects underscores and a trailing dot, and a bad value throws during construction so startup fails. The column is `message_id VARCHAR(320)`. *See `MessageIds.java`, `V4__add_send_status_message_id.sql`.*

**Q4. How does a legacy `PENDING` row with a null `message_id` get one id?** [advanced]

A: `assignIfMissing` runs `UPDATE send_status SET message_id = ? WHERE event_id = ? AND message_id IS NULL`, then reads the column back. Under read committed, the second updater waits on the row lock and then matches zero rows, so both attempts read the same stored id. A resume that already has an id does not update it. A null read after the update throws and does not send an id that was not stored. *See `SendStatusRepository.java`.*

**Q5. How does Simple Java Mail keep that header?** [intermediate]

A: `EmailBuilder.fixingMessageId(messageId)` stops the library from minting its own id when the message is saved. The pooled mailer builds the MIME message on the borrowed session and calls `saveChanges`. That path still honours the fixed id. A blank id throws `IllegalArgumentException` before SMTP. *See `SmtpEmailSender.java`.*

**Q6. What breaks the "one email" guarantee even after a successful claim?** [advanced]

A: Two gaps. SMTP can accept the message, then the process can die before `markSent`, or the connection can drop after DATA and before the 250 reply. The row stays `PENDING` and the next delivery sends again with the same Message-ID. A mailbox that ignores or rewrites Message-ID shows both copies. A second gap is a rebalance during the SMTP call: two resumes can both see `PENDING`. *See `EmailEventProcessor.java`, `SendStatusRepository.java`.*

**Q7. What happens when a publisher reuses an event id after 30 days?** [intermediate]

A: `StatusExpiryJob` deletes the row once `updated_at` is older than `email-service.retention.period` (30 days). The next event with that id inserts a new `PENDING` row and a new random Message-ID. It does not collide with the expired header. A young `PENDING` row, including one created long ago and updated by a retry, is kept. *See `StatusExpiryJob.java`, `V4__add_send_status_message_id.sql`.*

## Attachments and the 17 MB cap

**Q8. Why is 17825792 the total, not 17 times 1024 times 1024?** [intermediate]

A: `email-service.limits.max-attachments-total-bytes` is 17825792. The comments treat that as the raw size whose base64 expansion (about 37 percent) stays under the mail server's 25 MB transmitted limit. The per-file cap is 10485760, which is also the schema `maximum` on `sizeBytes`. The body cap is 512000, which is `500 * 1024`, not 500000. *See `application.yml`, `email-event.schema.json`.*

**Q9. When is `sizeBytes` optional, and when is a mismatch permanent?** [intermediate]

A: The schema does not require `sizeBytes`. The parser adds only declared sizes, so an omitted size does not fail the JSON total. `AttachmentStore` always uses `HeadObject` content length. If `sizeBytes` is present and differs from that length, it throws `AttachmentRejectedException` and does not download the body. A missing `Content-Length` is `ObjectStorageException` and is temporary. *See `EmailEventParser.java`, `AttachmentStore.java`.*

**Q10. How can an object grow between Head and Get and still be stopped?** [advanced]

A: The copy stops before writing a byte past the remaining room, which is `min(per-file cap, total cap - bytes already stored)`. If the streamed length differs from the head size, the temp file is deleted and the failure is permanent (`object changed from N bytes to M`). A copy that exceeds the cap throws `AttachmentTooLargeException`. Partial files are deleted before the exception leaves `fetch`. *See `AttachmentStore.java`.*

**Q11. Why does `order-service/../billing-service/file` fail even though it starts with the right prefix?** [intermediate]

A: `allowedKey` requires the key to start with `<sourceService>/` and then rejects any empty, `.`, or `..` segment. There is one bucket and one task role that can read every prefix, so the prefix is the only tie between an object and the publisher. A wrong bucket or a bad key is permanent and makes no S3 call. *See `AttachmentStore.java`.*

**Q12. What did the heap test actually measure?** [advanced]

A: `AttachmentHeapTest` sends through `SmtpEmailSender` into an SMTP server that discards DATA. Three overlapping sends of a 10481664-byte file received about 43032000 bytes after base64, and heap sampled every 5 ms grew by 12 MiB. The same three-way send with 256 KB files grew by 10 MiB. The test fails if growth reaches 16 MB. The copy buffer is 8192 bytes. The bulkhead still caps how many sends overlap. *See `README.md`, `AttachmentStore.java`, `src/test/java/com/company/emailservice/attachment/AttachmentHeapTest.java`.*

**Q13. What breaks if temp files are deleted before `sendMail` returns?** [intermediate]

A: `FileBackedSource` opens the file on every `getInputStream`. Deleting it early makes the second MIME read fail or send a short part. The processor deletes in `finally` after `send` returns, including when send throws. A database error after SMTP success still deletes the files. The redelivery downloads again. *See `EmailEventProcessor.java`, `FileBackedSource.java`.*

**Q14. Why are `NoSuchKey` and `AccessDenied` retried?** [intermediate]

A: The publisher may upload after the event is already on the topic, and an IAM propagation delay can look like access denied. Both become `ObjectStorageException`, bucket `TEMPORARY`, kind `STORAGE`, and they do not set `circuitBreakerSignal`. After the three retry topics they are dead-lettered like any other exhausted temporary failure. *See `ObjectStorageException.java`, `FailureClassifier.java`, `README.md`.*

## Retries, classification, and offsets

**Q15. Why does a temporary failure leave the row `PENDING`?** [intermediate]

A: `onSendFailure` publishes to the next retry topic and acknowledges. It does not call `markFailed`. The retried event resumes that row and reuses `message_id`. Marking it failed would make the later attempt look terminal and skip the send. A permanent failure is the opposite order: dead-letter, then `markFailed`, then commit. *See `EmailEventProcessor.java`.*

**Q16. What is `email-attempt` counting?** [intermediate]

A: How many times the event has already been published to a retry topic. The first temporary failure publishes to `email.retry.30s` with attempt 1. After the 1-hour topic has been used, the next failure is dead-lettered with attempt 3. A permanent failure on the first delivery is dead-lettered with attempt 0. A fairness deferral copies the header and does not add one. *See `FailureHeaders.java`, `RetrySchedule.java`.*

**Q17. What is the difference between `UNKNOWN` and a connection error?** [advanced]

A: A connection, timeout, or socket failure is `TEMPORARY` / `CONNECTION` and raises the breaker signal, including when the type is generic but the message contains `timed out`, `connection reset`, or `broken pipe`. A failure that matches none of the table rows is `UNKNOWN` with signal false. Unknown failures share the same three topics but stop after `max-unknown-attempts` (3) even if a topic is still unused. *See `FailureClassifier.java`, `RetrySchedule.java`.*

**Q18. Why does a generic 5xx both dead-letter the event and count toward the breaker?** [advanced]

A: The bucket for that one event is `PERMANENT`: the same message will be rejected again, so it goes to `email.dlt`. `circuitBreakerSignal` is still true, because a 5xx on every email means the server is refusing work. Three such signals inside the window open the breaker and pause both main listeners. A rejected-recipient 5xx does not raise the signal, so one bad address cannot open it. *See `FailureClassifier.java`, `ProtectedSend.java`.*

**Q19. Does a 4xx also move the breaker?** [advanced]

A: Yes. `fromSmtpCode` sets `circuitBreakerSignal` true for every series-4 reply, and connection errors do the same. The design's prose talks about "the mail server failing across sends" as the systemic case. The code does not have a fourth bucket. It counts those signals in a window of `sliding-window-size` 10, `failure-rate-threshold` 50, and `minimum-number-of-calls` 3. Three systemic failures in a row are enough to open `smtp-send`. *See `FailureClassifier.java`, `application.yml`, `docs/design.md`.*

**Q20. What is committed, and in which order, on the success path?** [advanced]

A: SMTP accept, then `fairness.keep()`, then delete temp files in `finally`, then `markSent`, then `signals.sent`, then `acknowledgment.acknowledge()`. Ack mode is `MANUAL_IMMEDIATE` with sync commits, so the commit finishes on the listener thread before the method returns. Auto-commit is off. A throw before acknowledge leaves the offset where it is. *See `EmailEventProcessor.java`, `KafkaConsumerConfig.java`, `application.yml`.*

**Q21. What happens if the retry publish is acknowledged and the process dies before the consumer commit?** [intermediate]

A: The original record is delivered again, and a second copy can appear on the retry topic or the dead-letter topic. The producer is idempotent, so a producer retry of the same send does not create that copy. The crash-after-ack gap does. The service does not drop the event to hide it. A duplicate on the main topic after republish hits the same `PENDING` row. *See `FailurePublisher.java`, `application.yml`.*

**Q22. Why is `max.poll.records` 1 only on the retry factory?** [intermediate]

A: A not-yet-due record is left uncommitted. If a later record from the same poll were acknowledged, Kafka would treat the waiting offset as done. The normal and high factories do not set this override. They use Spring Boot's consumer factory as-is, plus manual commits. *See `KafkaConsumerConfig.java`.*

## Shutdown, fairness, permits, and the breaker

**Q23. What are the three shutdown clocks, and how do they nest?** [advanced]

A: `spring.kafka.listener.shutdown-timeout` is 45s. The factories copy it onto `ContainerProperties`, because Boot does not apply that property to factories this app builds. `spring.lifecycle.timeout-per-shutdown-phase` is 50s and covers listeners and the web server. `server.shutdown` is `graceful`. ECS `stopTimeout` is 60s, so the phase can finish. *See `application.yml`, `KafkaConsumerConfig.java`, `infra/terraform/ecs.tf`, `docs/configuration.md`.*

**Q24. What does SIGTERM do to an email that is inside SMTP?** [intermediate]

A: The listeners stop polling and wait up to 45s for the in-flight record to finish, update the row, and commit. The web server stops accepting HTTP and waits for the request in flight. A partition left paused by `RetryListener` was never committed. The next start reads that record and either waits out the remaining due time or republishes. `PriorityPermitGate.close` runs from `@PreDestroy` and interrupts the dispatcher. *See `docs/configuration.md`, `RetryListener.java`, `ProtectedSend.java`.*

**Q25. What is a permit timeout, in terms of Kafka and the database?** [intermediate]

A: `ensureCapacity` throws `SendPermitUnavailableException` or the caller sees `BulkheadFullException`. The processor calls `fairness.release()`, logs `no-permit`, and rethrows. No retry topic, no dead letter, and no `FAILED` row. If the claim had already inserted `PENDING` (the bulkhead path is inside `send`, after the claim), the row stays `PENDING`. The offset stays put. *See `EmailEventProcessor.java`, `ProtectedSend.java`.*

**Q26. Why is the open-breaker check both before the claim and inside `send`?** [advanced]

A: `ensureCapacity` throws `CallNotPermittedException` when the state is already `OPEN`, so a refusal writes no row. `send` still goes through `circuitBreaker.executeRunnable`, which can refuse if the breaker opens after the claim. That path also releases the fairness hold, logs `refused-by-breaker`, and does not classify the call as a send failure. The offset stays put. *See `ProtectedSend.java`, `EmailEventProcessor.java`.*

**Q27. How do the listeners actually pause and resume?** [advanced]

A: `watchBreaker` listens to Resilience4j state transitions. `OPEN` calls `pause()` on containers `email-normal` and `email-high` and publishes `circuit breaker open`. `CLOSED` resumes both and publishes `circuit breaker closed`. Any other state, including half-open, resumes both and does not send another alert. The retry container `email-retry` is not in that list. `automaticTransitionFromOpenToHalfOpenEnabled` is true, and `half-open-calls` is 1, after `open-wait` of 30s. *See `ProtectedSend.java`, `application.yml`.*

**Q28. What does the breaker ignore?** [intermediate]

A: `recordException` is `systemic`. Permit timeouts, `BulkheadFullException`, `CallNotPermittedException`, and anything `redeliverInstead` accepts are ignored. So are validation, template, attachment, rejected-recipient, and storage failures, because `circuitBreakerSignal` is false. S3 and template work run outside `executeRunnable`. One bad address does not open the breaker. *See `ProtectedSend.java`, `FailureClassifier.java`.*

**Q29. What breaks if high mail is counted as fairness contention?** [intermediate]

A: The code deliberately does not do that. A password reset would then turn the cap on and cut a bulk sender to its share, and an OTP could be deferred 30 seconds. High always passes `tryReserve` and does not change `counts`. A high publisher that floods still takes permits first. The operational fix is to remove its `WRITE` on `email.events.high`. *See `ServiceFairness.java`, `README.md`.*

**Q30. What breaks if you raise the normal topic's partition count to isolate one publisher?** [intermediate]

A: Nothing about fairness. The message key is the event id, so that publisher's mail is already spread across partitions. Isolation would be a topic only that service can write, its own group, and its own rate. This service does not create those topics. `email-service.fairness.shares` with `1.0` turns deferral off for one service while that topic is being added. *See `README.md`, `ServiceFairness.java`.*

**Q31. What happens to the fairness window when the clock crosses a boundary mid-send?** [advanced]

A: `roll` clears `counts` when `epochMillis / windowMillis` changes. `release` then sees a different bucket on the `Hold` and does not decrement the new window. `keep` only clears the `ThreadLocal`, so a send accepted just before the roll still occupied the old window and does not occupy the new one. The map is guarded by `synchronized (counts)`. *See `ServiceFairness.java`.*

**Q32. What breaks if listener threads called `RateLimiter.acquirePermission` themselves?** [intermediate]

A: A normal thread could take the next permit while a high thread was already waiting, because Resilience4j does not know about priority. The gate is the only caller. Tests that drain the limiter on purpose are the documented exception. A timeout removes the waiter. If the dispatcher grants the permit in the same moment, `acquire` still returns the granted flag. *See `PriorityPermitGate.java`, `docs/concepts.md`.*

**Q33. What does the gauge report in half-open?** [intermediate]

A: `email.circuit.breaker.open` is 1 only when the state is `OPEN`, and 0 when closed or half-open. The tag is `breaker=smtp`. An open breaker during the mail-outage drill in the README pauses both main listeners. Events already attempted can still return through `email.retry.30s`, because the retry listener keeps running. *See `ProtectedSend.java`, `README.md`.*

**Q34. What is lost if `markFailed` runs before the dead-letter publish?** [advanced]

A: The code does the opposite: `publishDeadLetter` first, then `markFailed`, then acknowledge. A crash after the publish and before the status update leaves `PENDING`, so the redelivery dead-letters again and then records the failure. A crash after the status update and before the commit sees a terminal row and commits without sending. Reversing the order could commit a `FAILED` row and then fail the publish, leaving no DLT record while the offset might still be uncommitted and the next attempt would see a terminal row and skip. *See `EmailEventProcessor.java`.*
