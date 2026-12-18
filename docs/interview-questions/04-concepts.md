# Email and messaging concepts

Questions about SMTP, MIME, Message-ID, authentication of mail, bounces, and Kafka delivery semantics, tied to this service where the code takes a position.

## SMTP and replies

**Q1. What does an SMTP conversation do, in one pass?** [basic]

A: The client connects, reads a greeting, says hello (`EHLO` or `HELO`), optionally starts TLS and authenticates, names the sender (`MAIL FROM`), names each recipient (`RCPT TO`), sends the message (`DATA`), and waits for a final reply. This service blocks in `mailer.sendMail(..., false)` until that final answer or a timeout. It does not pipeline several messages on one call. *See `SmtpEmailSender.java`.*

**Q2. What do the first digits 2, 4, and 5 mean?** [basic]

A: 2xx means the server accepted the command. 4xx means a temporary refusal: try the same message later. 5xx means a permanent refusal of this message. `FailureClassifier` treats series 4 as `SMTP_4XX` and temporary, and series 5 as permanent. A code that is neither is `UNKNOWN`. *See `FailureClassifier.java`, `docs/concepts.md`.*

**Q3. Why is greylisting a 4xx and not a failure of the email?** [intermediate]

A: Greylisting asks the client to come back later, often with a 4xx on `RCPT TO` or `DATA`, and then accepts the same message. The classifier keeps a 4xx temporary even when it names one recipient. The event goes to the next retry topic with the same Message-ID. A 5xx that names one recipient is `REJECTED_RECIPIENT` and is not retried. *See `FailureClassifier.java`.*

**Q4. What is the difference between port 587 and port 465?** [intermediate]

A: 587 is the submission port that upgrades with STARTTLS. This service selects that by `email-service.smtp.transport=SMTP_TLS`, which sets `mail.smtp.starttls.enable` and `starttls.required`. 465 is implicit TLS from the first byte, selected by `SMTPS`. Terraform picks `SMTP_TLS` for port 587 and `SMTPS` for port 465. Local Mailpit is plain `SMTP` on 1025. *See `MailerConfig.java`, `docs/deployment.md`, `application-local.yml`.*

**Q5. Why must `ssl.checkserveridentity` be set explicitly?** [advanced]

A: Jakarta Mail leaves hostname verification off unless the property is set, so a certificate minted for another host would be accepted. `MailerConfig.sessionProperties` sets `mail.smtp.ssl.checkserveridentity` and the `smtps` twin to true only for `SMTP_TLS` and `SMTPS`. It never sets `ssl.trust=*`, which would trust every certificate. The startup log records host, port, transport, and whether auth is on, and it does not record the password. *See `MailerConfig.java`.*

**Q6. What is a connection timeout versus a read timeout here?** [intermediate]

A: `email-service.smtp.connect-timeout` (5s) is `mail.smtp.connectiontimeout`, how long to wait for TCP. `read-timeout` (10s) is both `mail.smtp.timeout` and `mail.smtp.writetimeout`, so a hung server cannot hold the consumer thread past that read or write. A zero or overflowing value fails startup. The S3 client has a separate `email-service.attachments.call-timeout` of 30s. *See `MailerConfig.java`, `AttachmentConfig.java`.*

**Q7. Why does this service not batch SMTP?** [intermediate]

A: Each event needs its own accept or reject so the status row, the retry decision, and the Message-ID stay per message. One `RCPT` failure inside a batch would be ambiguous. `SmtpEmailSender` sends one `Email` and throws on failure, which the processor leaves as `PENDING` when the failure is temporary. *See `SmtpEmailSender.java`, `docs/design.md`.*

## MIME, Message-ID, and mail authentication

**Q8. What is a MIME message?** [basic]

A: A set of headers plus a body that can be `multipart`: an HTML part, an optional plain-text part, and attachments, each with `Content-Type` and `Content-Transfer-Encoding`. This service sets HTML with `withHTMLText`, plain text when `bodyText` is non-blank, and each attachment as its own part forced to base64. *See `SmtpEmailSender.java`.*

**Q9. What is a Message-ID, and who generates it here?** [basic]

A: An RFC 5322 `msg-id` header, shaped `<left@domain>`, that identifies one message. This service generates `<uuid@domain>` in `MessageIds` and stores it on `send_status.message_id` at claim time. Publishers cannot set it. The same value is passed to `fixingMessageId` on every attempt of that row. *See `MessageIds.java`, `docs/concepts.md`.*

**Q10. Why does a stable Message-ID not make delivery exactly-once?** [advanced]

A: It is only a hint to the mailbox. Gmail often hides a second copy with the same Message-ID. A server that ignores the header, or replaces it with its own, delivers both. The send still happens, and the retry schedule does not change. The database and SMTP still commit separately. *See `docs/concepts.md`, `README.md`.*

**Q11. What is the difference between `Message-ID` and the Kafka key?** [intermediate]

A: The Kafka key is the event id and chooses the partition. The Message-ID is a mail header minted by this service. They are not the same string. The event id is also `send_status.event_id`. The Message-ID is a separate column added in `V4__add_send_status_message_id.sql`. *See `V4__add_send_status_message_id.sql`, `EmailEventParser.java`.*

**Q12. What do SPF, DKIM, and DMARC each prove?** [intermediate]

A: SPF checks that the sending IP is allowed to use the envelope domain. DKIM checks a cryptographic signature over selected headers and the body, so a forwarder can break SPF and still pass DKIM. DMARC says what to do when SPF or DKIM fails alignment with the `From` domain, and where to send aggregate reports. This service does not sign DKIM, publish SPF, or evaluate DMARC. It submits to the company mail server, which is where those controls would live. *See `docs/design.md`.*

**Q13. Why is an unrestricted `From` header dangerous next to DMARC?** [advanced]

A: The service will send whatever `from` the publisher set, or `notification@companyname.com` when it is absent. If that domain's DMARC policy is `reject` and the company server is not an aligned sender, recipients drop the mail. The failure, when the server rejects it during SMTP, is a permanent SMTP error on this event. There is no allow-list in `SmtpEmailSender`. *See `SmtpEmailSender.java`, `docs/design.md`.*

**Q14. What is the envelope sender versus the header `From`?** [intermediate]

A: The header `From` is what the reader sees. The envelope sender (`MAIL FROM`) is where bounces go. Simple Java Mail derives the envelope from the from address it was given. This service does not set a separate return-path. A bounce therefore arrives at that mailbox later, after `SENT` has already been stored. *See `SmtpEmailSender.java`, `docs/design.md`.*

**Q15. What is a bounce, and why is it not a dead letter?** [intermediate]

A: A bounce is a later report that the mailbox rejected or could not store a message the server had already accepted. `email.dlt` is for events this process refused or gave up on before or during SMTP. Nothing here reads a bounce mailbox or sets a `BOUNCED` status. The design says a later version could match the bounce to the stored Message-ID. *See `docs/design.md`, `README.md`.*

**Q16. What is a complaint, as distinct from a bounce?** [basic]

A: A complaint is a recipient marking the mail as spam. It also arrives after acceptance, usually through a feedback loop, and it is not an SMTP reply code this process sees. The service does not track complaints. Publishers own consent and unsubscribes. *See `README.md`, `docs/design.md`.*

## HTML, headers, and size

**Q17. Why can a subject line break become a second header?** [intermediate]

A: RFC 5322 headers are separated by CRLF. A newline in a rendered subject would start another header, which is header injection. `TemplateRenderer` rejects a line break in the rendered subject. `AttachmentNames` strips CR, LF, quotes, and semicolons from file names for the same reason on `Content-Disposition`. *See `TemplateRenderer.java`, `AttachmentNames.java`.*

**Q18. Why are template values escaped and also sanitized?** [intermediate]

A: `{{name}}` HTML-escapes so `<b>` shows as text. `{{{name}}}` and `{{& name}}` do not escape. `HtmlBodySanitizer` then runs the OWASP policy on the finished HTML, so a `<script>` in an unescaped value is removed anyway. The subject and the plain-text part use `EscapingStrategy.NOOP` and are not sanitized, because they are not HTML. *See `TemplateEngine.java`, `HtmlBodySanitizer.java`.*

**Q19. Why does base64 change the size cap?** [intermediate]

A: SMTP transmits binary attachments as 7-bit text. Base64 uses 4 characters for every 3 bytes, and line breaks add more, about 37 percent. A 25 MB server limit is therefore smaller than 25 MB of raw files. The service caps the raw total at 17825792 bytes so the encoded message stays under that limit. *See `application.yml`, `docs/design.md`.*

**Q20. What does `Content-Transfer-Encoding: base64` avoid in this code?** [advanced]

A: `MimeUtility.getEncoding` would otherwise read the whole `DataSource` to choose 7bit or base64. `FileBackedSource.getEncoding` returns `base64`, and `SmtpEmailSender` also passes `ContentTransferEncoding.BASE_64`. `DataHandler.writeTo` then copies the file with an 8 KB buffer and does not rewrite `text/*` or `image/*` bytes. *See `FileBackedSource.java`, `AttachmentNames.java`.*

## Kafka semantics

**Q21. What does at-least-once mean for this consumer?** [intermediate]

A: The service would rather send a duplicate than lose an event. Offsets move only after the status row is durable and any retry or dead-letter publish has been acknowledged. A crash in the gap sends or publishes again. Exactly-once would require SMTP and Postgres to commit together, which they cannot. *See `docs/concepts.md`, `EmailEventProcessor.java`.*

**Q22. What does `acks=all` plus idempotence guarantee, and what does it not?** [advanced]

A: The producer does not treat a retry or dead-letter publish as done until every in-sync replica has it, and a producer retry of that same send does not append a second copy. `max.block.ms` is 10000 so a metadata wait gives up and the listener can be redelivered instead of blocking for a minute. A crash after the broker ack and before the consumer commit can still publish one more copy. That is visible at-least-once. *See `application.yml`, `FailurePublisher.java`.*

**Q23. Why does the MSK policy allow transactional ids if the service opens no transaction?** [advanced]

A: An idempotent producer in Kafka 2.8+ needs `kafka-cluster:WriteDataIdempotently` on the cluster, and MSK IAM also requires transactional-id access for that producer. `infra/terraform/iam.tf` grants both. The application yaml does not set a transactional id and the processor does not call `executeInTransaction`. *See `infra/terraform/iam.tf`, `application.yml`.*

**Q24. What is a consumer group offset?** [basic]

A: The group's bookmark in a partition: every record before it is done. This service turns `enable-auto-commit` off and commits inside `acknowledge()` because ack mode is `MANUAL_IMMEDIATE` and commits are synchronous. If processing throws, the bookmark stays and the error handler seeks back. *See `KafkaConsumerConfig.java`, `application.yml`.*

**Q25. What is a rebalance, and why did one shared group hurt?** [intermediate]

A: When members join or leave, Kafka revokes partitions and assigns them again. The normal listener and the retry listener used to share group `email-service`, so starting the retry container rebalanced the normal listener off its partitions. Separate groups (`email-service-normal`, `email-service-high`, `email-service-retry`) stop that. A rebalance during SMTP can still duplicate a send. *See `ConsumerGroupNames.java`, `SendStatusRepository.java`.*

**Q26. What is `auto.offset.reset=earliest` for?** [basic]

A: When a group has no committed offset, the consumer starts at the beginning of the retained log. That matters on the first deploy and after a group rename. It does not replay offsets that are already committed. Retention on the platform topics is 30 days (`retention.ms` 2592000000 in the deployment notes). *See `application.yml`, `docs/deployment.md`.*

**Q27. What is the `traceparent` header?** [intermediate]

A: The W3C trace-context header: version, trace id, parent span id, and flags. It is not a field in the event JSON. Listener observation is on, so the consumer continues the publisher's trace when the header is present. `FailurePublisher` writes a new `traceparent` on retry, dead-letter, and republish records. A publisher that omits the header starts a new trace here. *See `application.yml`, `KafkaConsumerConfig.java`, `docs/concepts.md`.*

**Q28. Why is pausing a partition different from pausing a container?** [advanced]

A: `RetryListener` pauses one `TopicPartition` so other retry partitions can still be polled, and the seek happens on the consumer thread because a `KafkaConsumer` is not thread-safe. `ProtectedSend` pauses the whole `email-normal` and `email-high` containers when the breaker opens, so no new main-topic records are processed. The retry container stays up and only republishes. *See `RetryListener.java`, `ProtectedSend.java`.*

**Q29. What is consumer lag, as this service measures it?** [intermediate]

A: End offset minus the group's committed offset. `TopicLagProbe` reads that on a schedule (`email-service.observability.lag-interval`, 30s) and sets gauges `email.consumer.lag` for `normal` and `high`, and `email.retry.depth` for `retry-30s`, `retry-5m`, and `retry-1h`. `email.dlt` is a counter of publishes, not lag, because nothing consumes that topic. Lag is not a CloudWatch alarm in Terraform. The design named it and did not fix a threshold. *See `TopicLagProbe.java`, `EmailMetrics.java`, `docs/deployment.md`.*

**Q30. What does a dead-letter topic buy you, and what does it not?** [intermediate]

A: It keeps a poison or exhausted event off the main partition so later mail can move, and it keeps the original JSON plus headers for a person to inspect. `scripts/read-topic` prints those records locally. It does not notify the publisher. The publisher polls status. Replay is a new publish of the same value to the main topic, not a consumer on `email.dlt`. *See `FailurePublisher.java`, `README.md`.*

**Q31. Why is the claim check better than embedding the file?** [basic]

A: The queue stays small, retries do not copy 10 MB, and the service can refuse a foreign bucket or prefix before it downloads. The cost is a second system: the object can be missing, denied, or deleted by the 30-day S3 lifecycle while the event is still retrying. Those S3 errors are temporary until the retry topics are used up. *See `AttachmentStore.java`, `infra/terraform/s3.tf`.*

**Q32. What is backpressure in this design, and where is it missing?** [advanced]

A: Kafka retains events when the instance is out of permits or the breaker is open, because the offset is not committed or the listener is paused. That is the buffer for spikes above 50 emails/s. There is no shared limiter, so a dead task's 12/s sits unused. Fairness defers one publisher onto `email.retry.30s` instead of blocking the partition with a sleep. A flood of high mail is not deferred. *See `README.md`, `ServiceFairness.java`, `ProtectedSend.java`.*
