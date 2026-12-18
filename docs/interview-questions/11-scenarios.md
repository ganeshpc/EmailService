# Scenarios and what-if questions

Questions an interviewer can ask as a change to the running system. Answers follow what this code would do, and say when the design text disagrees.

## Duplicates, crashes, and retries

**Q1. The same event id is published twice after the first send is `SENT`. What happens?** [basic]

A: The second delivery loses the insert on `event_id`, sees `SENT`, and commits the offset. No render, no S3, no SMTP. The Kafka key should equal the event id. A mismatched key is a permanent failure stored under the body id, which is a different bug. *See `SendStatusRepository.java`, `EmailEventParser.java`.*

**Q2. The process dies after the mail server accepts the message and before `markSent`. What does the redelivery do?** [advanced]

A: The row is still `PENDING`. The new attempt takes `Claim.RESUME`, reuses `message_id`, and sends again. A mailbox that deduplicates on Message-ID can hide the copy. One that rewrites the header shows two. The offset was never committed, so Kafka delivers the same record. This is the at-least-once gap the design accepts. *See `EmailEventProcessor.java`, `MessageIds.java`.*

**Q3. The SMTP connection drops after DATA and before the 250 reply. Which bucket is that?** [advanced]

A: The server may already have the message, and the client sees a connection error. `FailureClassifier` marks that `TEMPORARY` / `CONNECTION` and raises `circuitBreakerSignal`. The processor publishes to the next retry topic and leaves the row `PENDING`. The retry sends the same Message-ID. One such error does not open the breaker. Three inside the window can. *See `FailureClassifier.java`, `ProtectedSend.java`.*

**Q4. A 550 names one unknown user. Why is the breaker not opened, and where does the event go?** [intermediate]

A: The reply is series 5 and the text matches a recipient rejection (`user unknown` and the related phrases), or the exception is address-level. The kind is `REJECTED_RECIPIENT`, the bucket is `PERMANENT`, and `circuitBreakerSignal` is false. The event is dead-lettered, the row becomes `FAILED`, and the offset is committed. Retrying would only repeat the rejection. *See `FailureClassifier.java`, `EmailEventProcessor.java`.*

**Q5. Every send gets a generic 550 for an hour. What happens to later events?** [advanced]

A: Each of those events is still permanent: `SMTP_5XX` with the signal set, so each one is dead-lettered. The third such call in the window of 10, with a failure rate above 50 percent and at least 3 calls, opens breaker `smtp-send`. Both main listeners pause. Later events stay on `email.events.normal` or `email.events.high` with no status row. After `open-wait` (30s) the listeners resume for one half-open call. The already dead-lettered events stay on `email.dlt` until a person replays them, and a replay of the same event id is a no-op while the `FAILED` row exists. *See `ProtectedSend.java`, `FailureClassifier.java`, `SendStatusRepository.java`.*

**Q6. Postgres is down in the middle of `claim`. What is on the dead-letter topic?** [intermediate]

A: Nothing from this failure. `DataAccessException` makes `redeliverInstead` true. The processor throws, `DefaultErrorHandler` waits 1 second and seeks back, and the offset stays. The event is not classified and not dead-lettered. The same is true of a `KafkaException` or a publish `TimeoutException`. Dead-lettering an event that was not durably recorded would lose it. *See `FailureClassifier.java`, `KafkaConsumerConfig.java`.*

**Q7. The broker acks a retry publish and the process dies before the consumer commit. What do you see?** [advanced]

A: A second copy on the retry topic. The producer idempotence does not cover that gap. It only covers a retry of the same producer send. The duplicate is visible. When each copy becomes due, both are republished to the main topic and both resume the same `PENDING` row. You can get two SMTP attempts. You should not get two Message-IDs. *See `FailurePublisher.java`, `application.yml`, `SendStatusRepository.java`.*

**Q8. An event has no parseable id. Why does the partition not stick?** [intermediate]

A: There is no primary key to insert. The processor publishes the bytes to `email.dlt` and commits. A schema failure that still has a usable id from the body or the key does write a `FAILED` row. The no-id path is the one that must commit without a row, or one poison record would block every later event on that partition. *See `EmailEventProcessor.java`.*

## Load, fairness, and priority

**Q9. One publisher sends 12 emails/s on a 4-task fleet and nobody else is sending. Are they deferred?** [intermediate]

A: No. Capacity for the window is 720 at 12/s and 1 minute, and a service that is alone may use all of it. Deferral starts only after a second service has a positive count in the same window, and only for normal priority. High mail never defers and does not count as that second service. *See `ServiceFairness.java`, `application.yml`.*

**Q10. `billing-service` and `order-service` both send flat out. What does each get?** [advanced]

A: Once both have sent in the window, each is capped at `ceil(0.5 * 720) = 360` accepts on that instance, unless `email-service.fairness.shares` overrides one of them. Further normal events are published to `email.retry.30s` with `email-deferral: fairness` and come back later. They can be deferred again. The row stays `PENDING`. Permits are not taken for the deferred event, so the other service can use the rate. *See `ServiceFairness.java`, `FailurePublisher.java`.*

**Q11. A burst of OTPs arrives while a campaign is using the whole instance rate. Who gets the next permit?** [intermediate]

A: The high waiter that has waited longest. Listener threads do not call the limiter. The dispatcher hands the next permit to the high deque first. High mail is not deferred and does not count as the second service that turns the fairness cap on, so the campaign is slowed only when another normal publisher has also sent in the window. *See `PriorityPermitGate.java`, `ServiceFairness.java`.*

**Q12. No permit arrives within 1 second. What is the publisher's status poll going to show?** [intermediate]

A: No row, if the refusal happened in `ensureCapacity` before the claim. The offset is not committed, so the event is still on the main topic. The log line is `no-permit`. This is not `FAILED` and not a deferral. A poll before the later success is a 404, the same body as an unknown id. After SMTP accepts, the row is `SENT`. *See `EmailEventProcessor.java`, `StatusController.java`.*

**Q13. What breaks if you autoscale to 8 tasks without changing the code?** [advanced]

A: Terraform will not apply `desired_count` 8. If you bypassed that and left `EMAILSERVICE_CAPACITY_INSTANCES` at 4, eight tasks would each take 12/s and 5 connections. The fleet would offer 96 emails/s and 40 connections against caps of 50 and 20. If you set instances to 8, `CapacityPlan` throws at startup because the count must be 1 to 4. The static split is the reason there is no autoscaling. *See `CapacityPlan.java`, `infra/terraform/variables.tf`.*

**Q14. One task dies. What happens to its 12 emails/s?** [intermediate]

A: They sit unused until someone lowers `email-service.capacity.instances` and the task count together. There is no shared bucket to hand the permits to the survivors. Partitions owned by the dead consumer are reassigned inside `{prefix}-normal` or `{prefix}-high`, so the events are not lost. The survivors may then be permit-bound at their own smaller rate, and lag grows. *See `CapacityPlan.java`, `README.md`.*

**Q15. You add partitions to `email.events.normal` to give a noisy publisher its own lane. Does fairness change?** [intermediate]

A: No. The key is the event id, so that publisher's mail is already on every partition. More partitions raise the parallelism cap. They do not isolate a `sourceService`. The durable isolation is a topic only that service can write, its own group, and its own rate. `fairness.shares.<service>: 1.0` turns deferral off for that service while that topic is being added. *See `README.md`, `ServiceFairness.java`.*

## Attachments, templates, and the API

**Q16. The object is uploaded after the event is published. What does the first attempt do?** [intermediate]

A: `HeadObject` gets `NoSuchKey`, wrapped as `ObjectStorageException`. That is temporary, not a breaker signal, and the body is not mailed. The event visits `email.retry.30s`, then `email.retry.5m`, then `email.retry.1h`. If the object exists before those are exhausted, a later attempt sends it. If not, the event is dead-lettered and the row is `FAILED`. *See `AttachmentStore.java`, `FailureClassifier.java`, `RetrySchedule.java`.*

**Q17. `sizeBytes` is 100 and the object is 200. Is the body downloaded?** [basic]

A: No. After `HeadObject`, a declared size that does not match the content length throws `AttachmentRejectedException` before `GetObject`. That is permanent. An omitted `sizeBytes` skips that comparison and still enforces the 10 MB and 17 MB caps on the real size. *See `AttachmentStore.java`, `README.md`.*

**Q18. The object grows while it is being streamed. What lands on disk?** [advanced]

A: The copy throws before writing a byte past the remaining cap, and a length that differs from the head size throws `AttachmentRejectedException`. The partial temp file is deleted inside `fetch`. Nothing is passed to SMTP. The failure is permanent, so it does not sit on a retry topic hoping the object shrinks. *See `AttachmentStore.java`.*

**Q19. A template is edited after events that name version 1 are already on the topic. What do those events render?** [basic]

A: Version 1. The service never updates a `template_version` row. The event names `templateId` and `templateVersion`. There is no "latest" fallback. A new registration inserts version 2. Events that still say version 1 keep rendering version 1, including a cache hit of that immutable row. *See `TemplateRepository.java`, `TemplateRenderer.java`, `docs/concepts.md`.*

**Q20. Two instances register the next version of `order-shipped` at the same time. Can they both get version 2?** [advanced]

A: No. Both insert the owner with `ON CONFLICT DO NOTHING`. Both then `SELECT … FOR UPDATE` on that row. The second waits until the first transaction commits, reads `max(version)`, and inserts the next number. The owner service is the only one allowed through. A different service gets `TemplateIdTakenException` and HTTP 409. *See `TemplateRepository.java`.*

**Q21. `billing-service` polls `order-service`'s event id with a valid token. What is the status code, and what does the body reveal?** [intermediate]

A: 404, detail `No status for that event.` The query requires both the event id and the caller's service name, so the response does not say whether the row exists. The same shape is used for a template GET by a non-owner. Registration is the exception: 409 says the id is claimed and does not name the owner. *See `StatusController.java`, `TemplateController.java`.*

**Q22. A publisher polls failures once per email at 12 emails/s. What happens?** [intermediate]

A: The poll limiter allows 10 requests per second per calling service and does not save unused permits. The eleventh call in that second is 429 with `Retry-After` of 1 second. The SMTP send is not affected. The publisher is supposed to back off. Template routes are not on this limiter, so a register call still succeeds while polls are refused. *See `PollRateLimiter.java`, `application.yml`.*

## Security, deploy, and dependency failures

**Q23. A client calls the task's private IP with a forged `x-email-caller-arn` and no secret. What answers?** [advanced]

A: In `gateway-iam`, a missing or wrong secret is 401, and the body does not say which check failed. The task security group also accepts port 8080 only from the load balancer, and the load balancer only from the VPC link, so the forged request should not get a socket. The filter does not verify SigV4. It trusts the ARN only together with the secret. *See `GatewayIamFilter.java`, `docs/deployment.md`.*

**Q24. The configured role ARN has a path (`role/team/order-service-role`) and the gateway sends an assumed-role ARN. Does it match?** [intermediate]

A: Yes. The directory key is the account and the role name, the last path segment. An assumed-role ARN has no path. An IAM user, the account root, or two ARNs joined by a comma do not match and are 401. A role that parses and is not in the list is 403. *See `IamCallerDirectory.java`.*

**Q25. You deploy with the default yaml and no profile. Why does the process exit?** [basic]

A: Mode is `jwt`, and there is no issuer, no JWK set, no audience, and no dev HMAC secret. `jwtDecoder` throws and the context fails. That is intentional. The `local` profile is what installs the dev key and the audience `email-service`. Production must set `gateway-iam`, the gateway secret, and the caller list instead. *See `ApiSecurityConfig.java`, `application.yml`, `README.md`.*

**Q26. RDS rotates the master password. Which tasks can still open connections?** [advanced]

A: Only tasks that started after `AWSCURRENT` moved, and only after `rotation.tf` has forced a new deployment of that task. Tasks still running with the old environment fail new connections. Existing pooled connections keep working until they are replaced. The rollout is one task at a time, so the window is mixed. The app does not reread the secret while running. *See `docs/deployment.md`, `infra/terraform/rotation.tf`.*

**Q27. The mail server is down and ECS replaces the task because someone added the breaker to health. What gets worse?** [advanced]

A: The new task opens its own breaker. The topic is not drained any faster, and a rolling replacement can drop in-flight SMTP calls. The code leaves `/actuator/health` independent of breaker `smtp-send` for that reason. The open state is an SNS alert and the gauge, not liveness. *See `ProtectedSend.java`, `docs/concepts.md`.*

**Q28. S3 returns 503 on every download. Does the breaker open?** [intermediate]

A: No. Storage failures are `TEMPORARY` / `STORAGE` with `circuitBreakerSignal` false, and the download runs outside `circuitBreaker.executeRunnable`. The events go through the three retry topics and then to `email.dlt`. SMTP permits were already taken before the download, so a flood of failing downloads spends rate and does not pause the listeners. *See `EmailEventProcessor.java`, `FailureClassifier.java`, `ProtectedSend.java`.*

**Q29. You set both `EMAILSERVICE_KAFKA_AUTH=msk-iam` and SCRAM JAAS variables. Which one wins?** [intermediate]

A: The IAM post-processor inserts its property source first and sets `security.protocol` to `SASL_SSL` and the mechanism to `AWS_MSK_IAM`. The SCRAM password is not what the client uses. `docs/configuration.md` says not to set both. There is no SCRAM profile to combine cleanly. *See `MskIamEnvironmentPostProcessor.java`, `docs/configuration.md`.*

**Q30. A campaign publishes high-priority JSON to `email.events.normal`. What is stored?** [basic]

A: A permanent validation failure. A missing priority means `normal`, and the field must match the topic. High on the normal topic, or normal on the high topic, does not send. The row is `FAILED` and the record is on `email.dlt`. Who may write the high topic is a Kafka ACL, not a check in this process. *See `EmailEventParser.java`, `README.md`.*

**Q31. Retention deletes a `PENDING` row that was still going to be retried. What is the user-visible result?** [advanced]

A: The row is gone, including its Message-ID. If the Kafka record is also past the 30-day retention, the event is gone. If a copy is still on a retry topic, the republish claims a new row and a new Message-ID and sends. A publisher reusing the old event id after the delete gets that same fresh claim. Abandoned `PENDING` rows are deleted on purpose so the table stays bounded. *See `StatusExpiryJob.java`, `V4__add_send_status_message_id.sql`.*

**Q32. You turn on Spring's `JavaMailSender` to "simplify" and drop the pool. What hits the mail server?** [intermediate]

A: A new TCP connection per email. The server allows 20 connections in total. `MailerConfig` exists so this process holds only its slice (5 or 6) and reuses them. The bulkhead would no longer match the socket count. Connect setup would sit on the listener thread for every message. The design rejected that library for this reason. *See `MailerConfig.java`, `docs/design.md`.*

**Q33. Trace sampling is 1.0 in production during an incident. What is the cost?** [intermediate]

A: At the full 50 emails/s that is about 50 traces a second instead of about 5, each with render, S3, and SMTP spans, exported to the OTLP endpoint. Actuator scrapes and the scheduled lag and alert jobs stay dropped. The send path does not fail if the exporter is slow, but the collector and Jaeger (or Tempo) take the volume. The default is 0.1 for that reason. *See `application.yml`, `TraceSampling.java`, `README.md`.*

**Q34. A publisher puts `{{> /etc/passwd}}` in a template. What is stored?** [intermediate]

A: Nothing. `TemplateEngine.check` rejects partials, and the loader throws if one is reached anyway. Decorators and subexpressions are rejected too. The only helpers that run are `if`, `unless`, `each`, and `with`. Values are map keys, not Java methods. The response is HTTP 400. *See `TemplateEngine.java`, `TemplateRules.java`.*
