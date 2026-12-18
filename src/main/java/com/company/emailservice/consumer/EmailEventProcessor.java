package com.company.emailservice.consumer;

import com.company.emailservice.attachment.AttachmentStore;
import com.company.emailservice.attachment.StoredAttachment;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
import com.company.emailservice.event.IncomingEmail;
import com.company.emailservice.template.RenderedEmail;
import com.company.emailservice.template.TemplateRenderer;
import com.company.emailservice.failure.ClassifiedFailure;
import com.company.emailservice.failure.FailureClassifier;
import com.company.emailservice.failure.FailureHeaders;
import com.company.emailservice.failure.FailurePublisher;
import com.company.emailservice.failure.RetrySchedule;
import com.company.emailservice.failure.SendFailureMonitor;
import com.company.emailservice.observe.EventMdc;
import com.company.emailservice.observe.EventSignals;
import com.company.emailservice.send.OutboundMail;
import com.company.emailservice.send.SendPermitUnavailableException;
import com.company.emailservice.send.ServiceFairness;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.Claimed;
import com.company.emailservice.status.SendStatusRepository;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * One event, from the raw Kafka message to a committed offset.
 *
 * <p>The event id is the idempotency key. The processor claims a PENDING row keyed
 * by that id, sends only when the row is new or still unfinished, and acknowledges
 * the Kafka offset only after the row is SENT or FAILED and any retry or dead-letter
 * publish has been acknowledged by the broker. A temporary failure leaves the row
 * PENDING, publishes to the next retry topic, and only then acknowledges. The
 * retried event resumes the same row.
 *
 * <p>A database failure or a failed publish is not classified and not dead-lettered.
 * The method throws, the error handler backs off, and Kafka delivers the record
 * again. Dead-lettering an event we could not durably record would lose it.
 *
 * <p>A PENDING row is continued, not skipped. SENT and FAILED are skipped.
 * PENDING is tried again. A crash between SMTP acceptance and the status update,
 * or a drop after DATA and before the 250 reply, can send the email twice.
 * The Message-ID stored on the row at claim time goes out on every attempt, so a
 * mailbox that deduplicates on that header hides the second copy. A server that
 * ignores or rewrites the header does not. A crash between a retry publish and
 * the offset commit can put a second copy on the retry topic. Both are the
 * at-least-once gap. See docs/concepts.md, "At-least-once delivery".
 *
 * <p>Template mode is rendered after the claim and before attachments (design
 * step 3). A duplicate whose row is already SENT or FAILED returns before that
 * render. The version on the event is the version that is rendered, so a template
 * edited later does not change mail already in the queue. A missing variable or
 * an unknown version is permanent and does not download attachments.
 *
 * <p>Attachments are fetched after the claim and before SMTP (design step 4). A
 * duplicate returns before that download, so it does not touch S3. The temp files
 * are deleted when the send returns, including when the send throws. The download
 * is outside the circuit breaker.
 */
@Component
public class EmailEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(EmailEventProcessor.class);

    private final EmailEventParser parser;
    private final SendStatusRepository statuses;
    private final HtmlBodySanitizer sanitizer;
    private final TemplateRenderer templates;
    private final AttachmentStore attachments;
    private final OutboundMail sender;
    private final ServiceFairness fairness;
    private final FailureClassifier classifier;
    private final FailurePublisher publisher;
    private final RetrySchedule schedule;
    private final SendFailureMonitor monitor;
    private final EmailServiceProperties properties;
    private final EventSignals signals;
    private final ObservationRegistry observations;

    /**
     * @param parser schema and code-rule validation
     * @param statuses dedupe row and status updates
     * @param sanitizer HTML allow-list applied to a full-content body
     * @param templates renders a template version after the claim; not used for full content
     * @param attachments S3 claim-check download; no-op when the event has none
     * @param sender rate limit, breaker and pooled SMTP send
     * @param fairness per-service share; over the share the event is deferred, not failed
     * @param classifier temporary, permanent, or unknown
     * @param publisher retry and dead-letter publishes
     * @param schedule which retry topic comes next
     * @param monitor notified after classification; the breaker already recorded the exception
     * @param properties topic names, used when a caller does not pass the source topic
     * @param signals state log lines and meters
     * @param observations parent of the render and S3 spans; the Kafka listener is the parent span
     */
    public EmailEventProcessor(
            EmailEventParser parser,
            SendStatusRepository statuses,
            HtmlBodySanitizer sanitizer,
            TemplateRenderer templates,
            AttachmentStore attachments,
            OutboundMail sender,
            ServiceFairness fairness,
            FailureClassifier classifier,
            FailurePublisher publisher,
            RetrySchedule schedule,
            SendFailureMonitor monitor,
            EmailServiceProperties properties,
            EventSignals signals,
            ObservationRegistry observations) {
        this.parser = parser;
        this.statuses = statuses;
        this.sanitizer = sanitizer;
        this.templates = templates;
        this.attachments = attachments;
        this.sender = sender;
        this.fairness = fairness;
        this.classifier = classifier;
        this.publisher = publisher;
        this.schedule = schedule;
        this.monitor = monitor;
        this.properties = properties;
        this.signals = signals;
        this.observations = observations;
    }

    /**
     * Handles one record from the normal topic. Tests and the listener that do not
     * care about retry headers use this.
     *
     * @param key Kafka message key, expected to equal the event id
     * @param payload JSON value
     * @param acknowledgment manual offset commit handle
     */
    public void process(String key, String payload, Acknowledgment acknowledgment) {
        process(key, payload, properties.getTopics().getNormal(), new RecordHeaders(), acknowledgment);
    }

    /**
     * Handles one record. Returns normally only after the offset may be committed.
     * An exception means "do not commit"; the error handler seeks back so the same
     * record is read again. That is reserved for infrastructure failures.
     *
     * <p>The body and the recipient list are never logged. Addresses inside a
     * failure reason are masked by the classifier before they reach the log.
     *
     * @param key Kafka message key, or null
     * @param payload JSON value
     * @param sourceTopic topic this record was read from
     * @param headers retry headers from a previous attempt; empty on the first delivery
     * @param acknowledgment manual offset commit handle
     */
    public void process(
            String key, String payload, String sourceTopic, Headers headers, Acknowledgment acknowledgment) {
        IncomingEmail incoming = parser.parse(key, payload, sourceTopic);
        String templateId = incoming.content() == null ? null : incoming.content().templateId();
        EventMdc.put(
                incoming.storageId() != null ? incoming.storageId() : key,
                incoming.sourceService(),
                incoming.correlationId(),
                templateId);
        try {
            handle(key, payload, sourceTopic, headers, acknowledgment, incoming);
        } finally {
            EventMdc.clear();
        }
    }

    /**
     * The work of one record. {@link EventMdc} is already set and is cleared by the caller.
     */
    private void handle(
            String key,
            String payload,
            String sourceTopic,
            Headers headers,
            Acknowledgment acknowledgment,
            IncomingEmail incoming) {
        signals.received();
        if (incoming.storageId() == null) {
            // No id means no status row. The dead letter topic still gets the bytes,
            // and the offset is committed so the partition is not stuck.
            ClassifiedFailure failure = classifier.classifyValidation(incoming.failureReason());
            signals.failed(failure, incoming.sourceService());
            deadLetter(key, payload, headers, sourceTopic, failure);
            signals.deadLettered(failure);
            acknowledgment.acknowledge();
            return;
        }

        // Permit and open-breaker checks happen before the row is inserted. A refusal
        // is not a send, so there is no status change and the offset stays put.
        // A fairness deferral is different: the row is written PENDING first, then
        // the event is parked on the 30-second topic. No permit is taken, so a
        // flood of deferred events does not spend the rate the other service needs.
        boolean reserved = false;
        if (incoming.sendable()) {
            signals.validated();
            EmailContent content = incoming.content();
            if (!fairness.tryReserve(content.sourceService(), content.priority())) {
                defer(key, payload, sourceTopic, headers, acknowledgment, incoming);
                return;
            }
            reserved = true;
            try {
                sender.ensureCapacity(content.priority());
            } catch (CallNotPermittedException ex) {
                fairness.release();
                signals.refusedByBreaker();
                throw ex;
            } catch (SendPermitUnavailableException | BulkheadFullException ex) {
                fairness.release();
                signals.noPermit();
                throw ex;
            }
        }

        Claimed claimed = statuses.claim(incoming.storageId(), incoming.sourceService(), incoming.correlationId());
        if (claimed.outcome() == Claim.TERMINAL) {
            if (reserved) {
                fairness.release();
            }
            acknowledgment.acknowledge();
            return;
        }

        if (!incoming.sendable()) {
            permanent(key, payload, headers, sourceTopic, incoming.storageId(), incoming.sourceService(),
                    classifier.classifyValidation(incoming.failureReason()), acknowledgment);
            return;
        }

        EmailContent content = incoming.content();
        // Files are deleted in finally, before markSent. A database error after a
        // successful send still removes them; the redelivery downloads again.
        // A fetch failure deletes its own partial files before it throws.
        // Render is inside the try, before the download: a template failure is
        // permanent and must not touch S3, and a database error while loading the
        // template leaves the offset uncommitted.
        List<StoredAttachment> files = List.of();
        try {
            String safeHtml;
            if (content.templateId() != null) {
                int version = content.templateVersion() == null ? 0 : content.templateVersion();
                EmailContent current = content;
                // No second timer is registered under these names, so the observation
                // meter (tag error only) does not collide with one of ours.
                RenderedEmail rendered = Observation.createNotStarted("email.render", observations)
                        .observe(() -> templates.render(
                                current.sourceService(), current.templateId(), version, current.data()));
                content = content.withRendered(rendered.subject(), rendered.bodyHtml(), rendered.bodyText());
                safeHtml = rendered.bodyHtml();
                signals.rendered();
            } else {
                safeHtml = sanitizer.sanitize(content.bodyHtml());
            }
            // Always called, including an empty list. The store returns immediately then,
            // and the existing order tests assert that this call still happens.
            EmailContent current = content;
            files = Observation.createNotStarted("email.s3", observations)
                    .observe(() -> attachments.fetch(current.attachments(), current.sourceService()));
            // The id was fixed when the row was claimed. A retry of this PENDING
            // row passes the same value, so the header does not change per attempt.
            sender.send(content, safeHtml, files, claimed.messageId());
            // The SMTP call was accepted. Keep the share count even if the status
            // update below throws; a redelivery may send again, with this same
            // Message-ID. That is the at-least-once gap.
            fairness.keep();
        } catch (CallNotPermittedException ex) {
            fairness.release();
            signals.refusedByBreaker();
            throw ex;
        } catch (SendPermitUnavailableException | BulkheadFullException ex) {
            // The row, if the claim inserted one, stays PENDING. Do not retry or dead-letter.
            fairness.release();
            signals.noPermit();
            throw ex;
        } catch (RuntimeException ex) {
            fairness.release();
            onSendFailure(key, payload, headers, sourceTopic, content, ex, acknowledgment);
            return;
        } finally {
            attachments.delete(files);
        }
        statuses.markSent(content.eventId());
        signals.sent(content.sourceService(), content.priority(), claimed.messageId());
        acknowledgment.acknowledge();
    }

    /**
     * Parks an over-share event on the 30-second retry topic. The listener thread
     * returns immediately, so the next event on this partition — another service's
     * mail — is not stuck behind a sleep. The row is PENDING. No failure counter
     * moves and the retry attempt does not increase.
     */
    private void defer(
            String key,
            String payload,
            String sourceTopic,
            Headers headers,
            Acknowledgment acknowledgment,
            IncomingEmail incoming) {
        Claimed claim = statuses.claim(incoming.storageId(), incoming.sourceService(), incoming.correlationId());
        if (claim.outcome() == Claim.TERMINAL) {
            acknowledgment.acknowledge();
            return;
        }
        String retryTopic = properties.getTopics().getRetry30s();
        publisher.publishDeferral(key, payload, retryTopic, sourceTopic, headers);
        signals.deferred(retryTopic);
        acknowledgment.acknowledge();
    }

    /**
     * A send threw. Infrastructure failures propagate so the offset stays put.
     * Anything else is retried or dead-lettered. The monitor is notified. The
     * breaker has already counted a systemic failure inside the send call.
     */
    private void onSendFailure(
            String key,
            String payload,
            Headers headers,
            String sourceTopic,
            EmailContent content,
            RuntimeException failure,
            Acknowledgment acknowledgment) {
        String eventId = content.eventId();
        if (classifier.redeliverInstead(failure)) {
            log.warn("infrastructure failure; offset left uncommitted");
            throw failure;
        }
        ClassifiedFailure classified = classifier.classify(failure);
        monitor.onSendFailure(classified);
        int done = FailureHeaders.attempt(headers);
        int failureCount = done + 1;
        String original = FailureHeaders.originalTopic(headers, sourceTopic);
        Optional<String> next = schedule.nextTopic(classified.bucket(), failureCount);
        if (next.isEmpty()) {
            permanent(key, payload, headers, sourceTopic, eventId, content.sourceService(), classified, acknowledgment);
            return;
        }
        publisher.publishRetry(key, payload, next.get(), failureCount, original, classified);
        signals.retried(classified, failureCount, next.get(), content.sourceService());
        // The row stays PENDING. The commit waits until the retry publish has been acked,
        // which publishRetry does before returning.
        acknowledgment.acknowledge();
    }

    /**
     * Dead-letter first, then mark FAILED, then commit. A crash after the publish
     * and before the status update leaves the row PENDING, so the redelivery
     * dead-letters again and then records the failure. A crash after the status
     * update and before the commit sees a terminal row and commits without sending.
     */
    private void permanent(
            String key,
            String payload,
            Headers headers,
            String sourceTopic,
            String eventId,
            String sourceService,
            ClassifiedFailure classified,
            Acknowledgment acknowledgment) {
        int done = FailureHeaders.attempt(headers);
        String original = FailureHeaders.originalTopic(headers, sourceTopic);
        publisher.publishDeadLetter(key, payload, done, original, classified);
        statuses.markFailed(eventId, classified.reason());
        signals.failed(classified, sourceService);
        signals.deadLettered(classified);
        acknowledgment.acknowledge();
    }

    /** Publishes a record with no storable id to the dead letter topic; the caller then commits. */
    private void deadLetter(
            String key, String payload, Headers headers, String sourceTopic, ClassifiedFailure classified) {
        publisher.publishDeadLetter(
                key,
                payload,
                FailureHeaders.attempt(headers),
                FailureHeaders.originalTopic(headers, sourceTopic),
                classified);
    }
}
