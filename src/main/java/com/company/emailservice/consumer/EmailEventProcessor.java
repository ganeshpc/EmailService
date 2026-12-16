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
import com.company.emailservice.send.OutboundMail;
import com.company.emailservice.send.SendPermitUnavailableException;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import com.company.emailservice.status.Claim;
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
 * <p>A PENDING row is continued, not skipped. The design text says "skip if already
 * seen", which would also skip a crash halfway through. SENT and FAILED are skipped.
 * PENDING is tried again. A crash between SMTP acceptance and the status update can
 * send the email twice. A crash between a retry publish and the offset commit can
 * put a second copy on the retry topic. Both are the at-least-once gap.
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
    private final FailureClassifier classifier;
    private final FailurePublisher publisher;
    private final RetrySchedule schedule;
    private final SendFailureMonitor monitor;
    private final EmailServiceProperties properties;

    /**
     * @param parser schema and code-rule validation
     * @param statuses dedupe row and status updates
     * @param sanitizer HTML allow-list applied to a full-content body
     * @param templates renders a template version after the claim; not used for full content
     * @param attachments S3 claim-check download; no-op when the event has none
     * @param sender rate limit, breaker and pooled SMTP send
     * @param classifier temporary, permanent, or unknown
     * @param publisher retry and dead-letter publishes
     * @param schedule which retry topic comes next
     * @param monitor notified after classification; the breaker already recorded the exception
     * @param properties topic names, used when a caller does not pass the source topic
     */
    public EmailEventProcessor(
            EmailEventParser parser,
            SendStatusRepository statuses,
            HtmlBodySanitizer sanitizer,
            TemplateRenderer templates,
            AttachmentStore attachments,
            OutboundMail sender,
            FailureClassifier classifier,
            FailurePublisher publisher,
            RetrySchedule schedule,
            SendFailureMonitor monitor,
            EmailServiceProperties properties) {
        this.parser = parser;
        this.statuses = statuses;
        this.sanitizer = sanitizer;
        this.templates = templates;
        this.attachments = attachments;
        this.sender = sender;
        this.classifier = classifier;
        this.publisher = publisher;
        this.schedule = schedule;
        this.monitor = monitor;
        this.properties = properties;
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
        if (incoming.storageId() == null) {
            // No id means no status row. The dead letter topic still gets the bytes,
            // and the offset is committed so the partition is not stuck.
            deadLetter(key, payload, headers, sourceTopic, classifier.classifyValidation(incoming.failureReason()));
            log.info("dead lettered event with no usable id reason={}", incoming.failureReason());
            acknowledgment.acknowledge();
            return;
        }
        log.info(
                "received eventId={} sourceService={} correlationId={}",
                incoming.storageId(),
                incoming.sourceService(),
                incoming.correlationId());

        // Permit and open-breaker checks happen before the row is inserted. A refusal
        // is not a send, so there is no status change and the offset stays put.
        if (incoming.sendable()) {
            try {
                sender.ensureCapacity(incoming.content().priority());
            } catch (CallNotPermittedException | SendPermitUnavailableException | BulkheadFullException ex) {
                log.info(
                        "eventId={} not attempted ({}); no status change, offset not committed",
                        incoming.storageId(),
                        ex.getClass().getSimpleName());
                throw ex;
            }
        }

        Claim claim = statuses.claim(incoming.storageId(), incoming.sourceService(), incoming.correlationId());
        if (claim == Claim.TERMINAL) {
            log.info("eventId={} already terminal; not sending", incoming.storageId());
            acknowledgment.acknowledge();
            return;
        }

        if (!incoming.sendable()) {
            permanent(key, payload, headers, sourceTopic, incoming.storageId(),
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
                RenderedEmail rendered = templates.render(
                        content.sourceService(), content.templateId(), version, content.data());
                content = content.withRendered(rendered.subject(), rendered.bodyHtml(), rendered.bodyText());
                safeHtml = rendered.bodyHtml();
                log.info("eventId={} rendered templateId={} version={}",
                        content.eventId(), content.templateId(), version);
            } else {
                safeHtml = sanitizer.sanitize(content.bodyHtml());
            }
            int recipients = content.to().size() + content.cc().size() + content.bcc().size();
            log.info("eventId={} sending recipients={} attachments={}",
                    content.eventId(), recipients, content.attachments().size());
            files = attachments.fetch(content.attachments(), content.sourceService());
            sender.send(content, safeHtml, files);
        } catch (CallNotPermittedException | SendPermitUnavailableException | BulkheadFullException ex) {
            // The row, if the claim inserted one, stays PENDING. Do not retry or dead-letter.
            log.info(
                    "eventId={} not attempted ({}); offset not committed",
                    content.eventId(),
                    ex.getClass().getSimpleName());
            throw ex;
        } catch (RuntimeException ex) {
            onSendFailure(key, payload, headers, sourceTopic, content.eventId(), ex, acknowledgment);
            return;
        } finally {
            attachments.delete(files);
        }
        statuses.markSent(content.eventId());
        log.info("eventId={} marked SENT", content.eventId());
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
            String eventId,
            RuntimeException failure,
            Acknowledgment acknowledgment) {
        if (classifier.redeliverInstead(failure)) {
            log.warn("eventId={} infrastructure failure; offset left uncommitted", eventId);
            throw failure;
        }
        ClassifiedFailure classified = classifier.classify(failure);
        monitor.onSendFailure(classified);
        int done = FailureHeaders.attempt(headers);
        int failureCount = done + 1;
        String original = FailureHeaders.originalTopic(headers, sourceTopic);
        Optional<String> next = schedule.nextTopic(classified.bucket(), failureCount);
        if (next.isEmpty()) {
            permanent(key, payload, headers, sourceTopic, eventId, classified, acknowledgment);
            return;
        }
        publisher.publishRetry(key, payload, next.get(), failureCount, original, classified);
        log.info(
                "eventId={} retried bucket={} kind={} smtpReply={} attempt={} nextTopic={} reason={}",
                eventId,
                classified.bucket(),
                classified.kind(),
                smtpReply(classified),
                failureCount,
                next.get(),
                classified.reason());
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
            ClassifiedFailure classified,
            Acknowledgment acknowledgment) {
        int done = FailureHeaders.attempt(headers);
        String original = FailureHeaders.originalTopic(headers, sourceTopic);
        publisher.publishDeadLetter(key, payload, done, original, classified);
        statuses.markFailed(eventId, classified.reason());
        log.info(
                "eventId={} dead lettered bucket={} kind={} smtpReply={} attempt={} reason={}",
                eventId,
                classified.bucket(),
                classified.kind(),
                smtpReply(classified),
                done,
                classified.reason());
        acknowledgment.acknowledge();
    }

    private void deadLetter(
            String key, String payload, Headers headers, String sourceTopic, ClassifiedFailure classified) {
        publisher.publishDeadLetter(
                key,
                payload,
                FailureHeaders.attempt(headers),
                FailureHeaders.originalTopic(headers, sourceTopic),
                classified);
    }

    private static String smtpReply(ClassifiedFailure classified) {
        return classified.smtpReplyCode() == null ? "-" : classified.smtpReplyCode().toString();
    }
}
