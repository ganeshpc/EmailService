package com.company.emailservice.observe;

import com.company.emailservice.event.EmailAddressMasker;
import com.company.emailservice.failure.ClassifiedFailure;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * One log line and the matching meter for each state of an event.
 *
 * <p>The message is the state name ({@code received}, {@code validated},
 * {@code rendered}, {@code sent}, {@code failed}, {@code retried},
 * {@code deferred}, {@code dead lettered}, {@code refused-by-breaker},
 * {@code no-permit}).
 * The MDC already holds the event ids. A failure also carries {@code reason}
 * and {@code smtpReply}. Addresses inside the reason are masked. The body,
 * the template data and the attachment bytes are not arguments to these methods,
 * so they cannot be logged here.
 */
@Component
public class EventSignals {

    private static final Logger log = LoggerFactory.getLogger(EventSignals.class);

    private final EmailMetrics metrics;
    private final AlertPublisher alerts;

    /**
     * @param metrics send, failure and dead-letter meters
     * @param alerts SNS alerts; a dead letter is counted and may be published
     */
    public EventSignals(EmailMetrics metrics, AlertPublisher alerts) {
        this.metrics = metrics;
        this.alerts = alerts;
    }

    /** The consumer has the record and has parsed it. */
    public void received() {
        log.atInfo().setMessage("received").log();
    }

    /** Schema and code rules passed. The event can be rendered or sent. */
    public void validated() {
        log.atInfo().setMessage("validated").log();
    }

    /** Template mode produced a subject and a body. */
    public void rendered() {
        log.atInfo().setMessage("rendered").log();
    }

    /**
     * The mail server accepted the message.
     *
     * @param sourceService publisher, used only as a bounded metric tag
     * @param priority {@code high} or {@code normal}, a bounded metric tag
     * @param messageId the Message-ID header stored for this event. It is not an
     *     address and not a body, so it is safe to log with the event.
     */
    public void sent(String sourceService, String priority, String messageId) {
        metrics.sent(sourceService, priority);
        log.atInfo().setMessage("sent").addKeyValue("messageId", messageId).log();
    }

    /**
     * The publishing service is over its share. The event was published to the
     * 30-second retry topic as a deferral. This is not a failure: the failure
     * counters are not touched and the status row stays {@code PENDING}.
     *
     * @param nextTopic the retry topic the event was deferred to
     */
    public void deferred(String nextTopic) {
        log.atInfo().setMessage("deferred").addKeyValue("nextTopic", nextTopic).log();
    }

    /**
     * A temporary failure was published to a retry topic.
     *
     * @param failure classified, with a masked reason
     * @param attempt how many retry publishes this makes
     * @param nextTopic the retry topic
     * @param sourceService publisher tag
     */
    public void retried(ClassifiedFailure failure, int attempt, String nextTopic, String sourceService) {
        metrics.failed(failure.bucket(), sourceService);
        log.atInfo().setMessage("retried")
                .addKeyValue("reason", safe(failure.reason()))
                .addKeyValue("smtpReply", reply(failure))
                .addKeyValue("bucket", failure.bucket().name())
                .addKeyValue("attempt", attempt)
                .addKeyValue("nextTopic", nextTopic)
                .log();
    }

    /**
     * The event will not be sent. Logged once, before the dead-letter line.
     *
     * @param failure classified, with a masked reason
     * @param sourceService publisher tag
     */
    public void failed(ClassifiedFailure failure, String sourceService) {
        metrics.failed(failure.bucket(), sourceService);
        log.atInfo().setMessage("failed")
                .addKeyValue("reason", safe(failure.reason()))
                .addKeyValue("smtpReply", reply(failure))
                .addKeyValue("bucket", failure.bucket().name())
                .log();
    }

    /**
     * The event was published to the dead letter topic.
     *
     * @param failure classified, with a masked reason
     */
    public void deadLettered(ClassifiedFailure failure) {
        metrics.deadLettered();
        alerts.deadLettered();
        log.atInfo().setMessage("dead lettered")
                .addKeyValue("reason", safe(failure.reason()))
                .addKeyValue("smtpReply", reply(failure))
                .addKeyValue("bucket", failure.bucket().name())
                .log();
    }

    /** The circuit breaker is open. The offset is not committed. */
    public void refusedByBreaker() {
        log.atInfo().setMessage("refused-by-breaker").log();
    }

    /** No send permit or no bulkhead slot. The offset is not committed. */
    public void noPermit() {
        log.atInfo().setMessage("no-permit").log();
    }

    /** Masks addresses before a reason is written to the log. */
    private static String safe(String reason) {
        return EmailAddressMasker.maskEmailsIn(reason);
    }

    /** SMTP reply code for the log line, or a dash when the failure had none. */
    private static String reply(ClassifiedFailure failure) {
        return failure.smtpReplyCode() == null ? "-" : failure.smtpReplyCode().toString();
    }
}
