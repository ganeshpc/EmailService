package com.company.emailservice.consumer;

import com.company.emailservice.event.EmailAddressMasker;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
import com.company.emailservice.event.IncomingEmail;
import com.company.emailservice.send.SmtpEmailSender;
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.SendStatusRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * One event, from the raw Kafka message to a committed offset.
 *
 * <p>The event id is the idempotency key. The processor claims a PENDING row keyed
 * by that id, sends only when the row is new or still unfinished, and acknowledges
 * the Kafka offset only after the row is SENT or FAILED. Acknowledging is the offset
 * commit. Doing it earlier would let a crash drop the message. Doing it when the
 * send throws would drop an email whose row is still PENDING.
 *
 * <p>A PENDING row is continued, not skipped. The design text says "skip if already
 * seen", which would also skip a crash halfway through. This slice follows the more
 * specific rule: SENT and FAILED are skipped, PENDING is tried again. The cost is
 * described on {@link SendStatusRepository}: a crash between SMTP acceptance and the
 * status update can send the email twice.
 */
@Component
public class EmailEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(EmailEventProcessor.class);

    private final EmailEventParser parser;
    private final SendStatusRepository statuses;
    private final HtmlBodySanitizer sanitizer;
    private final SmtpEmailSender sender;

    /**
     * @param parser schema and code-rule validation
     * @param statuses dedupe row and status updates
     * @param sanitizer HTML allow-list applied before send
     * @param sender pooled SMTP send
     */
    public EmailEventProcessor(
            EmailEventParser parser,
            SendStatusRepository statuses,
            HtmlBodySanitizer sanitizer,
            SmtpEmailSender sender) {
        this.parser = parser;
        this.statuses = statuses;
        this.sanitizer = sanitizer;
        this.sender = sender;
    }

    /**
     * Handles one record. Returns normally only after the offset may be committed,
     * and the commit is the {@code acknowledgment.acknowledge()} call in this method.
     * An exception means "do not commit"; the error handler seeks back so the same
     * record is read again.
     *
     * <p>The body and the recipient list are never logged. The log line carries the
     * event id, the publisher, and a recipient count.
     *
     * @param key Kafka message key, expected to equal the event id
     * @param payload JSON value
     * @param acknowledgment manual offset commit handle; committing it is permanent
     *     for this consumer group
     */
    public void process(String key, String payload, Acknowledgment acknowledgment) {
        IncomingEmail incoming = parser.parse(key, payload);
        // No id means no status row. Committing would forget the message with nothing
        // stored. Leaving it uncommitted blocks the partition until a later slice can
        // dead-letter a message that has no id. That is deliberate.
        if (incoming.storageId() == null) {
            throw new IllegalStateException("event has no usable id; offset left uncommitted");
        }
        log.info(
                "received eventId={} sourceService={} correlationId={}",
                incoming.storageId(),
                incoming.sourceService(),
                incoming.correlationId());

        Claim claim = statuses.claim(incoming.storageId(), incoming.sourceService(), incoming.correlationId());
        if (claim == Claim.TERMINAL) {
            log.info("eventId={} already terminal; not sending", incoming.storageId());
            // The row was updated by the earlier attempt. Committing now is still
            // "commit only once the status row is durable."
            acknowledgment.acknowledge();
            return;
        }

        if (!incoming.sendable()) {
            statuses.markFailed(incoming.storageId(), incoming.failureReason());
            log.info("eventId={} failed permanently: {}", incoming.storageId(), incoming.failureReason());
            acknowledgment.acknowledge();
            return;
        }

        EmailContent content = incoming.content();
        String safeHtml = sanitizer.sanitize(content.bodyHtml());
        int recipients = content.to().size() + content.cc().size() + content.bcc().size();
        log.info("eventId={} sending recipients={}", content.eventId(), recipients);
        try {
            sender.send(content, safeHtml);
        } catch (RuntimeException ex) {
            // Stay PENDING. Do not acknowledge. Kafka will deliver this event again.
            // The mail library's own message often hides the real failure, so log the
            // cause type as well. Addresses inside either message are masked.
            String detail = failureChain(ex);
            log.warn(
                    "eventId={} send failed ({}); status stays PENDING and the offset is not committed",
                    content.eventId(),
                    detail);
            throw new IllegalStateException("smtp send failed for event " + content.eventId() + ": " + detail, ex);
        }
        statuses.markSent(content.eventId());
        log.info("eventId={} marked SENT", content.eventId());
        // The status row is durable before this line. The commit is synchronous
        // (see KafkaConsumerConfig), so it finishes before this method returns.
        acknowledgment.acknowledge();
    }

    /**
     * Walks the cause chain so a wrapped SMTP failure still shows the innermost
     * reason. Each message is masked; the chain is capped so a loop cannot grow it.
     *
     * @param failure the exception thrown by the sender
     * @return a single line of type and message for each cause
     */
    private static String failureChain(Throwable failure) {
        StringBuilder detail = new StringBuilder();
        Throwable cursor = failure;
        int depth = 0;
        while (cursor != null && depth < 6) {
            if (detail.length() > 0) {
                detail.append(" <- ");
            }
            detail.append(cursor.getClass().getSimpleName())
                    .append(": ")
                    .append(EmailAddressMasker.maskEmailsIn(String.valueOf(cursor.getMessage())));
            cursor = cursor.getCause();
            depth++;
        }
        return detail.toString();
    }
}
