package com.company.emailservice.send;

import com.company.emailservice.attachment.StoredAttachment;
import com.company.emailservice.event.EmailContent;
import java.util.List;

/**
 * The send step the processor calls. The production bean is the protected sender:
 * rate limit, bulkhead and circuit breaker around SMTP. Tests pass a fake.
 */
public interface OutboundMail {

    /**
     * Takes a rate-limiter permit and refuses the call when the circuit breaker is
     * open. Called before the status row is inserted, so a refusal does not write
     * a row and the offset stays put. {@code high} is served ahead of {@code normal}
     * when both are waiting. The permit budget is still the one instance rate.
     *
     * @param priority {@code normal} or {@code high}
     */
    void ensureCapacity(String priority);

    /**
     * Sends one message. The breaker and the bulkhead wrap the SMTP call.
     *
     * @param content validated full-content event
     * @param sanitizedHtml HTML with scripts and event handlers removed
     * @param attachments temp files from the claim-check download; empty when there are none.
     *     The caller deletes them after this method returns, including when it throws.
     * @param messageId the Message-ID stored on the status row at claim time.
     *     The same value is sent on every attempt. This method does not mint a new one.
     */
    void send(EmailContent content, String sanitizedHtml, List<StoredAttachment> attachments, String messageId);
}
