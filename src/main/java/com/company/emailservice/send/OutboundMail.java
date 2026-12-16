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
     * a row. Slice 8 will pass priority here so high mail can take permits first;
     * this slice only sends normal traffic and the argument is recorded for that seam.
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
     */
    void send(EmailContent content, String sanitizedHtml, List<StoredAttachment> attachments);
}
