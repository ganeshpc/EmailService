package com.company.emailservice.event;

import java.util.List;
import java.util.Map;

/**
 * An event that has passed validation and is ready to send, or to render and then send.
 *
 * <p>{@code from} is null when the publisher did not set one; the sender then uses
 * the configured default. {@code cc} and {@code bcc} are empty lists, never null,
 * when the event omitted them. {@code bodyText} is null when there is no plain-text
 * part. {@code bodyHtml} is the publisher's HTML, not yet sanitized.
 *
 * @param eventId dedupe key, also the Kafka message key
 * @param sourceService publisher name, stored on the status row
 * @param correlationId publisher's own reference, such as an order id; may be null
 * @param from sender address, or null to use the default
 * @param to recipients; at least one
 * @param cc copy recipients; may be empty
 * @param bcc blind-copy recipients; may be empty
 * @param subject subject line
 * @param bodyHtml HTML body before sanitizing; null in template mode until render
 * @param bodyText optional plain-text part; null when the event or the template has none
 * @param priority {@code high} or {@code normal}; a missing field was stored as {@code normal}
 * @param attachments claim-check references; empty, never null, when the event has none.
 *     The bytes are not in this object. See {@link AttachmentRef}.
 * @param templateId template to render, or null in full-content mode
 * @param templateVersion version the event named, or null in full-content mode
 * @param data values for the template, or null in full-content mode
 */
public record EmailContent(
        String eventId,
        String sourceService,
        String correlationId,
        String from,
        List<String> to,
        List<String> cc,
        List<String> bcc,
        String subject,
        String bodyHtml,
        String bodyText,
        String priority,
        List<AttachmentRef> attachments,
        String templateId,
        Integer templateVersion,
        Map<String, Object> data) {

    /**
     * The same event with the rendered subject and bodies filled in.
     *
     * <p>Template mode arrives with a null subject. Rendering happens after the
     * dedupe claim. The template id and version stay so a log line can name them.
     *
     * @param subject rendered subject
     * @param bodyHtml rendered HTML, already sanitized
     * @param bodyText rendered plain text, or null
     * @return a copy ready to send
     */
    public EmailContent withRendered(String subject, String bodyHtml, String bodyText) {
        return new EmailContent(
                eventId,
                sourceService,
                correlationId,
                from,
                to,
                cc,
                bcc,
                subject,
                bodyHtml,
                bodyText,
                priority,
                attachments,
                templateId,
                templateVersion,
                data);
    }
}
