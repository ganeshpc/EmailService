package com.company.emailservice.event;

import java.util.List;

/**
 * A full-content event that has passed validation and is ready to send.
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
 * @param bodyHtml HTML body before sanitizing
 * @param bodyText optional plain-text part
 * @param priority {@code high} or {@code normal}; a missing field was stored as {@code normal}
 * @param attachments claim-check references; empty, never null, when the event has none.
 *     The bytes are not in this object. See {@link AttachmentRef}.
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
        List<AttachmentRef> attachments) {}
