package com.company.emailservice.status;

import java.time.Instant;

/**
 * One status row, as the polling API returns it.
 *
 * <p>{@code status} is {@code PENDING}, {@code SENT} or {@code FAILED}.
 * {@code updatedAt} is the design's timestamp: the last time the status changed.
 * {@code createdAt} is when the row was first claimed. {@code failureReason} is
 * null when the send has not failed. Sent means the mail server accepted the
 * message, not that the inbox received it. {@code messageId} is the Message-ID
 * header stored for this event, or null when the row has none (a row from
 * before that column existed, or a failure recorded without a claim).
 *
 * @param eventId event id, the primary key
 * @param sourceService publishing service that owns the row
 * @param correlationId publisher reference; null when the event had none
 * @param status {@code PENDING}, {@code SENT} or {@code FAILED}
 * @param failureReason why a failed row failed; null otherwise
 * @param createdAt when the row was first inserted
 * @param updatedAt when the status last changed
 * @param messageId stored RFC 5322 Message-ID, angle brackets included, or null
 */
public record StatusView(
        String eventId,
        String sourceService,
        String correlationId,
        String status,
        String failureReason,
        Instant createdAt,
        Instant updatedAt,
        String messageId) {
}
