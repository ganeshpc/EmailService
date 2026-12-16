package com.company.emailservice.status;

import java.time.Instant;

/**
 * One status row, as the polling API returns it.
 *
 * <p>{@code status} is {@code PENDING}, {@code SENT} or {@code FAILED}.
 * {@code updatedAt} is the design's timestamp: the last time the status changed.
 * {@code createdAt} is when the row was first claimed. {@code failureReason} is
 * null when the send has not failed. Sent means the mail server accepted the
 * message, not that the inbox received it.
 *
 * @param eventId event id, the primary key
 * @param sourceService publishing service that owns the row
 * @param correlationId publisher reference; null when the event had none
 * @param status {@code PENDING}, {@code SENT} or {@code FAILED}
 * @param failureReason why a failed row failed; null otherwise
 * @param createdAt when the row was first inserted
 * @param updatedAt when the status last changed
 */
public record StatusView(
        String eventId,
        String sourceService,
        String correlationId,
        String status,
        String failureReason,
        Instant createdAt,
        Instant updatedAt) {
}
