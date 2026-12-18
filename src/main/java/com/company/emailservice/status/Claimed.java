package com.company.emailservice.status;

/**
 * What {@link SendStatusRepository#claim} decided, including the Message-ID
 * that decision stored.
 *
 * <p>A Message-ID is the RFC 5322 header mailbox providers use to notice that
 * two deliveries are the same message. This service generates it
 * ({@code <uuid@domain>}) and keeps it on the row. Every send attempt of that
 * row uses this value, so a retry after a crash does not invent a second id.
 *
 * <p>{@code messageId} includes the angle brackets. It is null only when the
 * row is already terminal and has none. That attempt does not send.
 *
 * @param outcome whether to send, continue a pending row, or skip
 * @param messageId the header to put on the email, or null for a terminal row
 *     that never stored one
 */
public record Claimed(Claim outcome, String messageId) {
}
