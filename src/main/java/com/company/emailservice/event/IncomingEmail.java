package com.company.emailservice.event;

/**
 * What the parser could make of one Kafka message.
 *
 * <p>{@code storageId} is the id used as the status-row primary key. It is the
 * event id when that id fits the column, otherwise the Kafka key. It is null only
 * when neither is usable. That message is published to the dead letter topic with
 * no status row, and the offset is then committed so the partition is not stuck.
 *
 * <p>{@code failureReason} is set for a message we will not send: bad schema or a
 * code rule. {@code content} is set for a full-content event and for a template-mode
 * event. Template mode still has a null subject; the processor renders it after
 * the dedupe claim. The two results are not both set.
 *
 * @param storageId primary key for the status row, or null when we cannot store one
 * @param sourceService publisher name, or {@code unknown} when the payload has none
 * @param correlationId publisher reference, or null
 * @param failureReason why this message will not be sent, or null when it is sendable
 * @param content the sendable email, or null when {@code failureReason} is set
 */
public record IncomingEmail(
        String storageId,
        String sourceService,
        String correlationId,
        String failureReason,
        EmailContent content) {

    /**
     * @return true when validation passed and this slice knows how to send the event
     */
    public boolean sendable() {
        return failureReason == null && content != null;
    }
}
