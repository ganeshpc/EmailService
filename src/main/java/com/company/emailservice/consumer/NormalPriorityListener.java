package com.company.emailservice.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Reads the normal-priority topic and hands each message to the processor.
 *
 * <p>The consumer group ({@code spring.kafka.consumer.group-id}, default
 * {@code email-service}) is the name Kafka uses to remember our offsets. Every
 * instance with that group id shares the partitions of {@code email.events.normal}.
 * One partition is read by one instance at a time, in order. Email order does not
 * matter, but the event id is the message key so a redelivery stays on the same
 * partition and meets the same status row.
 *
 * <p>This class does not acknowledge. The processor does, and only after the status
 * row has been updated. If the processor throws, this method throws, and the error
 * handler leaves the offset where it is.
 */
@Component
public class NormalPriorityListener {

    private final EmailEventProcessor processor;

    /**
     * @param processor validation, dedupe, send and the offset commit
     */
    public NormalPriorityListener(EmailEventProcessor processor) {
        this.processor = processor;
    }

    /**
     * Consumes one record from the normal topic.
     *
     * <p>The topic name comes from configuration so a different environment can
     * rename it without a code change. The value is the JSON event. The key is the
     * event id when the publisher followed the contract; a missing key is passed
     * through as null and fails validation.
     *
     * @param payload JSON value; never logged, because it contains the body and the recipients
     * @param key message key, or null
     * @param acknowledgment handle the processor uses to commit the offset
     */
    @KafkaListener(
            topics = "${email-service.topics.normal}",
            groupId = "${spring.kafka.consumer.group-id}")
    public void onNormalEvent(
            @Payload String payload,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            Acknowledgment acknowledgment) {
        processor.process(key, payload, acknowledgment);
    }
}
