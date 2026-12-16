package com.company.emailservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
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
 * row has been updated and any retry or dead-letter publish has been acknowledged.
 * If the processor throws, this method throws, and the error handler leaves the
 * offset where it is.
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
     * Consumes one record from the normal topic. The topic name comes from
     * configuration. Retry headers are passed through so an event that already used
     * a retry topic moves to the next delay instead of starting again at 30 seconds.
     * The JSON value is never logged.
     *
     * @param record key, JSON value, topic and headers; the value is never logged
     * @param acknowledgment handle the processor uses to commit the offset
     */
    @KafkaListener(
            topics = "${email-service.topics.normal}",
            groupId = "${spring.kafka.consumer.group-id}")
    public void onNormalEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        processor.process(record.key(), record.value(), record.topic(), record.headers(), acknowledgment);
    }
}
