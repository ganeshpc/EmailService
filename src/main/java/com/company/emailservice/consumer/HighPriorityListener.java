package com.company.emailservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads the high-priority topic and hands each message to the shared processor.
 *
 * <p>The group id is {@code <prefix>-high} from
 * {@link com.company.emailservice.config.ConsumerGroupNames}. It is not the
 * normal group's id and not the retry group's id. Instances with this group
 * share the partitions of {@code email.events.high}. One partition is read by
 * one instance at a time. The thread count is
 * {@code email-service.protection.high-listener-concurrency}, on its own
 * listener factory, so it is not tied to the normal topic's concurrency.
 *
 * <p>High mail is time-sensitive (one-time passwords, password resets). It has
 * its own topic because Kafka will not let a high event pass a normal one
 * inside a single partition. The permit gate then lets these threads take a
 * send permit before a normal thread that is also waiting. The circuit breaker
 * pauses this container together with the normal one.
 *
 * <p>This class does not acknowledge. The processor does, after the status row
 * is updated. The JSON value is never logged.
 */
@Component
public class HighPriorityListener {

    private final EmailEventProcessor processor;

    /**
     * @param processor validation, dedupe, send and the offset commit
     */
    public HighPriorityListener(EmailEventProcessor processor) {
        this.processor = processor;
    }

    /**
     * Consumes one record from the high topic. The topic name comes from
     * configuration. Retry headers are passed through so an event that already
     * used a retry topic moves to the next delay instead of starting again.
     *
     * @param record key, JSON value, topic and headers; the value is never logged
     * @param acknowledgment handle the processor uses to commit the offset
     */
    @KafkaListener(
            id = "email-high",
            idIsGroup = false,
            topics = "${email-service.topics.high}",
            groupId = "#{@consumerGroupNames.high()}",
            containerFactory = "highKafkaListenerContainerFactory")
    public void onHighEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        processor.process(record.key(), record.value(), record.topic(), record.headers(), acknowledgment);
    }
}
