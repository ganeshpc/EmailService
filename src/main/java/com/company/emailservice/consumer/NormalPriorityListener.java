package com.company.emailservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads the normal-priority topic and hands each message to the processor.
 *
 * <p>The group id is {@code <prefix>-normal} from {@link com.company.emailservice.config.ConsumerGroupNames}.
 * It is not the retry listener's group. Sharing one group made every container
 * start rebalance the other. Instances with this group id share the partitions of
 * {@code email.events.normal}. One partition is read by one instance at a time.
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
            id = "email-normal",
            idIsGroup = false,
            topics = "${email-service.topics.normal}",
            groupId = "#{@consumerGroupNames.normal()}")
    public void onNormalEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        processor.process(record.key(), record.value(), record.topic(), record.headers(), acknowledgment);
    }
}
