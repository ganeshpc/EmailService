package com.company.emailservice.failure;

import com.company.emailservice.observe.EventMdc;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Waits out a retry delay, then puts the event back on the main topic for its priority.
 *
 * <p>Sleeping in this method would be the wrong wait. A consumer reads a partition
 * in order, on one thread. {@code Thread.sleep} would stop that thread, so every
 * later event on the same partition would wait too, and a sleep longer than
 * {@code max.poll.interval.ms} (five minutes by default) would get this consumer
 * kicked out of the group. The one-hour retry is longer than that. Instead the
 * listener seeks back to this record, pauses only that partition, and returns.
 * The poll loop keeps running, so other partitions and the main-topic listener
 * are not held up. A scheduler resumes the partition when the header's due time
 * arrives. The record is still uncommitted, so the resume delivers it again, and
 * only then is it republished and the offset committed.
 *
 * <p>If the process dies while the partition is paused, the offset was never
 * committed. The next start reads the same record, sees the due time, and either
 * waits out what remains or republishes immediately.
 */
@Component
public class RetryListener {

    private static final Logger log = LoggerFactory.getLogger(RetryListener.class);

    private final FailurePublisher publisher;
    private final KafkaListenerEndpointRegistry registry;
    private final Clock clock;
    private final ObjectMapper objectMapper;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "retry-resume");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * @param publisher republishes to the main topic and waits for the broker ack
     * @param registry finds this listener's container so one partition can be paused
     * @param clock compared with the due-time header
     * @param objectMapper reads ids for the log context; the body is not logged
     */
    public RetryListener(
            FailurePublisher publisher,
            KafkaListenerEndpointRegistry registry,
            Clock clock,
            ObjectMapper objectMapper) {
        this.publisher = publisher;
        this.registry = registry;
        this.clock = clock;
        this.objectMapper = objectMapper;
    }

    /**
     * Stops the resume thread when the application context closes.
     * A partition left paused is read again on the next start, from the uncommitted offset.
     */
    @PreDestroy
    public void stop() {
        scheduler.shutdownNow();
    }

    /**
     * Consumes one record that {@link FailurePublisher} wrote to a retry topic and,
     * once it is due, republishes it to the main topic. This method does not
     * sleep: a sleep would block later records on the partition and can exceed
     * {@code max.poll.interval.ms}, so an early record is paused until its due
     * time. The container reads one record per poll so a later offset in the same
     * batch cannot be committed while this one is still waiting.
     *
     * @param record the original event plus the retry headers
     * @param acknowledgment commit handle; called only after the republish is acknowledged
     * @param consumer the poll thread's consumer, used to seek back to this record
     */
    @KafkaListener(
            id = "email-retry",
            idIsGroup = false,
            topics = {
                "${email-service.topics.retry-30s}",
                "${email-service.topics.retry-5m}",
                "${email-service.topics.retry-1h}"
            },
            groupId = "#{@consumerGroupNames.retry()}",
            containerFactory = "retryKafkaListenerContainerFactory")
    public void onRetry(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment,
            Consumer<?, ?> consumer) {
        EventMdc.putFromPayload(objectMapper, record.key(), record.value());
        try {
            Instant due = dueAt(record);
            long waitMs = Duration.between(clock.instant(), due).toMillis();
            if (waitMs > 0) {
                pauseUntilDue(record, consumer, waitMs);
                return;
            }
            publisher.republishToMain(record.key(), record.value(), record.headers());
            if (FailureHeaders.read(record.headers(), FailureHeaders.DEFERRAL) != null) {
                log.info("deferred event is due and was republished to its main topic");
            } else {
                log.info("retried event is due and was republished to its main topic");
            }
            acknowledgment.acknowledge();
        } finally {
            EventMdc.clear();
        }
    }

    /**
     * Seek back, then pause. The seek has to happen on this thread: a Kafka
     * consumer is not safe to call from the scheduler. The pause is a flag the
     * poll loop applies on its next iteration, so this method can return and the
     * consumer can keep polling its other partitions. The scheduler only flips
     * that flag off, which is safe from another thread, and wakes the poll.
     */
    private void pauseUntilDue(ConsumerRecord<String, String> record, Consumer<?, ?> consumer, long waitMs) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        consumer.seek(partition, record.offset());
        MessageListenerContainer container = registry.getListenerContainer("email-retry");
        if (container == null) {
            throw new IllegalStateException("retry listener container is not registered");
        }
        container.pausePartition(partition);
        scheduler.schedule(() -> resume(container, partition), waitMs, TimeUnit.MILLISECONDS);
        log.info(
                "eventId={} waiting {}ms on {} partition {}",
                record.key(),
                waitMs,
                record.topic(),
                record.partition());
    }

    /** Resumes a paused partition so the uncommitted record is delivered again. */
    private void resume(MessageListenerContainer container, TopicPartition partition) {
        try {
            container.resumePartition(partition);
        } catch (RuntimeException ex) {
            log.warn("could not resume {} ({}); the record stays uncommitted until restart", partition, ex.toString());
        }
    }

    /**
     * A missing or unreadable due time is treated as already due. Leaving the
     * partition paused forever would be worse than retrying a moment early.
     */
    private Instant dueAt(ConsumerRecord<String, String> record) {
        String text = FailureHeaders.read(record.headers(), FailureHeaders.DUE_AT);
        if (text == null) {
            log.warn("eventId={} on {} has no due time; republishing now", record.key(), record.topic());
            return clock.instant();
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(text));
        } catch (NumberFormatException ex) {
            log.warn("eventId={} on {} has an unreadable due time; republishing now", record.key(), record.topic());
            return clock.instant();
        }
    }
}
