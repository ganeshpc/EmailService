package com.company.emailservice.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * How the Kafka listener commits offsets, and what happens when processing throws.
 *
 * <p>An offset is the position of a consumer in a partition: "I have finished every
 * message before this one." Kafka stores that position for the consumer group. If we
 * committed the offset before the status row was saved, a crash would drop the message
 * even though we had no durable record of it. If we committed it before the mail
 * server accepted the message, a crash would drop the email. So the listener commits
 * by hand, and only the processor calls {@code acknowledge()}, after the row is
 * {@code SENT} or {@code FAILED}.
 *
 * <p>Auto-commit is off in {@code application.yml}. With auto-commit on, Kafka would
 * advance the offset on a timer even when we had not acknowledged.
 */
@Configuration
public class KafkaConsumerConfig {

    /**
     * Builds the factory {@code @KafkaListener} uses by default.
     *
     * <p>One consumer thread is enough for this slice. The topic still has many
     * partitions, so a later slice can raise the thread count without recreating it.
     * The thread count should stay at or below the partition count: extra threads
     * would have no partition to read.
     *
     * @param consumerFactory Spring Boot's factory, already wired to the bootstrap
     *     servers, group id and string deserializers from configuration
     * @return the listener factory for {@code email.events.normal}
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(1);

        ContainerProperties containers = factory.getContainerProperties();
        // MANUAL_IMMEDIATE commits inside acknowledge(), on the listener thread,
        // instead of waiting for the next poll. Sync so the commit finishes before
        // the method returns: the offset is durable by the time we move on.
        containers.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containers.setSyncCommits(true);

        // A send that throws leaves the row PENDING and does not acknowledge.
        // This handler seeks back to that message and tries again forever.
        // It must not commit on the way past: committing would skip a message whose
        // status row is still PENDING, and the email would never be sent.
        // Classification into retry topics and the dead letter topic is a later slice.
        DefaultErrorHandler errors = new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        errors.setAckAfterHandle(false);
        errors.setCommitRecovered(false);
        factory.setCommonErrorHandler(errors);
        return factory;
    }
}
