package com.company.emailservice.config;

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * How the Kafka listeners commit offsets, and what happens when processing throws.
 *
 * <p>An offset is the position of a consumer in a partition: "I have finished every
 * message before this one." Kafka stores that position for the consumer group. The
 * offset is committed only after the status row is updated and, when the event is
 * handed to a retry topic or the dead letter topic, only after the broker has
 * acknowledged that publish. Auto-commit is off. With auto-commit on, Kafka would
 * advance the offset on a timer even when we had not acknowledged.
 *
 * <p>The retry listener has its own factory that fetches one record per poll. A
 * not-yet-due record is left uncommitted. If a later record from the same poll were
 * acknowledged, Kafka would skip the one still waiting.
 *
 * <p>See docs/concepts.md, "Kafka topics, partitions, consumer groups, and offset commits"
 * and "Trace context in Kafka headers".
 */
@Configuration
public class KafkaConsumerConfig {

    private final long listenerShutdownMillis;

    /**
     * @param listenerShutdown {@code spring.kafka.listener.shutdown-timeout}.
     *     How long stop waits for the record in flight to finish and commit.
     *     Default 45 seconds, inside the 60 second ECS stop timeout.
     */
    public KafkaConsumerConfig(
            @Value("${spring.kafka.listener.shutdown-timeout:45s}") Duration listenerShutdown) {
        this.listenerShutdownMillis = listenerShutdown.toMillis();
    }

    /**
     * Builds the factory the normal-topic listener uses. Thread count comes from
     * configuration and should stay at or below the partition count.
     *
     * @param consumerFactory Spring Boot's factory, already wired to the bootstrap
     *     servers and the string deserializers
     * @param protection normal-topic thread count
     * @param kafkaProperties carries {@code spring.kafka.listener.auto-startup} and observation
     * @param observations span registry; the listener reads {@code traceparent} from the record
     * @return the listener factory for {@code email.events.normal}
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            ProtectionSettings protection,
            KafkaProperties kafkaProperties,
            ObservationRegistry observations) {
        if (protection.getListenerConcurrency() < 1) {
            throw new IllegalStateException("email-service.protection.listener-concurrency must be at least 1");
        }
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(protection.getListenerConcurrency());
        // The factory we build does not inherit Boot's listener settings on its own.
        factory.setAutoStartup(kafkaProperties.getListener().isAutoStartup());
        manualCommits(factory);
        observe(factory, kafkaProperties, observations);
        factory.getContainerProperties().setShutdownTimeout(listenerShutdownMillis);
        return factory;
    }

    /**
     * Factory for {@code email.events.high}. Its thread count is separate from the
     * normal topic so a burst of bulk mail cannot occupy the high consumers, and
     * the other way around. Keep the count at or below the high topic's partition
     * count (3 in the local stack).
     *
     * @param consumerFactory Spring Boot's factory
     * @param protection high-topic thread count
     * @param kafkaProperties carries auto-startup and observation
     * @param observations span registry; the listener reads {@code traceparent}
     * @return the listener factory named {@code highKafkaListenerContainerFactory}
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> highKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            ProtectionSettings protection,
            KafkaProperties kafkaProperties,
            ObservationRegistry observations) {
        if (protection.getHighListenerConcurrency() < 1) {
            throw new IllegalStateException(
                    "email-service.protection.high-listener-concurrency must be at least 1");
        }
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(protection.getHighListenerConcurrency());
        factory.setAutoStartup(kafkaProperties.getListener().isAutoStartup());
        manualCommits(factory);
        observe(factory, kafkaProperties, observations);
        factory.getContainerProperties().setShutdownTimeout(listenerShutdownMillis);
        return factory;
    }

    /**
     * Factory for the three retry topics. {@code max.poll.records} is 1 so the
     * listener never holds a second record while the first is paused for its delay.
     *
     * @param consumerFactory the shared factory; its settings are copied, not changed
     * @param kafkaProperties carries {@code spring.kafka.listener.auto-startup} and observation
     * @param observations span registry, so a retry republish stays on the original trace
     * @return the listener factory named {@code retryKafkaListenerContainerFactory}
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> retryKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaProperties kafkaProperties,
            ObservationRegistry observations) {
        Map<String, Object> props = new HashMap<>(consumerFactory.getConfigurationProperties());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(props));
        factory.setConcurrency(1);
        factory.setAutoStartup(kafkaProperties.getListener().isAutoStartup());
        manualCommits(factory);
        observe(factory, kafkaProperties, observations);
        factory.getContainerProperties().setShutdownTimeout(listenerShutdownMillis);
        return factory;
    }

    /**
     * Turns the listener observation on when configuration says so.
     *
     * <p>Boot applies {@code spring.kafka.listener.observation-enabled} only to the
     * factory it builds. These factories are ours, so the flag has to be copied.
     * The observation reads {@code traceparent} off the record and opens the
     * consumer span in that trace. Retry publishes then write a new
     * {@code traceparent} for the same trace.
     */
    private static void observe(
            ConcurrentKafkaListenerContainerFactory<String, String> factory,
            KafkaProperties kafkaProperties,
            ObservationRegistry observations) {
        factory.getContainerProperties().setObservationEnabled(kafkaProperties.getListener().isObservationEnabled());
        factory.getContainerProperties().setObservationRegistry(observations);
    }

    /**
     * Clock used for retry due times. Tests can replace the bean; production uses UTC.
     *
     * @return the system UTC clock
     */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Manual immediate commits, and an error handler that seeks back forever without
     * committing. That path is for infrastructure failures (database down, publish
     * not acknowledged). Classified email failures are retried or dead-lettered by
     * the processor, which then acknowledges.
     */
    private static void manualCommits(ConcurrentKafkaListenerContainerFactory<String, String> factory) {
        ContainerProperties containers = factory.getContainerProperties();
        // MANUAL_IMMEDIATE commits inside acknowledge(), on the listener thread.
        // Sync so the commit finishes before the method returns.
        containers.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containers.setSyncCommits(true);

        DefaultErrorHandler errors = new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        errors.setAckAfterHandle(false);
        errors.setCommitRecovered(false);
        factory.setCommonErrorHandler(errors);
    }
}
