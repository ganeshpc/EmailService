package com.company.emailservice;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Reads a topic from the beginning with its own consumer group, so the service's
 * group is not disturbed. Used to assert retry and dead-letter records, including headers.
 */
public final class KafkaRecords {

    private KafkaRecords() {
        // Static helper.
    }

    /**
     * Polls until a record matches. The group id is unique, so every call sees the
     * whole log, including records the service has already consumed.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param topic topic to read
     * @param match which record counts
     * @param timeout how long to wait
     * @return the matching record
     * @throws AssertionError when the timeout expires with no match
     */
    public static ConsumerRecord<String, String> await(
            String bootstrap, String topic, Predicate<ConsumerRecord<String, String>> match, Duration timeout) {
        List<ConsumerRecord<String, String>> seen = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        try (KafkaConsumer<String, String> consumer = consumer(bootstrap)) {
            consumer.subscribe(List.of(topic));
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : seen) {
                    if (match.test(record)) {
                        return record;
                    }
                }
                consumer.poll(Duration.ofMillis(200)).forEach(seen::add);
            }
        }
        throw new AssertionError("no matching record on " + topic + " within " + timeout);
    }

    /**
     * @param bootstrap Kafka bootstrap servers
     * @param topic topic to read
     * @param key message key to find
     * @param timeout how long to look
     * @return true when a record with that key is in the log
     */
    public static boolean containsKey(String bootstrap, String topic, String key, Duration timeout) {
        try {
            await(bootstrap, topic, record -> key.equals(record.key()), timeout);
            return true;
        } catch (AssertionError ex) {
            return false;
        }
    }

    private static KafkaConsumer<String, String> consumer(String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "observe-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(props);
    }
}
