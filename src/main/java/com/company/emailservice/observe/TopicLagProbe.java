package com.company.emailservice.observe;

import com.company.emailservice.config.ConsumerGroupNames;
import com.company.emailservice.config.EmailServiceProperties;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Reads how far each consumer group is behind, and stores it on gauges.
 *
 * <p>Lag is the broker's end offset minus the group's committed offset, summed
 * across partitions. A group that has never committed is behind by the whole
 * log: nothing has been read. The high-priority group reads {@code email.events.high}.
 * Retry depth is the same measurement on the retry group. The dead letter topic
 * is a counter, not a lag, because nothing consumes it.
 *
 * <p>A broker error leaves the previous gauge values and logs the exception
 * class. Email processing does not depend on this probe.
 */
@Component
public class TopicLagProbe {

    private static final Logger log = LoggerFactory.getLogger(TopicLagProbe.class);

    private final EmailMetrics metrics;
    private final EmailServiceProperties properties;
    private final ConsumerGroupNames groups;
    private final ObservabilitySettings settings;
    private final KafkaProperties kafka;

    /**
     * @param metrics gauges this probe writes
     * @param properties topic names
     * @param groups consumer group ids
     * @param settings whether the probe is on, and how often
     * @param kafka bootstrap servers and, when MSK IAM is on, the SASL properties
     */
    public TopicLagProbe(
            EmailMetrics metrics,
            EmailServiceProperties properties,
            ConsumerGroupNames groups,
            ObservabilitySettings settings,
            KafkaProperties kafka) {
        this.metrics = metrics;
        this.properties = properties;
        this.groups = groups;
        this.settings = settings;
        this.kafka = kafka;
    }

    /** Scheduled read. Tests call this directly. */
    @Scheduled(fixedDelayString = "${email-service.observability.lag-interval:30s}")
    public void sample() {
        if (!settings.isLagProbeEnabled()) {
            return;
        }
        // Same security settings as the consumer. A plaintext map would fail the
        // admin calls when the brokers require IAM.
        try (AdminClient admin = AdminClient.create(kafka.buildAdminProperties(null))) {
            setLag(admin, groups.normal(), properties.topics.normal, metrics::normalLag);
            setLag(admin, groups.high(), properties.topics.high, metrics::highLag);
            setLag(admin, groups.retry(), properties.topics.retry30s, metrics::retry30s);
            setLag(admin, groups.retry(), properties.topics.retry5m, metrics::retry5m);
            setLag(admin, groups.retry(), properties.topics.retry1h, metrics::retry1h);
        } catch (Exception ex) {
            log.warn("topic lag was not read ({})", ex.toString());
        }
    }

    /** Writes one topic's lag, and leaves the previous gauge when that read fails. */
    private void setLag(AdminClient admin, String group, String topic, java.util.function.LongConsumer gauge) {
        try {
            gauge.accept(lag(admin, group, topic));
        } catch (Exception ex) {
            log.warn("lag for {} was not read ({})", topic, ex.toString());
        }
    }

    /** How far the group is behind: end offset minus commit, summed across partitions. */
    private static long lag(AdminClient admin, String group, String topic) throws Exception {
        Map<TopicPartition, OffsetSpec> ends = new java.util.HashMap<>();
        for (var info : admin.describeTopics(java.util.List.of(topic)).allTopicNames().get().get(topic).partitions()) {
            ends.put(new TopicPartition(topic, info.partition()), OffsetSpec.latest());
        }
        ListOffsetsResult listed = admin.listOffsets(ends);
        Map<TopicPartition, Long> committed = new java.util.HashMap<>();
        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().forEach((partition, meta) -> {
            if (partition.topic().equals(topic) && meta != null) {
                committed.put(partition, meta.offset());
            }
        });
        long total = 0;
        for (TopicPartition partition : ends.keySet()) {
            long end = listed.partitionResult(partition).get().offset();
            long read = committed.getOrDefault(partition, 0L);
            total += Math.max(0, end - read);
        }
        return total;
    }
}
