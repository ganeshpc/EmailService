package com.company.emailservice.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Consumer group ids for each listener.
 *
 * <p>A consumer group is the name Kafka stores offsets under. Members of one group
 * share a topic's partitions: each partition is read by one member. The normal
 * listener and the retry listener used to share {@code email-service}. They are two
 * members, subscribed to different topics, but Kafka still rebalances the whole
 * group when either member joins or leaves. That rebalance showed up as the normal
 * listener losing its partitions every time the retry container started.
 *
 * <p>Each listener now has its own group, built from one prefix. The deployment's
 * IAM policy grants {@code prefix*}, so the prefix is the only value that changes
 * per environment. Slice 8 uses {@link #high()} for the high-priority listener.
 */
@Component
public class ConsumerGroupNames {

    private final String prefix;

    /**
     * @param prefix {@code email-service.consumer-group-prefix}, default {@code email-service}
     */
    public ConsumerGroupNames(@Value("${email-service.consumer-group-prefix:email-service}") String prefix) {
        if (prefix == null || prefix.isBlank()) {
            throw new IllegalStateException("email-service.consumer-group-prefix is required");
        }
        this.prefix = prefix.trim();
    }

    /**
     * Group for {@code email.events.normal}.
     *
     * @return {@code <prefix>-normal}
     */
    public String normal() {
        return prefix + "-normal";
    }

    /**
     * Group for the three retry topics. Offsets here are independent of the main topic.
     *
     * @return {@code <prefix>-retry}
     */
    public String retry() {
        return prefix + "-retry";
    }

    /**
     * Group slice 8 will use for {@code email.events.high}. Nothing subscribes yet.
     *
     * @return {@code <prefix>-high}
     */
    public String high() {
        return prefix + "-high";
    }

    /** @return the configured prefix, without a suffix */
    public String prefix() {
        return prefix;
    }
}
