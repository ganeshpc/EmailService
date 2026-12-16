package com.company.emailservice.failure;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.RetrySettings;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.springframework.stereotype.Component;

/**
 * Picks the next retry topic and the moment that topic's consumer may republish.
 *
 * <p>Backoff is exponential because the three delays grow: 30 seconds, then 5
 * minutes, then 1 hour. Jitter spreads one delay across a window of
 * {@code delay * (1 ± jitterRatio)} so retries of one outage do not stampede.
 * The due time is written into a header. The retry consumer waits until that
 * instant without sleeping inside the poll loop.
 *
 * <p>See docs/concepts.md, "Retry topics, backoff, and jitter".
 */
@Component
public class RetrySchedule {

    private final EmailServiceProperties properties;
    private final RetrySettings settings;

    /**
     * @param properties topic names
     * @param settings delays, jitter and the unknown-failure cap
     */
    public RetrySchedule(EmailServiceProperties properties, RetrySettings settings) {
        this.properties = properties;
        this.settings = settings;
    }

    /**
     * The topic to publish to after this failure, or empty when the event is done
     * retrying and must be dead-lettered.
     *
     * <p>Attempt 1 is {@code email.retry.30s}, 2 is {@code email.retry.5m}, 3 is
     * {@code email.retry.1h}. A permanent failure has no next topic. An unknown
     * failure stops once {@code failureCount} passes {@code max-unknown-attempts},
     * even if a retry topic is still unused. A temporary failure ignores that cap
     * and stops only after the third topic.
     *
     * @param bucket how the failure was classified
     * @param failureCount how many failures this event has had, including this one
     * @return the retry topic, or empty when the dead letter topic is next
     */
    public Optional<String> nextTopic(FailureBucket bucket, int failureCount) {
        if (bucket == FailureBucket.PERMANENT) {
            return Optional.empty();
        }
        if (bucket == FailureBucket.UNKNOWN && failureCount > settings.getMaxUnknownAttempts()) {
            return Optional.empty();
        }
        EmailServiceProperties.Topics topics = properties.getTopics();
        String topic = switch (failureCount) {
            case 1 -> topics.getRetry30s();
            case 2 -> topics.getRetry5m();
            case 3 -> topics.getRetry1h();
            default -> null;
        };
        return Optional.ofNullable(topic);
    }

    /**
     * @param topic a retry topic name
     * @return the configured delay for that topic
     * @throws IllegalArgumentException when {@code topic} is not one of the three retry topics
     */
    public Duration delayOf(String topic) {
        EmailServiceProperties.Topics topics = properties.getTopics();
        if (topic.equals(topics.getRetry30s())) {
            return settings.getDelay30s();
        }
        if (topic.equals(topics.getRetry5m())) {
            return settings.getDelay5m();
        }
        if (topic.equals(topics.getRetry1h())) {
            return settings.getDelay1h();
        }
        throw new IllegalArgumentException("not a retry topic: " + topic);
    }

    /**
     * Due time for a delay, using a fresh random draw for the jitter.
     *
     * @param delay the topic's configured delay
     * @param now the clock reading when the failure is handled
     * @return when the retry consumer may republish the event
     */
    public Instant dueAt(Duration delay, Instant now) {
        return dueAt(delay, settings.getJitterRatio(), ThreadLocalRandom.current()::nextDouble, now);
    }

    /**
     * Due time with the caller supplying the random draw. Tests pass 0 and almost 1
     * to pin the two ends of the window. {@code unitRandom} must return a value in
     * {@code [0, 1)}. The window is {@code delay * (1 - ratio)} through
     * {@code delay * (1 + ratio)}. A ratio of 0 returns exactly {@code now + delay}.
     *
     * @param delay the topic's configured delay
     * @param jitterRatio fraction of the delay the draw may add or remove
     * @param unitRandom source of one draw in {@code [0, 1)}
     * @param now when the failure is handled
     * @return the due instant, never before {@code now}
     */
    public Instant dueAt(Duration delay, double jitterRatio, DoubleSupplier unitRandom, Instant now) {
        double ratio = Math.clamp(jitterRatio, 0d, 1d);
        double unit = unitRandom.getAsDouble();
        // Map [0, 1) onto [-ratio, +ratio) and apply it to the delay.
        double factor = 1d + ((unit * 2d) - 1d) * ratio;
        long millis = Math.max(0L, Math.round(delay.toMillis() * factor));
        return now.plusMillis(millis);
    }
}
