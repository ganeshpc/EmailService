package com.company.emailservice.failure;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.RetrySettings;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * The due time stays inside the configured window, and jitter actually moves it.
 * Topic choice follows the three delays, then the dead letter topic.
 */
class RetryScheduleTest {

    private final EmailServiceProperties properties = new EmailServiceProperties();
    private final RetrySettings settings = new RetrySettings();
    private final RetrySchedule schedule = new RetrySchedule(properties, settings);

    /**
     * Scenario: jitter is off.
     * Expected: the due time is exactly now plus the delay.
     */
    @Test
    void zeroJitterIsTheExactDelay() {
        Instant now = Instant.parse("2026-12-16T00:00:00Z");

        Instant due = schedule.dueAt(Duration.ofSeconds(30), 0d, () -> 0.9d, now);

        assertThat(due).isEqualTo(now.plusSeconds(30));
    }

    /**
     * Scenario: the random draw is the bottom of the range, then the top.
     * Expected: the two due times are the ends of {@code delay * (1 ± ratio)} and they differ.
     * A ratio of 0.2 on 30 seconds is a 24-second to 36-second window.
     */
    @Test
    void jitterStaysInsideTheWindowAndVaries() {
        Instant now = Instant.parse("2026-12-16T00:00:00Z");
        Duration delay = Duration.ofSeconds(30);

        Instant early = schedule.dueAt(delay, 0.2d, () -> 0d, now);
        Instant late = schedule.dueAt(delay, 0.2d, () -> Math.nextDown(1d), now);

        assertThat(early).isEqualTo(now.plusMillis(Math.round(30_000 * 0.8d)));
        assertThat(Duration.between(now, late).toMillis())
                .isBetween(Math.round(30_000 * 1.199d), Math.round(30_000 * 1.2d));
        assertThat(early).isBefore(late);
        assertThat(late).isBefore(now.plusSeconds(36).plusMillis(1));
    }

    /**
     * Scenario: a temporary failure walks the three topics.
     * Expected: attempt 1, 2 and 3 map to 30s, 5m and 1h. Attempt 4 has no topic.
     */
    @Test
    void temporaryFailuresWalkTheThreeTopics() {
        assertThat(schedule.nextTopic(FailureBucket.TEMPORARY, 1)).contains(properties.getTopics().getRetry30s());
        assertThat(schedule.nextTopic(FailureBucket.TEMPORARY, 2)).contains(properties.getTopics().getRetry5m());
        assertThat(schedule.nextTopic(FailureBucket.TEMPORARY, 3)).contains(properties.getTopics().getRetry1h());
        assertThat(schedule.nextTopic(FailureBucket.TEMPORARY, 4)).isEmpty();
    }

    /**
     * Scenario: an unknown failure is capped at two retries. A permanent failure is not retried.
     * Expected: the second unknown failure still has a topic; the third does not.
     */
    @Test
    void unknownStopsAtTheConfiguredCapAndPermanentDoesNotRetry() {
        settings.setMaxUnknownAttempts(2);

        assertThat(schedule.nextTopic(FailureBucket.UNKNOWN, 2)).contains(properties.getTopics().getRetry5m());
        assertThat(schedule.nextTopic(FailureBucket.UNKNOWN, 3)).isEqualTo(Optional.empty());
        assertThat(schedule.nextTopic(FailureBucket.PERMANENT, 1)).isEmpty();
    }

    /**
     * Scenario: the delay properties are shortened.
     * Expected: each topic reports the configured delay, not the number baked into its name.
     */
    @Test
    void delayComesFromProperties() {
        settings.setDelay30s(Duration.ofMillis(10));
        settings.setDelay5m(Duration.ofMillis(20));
        settings.setDelay1h(Duration.ofMillis(30));

        assertThat(schedule.delayOf(properties.getTopics().getRetry30s())).isEqualTo(Duration.ofMillis(10));
        assertThat(schedule.delayOf(properties.getTopics().getRetry5m())).isEqualTo(Duration.ofMillis(20));
        assertThat(schedule.delayOf(properties.getTopics().getRetry1h())).isEqualTo(Duration.ofMillis(30));
    }
}
