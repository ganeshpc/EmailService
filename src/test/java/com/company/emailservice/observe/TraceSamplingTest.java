package com.company.emailservice.observe;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Which observations are traced.
 */
class TraceSamplingTest {

    /**
     * Scenario: an actuator path, a scheduled task, an API path, and a Kafka span.
     * Expected: actuator and scheduled tasks are noisy. The API path and the Kafka span are not.
     */
    @Test
    void actuatorAndScheduledTasksAreNotTraced() {
        assertThat(TraceSampling.noisy("http.server.requests", "/actuator/prometheus")).isTrue();
        assertThat(TraceSampling.noisy("http.server.requests", "/actuator/health")).isTrue();
        assertThat(TraceSampling.noisy("spring.security.http.secured.requests", "/actuator/prometheus")).isTrue();
        assertThat(TraceSampling.noisy("task alert-publisher.flush", null)).isTrue();
        assertThat(TraceSampling.noisy("task topic-lag-probe.sample", null)).isTrue();
        assertThat(TraceSampling.noisy("tasks.scheduled.execution", null)).isTrue();
        assertThat(TraceSampling.noisy("http.server.requests", "/emails/evt/status")).isFalse();
        assertThat(TraceSampling.noisy("http post /templates/{templateId}/versions", "/templates/order-shipped/versions")).isFalse();
        assertThat(TraceSampling.noisy("email.events.normal receive", null)).isFalse();
        assertThat(TraceSampling.noisy("email.smtp", null)).isFalse();
    }
}
