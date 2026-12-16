package com.company.emailservice.observe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

/**
 * SNS alerts: one per breaker transition, dead letters coalesced, failures swallowed.
 */
class AlertPublisherTest {

    /**
     * Scenario: two dead letters inside the window, then the window elapses.
     * Expected: the first publishes a count of 1. The second does not. The flush
     * publishes the leftover count. Breaker open and close are two further alerts.
     * None of the text contains an address.
     */
    @Test
    void deadLettersCoalesceAndBreakerTransitionsAlert() {
        SnsClient sns = mock(SnsClient.class);
        MutableClock clock = new MutableClock();
        AlertPublisher alerts = alerts(sns, clock, Runnable::run);

        alerts.deadLettered();
        alerts.deadLettered();
        alerts.breakerOpened();
        alerts.breakerClosed();
        verify(sns, times(3)).publish(any(PublishRequest.class));

        clock.millis += Duration.ofMinutes(1).toMillis();
        alerts.flush();
        ArgumentCaptor<PublishRequest> sent = ArgumentCaptor.forClass(PublishRequest.class);
        verify(sns, times(4)).publish(sent.capture());
        assertThat(sent.getAllValues().get(0).message()).contains("1 email event");
        assertThat(sent.getAllValues().get(3).message()).contains("1 email event");
        assertThat(sent.getAllValues()).allSatisfy(request -> {
            assertThat(request.message()).doesNotContain("@");
            assertThat(request.subject()).doesNotContain("@");
        });
        assertThat(sent.getAllValues().stream().map(PublishRequest::subject))
                .contains("circuit breaker open", "circuit breaker closed", "dead letter");
    }

    /**
     * Scenario: SNS throws, and a publish would block if it ran on this thread.
     * Expected: the caller does not see the exception, and handing off an alert returns immediately.
     */
    @Test
    void snsFailureDoesNotFailOrBlockTheCaller() {
        SnsClient sns = mock(SnsClient.class);
        when(sns.publish(any(PublishRequest.class))).thenThrow(new IllegalStateException("sns down"));
        AlertPublisher inline = alerts(sns, new MutableClock(), Runnable::run);
        inline.breakerOpened();

        AtomicInteger handed = new AtomicInteger();
        SnsClient blocking = mock(SnsClient.class);
        when(blocking.publish(any(PublishRequest.class))).thenAnswer(invocation -> {
            Thread.sleep(5_000);
            return null;
        });
        AlertPublisher async = alerts(blocking, new MutableClock(), task -> handed.incrementAndGet());
        long started = System.nanoTime();
        async.breakerOpened();
        assertThat(System.nanoTime() - started).isLessThan(Duration.ofMillis(500).toNanos());
        assertThat(handed).hasValue(1);
        verify(blocking, timeout(200).times(0)).publish(any(PublishRequest.class));
    }

    /** Publisher for the test topic, using this clock and executor. */
    private static AlertPublisher alerts(SnsClient sns, Clock clock, java.util.concurrent.Executor executor) {
        ObservabilitySettings settings = new ObservabilitySettings();
        settings.setAlertTopicArn("arn:aws:sns:us-east-1:000000000000:email-service-alerts");
        settings.setAlertWindow(Duration.ofMinutes(1));
        return new AlertPublisher(sns, settings, clock, executor);
    }

    /** Clock fixed at one instant until a test adds to {@code millis}. */
    private static final class MutableClock extends Clock {
        private long millis = 1_700_000_000_000L;

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }
}
