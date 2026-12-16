package com.company.emailservice.observe;

import java.time.Clock;
import java.util.concurrent.Executor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

/**
 * Publishes operational alerts to one SNS topic. The mail server is not on this path.
 *
 * <p>A dead-letter alert is at most one per {@code alert-window} (default one
 * minute) and the text is a count, not the events. Breaker alerts are one per
 * open and one per close. Half-open does not send another alert. The text has
 * no recipient and no body.
 *
 * <p>Publishing runs on a separate thread. A slow or failing SNS call is logged
 * and does not fail the send, and it does not hold the Kafka listener.
 * An empty topic ARN turns every call into a no-op.
 */
@Component
public class AlertPublisher {

    private static final Logger log = LoggerFactory.getLogger(AlertPublisher.class);

    private final SnsClient sns;
    private final ObservabilitySettings settings;
    private final Clock clock;
    private final Executor executor;
    private final Object lock = new Object();
    private int pendingDeadLetters;
    private long windowStartedAt;

    /**
     * @param sns default-chain client, or LocalStack when an endpoint is set
     * @param settings topic ARN and the coalesce window
     * @param clock decides when the window has elapsed
     * @param executor runs the HTTP call off the listener thread
     */
    public AlertPublisher(
            SnsClient sns,
            ObservabilitySettings settings,
            Clock clock,
            @Qualifier("alertExecutor") Executor executor) {
        this.sns = sns;
        this.settings = settings;
        this.clock = clock;
        this.executor = executor;
    }

    /** The breaker moved to open. */
    public void breakerOpened() {
        publish("circuit breaker open", "SMTP circuit breaker opened. The main listener is paused.");
    }

    /** The breaker moved to closed. */
    public void breakerClosed() {
        publish("circuit breaker closed", "SMTP circuit breaker closed. The main listener is resumed.");
    }

    /**
     * Counts one dead-lettered event. The first event in a quiet period is
     * published now, with a count of one. Further events inside the window only
     * add to the count. {@link #flush()} sends that count once the window has
     * elapsed, so a burst becomes two alerts at most a window apart, not one
     * alert per event.
     */
    public void deadLettered() {
        if (!enabled()) {
            return;
        }
        String text = null;
        synchronized (lock) {
            pendingDeadLetters++;
            long now = clock.millis();
            if (windowStartedAt != 0 && now - windowStartedAt < settings.getAlertWindow().toMillis()) {
                return;
            }
            text = pendingDeadLetters + " email event(s) reached the dead letter topic";
            pendingDeadLetters = 0;
            windowStartedAt = now;
        }
        publish("dead letter", text);
    }

    /**
     * Publishes a count that accumulated inside the window, once the window
     * has elapsed. A quiet window publishes nothing.
     */
    @Scheduled(fixedDelayString = "${email-service.observability.alert-window:1m}")
    public void flush() {
        if (!enabled()) {
            return;
        }
        String text = null;
        synchronized (lock) {
            if (pendingDeadLetters == 0 || windowStartedAt == 0) {
                return;
            }
            long now = clock.millis();
            if (now - windowStartedAt < settings.getAlertWindow().toMillis()) {
                return;
            }
            text = pendingDeadLetters + " email event(s) reached the dead letter topic";
            pendingDeadLetters = 0;
            windowStartedAt = now;
        }
        publish("dead letter", text);
    }

    /** Sends one alert off the listener thread; an SNS failure is logged, not thrown. */
    private void publish(String subject, String text) {
        if (!enabled() || text == null) {
            return;
        }
        String arn = settings.getAlertTopicArn().trim();
        executor.execute(() -> {
            try {
                sns.publish(PublishRequest.builder().topicArn(arn).subject(subject).message(text).build());
            } catch (RuntimeException ex) {
                log.warn("alert not published ({}); email processing is unchanged", ex.toString());
            }
        });
    }

    /** False when no topic ARN is set, so publishing stays a no-op. */
    private boolean enabled() {
        return settings.getAlertTopicArn() != null && !settings.getAlertTopicArn().isBlank();
    }
}
