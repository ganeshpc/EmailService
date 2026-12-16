package com.company.emailservice.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * How long each retry topic waits, and how many times an unknown failure is retried.
 *
 * <p>The topic names stay on {@link EmailServiceProperties.Topics}. Only the delays
 * move, so a test can use a few hundred milliseconds without renaming topics.
 * Defaults are the design's 30 seconds, 5 minutes and 1 hour.
 *
 * <p>Backoff means each wait is longer than the one before it. The first retry is
 * soon, in case the mail server only blinked. The last retry is an hour, because
 * an outage that long is no longer a blip. Jitter is a random fraction added to
 * or removed from that wait, so a thousand emails that failed together do not all
 * come back in the same second and knock the mail server over again.
 */
@ConfigurationProperties(prefix = "email-service.retry")
public class RetrySettings {

    /**
     * Wait on {@code email.retry.30s} before the event returns to its main topic.
     * Default 30 seconds. Tests set a shorter duration.
     */
    private Duration delay30s = Duration.ofSeconds(30);

    /**
     * Wait on {@code email.retry.5m}. Default 5 minutes. This is the second retry,
     * after the 30-second one has already failed.
     */
    private Duration delay5m = Duration.ofMinutes(5);

    /**
     * Wait on {@code email.retry.1h}. Default 1 hour. A failure after this wait
     * goes to the dead letter topic.
     */
    private Duration delay1h = Duration.ofHours(1);

    /**
     * How far the random jitter may move a delay, as a fraction of the delay.
     * Default 0.2, so a 30-second delay is due somewhere between 24 and 36 seconds.
     * Zero disables jitter. Values above 1 are treated as 1 so the due time cannot
     * fall before "now".
     */
    private double jitterRatio = 0.2;

    /**
     * How many retry-topic publishes an unclassified failure gets before the dead
     * letter topic. Default 3, the same as the three retry topics. Zero dead-letters
     * the first unknown failure. Temporary SMTP failures ignore this and always
     * walk the three topics.
     */
    private int maxUnknownAttempts = 3;

    /** @return the 30-second topic's delay */
    public Duration getDelay30s() { return delay30s; }

    /** @param delay30s delay from configuration */
    public void setDelay30s(Duration delay30s) { this.delay30s = delay30s; }

    /** @return the 5-minute topic's delay */
    public Duration getDelay5m() { return delay5m; }

    /** @param delay5m delay from configuration */
    public void setDelay5m(Duration delay5m) { this.delay5m = delay5m; }

    /** @return the 1-hour topic's delay */
    public Duration getDelay1h() { return delay1h; }

    /** @param delay1h delay from configuration */
    public void setDelay1h(Duration delay1h) { this.delay1h = delay1h; }

    /** @return the jitter fraction, 0.2 by default */
    public double getJitterRatio() { return jitterRatio; }

    /** @param jitterRatio jitter fraction from configuration */
    public void setJitterRatio(double jitterRatio) { this.jitterRatio = jitterRatio; }

    /** @return how many retries an unknown failure gets */
    public int getMaxUnknownAttempts() { return maxUnknownAttempts; }

    /** @param maxUnknownAttempts cap from configuration */
    public void setMaxUnknownAttempts(int maxUnknownAttempts) { this.maxUnknownAttempts = maxUnknownAttempts; }
}
