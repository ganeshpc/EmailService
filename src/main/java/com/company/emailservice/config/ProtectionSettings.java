package com.company.emailservice.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Timings for the rate limiter and the circuit breaker, and how many consumer
 * threads read the normal topic.
 *
 * <p>The normal topic has 12 partitions in the local stack. Concurrency is the
 * number of consumer threads in this process. It should stay at or below the
 * partition count: extra threads would sit idle. The threads share one rate
 * limiter and one bulkhead, so more threads do not mean more SMTP connections.
 */
@ConfigurationProperties(prefix = "email-service.protection")
public class ProtectionSettings {

    /**
     * How long a send waits for a rate-limiter permit before giving up.
     * Default 1 second. The event is left uncommitted; it is not a send failure.
     */
    private Duration permitTimeout = Duration.ofSeconds(1);

    /**
     * Consumer threads for {@code email.events.normal}. Default 1.
     * Unit: threads. Keep this at or below the topic's partition count.
     */
    private int listenerConcurrency = 1;

    /**
     * Consumer threads for {@code email.events.high}. Default 1.
     * Unit: threads. Keep this at or below that topic's partition count (3 locally).
     * Independent of {@link #listenerConcurrency}.
     */
    private int highListenerConcurrency = 1;

    /**
     * Failure percentage inside the sliding window that opens the breaker.
     * Default 50. Unit: percent.
     */
    private float failureRateThreshold = 50f;

    /**
     * How many of the latest calls the breaker remembers. Default 10. Unit: calls.
     */
    private int slidingWindowSize = 10;

    /**
     * Calls required before the breaker will open. Default 3, so three systemic
     * failures in a row open it. Those calls have already been sent: a 5xx is
     * dead-lettered, a connection error goes to a retry topic. Unit: calls.
     */
    private int minimumNumberOfCalls = 3;

    /**
     * How long the breaker stays open before one test call. Default 30 seconds.
     */
    private Duration openWait = Duration.ofSeconds(30);

    /**
     * Calls allowed in half-open. Default 1, the single test email.
     */
    private int halfOpenCalls = 1;

    /** @return how long to wait for a permit */
    public Duration getPermitTimeout() { return permitTimeout; }

    /** @param permitTimeout permit wait from configuration */
    public void setPermitTimeout(Duration permitTimeout) { this.permitTimeout = permitTimeout; }

    /** @return normal-topic consumer threads */
    public int getListenerConcurrency() { return listenerConcurrency; }

    /** @param listenerConcurrency thread count from configuration */
    public void setListenerConcurrency(int listenerConcurrency) { this.listenerConcurrency = listenerConcurrency; }

    /** @return high-topic consumer threads */
    public int getHighListenerConcurrency() { return highListenerConcurrency; }

    /** @param highListenerConcurrency high-topic thread count from configuration */
    public void setHighListenerConcurrency(int highListenerConcurrency) {
        this.highListenerConcurrency = highListenerConcurrency;
    }

    /** @return failure percentage that opens the breaker */
    public float getFailureRateThreshold() { return failureRateThreshold; }

    /** @param failureRateThreshold threshold from configuration, in percent */
    public void setFailureRateThreshold(float failureRateThreshold) { this.failureRateThreshold = failureRateThreshold; }

    /** @return sliding window length in calls */
    public int getSlidingWindowSize() { return slidingWindowSize; }

    /** @param slidingWindowSize window from configuration */
    public void setSlidingWindowSize(int slidingWindowSize) { this.slidingWindowSize = slidingWindowSize; }

    /** @return calls required before the breaker may open */
    public int getMinimumNumberOfCalls() { return minimumNumberOfCalls; }

    /** @param minimumNumberOfCalls minimum from configuration */
    public void setMinimumNumberOfCalls(int minimumNumberOfCalls) { this.minimumNumberOfCalls = minimumNumberOfCalls; }

    /** @return how long the open state lasts before a test call */
    public Duration getOpenWait() { return openWait; }

    /** @param openWait open wait from configuration */
    public void setOpenWait(Duration openWait) { this.openWait = openWait; }

    /** @return calls permitted while half-open */
    public int getHalfOpenCalls() { return halfOpenCalls; }

    /** @param halfOpenCalls half-open permits from configuration */
    public void setHalfOpenCalls(int halfOpenCalls) { this.halfOpenCalls = halfOpenCalls; }
}
