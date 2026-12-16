package com.company.emailservice.config;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * How much of this instance's send capacity one publishing service may use.
 *
 * <p>The window is one minute by default. Capacity for the window is this
 * instance's emails per second times the window length. A service that is the
 * only sender in the window may use all of that capacity. Once a second service
 * has also sent, each service is limited to its share (default half). Events
 * past the share are deferred, not failed. {@code default-share} of {@code 1.0}
 * disables deferral. High priority is not deferred; see {@code ServiceFairness}.
 */
@ConfigurationProperties(prefix = "email-service.fairness")
public class FairnessSettings {

    /**
     * Fraction of this instance's per-window capacity one service may use while
     * another service has also sent in the same window. Default 0.5. Range (0, 1].
     * Unit: a fraction, not a percent.
     */
    private double defaultShare = 0.5;

    /**
     * How long a service's send count is remembered. Default 1 minute.
     * The count resets when the next window starts.
     */
    private Duration window = Duration.ofMinutes(1);

    /**
     * Per-service fractions that replace {@link #defaultShare}. The key is the
     * publisher's {@code sourceService}. Empty by default, so every service uses
     * the default. Example: {@code billing-service: 0.8}.
     */
    private Map<String, Double> shares = new LinkedHashMap<>();

    /** @return the default share, a fraction in (0, 1] */
    public double getDefaultShare() {
        return defaultShare;
    }

    /** @param defaultShare default share from configuration */
    public void setDefaultShare(double defaultShare) {
        this.defaultShare = defaultShare;
    }

    /** @return the fairness window */
    public Duration getWindow() {
        return window;
    }

    /** @param window window from configuration */
    public void setWindow(Duration window) {
        this.window = window;
    }

    /** @return per-service share overrides; never null */
    public Map<String, Double> getShares() {
        return shares;
    }

    /** @param shares overrides from configuration; null is treated as empty */
    public void setShares(Map<String, Double> shares) {
        this.shares = shares == null ? new LinkedHashMap<>() : shares;
    }
}
