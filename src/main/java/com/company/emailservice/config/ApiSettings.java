package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Limits for the status polling API.
 *
 * <p>Publishers poll. A tight loop would read the same rows forever and crowd
 * out everyone else, so each calling service has its own permit count. This is
 * separate from the SMTP send limiter. Slice 6's template endpoints are not
 * covered here; they can add their own limit.
 */
@ConfigurationProperties(prefix = "email-service.api")
public class ApiSettings {

    /**
     * Permits given to one calling service at the start of each refresh period.
     * Default 10. With a 1 second refresh, that is 10 polls per second.
     * Unused permits are not saved. Unit: requests per {@link #limitRefresh}.
     */
    private int permitsPerPeriod = 10;

    /**
     * How often the per-service permit count is refilled. Default 1 second.
     * A caller who is refused is told to wait this long ({@code Retry-After}).
     */
    private Duration limitRefresh = Duration.ofSeconds(1);

    /** Page size when the caller omits {@code size}. Default 50. Unit: rows. */
    private int defaultPageSize = 50;

    /** Largest {@code size} the failures endpoint accepts. Default 100. Unit: rows. */
    private int maxPageSize = 100;

    /**
     * Longest {@code to - from} the failures endpoint accepts. Default 7 days.
     * A wider scan is a 400, so a caller narrows the window instead of reading
     * the whole retention period in one query.
     */
    private Duration maxRange = Duration.ofDays(7);

    /** @return permits refilled each period for one service */
    public int getPermitsPerPeriod() {
        return permitsPerPeriod;
    }

    /** @param permitsPerPeriod permits refilled each period for one service */
    public void setPermitsPerPeriod(int permitsPerPeriod) {
        this.permitsPerPeriod = permitsPerPeriod;
    }

    /** @return how often permits are refilled */
    public Duration getLimitRefresh() {
        return limitRefresh;
    }

    /** @param limitRefresh how often permits are refilled */
    public void setLimitRefresh(Duration limitRefresh) {
        this.limitRefresh = limitRefresh;
    }

    /** @return page size used when the request omits size */
    public int getDefaultPageSize() {
        return defaultPageSize;
    }

    /** @param defaultPageSize page size used when the request omits size */
    public void setDefaultPageSize(int defaultPageSize) {
        this.defaultPageSize = defaultPageSize;
    }

    /** @return largest accepted page size */
    public int getMaxPageSize() {
        return maxPageSize;
    }

    /** @param maxPageSize largest accepted page size */
    public void setMaxPageSize(int maxPageSize) {
        this.maxPageSize = maxPageSize;
    }

    /** @return longest accepted {@code to - from} */
    public Duration getMaxRange() {
        return maxRange;
    }

    /** @param maxRange longest accepted {@code to - from} */
    public void setMaxRange(Duration maxRange) {
        this.maxRange = maxRange;
    }

    /** Rejects a limit or a page size that would make the endpoints unusable. */
    @PostConstruct
    void check() {
        if (permitsPerPeriod < 1) {
            throw new IllegalStateException("email-service.api.permits-per-period must be at least 1");
        }
        if (limitRefresh == null || limitRefresh.isZero() || limitRefresh.isNegative()) {
            throw new IllegalStateException("email-service.api.limit-refresh must be positive");
        }
        if (maxPageSize < 1) {
            throw new IllegalStateException("email-service.api.max-page-size must be at least 1");
        }
        if (defaultPageSize < 1 || defaultPageSize > maxPageSize) {
            throw new IllegalStateException(
                    "email-service.api.default-page-size must be between 1 and max-page-size");
        }
        if (maxRange == null || maxRange.isZero() || maxRange.isNegative()) {
            throw new IllegalStateException("email-service.api.max-range must be positive");
        }
    }
}
