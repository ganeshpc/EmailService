package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * How long a status row is kept, and how the delete job bites that off.
 *
 * <p>The design keeps events, status rows and traces for 30 days. {@link #period}
 * is that window, measured from {@code updated_at} (the last status change), not
 * from the moment the row was first inserted. A retry that touches a row keeps it.
 */
@ConfigurationProperties(prefix = "email-service.retention")
public class RetentionSettings {

    /** Age after which a row may be deleted. Default 30 days. */
    private Duration period = Duration.ofDays(30);

    /**
     * Rows removed per delete statement. Default 1000. Each statement commits on
     * its own, so a large purge does not hold row locks for the whole table.
     * Unit: rows.
     */
    private int batchSize = 1000;

    /**
     * Gap between expiry runs, and the delay before the first run. Default 1 hour.
     * Every instance schedules the job. A Postgres advisory lock makes one of them
     * the worker; the others skip that run.
     */
    private Duration runDelay = Duration.ofHours(1);

    /** @return how old a row must be before it can be deleted */
    public Duration getPeriod() {
        return period;
    }

    /** @param period how old a row must be before it can be deleted */
    public void setPeriod(Duration period) {
        this.period = period;
    }

    /** @return rows deleted per statement */
    public int getBatchSize() {
        return batchSize;
    }

    /** @param batchSize rows deleted per statement */
    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    /** @return delay between expiry runs */
    public Duration getRunDelay() {
        return runDelay;
    }

    /** @param runDelay delay between expiry runs */
    public void setRunDelay(Duration runDelay) {
        this.runDelay = runDelay;
    }

    /** Rejects a retention window or a batch size that would delete nothing useful. */
    @PostConstruct
    void check() {
        if (period == null || period.isZero() || period.isNegative()) {
            throw new IllegalStateException("email-service.retention.period must be positive");
        }
        if (batchSize < 1) {
            throw new IllegalStateException("email-service.retention.batch-size must be at least 1");
        }
        if (runDelay == null || runDelay.isZero() || runDelay.isNegative()) {
            throw new IllegalStateException("email-service.retention.run-delay must be positive");
        }
    }
}
