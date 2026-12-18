package com.company.emailservice.status;

import com.company.emailservice.config.RetentionSettings;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.IntervalTask;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;

/**
 * Deletes status rows older than the retention window.
 *
 * <p>Every instance schedules this. Postgres advisory locks are a named lock in
 * the database, not a row lock. {@link #LOCK_ID} is that name. One instance
 * takes it for the run and deletes. The others see the lock held and skip.
 * When the holder dies, the database drops the lock with the connection, and
 * the next run proceeds. The job is also safe if two instances did run at once
 * (each delete removes a batch of already-old rows), but the lock keeps the
 * work on one of them.
 *
 * <p>Each batch is its own autocommit statement, limited to
 * {@code retention.batch-size} rows, using {@code send_status_updated_at_idx}.
 * The advisory lock is held across the batches. Row locks are not: each
 * statement commits before the next starts.
 *
 * <p>A row is young while its {@code updated_at} is inside the window. Young
 * {@code PENDING} rows are kept, including one that was created long ago and
 * updated by a retry yesterday. Old {@code PENDING} rows are deleted along with
 * old {@code SENT} and {@code FAILED} rows. The design expires status rows after
 * 30 days, and a send that is still pending after that window is abandoned.
 * Publishers can list {@code status=PENDING} during the window to find stuck
 * events. Keeping abandoned rows forever would grow the table without a bound.
 */
@Configuration
@EnableScheduling
public class StatusExpiryJob implements SchedulingConfigurer {

    /**
     * Advisory-lock key. The number is arbitrary and must be the same on every
     * instance. It is not a row id.
     */
    public static final long LOCK_ID = 84031404L;

    private static final Logger log = LoggerFactory.getLogger(StatusExpiryJob.class);

    private final JdbcTemplate jdbc;
    private final SendStatusRepository statuses;
    private final RetentionSettings settings;
    private final Clock clock;

    /**
     * @param jdbc connection used to hold the advisory lock
     * @param statuses batch delete
     * @param settings retention window, batch size and run delay
     * @param clock clock the cutoff is read from
     */
    public StatusExpiryJob(
            JdbcTemplate jdbc, SendStatusRepository statuses, RetentionSettings settings, Clock clock) {
        this.jdbc = jdbc;
        this.statuses = statuses;
        this.settings = settings;
        this.clock = clock;
    }

    /**
     * First run waits one delay, then the job runs that far apart. Tests call
     * {@link #deleteExpired()} directly and set the delay long enough that this
     * schedule does not fire during the test.
     *
     * @param tasks scheduler registry
     */
    @Override
    public void configureTasks(ScheduledTaskRegistrar tasks) {
        Duration delay = settings.getRunDelay();
        tasks.addFixedDelayTask(new IntervalTask(this::deleteExpired, delay, delay));
    }

    /**
     * Deletes every row whose {@code updated_at} is strictly older than the
     * retention window, in batches. Returns 0 when another instance holds the lock.
     *
     * @return rows deleted
     */
    public int deleteExpired() {
        Instant cutoff = clock.instant().minus(settings.getPeriod());
        Integer deleted = jdbc.execute((ConnectionCallback<Integer>) connection -> {
            if (!tryLock(connection)) {
                log.info("status expiry skipped; another instance holds the lock");
                return 0;
            }
            try {
                int total = 0;
                int batch;
                do {
                    batch = statuses.deleteOlderThan(connection, cutoff, settings.getBatchSize());
                    total += batch;
                } while (batch == settings.getBatchSize());
                log.info("status expiry deleted {} rows with updated_at before {}", total, cutoff);
                return total;
            } finally {
                unlock(connection);
            }
        });
        return deleted == null ? 0 : deleted;
    }

    /** Takes the advisory lock without waiting, so another instance skips this run. */
    private static boolean tryLock(Connection connection) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            statement.setLong(1, LOCK_ID);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    /** Releases this session's advisory lock after the batches finish. */
    private static void unlock(Connection connection) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            statement.setLong(1, LOCK_ID);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
            }
        }
    }
}
