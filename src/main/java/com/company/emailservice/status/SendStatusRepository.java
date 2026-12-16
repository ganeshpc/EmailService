package com.company.emailservice.status;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * The send-status table, which is also the dedupe store.
 *
 * <p>Idempotency here means "the same event id does not produce a second email
 * after a success or a permanent failure has been saved." The event id is the
 * primary key. {@link #claim} inserts a PENDING row with {@code ON CONFLICT DO
 * NOTHING}. Exactly one insert wins. There is no check-then-insert gap where two
 * consumers both see "no row" and both send.
 *
 * <p>This is still at-least-once, not exactly-once. The mail server and the database
 * cannot commit together. If the process dies after SMTP has accepted the message
 * and before {@link #markSent} runs, the row stays PENDING. The next delivery takes
 * {@link Claim#RESUME} and sends again. A recorded SENT or FAILED is never sent again.
 *
 * <p>The polling API reads through {@link #findVisible} and {@link #list}. Both
 * are scoped to one source service. The list query filters {@code source_service}
 * then {@code updated_at}, which matches {@code send_status_source_service_updated_at_idx}.
 *
 * <p>See docs/concepts.md, "Idempotency and the dedupe key".
 */
@Repository
public class SendStatusRepository {

    private static final Logger log = LoggerFactory.getLogger(SendStatusRepository.class);

    private final JdbcTemplate jdbc;

    /**
     * @param jdbc Spring's JDBC helper, pointed at the service database
     */
    public SendStatusRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Inserts the PENDING row or reports the row that is already there.
     *
     * <p>The insert and the following read are two statements. Two overlapping
     * resumes can both see PENDING and both send. That overlap only happens if a
     * rebalance hands the partition to another consumer while the first attempt is
     * still in the SMTP call. The design accepts that duplicate; stopping it would
     * need a lock held for the whole send, which would pin a database connection
     * during network I/O.
     *
     * @param eventId primary key and dedupe key
     * @param sourceService publisher name; never null
     * @param correlationId publisher reference; may be null
     * @return whether this attempt should send, skip, or continue a PENDING row
     */
    public Claim claim(String eventId, String sourceService, String correlationId) {
        int inserted = jdbc.update(
                """
                INSERT INTO send_status (event_id, source_service, correlation_id, status, created_at, updated_at)
                VALUES (?, ?, ?, 'PENDING', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT (event_id) DO NOTHING
                """,
                eventId, sourceService, correlationId);
        if (inserted == 1) {
            return Claim.FRESH;
        }
        String status = jdbc.queryForObject(
                "SELECT status FROM send_status WHERE event_id = ?", String.class, eventId);
        if ("PENDING".equals(status)) {
            return Claim.RESUME;
        }
        return Claim.TERMINAL;
    }

    /**
     * Records that the mail server accepted the message. Only a PENDING row is
     * updated, so a late attempt cannot overwrite a failure that won the race.
     *
     * @param eventId the row to update
     * @throws IllegalStateException when the row was not PENDING, so the caller
     *     does not commit the offset on a write that did not happen
     */
    public void markSent(String eventId) {
        int updated = jdbc.update(
                """
                UPDATE send_status
                SET status = 'SENT', failure_reason = NULL, updated_at = CURRENT_TIMESTAMP
                WHERE event_id = ? AND status = 'PENDING'
                """,
                eventId);
        if (updated != 1) {
            throw new IllegalStateException("event " + eventId + " was not PENDING when marking SENT");
        }
    }

    /**
     * Records a permanent failure. The reason is stored for the later status API
     * and for anyone querying the row with psql. It is truncated so a huge schema
     * report cannot blow the update.
     *
     * @param eventId the row to update
     * @param reason why the email will not be sent; not an email body
     * @throws IllegalStateException when the row was not PENDING
     */
    public void markFailed(String eventId, String reason) {
        String stored = reason == null ? "failed" : reason;
        if (stored.length() > 4_000) {
            stored = stored.substring(0, 4_000);
        }
        int updated = jdbc.update(
                """
                UPDATE send_status
                SET status = 'FAILED', failure_reason = ?, updated_at = CURRENT_TIMESTAMP
                WHERE event_id = ? AND status = 'PENDING'
                """,
                stored, eventId);
        if (updated != 1) {
            log.warn("eventId={} was not PENDING when marking FAILED", eventId);
            throw new IllegalStateException("event " + eventId + " was not PENDING when marking FAILED");
        }
    }

    /**
     * The row only when this service owns it. One query, so a miss does not say
     * whether the id exists under another service.
     *
     * @param eventId event id
     * @param sourceService calling service
     * @return the row, or empty
     */
    public Optional<StatusView> findVisible(String eventId, String sourceService) {
        List<StatusView> rows = jdbc.query(
                """
                SELECT event_id, source_service, correlation_id, status, failure_reason, created_at, updated_at
                FROM send_status
                WHERE event_id = ? AND source_service = ?
                """,
                this::map,
                eventId,
                sourceService);
        return rows.stream().findFirst();
    }

    /**
     * One page of this service's rows in the window, newest first.
     *
     * <p>The {@code WHERE} clause is equality on {@code source_service} and a range
     * on {@code updated_at}, then {@code status}. That is the order of
     * {@code send_status_source_service_updated_at_idx}, so the planner can walk
     * that index backward. {@code event_id} is the tie break: two rows with the
     * same timestamp stay in the same order on every page.
     *
     * @param sourceService calling service
     * @param from window start, inclusive
     * @param to window end, inclusive
     * @param status {@code PENDING}, {@code SENT} or {@code FAILED}
     * @param limit page size
     * @param offset rows to skip
     * @return the page, possibly empty
     */
    public List<StatusView> list(
            String sourceService, Instant from, Instant to, String status, int limit, int offset) {
        return jdbc.query(
                """
                SELECT event_id, source_service, correlation_id, status, failure_reason, created_at, updated_at
                FROM send_status
                WHERE source_service = ?
                  AND updated_at >= ?
                  AND updated_at <= ?
                  AND status = ?
                ORDER BY updated_at DESC, event_id DESC
                LIMIT ? OFFSET ?
                """,
                this::map,
                sourceService,
                at(from),
                at(to),
                status,
                limit,
                offset);
    }

    /**
     * Deletes up to {@code limit} rows whose {@code updated_at} is strictly before
     * {@code cutoff}. Uses the caller's connection so the expiry job can run the
     * delete on the same session that holds the advisory lock.
     *
     * @param connection session to delete on
     * @param cutoff rows older than this are eligible
     * @param limit maximum rows in this statement
     * @return how many rows the statement removed
     * @throws SQLException when the delete fails
     */
    public int deleteOlderThan(Connection connection, Instant cutoff, int limit) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                """
                DELETE FROM send_status
                WHERE event_id IN (
                    SELECT event_id FROM send_status
                    WHERE updated_at < ?
                    ORDER BY updated_at, event_id
                    LIMIT ?
                )
                """)) {
            statement.setObject(1, at(cutoff));
            statement.setInt(2, limit);
            return statement.executeUpdate();
        }
    }

    /** One API row from a status query, with the database timestamps as instants. */
    private StatusView map(ResultSet rs, int row) throws SQLException {
        return new StatusView(
                rs.getString("event_id"),
                rs.getString("source_service"),
                rs.getString("correlation_id"),
                rs.getString("status"),
                rs.getString("failure_reason"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }

    /** Binds an instant as UTC so the window matches the timestamps the table stores. */
    private static OffsetDateTime at(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
