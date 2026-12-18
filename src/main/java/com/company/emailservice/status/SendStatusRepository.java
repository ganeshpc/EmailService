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
 * and before {@link #markSent} runs, or the connection drops after DATA and before
 * the 250 reply, the row stays PENDING. The next delivery takes {@link Claim#RESUME}
 * and sends again. That second copy carries the Message-ID stored on the row at
 * claim time, so a mailbox that deduplicates on the header can hide it. A recorded
 * SENT or FAILED is never sent again. A row that has expired (about 30 days) is
 * gone, so a publisher reusing the event id gets a new row and a new random id.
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
    private final MessageIds messageIds;

    /**
     * @param jdbc Spring's JDBC helper, pointed at the service database
     * @param messageIds mints {@code <uuid@domain>} for a new or legacy row
     */
    public SendStatusRepository(JdbcTemplate jdbc, MessageIds messageIds) {
        this.jdbc = jdbc;
        this.messageIds = messageIds;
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
     * <p>The Message-ID is written by this insert, not by a later update, so the
     * normal path is still one statement. The id is generated before the insert.
     * Only the attempt whose insert wins uses the id it just generated. A loser
     * of the conflict reads the winner's stored id and does not send its own.
     *
     * <p>A PENDING row from before {@code message_id} existed has NULL. This
     * method assigns one with {@code UPDATE ... WHERE message_id IS NULL} and
     * then reads the column back. Under Postgres read committed, the second
     * updater waits on the row lock and then matches zero rows, so both attempts
     * read the same id. A resume that already has an id does not update it.
     *
     * @param eventId primary key and dedupe key
     * @param sourceService publisher name; never null
     * @param correlationId publisher reference; may be null
     * @return whether this attempt should send, skip, or continue a PENDING row,
     *     and the Message-ID to put on the email when it sends
     */
    public Claimed claim(String eventId, String sourceService, String correlationId) {
        String generated = messageIds.generate();
        int inserted = jdbc.update(
                """
                INSERT INTO send_status
                    (event_id, source_service, correlation_id, status, message_id, created_at, updated_at)
                VALUES (?, ?, ?, 'PENDING', ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT (event_id) DO NOTHING
                """,
                eventId, sourceService, correlationId, generated);
        if (inserted == 1) {
            return new Claimed(Claim.FRESH, generated);
        }
        Existing existing = jdbc.query(
                        "SELECT status, message_id FROM send_status WHERE event_id = ?",
                        (rs, row) -> new Existing(rs.getString("status"), rs.getString("message_id")),
                        eventId)
                .stream()
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(
                        "event " + eventId + " disappeared during claim"));
        if (!"PENDING".equals(existing.status())) {
            return new Claimed(Claim.TERMINAL, existing.messageId());
        }
        if (existing.messageId() != null) {
            return new Claimed(Claim.RESUME, existing.messageId());
        }
        return new Claimed(Claim.RESUME, assignIfMissing(eventId));
    }

    /**
     * Gives a legacy PENDING row one Message-ID without letting a second instance
     * overwrite it. The read after the conditional update is what both racers use,
     * including the one whose update matched a row.
     *
     * @param eventId the PENDING row whose {@code message_id} was null
     * @return the id now stored on that row
     */
    private String assignIfMissing(String eventId) {
        String generated = messageIds.generate();
        jdbc.update(
                """
                UPDATE send_status
                SET message_id = ?
                WHERE event_id = ? AND message_id IS NULL
                """,
                generated, eventId);
        // get(0) rather than stream findFirst: a SQL NULL is a null list element,
        // and findFirst throws on that. Null here means the row vanished or the
        // update did not stick, and this attempt must not send an id it did not store.
        List<String> storedIds = jdbc.query(
                "SELECT message_id FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1),
                eventId);
        String stored = storedIds.isEmpty() ? null : storedIds.get(0);
        if (stored == null) {
            throw new IllegalStateException(
                    "event " + eventId + " is PENDING with no message id after the conditional update");
        }
        return stored;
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
                SELECT event_id, source_service, correlation_id, status, failure_reason, message_id, created_at, updated_at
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
                SELECT event_id, source_service, correlation_id, status, failure_reason, message_id, created_at, updated_at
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
                rs.getObject("updated_at", OffsetDateTime.class).toInstant(),
                rs.getString("message_id"));
    }

    /** Status and Message-ID of a row that already existed at claim time. */
    private record Existing(String status, String messageId) {
    }

    /** Binds an instant as UTC so the window matches the timestamps the table stores. */
    private static OffsetDateTime at(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
