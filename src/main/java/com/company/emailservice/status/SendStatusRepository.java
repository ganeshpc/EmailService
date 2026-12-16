package com.company.emailservice.status;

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
}
