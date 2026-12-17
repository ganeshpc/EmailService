package com.company.emailservice.status;

/**
 * What the atomic insert of a status row decided.
 *
 * <p>The event id is the idempotency key: the same id must not produce two emails
 * once a terminal result has been recorded. The primary key makes the insert the
 * decision, so two consumers cannot both pass a "does this row exist?" check and
 * both send.
 */
public enum Claim {

    /**
     * This attempt inserted the row. No earlier attempt has been recorded.
     */
    FRESH,

    /**
     * The row was already there and still PENDING. A previous attempt crashed or
     * the send failed before the status was updated, so this attempt continues.
     * That can send a second email if the first one actually reached the server.
     * The continued attempt reuses the Message-ID already stored on the row.
     * See the class comment on {@link SendStatusRepository}.
     */
    RESUME,

    /**
     * The row is already SENT or FAILED. Do not send, and do commit the offset:
     * the durable result already exists.
     */
    TERMINAL
}
