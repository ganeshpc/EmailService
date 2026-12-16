package com.company.emailservice.failure;

/**
 * Which of the three design buckets a single failure fell into.
 *
 * <p>The bucket decides the action. Temporary failures go to the next retry topic.
 * Permanent failures are marked {@code FAILED} and published to the dead letter
 * topic. Unknown failures are retried a limited number of times, then dead-lettered.
 * A failure of the database or of the Kafka publish itself is not one of these
 * buckets: that event is left uncommitted so the broker delivers it again.
 */
public enum FailureBucket {

    /** The same message may succeed if it is sent again later. */
    TEMPORARY,

    /** The same message will fail again. Do not retry it. */
    PERMANENT,

    /** The cause was not in the classification table. Retry a limited number of times. */
    UNKNOWN
}
