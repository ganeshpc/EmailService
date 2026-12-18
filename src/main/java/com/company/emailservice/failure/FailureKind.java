package com.company.emailservice.failure;

/**
 * Which row of the design's classification table a failure matched.
 *
 * <p>The bucket is what the processor acts on. The kind is the finer label stored
 * in the Kafka header and the log, so a person reading the dead letter topic can
 * see why the bucket was chosen. A storage failure is an
 * {@link ObjectStorageException} and a template failure is a
 * {@link TemplateException}; both are classified here.
 */
public enum FailureKind {

    /** SMTP reply code 400-499. The server asked us to try again later. */
    SMTP_4XX,

    /** The TCP connection failed or the server did not answer in time. */
    CONNECTION,

    /** Object storage (S3) could not be read. The attachment download raises this. */
    STORAGE,

    /** SMTP reply code 500-599 that is not a rejected recipient. */
    SMTP_5XX,

    /** The address is malformed, or the server rejected that recipient. */
    REJECTED_RECIPIENT,

    /**
     * The attachment is over a size cap, or the reference itself is refused
     * (wrong bucket, key outside the publisher's prefix, or a size mismatch).
     */
    ATTACHMENT,

    /** Unknown template, another service's template, missing variables, or a render failure. */
    TEMPLATE,

    /** The event itself is not valid: schema, code rules, or an unusable body. */
    VALIDATION,

    /** Nothing in the table matched. */
    UNKNOWN
}
