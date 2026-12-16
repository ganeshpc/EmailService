package com.company.emailservice.failure;

/**
 * The attachment is refused for a reason that will not change if we try again.
 *
 * <p>Wrong bucket, a key outside the publisher's prefix, or a declared
 * {@code sizeBytes} that does not match the object. The size cap itself uses
 * {@link AttachmentTooLargeException}. Both are permanent and neither counts
 * toward the SMTP circuit breaker. Retrying would read the same object and
 * refuse it again.
 */
public class AttachmentRejectedException extends RuntimeException {

    /**
     * @param message which rule failed, with sizes and the key, never the file bytes
     */
    public AttachmentRejectedException(String message) {
        super(message);
    }
}
