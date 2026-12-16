package com.company.emailservice.failure;

/**
 * A real object, or the sum of them, is over the configured cap.
 *
 * <p>The schema already rejects a declared {@code sizeBytes} above 10 MB, and the
 * parser rejects a declared total above the per-email cap. This exception is the
 * check against the object's actual size, before the download and again while
 * the bytes are streaming, in case the object grew. That is permanent: fetching
 * the same object again yields the same refusal. A declared size that does not
 * match the object is {@link AttachmentRejectedException}, not this one.
 */
public class AttachmentTooLargeException extends RuntimeException {

    /**
     * @param message the cap that was exceeded, with sizes, not the file contents
     */
    public AttachmentTooLargeException(String message) {
        super(message);
    }
}
