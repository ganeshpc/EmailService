package com.company.emailservice.failure;

/**
 * The attachment slice throws this when a downloaded file is over the size cap.
 *
 * <p>The event's declared {@code sizeBytes} is already rejected at validation time.
 * This exception is for the real object being larger than the number in the event.
 * That is permanent: fetching it again yields the same bytes.
 */
public class AttachmentTooLargeException extends RuntimeException {

    /**
     * @param message the cap that was exceeded, with sizes, not the file contents
     */
    public AttachmentTooLargeException(String message) {
        super(message);
    }
}
