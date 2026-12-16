package com.company.emailservice.failure;

/**
 * The attachment slice throws this when an S3 download fails.
 *
 * <p>Nothing raises it yet. The classifier already treats it as a temporary
 * storage failure, so the retry path does not have to change when downloads arrive.
 */
public class ObjectStorageException extends RuntimeException {

    /**
     * @param message what went wrong, with no email body and no recipient list
     * @param cause the SDK exception, or null
     */
    public ObjectStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
