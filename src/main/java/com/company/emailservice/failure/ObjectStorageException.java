package com.company.emailservice.failure;

/**
 * An S3 read failed and trying again later may work.
 *
 * <p>The design's row is "S3 download error → temporary". That includes throttling
 * (429 / SlowDown), HTTP 5xx, network errors, a missing {@code Content-Length},
 * and also {@code NoSuchKey} and {@code AccessDenied}. A publisher can upload the
 * object after the event is already on the topic, and an IAM change can show up
 * late. Retry topics give that time. When the retries are used up the event is
 * dead-lettered, so a key that never appears does not retry forever.
 *
 * <p>This is not the mail server being down. {@link FailureClassifier} marks it
 * temporary with {@code circuitBreakerSignal} false, and the download runs
 * outside the SMTP circuit breaker, so these failures cannot open it.
 *
 * <p>A wrong bucket, a key outside the publisher's prefix, a size-cap breach and
 * a {@code sizeBytes} mismatch are not this exception. Those are permanent.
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
