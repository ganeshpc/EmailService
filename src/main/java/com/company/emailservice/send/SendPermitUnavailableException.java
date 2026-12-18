package com.company.emailservice.send;

/**
 * The rate limiter did not grant a permit before the wait expired.
 *
 * <p>This is not a send failure. The mail server was not asked. The status row is
 * not written, nothing is published to a retry topic or the dead letter topic, and
 * the offset stays where it is so Kafka delivers the event again.
 */
public class SendPermitUnavailableException extends RuntimeException {

    /**
     * @param message how long the caller waited, with no email body
     */
    public SendPermitUnavailableException(String message) {
        super(message);
    }
}
