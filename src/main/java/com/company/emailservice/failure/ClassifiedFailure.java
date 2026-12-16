package com.company.emailservice.failure;

/**
 * One classified failure, ready for the processor to act on.
 *
 * <p>A single email's failure still follows {@code bucket}. The circuit breaker
 * counts {@code circuitBreakerSignal} and, when every send is failing, pauses the
 * listener instead of retrying each message. A rejected recipient is one bad
 * address, so it does not raise the signal. A 5xx that hits every email does:
 * the design treats that pattern as the mail server being down.
 * {@code ProtectedSend} counts the flag and pauses the main listener when the
 * breaker opens.
 *
 * @param bucket temporary, permanent, or unknown
 * @param kind which table row matched
 * @param reason text safe to store and log: addresses masked, no message body
 * @param smtpReplyCode the SMTP reply code, or null when the failure had none
 * @param circuitBreakerSignal true when {@code ProtectedSend} counts this toward "every send is failing"
 */
public record ClassifiedFailure(
        FailureBucket bucket,
        FailureKind kind,
        String reason,
        Integer smtpReplyCode,
        boolean circuitBreakerSignal) {}
