package com.company.emailservice.failure;

import org.springframework.stereotype.Component;

/**
 * Told about each classified send failure before the event is retried or dead-lettered.
 *
 * <p>The circuit breaker does not use this call. {@code ProtectedSend} records the
 * SMTP exception itself, and only when that exception points at the server. Counting
 * the same failure here as well would move the breaker twice as fast. The no-op
 * stays so that call site does not have to change.
 */
public interface SendFailureMonitor {

    /**
     * @param failure the classification of one send that just threw
     */
    void onSendFailure(ClassifiedFailure failure);
}

/**
 * Keeps the processor's call site. The breaker records failures in {@code ProtectedSend}.
 */
@Component
class NoOpSendFailureMonitor implements SendFailureMonitor {

    /**
     * Does nothing. The breaker already saw this failure inside the send call.
     *
     * @param failure ignored
     */
    @Override
    public void onSendFailure(ClassifiedFailure failure) {
        // ProtectedSend records systemic SMTP failures. Recording them again would double-count.
    }
}
