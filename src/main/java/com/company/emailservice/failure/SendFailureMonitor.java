package com.company.emailservice.failure;

import org.springframework.stereotype.Component;

/**
 * Told about each classified send failure before the event is retried or dead-lettered.
 *
 * <p>Slice 3 replaces the no-op with a Resilience4j circuit breaker. The breaker
 * counts {@link ClassifiedFailure#circuitBreakerSignal()} and, when every send is
 * failing, pauses the listener so events wait on the main topic. A failure that
 * belongs to one email keeps going to a retry topic. This slice records nothing
 * and pauses nothing.
 */
public interface SendFailureMonitor {

    /**
     * @param failure the classification of one send that just threw
     */
    void onSendFailure(ClassifiedFailure failure);
}

/**
 * The slice-2 monitor. It keeps the processor's call site stable for slice 3.
 */
@Component
class NoOpSendFailureMonitor implements SendFailureMonitor {

    /**
     * Does nothing. The flag on the classification is left for the breaker to read.
     *
     * @param failure ignored
     */
    @Override
    public void onSendFailure(ClassifiedFailure failure) {
        // Slice 3 counts circuitBreakerSignal here and may pause the listener.
    }
}
