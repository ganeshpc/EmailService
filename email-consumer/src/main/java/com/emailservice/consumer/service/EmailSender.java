package com.emailservice.consumer.service;

import com.emailservice.shared.model.EmailEvent;

/**
 * Interface for email sending implementations.
 * This allows easy swapping between different email providers.
 */
public interface EmailSender {

    /**
     * Send an email based on the email event.
     *
     * @param emailEvent the email event containing all email details
     * @throws Exception if sending fails
     */
    void sendEmail(EmailEvent emailEvent) throws Exception;

    /**
     * Check if this email sender is healthy and available.
     *
     * @return true if healthy, false otherwise
     */
    default boolean isHealthy() {
        return true;
    }
}
