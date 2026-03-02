package com.emailservice.producer.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.UUID;

/**
 * Response model for email send operation.
 */
@Schema(description = "Response containing the event ID and status of the email request")
public class EmailSendResponse {

    @Schema(description = "Unique event ID for tracking the email", example = "550e8400-e29b-41d4-a716-446655440000")
    private String eventId;

    @Schema(description = "Status of the email request", example = "ACCEPTED", allowableValues = {"ACCEPTED", "PROCESSING", "SENT", "FAILED"})
    private String status;

    @Schema(description = "Timestamp when the email was accepted", example = "2024-01-15T10:30:00Z")
    private Instant acceptedAt;

    public EmailSendResponse() {
        this.eventId = UUID.randomUUID().toString();
        this.status = "ACCEPTED";
        this.acceptedAt = Instant.now();
    }

    public EmailSendResponse(String eventId) {
        this.eventId = eventId;
        this.status = "ACCEPTED";
        this.acceptedAt = Instant.now();
    }

    // Getters and Setters
    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Instant getAcceptedAt() {
        return acceptedAt;
    }

    public void setAcceptedAt(Instant acceptedAt) {
        this.acceptedAt = acceptedAt;
    }
}
