package com.emailservice.producer.model;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * Request model for sending batch emails via REST API.
 */
@Schema(description = "Batch email request containing multiple email requests to be sent together")
public class EmailBatchRequest {

    @Schema(description = "List of email requests (max 100)", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotEmpty(message = "At least one email request is required")
    @Size(max = 100, message = "Batch size must not exceed 100 emails")
    @Valid
    private List<EmailRequest> emails;

    public List<EmailRequest> getEmails() {
        return emails;
    }

    public void setEmails(List<EmailRequest> emails) {
        this.emails = emails;
    }

    @Override
    public String toString() {
        return "EmailBatchRequest{" +
                "emails count=" + (emails != null ? emails.size() : 0) +
                '}';
    }
}
