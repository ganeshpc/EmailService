package com.emailservice.producer.model;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.Map;

/**
 * Request model for sending emails via REST API.
 */
@Schema(description = "Email request containing all details for sending an email")
public class EmailRequest {

    @Schema(description = "Sender email address", example = "sender@example.com", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "Sender email is required")
    @Email(message = "Invalid sender email format")
    @Size(max = 255, message = "Sender email must not exceed 255 characters")
    private String from;

    @Schema(description = "Recipient email address", example = "recipient@example.com", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "Recipient email is required")
    @Email(message = "Invalid recipient email format")
    @Size(max = 255, message = "Recipient email must not exceed 255 characters")
    private String to;

    @Schema(description = "CC email address (optional)", example = "cc@example.com")
    @Email(message = "Invalid CC email format")
    @Size(max = 255, message = "CC email must not exceed 255 characters")
    private String cc;

    @Schema(description = "BCC email address (optional)", example = "bcc@example.com")
    @Email(message = "Invalid BCC email format")
    @Size(max = 255, message = "BCC email must not exceed 255 characters")
    private String bcc;

    @Schema(description = "Email subject", example = "Welcome to our service", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "Subject is required")
    @Size(max = 998, message = "Subject must not exceed 998 characters")
    private String subject;

    @Schema(description = "Email body content", example = "Hello, this is the email body.", requiredMode = Schema.RequiredMode.REQUIRED)
    @NotBlank(message = "Body is required")
    @Size(max = 100000, message = "Body must not exceed 100KB")
    private String body;

    @Schema(description = "Body type - TEXT or HTML", example = "TEXT", allowableValues = {"TEXT", "HTML"})
    private String bodyType = "TEXT";

    @Schema(description = "Template ID for using predefined templates", example = "welcome-template")
    private String templateId;

    @Schema(description = "Template data for variable substitution in templates", example = "{\"name\": \"John\", \"company\": \"Acme Inc\"}")
    private Map<String, String> templateData;

    @Schema(description = "File attachments with filename as key and file path as value", example = "{\"document.pdf\": \"/path/to/document.pdf\"}")
    private Map<String, String> attachments;

    @Schema(description = "Email priority", example = "NORMAL", allowableValues = {"HIGH", "NORMAL", "LOW"})
    private String priority = "NORMAL";

    @Schema(description = "Scheduled time for delayed email sending (ISO 8601 format)", example = "2024-12-25T10:00:00Z")
    private Instant scheduledTime;

    // Getters and Setters
    public String getFrom() {
        return from;
    }

    public void setFrom(String from) {
        this.from = from;
    }

    public String getTo() {
        return to;
    }

    public void setTo(String to) {
        this.to = to;
    }

    public String getCc() {
        return cc;
    }

    public void setCc(String cc) {
        this.cc = cc;
    }

    public String getBcc() {
        return bcc;
    }

    public void setBcc(String bcc) {
        this.bcc = bcc;
    }

    public String getSubject() {
        return subject;
    }

    public void setSubject(String subject) {
        this.subject = subject;
    }

    public String getBody() {
        return body;
    }

    public void setBody(String body) {
        this.body = body;
    }

    public String getBodyType() {
        return bodyType;
    }

    public void setBodyType(String bodyType) {
        this.bodyType = bodyType;
    }

    public String getTemplateId() {
        return templateId;
    }

    public void setTemplateId(String templateId) {
        this.templateId = templateId;
    }

    public Map<String, String> getTemplateData() {
        return templateData;
    }

    public void setTemplateData(Map<String, String> templateData) {
        this.templateData = templateData;
    }

    public Map<String, String> getAttachments() {
        return attachments;
    }

    public void setAttachments(Map<String, String> attachments) {
        this.attachments = attachments;
    }

    public String getPriority() {
        return priority;
    }

    public void setPriority(String priority) {
        this.priority = priority;
    }

    public Instant getScheduledTime() {
        return scheduledTime;
    }

    public void setScheduledTime(Instant scheduledTime) {
        this.scheduledTime = scheduledTime;
    }

    @Override
    public String toString() {
        return "EmailRequest{" +
                "from='" + from + '\'' +
                ", to='" + to + '\'' +
                ", subject='" + subject + '\'' +
                ", priority='" + priority + '\'' +
                '}';
    }
}
