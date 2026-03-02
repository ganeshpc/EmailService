package com.emailservice.shared.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Email event model representing an email to be sent.
 * This class is shared between producer and consumer services.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class EmailEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String eventId;
    private String from;
    private String to;
    private String cc;
    private String bcc;
    private String subject;
    private String body;
    private String bodyType; // TEXT, HTML
    private String templateId;
    private Map<String, String> templateData;
    private Map<String, String> attachments;
    private String priority; // HIGH, NORMAL, LOW
    
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant timestamp;
    
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant scheduledTime;

    public EmailEvent() {
        this.timestamp = Instant.now();
        this.priority = "NORMAL";
        this.bodyType = "TEXT";
    }

    // Builder pattern for easier construction
    public static Builder builder() {
        return new Builder();
    }

    // Getters and Setters
    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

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

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public Instant getScheduledTime() {
        return scheduledTime;
    }

    public void setScheduledTime(Instant scheduledTime) {
        this.scheduledTime = scheduledTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        EmailEvent that = (EmailEvent) o;
        return Objects.equals(eventId, that.eventId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId);
    }

    @Override
    public String toString() {
        return "EmailEvent{" +
                "eventId='" + eventId + '\'' +
                ", from='" + from + '\'' +
                ", to='" + to + '\'' +
                ", subject='" + subject + '\'' +
                ", priority='" + priority + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }

    public static class Builder {
        private final EmailEvent event = new EmailEvent();

        public Builder eventId(String eventId) {
            event.setEventId(eventId);
            return this;
        }

        public Builder from(String from) {
            event.setFrom(from);
            return this;
        }

        public Builder to(String to) {
            event.setTo(to);
            return this;
        }

        public Builder cc(String cc) {
            event.setCc(cc);
            return this;
        }

        public Builder bcc(String bcc) {
            event.setBcc(bcc);
            return this;
        }

        public Builder subject(String subject) {
            event.setSubject(subject);
            return this;
        }

        public Builder body(String body) {
            event.setBody(body);
            return this;
        }

        public Builder bodyType(String bodyType) {
            event.setBodyType(bodyType);
            return this;
        }

        public Builder templateId(String templateId) {
            event.setTemplateId(templateId);
            return this;
        }

        public Builder templateData(Map<String, String> templateData) {
            event.setTemplateData(templateData);
            return this;
        }

        public Builder attachments(Map<String, String> attachments) {
            event.setAttachments(attachments);
            return this;
        }

        public Builder priority(String priority) {
            event.setPriority(priority);
            return this;
        }

        public Builder scheduledTime(Instant scheduledTime) {
            event.setScheduledTime(scheduledTime);
            return this;
        }

        public EmailEvent build() {
            return event;
        }
    }
}
