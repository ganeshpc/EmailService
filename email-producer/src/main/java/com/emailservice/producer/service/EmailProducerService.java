package com.emailservice.producer.service;

import com.emailservice.producer.model.EmailBatchRequest;
import com.emailservice.producer.model.EmailRequest;
import com.emailservice.producer.model.EmailSendResponse;
import com.emailservice.shared.model.EmailEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * Service responsible for publishing email events to Kafka.
 */
@Service
public class EmailProducerService {

    private static final Logger logger = LoggerFactory.getLogger(EmailProducerService.class);

    private final KafkaTemplate<String, EmailEvent> kafkaTemplate;
    private final String topicName;

    public EmailProducerService(
            KafkaTemplate<String, EmailEvent> kafkaTemplate,
            @Value("${kafka.topic.email-notification-events}") String topicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    /**
     * Send a single email request to Kafka.
     *
     * @param request the email request
     * @return response with event ID
     */
    public EmailSendResponse sendEmail(EmailRequest request) {
        String eventId = UUID.randomUUID().toString();
        EmailEvent event = convertToEvent(request, eventId);

        logger.info("Sending email event to Kafka: eventId={}, to={}, subject={}",
                eventId, maskEmail(request.getTo()), request.getSubject());

        CompletableFuture<SendResult<String, EmailEvent>> future =
                kafkaTemplate.send(topicName, eventId, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                logger.error("Failed to send email event to Kafka: eventId={}, error={}",
                        eventId, ex.getMessage());
            } else {
                logger.info("Successfully sent email event to Kafka: eventId={}, partition={}, offset={}",
                        eventId, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            }
        });

        return new EmailSendResponse(eventId);
    }

    /**
     * Send batch email requests to Kafka.
     *
     * @param batchRequest the batch email request
     * @return list of responses with event IDs
     */
    public List<EmailSendResponse> sendBatchEmails(EmailBatchRequest batchRequest) {
        logger.info("Processing batch email request with {} emails", batchRequest.getEmails().size());

        return batchRequest.getEmails().stream()
                .map(this::sendEmail)
                .collect(Collectors.toList());
    }

    /**
     * Convert EmailRequest to EmailEvent.
     */
    private EmailEvent convertToEvent(EmailRequest request, String eventId) {
        return EmailEvent.builder()
                .eventId(eventId)
                .from(request.getFrom())
                .to(request.getTo())
                .cc(request.getCc())
                .bcc(request.getBcc())
                .subject(request.getSubject())
                .body(request.getBody())
                .bodyType(request.getBodyType())
                .templateId(request.getTemplateId())
                .templateData(request.getTemplateData())
                .attachments(request.getAttachments())
                .priority(request.getPriority())
                .scheduledTime(request.getScheduledTime())
                .build();
    }

    /**
     * Mask email for logging (privacy/security).
     */
    private String maskEmail(String email) {
        if (email == null || email.isEmpty() || !email.contains("@")) {
            return "***";
        }
        String[] parts = email.split("@");
        String local = parts[0];
        String domain = parts[1];
        
        if (local.length() <= 2) {
            return "***@" + domain;
        }
        
        return local.charAt(0) + "***" + local.charAt(local.length() - 1) + "@" + domain;
    }
}
