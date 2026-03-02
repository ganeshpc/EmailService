package com.emailservice.consumer.listener;

import com.emailservice.consumer.service.EmailSender;
import com.emailservice.shared.model.EmailEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Kafka listener for email events.
 */
@Component
public class EmailEventListener {

    private static final Logger logger = LoggerFactory.getLogger(EmailEventListener.class);

    private final EmailSender emailSender;

    public EmailEventListener(EmailSender emailSender) {
        this.emailSender = emailSender;
    }

    /**
     * Listen for email events from Kafka and process them.
     */
    @KafkaListener(
            topics = "${kafka.topic.email-notification-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void listen(
            @Payload EmailEvent emailEvent,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        logger.info("Received email event: eventId={}, partition={}, offset={}",
                emailEvent.getEventId(), partition, offset);

        try {
            emailSender.sendEmail(emailEvent);
            logger.info("Successfully processed email event: eventId={}", emailEvent.getEventId());
            
            // Manually acknowledge the message
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
        } catch (Exception e) {
            logger.error("Failed to process email event: eventId={}, error={}",
                    emailEvent.getEventId(), e.getMessage(), e);
            // Don't acknowledge - message will be retried or sent to DLQ
            throw new RuntimeException("Failed to process email event: " + emailEvent.getEventId(), e);
        }
    }
}
