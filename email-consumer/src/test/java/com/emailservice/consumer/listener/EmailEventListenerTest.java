package com.emailservice.consumer.listener;

import com.emailservice.consumer.service.EmailSender;
import com.emailservice.shared.model.EmailEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link EmailEventListener}.
 */
class EmailEventListenerTest {

    private EmailSender emailSender;
    private EmailEventListener emailEventListener;
    private Acknowledgment acknowledgment;

    @BeforeEach
    void setUp() {
        emailSender = Mockito.mock(EmailSender.class);
        emailEventListener = new EmailEventListener(emailSender);
        acknowledgment = Mockito.mock(Acknowledgment.class);
    }

    @Test
    @DisplayName("Should process email event and acknowledge message")
    void shouldProcessEmailEventAndAcknowledgeMessage() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();

        // When
        emailEventListener.listen(emailEvent, 0, 123L, acknowledgment);

        // Then
        verify(emailSender).sendEmail(emailEvent);
        verify(acknowledgment).acknowledge();
    }

    @Test
    @DisplayName("Should not acknowledge when EmailSender throws exception")
    void shouldNotAcknowledgeWhenEmailSenderThrowsException() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        doThrow(new RuntimeException("Email send failed"))
                .when(emailSender).sendEmail(any(EmailEvent.class));

        // When & Then
        assertThatThrownBy(() -> emailEventListener.listen(emailEvent, 0, 123L, acknowledgment))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to process email event");

        verify(emailSender).sendEmail(emailEvent);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    @DisplayName("Should handle null acknowledgment gracefully")
    void shouldHandleNullAcknowledgmentGracefully() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();

        // When
        emailEventListener.listen(emailEvent, 0, 123L, null);

        // Then
        verify(emailSender).sendEmail(emailEvent);
        // No acknowledgment to verify
    }

    @Test
    @DisplayName("Should process email event with different partitions and offsets")
    void shouldProcessEmailEventWithDifferentPartitionsAndOffsets() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();

        // When
        emailEventListener.listen(emailEvent, 2, 999L, acknowledgment);

        // Then
        verify(emailSender).sendEmail(emailEvent);
        verify(acknowledgment).acknowledge();
    }

    @Test
    @DisplayName("Should handle email event with minimal data")
    void shouldHandleEmailEventWithMinimalData() throws Exception {
        // Given
        EmailEvent emailEvent = new EmailEvent();
        emailEvent.setEventId("minimal-event-id");
        emailEvent.setFrom("sender@example.com");
        emailEvent.setTo("recipient@example.com");
        emailEvent.setSubject("Test Subject");
        emailEvent.setBody("Test Body");

        // When
        emailEventListener.listen(emailEvent, 0, 123L, acknowledgment);

        // Then
        verify(emailSender).sendEmail(emailEvent);
        verify(acknowledgment).acknowledge();
    }

    @Test
    @DisplayName("Should rethrow exception with event ID")
    void shouldRethrowExceptionWithEventId() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        doThrow(new RuntimeException("Sender failed"))
                .when(emailSender).sendEmail(emailEvent);

        // When & Then
        assertThatThrownBy(() -> emailEventListener.listen(emailEvent, 0, 123L, acknowledgment))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining(emailEvent.getEventId());
    }

    private EmailEvent createEmailEvent() {
        EmailEvent event = new EmailEvent();
        event.setEventId("test-event-id");
        event.setFrom("sender@example.com");
        event.setTo("recipient@example.com");
        event.setSubject("Test Subject");
        event.setBody("Test Body");
        event.setBodyType("TEXT");
        event.setPriority("NORMAL");
        event.setTimestamp(Instant.now());
        return event;
    }
}
