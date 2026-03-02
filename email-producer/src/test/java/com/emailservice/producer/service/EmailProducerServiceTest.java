package com.emailservice.producer.service;

import com.emailservice.producer.model.EmailBatchRequest;
import com.emailservice.producer.model.EmailRequest;
import com.emailservice.producer.model.EmailSendResponse;
import com.emailservice.shared.model.EmailEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link EmailProducerService}.
 */
@ExtendWith(MockitoExtension.class)
class EmailProducerServiceTest {

    private static final String TOPIC_NAME = "email-notification-events";

    @Mock
    private KafkaTemplate<String, EmailEvent> kafkaTemplate;

    private EmailProducerService emailProducerService;

    @BeforeEach
    void setUp() {
        emailProducerService = new EmailProducerService(kafkaTemplate, TOPIC_NAME);
    }

    @Test
    @DisplayName("Should send single email successfully")
    void shouldSendSingleEmailSuccessfully() {
        // Given
        EmailRequest request = createValidEmailRequest();
        SendResult<String, EmailEvent> sendResult = createSendResult(0, 123L);
        CompletableFuture<SendResult<String, EmailEvent>> future = CompletableFuture.completedFuture(sendResult);
        
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), any(EmailEvent.class)))
                .thenReturn(future);

        // When
        EmailSendResponse response = emailProducerService.sendEmail(request);

        // Then
        assertThat(response).isNotNull();
        assertThat(response.getEventId()).isNotNull();
        assertThat(response.getStatus()).isEqualTo("ACCEPTED");
        assertThat(response.getAcceptedAt()).isNotNull();

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        verify(kafkaTemplate).send(eq(TOPIC_NAME), keyCaptor.capture(), eventCaptor.capture());

        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getEventId()).isEqualTo(response.getEventId());
        assertThat(capturedEvent.getFrom()).isEqualTo(request.getFrom());
        assertThat(capturedEvent.getTo()).isEqualTo(request.getTo());
        assertThat(capturedEvent.getSubject()).isEqualTo(request.getSubject());
        assertThat(capturedEvent.getBody()).isEqualTo(request.getBody());
    }

    @Test
    @DisplayName("Should handle Kafka send failure gracefully")
    void shouldHandleKafkaSendFailureGracefully() {
        // Given
        EmailRequest request = createValidEmailRequest();
        CompletableFuture<SendResult<String, EmailEvent>> future = new CompletableFuture<>();
        future.completeExceptionally(new RuntimeException("Kafka connection failed"));
        
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), any(EmailEvent.class)))
                .thenReturn(future);

        // When
        EmailSendResponse response = emailProducerService.sendEmail(request);

        // Then - should still return response even if Kafka fails (async)
        assertThat(response).isNotNull();
        assertThat(response.getEventId()).isNotNull();
        assertThat(response.getStatus()).isEqualTo("ACCEPTED");
    }

    @Test
    @DisplayName("Should convert all email request fields to event correctly")
    void shouldConvertAllEmailRequestFieldsToEventCorrectly() {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setCc("cc@example.com");
        request.setBcc("bcc@example.com");
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        request.setBodyType("HTML");
        request.setPriority("HIGH");
        request.setTemplateId("welcome-template");
        request.setTemplateData(Map.of("name", "John", "company", "Acme"));
        request.setAttachments(Map.of("file.pdf", "/path/to/file.pdf"));
        request.setScheduledTime(Instant.parse("2024-12-01T10:00:00Z"));

        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), eventCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        emailProducerService.sendEmail(request);

        // Then
        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getFrom()).isEqualTo("sender@example.com");
        assertThat(capturedEvent.getTo()).isEqualTo("recipient@example.com");
        assertThat(capturedEvent.getCc()).isEqualTo("cc@example.com");
        assertThat(capturedEvent.getBcc()).isEqualTo("bcc@example.com");
        assertThat(capturedEvent.getSubject()).isEqualTo("Test Subject");
        assertThat(capturedEvent.getBody()).isEqualTo("Test Body");
        assertThat(capturedEvent.getBodyType()).isEqualTo("HTML");
        assertThat(capturedEvent.getPriority()).isEqualTo("HIGH");
        assertThat(capturedEvent.getTemplateId()).isEqualTo("welcome-template");
        assertThat(capturedEvent.getTemplateData()).containsEntry("name", "John");
        assertThat(capturedEvent.getTemplateData()).containsEntry("company", "Acme");
        assertThat(capturedEvent.getAttachments()).containsEntry("file.pdf", "/path/to/file.pdf");
        assertThat(capturedEvent.getScheduledTime()).isEqualTo(Instant.parse("2024-12-01T10:00:00Z"));
    }

    @Test
    @DisplayName("Should send batch emails successfully")
    void shouldSendBatchEmailsSuccessfully() {
        // Given
        EmailRequest request1 = createValidEmailRequest();
        request1.setTo("user1@example.com");
        
        EmailRequest request2 = createValidEmailRequest();
        request2.setTo("user2@example.com");
        
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Arrays.asList(request1, request2));

        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), any(EmailEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        List<EmailSendResponse> responses = emailProducerService.sendBatchEmails(batchRequest);

        // Then
        assertThat(responses).hasSize(2);
        assertThat(responses.get(0).getEventId()).isNotNull();
        assertThat(responses.get(1).getEventId()).isNotNull();
        verify(kafkaTemplate, times(2)).send(eq(TOPIC_NAME), any(String.class), any(EmailEvent.class));
    }

    @Test
    @DisplayName("Should handle empty batch request")
    void shouldHandleEmptyBatchRequest() {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Collections.emptyList());

        // When
        List<EmailSendResponse> responses = emailProducerService.sendBatchEmails(batchRequest);

        // Then
        assertThat(responses).isEmpty();
        verify(kafkaTemplate, never()).send(any(), any(), any(EmailEvent.class));
    }

    @Test
    @DisplayName("Should handle request with null optional fields")
    void shouldHandleRequestWithNullOptionalFields() {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        // Optional fields are null

        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), eventCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        emailProducerService.sendEmail(request);

        // Then
        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getCc()).isNull();
        assertThat(capturedEvent.getBcc()).isNull();
        assertThat(capturedEvent.getTemplateId()).isNull();
        assertThat(capturedEvent.getTemplateData()).isNull();
        assertThat(capturedEvent.getAttachments()).isNull();
        assertThat(capturedEvent.getScheduledTime()).isNull();
        // Default values
        assertThat(capturedEvent.getBodyType()).isEqualTo("TEXT");
        assertThat(capturedEvent.getPriority()).isEqualTo("NORMAL");
    }

    @Test
    @DisplayName("Should handle email with special characters in subject and body")
    void shouldHandleEmailWithSpecialCharactersInSubjectAndBody() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("Special chars: <>&\"'\\n\\t日本語");
        request.setBody("Body with special chars: <script>alert('xss')</script> \\n New line \\t Tab");

        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), eventCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        emailProducerService.sendEmail(request);

        // Then
        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getSubject()).isEqualTo("Special chars: <>&\"'\\n\\t日本語");
        assertThat(capturedEvent.getBody()).contains("<script>");
    }

    @Test
    @DisplayName("Should handle very long body content")
    void shouldHandleVeryLongBodyContent() {
        // Given
        EmailRequest request = createValidEmailRequest();
        String longBody = "a".repeat(50000); // 50KB body
        request.setBody(longBody);

        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), eventCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        emailProducerService.sendEmail(request);

        // Then
        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getBody()).hasSize(50000);
    }

    @Test
    @DisplayName("Should handle email with unicode characters")
    void shouldHandleEmailWithUnicodeCharacters() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("Hello 世界 🌍 Привет");
        request.setBody("Unicode content: ñ, ü, é, 中文, العربية");

        ArgumentCaptor<EmailEvent> eventCaptor = ArgumentCaptor.forClass(EmailEvent.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), eventCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        emailProducerService.sendEmail(request);

        // Then
        EmailEvent capturedEvent = eventCaptor.getValue();
        assertThat(capturedEvent.getSubject()).isEqualTo("Hello 世界 🌍 Привет");
        assertThat(capturedEvent.getBody()).contains("中文");
    }

    @Test
    @DisplayName("Should generate unique event IDs for each email")
    void shouldGenerateUniqueEventIdsForEachEmail() {
        // Given
        EmailRequest request1 = createValidEmailRequest();
        EmailRequest request2 = createValidEmailRequest();
        
        when(kafkaTemplate.send(eq(TOPIC_NAME), any(String.class), any(EmailEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        EmailSendResponse response1 = emailProducerService.sendEmail(request1);
        EmailSendResponse response2 = emailProducerService.sendEmail(request2);

        // Then
        assertThat(response1.getEventId()).isNotEqualTo(response2.getEventId());
    }

    @Test
    @DisplayName("Should use event ID as Kafka message key")
    void shouldUseEventIdAsKafkaMessageKey() {
        // Given
        EmailRequest request = createValidEmailRequest();
        
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        when(kafkaTemplate.send(eq(TOPIC_NAME), keyCaptor.capture(), any(EmailEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // When
        EmailSendResponse response = emailProducerService.sendEmail(request);

        // Then
        String capturedKey = keyCaptor.getValue();
        assertThat(capturedKey).isEqualTo(response.getEventId());
    }

    private EmailRequest createValidEmailRequest() {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        return request;
    }

    private SendResult<String, EmailEvent> createSendResult(int partition, long offset) {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, partition);
        ProducerRecord<String, EmailEvent> producerRecord = 
                new ProducerRecord<>(TOPIC_NAME, "key", new EmailEvent());
        RecordMetadata recordMetadata = new RecordMetadata(
                topicPartition, offset, 0, 0, 0, 0);
        return new SendResult<>(producerRecord, recordMetadata);
    }
}
