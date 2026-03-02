package com.emailservice.producer.controller;

import com.emailservice.producer.model.ApiResponse;
import com.emailservice.producer.model.EmailBatchRequest;
import com.emailservice.producer.model.EmailRequest;
import com.emailservice.producer.model.EmailSendResponse;
import com.emailservice.producer.service.EmailProducerService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Unit tests for {@link EmailController}.
 */
@WebMvcTest(EmailController.class)
class EmailControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private EmailProducerService emailProducerService;

    private EmailRequest validEmailRequest;

    @BeforeEach
    void setUp() {
        validEmailRequest = new EmailRequest();
        validEmailRequest.setFrom("sender@example.com");
        validEmailRequest.setTo("recipient@example.com");
        validEmailRequest.setSubject("Test Subject");
        validEmailRequest.setBody("Test Body");
    }

    @Test
    @DisplayName("Should accept valid email request and return 202 Accepted")
    void shouldAcceptValidEmailRequestAndReturn202Accepted() throws Exception {
        // Given
        EmailSendResponse expectedResponse = new EmailSendResponse("test-event-id");
        when(emailProducerService.sendEmail(any(EmailRequest.class)))
                .thenReturn(expectedResponse);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.message").value("Email request accepted for processing"))
                .andExpect(jsonPath("$.data.eventId").value("test-event-id"))
                .andExpect(jsonPath("$.data.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.timestamp").exists());

        verify(emailProducerService).sendEmail(any(EmailRequest.class));
    }

    @Test
    @DisplayName("Should reject request with missing 'from' field")
    void shouldRejectRequestWithMissingFromField() throws Exception {
        // Given
        validEmailRequest.setFrom(null);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.message").value("Validation failed"));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with blank 'from' field")
    void shouldRejectRequestWithBlankFromField() throws Exception {
        // Given
        validEmailRequest.setFrom("   ");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with invalid 'from' email format")
    void shouldRejectRequestWithInvalidFromEmailFormat() throws Exception {
        // Given
        validEmailRequest.setFrom("invalid-email");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with missing 'to' field")
    void shouldRejectRequestWithMissingToField() throws Exception {
        // Given
        validEmailRequest.setTo(null);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with invalid 'to' email format")
    void shouldRejectRequestWithInvalidToEmailFormat() throws Exception {
        // Given
        validEmailRequest.setTo("not-an-email");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with missing 'subject' field")
    void shouldRejectRequestWithMissingSubjectField() throws Exception {
        // Given
        validEmailRequest.setSubject(null);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with blank 'subject' field")
    void shouldRejectRequestWithBlankSubjectField() throws Exception {
        // Given
        validEmailRequest.setSubject("   ");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with missing 'body' field")
    void shouldRejectRequestWithMissingBodyField() throws Exception {
        // Given
        validEmailRequest.setBody(null);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with blank 'body' field")
    void shouldRejectRequestWithBlankBodyField() throws Exception {
        // Given
        validEmailRequest.setBody("   ");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"invalid", "no-at-sign", "@nodomain.com", "spaces in@email.com", "double@@email.com"})
    @DisplayName("Should reject various invalid email formats")
    void shouldRejectVariousInvalidEmailFormats(String invalidEmail) throws Exception {
        // Given
        validEmailRequest.setTo(invalidEmail);

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @ParameterizedTest
    @CsvSource({
            "user@example.com, true",
            "user.name@example.com, true",
            "user+tag@example.com, true",
            "user_name@example.co.uk, true",
            "123@example.com, true",
            "user@subdomain.example.com, true"
    })
    @DisplayName("Should accept valid email formats")
    void shouldAcceptValidEmailFormats(String email, boolean expectedValid) throws Exception {
        // Given
        validEmailRequest.setTo(email);
        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        if (expectedValid) {
            mockMvc.perform(post("/api/v1/emails")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validEmailRequest)))
                    .andExpect(status().isAccepted());
        } else {
            mockMvc.perform(post("/api/v1/emails")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validEmailRequest)))
                    .andExpect(status().isBadRequest());
        }
    }

    @Test
    @DisplayName("Should reject request with invalid CC email")
    void shouldRejectRequestWithInvalidCcEmail() throws Exception {
        // Given
        validEmailRequest.setCc("invalid-cc-email");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with invalid BCC email")
    void shouldRejectRequestWithInvalidBccEmail() throws Exception {
        // Given
        validEmailRequest.setBcc("invalid-bcc-email");

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should accept request with valid CC and BCC emails")
    void shouldAcceptRequestWithValidCcAndBccEmails() throws Exception {
        // Given
        validEmailRequest.setCc("cc@example.com");
        validEmailRequest.setBcc("bcc@example.com");
        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true));

        verify(emailProducerService).sendEmail(any());
    }

    @Test
    @DisplayName("Should accept request with all optional fields")
    void shouldAcceptRequestWithAllOptionalFields() throws Exception {
        // Given
        validEmailRequest.setCc("cc@example.com");
        validEmailRequest.setBcc("bcc@example.com");
        validEmailRequest.setBodyType("HTML");
        validEmailRequest.setPriority("HIGH");
        validEmailRequest.setTemplateId("welcome-template");
        validEmailRequest.setScheduledTime(Instant.parse("2024-12-01T10:00:00Z"));

        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true));

        verify(emailProducerService).sendEmail(any(EmailRequest.class));
    }

    @Test
    @DisplayName("Should accept batch email request")
    void shouldAcceptBatchEmailRequest() throws Exception {
        // Given
        EmailRequest request1 = createEmailRequest("user1@example.com");
        EmailRequest request2 = createEmailRequest("user2@example.com");

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Arrays.asList(request1, request2));

        List<EmailSendResponse> responses = Arrays.asList(
                new EmailSendResponse("event-1"),
                new EmailSendResponse("event-2")
        );

        when(emailProducerService.sendBatchEmails(any(EmailBatchRequest.class)))
                .thenReturn(responses);

        // When & Then
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(2));

        verify(emailProducerService).sendBatchEmails(any(EmailBatchRequest.class));
    }

    @Test
    @DisplayName("Should reject empty batch email request")
    void shouldRejectEmptyBatchEmailRequest() throws Exception {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Collections.emptyList());

        // When & Then
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendBatchEmails(any());
    }

    @Test
    @DisplayName("Should reject batch request with null emails list")
    void shouldRejectBatchRequestWithNullEmailsList() throws Exception {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(null);

        // When & Then
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendBatchEmails(any());
    }

    @Test
    @DisplayName("Should reject batch request with invalid email in list")
    void shouldRejectBatchRequestWithInvalidEmailInList() throws Exception {
        // Given
        EmailRequest validRequest = createEmailRequest("user1@example.com");
        EmailRequest invalidRequest = createEmailRequest("invalid-email");

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Arrays.asList(validRequest, invalidRequest));

        // When & Then
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendBatchEmails(any());
    }

    @Test
    @DisplayName("Should return health check status")
    void shouldReturnHealthCheckStatus() throws Exception {
        // When & Then
        mockMvc.perform(get("/api/v1/emails/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.message").value("Success"))
                .andExpect(jsonPath("$.timestamp").exists());
    }

    @Test
    @DisplayName("Should reject request with subject exceeding max length")
    void shouldRejectRequestWithSubjectExceedingMaxLength() throws Exception {
        // Given
        validEmailRequest.setSubject("a".repeat(999)); // Max is 998

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should accept request with subject at max length")
    void shouldAcceptRequestWithSubjectAtMaxLength() throws Exception {
        // Given
        validEmailRequest.setSubject("a".repeat(998)); // Exactly at max
        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true));

        verify(emailProducerService).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with body exceeding max length")
    void shouldRejectRequestWithBodyExceedingMaxLength() throws Exception {
        // Given
        validEmailRequest.setBody("a".repeat(100001)); // Max is 100000

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with from email exceeding max length")
    void shouldRejectRequestWithFromEmailExceedingMaxLength() throws Exception {
        // Given - create an email that exceeds 255 characters
        String longLocalPart = "a".repeat(250);
        validEmailRequest.setFrom(longLocalPart + "@example.com"); // > 255 chars

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject malformed JSON request")
    void shouldRejectMalformedJsonRequest() throws Exception {
        // Given
        String malformedJson = "{\"from\": \"test@example.com\", \"to\": }"; // Invalid JSON

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(malformedJson))
                .andExpect(status().isBadRequest());

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request with empty JSON object")
    void shouldRejectRequestWithEmptyJsonObject() throws Exception {
        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should reject request without content type")
    void shouldRejectRequestWithoutContentType() throws Exception {
        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isUnsupportedMediaType());

        verify(emailProducerService, never()).sendEmail(any());
    }

    @Test
    @DisplayName("Should handle email with unicode characters")
    void shouldHandleEmailWithUnicodeCharacters() throws Exception {
        // Given
        validEmailRequest.setSubject("Hello 世界 🌍");
        validEmailRequest.setBody("Unicode content: ñ, ü, é, 中文");
        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true));

        verify(emailProducerService).sendEmail(any());
    }

    @Test
    @DisplayName("Should handle email with special characters in subject and body")
    void shouldHandleEmailWithSpecialCharactersInSubjectAndBody() throws Exception {
        // Given
        validEmailRequest.setSubject("Special: <>&\"'");
        validEmailRequest.setBody("Body with <script>alert('xss')</script>");
        when(emailProducerService.sendEmail(any())).thenReturn(new EmailSendResponse());

        // When & Then
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(validEmailRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true));

        verify(emailProducerService).sendEmail(any());
    }

    private EmailRequest createEmailRequest(String to) {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo(to);
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        return request;
    }
}
