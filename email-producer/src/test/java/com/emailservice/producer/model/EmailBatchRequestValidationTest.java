package com.emailservice.producer.model;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link EmailBatchRequest} validation constraints.
 */
class EmailBatchRequestValidationTest {

    private static Validator validator;

    @BeforeAll
    static void setUp() {
        ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @Test
    @DisplayName("Should validate batch request with valid emails")
    void shouldValidateBatchRequestWithValidEmails() {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(List.of(
                createValidEmailRequest("user1@example.com"),
                createValidEmailRequest("user2@example.com"),
                createValidEmailRequest("user3@example.com")
        ));

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should reject batch request with null emails list")
    void shouldRejectBatchRequestWithNullEmailsList() {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(null);

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations)
                .hasSizeGreaterThanOrEqualTo(1)
                .anyMatch(v -> v.getPropertyPath().toString().equals("emails"));
    }

    @Test
    @DisplayName("Should reject batch request with empty emails list")
    void shouldRejectBatchRequestWithEmptyEmailsList() {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Collections.emptyList());

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("emails") &&
                        v.getMessage().contains("At least one"));
    }

    @Test
    @DisplayName("Should reject batch request exceeding max size")
    void shouldRejectBatchRequestExceedingMaxSize() {
        // Given
        List<EmailRequest> emails = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            emails.add(createValidEmailRequest("user" + i + "@example.com"));
        }

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("emails") &&
                        v.getMessage().contains("100"));
    }

    @Test
    @DisplayName("Should accept batch request at max size")
    void shouldAcceptBatchRequestAtMaxSize() {
        // Given
        List<EmailRequest> emails = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            emails.add(createValidEmailRequest("user" + i + "@example.com"));
        }

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should reject batch request with invalid email in list")
    void shouldRejectBatchRequestWithInvalidEmailInList() {
        // Given
        EmailRequest validRequest = createValidEmailRequest("user1@example.com");
        EmailRequest invalidRequest = new EmailRequest();
        invalidRequest.setFrom("sender@example.com");
        invalidRequest.setTo("invalid-email"); // Invalid email
        invalidRequest.setSubject("Subject");
        invalidRequest.setBody("Body");

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(List.of(validRequest, invalidRequest));

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().contains("emails[1].to"));
    }

    @Test
    @DisplayName("Should reject batch request with multiple invalid emails")
    void shouldRejectBatchRequestWithMultipleInvalidEmails() {
        // Given
        EmailRequest request1 = new EmailRequest(); // Missing all required fields
        EmailRequest request2 = new EmailRequest(); // Missing all required fields

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(List.of(request1, request2));

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations).hasSizeGreaterThanOrEqualTo(4); // At least 4 violations (from, to, subject, body) x 2
    }

    @Test
    @DisplayName("Should validate single email batch request")
    void shouldValidateSingleEmailBatchRequest() {
        // Given
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(List.of(createValidEmailRequest("user@example.com")));

        // When
        Set<ConstraintViolation<EmailBatchRequest>> violations = validator.validate(batchRequest);

        // Then
        assertThat(violations).isEmpty();
    }

    private EmailRequest createValidEmailRequest(String to) {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo(to);
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        return request;
    }
}
