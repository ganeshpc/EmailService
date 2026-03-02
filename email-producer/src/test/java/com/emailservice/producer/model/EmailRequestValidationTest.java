package com.emailservice.producer.model;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link EmailRequest} validation constraints.
 */
class EmailRequestValidationTest {

    private static Validator validator;

    @BeforeAll
    static void setUp() {
        ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @Test
    @DisplayName("Should validate email request with all required fields")
    void shouldValidateEmailRequestWithAllRequiredFields() {
        // Given
        EmailRequest request = createValidEmailRequest();

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).isEmpty();
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t", "\n"})
    @DisplayName("Should reject null or blank 'from' field")
    void shouldRejectNullOrBlankFromField(String from) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setFrom(from);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .hasSizeGreaterThanOrEqualTo(1)
                .anyMatch(v -> v.getPropertyPath().toString().equals("from"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "invalid",
            "no-at-sign",
            "spaces in@email.com",
            "double@@email.com",
            "test@.com",
            "test@domain..com",
            " plainaddress",
            "@missinglocal.com",
            "missing@",
            "missingdomain@.com"
    })
    @DisplayName("Should reject invalid 'from' email formats")
    void shouldRejectInvalidFromEmailFormats(String email) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setFrom(email);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("from") &&
                        v.getMessage().contains("Invalid"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t", "\n"})
    @DisplayName("Should reject null or blank 'to' field")
    void shouldRejectNullOrBlankToField(String to) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setTo(to);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .hasSizeGreaterThanOrEqualTo(1)
                .anyMatch(v -> v.getPropertyPath().toString().equals("to"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "invalid",
            "no-at-sign",
            "@nodomain.com",
            "spaces in@email.com",
            "double@@email.com"
    })
    @DisplayName("Should reject invalid 'to' email formats")
    void shouldRejectInvalidToEmailFormats(String email) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setTo(email);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("to") &&
                        v.getMessage().contains("Invalid"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t", "\n"})
    @DisplayName("Should reject null or blank 'subject' field")
    void shouldRejectNullOrBlankSubjectField(String subject) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject(subject);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .hasSizeGreaterThanOrEqualTo(1)
                .anyMatch(v -> v.getPropertyPath().toString().equals("subject"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t", "\n"})
    @DisplayName("Should reject null or blank 'body' field")
    void shouldRejectNullOrBlankBodyField(String body) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setBody(body);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .hasSizeGreaterThanOrEqualTo(1)
                .anyMatch(v -> v.getPropertyPath().toString().equals("body"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "user@example.com",
            "user.name@example.com",
            "user+tag@example.com",
            "user_name@example.co.uk",
            "123@example.com",
            "user@subdomain.example.com",
            "firstname+lastname@example.com"
    })
    @DisplayName("Should accept valid email formats")
    void shouldAcceptValidEmailFormats(String email) {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setFrom(email);
        request.setTo(email);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("from"));
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("to"));
    }

    @Test
    @DisplayName("Should reject CC with invalid email format")
    void shouldRejectCcWithInvalidEmailFormat() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setCc("invalid-cc");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("cc") &&
                        v.getMessage().contains("Invalid"));
    }

    @Test
    @DisplayName("Should reject BCC with invalid email format")
    void shouldRejectBccWithInvalidEmailFormat() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setBcc("invalid-bcc");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("bcc") &&
                        v.getMessage().contains("Invalid"));
    }

    @Test
    @DisplayName("Should accept null CC and BCC fields")
    void shouldAcceptNullCcAndBccFields() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setCc(null);
        request.setBcc(null);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("cc"));
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("bcc"));
    }

    @Test
    @DisplayName("Should accept valid CC and BCC email formats")
    void shouldAcceptValidCcAndBccEmailFormats() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setCc("cc@example.com");
        request.setBcc("bcc@example.com");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should reject subject exceeding max length")
    void shouldRejectSubjectExceedingMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("a".repeat(999)); // Max is 998

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("subject") &&
                        v.getMessage().contains("998"));
    }

    @Test
    @DisplayName("Should accept subject at max length")
    void shouldAcceptSubjectAtMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("a".repeat(998)); // Exactly at max

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("subject"));
    }

    @Test
    @DisplayName("Should reject body exceeding max length")
    void shouldRejectBodyExceedingMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setBody("a".repeat(100001)); // Max is 100000

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("body") &&
                        v.getMessage().contains("100KB"));
    }

    @Test
    @DisplayName("Should accept body at max length")
    void shouldAcceptBodyAtMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setBody("a".repeat(100000)); // Exactly at max

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .noneMatch(v -> v.getPropertyPath().toString().equals("body"));
    }

    @Test
    @DisplayName("Should reject 'from' email exceeding max length")
    void shouldRejectFromEmailExceedingMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        String longLocalPart = "a".repeat(250);
        request.setFrom(longLocalPart + "@example.com"); // > 255 chars

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("from") &&
                        v.getMessage().contains("255"));
    }

    @Test
    @DisplayName("Should reject 'to' email exceeding max length")
    void shouldRejectToEmailExceedingMaxLength() {
        // Given
        EmailRequest request = createValidEmailRequest();
        String longLocalPart = "a".repeat(250);
        request.setTo(longLocalPart + "@example.com"); // > 255 chars

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("to") &&
                        v.getMessage().contains("255"));
    }

    @Test
    @DisplayName("Should validate multiple violations at once")
    void shouldValidateMultipleViolationsAtOnce() {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("invalid");
        request.setTo("also-invalid");
        request.setSubject("");
        request.setBody(null);

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).hasSizeGreaterThanOrEqualTo(4);
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("from"));
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("to"));
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("subject"));
        assertThat(violations)
                .anyMatch(v -> v.getPropertyPath().toString().equals("body"));
    }

    @Test
    @DisplayName("Should accept email with all valid optional fields")
    void shouldAcceptEmailWithAllValidOptionalFields() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setCc("cc@example.com");
        request.setBcc("bcc@example.com");
        request.setBodyType("HTML");
        request.setPriority("HIGH");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should accept email with unicode characters")
    void shouldAcceptEmailWithUnicodeCharacters() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("Hello 世界 🌍 Привет");
        request.setBody("Unicode content: ñ, ü, é, 中文, العربية");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).isEmpty();
    }

    @Test
    @DisplayName("Should accept email with special characters in subject and body")
    void shouldAcceptEmailWithSpecialCharactersInSubjectAndBody() {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setSubject("Special: <>&\"'\\n\\t");
        request.setBody("Body with <script>alert('xss')</script>");

        // When
        Set<ConstraintViolation<EmailRequest>> violations = validator.validate(request);

        // Then
        assertThat(violations).isEmpty();
    }

    private EmailRequest createValidEmailRequest() {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Test Subject");
        request.setBody("Test Body");
        return request;
    }
}
