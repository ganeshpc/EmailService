package com.emailservice.consumer.service;

import com.emailservice.shared.model.EmailEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link FileEmailSender}.
 */
class FileEmailSenderTest {

    private FileEmailSender fileEmailSender;
    private Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        fileEmailSender = new FileEmailSender();
        tempDir = Files.createTempDirectory("email-output-test");

        // Set outputDir via reflection (since @Value is not injected in unit tests)
        Field outputDirField = FileEmailSender.class.getDeclaredField("outputDir");
        outputDirField.setAccessible(true);
        outputDirField.set(fileEmailSender, tempDir.toString());

        // Initialize the sender
        fileEmailSender.init();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (tempDir != null && Files.exists(tempDir)) {
            Files.walk(tempDir)
                    .sorted(Comparator.reverseOrder())
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (IOException e) {
                            // Ignore cleanup errors in tests
                        }
                    });
        }
    }

    @Test
    @DisplayName("Should create email file with expected content")
    void shouldCreateEmailFileWithExpectedContent() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            Path emailFile = fileList.get(0);
            assertThat(emailFile.getFileName().toString()).startsWith("email_");
            assertThat(emailFile.getFileName().toString()).endsWith(".txt");

            String content = Files.readString(emailFile);
            assertThat(content).contains("EMAIL DETAILS");
            assertThat(content).contains("Event ID: " + emailEvent.getEventId());
            assertThat(content).contains("FROM: " + emailEvent.getFrom());
            assertThat(content).contains("TO: " + emailEvent.getTo());
            assertThat(content).contains("SUBJECT: " + emailEvent.getSubject());
            assertThat(content).contains("BODY:\n" + emailEvent.getBody());
        }
    }

    @Test
    @DisplayName("Should handle email with optional fields")
    void shouldHandleEmailWithOptionalFields() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setCc("cc@example.com");
        emailEvent.setBcc("bcc@example.com");
        emailEvent.setTemplateId("welcome-template");
        emailEvent.setTemplateData(Map.of("name", "John", "company", "Acme"));
        emailEvent.setAttachments(Map.of("file.pdf", "/path/to/file.pdf"));

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String content = Files.readString(fileList.get(0));
            assertThat(content).contains("CC: cc@example.com");
            assertThat(content).contains("BCC: bcc@example.com");
            assertThat(content).contains("TEMPLATE ID: welcome-template");
            assertThat(content).contains("name = John");
            assertThat(content).contains("company = Acme");
            assertThat(content).contains("ATTACHMENTS:");
            assertThat(content).contains("file.pdf -> /path/to/file.pdf");
        }
    }

    @Test
    @DisplayName("Should create unique filenames for multiple emails")
    void shouldCreateUniqueFilenamesForMultipleEmails() throws Exception {
        // Given
        EmailEvent emailEvent1 = createEmailEvent();
        EmailEvent emailEvent2 = createEmailEvent();

        // When
        fileEmailSender.sendEmail(emailEvent1);
        fileEmailSender.sendEmail(emailEvent2);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(2);

            String filename1 = fileList.get(0).getFileName().toString();
            String filename2 = fileList.get(1).getFileName().toString();
            assertThat(filename1).isNotEqualTo(filename2);
        }
    }

    @Test
    @DisplayName("Should sanitize subject for filename")
    void shouldSanitizeSubjectForFilename() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setSubject("Test Subject!@#$%^&*()_+ with spaces");

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String filename = fileList.get(0).getFileName().toString();
            assertThat(filename).doesNotContain("!");
            assertThat(filename).doesNotContain("@");
            assertThat(filename).doesNotContain("#");
            assertThat(filename).contains("Test_Subject");
        }
    }

    @Test
    @DisplayName("Should handle null subject in filename")
    void shouldHandleNullSubjectInFilename() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setSubject(null);

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String filename = fileList.get(0).getFileName().toString();
            assertThat(filename).contains("no_subject");
        }
    }

    @Test
    @DisplayName("Should truncate long subject in filename")
    void shouldTruncateLongSubjectInFilename() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setSubject("a".repeat(100));

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String filename = fileList.get(0).getFileName().toString();
            assertThat(filename.length()).isLessThan(80); // Should be truncated
        }
    }

    @Test
    @DisplayName("Should handle unicode characters in subject")
    void shouldHandleUnicodeCharactersInSubject() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setSubject("Hello 世界 🌍 Привет");

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String content = Files.readString(fileList.get(0));
            assertThat(content).contains("SUBJECT: Hello 世界 🌍 Привет");
        }
    }

    @Test
    @DisplayName("Should handle special characters in body")
    void shouldHandleSpecialCharactersInBody() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent();
        emailEvent.setBody("Body with special chars: <>&\"'\\n\\t and unicode ñ");

        // When
        fileEmailSender.sendEmail(emailEvent);

        // Then
        try (var files = Files.list(tempDir)) {
            var fileList = files.toList();
            assertThat(fileList).hasSize(1);

            String content = Files.readString(fileList.get(0));
            assertThat(content).contains("Body with special chars");
        }
    }

    @Test
    @DisplayName("Should create output directory if it does not exist")
    void shouldCreateOutputDirectoryIfItDoesNotExist() throws Exception {
        // Given
        Path newDir = tempDir.resolve("nested").resolve("emails");
        Files.deleteIfExists(newDir);

        FileEmailSender sender = new FileEmailSender();
        Field outputDirField = FileEmailSender.class.getDeclaredField("outputDir");
        outputDirField.setAccessible(true);
        outputDirField.set(sender, newDir.toString());

        // When
        sender.init();

        // Then
        assertThat(Files.exists(newDir)).isTrue();
        assertThat(Files.isDirectory(newDir)).isTrue();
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
