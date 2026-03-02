package com.emailservice.consumer.service;

import com.emailservice.shared.model.EmailEvent;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * Dummy email sender implementation that writes emails to files.
 * This is used for development and testing when no real email server is available.
 */
@Service
@ConditionalOnProperty(name = "email.sender.type", havingValue = "file", matchIfMissing = true)
public class FileEmailSender implements EmailSender {

    private static final Logger logger = LoggerFactory.getLogger(FileEmailSender.class);
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Value("${email.file.output-dir:./emails-output}")
    private String outputDir;

    private Path outputPath;

    @PostConstruct
    public void init() throws IOException {
        outputPath = Paths.get(outputDir).toAbsolutePath().normalize();
        Files.createDirectories(outputPath);
        logger.info("FileEmailSender initialized. Emails will be written to: {}", outputPath);
    }

    @Override
    public void sendEmail(EmailEvent emailEvent) throws Exception {
        String fileName = generateFileName(emailEvent);
        Path filePath = outputPath.resolve(fileName);

        String emailContent = formatEmailContent(emailEvent);
        Files.writeString(filePath, emailContent);

        // Log the file name as requested
        logger.info("========================================");
        logger.info("EMAIL WRITTEN TO FILE: {}", filePath.toAbsolutePath());
        logger.info("========================================");
    }

    /**
     * Generate a unique file name for the email.
     */
    private String generateFileName(EmailEvent emailEvent) {
        String timestamp = java.time.LocalDateTime.now().format(
                DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));
        String uniqueId = UUID.randomUUID().toString().substring(0, 8);
        String sanitizedSubject = sanitizeFileName(emailEvent.getSubject());
        
        return String.format("email_%s_%s_%s.txt", timestamp, uniqueId, sanitizedSubject);
    }

    /**
     * Sanitize the subject for use in file name.
     */
    private String sanitizeFileName(String subject) {
        if (subject == null || subject.isEmpty()) {
            return "no_subject";
        }
        // Replace invalid file name characters
        String sanitized = subject.replaceAll("[^a-zA-Z0-9\\s-]", "")
                .replaceAll("\\s+", "_");

        if (sanitized.length() > 30) {
            sanitized = sanitized.substring(0, 30);
        }

        return sanitized.isEmpty() ? "no_subject" : sanitized;
    }

    /**
     * Format the email content for the file.
     */
    private String formatEmailContent(EmailEvent emailEvent) {
        StringBuilder sb = new StringBuilder();
        sb.append("========================================\n");
        sb.append("            EMAIL DETAILS               \n");
        sb.append("========================================\n\n");
        
        sb.append("Event ID: ").append(emailEvent.getEventId()).append("\n");
        sb.append("Timestamp: ").append(emailEvent.getTimestamp()).append("\n");
        sb.append("Priority: ").append(emailEvent.getPriority()).append("\n\n");
        
        sb.append("----------------------------------------\n");
        sb.append("FROM: ").append(emailEvent.getFrom()).append("\n");
        sb.append("TO: ").append(emailEvent.getTo()).append("\n");
        
        if (emailEvent.getCc() != null && !emailEvent.getCc().isEmpty()) {
            sb.append("CC: ").append(emailEvent.getCc()).append("\n");
        }
        
        if (emailEvent.getBcc() != null && !emailEvent.getBcc().isEmpty()) {
            sb.append("BCC: ").append(emailEvent.getBcc()).append("\n");
        }
        
        sb.append("----------------------------------------\n");
        sb.append("SUBJECT: ").append(emailEvent.getSubject()).append("\n");
        sb.append("BODY TYPE: ").append(emailEvent.getBodyType()).append("\n");
        sb.append("----------------------------------------\n\n");
        
        sb.append("BODY:\n");
        sb.append(emailEvent.getBody()).append("\n\n");
        
        if (emailEvent.getTemplateId() != null) {
            sb.append("----------------------------------------\n");
            sb.append("TEMPLATE ID: ").append(emailEvent.getTemplateId()).append("\n");
            if (emailEvent.getTemplateData() != null) {
                sb.append("TEMPLATE DATA:\n");
                emailEvent.getTemplateData().forEach((key, value) -> 
                    sb.append("  ").append(key).append(" = ").append(value).append("\n"));
            }
        }
        
        if (emailEvent.getAttachments() != null && !emailEvent.getAttachments().isEmpty()) {
            sb.append("----------------------------------------\n");
            sb.append("ATTACHMENTS:\n");
            emailEvent.getAttachments().forEach((name, path) -> 
                sb.append("  ").append(name).append(" -> ").append(path).append("\n"));
        }
        
        sb.append("\n========================================\n");
        sb.append("         END OF EMAIL                   \n");
        sb.append("========================================\n");
        
        return sb.toString();
    }
}
