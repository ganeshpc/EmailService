package com.emailservice.consumer;

import com.emailservice.shared.model.EmailEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration tests for Email Consumer Service with embedded Kafka.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"email-notification-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "kafka.topic.email-notification-events=email-notification-events",
        "email.sender.type=file",
        "email.file.output-dir=target/test-emails-output"
})
class EmailConsumerIntegrationTest {

    private static final String TOPIC = "email-notification-events";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private KafkaTemplate<String, EmailEvent> kafkaTemplate;
    private Path outputDir;

    @BeforeEach
    void setUp() throws Exception {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put("bootstrap.servers", embeddedKafkaBroker.getBrokersAsString());
        producerProps.put("key.serializer", StringSerializer.class);
        producerProps.put("value.serializer", JsonSerializer.class);

        DefaultKafkaProducerFactory<String, EmailEvent> producerFactory =
                new DefaultKafkaProducerFactory<>(producerProps);
        kafkaTemplate = new KafkaTemplate<>(producerFactory);

        outputDir = Path.of("target/test-emails-output");
        if (Files.exists(outputDir)) {
            Files.walk(outputDir)
                    .sorted(Comparator.reverseOrder())
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (Exception e) {
                            // Ignore cleanup errors
                        }
                    });
        }
        Files.createDirectories(outputDir);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (outputDir != null && Files.exists(outputDir)) {
            Files.walk(outputDir)
                    .sorted(Comparator.reverseOrder())
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (Exception e) {
                            // Ignore cleanup errors
                        }
                    });
        }
    }

    @Test
    @DisplayName("Should consume email event and write file")
    void shouldConsumeEmailEventAndWriteFile() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent("test-event-1");

        // When
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent.getEventId(), emailEvent));
        kafkaTemplate.flush();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            try (var files = Files.list(outputDir)) {
                var fileList = files.toList();
                assertThat(fileList).hasSize(1);

                String content = Files.readString(fileList.get(0));
                assertThat(content).contains("Event ID: " + emailEvent.getEventId());
                assertThat(content).contains("FROM: " + emailEvent.getFrom());
                assertThat(content).contains("TO: " + emailEvent.getTo());
                assertThat(content).contains("SUBJECT: " + emailEvent.getSubject());
            }
        });
    }

    @Test
    @DisplayName("Should consume multiple email events and write multiple files")
    void shouldConsumeMultipleEmailEventsAndWriteMultipleFiles() throws Exception {
        // Given
        EmailEvent emailEvent1 = createEmailEvent("test-event-1");
        EmailEvent emailEvent2 = createEmailEvent("test-event-2");
        EmailEvent emailEvent3 = createEmailEvent("test-event-3");

        // When
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent1.getEventId(), emailEvent1));
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent2.getEventId(), emailEvent2));
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent3.getEventId(), emailEvent3));
        kafkaTemplate.flush();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            try (var files = Files.list(outputDir)) {
                var fileList = files.toList();
                assertThat(fileList).hasSize(3);
            }
        });
    }

    @Test
    @DisplayName("Should handle email event with optional fields")
    void shouldHandleEmailEventWithOptionalFields() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent("test-event-optional");
        emailEvent.setCc("cc@example.com");
        emailEvent.setBcc("bcc@example.com");
        emailEvent.setTemplateId("welcome-template");
        emailEvent.setTemplateData(Map.of("name", "John", "company", "Acme"));

        // When
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent.getEventId(), emailEvent));
        kafkaTemplate.flush();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            try (var files = Files.list(outputDir)) {
                var fileList = files.toList();
                assertThat(fileList).hasSize(1);

                String content = Files.readString(fileList.get(0));
                assertThat(content).contains("CC: cc@example.com");
                assertThat(content).contains("BCC: bcc@example.com");
                assertThat(content).contains("TEMPLATE ID: welcome-template");
                assertThat(content).contains("name = John");
            }
        });
    }

    @Test
    @DisplayName("Should handle unicode and special characters")
    void shouldHandleUnicodeAndSpecialCharacters() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent("test-event-unicode");
        emailEvent.setSubject("Hello 世界 🌍 Привет");
        emailEvent.setBody("Unicode content: ñ, ü, é, 中文, العربية, <>&\"'\n");

        // When
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent.getEventId(), emailEvent));
        kafkaTemplate.flush();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            try (var files = Files.list(outputDir)) {
                var fileList = files.toList();
                assertThat(fileList).hasSize(1);

                String content = Files.readString(fileList.get(0));
                assertThat(content).contains("SUBJECT: Hello 世界 🌍 Привет");
                assertThat(content).contains("Unicode content: ñ, ü, é");
            }
        });
    }

    @Test
    @DisplayName("Should handle large email body")
    void shouldHandleLargeEmailBody() throws Exception {
        // Given
        EmailEvent emailEvent = createEmailEvent("test-event-large");
        emailEvent.setBody("a".repeat(50000));

        // When
        kafkaTemplate.send(new ProducerRecord<>(TOPIC, emailEvent.getEventId(), emailEvent));
        kafkaTemplate.flush();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            try (var files = Files.list(outputDir)) {
                var fileList = files.toList();
                assertThat(fileList).hasSize(1);

                String content = Files.readString(fileList.get(0));
                assertThat(content).contains("BODY:\n" + "a".repeat(50000));
            }
        });
    }

    private EmailEvent createEmailEvent(String eventId) {
        EmailEvent event = new EmailEvent();
        event.setEventId(eventId);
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
