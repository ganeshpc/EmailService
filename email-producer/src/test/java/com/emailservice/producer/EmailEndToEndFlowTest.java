package com.emailservice.producer;

import com.emailservice.producer.model.EmailRequest;
import com.emailservice.shared.model.EmailEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end tests for producer flow with embedded Kafka.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = {"email-notification-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "kafka.topic.email-notification-events=email-notification-events"
})
class EmailEndToEndFlowTest {

    private static final String TOPIC = "email-notification-events";

    @LocalServerPort
    private int port;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private TestRestTemplate restTemplate;

    private Consumer<String, EmailEvent> consumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString(),
                ConsumerConfig.GROUP_ID_CONFIG, "e2e-test-group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class,
                JsonDeserializer.TRUSTED_PACKAGES, "com.emailservice.shared.model",
                JsonDeserializer.VALUE_DEFAULT_TYPE, EmailEvent.class.getName()
        );

        DefaultKafkaConsumerFactory<String, EmailEvent> consumerFactory =
                new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(TOPIC));
        consumer.poll(Duration.ofMillis(100));
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    @DisplayName("Should send email via REST and publish to Kafka")
    void shouldSendEmailViaRestAndPublishToKafka() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("E2E Test Email");
        request.setBody("This is an end-to-end test email");
        request.setPriority("HIGH");

        String url = "http://localhost:" + port + "/api/v1/emails";

        // When
        var response = restTemplate.postForEntity(url, request, String.class);

        // Then
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
        String responseBody = response.getBody();
        String eventId = objectMapper.readTree(responseBody).path("data").path("eventId").asText();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            assertThat(records).isNotEmpty();

            records.forEach(record -> {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getEventId()).isEqualTo(eventId);
                    assertThat(event.getFrom()).isEqualTo("sender@example.com");
                    assertThat(event.getTo()).isEqualTo("recipient@example.com");
                    assertThat(event.getSubject()).isEqualTo("E2E Test Email");
                    assertThat(event.getBody()).isEqualTo("This is an end-to-end test email");
                    assertThat(event.getPriority()).isEqualTo("HIGH");
                }
            });
        });
    }

    @Test
    @DisplayName("Should reject invalid email request and not publish to Kafka")
    void shouldRejectInvalidEmailRequestAndNotPublishToKafka() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("invalid-email");
        request.setTo("recipient@example.com");
        request.setSubject("Invalid Email Test");
        request.setBody("Body");

        String url = "http://localhost:" + port + "/api/v1/emails";

        // When
        var response = restTemplate.postForEntity(url, request, String.class);

        // Then
        assertThat(response.getStatusCodeValue()).isEqualTo(400);

        // Ensure no message is published
        ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(500));
        assertThat(records).isEmpty();
    }

    @Test
    @DisplayName("Should send batch emails via REST and publish to Kafka")
    void shouldSendBatchEmailsViaRestAndPublishToKafka() throws Exception {
        // Given
        String url = "http://localhost:" + port + "/api/v1/emails/batch";

        Map<String, Object> batchRequest = Map.of(
                "emails", java.util.List.of(
                        Map.of(
                                "from", "sender@example.com",
                                "to", "user1@example.com",
                                "subject", "Batch Email 1",
                                "body", "Body 1"
                        ),
                        Map.of(
                                "from", "sender@example.com",
                                "to", "user2@example.com",
                                "subject", "Batch Email 2",
                                "body", "Body 2"
                        )
                )
        );

        // When
        var response = restTemplate.postForEntity(url, batchRequest, String.class);

        // Then
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            assertThat(records.count()).isGreaterThanOrEqualTo(2);
        });
    }

    @Test
    @DisplayName("Should handle unicode and special characters end-to-end")
    void shouldHandleUnicodeAndSpecialCharactersEndToEnd() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Hello 世界 🌍 Special <>&\"'");
        request.setBody("Body with unicode ñ, ü, é and symbols <script>");

        String url = "http://localhost:" + port + "/api/v1/emails";

        // When
        var response = restTemplate.postForEntity(url, request, String.class);

        // Then
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
        String responseBody = response.getBody();
        String eventId = objectMapper.readTree(responseBody).path("data").path("eventId").asText();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            records.forEach(record -> {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getSubject()).contains("Hello 世界");
                    assertThat(event.getBody()).contains("unicode ñ");
                }
            });
        });
    }
}
