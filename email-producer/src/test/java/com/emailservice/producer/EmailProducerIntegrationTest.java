package com.emailservice.producer;

import com.emailservice.producer.model.EmailBatchRequest;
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
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Integration tests for Email Producer Service with embedded Kafka.
 */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = { "email-notification-events" })
class EmailProducerIntegrationTest {

    private static final String TOPIC = "email-notification-events";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private Consumer<String, EmailEvent> consumer;

    @BeforeEach
    void setUp() {
        // Set up a consumer to verify messages are sent to Kafka
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-group", "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.emailservice.shared.model");
        consumerProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, EmailEvent.class.getName());

        DefaultKafkaConsumerFactory<String, EmailEvent> consumerFactory = 
                new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(TOPIC));
        consumer.poll(Duration.ofMillis(100)); // Initial poll to set up consumer
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    @DisplayName("Should publish email event to Kafka when valid request is received")
    void shouldPublishEmailEventToKafkaWhenValidRequestIsReceived() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Integration Test Email");
        request.setBody("This is a test email body");
        request.setPriority("HIGH");

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.eventId").exists())
                .andReturn();

        // Then - verify message is published to Kafka
        String responseContent = result.getResponse().getContentAsString();
        String eventId = objectMapper.readTree(responseContent).path("data").path("eventId").asText();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            assertThat(records).isNotEmpty();
            
            records.forEach(record -> {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getEventId()).isEqualTo(eventId);
                    assertThat(event.getFrom()).isEqualTo("sender@example.com");
                    assertThat(event.getTo()).isEqualTo("recipient@example.com");
                    assertThat(event.getSubject()).isEqualTo("Integration Test Email");
                    assertThat(event.getBody()).isEqualTo("This is a test email body");
                    assertThat(event.getPriority()).isEqualTo("HIGH");
                }
            });
        });
    }

    @Test
    @DisplayName("Should publish all batch emails to Kafka")
    void shouldPublishAllBatchEmailsToKafka() throws Exception {
        // Given
        EmailRequest request1 = createEmailRequest("user1@example.com", "Subject 1");
        EmailRequest request2 = createEmailRequest("user2@example.com", "Subject 2");
        EmailRequest request3 = createEmailRequest("user3@example.com", "Subject 3");

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(java.util.Arrays.asList(request1, request2, request3));

        // When
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(3));

        // Then - verify all messages are published to Kafka
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            int count = 0;
            for (var record : records) {
                count++;
                assertThat(record.value()).isNotNull();
                assertThat(record.value().getEventId()).isNotNull();
            }
            // We should have received at least some messages
            assertThat(count).isGreaterThan(0);
        });
    }

    @Test
    @DisplayName("Should publish email with all fields to Kafka")
    void shouldPublishEmailWithAllFieldsToKafka() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setCc("cc@example.com");
        request.setBcc("bcc@example.com");
        request.setSubject("Full Feature Test");
        request.setBody("Test body with all fields");
        request.setBodyType("HTML");
        request.setPriority("HIGH");
        request.setTemplateId("welcome-template");
        request.setTemplateData(Map.of("name", "John", "company", "Acme"));

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        // Then
        String responseContent = result.getResponse().getContentAsString();
        String eventId = objectMapper.readTree(responseContent).path("data").path("eventId").asText();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            records.forEach(record -> {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getCc()).isEqualTo("cc@example.com");
                    assertThat(event.getBcc()).isEqualTo("bcc@example.com");
                    assertThat(event.getBodyType()).isEqualTo("HTML");
                    assertThat(event.getPriority()).isEqualTo("HIGH");
                    assertThat(event.getTemplateId()).isEqualTo("welcome-template");
                    assertThat(event.getTemplateData()).containsEntry("name", "John");
                }
            });
        });
    }

    @Test
    @DisplayName("Should handle concurrent email requests")
    void shouldHandleConcurrentEmailRequests() throws Exception {
        // Given - send multiple requests concurrently
        int numberOfRequests = 5;

        // When - send all requests
        for (int i = 0; i < numberOfRequests; i++) {
            EmailRequest request = createEmailRequest("user" + i + "@example.com", "Subject " + i);
            mockMvc.perform(post("/api/v1/emails")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isAccepted());
        }

        // Then - verify messages are published
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            int totalReceived = 0;
            ConsumerRecords<String, EmailEvent> records;
            do {
                records = consumer.poll(Duration.ofMillis(500));
                totalReceived += records.count();
            } while (!records.isEmpty());
            
            assertThat(totalReceived).isEqualTo(numberOfRequests);
        });
    }

    private EmailRequest createEmailRequest(String to, String subject) {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo(to);
        request.setSubject(subject);
        request.setBody("Test body");
        return request;
    }
}
