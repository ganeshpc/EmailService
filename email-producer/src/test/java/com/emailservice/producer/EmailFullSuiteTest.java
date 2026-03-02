package com.emailservice.producer;

import com.emailservice.producer.model.EmailBatchRequest;
import com.emailservice.producer.model.EmailRequest;
import com.emailservice.producer.model.EmailSendResponse;
import com.emailservice.producer.service.EmailProducerService;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Full-suite integration tests covering the complete email notification flow.
 * These tests validate the entire system from REST API through Kafka to file output.
 */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3, topics = { "email-notification-events", "email-notification-events-dlq" })
class EmailFullSuiteTest {

    private static final String TOPIC = "email-notification-events";
    private static final int MAX_BATCH_SIZE = 100;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmailProducerService emailProducerService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private Consumer<String, EmailEvent> consumer;
    private ExecutorService executorService;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "full-suite-test-group");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.emailservice.shared.model");
        consumerProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, EmailEvent.class.getName());

        DefaultKafkaConsumerFactory<String, EmailEvent> consumerFactory =
                new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList(TOPIC));
        consumer.poll(Duration.ofMillis(100));

        executorService = Executors.newFixedThreadPool(10);
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
        if (executorService != null) {
            executorService.shutdown();
        }
    }

    // ==================== BASIC FUNCTIONALITY TESTS ====================

    @Test
    @DisplayName("Should process single email through complete flow")
    void shouldProcessSingleEmailThroughCompleteFlow() throws Exception {
        // Given
        EmailRequest request = createValidEmailRequest();

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.eventId").exists())
                .andReturn();

        // Then - Verify message published to Kafka
        String responseBody = result.getResponse().getContentAsString();
        String eventId = objectMapper.readTree(responseBody).path("data").path("eventId").asText();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            assertThat(records).isNotEmpty();

            boolean found = false;
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    found = true;
                    EmailEvent event = record.value();
                    assertThat(event.getEventId()).isEqualTo(eventId);
                    assertThat(event.getFrom()).isEqualTo(request.getFrom());
                    assertThat(event.getTo()).isEqualTo(request.getTo());
                    assertThat(event.getSubject()).isEqualTo(request.getSubject());
                    assertThat(event.getBody()).isEqualTo(request.getBody());
                }
            }
            assertThat(found).isTrue();
        });
    }

    @Test
    @DisplayName("Should process batch emails through complete flow")
    void shouldProcessBatchEmailsThroughCompleteFlow() throws Exception {
        // Given
        int batchSize = 10;
        List<EmailRequest> emails = IntStream.range(0, batchSize)
                .mapToObj(i -> createValidEmailRequest("user" + i + "@example.com", "Subject " + i))
                .collect(Collectors.toList());

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(batchSize))
                .andReturn();

        // Then - Verify all messages published to Kafka
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            int totalReceived = 0;
            ConsumerRecords<String, EmailEvent> records;
            do {
                records = consumer.poll(Duration.ofMillis(200));
                totalReceived += records.count();
            } while (!records.isEmpty());

            assertThat(totalReceived).isEqualTo(batchSize);
        });
    }

    // ==================== LOAD AND PERFORMANCE TESTS ====================

    @Test
    @DisplayName("Should handle high volume concurrent email requests")
    void shouldHandleHighVolumeConcurrentEmailRequests() throws Exception {
        // Given
        int totalRequests = 50;
        CountDownLatch latch = new CountDownLatch(totalRequests);
        List<Future<MvcResult>> futures = new ArrayList<>();

        // When - Send concurrent requests
        for (int i = 0; i < totalRequests; i++) {
            final int index = i;
            Future<MvcResult> future = executorService.submit(() -> {
                try {
                    EmailRequest request = createValidEmailRequest(
                            "user" + index + "@example.com",
                            "Concurrent Subject " + index
                    );
                    return mockMvc.perform(post("/api/v1/emails")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content(objectMapper.writeValueAsString(request)))
                            .andExpect(status().isAccepted())
                            .andReturn();
                } finally {
                    latch.countDown();
                }
            });
            futures.add(future);
        }

        // Wait for all requests to complete
        boolean completed = latch.await(30, TimeUnit.SECONDS);
        assertThat(completed).isTrue();

        // Then - Verify all requests succeeded
        long successCount = futures.stream()
                .filter(f -> {
                    try {
                        return f.get().getResponse().getStatus() == 202;
                    } catch (Exception e) {
                        return false;
                    }
                })
                .count();
        assertThat(successCount).isEqualTo(totalRequests);

        // Verify all messages published to Kafka (use longer timeout for concurrent load)
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500)).untilAsserted(() -> {
            int totalReceived = 0;
            ConsumerRecords<String, EmailEvent> records;
            do {
                records = consumer.poll(Duration.ofMillis(500));
                totalReceived += records.count();
            } while (!records.isEmpty());

            assertThat(totalReceived).isEqualTo(totalRequests);
        });
    }

    @Test
    @DisplayName("Should handle maximum batch size request")
    void shouldHandleMaximumBatchSizeRequest() throws Exception {
        // Given
        List<EmailRequest> emails = IntStream.range(0, MAX_BATCH_SIZE)
                .mapToObj(i -> createValidEmailRequest("user" + i + "@example.com"))
                .collect(Collectors.toList());

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        // When
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(MAX_BATCH_SIZE));

        // Then - Verify all messages published (use longer timeout for large batches)
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500)).untilAsserted(() -> {
            int totalReceived = 0;
            ConsumerRecords<String, EmailEvent> records;
            do {
                records = consumer.poll(Duration.ofMillis(500));
                totalReceived += records.count();
            } while (!records.isEmpty());

            assertThat(totalReceived).isEqualTo(MAX_BATCH_SIZE);
        });
    }

    @Test
    @DisplayName("Should reject batch exceeding maximum size")
    void shouldRejectBatchExceedingMaximumSize() throws Exception {
        // Given
        List<EmailRequest> emails = IntStream.range(0, MAX_BATCH_SIZE + 1)
                .mapToObj(i -> createValidEmailRequest("user" + i + "@example.com"))
                .collect(Collectors.toList());

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        // When & Then
        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));
    }

    // ==================== EDGE CASE TESTS ====================

    @Test
    @DisplayName("Should handle email with all possible fields")
    void shouldHandleEmailWithAllPossibleFields() throws Exception {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setCc("cc@example.com");
        request.setBcc("bcc@example.com");
        request.setBodyType("HTML");
        request.setPriority("HIGH");
        request.setTemplateId("welcome-template");
        request.setTemplateData(Map.of("name", "John", "company", "Acme Inc"));
        request.setAttachments(Map.of("document.pdf", "/path/to/document.pdf"));
        request.setScheduledTime(Instant.parse("2024-12-25T10:00:00Z"));

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        // Then - Verify all fields preserved in Kafka message
        String eventId = extractEventId(result);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getCc()).isEqualTo("cc@example.com");
                    assertThat(event.getBcc()).isEqualTo("bcc@example.com");
                    assertThat(event.getBodyType()).isEqualTo("HTML");
                    assertThat(event.getPriority()).isEqualTo("HIGH");
                    assertThat(event.getTemplateId()).isEqualTo("welcome-template");
                    assertThat(event.getTemplateData()).containsEntry("name", "John");
                    assertThat(event.getAttachments()).containsEntry("document.pdf", "/path/to/document.pdf");
                    assertThat(event.getScheduledTime()).isEqualTo(Instant.parse("2024-12-25T10:00:00Z"));
                }
            }
        });
    }

    @Test
    @DisplayName("Should handle unicode and international characters")
    void shouldHandleUnicodeAndInternationalCharacters() throws Exception {
        // Given
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Hello 世界 🌍 Привет مرحبا שלום");
        request.setBody("Unicode content: ñ, ü, é, 中文, 日本語, العربية, עברית\n" +
                "Emojis: 🎉🚀💻📧\n" +
                "Special: <>&\"'\\t\\n");
        request.setPriority("NORMAL");

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        // Then
        String eventId = extractEventId(result);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getSubject()).contains("世界");
                    assertThat(event.getSubject()).contains("🌍");
                    assertThat(event.getBody()).contains("中文");
                    assertThat(event.getBody()).contains("🎉");
                }
            }
        });
    }

    @Test
    @DisplayName("Should handle very large email body")
    void shouldHandleVeryLargeEmailBody() throws Exception {
        // Given
        EmailRequest request = createValidEmailRequest();
        request.setBody("a".repeat(100000)); // Maximum allowed size

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        // Then
        String eventId = extractEventId(result);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    assertThat(record.value().getBody()).hasSize(100000);
                }
            }
        });
    }

    @Test
    @DisplayName("Should handle empty optional fields correctly")
    void shouldHandleEmptyOptionalFieldsCorrectly() throws Exception {
        // Given - minimal required fields only
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo("recipient@example.com");
        request.setSubject("Minimal Email");
        request.setBody("Body with no optional fields");

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        // Then
        String eventId = extractEventId(result);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    EmailEvent event = record.value();
                    assertThat(event.getCc()).isNull();
                    assertThat(event.getBcc()).isNull();
                    assertThat(event.getTemplateId()).isNull();
                    assertThat(event.getBodyType()).isEqualTo("TEXT"); // Default value
                    assertThat(event.getPriority()).isEqualTo("NORMAL"); // Default value
                }
            }
        });
    }

    // ==================== VALIDATION AND ERROR HANDLING TESTS ====================

    @Test
    @DisplayName("Should reject invalid email formats")
    void shouldRejectInvalidEmailFormats() throws Exception {
        String[] invalidEmails = {
                "not-an-email",
                "@nodomain.com",
                "spaces in@email.com",
                "double@@email.com"
        };

        for (String invalidEmail : invalidEmails) {
            EmailRequest request = createValidEmailRequest();
            request.setTo(invalidEmail);

            mockMvc.perform(post("/api/v1/emails")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.success").value(false));
        }
    }

    @Test
    @DisplayName("Should reject missing required fields")
    void shouldRejectMissingRequiredFields() throws Exception {
        // Test missing 'from'
        EmailRequest request1 = createValidEmailRequest();
        request1.setFrom(null);
        verifyValidationFailure(request1);

        // Test missing 'to'
        EmailRequest request2 = createValidEmailRequest();
        request2.setTo(null);
        verifyValidationFailure(request2);

        // Test missing 'subject'
        EmailRequest request3 = createValidEmailRequest();
        request3.setSubject(null);
        verifyValidationFailure(request3);

        // Test missing 'body'
        EmailRequest request4 = createValidEmailRequest();
        request4.setBody(null);
        verifyValidationFailure(request4);
    }

    @Test
    @DisplayName("Should reject fields exceeding maximum length")
    void shouldRejectFieldsExceedingMaximumLength() throws Exception {
        // Subject exceeding 998 chars
        EmailRequest request1 = createValidEmailRequest();
        request1.setSubject("a".repeat(999));
        verifyValidationFailure(request1);

        // Body exceeding 100KB
        EmailRequest request2 = createValidEmailRequest();
        request2.setBody("a".repeat(100001));
        verifyValidationFailure(request2);
    }

    @Test
    @DisplayName("Should reject malformed JSON")
    void shouldRejectMalformedJson() throws Exception {
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{invalid json}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Should reject request without content type")
    void shouldRejectRequestWithoutContentType() throws Exception {
        EmailRequest request = createValidEmailRequest();

        mockMvc.perform(post("/api/v1/emails")
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isUnsupportedMediaType());
    }

    @Test
    @DisplayName("Should reject empty batch request")
    void shouldRejectEmptyBatchRequest() throws Exception {
        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(Collections.emptyList());

        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));
    }

    @Test
    @DisplayName("Should reject batch with invalid email in list")
    void shouldRejectBatchWithInvalidEmailInList() throws Exception {
        List<EmailRequest> emails = Arrays.asList(
                createValidEmailRequest("valid@example.com"),
                createValidEmailRequest("invalid-email"),
                createValidEmailRequest("another@example.com")
        );

        EmailBatchRequest batchRequest = new EmailBatchRequest();
        batchRequest.setEmails(emails);

        mockMvc.perform(post("/api/v1/emails/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(batchRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));
    }

    // ==================== HEALTH AND MONITORING TESTS ====================

    @Test
    @DisplayName("Should return health check status")
    void shouldReturnHealthCheckStatus() throws Exception {
        mockMvc.perform(get("/api/v1/emails/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.timestamp").exists());
    }

    @Test
    @DisplayName("Should expose actuator health endpoint")
    void shouldExposeActuatorHealthEndpoint() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk());
    }

    // ==================== IDEMPOTENCY AND RELIABILITY TESTS ====================

    @Test
    @DisplayName("Should generate unique event IDs for each request")
    void shouldGenerateUniqueEventIdsForEachRequest() throws Exception {
        // Given
        int requestCount = 10;
        Set<String> eventIds = ConcurrentHashMap.newKeySet();

        // When
        for (int i = 0; i < requestCount; i++) {
            MvcResult result = mockMvc.perform(post("/api/v1/emails")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(createValidEmailRequest())))
                    .andExpect(status().isAccepted())
                    .andReturn();

            String eventId = extractEventId(result);
            eventIds.add(eventId);
        }

        // Then - All event IDs should be unique
        assertThat(eventIds).hasSize(requestCount);
    }

    @Test
    @DisplayName("Should preserve event ID as Kafka message key")
    void shouldPreserveEventIdAsKafkaMessageKey() throws Exception {
        // Given
        EmailRequest request = createValidEmailRequest();

        // When
        MvcResult result = mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andReturn();

        String eventId = extractEventId(result);

        // Then
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            ConsumerRecords<String, EmailEvent> records = consumer.poll(Duration.ofMillis(100));
            boolean found = false;
            for (var record : records) {
                if (record.key().equals(eventId)) {
                    found = true;
                    assertThat(record.value().getEventId()).isEqualTo(eventId);
                }
            }
            assertThat(found).isTrue();
        });
    }

    // ==================== HELPER METHODS ====================

    private EmailRequest createValidEmailRequest() {
        return createValidEmailRequest("recipient@example.com", "Test Subject");
    }

    private EmailRequest createValidEmailRequest(String to) {
        return createValidEmailRequest(to, "Test Subject");
    }

    private EmailRequest createValidEmailRequest(String to, String subject) {
        EmailRequest request = new EmailRequest();
        request.setFrom("sender@example.com");
        request.setTo(to);
        request.setSubject(subject);
        request.setBody("Test email body content");
        request.setPriority("NORMAL");
        return request;
    }

    private String extractEventId(MvcResult result) throws Exception {
        String responseBody = result.getResponse().getContentAsString();
        return objectMapper.readTree(responseBody).path("data").path("eventId").asText();
    }

    private void verifyValidationFailure(EmailRequest request) throws Exception {
        mockMvc.perform(post("/api/v1/emails")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false));
    }
}
