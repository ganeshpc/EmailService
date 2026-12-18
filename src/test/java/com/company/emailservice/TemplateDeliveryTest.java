package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.failure.FailureHeaders;
import com.company.emailservice.template.TemplateDraft;
import com.company.emailservice.template.TemplateRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.ServerSetup;
import jakarta.mail.internet.MimeMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Template-mode delivery against Kafka, Postgres and GreenMail.
 *
 * <p>The template is registered through the repository, then an event is
 * published. Rendering happens in the consumer, after the dedupe claim.
 */
@SpringBootTest
class TemplateDeliveryTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    private static final GreenMail GREEN_MAIL =
            new GreenMail(new ServerSetup(0, "127.0.0.1", ServerSetup.PROTOCOL_SMTP));

    /** Records this class has published. The committed-offset sum must catch up. */
    private static int published;

    static {
        KAFKA.start();
        POSTGRES.start();
        GREEN_MAIL.start();
    }

    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("email-service.smtp.host", () -> "127.0.0.1");
        registry.add("email-service.smtp.port", () -> Integer.toString(GREEN_MAIL.getSmtp().getPort()));
        registry.add("email-service.smtp.transport", () -> "SMTP");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
    }

    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private EmailServiceProperties properties;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private TemplateRepository repository;

    /**
     * One order-shipped version, and an empty mailbox. Version 1 every test.
     */
    @BeforeEach
    void registerOrderShipped() throws Exception {
        GREEN_MAIL.purgeEmailFromAllMailboxes();
        jdbc.update("DELETE FROM template_version");
        jdbc.update("DELETE FROM template_owner");
        repository.register("order-service", "order-shipped", new TemplateDraft(
                "Order {{orderNumber}}",
                "<p>Hi {{name}}</p>{{{note}}}",
                null,
                java.util.List.of("orderNumber", "name", "note")));
    }

    @AfterAll
    static void stopMail() {
        GREEN_MAIL.stop();
    }

    /**
     * Scenario: a template event is published twice, with {@code <b>} in a value
     * and a script in a triple-brace value.
     * Expected: one email. The subject is rendered. {@code <b>} is escaped.
     * The script is gone. The row is SENT.
     */
    @Test
    void templateEventIsRenderedOnceAndEscaped() throws Exception {
        String eventId = "tpl-ok";
        String json = event(eventId, "order-service", "order-shipped", 1, Map.of(
                "orderNumber", "1042",
                "name", "<b>Ganesh</b>",
                "note", "<script>alert(1)</script>"));
        publish(eventId, json);
        awaitCommitted();
        publish(eventId, json);
        awaitCommitted();

        assertThat(statusOf(eventId)).isEqualTo("SENT");
        assertThat(reasonOf(eventId)).isNull();
        MimeMessage[] messages = GREEN_MAIL.getReceivedMessages();
        assertThat(messages).hasSize(1);
        assertThat(messages[0].getSubject()).isEqualTo("Order 1042");
        String html = EmailEventFixtures.htmlOf(messages[0]);
        assertThat(html).contains("&lt;b&gt;").contains("Ganesh");
        assertThat(html).doesNotContain("<b>").doesNotContain("<script").doesNotContain("alert");
    }

    /**
     * Scenario: the event omits a required variable.
     * Expected: FAILED, the reason names it, the dead letter topic has the event,
     * and no mail is sent.
     */
    @Test
    void missingVariableIsFailedAndDeadLettered() throws Exception {
        String eventId = "tpl-missing";
        publish(eventId, event(eventId, "order-service", "order-shipped", 1, Map.of(
                "orderNumber", "1042",
                "note", "hi")));
        awaitCommitted();

        assertThat(statusOf(eventId)).isEqualTo("FAILED");
        assertThat(reasonOf(eventId)).contains("missing required variables: name");
        assertThat(GREEN_MAIL.getReceivedMessages()).isEmpty();
        ConsumerRecord<String, String> dead = KafkaRecords.await(
                KAFKA.getBootstrapServers(),
                properties.getTopics().getDlt(),
                record -> eventId.equals(record.key()),
                Duration.ofSeconds(30));
        assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("TEMPLATE");
        assertThat(header(dead, FailureHeaders.BUCKET)).isEqualTo("PERMANENT");
    }

    /**
     * Scenario: unknown template, unknown version, or another service's template.
     * Expected: each is permanent, and nothing is mailed.
     */
    @Test
    void unknownOrForeignTemplateIsPermanent() throws Exception {
        publishAndFail("tpl-unknown", "order-service", "no-such-template", 1, "unknown template");
        publishAndFail("tpl-version", "order-service", "order-shipped", 9, "unknown template");
        publishAndFail("tpl-other", "billing-service", "order-shipped", 1, "another service");
        assertThat(GREEN_MAIL.getReceivedMessages()).isEmpty();
    }

    private void publishAndFail(String eventId, String service, String templateId, int version, String reason)
            throws Exception {
        publish(eventId, event(eventId, service, templateId, version, Map.of(
                "orderNumber", "1042", "name", "Ganesh", "note", "hi")));
        awaitCommitted();
        assertThat(statusOf(eventId)).isEqualTo("FAILED");
        assertThat(reasonOf(eventId)).contains(reason);
    }

    private String event(String eventId, String service, String templateId, int version, Map<String, Object> data)
            throws Exception {
        ObjectNode node = objectMapper.createObjectNode();
        node.put("eventId", eventId);
        node.put("sourceService", service);
        node.put("schemaVersion", 1);
        node.putArray("to").add("ganesh@example.com");
        node.put("templateId", templateId);
        node.put("templateVersion", version);
        node.set("data", objectMapper.valueToTree(data));
        return objectMapper.writeValueAsString(node);
    }

    private void publish(String eventId, String json) throws Exception {
        published++;
        kafkaTemplate.send(properties.topics.normal, eventId, json).get(15, TimeUnit.SECONDS);
    }

    private void awaitCommitted() {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200))
                .until(() -> committedOffsetSum() >= published);
    }

    private long committedOffsetSum() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets("email-service-normal")
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            long sum = 0L;
            for (OffsetAndMetadata metadata : offsets.values()) {
                if (metadata != null) {
                    sum += metadata.offset();
                }
            }
            return sum;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return 0L;
        } catch (Exception ex) {
            return 0L;
        }
    }

    private String statusOf(String eventId) {
        return jdbc.query(
                        "SELECT status FROM send_status WHERE event_id = ?",
                        (rs, row) -> rs.getString(1), eventId)
                .stream().findFirst().orElse(null);
    }

    private String reasonOf(String eventId) {
        java.util.List<String> reasons = jdbc.query(
                "SELECT failure_reason FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1), eventId);
        return reasons.isEmpty() ? null : reasons.get(0);
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
