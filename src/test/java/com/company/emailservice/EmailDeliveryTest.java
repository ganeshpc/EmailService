package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.config.EmailServiceProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.ServerSetup;
import jakarta.mail.internet.MimeMessage;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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
 * End-to-end delivery against a real Kafka, a real Postgres and GreenMail.
 *
 * <p>Testcontainers starts those brokers for this JVM. Nothing here uses the
 * docker-compose stack. GreenMail is an in-process SMTP server, so the test can
 * read the message that was sent.
 */
@SpringBootTest
class EmailDeliveryTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    /** Port 0 asks the OS for a free port, so the test does not collide with Mailpit. */
    private static final GreenMail GREEN_MAIL =
            new GreenMail(new ServerSetup(0, "127.0.0.1", ServerSetup.PROTOCOL_SMTP));

    /**
     * How many records this JVM has published and expects the listener to commit.
     * The sum of committed offsets starts at 0 on a fresh broker, and each
     * acknowledged record adds one.
     */
    private static int published;

    static {
        KAFKA.start();
        POSTGRES.start();
        GREEN_MAIL.start();
    }

    /**
     * Points Spring at the containers and at GreenMail before the context starts.
     * The listener is up before any test method publishes.
     */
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

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EmailServiceProperties properties;

    @Autowired
    private ObjectMapper objectMapper;

    /**
     * Drops mail from the previous scenario so a count of "exactly one" is about
     * this test only. purge keeps the SMTP port; reset() would restart the server
     * and the app would still be pointed at the old port. The database and the
     * offsets are cumulative on purpose.
     */
    @BeforeEach
    void clearInbox() throws Exception {
        GREEN_MAIL.purgeEmailFromAllMailboxes();
    }

    /**
     * Stops the in-process SMTP server. The containers are stopped by Testcontainers
     * when the JVM exits.
     */
    @AfterAll
    static void stopMail() {
        GREEN_MAIL.stop();
    }

    /**
     * Scenario: one valid full-content event is published to the normal topic.
     * Expected: GreenMail has exactly one message, the sender defaulted, and the
     * status row is SENT. The committed offset has moved, which only happens after
     * that update (see EmailEventProcessor and EmailEventProcessorTest).
     */
    @Test
    void fullContentEventIsSentOnce() throws Exception {
        String eventId = "full-content-1";
        publish(eventId, EmailEventFixtures.fullContent(objectMapper, eventId, "<p>Hello</p>"));

        awaitCommitted();
        assertThat(statusOf(eventId)).isEqualTo("SENT");
        assertThat(reasonOf(eventId)).isNull();
        MimeMessage[] messages = GREEN_MAIL.getReceivedMessages();
        assertThat(messages).hasSize(1);
        assertThat(messages[0].getSubject()).isEqualTo("Subject " + eventId);
        assertThat(messages[0].getFrom()[0].toString()).contains("notification@companyname.com");
    }

    /**
     * Scenario: the same event, same id and same key, is published twice.
     * Expected: the mailbox still holds one message. The second delivery sees the
     * SENT row and does not send again. This is the design's first test.
     */
    @Test
    void duplicateEventSendsOneEmail() throws Exception {
        String eventId = "duplicate-1";
        String json = EmailEventFixtures.fullContent(objectMapper, eventId, "<p>Once</p>");
        publish(eventId, json);
        awaitCommitted();
        publish(eventId, json);
        awaitCommitted();

        assertThat(statusOf(eventId)).isEqualTo("SENT");
        assertThat(GREEN_MAIL.getReceivedMessages()).hasSize(1);
    }

    /**
     * Scenario: the event breaks one validation rule.
     * Expected: GreenMail receives nothing, and the status row is FAILED with a
     * reason that names the rule.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidEvents")
    void invalidEventIsFailedAndSendsNothing(String name, String eventId, String json, String reasonPart)
            throws Exception {
        publish(eventId, json);
        awaitCommitted();

        assertThat(statusOf(eventId)).as(name).isEqualTo("FAILED");
        assertThat(reasonOf(eventId)).as(name).containsIgnoringCase(reasonPart);
        assertThat(GREEN_MAIL.getReceivedMessages()).as(name).isEmpty();
    }

    /**
     * The four rules called out for this slice: missing recipient, both content
     * modes at once, more than 50 recipients in total, and a body over 500 KB.
     */
    static Stream<Arguments> invalidEvents() {
        ObjectMapper mapper = new ObjectMapper();
        return Stream.of(
                Arguments.of(
                        "missing to",
                        "invalid-missing-to",
                        EmailEventFixtures.missingTo(mapper),
                        "to"),
                Arguments.of(
                        "both template and full content",
                        "invalid-both-modes",
                        EmailEventFixtures.bothModes(mapper),
                        "one and only one schema"),
                Arguments.of(
                        "more than 50 recipients",
                        "invalid-too-many-recipients",
                        EmailEventFixtures.tooManyRecipients(mapper),
                        "maximum is 50"),
                Arguments.of(
                        "body over 500 KB",
                        "invalid-body-too-large",
                        EmailEventFixtures.hugeBody(mapper),
                        "bodyHtml"));
    }

    /**
     * Scenario: the HTML body contains a script and an onclick handler.
     * Expected: the delivered HTML still has the visible text, and both the script
     * and the handler are gone.
     */
    @Test
    void scriptAndOnclickAreStripped() throws Exception {
        String eventId = "sanitize-1";
        String html = "<div onclick=\"steal()\"><p>Hello</p><script>alert(1)</script></div>";
        publish(eventId, EmailEventFixtures.fullContent(objectMapper, eventId, html));
        awaitCommitted();

        assertThat(statusOf(eventId)).isEqualTo("SENT");
        assertThat(GREEN_MAIL.getReceivedMessages()).hasSize(1);
        String delivered = EmailEventFixtures.htmlOf(GREEN_MAIL.getReceivedMessages()[0]).toLowerCase();
        assertThat(delivered).contains("hello");
        assertThat(delivered).doesNotContain("onclick");
        assertThat(delivered).doesNotContain("<script");
        assertThat(delivered).doesNotContain("steal");
        assertThat(delivered).doesNotContain("alert");
    }

    /**
     * Publishes with the event id as the key and counts the record toward the
     * offset the listener must commit.
     */
    private void publish(String eventId, String json) throws Exception {
        published++;
        kafkaTemplate.send(properties.topics.normal, eventId, json).get(15, TimeUnit.SECONDS);
    }

    /**
     * Waits until the consumer group has committed every record this test class
     * published. The commit happens only after the status update, so a SENT or
     * FAILED row is already visible when this returns.
     */
    private void awaitCommitted() {
        await().atMost(Duration.ofSeconds(60))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> committedOffsetSum() >= published);
    }

    /**
     * Sums the committed offsets of the service's consumer group. Each acknowledged
     * record increases exactly one partition's offset by one, so the sum equals the
     * number of records committed since the empty topic was created.
     */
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

    /**
     * @return the status column, or null when the row does not exist yet
     */
    private String statusOf(String eventId) {
        return jdbc.query(
                        "SELECT status FROM send_status WHERE event_id = ?",
                        (rs, row) -> rs.getString(1),
                        eventId)
                .stream()
                .findFirst()
                .orElse(null);
    }

    /**
     * @return the failure reason, or null when the column is null or the row is missing
     */
    private String reasonOf(String eventId) {
        // A SQL NULL comes back as a null list element. Stream.findFirst rejects nulls.
        List<String> reasons = jdbc.query(
                "SELECT failure_reason FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1),
                eventId);
        return reasons.isEmpty() ? null : reasons.get(0);
    }

}
