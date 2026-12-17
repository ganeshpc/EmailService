package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.FairnessSettings;
import com.company.emailservice.config.RetrySettings;
import com.company.emailservice.failure.FailureHeaders;
import com.company.emailservice.observe.EventSignals;
import com.company.emailservice.send.ServiceFairness;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.LoggerFactory;
import com.company.emailservice.smtp.ScriptedSmtpServer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
 * Failure actions against a real Kafka, Postgres, and a scripted SMTP server.
 *
 * <p>Delays are short and jitter is off, so a three-step retry finishes in about
 * a second. The compose stack is not used. The consumer group is not the one
 * {@link EmailDeliveryTest} uses, and the broker is a separate container.
 */
@SpringBootTest
class FailureHandlingTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2")).withStartupTimeout(Duration.ofMinutes(3));

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine")).withStartupTimeout(Duration.ofMinutes(3));

    private static final ScriptedSmtpServer SMTP = ScriptedSmtpServer.start();

    private static final String GROUP = "email-failure-test";

    static {
        KAFKA.start();
        POSTGRES.start();
    }

    /**
     * Points the app at the containers and at short retry delays.
     */
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP);
        registry.add("email-service.consumer-group-prefix", () -> GROUP);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("email-service.smtp.host", () -> "127.0.0.1");
        registry.add("email-service.smtp.port", () -> Integer.toString(SMTP.port()));
        registry.add("email-service.smtp.transport", () -> "SMTP");
        registry.add("email-service.smtp.connect-timeout", () -> "1s");
        registry.add("email-service.smtp.read-timeout", () -> "2s");
        registry.add("email-service.smtp.pool-claim-timeout", () -> "2s");
        registry.add("email-service.retry.delay-30s", () -> "200ms");
        registry.add("email-service.retry.delay-5m", () -> "200ms");
        registry.add("email-service.retry.delay-1h", () -> "200ms");
        registry.add("email-service.retry.jitter-ratio", () -> "0");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
        registry.add("email-service.retry.max-unknown-attempts", () -> "3");
    }

    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private EmailServiceProperties properties;
    @Autowired private RetrySettings retrySettings;
    @Autowired private ServiceFairness fairness;
    @Autowired private FairnessSettings fairnessSettings;
    @Autowired private MeterRegistry meters;

    /** Drops mail and reply scripts left by the previous scenario. */
    @BeforeEach
    void resetSmtp() {
        SMTP.reset();
        retrySettings.setDelay30s(Duration.ofMillis(200));
        fairnessSettings.setWindow(Duration.ofMinutes(1));
        fairnessSettings.setDefaultShare(0.5);
        fairness.clear();
        retrySettings.setMaxUnknownAttempts(3);
    }

    /** Stops the in-process SMTP server. The containers stop when the JVM exits. */
    @AfterAll
    static void stopSmtp() {
        SMTP.close();
    }

    /**
     * Scenario: one SMTP failure from the classification table.
     * Expected: 4xx and a dropped connection are published to the 30-second retry
     * topic and, once the server recovers, end SENT with one email. 5xx, a rejected
     * recipient, and a bad event go straight to the dead letter topic and FAILED.
     */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"smtp-451", "connection", "smtp-550", "rejected", "bad-format"})
    void classificationEndsInTheRightAction(String name) throws Exception {
        String eventId = "class-" + name;
        if ("smtp-451".equals(name)) {
            SMTP.failDataNext(451, "4.7.0 try again later");
        } else if ("connection".equals(name)) {
            // The pool keeps a live socket. Closing only the next accept lets this
            // send reuse that socket and succeed. Kill current sessions and refuse
            // new ones until the failure has been published to the retry topic.
            retrySettings.setDelay30s(Duration.ofSeconds(5));
            SMTP.dropAll(true);
        } else if ("smtp-550".equals(name)) {
            SMTP.failDataAlways(550, "5.7.1 policy rejection");
        } else if ("rejected".equals(name)) {
            SMTP.rejectRecipientAlways(550, "5.1.1 recipient rejected");
        }

        if ("bad-format".equals(name)) {
            publish(eventId, missingTo(eventId));
        } else {
            publish(eventId, event(eventId, "normal"));
        }

        if ("smtp-451".equals(name) || "connection".equals(name)) {
            ConsumerRecord<String, String> retry = awaitKey(properties.getTopics().getRetry30s(), eventId);
            assertThat(header(retry, FailureHeaders.BUCKET)).isEqualTo("TEMPORARY");
            assertThat(header(retry, FailureHeaders.ATTEMPT)).isEqualTo("1");
            assertThat(header(retry, FailureHeaders.ORIGINAL_TOPIC)).isEqualTo(properties.getTopics().getNormal());
            if ("smtp-451".equals(name)) {
                assertThat(header(retry, FailureHeaders.KIND)).isEqualTo("SMTP_4XX");
                assertThat(header(retry, FailureHeaders.SMTP_REPLY)).isEqualTo("451");
            } else {
                assertThat(header(retry, FailureHeaders.KIND)).isEqualTo("CONNECTION");
                SMTP.dropAll(false);
            }
            awaitStatus(eventId, "SENT");
            assertThat(SMTP.messages()).anyMatch(body -> body.contains("Subject " + eventId));
            assertThat(KafkaRecords.containsKey(KAFKA.getBootstrapServers(), properties.getTopics().getDlt(), eventId, Duration.ofSeconds(1)))
                    .isFalse();
        } else {
            ConsumerRecord<String, String> dead = awaitKey(properties.getTopics().getDlt(), eventId);
            assertThat(header(dead, FailureHeaders.BUCKET)).isEqualTo("PERMANENT");
            assertThat(header(dead, FailureHeaders.ORIGINAL_TOPIC)).isEqualTo(properties.getTopics().getNormal());
            assertThat(header(dead, FailureHeaders.DEAD_LETTERED_AT)).isNotBlank();
            assertThat(header(dead, FailureHeaders.ATTEMPT)).isEqualTo("0");
            if ("smtp-550".equals(name)) {
                assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("SMTP_5XX");
                assertThat(header(dead, FailureHeaders.SMTP_REPLY)).isEqualTo("550");
            } else if ("rejected".equals(name)) {
                assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("REJECTED_RECIPIENT");
            } else {
                assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("VALIDATION");
                assertThat(header(dead, FailureHeaders.REASON)).containsIgnoringCase("to");
            }
            awaitStatus(eventId, "FAILED");
            assertThat(SMTP.messages()).noneMatch(body -> body.contains(eventId));
            assertThat(KafkaRecords.containsKey(
                    KAFKA.getBootstrapServers(), properties.getTopics().getRetry30s(), eventId, Duration.ofSeconds(1)))
                    .isFalse();
        }
    }

    /**
     * Scenario: an unclassified SMTP reply, with the unknown cap set to one retry.
     * Expected: one visit to the 30-second topic, then the dead letter topic and FAILED.
     */
    @Test
    void unknownFailureRetriesThenDeadLetters() throws Exception {
        retrySettings.setMaxUnknownAttempts(1);
        String eventId = "unknown-1";
        SMTP.failDataAlways(999, "9.9.9 unclassified");
        publish(eventId, event(eventId, "normal"));

        ConsumerRecord<String, String> retry = awaitKey(properties.getTopics().getRetry30s(), eventId);
        assertThat(header(retry, FailureHeaders.BUCKET)).isEqualTo("UNKNOWN");
        ConsumerRecord<String, String> dead = awaitKey(properties.getTopics().getDlt(), eventId);
        assertThat(header(dead, FailureHeaders.BUCKET)).isEqualTo("UNKNOWN");
        assertThat(header(dead, FailureHeaders.ATTEMPT)).isEqualTo("1");
        awaitStatus(eventId, "FAILED");
        assertThat(SMTP.messages()).noneMatch(body -> body.contains(eventId));
    }

    /**
     * Scenario: the server keeps answering 451 through all three delays.
     * Expected: the dead letter topic has the event, attempt 3, and the row is FAILED.
     * No email was accepted.
     */
    @Test
    void exhaustingThreeRetriesDeadLetters() throws Exception {
        String eventId = "exhaust-1";
        SMTP.failDataAlways(451, "4.7.0 try again later");
        publish(eventId, event(eventId, "normal"));

        ConsumerRecord<String, String> dead = awaitKey(properties.getTopics().getDlt(), eventId);
        assertThat(header(dead, FailureHeaders.BUCKET)).isEqualTo("TEMPORARY");
        assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("SMTP_4XX");
        assertThat(header(dead, FailureHeaders.SMTP_REPLY)).isEqualTo("451");
        assertThat(header(dead, FailureHeaders.ATTEMPT)).isEqualTo("3");
        assertThat(header(dead, FailureHeaders.ORIGINAL_TOPIC)).isEqualTo(properties.getTopics().getNormal());
        assertThat(header(dead, FailureHeaders.REASON)).contains("451");
        assertThat(header(dead, FailureHeaders.DEAD_LETTERED_AT)).isNotBlank();
        awaitStatus(eventId, "FAILED");
        assertThat(SMTP.messages()).noneMatch(body -> body.contains(eventId));
    }

    /**
     * Scenario: a temporary failure followed by the server accepting the message.
     * Expected: the event is on the 30-second topic, comes back, and is sent once.
     * The row ends SENT.
     */
    @Test
    void temporaryFailureThenRecoverySendsOnce() throws Exception {
        String eventId = "recover-1";
        SMTP.failDataNext(451, "4.7.0 try again later");
        publish(eventId, event(eventId, "normal"));

        ConsumerRecord<String, String> retry = awaitKey(properties.getTopics().getRetry30s(), eventId);
        assertThat(header(retry, FailureHeaders.DUE_AT)).isNotBlank();
        assertThat(retry.value()).contains(eventId);
        awaitStatus(eventId, "SENT");
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject " + eventId))).hasSize(1);
    }

    /**
     * Scenario: a high-priority event is published to {@code email.events.high}.
     * Expected: the high consumer sends it once.
     */
    @Test
    void highEventIsConsumedFromTheHighTopicAndSent() throws Exception {
        String eventId = "high-ok";
        kafkaTemplate.send(properties.getTopics().getHigh(), eventId, event(eventId, "high")).get(15, TimeUnit.SECONDS);

        awaitStatus(eventId, "SENT");
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject " + eventId))).hasSize(1);
        assertThat(KafkaRecords.containsKey(
                KAFKA.getBootstrapServers(), properties.getTopics().getRetry30s(), eventId, Duration.ofMillis(400)))
                .isFalse();
    }

    /**
     * Scenario: a high-priority event fails once, then the server accepts it.
     * Expected: the retry comes back on {@code email.events.high} with attempt 1,
     * and the mail is sent once. The row ends SENT.
     */
    @Test
    void retriedHighEventReturnsToTheHighTopicAndIsSentOnce() throws Exception {
        String eventId = "high-1";
        SMTP.failDataNext(451, "4.7.0 try again later");
        kafkaTemplate.send(properties.getTopics().getHigh(), eventId, event(eventId, "high")).get(15, TimeUnit.SECONDS);

        ConsumerRecord<String, String> returned = KafkaRecords.await(
                KAFKA.getBootstrapServers(),
                properties.getTopics().getHigh(),
                record -> eventId.equals(record.key()) && "1".equals(header(record, FailureHeaders.ATTEMPT)),
                Duration.ofSeconds(30));
        assertThat(returned.value()).contains("\"priority\":\"high\"");
        awaitStatus(eventId, "SENT");
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject " + eventId))).hasSize(1);
    }

    /**
     * Scenario: quiet-service has sent, so the window is contended. The share is
     * set to 1 percent for this test so a handful of events pass the real
     * one-minute capacity (12 per second times 60). bulk-service then sends past
     * that share.
     * Expected: the overflow is deferred (header, log line, row PENDING, not a
     * failure). quiet-service's next event is sent while that row is still PENDING.
     * The deferred events are sent once the delay elapses.
     */
    @Test
    void aServiceOverItsShareIsDeferredWhileAnotherServiceKeepsSending() throws Exception {
        fairnessSettings.setDefaultShare(0.01);
        fairness.clear();
        retrySettings.setDelay30s(Duration.ofSeconds(5));
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(EventSignals.class)).addAppender(logs);
        double failuresBefore = failureCount();
        try {
            publish("quiet-1", eventFor("quiet-1", "quiet-service", "normal"));
            awaitStatus("quiet-1", "SENT");
            for (int i = 1; i <= 12; i++) {
                publish("bulk-" + i, eventFor("bulk-" + i, "bulk-service", "normal"));
            }
            ConsumerRecord<String, String> deferred = KafkaRecords.await(
                    KAFKA.getBootstrapServers(),
                    properties.getTopics().getRetry30s(),
                    record -> record.key() != null
                            && record.key().startsWith("bulk-")
                            && "fairness".equals(header(record, FailureHeaders.DEFERRAL)),
                    Duration.ofSeconds(15));
            assertThat(header(deferred, FailureHeaders.ATTEMPT)).isNull();
            assertThat(header(deferred, FailureHeaders.DUE_AT)).isNotBlank();
            assertThat(statusOf(deferred.key())).isEqualTo("PENDING");
            assertThat(logs.list).anyMatch(event -> "deferred".equals(event.getMessage()));
            assertThat(failureCount()).isEqualTo(failuresBefore);

            long started = System.nanoTime();
            publish("quiet-2", eventFor("quiet-2", "quiet-service", "normal"));
            awaitStatus("quiet-2", "SENT");
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertThat(elapsedMs).isLessThan(2_000);
            assertThat(statusOf(deferred.key())).isEqualTo("PENDING");

            // Deferral is proven. bulk-service would stay over a 1 percent share until
            // the one-minute window rolls over, which may be longer than this test
            // waits. Lifting the share stands in for "the window now has room": the
            // deferred events come back from the retry topic and are each sent once.
            fairnessSettings.setDefaultShare(1.0);
            for (int i = 1; i <= 12; i++) {
                String id = "bulk-" + i;
                awaitStatus(id, "SENT");
                assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject " + id))).hasSize(1);
            }
        } finally {
            ((Logger) LoggerFactory.getLogger(EventSignals.class)).detachAppender(logs);
            retrySettings.setDelay30s(Duration.ofMillis(200));
        }
    }

    /**
     * Scenario: two services each send two events, under a half share of a
     * one-second capacity of 12.
     * Expected: nothing is deferred. All four are sent.
     */
    @Test
    void underTheShareNothingIsDeferred() throws Exception {
        fairness.clear();
        publish("under-a1", eventFor("under-a1", "alpha-service", "normal"));
        publish("under-a2", eventFor("under-a2", "alpha-service", "normal"));
        publish("under-b1", eventFor("under-b1", "beta-service", "normal"));
        publish("under-b2", eventFor("under-b2", "beta-service", "normal"));
        for (String id : List.of("under-a1", "under-a2", "under-b1", "under-b2")) {
            awaitStatus(id, "SENT");
            assertThat(KafkaRecords.containsKey(
                    KAFKA.getBootstrapServers(), properties.getTopics().getRetry30s(), id, Duration.ofMillis(300)))
                    .isFalse();
        }
    }

    /**
     * Scenario: one event is waiting out a 5-second retry delay. A second event is
     * published to the main topic.
     * Expected: the second email is accepted well before the first delay ends.
     * The retry consumer must not sleep in a way that stalls the main listener.
     */
    @Test
    void retryWaitDoesNotBlockTheMainTopic() throws Exception {
        retrySettings.setDelay30s(Duration.ofSeconds(5));
        String waiting = "wait-1";
        String prompt = "prompt-1";
        SMTP.failDataNext(451, "4.7.0 try again later");
        publish(waiting, event(waiting, "normal"));
        awaitKey(properties.getTopics().getRetry30s(), waiting);

        long started = System.nanoTime();
        publish(prompt, event(prompt, "normal"));
        awaitStatus(prompt, "SENT");
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

        assertThat(elapsedMs).isLessThan(3_000);
        assertThat(SMTP.messages()).noneMatch(body -> body.contains("Subject " + waiting));
        assertThat(SMTP.messages()).anyMatch(body -> body.contains("Subject " + prompt));
        awaitStatus(waiting, "SENT");
    }

    /**
     * Scenario: the payload is not JSON and the key is null, so there is no id to store.
     * Expected: a dead letter record, no status row, and the normal-topic offset committed.
     */
    @Test
    void eventWithNoUsableIdIsDeadLetteredWithoutARow() throws Exception {
        long beforeRows = jdbc.queryForObject("SELECT count(*) FROM send_status", Long.class);
        long beforeOffset = normalCommitted();
        kafkaTemplate.send(properties.getTopics().getNormal(), null, "not-json").get(15, TimeUnit.SECONDS);

        ConsumerRecord<String, String> dead = KafkaRecords.await(
                KAFKA.getBootstrapServers(),
                properties.getTopics().getDlt(),
                record -> "not-json".equals(record.value()),
                Duration.ofSeconds(20));
        assertThat(dead.key()).isNull();
        assertThat(header(dead, FailureHeaders.BUCKET)).isEqualTo("PERMANENT");
        assertThat(header(dead, FailureHeaders.KIND)).isEqualTo("VALIDATION");
        await().atMost(Duration.ofSeconds(20)).until(() -> normalCommitted() > beforeOffset);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM send_status", Long.class)).isEqualTo(beforeRows);
    }

    /**
     * Scenario: the server reads the whole DATA and answers 451 the first time,
     * then 250 on the retry.
     * Expected: both received payloads carry the same Message-ID, and that value
     * is the one stored on the row. The first reply is the ambiguous case: the
     * message may already have been accepted even though the client saw a failure.
     */
    @Test
    void ambiguousSmtpFailureRetriesWithTheSameMessageId() throws Exception {
        String eventId = "ambiguous-msgid";
        SMTP.failDataNext(451, "4.3.0 ambiguous after data");
        publish(eventId, event(eventId, "normal"));

        awaitStatus(eventId, "SENT");
        List<String> payloads = payloadsFor(eventId);
        assertThat(payloads).hasSize(2);
        List<String> first = messageIdHeaders(payloads.get(0));
        List<String> second = messageIdHeaders(payloads.get(1));
        assertThat(first).hasSize(1);
        assertThat(second).containsExactlyElementsOf(first);
        assertThat(messageIdOf(eventId)).isEqualTo(first.get(0));
        assertThat(first.get(0)).matches(MESSAGE_ID_SHAPE);
    }

    /**
     * Scenario: a PENDING row already holds a Message-ID, and the event is delivered again.
     * Expected: the mail is sent with that stored id, and the column is not replaced.
     */
    @Test
    void resumedPendingRowSendsTheStoredMessageId() throws Exception {
        String eventId = "resume-stored-id";
        String stored = "<aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee@companyname.com>";
        insertPending(eventId, stored);
        publish(eventId, event(eventId, "normal"));

        awaitStatus(eventId, "SENT");
        assertThat(messageIdOf(eventId)).isEqualTo(stored);
        assertThat(payloadsFor(eventId)).hasSize(1);
        assertThat(messageIdHeaders(payloadsFor(eventId).get(0))).containsExactly(stored);
    }

    /**
     * Scenario: a PENDING row from before the message_id column was filled (NULL).
     * Expected: the resume assigns one id, stores it, and the sent message uses that id.
     */
    @Test
    void legacyPendingRowIsAssignedOneMessageId() throws Exception {
        String eventId = "resume-legacy-null";
        insertPending(eventId, null);
        publish(eventId, event(eventId, "normal"));

        awaitStatus(eventId, "SENT");
        String stored = messageIdOf(eventId);
        assertThat(stored).matches(MESSAGE_ID_SHAPE);
        assertThat(payloadsFor(eventId)).hasSize(1);
        assertThat(messageIdHeaders(payloadsFor(eventId).get(0))).containsExactly(stored);
    }

    private static final String MESSAGE_ID_SHAPE =
            "<[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}@companyname\\.com>";

    /** DATA bodies whose subject names this event, in arrival order. */
    private static List<String> payloadsFor(String eventId) {
        return SMTP.dataPayloads().stream().filter(body -> body.contains("Subject " + eventId)).toList();
    }

    /** Message-ID header values in one raw DATA body. A missing header is an empty list. */
    private static List<String> messageIdHeaders(String data) {
        List<String> ids = new ArrayList<>();
        for (String line : data.split("\n", -1)) {
            if (line.regionMatches(true, 0, "Message-ID:", 0, "Message-ID:".length())) {
                ids.add(line.substring("Message-ID:".length()).trim());
            }
        }
        return ids;
    }

    /** A PENDING row the next delivery should resume. {@code messageId} null is a legacy row. */
    private void insertPending(String eventId, String messageId) {
        jdbc.update(
                """
                INSERT INTO send_status
                    (event_id, source_service, correlation_id, status, message_id, created_at, updated_at)
                VALUES (?, 'order-service', NULL, 'PENDING', ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,
                eventId, messageId);
    }

    /** The stored Message-ID, or null when the column is null. */
    private String messageIdOf(String eventId) {
        List<String> ids = jdbc.query(
                "SELECT message_id FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1),
                eventId);
        return ids.isEmpty() ? null : ids.get(0);
    }

    private void publish(String eventId, String json) throws Exception {
        kafkaTemplate.send(properties.getTopics().getNormal(), eventId, json).get(15, TimeUnit.SECONDS);
    }

    private ConsumerRecord<String, String> awaitKey(String topic, String key) {
        return KafkaRecords.await(
                KAFKA.getBootstrapServers(), topic, record -> key.equals(record.key()), Duration.ofSeconds(30));
    }

    private void awaitStatus(String eventId, String status) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).until(
                () -> status.equals(statusOf(eventId)));
    }

    private String statusOf(String eventId) {
        var rows = jdbc.query(
                "SELECT status FROM send_status WHERE event_id = ?", (rs, row) -> rs.getString(1), eventId);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private long normalCommitted() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(GROUP + "-normal")
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            long sum = 0L;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                if (entry.getValue() != null && properties.getTopics().getNormal().equals(entry.getKey().topic())) {
                    sum += entry.getValue().offset();
                }
            }
            return sum;
        } catch (Exception ex) {
            return 0L;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return FailureHeaders.read(record.headers(), name);
    }

    private double failureCount() {
        return meters.find("email.failure").counters().stream().mapToDouble(Counter::count).sum();
    }

    private static String event(String eventId, String priority) {
        return eventFor(eventId, "order-service", priority);
    }

    private static String eventFor(String eventId, String sourceService, String priority) {
        return """
                {"eventId":"%s","sourceService":"%s","schemaVersion":1,"priority":"%s","to":["ganesh@example.com"],"subject":"Subject %s","bodyHtml":"<p>Hello</p>"}
                """.formatted(eventId, sourceService, priority, eventId);
    }

    private static String missingTo(String eventId) {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"subject":"Subject %s","bodyHtml":"<p>Hello</p>"}
                """.formatted(eventId, eventId);
    }
}
