package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.send.ProtectedSend;
import com.company.emailservice.smtp.ScriptedSmtpServer;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Rate limit, bulkhead and circuit breaker against a real broker and a scripted SMTP server.
 * Breaker timings are short. The pool is 2 while four consumer threads read the topic.
 */
@SpringBootTest
class ProtectionTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2")).withStartupTimeout(Duration.ofMinutes(3));
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine")).withStartupTimeout(Duration.ofMinutes(3));
    private static final ScriptedSmtpServer SMTP = ScriptedSmtpServer.start();

    static {
        KAFKA.start();
        POSTGRES.start();
    }

    /** Short breaker window, two SMTP connections, four listener threads. */
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("email-service.consumer-group-prefix", () -> "email-protection-test");
        registry.add("email-service.smtp.host", () -> "127.0.0.1");
        registry.add("email-service.smtp.port", () -> Integer.toString(SMTP.port()));
        registry.add("email-service.smtp.transport", () -> "SMTP");
        registry.add("email-service.smtp.connect-timeout", () -> "2s");
        registry.add("email-service.smtp.read-timeout", () -> "5s");
        registry.add("email-service.capacity.connections", () -> "2");
        registry.add("email-service.protection.listener-concurrency", () -> "4");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "3");
        registry.add("email-service.protection.sliding-window-size", () -> "10");
        registry.add("email-service.protection.failure-rate-threshold", () -> "50");
        registry.add("email-service.protection.open-wait", () -> "12s");
        registry.add("spring.kafka.consumer.max-poll-records", () -> "1");
        registry.add("email-service.protection.permit-timeout", () -> "2s");
        registry.add("email-service.retry.delay-30s", () -> "30s");
        registry.add("email-service.retry.delay-5m", () -> "30s");
        registry.add("email-service.retry.delay-1h", () -> "30s");
        registry.add("email-service.retry.jitter-ratio", () -> "0");
    }

    @Autowired private KafkaTemplate<String, String> kafka;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private EmailServiceProperties properties;
    @Autowired private ProtectedSend protectedSend;
    @Autowired private KafkaListenerEndpointRegistry registry;

    /** Clears SMTP scripts and puts the breaker and the limiter back to a quiet baseline. */
    @BeforeEach
    void reset() {
        SMTP.reset();
        protectedSend.circuitBreaker().reset();
        protectedSend.rateLimiter().changeLimitForPeriod(1_000);
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofSeconds(2));
        for (String id : List.of("email-normal", "email-high")) {
            MessageListenerContainer container = registry.getListenerContainer(id);
            if (container != null && container.isPauseRequested()) {
                container.resume();
            }
        }
    }

    @AfterAll
    static void stopSmtp() {
        SMTP.close();
    }

    /**
     * Scenario: the three listeners are running.
     * Expected: group ids are the prefix plus -normal, -high and -retry, and they differ.
     */
    @Test
    void listenerGroupsAreSeparate() {
        assertThat(registry.getListenerContainer("email-normal").getGroupId()).isEqualTo("email-protection-test-normal");
        assertThat(registry.getListenerContainer("email-high").getGroupId()).isEqualTo("email-protection-test-high");
        assertThat(registry.getListenerContainer("email-retry").getGroupId()).isEqualTo("email-protection-test-retry");
    }

    /**
     * Scenario: every send gets a generic 550. Then, after a reset, many recipients are rejected.
     * Expected: the 550s open the breaker. Rejected recipients do not.
     */
    @Test
    void serverWide5xxOpensTheBreakerAndARejectedRecipientDoesNot() throws Exception {
        SMTP.failDataAlways(550, "5.7.1 policy rejection");
        for (int i = 0; i < 4; i++) {
            publish("five-" + i);
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> protectedSend.circuitBreaker().getState() == CircuitBreaker.State.OPEN);

        protectedSend.circuitBreaker().reset();
        registry.getListenerContainer("email-normal").resume();
        SMTP.reset();
        SMTP.rejectRecipientAlways(550, "5.1.1 recipient rejected");
        for (int i = 0; i < 8; i++) {
            publish("reject-" + i);
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> "FAILED".equals(statusOf("reject-7")));
        assertThat(protectedSend.circuitBreaker().getState()).isNotEqualTo(CircuitBreaker.State.OPEN);
    }

    /**
     * Scenario: SMTP fails every send, then recovers while two events are still in the topic.
     * Expected: the breaker opens and both the normal and high containers are paused.
     * The waiting events are not sent and not put on a retry topic. After recovery the
     * half-open test closes the breaker and each waiting event is sent once.
     */
    @Test
    void openBreakerPausesThenHalfOpenSendsWaitingEventsOnce() throws Exception {
        SMTP.failDataAlways(451, "4.7.0 try again later");
        for (int i = 0; i < 3; i++) {
            publish("trip-" + i);
        }
        await().atMost(Duration.ofSeconds(20)).until(
                () -> protectedSend.circuitBreaker().getState() == CircuitBreaker.State.OPEN);
        assertThat(registry.getListenerContainer("email-normal").isPauseRequested()).isTrue();
        assertThat(registry.getListenerContainer("email-high").isPauseRequested()).isTrue();
        registry.getListenerContainer("email-normal").pause();
        registry.getListenerContainer("email-high").pause();
        Thread.sleep(1_000);

        publish("wait-a");
        publish("wait-b");
        publish("wait-h", "high", properties.getTopics().getHigh());
        Thread.sleep(500);
        assertThat(statusOf("wait-a")).isNull();
        assertThat(statusOf("wait-b")).isNull();
        assertThat(statusOf("wait-h")).isNull();
        assertThat(KafkaRecords.containsKey(KAFKA.getBootstrapServers(), properties.getTopics().getRetry30s(), "wait-a", Duration.ofSeconds(1)))
                .isFalse();

        SMTP.reset();
        await().atMost(Duration.ofSeconds(20)).until(
                () -> protectedSend.circuitBreaker().getState() == CircuitBreaker.State.CLOSED);
        assertThat(registry.getListenerContainer("email-normal").isPauseRequested()).isFalse();
        assertThat(registry.getListenerContainer("email-high").isPauseRequested()).isFalse();
        awaitStatus("wait-a", "SENT");
        awaitStatus("wait-b", "SENT");
        awaitStatus("wait-h", "SENT");
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject wait-a"))).hasSize(1);
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject wait-b"))).hasSize(1);
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject wait-h"))).hasSize(1);
    }

    /**
     * Scenario: one permit per second and a backlog of normal events. Two high
     * events are published after the first normal send.
     * Expected: both high events are accepted before the remaining normal backlog.
     */
    @Test
    void highEventsPublishedLaterAreSentBeforeTheRemainingNormalBacklog() throws Exception {
        protectedSend.rateLimiter().changeLimitForPeriod(1);
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofMillis(1));
        while (protectedSend.rateLimiter().acquirePermission()) {
            // Drop permits left by the wide-open limit, so the backlog has to wait.
        }
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofSeconds(8));
        for (int i = 0; i < 6; i++) {
            publish("ord-" + i);
        }
        await().atMost(Duration.ofSeconds(8)).until(() -> sentCount("ord-") >= 1);
        publish("hi-0", "high", properties.getTopics().getHigh());
        publish("hi-1", "high", properties.getTopics().getHigh());
        for (int i = 0; i < 6; i++) {
            awaitStatus("ord-" + i, "SENT");
        }
        awaitStatus("hi-0", "SENT");
        awaitStatus("hi-1", "SENT");

        List<String> order = new java.util.ArrayList<>();
        for (String body : SMTP.messages()) {
            if (body.contains("Subject hi-")) {
                order.add("h");
            } else if (body.contains("Subject ord-")) {
                order.add("n");
            }
        }
        int firstHigh = order.indexOf("h");
        assertThat(firstHigh).isGreaterThanOrEqualTo(0);
        assertThat(order.get(firstHigh + 1)).isEqualTo("h");
        assertThat(order.subList(firstHigh + 2, order.size())).isNotEmpty().allMatch("n"::equals);
    }

    /**
     * Scenario: the limiter allows 2 sends each second, and 6 events are published.
     * Expected: finishing them takes at least about two refresh periods.
     */
    @Test
    void sendsTakeAtLeastTheConfiguredRate() throws Exception {
        protectedSend.rateLimiter().changeLimitForPeriod(2);
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofMillis(1));
        while (protectedSend.rateLimiter().acquirePermission()) {
            // Drain permits left over from the wide-open limit used by other tests.
        }
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofSeconds(3));
        long started = System.nanoTime();
        for (int i = 0; i < 6; i++) {
            publish("rate-" + i);
        }
        for (int i = 0; i < 6; i++) {
            awaitStatus("rate-" + i, "SENT");
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertThat(elapsedMs).isGreaterThanOrEqualTo(1_500);
    }

    /**
     * Scenario: one permit per second and a very short wait. A second event arrives immediately.
     * Expected: the wait gives up without a retry publish, a dead letter, or a status row.
     * A later period still sends it once, so the event was not lost.
     */
    @Test
    void permitTimeoutIsNotARetryOrDeadLetter() throws Exception {
        protectedSend.rateLimiter().changeLimitForPeriod(1);
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofMillis(60));
        Thread.sleep(1_100);
        publish("permit-a");
        awaitStatus("permit-a", "SENT");
        long before = protectedSend.permitTimeouts();
        publish("permit-b");
        await().atMost(Duration.ofSeconds(3)).until(() -> protectedSend.permitTimeouts() > before);
        assertThat(statusOf("permit-b")).isNull();
        assertThat(KafkaRecords.containsKey(KAFKA.getBootstrapServers(), properties.getTopics().getDlt(), "permit-b", Duration.ofMillis(400)))
                .isFalse();
        assertThat(KafkaRecords.containsKey(KAFKA.getBootstrapServers(), properties.getTopics().getRetry30s(), "permit-b", Duration.ofMillis(400)))
                .isFalse();
        protectedSend.rateLimiter().changeLimitForPeriod(1_000);
        protectedSend.rateLimiter().changeTimeoutDuration(Duration.ofSeconds(2));
        awaitStatus("permit-b", "SENT");
        assertThat(SMTP.messages().stream().filter(body -> body.contains("Subject permit-b"))).hasSize(1);
    }

    /**
     * Scenario: four consumer threads and a pool of two, with each connection held open.
     * Expected: the server never sees more than two sockets at once.
     */
    @Test
    void concurrentSendsStayWithinThePool() throws Exception {
        SMTP.holdConnections(600);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        for (int i = 0; i < 4; i++) {
            String id = "pool-" + i;
            pool.submit(() -> {
                start.await();
                EmailContent content = new EmailContent(
                        id, "order-service", null, null,
                        List.of("ganesh@example.com"), List.of(), List.of(),
                        "Subject " + id, "<p>Hello</p>", null, "normal", List.of(), null, null, null);
                protectedSend.ensureCapacity("normal");
                protectedSend.send(
                        content, "<p>Hello</p>", List.of(),
                        "<00000000-0000-4000-8000-000000000001@companyname.com>");
                return null;
            });
        }
        start.countDown();
        pool.shutdown();
        assertThat(pool.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
        assertThat(SMTP.maxInFlight()).isLessThanOrEqualTo(2);
        assertThat(SMTP.maxInFlight()).isGreaterThan(1);
    }

    private void publish(String eventId) throws Exception {
        publish(eventId, "normal", properties.getTopics().getNormal());
    }

    private void publish(String eventId, String priority, String topic) throws Exception {
        kafka.send(topic, eventId, event(eventId, priority)).get(15, TimeUnit.SECONDS);
    }

    /** @param prefix subject prefix, such as {@code ord-} */
    private int sentCount(String prefix) {
        int count = 0;
        for (String body : SMTP.messages()) {
            if (body.contains("Subject " + prefix)) {
                count++;
            }
        }
        return count;
    }

    private void awaitStatus(String eventId, String status) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(50)).until(
                () -> status.equals(statusOf(eventId)));
    }

    private String statusOf(String eventId) {
        var rows = jdbc.query(
                "SELECT status FROM send_status WHERE event_id = ?", (rs, row) -> rs.getString(1), eventId);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private static String event(String eventId) {
        return event(eventId, "normal");
    }

    private static String event(String eventId, String priority) {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"priority":"%s","to":["ganesh@example.com"],"subject":"Subject %s","bodyHtml":"<p>Hello</p>"}
                """.formatted(eventId, priority, eventId);
    }
}
