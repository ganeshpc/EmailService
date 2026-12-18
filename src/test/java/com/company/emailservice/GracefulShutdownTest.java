package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.smtp.ScriptedSmtpServer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * SIGTERM while an email is on the wire. The listener is allowed to finish the
 * send and commit the offset. The message is not sent twice.
 *
 * <p>The application is started by hand. Closing a {@code @SpringBootTest}
 * context makes the test framework fail after the method, which would hide
 * the result.
 */
class GracefulShutdownTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2")).withStartupTimeout(Duration.ofMinutes(3));
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine")).withStartupTimeout(Duration.ofMinutes(3));
    private static final ScriptedSmtpServer SMTP = ScriptedSmtpServer.start();
    private static final String GROUP = "email-shutdown-test";
    private static final String EVENT_ID = "shutdown-1";

    static {
        KAFKA.start();
        POSTGRES.start();
    }

    /**
     * Scenario: SMTP is holding the connection when the context closes.
     * Expected: close returns after the send finishes, one message was accepted,
     * the status row is SENT, and the consumer group has committed the offset.
     */
    @Test
    void shutdownDuringSendCommitsThatEmailOnce() throws Exception {
        SMTP.holdConnections(3_000);
        SpringApplication application = new SpringApplication(EmailServiceApplication.class);
        Map<String, Object> settings = new HashMap<>();
        settings.put("spring.kafka.bootstrap-servers", KAFKA.getBootstrapServers());
        settings.put("spring.datasource.url", POSTGRES.getJdbcUrl());
        settings.put("spring.datasource.username", POSTGRES.getUsername());
        settings.put("spring.datasource.password", POSTGRES.getPassword());
        settings.put("email-service.consumer-group-prefix", GROUP);
        settings.put("email-service.smtp.host", "127.0.0.1");
        settings.put("email-service.smtp.port", Integer.toString(SMTP.port()));
        settings.put("email-service.smtp.transport", "SMTP");
        settings.put("email-service.smtp.read-timeout", "15s");
        settings.put("spring.kafka.listener.shutdown-timeout", "20s");
        settings.put("spring.lifecycle.timeout-per-shutdown-phase", "25s");
        settings.put("email-service.protection.minimum-number-of-calls", "1000");
        settings.put("email-service.protection.sliding-window-size", "1000");
        application.addInitializers(context -> context.getEnvironment().getPropertySources()
                .addFirst(new MapPropertySource("shutdown-test", settings)));
        ConfigurableApplicationContext context = application.run();
        try {
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> kafka = context.getBean(KafkaTemplate.class);
            kafka.send("email.events.normal", EVENT_ID, event()).get(15, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(15)).until(() -> SMTP.maxInFlight() >= 1);
            long started = System.nanoTime();
            context.close();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertThat(elapsedMs).isLessThan(15_000);
        } finally {
            if (context.isActive()) {
                context.close();
            }
        }
        assertThat(SMTP.messages()).hasSize(1);
        assertThat(SMTP.messages().get(0)).contains("Subject " + EVENT_ID);
        assertThat(status()).isEqualTo("SENT");
        assertThat(committedNormal()).isGreaterThanOrEqualTo(1);
    }

    @AfterAll
    static void stopSmtp() {
        SMTP.close();
    }

    private static String status() throws Exception {
        try (Connection connection = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT status FROM send_status WHERE event_id = ?")) {
            statement.setString(1, EVENT_ID);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? rows.getString(1) : null;
            }
        }
    }

    private static long committedNormal() throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(GROUP + "-normal")
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            long sum = 0;
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
                if ("email.events.normal".equals(entry.getKey().topic()) && entry.getValue() != null) {
                    long end = admin.listOffsets(Map.of(entry.getKey(), OffsetSpec.latest()))
                            .partitionResult(entry.getKey())
                            .get(10, TimeUnit.SECONDS)
                            .offset();
                    assertThat(entry.getValue().offset()).isEqualTo(end);
                    sum += entry.getValue().offset();
                }
            }
            return sum;
        }
    }

    private static String event() {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"priority":"normal","to":["ganesh@example.com"],"subject":"Subject %s","bodyHtml":"<p>Hello</p>"}
                """.formatted(EVENT_ID, EVENT_ID);
    }
}
