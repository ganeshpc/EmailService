package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.smtp.ScriptedSmtpServer;
import com.company.emailservice.template.TemplateDraft;
import com.company.emailservice.template.TemplateRepository;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.handler.TracingObservationHandler;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * A publisher's traceparent stays the trace id through the consumer, render, SMTP and a retry.
 */
@SpringBootTest(properties = "management.tracing.sampling.probability=1.0")
@AutoConfigureObservability
@Import(TraceFlowTest.Capture.class)
class TraceFlowTest {

    private static final String TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String TRACEPARENT = "00-" + TRACE + "-00f067aa0ba902b7-01";

    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"))
            .withStartupTimeout(Duration.ofMinutes(3));
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
            .withStartupTimeout(Duration.ofMinutes(3));
    private static final ScriptedSmtpServer SMTP = ScriptedSmtpServer.start();

    static {
        KAFKA.start();
        POSTGRES.start();
    }

    /** Points Spring at Kafka, Postgres, and the scripted SMTP server. */
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("email-service.smtp.host", () -> "127.0.0.1");
        registry.add("email-service.smtp.port", () -> Integer.toString(SMTP.port()));
        registry.add("email-service.smtp.transport", () -> "SMTP");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
        registry.add("email-service.observability.lag-probe-enabled", () -> "false");
        registry.add("management.otlp.tracing.export.enabled", () -> "false");
    }

    @Autowired private JdbcTemplate jdbc;
    @Autowired private EmailServiceProperties properties;
    @Autowired private TemplateRepository templates;

    /**
     * Scenario: an earlier test may have left spans, SMTP failures, or template rows.
     * Expected: the capture list and SMTP script are clear, and order-shipped is registered again.
     */
    @BeforeEach
    void reset() {
        Capture.seen.clear();
        SMTP.reset();
        jdbc.update("DELETE FROM template_version");
        jdbc.update("DELETE FROM template_owner");
        templates.register("order-service", "order-shipped", new TemplateDraft(
                "Order {{orderNumber}}", "<p>{{name}}</p>", null, List.of("orderNumber", "name")));
    }

    /** Closes the scripted SMTP server. */
    @AfterAll
    static void stopSmtp() {
        SMTP.close();
    }

    /**
     * Scenario: a template event arrives with a traceparent header.
     * Expected: the consumer span, the render span and the SMTP span share that trace id.
     */
    @Test
    void consumerRenderAndSmtpShareTheIncomingTrace() throws Exception {
        String id = "trace-ok";
        publish(id, event(id));
        await().atMost(Duration.ofSeconds(60)).until(() -> "SENT".equals(status(id)));

        assertThat(Capture.seen).anyMatch(seen -> TRACE.equals(seen.traceId()) && seen.name().contains("smtp"));
        assertThat(Capture.seen).anyMatch(seen -> TRACE.equals(seen.traceId()) && seen.name().contains("render"));
        assertThat(Capture.seen).anyMatch(seen -> TRACE.equals(seen.traceId()) && seen.name().contains("kafka"));
    }

    /**
     * Scenario: SMTP asks the sender to retry.
     * Expected: the retry-topic record carries a traceparent for the same trace.
     */
    @Test
    void retryRepublishCarriesTraceparent() throws Exception {
        SMTP.failDataNext(451, "4.7.0 try again later");
        String id = "trace-retry";
        publish(id, event(id));
        ConsumerRecord<String, String> retry = KafkaRecords.await(
                KAFKA.getBootstrapServers(),
                properties.getTopics().getRetry30s(),
                record -> id.equals(record.key()),
                Duration.ofSeconds(60));
        Header header = retry.headers().lastHeader("traceparent");
        assertThat(header)
                .as("headers %s", java.util.Arrays.toString(retry.headers().toArray()))
                .isNotNull();
        assertThat(new String(header.value(), StandardCharsets.UTF_8)).contains(TRACE);
    }

    /**
     * A raw producer, so the app's Kafka template does not replace {@code traceparent}
     * with a new trace before the record is on the topic.
     */
    private void publish(String id, String json) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record = new ProducerRecord<>(properties.topics.normal, id, json);
            record.headers().add("traceparent", TRACEPARENT.getBytes(StandardCharsets.UTF_8));
            producer.send(record).get();
        }
    }

    /** Template-mode JSON for this event id, using the registered order-shipped template. */
    private static String event(String id) {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"correlationId":"order-1042",
                "to":["ganesh@example.com"],"templateId":"order-shipped","templateVersion":1,
                "data":{"orderNumber":"1042","name":"Ganesh"}}
                """.formatted(id);
    }

    /** Status of this event, or null when the row is not there yet. */
    private String status(String id) {
        List<String> rows = jdbc.query(
                "SELECT status FROM send_status WHERE event_id = ?", (rs, row) -> rs.getString(1), id);
        return rows.isEmpty() ? null : rows.get(0);
    }

    /** Records observation names and the trace id that was current when each one opened. */
    @TestConfiguration
    static class Capture {
        static final List<Seen> seen = new CopyOnWriteArrayList<>();

        /** Records each observation name and trace id when its scope opens. */
        @Bean
        ObservationRegistryCustomizer capture() {
            return registry -> registry.observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {
                @Override
                public boolean supportsContext(Observation.Context context) {
                    return true;
                }

                @Override
                public void onScopeOpened(Observation.Context context) {
                    // The span is stored on the context in onStart, before this scope opens.
                    // currentSpan() is only set by a later handler, so it is the wrong place to read.
                    TracingObservationHandler.TracingContext tracing =
                            context.get(TracingObservationHandler.TracingContext.class);
                    String traceId = tracing == null || tracing.getSpan() == null
                            ? ""
                            : tracing.getSpan().context().traceId();
                    seen.add(new Seen(context.getName(), traceId));
                }
            });
        }

        /** Local name for Boot's observation-registry customizer. */
        @FunctionalInterface
        interface ObservationRegistryCustomizer extends org.springframework.boot.actuate.autoconfigure.observation.ObservationRegistryCustomizer<ObservationRegistry> {
        }
    }

    /** An observation name and the trace id current when it opened. */
    record Seen(String name, String traceId) {
    }
}
