package com.company.emailservice.observe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.company.emailservice.attachment.AttachmentStore;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.RetrySettings;
import com.company.emailservice.consumer.EmailEventProcessor;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
import com.company.emailservice.failure.FailureClassifier;
import com.company.emailservice.failure.FailurePublisher;
import com.company.emailservice.failure.RetrySchedule;
import com.company.emailservice.failure.SendFailureMonitor;
import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.FairnessSettings;
import com.company.emailservice.send.OutboundMail;
import com.company.emailservice.send.ServiceFairness;
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.Claimed;
import com.company.emailservice.status.SendStatusRepository;
import com.company.emailservice.template.RenderedEmail;
import com.company.emailservice.template.TemplateRenderer;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.support.Acknowledgment;
import software.amazon.awssdk.services.sns.SnsClient;

/**
 * Log context, privacy and meters on the real processor with a fake mailer.
 */
class ObservabilityProcessorTest {

    private static final String BODY = "SECRET_BODY_XYZ";
    private static final String DATA = "SECRET_DATA_XYZ";
    private static final String RENDERED = "SECRET_RENDERED_HTML";
    private static final String ADDRESS = "ganesh@example.com";

    private ListAppender<ILoggingEvent> logs;
    private SimpleMeterRegistry registry;
    private EmailEventProcessor processor;
    private OutboundMail sender;
    private SendStatusRepository statuses;
    private TemplateRenderer templates;

    /**
     * Scenario: each test needs a fresh processor, log capture, and meter registry.
     * Expected: logs are attached, a claim succeeds, and template render returns a fixed body.
     */
    @BeforeEach
    void setUp() {
        logs = new ListAppender<>();
        logs.start();
        ((Logger) LoggerFactory.getLogger(EventSignals.class)).addAppender(logs);
        ((Logger) LoggerFactory.getLogger(EmailEventProcessor.class)).addAppender(logs);
        registry = new SimpleMeterRegistry();
        ObservabilitySettings settings = new ObservabilitySettings();
        settings.setMaxSourceServices(2);
        settings.setAlertTopicArn("");
        EmailMetrics metrics = new EmailMetrics(registry, settings);
        EventSignals signals = new EventSignals(
                metrics, new AlertPublisher(mock(SnsClient.class), settings, Clock.systemUTC(), Runnable::run));
        sender = mock(OutboundMail.class);
        statuses = mock(SendStatusRepository.class);
        templates = mock(TemplateRenderer.class);
        when(statuses.claim(any(), any(), any()))
                .thenReturn(new Claimed(Claim.FRESH, "<11111111-1111-4111-8111-111111111111@companyname.com>"));
        when(templates.render(any(), any(), any(int.class), any()))
                .thenReturn(new RenderedEmail("Hello", "<p>" + RENDERED + "</p>", null));
        EmailServiceProperties properties = new EmailServiceProperties();
        processor = new EmailEventProcessor(
                new EmailEventParser(new ObjectMapper(), properties),
                statuses,
                new HtmlBodySanitizer(),
                templates,
                mock(AttachmentStore.class),
                sender,
                new ServiceFairness(CapacityPlan.from(new CapacitySettings()), new FairnessSettings(), Clock.systemUTC()),
                new FailureClassifier(),
                mock(FailurePublisher.class),
                new RetrySchedule(properties, new RetrySettings()),
                mock(SendFailureMonitor.class),
                properties,
                signals,
                ObservationRegistry.create());
    }

    /**
     * Scenario: the test attached log appenders and may have left MDC values.
     * Expected: those appenders are removed and MDC is clear.
     */
    @AfterEach
    void detach() {
        ((Logger) LoggerFactory.getLogger(EventSignals.class)).detachAppender(logs);
        ((Logger) LoggerFactory.getLogger(EmailEventProcessor.class)).detachAppender(logs);
        MDC.clear();
    }

    /**
     * Scenario: a template event is handled successfully.
     * Expected: the received line carries the four MDC fields, and the map is empty afterwards.
     */
    @Test
    void mdcIsSetOnTheLogLineAndClearedAfterwards() {
        processor.process("mdc-1", template("mdc-1", "order-service", DATA), mock(Acknowledgment.class));

        ILoggingEvent received = line("received");
        assertThat(received.getMDCPropertyMap())
                .containsEntry("eventId", "mdc-1")
                .containsEntry("sourceService", "order-service")
                .containsEntry("correlationId", "order-1042")
                .containsEntry("templateId", "order-shipped");
        assertThat(messages()).contains("validated", "rendered", "sent");
        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
    }

    /**
     * Scenario: sending throws.
     * Expected: the MDC is still cleared. The next record must not inherit these ids.
     */
    @Test
    void mdcIsClearedWhenSendingThrows() {
        doThrow(new IllegalStateException("connection timed out")).when(sender).send(any(), any(), any(), any());

        processor.process("mdc-2", template("mdc-2", "order-service", DATA), mock(Acknowledgment.class));

        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        assertThat(messages()).contains("retried");
    }

    /**
     * Scenario: a send, a validation failure, an SMTP failure and a template render.
     * Expected: logs contain no full address, no body, no template data and no rendered HTML.
     */
    @Test
    void logsDoNotContainAddressesBodiesOrTemplateData() {
        processor.process("priv-send", full("priv-send", BODY), mock(Acknowledgment.class));
        processor.process("priv-bad", "{\"eventId\":\"priv-bad\"}", mock(Acknowledgment.class));
        doThrow(new IllegalStateException("550 user " + ADDRESS + " rejected"))
                .when(sender).send(any(), any(), any(), any());
        processor.process("priv-smtp", full("priv-smtp", BODY), mock(Acknowledgment.class));
        processor.process("priv-tpl", template("priv-tpl", "order-service", DATA), mock(Acknowledgment.class));

        String text = logs.list.stream()
                .map(event -> event.getFormattedMessage() + " " + event.getMDCPropertyMap() + " " + event.getKeyValuePairs())
                .collect(Collectors.joining("\n"));
        assertThat(text).doesNotContain(ADDRESS).doesNotContain(BODY).doesNotContain(DATA).doesNotContain(RENDERED);
        assertThat(text).contains("g***@example.com");
    }

    /**
     * Scenario: one accept, one temporary failure, one permanent failure.
     * Expected: the send counter, the failure counter by bucket, and the DLT counter match.
     * A third publisher past the cap is tagged {@code other}.
     */
    @Test
    void metersCountSendsFailuresAndDeadLetters() {
        processor.process("ok", full("ok", BODY), mock(Acknowledgment.class));
        doThrow(new IllegalStateException("connection timed out")).when(sender).send(any(), any(), any(), any());
        processor.process("temp", full("temp", BODY), mock(Acknowledgment.class));
        processor.process("perm", "{\"no\":\"event\"}", mock(Acknowledgment.class));

        assertThat(registry.get("email.send").tag("sourceService", "order-service").counter().count()).isEqualTo(1);
        assertThat(registry.get("email.failure").tag("bucket", "TEMPORARY").tag("sourceService", "order-service").counter().count())
                .isEqualTo(1);
        double permanent = registry.find("email.failure").tag("bucket", "PERMANENT").counters().stream()
                .mapToDouble(Counter::count)
                .sum();
        assertThat(permanent).isGreaterThanOrEqualTo(1);
        assertThat(registry.get("email.dlt").counter().count()).isGreaterThanOrEqualTo(1);
        assertThat(registry.find("email.smtp").timers()).isEmpty();

        ObservabilitySettings tiny = new ObservabilitySettings();
        tiny.setMaxSourceServices(2);
        SimpleMeterRegistry capped = new SimpleMeterRegistry();
        EmailMetrics metrics = new EmailMetrics(capped, tiny);
        metrics.sent("alpha", "normal");
        metrics.sent("beta", "normal");
        metrics.sent("gamma", "high");
        metrics.smtp("alpha", "success", "normal", 2_000_000);
        assertThat(capped.get("email.send").tag("sourceService", "other").tag("priority", "high").counter().count())
                .isEqualTo(1);
        assertThat(capped.get("email.service.sends").tag("sourceService", "alpha").counter().count()).isEqualTo(1);
        assertThat(capped.get("email.smtp")
                .tag("outcome", "success")
                .tag("sourceService", "alpha")
                .tag("priority", "normal")
                .timer()
                .count()).isEqualTo(1);
        assertThat(capped.get("email.send.failure.rate").gauge().value()).isEqualTo(0);
        metrics.failed(com.company.emailservice.failure.FailureBucket.PERMANENT, "alpha");
        // Three accepted sends and one failure in the same minute: 100 * 1 / 4.
        assertThat(capped.get("email.send.failure.rate").gauge().value()).isEqualTo(25.0);
    }

    /** The first captured log event with this message. */
    private ILoggingEvent line(String message) {
        return logs.list.stream().filter(event -> message.equals(event.getMessage())).findFirst().orElseThrow();
    }

    /** Messages of the captured log events. */
    private List<String> messages() {
        return logs.list.stream().map(ILoggingEvent::getMessage).toList();
    }

    /** A full-content event whose HTML body is this text. */
    private static String full(String id, String body) {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"correlationId":"order-1042",
                "to":["%s"],"subject":"Hello","bodyHtml":"<p>%s</p>"}
                """.formatted(id, ADDRESS, body);
    }

    /** A template-mode event whose data name is this text. */
    private static String template(String id, String service, String data) {
        return """
                {"eventId":"%s","sourceService":"%s","schemaVersion":1,"correlationId":"order-1042",
                "to":["%s"],"templateId":"order-shipped","templateVersion":1,"data":{"name":"%s","orderNumber":"1","trackingLink":"https://example.com"}}
                """.formatted(id, service, ADDRESS, data);
    }
}
