package com.company.emailservice.observe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.ProtectionSettings;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.failure.FailureClassifier;
import com.company.emailservice.send.ProtectedSend;
import com.company.emailservice.send.SmtpEmailSender;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.observation.DefaultMeterObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import java.time.Clock;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import software.amazon.awssdk.services.sns.SnsClient;

/**
 * The Prometheus text for SMTP latency, after a real send through {@link ProtectedSend}.
 */
class SmtpLatencyExportTest {

    /**
     * Scenario: one successful SMTP send, with the span observation also recording a timer.
     * Expected: the scrape has histogram buckets tagged sourceService and outcome.
     * Micrometer does not ignore a second registration of email.smtp.
     */
    @Test
    void prometheusScrapeHasSmtpBucketsAndNothingWasRejected() {
        Logger meterLog = (Logger) LoggerFactory.getLogger(MeterRegistry.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        meterLog.addAppender(logs);
        try {
            PrometheusMeterRegistry prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
            EmailMetrics metrics = new EmailMetrics(prometheus, new ObservabilitySettings());
            ObservationRegistry observations = ObservationRegistry.create();
            observations.observationConfig().observationHandler(new DefaultMeterObservationHandler(prometheus));
            ObservabilitySettings settings = new ObservabilitySettings();
            settings.setAlertTopicArn("");
            ProtectedSend send = new ProtectedSend(
                    mock(SmtpEmailSender.class),
                    new FailureClassifier(),
                    CapacityPlan.from(new CapacitySettings()),
                    new ProtectionSettings(),
                    mock(KafkaListenerEndpointRegistry.class),
                    metrics,
                    new AlertPublisher(mock(SnsClient.class), settings, Clock.systemUTC(), Runnable::run),
                    observations,
                    prometheus);
            send.send(content(), "<p>Hi</p>", List.of(),
                    "<00000000-0000-4000-8000-000000000004@companyname.com>");

            String scrape = prometheus.scrape();
            List<String> buckets = scrape.lines()
                    .filter(line -> line.startsWith("email_smtp_seconds_bucket{"))
                    .toList();
            assertThat(buckets).isNotEmpty();
            assertThat(buckets).allSatisfy(line -> assertThat(line)
                    .contains("sourceService=\"order-service\"")
                    .contains("outcome=\"success\"")
                    .contains("priority=\"normal\""));
            assertThat(scrape).doesNotContain("email_smtp_seconds_bucket{error=");
            assertThat(scrape).doesNotContain("smtp_call");
            assertThat(logs.list).noneMatch(event -> event.getFormattedMessage().contains("already registered"));
        } finally {
            meterLog.detachAppender(logs);
        }
    }

    private static EmailContent content() {
        return new EmailContent(
                "latency-1",
                "order-service",
                "order-1042",
                null,
                List.of("a@example.com"),
                List.of(),
                List.of(),
                "Hello",
                "<p>Hi</p>",
                null,
                "normal",
                List.of(),
                null,
                null,
                null);
    }
}
