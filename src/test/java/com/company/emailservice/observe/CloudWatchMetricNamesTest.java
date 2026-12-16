package com.company.emailservice.observe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import com.company.emailservice.failure.FailureBucket;
import com.company.emailservice.send.ProtectedSend;
import io.micrometer.cloudwatch2.CloudWatchConfig;
import io.micrometer.cloudwatch2.CloudWatchMeterRegistry;
import io.micrometer.core.instrument.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.cloudwatch.model.MetricDatum;
import software.amazon.awssdk.services.cloudwatch.model.PutMetricDataRequest;

/**
 * The three alarm metrics keep stable CloudWatch names and dimensions.
 */
class CloudWatchMetricNamesTest {

    /**
     * Scenario: a send, a failure, a dead letter, and an open breaker are recorded.
     * Expected: CloudWatch receives email.dlt.count with no dimensions,
     * email.send.failure.rate.value with no dimensions, and
     * email.circuit.breaker.open.value with breaker=smtp.
     * Micrometer adds the .count and .value suffixes. The namespace is email-service.
     */
    @Test
    void alarmMetricsHaveStableNames() {
        AtomicLong now = new AtomicLong(0);
        Clock clock = new Clock() {
            @Override
            public long wallTime() {
                return now.get();
            }

            @Override
            public long monotonicTime() {
                return now.get() * 1_000_000;
            }
        };
        CloudWatchAsyncClient cloudWatch = mock(CloudWatchAsyncClient.class);
        org.mockito.Mockito.when(cloudWatch.putMetricData(any(PutMetricDataRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        CloudWatchConfig config = new CloudWatchConfig() {
            @Override
            public String get(String key) {
                return null;
            }

            @Override
            public String namespace() {
                return "email-service";
            }
        };
        OpenRegistry registry = new OpenRegistry(config, clock, cloudWatch);
        ObservabilitySettings settings = new ObservabilitySettings();
        EmailMetrics metrics = new EmailMetrics(registry, settings);
        ProtectedSend sends = mock(ProtectedSend.class);
        io.github.resilience4j.circuitbreaker.CircuitBreaker breaker =
                io.github.resilience4j.circuitbreaker.CircuitBreaker.ofDefaults("smtp-send");
        breaker.transitionToOpenState();
        org.mockito.Mockito.when(sends.circuitBreaker()).thenReturn(breaker);
        io.micrometer.core.instrument.Gauge.builder("email.circuit.breaker.open", sends,
                        value -> value.circuitBreaker().getState()
                                == io.github.resilience4j.circuitbreaker.CircuitBreaker.State.OPEN ? 1 : 0)
                .tag("breaker", "smtp")
                .register(registry);

        metrics.sent("order-service", "normal");
        metrics.failed(FailureBucket.PERMANENT, "order-service");
        metrics.deadLettered();
        now.addAndGet(Duration.ofMinutes(1).toMillis());
        try {
            registry.flush();
        } finally {
            registry.close();
        }

        ArgumentCaptor<PutMetricDataRequest> sent = ArgumentCaptor.forClass(PutMetricDataRequest.class);
        verify(cloudWatch, timeout(2_000).atLeastOnce()).putMetricData(sent.capture());
        assertThat(sent.getAllValues()).allSatisfy(request -> assertThat(request.namespace()).isEqualTo("email-service"));
        assertThat(names(sent)).contains(
                "email.dlt.count", "email.send.failure.rate.value", "email.circuit.breaker.open.value");
        MetricDatum breakerDatum = datum(sent, "email.circuit.breaker.open.value");
        assertThat(breakerDatum.dimensions()).anyMatch(dimension ->
                "breaker".equals(dimension.name()) && "smtp".equals(dimension.value()));
        assertThat(datum(sent, "email.dlt.count").dimensions()).isEmpty();
        assertThat(datum(sent, "email.send.failure.rate.value").dimensions()).isEmpty();
    }

    /** publish() is protected. The test flushes one step without waiting for the scheduler. */
    static final class OpenRegistry extends CloudWatchMeterRegistry {
        OpenRegistry(CloudWatchConfig config, Clock clock, CloudWatchAsyncClient client) {
            super(config, clock, client);
        }

        void flush() {
            publish();
        }
    }

    private static java.util.List<String> names(ArgumentCaptor<PutMetricDataRequest> sent) {
        return sent.getAllValues().stream()
                .flatMap(request -> request.metricData().stream())
                .map(MetricDatum::metricName)
                .toList();
    }

    private static MetricDatum datum(ArgumentCaptor<PutMetricDataRequest> sent, String name) {
        return sent.getAllValues().stream()
                .flatMap(request -> request.metricData().stream())
                .filter(metric -> name.equals(metric.metricName()))
                .findFirst()
                .orElseThrow();
    }
}
