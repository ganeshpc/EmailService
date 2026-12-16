package com.company.emailservice.observe;

import com.company.emailservice.failure.FailureBucket;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.config.MeterFilterReply;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * Meters for sends, failures, the breaker, and topic depth.
 *
 * <p>Counters and the SMTP timer are tagged with a bounded {@code sourceService}.
 * Three meters exist for the CloudWatch alarms and carry no publisher tag, so
 * their names and dimensions stay stable:
 * {@code email.circuit.breaker.open} (1 when the breaker is open),
 * {@code email.dlt} (one per dead-lettered event), and
 * {@code email.send.failure.rate} (percent of SMTP outcomes that failed in the
 * last 60 seconds, on this instance).
 */
@Component
public class EmailMetrics {

    /**
     * Name of the SMTP observation. The trace span is still {@code email.smtp}
     * (the contextual name). This name is denied as a meter so it cannot take
     * the {@code email.smtp} timer's tag set.
     */
    public static final String SMTP_OBSERVATION = "smtp.call";

    private final MeterRegistry registry;
    private final ServiceTag services;
    private final MinuteWindow window = new MinuteWindow();
    private final AtomicLong normalLag = new AtomicLong();
    private final AtomicLong highLag = new AtomicLong();
    private final AtomicLong retry30s = new AtomicLong();
    private final AtomicLong retry5m = new AtomicLong();
    private final AtomicLong retry1h = new AtomicLong();

    /**
     * @param registry the process registry; Prometheus and CloudWatch both read it
     * @param settings the sourceService cap
     */
    public EmailMetrics(MeterRegistry registry, ObservabilitySettings settings) {
        this.registry = registry;
        this.services = new ServiceTag(settings.getMaxSourceServices());
        registry.config().meterFilter(new MeterFilter() {
            /** Drops {@code smtp.call} meters so they cannot take the {@code email.smtp} tag set. */
            @Override
            public MeterFilterReply accept(Meter.Id id) {
                // Also the long-task timer Micrometer names smtp.call.active.
                return id.getName().startsWith(SMTP_OBSERVATION) ? MeterFilterReply.DENY : MeterFilterReply.NEUTRAL;
            }
        });
        Gauge.builder("email.send.failure.rate", window, MinuteWindow::percent)
                .description("Percent of sends that failed in the last 60 seconds on this instance")
                .baseUnit("percent")
                .register(registry);
        Gauge.builder("email.consumer.lag", normalLag, AtomicLong::get)
                .tag("topic", "normal").register(registry);
        Gauge.builder("email.consumer.lag", highLag, AtomicLong::get)
                .tag("topic", "high").register(registry);
        Gauge.builder("email.retry.depth", retry30s, AtomicLong::get)
                .tag("topic", "retry-30s").register(registry);
        Gauge.builder("email.retry.depth", retry5m, AtomicLong::get)
                .tag("topic", "retry-5m").register(registry);
        Gauge.builder("email.retry.depth", retry1h, AtomicLong::get)
                .tag("topic", "retry-1h").register(registry);
    }

    /**
     * Records one accepted SMTP send.
     *
     * @param sourceService publisher, capped as a tag
     * @param priority {@code high} or {@code normal}; anything else is recorded as {@code normal}
     */
    public void sent(String sourceService, String priority) {
        String service = services.tag(sourceService);
        String lane = "high".equals(priority) ? "high" : "normal";
        Counter.builder("email.send")
                .tag("sourceService", service)
                .tag("priority", lane)
                .register(registry)
                .increment();
        // Per-minute count is increase(email_service_sends_total[1m]). Always on,
        // including high, so operators can see who is using the instance.
        Counter.builder("email.service.sends").tag("sourceService", service).register(registry).increment();
        window.sent();
    }

    /**
     * Times one SMTP call. {@code outcome} is {@code success} or {@code failure}.
     *
     * @param sourceService publisher
     * @param outcome {@code success} or {@code failure}
     * @param priority {@code high} or {@code normal}
     * @param nanos how long the SMTP call took
     */
    public void smtp(String sourceService, String outcome, String priority, long nanos) {
        Timer.builder("email.smtp")
                .tag("sourceService", services.tag(sourceService))
                .tag("outcome", outcome)
                .tag("priority", "high".equals(priority) ? "high" : "normal")
                // Histogram buckets so the Grafana panel can compute a p95.
                // sourceService is capped, so the extra series stay bounded.
                .publishPercentileHistogram()
                .register(registry)
                .record(nanos, TimeUnit.NANOSECONDS);
    }

    /** Records one classified failure. The bucket is temporary, permanent or unknown. */
    public void failed(FailureBucket bucket, String sourceService) {
        Counter.builder("email.failure")
                .tag("bucket", bucket.name())
                .tag("sourceService", services.tag(sourceService))
                .register(registry)
                .increment();
        window.failed();
    }

    /** Records one event published to the dead letter topic. No publisher tag. */
    public void deadLettered() {
        Counter.builder("email.dlt").register(registry).increment();
    }

    /** @param records unconsumed records on the normal topic */
    public void normalLag(long records) { normalLag.set(records); }
    /** @param records unconsumed records on the high topic */
    public void highLag(long records) { highLag.set(records); }
    /** @param records waiting on the 30-second retry topic */
    public void retry30s(long records) { retry30s.set(records); }
    /** @param records waiting on the 5-minute retry topic */
    public void retry5m(long records) { retry5m.set(records); }
    /** @param records waiting on the 1-hour retry topic */
    public void retry1h(long records) { retry1h.set(records); }

    /** Visible to the cardinality test. */
    ServiceTag services() { return services; }

    /**
     * Sixty one-second buckets. A gauge read drops buckets older than a minute,
     * so a long quiet stretch does not keep an old failure in the percentage.
     */
    static final class MinuteWindow {
        private final long[] sent = new long[60];
        private final long[] failed = new long[60];
        private long lastSecond = -1;

        /** Counts one accepted send in the current second of the rolling minute. */
        synchronized void sent() { tick(); sent[index()]++; }

        /** Counts one failed send in the current second of the rolling minute. */
        synchronized void failed() { tick(); failed[index()]++; }

        /** Percent of outcomes in the last minute that failed, or zero when the window is empty. */
        synchronized double percent() {
            tick();
            long ok = 0;
            long bad = 0;
            for (int i = 0; i < 60; i++) {
                ok += sent[i];
                bad += failed[i];
            }
            long total = ok + bad;
            return total == 0 ? 0.0 : (100.0 * bad) / total;
        }

        /** Advances the window and clears seconds that have aged out of the minute. */
        private void tick() {
            long second = System.currentTimeMillis() / 1000;
            if (lastSecond < 0) {
                lastSecond = second;
                return;
            }
            long gap = second - lastSecond;
            if (gap <= 0) {
                return;
            }
            if (gap >= 60) {
                Arrays.fill(sent, 0);
                Arrays.fill(failed, 0);
            } else {
                for (long step = 1; step <= gap; step++) {
                    int idx = (int) ((lastSecond + step) % 60);
                    sent[idx] = 0;
                    failed[idx] = 0;
                }
            }
            lastSecond = second;
        }

        /** Slot in the sixty-second ring for the second now being counted. */
        private int index() { return (int) (lastSecond % 60); }
    }
}
