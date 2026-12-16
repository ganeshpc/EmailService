package com.company.emailservice.send;

import com.company.emailservice.attachment.StoredAttachment;
import com.company.emailservice.observe.AlertPublisher;
import com.company.emailservice.observe.EmailMetrics;
import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.ProtectionSettings;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.failure.FailureClassifier;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Rate limit, bulkhead and circuit breaker in front of SMTP.
 *
 * <p>The rate limiter hands out a fixed number of permits at the start of each
 * second and does not keep unused ones. A classic token bucket would add permits
 * steadily and let a quiet second save a burst. Resilience4j does not. The design
 * calls that limiter a token bucket; this is the same idea (a caller must hold a
 * permit to send) with a stricter refill. A caller waits up to the permit timeout.
 * If none arrives, {@link #ensureCapacity} throws and the event stays on the topic.
 *
 * <p>The breaker has three states. Closed is normal: calls go through, and systemic
 * failures are counted. Open means the mail server looks down: calls are refused
 * without SMTP, and the main listener is paused so events wait in Kafka. Half-open
 * is the test: after the open wait, one call is allowed. Success closes the breaker
 * and the listener resumes. Failure opens it again and the listener stays paused.
 * The retry listener is not paused. It only republishes.
 *
 * <p>An open breaker must not make {@code /actuator/health} DOWN. ECS would replace
 * the task during a mail outage, and the new task would open its own breaker.
 * The process is alive. The breaker state is an alert, not liveness. There is no
 * health indicator for the breaker.
 *
 * <p>Slice 8 will give {@code high} first claim on permits. {@link #ensureCapacity}
 * already takes the priority so that call site does not have to change shape.
 */
@Component
public class ProtectedSend implements OutboundMail {

    private static final Logger log = LoggerFactory.getLogger(ProtectedSend.class);

    /** Container id of {@code NormalPriorityListener}. The retry container is not paused. */
    static final String MAIN_LISTENER_ID = "email-normal";

    private final SmtpEmailSender smtp;
    private final FailureClassifier classifier;
    private final KafkaListenerEndpointRegistry listeners;
    private final RateLimiter rateLimiter;
    private final Bulkhead bulkhead;
    private final CircuitBreaker circuitBreaker;
    private final LongAdder permitTimeouts = new LongAdder();
    private final EmailMetrics metrics;
    private final AlertPublisher alerts;
    private final ObservationRegistry observations;
    private final MeterRegistry meters;

    /**
     * @param smtp the pooled mailer call
     * @param classifier decides which failures count as the mail server being down
     * @param plan per-instance rate and connection count
     * @param protection timeouts, window and listener settings
     * @param listeners registry used to pause and resume the main container
     * @param metrics SMTP timer
     * @param alerts breaker open and close alerts
     * @param observations parent of the SMTP span
     * @param meters registry for the breaker gauge
     */
    public ProtectedSend(
            SmtpEmailSender smtp,
            FailureClassifier classifier,
            CapacityPlan plan,
            ProtectionSettings protection,
            KafkaListenerEndpointRegistry listeners,
            EmailMetrics metrics,
            AlertPublisher alerts,
            ObservationRegistry observations,
            MeterRegistry meters) {
        this.smtp = smtp;
        this.classifier = classifier;
        this.listeners = listeners;
        this.rateLimiter = RateLimiter.of("smtp-send", RateLimiterConfig.custom()
                .limitForPeriod(plan.ratePerSecond())
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(protection.getPermitTimeout())
                .build());
        this.bulkhead = Bulkhead.of("smtp-send", BulkheadConfig.custom()
                .maxConcurrentCalls(plan.connections())
                .maxWaitDuration(protection.getPermitTimeout())
                .build());
        this.metrics = metrics;
        this.alerts = alerts;
        this.observations = observations;
        this.meters = meters;
        this.circuitBreaker = CircuitBreaker.of("smtp-send", CircuitBreakerConfig.custom()
                .failureRateThreshold(protection.getFailureRateThreshold())
                .slidingWindowSize(protection.getSlidingWindowSize())
                .minimumNumberOfCalls(protection.getMinimumNumberOfCalls())
                .waitDurationInOpenState(protection.getOpenWait())
                .permittedNumberOfCallsInHalfOpenState(protection.getHalfOpenCalls())
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordException(this::systemic)
                .ignoreException(ex -> !systemic(ex))
                .build());
    }

    /**
     * Pauses the main listener when the breaker opens, and resumes it for the
     * half-open test and after it closes. Registered once the bean exists.
     */
    @PostConstruct
    public void watchBreaker() {
        Gauge.builder("email.circuit.breaker.open", circuitBreaker,
                        breaker -> breaker.getState() == CircuitBreaker.State.OPEN ? 1.0 : 0.0)
                .description("1 when the SMTP circuit breaker is open, otherwise 0")
                .tag("breaker", "smtp")
                .register(meters);
        circuitBreaker.getEventPublisher().onStateTransition(event -> {
            CircuitBreaker.State to = event.getStateTransition().getToState();
            log.info("circuit breaker {}", event.getStateTransition());
            if (to == CircuitBreaker.State.OPEN) {
                log.info("circuit breaker open; pausing the main listener. Events stay on the topic.");
                alerts.breakerOpened();
                pauseMain(true);
            } else if (to == CircuitBreaker.State.CLOSED) {
                log.info("circuit breaker closed; resuming the main listener");
                alerts.breakerClosed();
                pauseMain(false);
            } else {
                log.info("circuit breaker {}; resuming the main listener", to);
                pauseMain(false);
            }
        });
    }

    /**
     * Permit and open-breaker check, before a status row is written.
     *
     * @param priority {@code normal} today; slice 8 passes {@code high} first
     */
    @Override
    public void ensureCapacity(String priority) {
        if (circuitBreaker.getState() == CircuitBreaker.State.OPEN) {
            throw CallNotPermittedException.createCallNotPermittedException(circuitBreaker);
        }
        // One limiter for now. High priority will take from it before normal does.
        if (!"high".equals(priority) && !"normal".equals(priority)) {
            log.debug("send priority {} uses the shared limiter", priority);
        }
        if (!rateLimiter.acquirePermission()) {
            permitTimeouts.increment();
            throw new SendPermitUnavailableException(
                    "no send permit within " + rateLimiter.getRateLimiterConfig().getTimeoutDuration());
        }
    }

    /**
     * Bulkhead then breaker then SMTP. The bulkhead cap equals the pool size, so
     * listener threads cannot open more connections than this instance was given.
     * Attachment bytes are already on disk. An S3 failure never reaches this
     * method, so it cannot open the breaker.
     */
    @Override
    public void send(EmailContent content, String sanitizedHtml, List<StoredAttachment> attachments) {
        bulkhead.acquirePermission();
        long started = System.nanoTime();
        try {
            // The trace span stays "email.smtp". The observation name must not be
            // that: Micrometer would register a timer of the same name tagged only
            // "error", then ignore the histogram timer with sourceService and outcome.
            Observation.createNotStarted(EmailMetrics.SMTP_OBSERVATION, observations)
                    .contextualName("email.smtp")
                    .observe(() -> circuitBreaker.executeRunnable(
                            () -> smtp.send(content, sanitizedHtml, attachments)));
            metrics.smtp(content.sourceService(), "success", System.nanoTime() - started);
        } catch (RuntimeException ex) {
            metrics.smtp(content.sourceService(), "failure", System.nanoTime() - started);
            throw ex;
        } finally {
            bulkhead.releasePermission();
        }
    }

    /** @return the limiter, so a test can lower the rate without rebuilding the context */
    public RateLimiter rateLimiter() {
        return rateLimiter;
    }

    /** @return the breaker, so a test can assert its state and reset it */
    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    /** @return how many permit waits gave up */
    public long permitTimeouts() {
        return permitTimeouts.sum();
    }

    /**
     * A failure counts only when it points at the server: connection, timeout,
     * generic 4xx, generic 5xx. A rejected recipient, a validation error and a
     * permit timeout do not move the breaker.
     */
    private boolean systemic(Throwable failure) {
        if (failure instanceof SendPermitUnavailableException
                || failure instanceof BulkheadFullException
                || failure instanceof CallNotPermittedException) {
            return false;
        }
        if (classifier.redeliverInstead(failure)) {
            return false;
        }
        return classifier.classify(failure).circuitBreakerSignal();
    }

    private void pauseMain(boolean pause) {
        MessageListenerContainer container = listeners.getListenerContainer(MAIN_LISTENER_ID);
        if (container == null) {
            log.warn("main listener {} is not registered yet", MAIN_LISTENER_ID);
            return;
        }
        if (pause) {
            container.pause();
        } else {
            container.resume();
        }
    }
}
