package com.company.emailservice.failure;

import com.company.emailservice.config.EmailServiceProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Publishes an event to a retry topic, back to its main topic, or to the dead
 * letter topic. The body bytes are the original JSON. Only headers change.
 *
 * <p>The dead letter topic (DLT) is where permanent failures and exhausted retries
 * go so a person can inspect them and replay the ones that should be tried again.
 * Nothing in this service consumes the DLT. Publishers later learn the outcome
 * from the status row. A replay is a new publish of the same value to the main topic.
 *
 * <p>Each send waits until the broker has the record ({@code acks=all}, idempotent
 * producer). If that wait fails, the caller must not commit the consumer offset:
 * the event stays on the topic it was read from and is delivered again. A crash
 * after the broker accepted the publish and before the offset commit can publish
 * a duplicate to the retry topic or the DLT. That duplicate is visible and safe.
 * Losing the event, or dead-lettering one we could not publish, is not.
 *
 * <p>See docs/concepts.md, "The dead letter topic".
 */
@Component
public class FailurePublisher {

    private static final long SEND_TIMEOUT_SECONDS = 15;

    private final KafkaTemplate<String, String> kafka;
    private final EmailServiceProperties properties;
    private final RetrySchedule schedule;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final ObjectProvider<Tracer> tracer;
    private final ObjectProvider<Propagator> propagator;

    /**
     * @param kafka producer; {@code acks=all} and idempotence come from configuration
     * @param properties topic names
     * @param schedule delay and jitter for the due-time header
     * @param objectMapper reads the priority field without changing the body
     * @param clock source of "now" for the due time and the dead-letter timestamp
     * @param tracer current span, when tracing is on; empty when it is not
     * @param propagator writes {@code traceparent} onto the outgoing record
     */
    public FailurePublisher(
            KafkaTemplate<String, String> kafka,
            EmailServiceProperties properties,
            RetrySchedule schedule,
            ObjectMapper objectMapper,
            Clock clock,
            ObjectProvider<Tracer> tracer,
            ObjectProvider<Propagator> propagator) {
        this.kafka = kafka;
        this.properties = properties;
        this.schedule = schedule;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * Puts the original event on the next retry topic. The row stays {@code PENDING}.
     * The due time is now plus the topic's delay, moved by jitter.
     *
     * @param key event id, or null when the event had no usable id (not used for retries)
     * @param value original JSON body
     * @param retryTopic which of the three retry topics
     * @param attempt retry publishes including this one
     * @param originalTopic main topic the publisher used
     * @param failure why this attempt failed
     */
    public void publishRetry(
            String key,
            String value,
            String retryTopic,
            int attempt,
            String originalTopic,
            ClassifiedFailure failure) {
        Instant due = schedule.dueAt(schedule.delayOf(retryTopic), clock.instant());
        Headers headers = failureHeaders(attempt, originalTopic, failure);
        headers.add(FailureHeaders.DUE_AT, FailureHeaders.utf8(Long.toString(due.toEpochMilli())));
        send(retryTopic, key, value, headers);
    }

    /**
     * Puts the event on {@code email.retry.30s} because the publishing service is
     * over its share. This is not a failure. The attempt header is copied when the
     * event already had one, and it is not increased. No failure reason, bucket,
     * or dead-letter header is set. The retry listener waits out the 30-second
     * delay and republishes to the main topic for the body's priority. The status
     * row stays {@code PENDING}.
     *
     * @param key event id
     * @param value original JSON body
     * @param retryTopic the 30-second retry topic
     * @param originalTopic main topic the record was read from
     * @param inbound headers already on the record; an existing attempt is kept
     */
    public void publishDeferral(
            String key, String value, String retryTopic, String originalTopic, Headers inbound) {
        Instant due = schedule.dueAt(schedule.delayOf(retryTopic), clock.instant());
        Headers headers = new RecordHeaders();
        String attempt = FailureHeaders.read(inbound, FailureHeaders.ATTEMPT);
        if (attempt != null) {
            headers.add(FailureHeaders.ATTEMPT, FailureHeaders.utf8(attempt));
        }
        headers.add(FailureHeaders.ORIGINAL_TOPIC, FailureHeaders.utf8(originalTopic));
        headers.add(FailureHeaders.DEFERRAL, FailureHeaders.utf8("fairness"));
        headers.add(FailureHeaders.DUE_AT, FailureHeaders.utf8(Long.toString(due.toEpochMilli())));
        send(retryTopic, key, value, headers);
    }

    /**
     * Puts the original event on the dead letter topic. Call this before marking
     * the status row {@code FAILED}. If the process dies after this publish and
     * before the offset commit, a redelivery may publish a second DLT record.
     * The row is still updated on the redelivery. The event is not lost.
     *
     * @param key original message key; may be null
     * @param value original JSON body
     * @param attempt retry publishes already done; zero when the first failure is permanent
     * @param originalTopic main topic the publisher used
     * @param failure why the event will not be sent
     */
    public void publishDeadLetter(
            String key, String value, int attempt, String originalTopic, ClassifiedFailure failure) {
        Headers headers = failureHeaders(attempt, originalTopic, failure);
        headers.add(
                FailureHeaders.DEAD_LETTERED_AT,
                FailureHeaders.utf8(Long.toString(clock.instant().toEpochMilli())));
        send(properties.getTopics().getDlt(), key, value, headers);
    }

    /**
     * Called by the retry consumer once the due time has passed. The event goes to
     * {@code email.events.high} when the body's priority is {@code high}, and to
     * the normal topic otherwise. It joins the back of that topic. The retry
     * headers except the due time travel with it, so the next failure knows which
     * retry has already been used.
     *
     * @param key message key
     * @param value original JSON body
     * @param inbound headers set when the event was published to the retry topic
     */
    public void republishToMain(String key, String value, Headers inbound) {
        String destination = "high".equals(priorityOf(value))
                ? properties.getTopics().getHigh()
                : properties.getTopics().getNormal();
        Headers headers = new RecordHeaders();
        for (Header header : inbound) {
            if (header.key().startsWith("email-")
                    && !FailureHeaders.DUE_AT.equals(header.key())
                    && !FailureHeaders.DEAD_LETTERED_AT.equals(header.key())) {
                headers.add(header.key(), header.value());
            }
        }
        send(destination, key, value, headers);
    }

    /**
     * High priority returns to the high topic so it is not stuck behind bulk mail.
     * A body that is not JSON, or that omits priority, is treated as normal. The
     * main consumer will reject a body that does not validate.
     */
    private String priorityOf(String value) {
        try {
            JsonNode node = objectMapper.readTree(value);
            if (node != null && node.isObject() && node.hasNonNull("priority")) {
                return node.get("priority").asText();
            }
        } catch (JsonProcessingException ex) {
            return "normal";
        }
        return "normal";
    }

    /** Retry and dead-letter headers. The JSON body stays the publisher's event. */
    private static Headers failureHeaders(int attempt, String originalTopic, ClassifiedFailure failure) {
        Headers headers = new RecordHeaders();
        headers.add(FailureHeaders.ATTEMPT, FailureHeaders.utf8(Integer.toString(attempt)));
        headers.add(FailureHeaders.REASON, FailureHeaders.utf8(failure.reason()));
        headers.add(FailureHeaders.BUCKET, FailureHeaders.utf8(failure.bucket().name()));
        headers.add(FailureHeaders.KIND, FailureHeaders.utf8(failure.kind().name()));
        headers.add(FailureHeaders.ORIGINAL_TOPIC, FailureHeaders.utf8(originalTopic));
        if (failure.smtpReplyCode() != null) {
            headers.add(FailureHeaders.SMTP_REPLY, FailureHeaders.utf8(Integer.toString(failure.smtpReplyCode())));
        }
        return headers;
    }

    /**
     * Blocks until the broker acknowledges the record. An exception here is an
     * infrastructure failure: the caller leaves the consumer offset uncommitted.
     */
    private void send(String topic, String key, String value, Headers headers) {
        // Trace context travels in Kafka headers, not the body. The current span
        // is the consumer that is handling this event, so a retry and a later
        // send stay on the publisher's trace. W3C calls that header traceparent.
        Tracer currentTracer = tracer.getIfAvailable();
        Propagator currentPropagator = propagator.getIfAvailable();
        if (currentTracer != null && currentPropagator != null && currentTracer.currentSpan() != null) {
            currentPropagator.inject(currentTracer.currentSpan().context(), headers, (carrier, header, headerValue) -> {
                carrier.remove(header);
                carrier.add(header, headerValue.getBytes(StandardCharsets.UTF_8));
            });
        }
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, value, headers);
        try {
            SendResult<String, String> result = kafka.send(record).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (result == null) {
                throw new IllegalStateException("publish to " + topic + " returned no result");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing to " + topic, ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("publish to " + topic + " failed", cause);
        } catch (TimeoutException ex) {
            throw new IllegalStateException(
                    "publish to " + topic + " was not acknowledged within " + SEND_TIMEOUT_SECONDS + "s", ex);
        }
    }
}
