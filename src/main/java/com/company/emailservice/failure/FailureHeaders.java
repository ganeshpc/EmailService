package com.company.emailservice.failure;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/**
 * Kafka headers carried beside the event. The JSON body is the publisher's event,
 * unchanged, so it still validates. Retry state lives here instead.
 *
 * <p>Header values are UTF-8 strings. {@code email-attempt} is how many times the
 * event has already been published to a retry topic. The first failure publishes
 * to {@code email.retry.30s} with attempt {@code 1}. After the third retry topic
 * has been used, the next failure is dead-lettered with attempt {@code 3}.
 */
public final class FailureHeaders {

    /** Retry-topic publishes already done. On a retry record, the count includes that publish. */
    public static final String ATTEMPT = "email-attempt";

    /** Epoch millis when the retry consumer may republish to the main topic. Absent on the main topic. */
    public static final String DUE_AT = "email-due-at";

    /** Masked failure text. Not the email body. */
    public static final String REASON = "email-failure-reason";

    /** {@link FailureBucket} name. */
    public static final String BUCKET = "email-failure-bucket";

    /** {@link FailureKind} name. */
    public static final String KIND = "email-failure-kind";

    /** SMTP reply code, omitted when there was none. */
    public static final String SMTP_REPLY = "email-smtp-reply";

    /** Main topic the publisher used ({@code email.events.normal} or {@code email.events.high}). */
    public static final String ORIGINAL_TOPIC = "email-original-topic";

    /**
     * Present when the record was deferred for per-service fairness, not because
     * a send failed. The value is {@code fairness}. There is no attempt increment.
     */
    public static final String DEFERRAL = "email-deferral";

    /** Epoch millis when the event was published to the dead letter topic. DLT only. */
    public static final String DEAD_LETTERED_AT = "email-dead-lettered-at";

    /** Not constructed. Callers use the names and the static readers. */
    private FailureHeaders() {
        // Constants and header reads only.
    }

    /**
     * @param value header text
     * @return UTF-8 bytes for a Kafka header
     */
    public static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * @param headers record headers, never null
     * @param name header name
     * @return the last value, or null when the header is absent
     */
    public static String read(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        if (header == null || header.value() == null) {
            return null;
        }
        String text = new String(header.value(), StandardCharsets.UTF_8).trim();
        return text.isEmpty() ? null : text;
    }

    /**
     * @param headers record headers
     * @return retry publishes already done; a missing or unreadable header means zero
     */
    public static int attempt(Headers headers) {
        String text = read(headers, ATTEMPT);
        if (text == null) {
            return 0;
        }
        try {
            return Math.max(0, Integer.parseInt(text));
        } catch (NumberFormatException ex) {
            return 0;
        }
    }

    /**
     * @param headers record headers
     * @param sourceTopic topic this consumer is reading, used when the header is absent
     * @return the publisher's main topic
     */
    public static String originalTopic(Headers headers, String sourceTopic) {
        String original = read(headers, ORIGINAL_TOPIC);
        return original == null ? sourceTopic : original;
    }
}
