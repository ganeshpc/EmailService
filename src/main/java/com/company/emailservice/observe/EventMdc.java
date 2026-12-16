package com.company.emailservice.observe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.MDC;

/**
 * Puts the ids of the event being handled onto the logging thread.
 *
 * <p>MDC (mapped diagnostic context) is a small map that belongs to the current
 * thread. A log line written on that thread can include the map, so the line
 * carries the event id without every call passing it. The Kafka listener uses
 * the same thread for the next record. The map has to be cleared when handling
 * finishes, including when the method throws, or the next event would be logged
 * with the previous ids.
 *
 * <p>The four keys are {@code eventId}, {@code sourceService}, {@code correlationId}
 * and, when the event names a template, {@code templateId}.
 *
 * <p>See docs/concepts.md, "MDC logging context".
 */
public final class EventMdc {

    public static final String EVENT_ID = "eventId";
    public static final String SOURCE_SERVICE = "sourceService";
    public static final String CORRELATION_ID = "correlationId";
    public static final String TEMPLATE_ID = "templateId";

    /** Not constructed. The helpers are static and hold no state. */
    private EventMdc() {
    }

    /**
     * Replaces whatever this thread had in the four keys.
     *
     * @param eventId dedupe key; empty when unknown
     * @param sourceService publisher; empty when unknown
     * @param correlationId publisher reference; empty when the event has none
     * @param templateId template id, or null when this is not template mode
     */
    public static void put(String eventId, String sourceService, String correlationId, String templateId) {
        MDC.put(EVENT_ID, eventId == null ? "" : eventId);
        MDC.put(SOURCE_SERVICE, sourceService == null ? "" : sourceService);
        MDC.put(CORRELATION_ID, correlationId == null ? "" : correlationId);
        if (templateId == null || templateId.isBlank()) {
            MDC.remove(TEMPLATE_ID);
        } else {
            MDC.put(TEMPLATE_ID, templateId);
        }
    }

    /**
     * Reads the four fields from a Kafka payload without validating it. A body
     * that is not an object still sets the key as the event id. The payload is
     * not logged.
     *
     * @param mapper Spring's mapper
     * @param key Kafka message key
     * @param payload JSON value; may be null or garbage
     */
    public static void putFromPayload(ObjectMapper mapper, String key, String payload) {
        String eventId = key;
        String source = "";
        String correlation = "";
        String template = null;
        try {
            JsonNode node = payload == null ? null : mapper.readTree(payload);
            if (node != null && node.isObject()) {
                if (node.path("eventId").isTextual()) {
                    eventId = node.get("eventId").asText();
                }
                if (node.path("sourceService").isTextual()) {
                    source = node.get("sourceService").asText();
                }
                if (node.path("correlationId").isTextual()) {
                    correlation = node.get("correlationId").asText();
                }
                if (node.path("templateId").isTextual()) {
                    template = node.get("templateId").asText();
                }
            }
        } catch (Exception ignored) {
            // The processor logs the validation failure. This map is only for context.
        }
        put(eventId, source, correlation, template);
    }

    /** Removes every MDC entry on this thread. */
    public static void clear() {
        MDC.clear();
    }
}
