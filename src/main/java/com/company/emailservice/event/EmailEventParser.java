package com.company.emailservice.event;

import com.company.emailservice.config.EmailServiceProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Turns a Kafka message into either a sendable email or a reason to mark it failed.
 *
 * <p>The schema file is the one in the design. Draft 2020-12 treats {@code format}
 * as a comment unless the caller asks for assertions, so address format would not
 * actually be checked. This parser turns format assertions on, because the design
 * says address format is our job.
 *
 * <p>Rules the schema cannot express (recipient total, body size, the declared
 * attachment total, the Kafka key, priority against this topic) are checked in
 * code after the schema passes. Template mode is a valid event: the content
 * carries the template id, the version and the data, and the subject is filled
 * in later, after the dedupe claim. Attachments are references only
 * (the claim check pattern, see {@link AttachmentRef}).
 * The bytes are downloaded later, after the dedupe claim.
 */
@Component
public class EmailEventParser {

    /** Matches {@code event_id VARCHAR(128)} and the schema's {@code maxLength}. */
    private static final int MAX_ID_LENGTH = 128;

    /** Matches {@code source_service VARCHAR(64)} and the schema's {@code maxLength}. */
    private static final int MAX_SOURCE_LENGTH = 64;

    /** Keeps a huge schema report from filling the status row and the log. */
    private static final int MAX_REASON_LENGTH = 4_000;

    private final ObjectMapper objectMapper;
    private final EmailServiceProperties properties;
    private final Schema schema;

    /**
     * Loads the schema once. A broken schema file fails startup rather than failing
     * every event later with a confusing message.
     *
     * @param objectMapper Spring's mapper, used only to walk the payload
     * @param properties limits and topic names for the code rules
     */
    public EmailEventParser(ObjectMapper objectMapper, EmailServiceProperties properties) {
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.schema = loadSchema();
    }

    /**
     * Parses a message read from the normal topic. Same as
     * {@link #parse(String, String, String)} with the configured normal topic, so a
     * {@code high} priority on this path is still a permanent mismatch.
     *
     * @param key the Kafka message key
     * @param payload the JSON value
     * @return a sendable email or a failure
     */
    public IncomingEmail parse(String key, String payload) {
        return parse(key, payload, properties.topics.normal);
    }

    /**
     * Parses one message from a known topic. The priority field has to match that
     * topic: {@code high} is legal only on the high-priority topic, which slice 8
     * will consume. This slice's retry path calls the processor with that topic
     * name when a test or a later listener hands it a high-priority event.
     *
     * @param key the Kafka message key; the contract says this is the event id
     * @param payload the JSON value; may be null or garbage
     * @param sourceTopic the topic the record was read from
     * @return a sendable email or a failure, with a storage id when one can be chosen
     */
    public IncomingEmail parse(String key, String payload, String sourceTopic) {
        if (payload == null || payload.isBlank()) {
            return unreadable(key, "event is not valid JSON");
        }
        JsonNode node;
        try {
            node = objectMapper.readTree(payload);
        } catch (JsonProcessingException ex) {
            return unreadable(key, "event is not valid JSON");
        }
        if (node == null || !node.isObject()) {
            return unreadable(key, "event must be a JSON object");
        }

        String eventId = text(node.get("eventId"));
        String source = sourceService(node);
        String correlationId = limited(text(node.get("correlationId")), MAX_ID_LENGTH);
        String storageId = storageId(eventId, key);

        List<Error> schemaErrors = schema.validate(payload, InputFormat.JSON, context ->
                context.executionConfig(config -> config.formatAssertionsEnabled(true)));
        if (!schemaErrors.isEmpty()) {
            String reason = schemaErrors.stream().map(EmailEventParser::describe).reduce((a, b) -> a + "; " + b).orElse("invalid event");
            return new IncomingEmail(storageId, source, correlationId, cap(reason), null);
        }

        String ruleFailure = codeRules(node, key, eventId, sourceTopic);
        if (ruleFailure != null) {
            return new IncomingEmail(storageId, source, correlationId, ruleFailure, null);
        }

        boolean templateMode = node.hasNonNull("templateId");
        Map<String, Object> data = null;
        String subject = null;
        String bodyHtml = null;
        String bodyText = null;
        String templateId = null;
        Integer templateVersion = null;
        if (templateMode) {
            // The subject is filled in after the dedupe claim. A duplicate whose row
            // is already terminal never reaches that render.
            templateId = node.get("templateId").asText();
            templateVersion = node.get("templateVersion").asInt();
            data = objectMapper.convertValue(node.get("data"), new TypeReference<Map<String, Object>>() {});
        } else {
            subject = node.get("subject").asText();
            bodyHtml = node.get("bodyHtml").asText();
            bodyText = text(node.get("bodyText"));
        }
        EmailContent content = new EmailContent(
                eventId,
                node.get("sourceService").asText(),
                correlationId,
                text(node.get("from")),
                strings(node, "to"),
                strings(node, "cc"),
                strings(node, "bcc"),
                subject,
                bodyHtml,
                bodyText,
                node.hasNonNull("priority") ? node.get("priority").asText() : "normal",
                attachments(node),
                templateId,
                templateVersion,
                data);
        return new IncomingEmail(eventId, content.sourceService(), correlationId, null, content);
    }

    /**
     * Rules that run only after the schema has passed, so each check can trust the
     * types. The first failure wins, which keeps the stored reason about one problem.
     *
     * @return a failure reason, or null when the event can be sent
     */
    private String codeRules(JsonNode node, String key, String eventId, String sourceTopic) {
        // The key is how Kafka chooses the partition. It has to be the event id so a
        // redelivery of the same event stays on the same partition and hits the same
        // status row. A mismatch is a permanent failure; we still store the row under
        // the event id from the body.
        if (key == null || !key.equals(eventId)) {
            return "Kafka message key must equal eventId";
        }

        int recipients = strings(node, "to").size() + strings(node, "cc").size() + strings(node, "bcc").size();
        if (recipients > properties.limits.maxRecipients) {
            return "total of to, cc and bcc is " + recipients + ", the maximum is " + properties.limits.maxRecipients;
        }

        JsonNode html = node.get("bodyHtml");
        if (html != null && html.isTextual()) {
            int bytes = html.asText().getBytes(StandardCharsets.UTF_8).length;
            if (bytes > properties.limits.maxBodyBytes) {
                return "bodyHtml is " + bytes + " bytes, the maximum is " + properties.limits.maxBodyBytes + " (500 KB)";
            }
        }

        long attachmentBytes = attachmentBytes(node);
        if (attachmentBytes > properties.limits.maxAttachmentsTotalBytes) {
            return "attachments total " + attachmentBytes + " bytes, the maximum is "
                    + properties.limits.maxAttachmentsTotalBytes + " (20 MB)";
        }

        // Priority has to match the topic. A missing priority means normal, so it
        // belongs on the normal topic. High on the normal topic would jump the queue
        // the high topic exists to protect. The high topic is consumed in a later slice;
        // a retry of a high event is routed back there by the retry listener.
        String priority = node.hasNonNull("priority") ? node.get("priority").asText() : "normal";
        String expected = properties.topics.high.equals(sourceTopic) ? "high" : "normal";
        if (!expected.equals(priority)) {
            return "priority " + priority + " does not match topic " + sourceTopic;
        }
        return null;
    }

    /**
     * Sums declared {@code sizeBytes}. A missing size adds nothing here; the
     * store compares the real object to the cap and, when the field is present,
     * to this number. An overstated total fails here, before any download.
     */
    private static long attachmentBytes(JsonNode node) {
        JsonNode attachments = node.get("attachments");
        if (attachments == null || !attachments.isArray()) {
            return 0L;
        }
        long total = 0L;
        for (JsonNode attachment : attachments) {
            JsonNode size = attachment.get("sizeBytes");
            if (size != null && size.isIntegralNumber()) {
                total += size.asLong();
            }
        }
        return total;
    }

    /**
     * A payload we could not read as an object. The key is the only id we might have.
     */
    private static IncomingEmail unreadable(String key, String reason) {
        String storageId = usable(key) ? key : null;
        return new IncomingEmail(storageId, "unknown", null, reason, null);
    }

    /**
     * Prefers the event id from the body. Falls back to the key so a schema failure
     * that omitted the id can still be recorded when the publisher set the key.
     */
    private static String storageId(String eventId, String key) {
        if (usable(eventId)) {
            return eventId;
        }
        if (usable(key)) {
            return key;
        }
        return null;
    }

    /**
     * @return true when the value fits the primary-key column
     */
    private static boolean usable(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_ID_LENGTH;
    }

    /**
     * Publisher name for the status row. Invalid events often lack one; the column
     * is NOT NULL, so those rows are stored as {@code unknown} rather than rejected
     * with no record at all.
     */
    private static String sourceService(JsonNode node) {
        String value = text(node.get("sourceService"));
        if (value == null || value.isBlank()) {
            return "unknown";
        }
        return value.length() <= MAX_SOURCE_LENGTH ? value : value.substring(0, MAX_SOURCE_LENGTH);
    }

    /**
     * Textual fields only. A number or object in an optional field is treated as
     * absent here; the schema has already rejected it when the types matter.
     */
    private static String text(JsonNode node) {
        if (node == null || node.isNull() || !node.isTextual()) {
            return null;
        }
        return node.asText();
    }

    /**
     * Drops a correlation id that would not fit the column. Losing an oversized
     * reference is better than failing the insert and blocking the partition.
     */
    private static String limited(String value, int max) {
        if (value == null || value.length() <= max) {
            return value;
        }
        return value.substring(0, max);
    }

    /**
     * Attachment references after the schema has accepted the array. The bytes
     * are not copied. An empty or missing array is an empty list, never null.
     */
    private static List<AttachmentRef> attachments(JsonNode node) {
        JsonNode array = node.get("attachments");
        if (array == null || !array.isArray() || array.isEmpty()) {
            return List.of();
        }
        List<AttachmentRef> refs = new ArrayList<>();
        for (JsonNode item : array) {
            JsonNode size = item.get("sizeBytes");
            Long sizeBytes = size != null && size.isIntegralNumber() ? size.asLong() : null;
            refs.add(new AttachmentRef(
                    item.get("bucket").asText(),
                    item.get("key").asText(),
                    item.get("fileName").asText(),
                    text(item.get("contentType")),
                    sizeBytes));
        }
        return List.copyOf(refs);
    }

    /**
     * Reads one address array. Missing and non-arrays become an empty list so the
     * recipient total can add the three lists without null checks.
     */
    private static List<String> strings(JsonNode node, String field) {
        JsonNode array = node.get(field);
        if (array == null || !array.isArray()) {
            return List.of();
        }
        List<String> values = new ArrayList<>();
        for (JsonNode item : array) {
            if (item.isTextual()) {
                values.add(item.asText());
            }
        }
        return List.copyOf(values);
    }

    /**
     * Formats one schema error as "location: message", using {@code $} for the
     * document root. The library's own toString leaves the root location empty,
     * which would store a reason starting with ": ".
     *
     * @param error one schema validation error
     * @return a readable, single-line reason
     */
    private static String describe(Error error) {
        String location = String.valueOf(error.getInstanceLocation());
        if (location.isEmpty()) {
            location = "$";
        }
        return location + ": " + error.getMessage();
    }

    /**
     * @param reason a schema report that may be very long
     * @return the reason, cut off so it stays readable in the status row
     */
    private static String cap(String reason) {
        if (reason.length() <= MAX_REASON_LENGTH) {
            return reason;
        }
        return reason.substring(0, MAX_REASON_LENGTH);
    }

    /**
     * Reads the schema resource and compiles it against the 2020-12 dialect.
     * External schema URLs are not fetched; the dialect is the one shipped in the library.
     */
    private static Schema loadSchema() {
        String text;
        try (InputStream in = EmailEventParser.class.getResourceAsStream("/schemas/email-event.schema.json")) {
            if (in == null) {
                throw new IllegalStateException("email-event.schema.json is missing from the classpath");
            }
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException ex) {
            throw new IllegalStateException("could not read email-event.schema.json", ex);
        }
        SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
        return registry.getSchema(text, InputFormat.JSON);
    }
}
