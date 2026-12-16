package com.company.emailservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.mail.BodyPart;
import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;

/**
 * JSON events and mailbox helpers shared by the delivery test.
 *
 * <p>Each builder is one scenario from the slice: a valid full-content message,
 * or one broken rule. The event id in the JSON is the Kafka key the test publishes.
 */
final class EmailEventFixtures {

    private EmailEventFixtures() {
        // Static helpers only.
    }

    /**
     * A valid full-content event with no {@code from}, so the default sender is used.
     *
     * @param mapper mapper used to build the object
     * @param eventId event id and, in the test, the Kafka key
     * @param html HTML body, already the size and shape the scenario wants
     * @return compact JSON
     */
    static String fullContent(ObjectMapper mapper, String eventId, String html) throws Exception {
        ObjectNode node = base(mapper, eventId);
        node.putArray("to").add("ganesh@example.com");
        node.put("subject", "Subject " + eventId);
        node.put("bodyHtml", html);
        return mapper.writeValueAsString(node);
    }

    /**
     * Schema failure: {@code to} is required and missing.
     *
     * @param mapper mapper used to build the object
     * @return JSON with no recipients
     */
    static String missingTo(ObjectMapper mapper) {
        ObjectNode node = base(mapper, "invalid-missing-to");
        node.put("subject", "Missing recipient");
        node.put("bodyHtml", "<p>Hi</p>");
        return node.toString();
    }

    /**
     * Schema failure: template fields and full-content fields together.
     * The schema's {@code oneOf} allows exactly one of those modes.
     *
     * @param mapper mapper used to build the object
     * @return JSON that matches neither content mode
     */
    static String bothModes(ObjectMapper mapper) {
        ObjectNode node = base(mapper, "invalid-both-modes");
        node.putArray("to").add("ganesh@example.com");
        node.put("subject", "Both");
        node.put("bodyHtml", "<p>Hi</p>");
        node.put("templateId", "order-shipped");
        node.put("templateVersion", 1);
        node.putObject("data").put("name", "Ganesh");
        return node.toString();
    }

    /**
     * Code-rule failure: 30 To addresses and 21 Cc addresses. Each list is within
     * the schema's own cap of 50. The total, 51, is not.
     *
     * @param mapper mapper used to build the object
     * @return JSON with 51 recipients
     */
    static String tooManyRecipients(ObjectMapper mapper) {
        ObjectNode node = base(mapper, "invalid-too-many-recipients");
        var to = node.putArray("to");
        for (int i = 0; i < 30; i++) {
            to.add("to" + i + "@example.com");
        }
        var cc = node.putArray("cc");
        for (int i = 0; i < 21; i++) {
            cc.add("cc" + i + "@example.com");
        }
        node.put("subject", "Too many");
        node.put("bodyHtml", "<p>Hi</p>");
        return node.toString();
    }

    /**
     * Code-rule failure: the HTML is one byte past 500 KB (512000 bytes).
     * The characters are ASCII, so the byte length equals the character length.
     *
     * @param mapper mapper used to build the object
     * @return JSON whose bodyHtml is 512001 bytes
     */
    static String hugeBody(ObjectMapper mapper) {
        ObjectNode node = base(mapper, "invalid-body-too-large");
        node.putArray("to").add("ganesh@example.com");
        node.put("subject", "Too big");
        node.put("bodyHtml", "a".repeat(512_001));
        return node.toString();
    }

    /**
     * Reads the HTML part. A message with only HTML comes back as a string; one
     * with a plain-text alternative comes back as a multipart body.
     *
     * @param message the message GreenMail captured
     * @return the text/html part
     */
    static String htmlOf(MimeMessage message) throws Exception {
        Object content = message.getContent();
        if (content instanceof String text) {
            return text;
        }
        if (content instanceof MimeMultipart multipart) {
            for (int i = 0; i < multipart.getCount(); i++) {
                BodyPart part = multipart.getBodyPart(i);
                if (part.isMimeType("text/html")) {
                    return (String) part.getContent();
                }
            }
        }
        throw new MessagingException("no text/html part");
    }

    /**
     * Fields every fixture shares.
     */
    private static ObjectNode base(ObjectMapper mapper, String eventId) {
        ObjectNode node = mapper.createObjectNode();
        node.put("eventId", eventId);
        node.put("sourceService", "order-service");
        node.put("schemaVersion", 1);
        return node;
    }
}
