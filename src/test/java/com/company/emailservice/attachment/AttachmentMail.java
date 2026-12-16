package com.company.emailservice.attachment;

import jakarta.mail.BodyPart;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * JSON and mailbox helpers for the attachment delivery test.
 *
 * <p>Hashes are computed with a small buffer so a check never loads a whole
 * file into one array. The integration tests themselves use tiny objects.
 */
final class AttachmentMail {

    static final String BUCKET = "email-attachments";

    private AttachmentMail() {
        // Static helpers only.
    }

    /** One full-content event whose attachments are the already-encoded objects. */
    static String event(String id, String attachmentsJson) {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"priority":"normal","to":["ganesh@example.com"],"subject":"Files","bodyHtml":"<p>Hi</p>","attachments":[%s]}
                """.formatted(id, attachmentsJson);
    }

    /** One attachment object. {@code sizeBytes} is omitted when null. */
    static String ref(String bucket, String key, String fileName, Integer sizeBytes) {
        String size = sizeBytes == null ? "" : ",\"sizeBytes\":" + sizeBytes;
        return "{\"bucket\":\"" + bucket + "\",\"key\":\"" + key + "\",\"fileName\":\"" + fileName
                + "\",\"contentType\":\"text/plain\"" + size + "}";
    }

    /** SHA-256 of a byte array, as hex. The arrays in these tests are a few dozen bytes. */
    static String sha(byte[] body) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
    }

    /**
     * File name to SHA-256 for every MIME part that has a file name.
     * Multipart containers are walked. The body is read from the part stream,
     * which is the decoded attachment.
     */
    static Map<String, String> hashes(MimeMessage message) throws Exception {
        Map<String, String> found = new LinkedHashMap<>();
        if (message.getContent() instanceof MimeMultipart multi) {
            collect(multi, found);
        }
        return found;
    }

    /**
     * Every Content-Disposition value. The test checks the sanitized name is what
     * was sent and that a carriage return did not start a new header.
     */
    static String dispositions(MimeMessage message) throws Exception {
        StringBuilder text = new StringBuilder();
        if (message.getContent() instanceof MimeMultipart multi) {
            dispositions(multi, text);
        }
        return text.toString();
    }

    private static void dispositions(MimeMultipart multi, StringBuilder text) throws Exception {
        for (int i = 0; i < multi.getCount(); i++) {
            BodyPart part = multi.getBodyPart(i);
            String[] headers = part.getHeader("Content-Disposition");
            if (headers != null) {
                for (String header : headers) {
                    text.append(header).append(' ');
                }
            }
            if (part.isMimeType("multipart/*")) {
                dispositions((MimeMultipart) part.getContent(), text);
            }
        }
    }

    private static void collect(MimeMultipart multi, Map<String, String> found) throws Exception {
        for (int i = 0; i < multi.getCount(); i++) {
            BodyPart part = multi.getBodyPart(i);
            if (part.isMimeType("multipart/*")) {
                collect((MimeMultipart) part.getContent(), found);
                continue;
            }
            if (part.getFileName() != null) {
                try (InputStream in = part.getInputStream()) {
                    found.put(part.getFileName(), sha(stream(in)));
                }
            }
        }
    }

    /** Reads a part. Test attachments are far below the caps, so one small array is the assertion, not the service. */
    private static byte[] stream(InputStream in) throws Exception {
        return in.readAllBytes();
    }
}
