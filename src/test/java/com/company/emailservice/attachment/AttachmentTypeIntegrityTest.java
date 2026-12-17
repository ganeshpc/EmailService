package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.send.SmtpEmailSender;
import com.company.emailservice.smtp.ScriptedSmtpServer;
import jakarta.mail.BodyPart;
import jakarta.mail.Session;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.simplejavamail.api.mailer.Mailer;
import org.simplejavamail.api.mailer.config.TransportStrategy;
import org.simplejavamail.mailer.MailerBuilder;

/**
 * Declared content types survive a real SMTP send.
 *
 * <p>Scenario: one message carries {@code text/plain} (LF only, then a trailing
 * byte that is not a newline), {@code text/csv}, {@code image/png} and
 * {@code application/pdf}, each base64, through {@link SmtpEmailSender}.
 * Expected: the decoded MIME part matches the file SHA-256, and the part's
 * Content-Type starts with the declared type.
 */
class AttachmentTypeIntegrityTest {

    /** A 1x1 PNG. The signature contains CR LF, so a text rewrite would change the hash. */
    private static final byte[] PNG = HexFormat.of().parseHex(
            "89504e470d0a1a0a0000000d4948445200000001000000010802000000907753"
                    + "de0000000c4944415408d763f8cfc00000000300010005fe02fe0000000049454e44ae426082");

    /**
     * Scenario: plain text, CSV, a PNG whose signature contains CR LF, and a PDF are sent
     * with declared types.
     * Expected: each part's Content-Type starts with the declared type, and the decoded
     * bytes match the file SHA-256.
     */
    @Test
    void declaredTypesArriveByteForByte() throws Exception {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put("note.txt", bytes("line1\nline2\n", 0xFF));
        files.put("rows.csv", bytes("a,b\n1,2\n", 0xFF));
        files.put("dot.png", PNG);
        files.put("slip.pdf", bytes("%PDF-1.4\n%\n", 0xFF));
        Map<String, String> types = Map.of(
                "note.txt", "text/plain",
                "rows.csv", "text/csv",
                "dot.png", "image/png",
                "slip.pdf", "application/pdf");

        ScriptedSmtpServer smtp = ScriptedSmtpServer.start();
        TransportStrategy.SMTP.setOpportunisticTLS(false);
        Mailer mailer = MailerBuilder.withSMTPServer("127.0.0.1", smtp.port())
                .withTransportStrategy(TransportStrategy.SMTP)
                .withConnectionPoolCoreSize(0)
                .withConnectionPoolMaxSize(1)
                .withProperty("mail.smtp.starttls.enable", "false")
                .withProperty("mail.smtp.starttls.required", "false")
                .buildMailer();
        Path dir = Files.createTempDirectory("es-att-types");
        try {
            List<StoredAttachment> attachments = new java.util.ArrayList<>();
            for (var entry : files.entrySet()) {
                Path path = dir.resolve(entry.getKey());
                Files.write(path, entry.getValue());
                attachments.add(new StoredAttachment(path.toFile(), entry.getKey(), types.get(entry.getKey())));
            }
            new SmtpEmailSender(mailer, new EmailServiceProperties()).send(
                    content(), "<p>Hi</p>", attachments,
                    "<00000000-0000-4000-8000-000000000002@companyname.com>");

            assertThat(smtp.messages()).hasSize(1);
            MimeMessage message = parse(smtp.messages().get(0));
            Map<String, BodyPart> parts = parts(message);
            for (var entry : files.entrySet()) {
                BodyPart part = parts.get(entry.getKey());
                assertThat(part).as(entry.getKey()).isNotNull();
                assertThat(part.getContentType().toLowerCase()).startsWith(types.get(entry.getKey()));
                assertThat(sha(part.getInputStream().readAllBytes())).isEqualTo(sha(entry.getValue()));
            }
        } finally {
            mailer.shutdownConnectionPool();
            smtp.close();
            delete(dir);
        }
    }

    /** Full-content event the typed attachments are sent with. */
    private static EmailContent content() {
        return new EmailContent(
                "types-1", "order-service", null, null,
                List.of("ganesh@example.com"), List.of(), List.of(),
                "Types", "<p>Hi</p>", null, "normal", List.of(), null, null, null);
    }

    /** UTF-8 text plus one trailing byte that is not a newline. */
    private static byte[] bytes(String text, int trailing) {
        byte[] prefix = text.getBytes(StandardCharsets.UTF_8);
        byte[] all = new byte[prefix.length + 1];
        System.arraycopy(prefix, 0, all, 0, prefix.length);
        all[prefix.length] = (byte) trailing;
        return all;
    }

    /** Parses a captured LF message as MIME, restoring CRLF first. */
    private static MimeMessage parse(String lfMessage) throws Exception {
        byte[] raw = lfMessage.replace("\n", "\r\n").getBytes(StandardCharsets.ISO_8859_1);
        return new MimeMessage(Session.getInstance(new Properties()), new ByteArrayInputStream(raw));
    }

    /** File name to body part for the message's attachments. */
    private static Map<String, BodyPart> parts(MimeMessage message) throws Exception {
        Map<String, BodyPart> found = new LinkedHashMap<>();
        if (message.getContent() instanceof MimeMultipart multi) {
            collect(multi, found);
        }
        return found;
    }

    /** Indexes named MIME parts, including parts nested in another multipart. */
    private static void collect(MimeMultipart multi, Map<String, BodyPart> found) throws Exception {
        for (int i = 0; i < multi.getCount(); i++) {
            BodyPart part = multi.getBodyPart(i);
            if (part.isMimeType("multipart/*")) {
                collect((MimeMultipart) part.getContent(), found);
            } else if (part.getFileName() != null) {
                found.put(part.getFileName(), part);
            }
        }
    }

    /** SHA-256 hex of these bytes. */
    private static String sha(byte[] body) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
    }

    /** Deletes a temp directory after the assertions have run. */
    private static void delete(Path dir) throws Exception {
        try (var walk = Files.walk(dir)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                    // The assertions have already run.
                }
            });
        }
    }
}
