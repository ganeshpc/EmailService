package com.company.emailservice.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.EmailServiceProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

/**
 * The raw attachment total is 17 MB. The mail server rejects a message over
 * 25 MB as transmitted, and base64 plus line breaks inflate the bytes by about
 * 37 percent, so a larger raw cap would go over that limit on the wire.
 */
class AttachmentTotalCapTest {

    /** 17 * 1024 * 1024. The per-file cap stays 10 MB, so the total is two files. */
    private static final long SEVENTEEN_MB = 17L * 1024 * 1024;

    private final EmailEventParser parser =
            new EmailEventParser(new ObjectMapper(), new EmailServiceProperties());

    /**
     * Scenario: declared sizes add up to exactly 17 MB, and to one byte more.
     * Expected: the exact total is sendable. One extra byte is a permanent
     * validation failure that names both the actual total and the cap.
     */
    @Test
    void seventeenMegabytesPassesAndOneByteOverFails() {
        IncomingEmail exact = parser.parse("cap-exact", event("cap-exact", SEVENTEEN_MB));
        IncomingEmail over = parser.parse("cap-over", event("cap-over", SEVENTEEN_MB + 1));

        assertThat(exact.sendable()).isTrue();
        assertThat(exact.failureReason()).isNull();
        assertThat(over.sendable()).isFalse();
        assertThat(over.failureReason())
                .contains("17825793")
                .contains("17825792")
                .contains("17 MB");
    }

    /**
     * Two files, each at or under the 10 MB schema cap. {@code total} is their sum.
     */
    private static String event(String eventId, long total) {
        long first = 10_485_760L;
        long second = total - first;
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,\
                "to":["ganesh@example.com"],"subject":"Subject","bodyHtml":"<p>Hi</p>",\
                "attachments":[\
                {"bucket":"email-attachments","key":"order-service/a.bin","fileName":"a.bin","sizeBytes":%d},\
                {"bucket":"email-attachments","key":"order-service/b.bin","fileName":"b.bin","sizeBytes":%d}]}\
                """.formatted(eventId, first, second);
    }
}
