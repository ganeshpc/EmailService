package com.company.emailservice.consumer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
import com.company.emailservice.send.SmtpEmailSender;
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.SendStatusRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.support.Acknowledgment;

/**
 * The offset commit is a line of code that runs only after the status write.
 * These tests lock that order without Kafka. The delivery test checks that a
 * real broker's committed offset moves once the row is SENT.
 */
class EmailEventProcessorTest {

    private static final String EVENT_ID = "offset-order-1";

    private SendStatusRepository statuses;
    private SmtpEmailSender sender;
    private Acknowledgment acknowledgment;
    private EmailEventProcessor processor;

    /**
     * Real parser and sanitizer, fake database and mailer. The parser has to accept
     * the fixture or the send path would never be reached.
     */
    @BeforeEach
    void setUp() {
        statuses = mock(SendStatusRepository.class);
        sender = mock(SmtpEmailSender.class);
        acknowledgment = mock(Acknowledgment.class);
        EmailEventParser parser = new EmailEventParser(new ObjectMapper(), new EmailServiceProperties());
        processor = new EmailEventProcessor(parser, statuses, new HtmlBodySanitizer(), sender);
        when(statuses.claim(anyString(), anyString(), any())).thenReturn(Claim.FRESH);
    }

    /**
     * Scenario: SMTP accepts the message and the PENDING row can be updated.
     * Expected: markSent runs, and only then is the offset acknowledged.
     */
    @Test
    void acknowledgesOnlyAfterStatusIsSent() {
        processor.process(EVENT_ID, validEvent(), acknowledgment);

        InOrder order = inOrder(statuses, acknowledgment);
        order.verify(statuses).markSent(EVENT_ID);
        order.verify(acknowledgment).acknowledge();
    }

    /**
     * Scenario: the mail server throws before accepting the message.
     * Expected: the row is not marked SENT, and the offset is not acknowledged,
     * so a redelivery can try again while the row is still PENDING.
     */
    @Test
    void doesNotAcknowledgeWhenSendFails() {
        org.mockito.Mockito.doThrow(new IllegalStateException("connection timed out for a@example.com"))
                .when(sender)
                .send(any(), anyString());

        assertThatThrownBy(() -> processor.process(EVENT_ID, validEvent(), acknowledgment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("smtp send failed");

        verify(statuses, never()).markSent(anyString());
        verify(acknowledgment, never()).acknowledge();
    }

    /**
     * Scenario: the status row is already SENT or FAILED.
     * Expected: nothing is sent, and the offset is still acknowledged because the
     * durable result already exists.
     */
    @Test
    void terminalStatusSkipsSendAndAcknowledges() {
        when(statuses.claim(anyString(), anyString(), any())).thenReturn(Claim.TERMINAL);

        processor.process(EVENT_ID, validEvent(), acknowledgment);

        verify(sender, never()).send(any(), anyString());
        verify(statuses, never()).markSent(anyString());
        verify(acknowledgment).acknowledge();
    }

    /**
     * A small full-content event. The key used by the tests equals the event id.
     */
    private static String validEvent() {
        return """
                {
                  "eventId": "%s",
                  "sourceService": "order-service",
                  "schemaVersion": 1,
                  "to": ["ganesh@example.com"],
                  "subject": "Hello",
                  "bodyHtml": "<p>Hello</p>"
                }
                """.formatted(EVENT_ID);
    }
}
