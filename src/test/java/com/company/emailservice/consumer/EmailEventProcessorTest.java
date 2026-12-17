package com.company.emailservice.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.when;

import com.company.emailservice.attachment.AttachmentStore;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.RetrySettings;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
import com.company.emailservice.failure.AttachmentTooLargeException;
import com.company.emailservice.failure.ClassifiedFailure;
import com.company.emailservice.failure.ObjectStorageException;
import com.company.emailservice.failure.FailureClassifier;
import com.company.emailservice.failure.FailurePublisher;
import com.company.emailservice.failure.RetrySchedule;
import com.company.emailservice.failure.SendFailureMonitor;
import com.company.emailservice.observe.EventSignals;
import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.FairnessSettings;
import com.company.emailservice.send.OutboundMail;
import com.company.emailservice.send.ServiceFairness;
import java.time.Clock;
import io.micrometer.observation.ObservationRegistry;
import com.company.emailservice.send.SendPermitUnavailableException;
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.Claimed;
import com.company.emailservice.status.SendStatusRepository;
import com.company.emailservice.template.RenderedEmail;
import com.company.emailservice.template.TemplateRenderer;
import com.company.emailservice.failure.TemplateException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.support.Acknowledgment;

/**
 * The offset commit is a line of code that runs only after the status write and,
 * on a failure, only after the retry or dead-letter publish. These tests lock
 * that order without Kafka. The delivery and failure tests check a real broker.
 */
class EmailEventProcessorTest {

    private static final String EVENT_ID = "offset-order-1";

    /** The id the fake claim returns. The processor must hand this same value to SMTP. */
    private static final String MESSAGE_ID = "<11111111-1111-4111-8111-111111111111@companyname.com>";

    private SendStatusRepository statuses;
    private AttachmentStore attachments;
    private TemplateRenderer templates;
    private OutboundMail sender;
    private FailurePublisher publisher;
    private Acknowledgment acknowledgment;
    private EmailEventProcessor processor;

    /**
     * Real parser, classifier and schedule. Fake database, mailer and publisher.
     * The parser has to accept the fixture or the send path would never be reached.
     */
    @BeforeEach
    void setUp() {
        statuses = mock(SendStatusRepository.class);
        attachments = mock(AttachmentStore.class);
        templates = mock(TemplateRenderer.class);
        sender = mock(OutboundMail.class);
        publisher = mock(FailurePublisher.class);
        acknowledgment = mock(Acknowledgment.class);
        EmailServiceProperties properties = new EmailServiceProperties();
        EmailEventParser parser = new EmailEventParser(new ObjectMapper(), properties);
        processor = new EmailEventProcessor(
                parser,
                statuses,
                new HtmlBodySanitizer(),
                templates,
                attachments,
                sender,
                new ServiceFairness(CapacityPlan.from(new CapacitySettings()), new FairnessSettings(), Clock.systemUTC()),
                new FailureClassifier(),
                publisher,
                new RetrySchedule(properties, new RetrySettings()),
                mock(SendFailureMonitor.class),
                properties,
                mock(EventSignals.class),
                ObservationRegistry.NOOP);
        when(statuses.claim(anyString(), anyString(), any())).thenReturn(new Claimed(Claim.FRESH, MESSAGE_ID));
        when(attachments.fetch(any(), any())).thenReturn(java.util.List.of());
    }

    /**
     * Scenario: SMTP accepts the message and the PENDING row can be updated.
     * Expected: markSent runs, and only then is the offset acknowledged. Nothing
     * is published to a retry topic or the dead letter topic.
     */
    @Test
    void acknowledgesOnlyAfterStatusIsSent() {
        processor.process(EVENT_ID, validEvent(), acknowledgment);

        InOrder order = inOrder(statuses, acknowledgment);
        order.verify(statuses).markSent(EVENT_ID);
        order.verify(acknowledgment).acknowledge();
        verify(publisher, never()).publishRetry(any(), any(), any(), anyInt(), any(), any());
        verify(publisher, never()).publishDeadLetter(any(), any(), anyInt(), any(), any());
    }

    /**
     * Scenario: the mail server throws a connection timeout before accepting.
     * Expected: the failure is temporary, so the event is published to the first
     * retry topic and only then is the offset acknowledged. The row is not marked
     * SENT or FAILED; it stays PENDING for the retry.
     */
    @Test
    void temporaryFailurePublishesRetryThenAcknowledges() {
        doThrow(new IllegalStateException("connection timed out for a@example.com"))
                .when(sender)
                .send(any(), anyString(), any(), any());

        processor.process(EVENT_ID, validEvent(), acknowledgment);

        InOrder order = inOrder(publisher, acknowledgment);
        order.verify(publisher).publishRetry(
                eq(EVENT_ID), anyString(), eq("email.retry.30s"), eq(1), eq("email.events.normal"), any());
        order.verify(acknowledgment).acknowledge();
        verify(statuses, never()).markSent(anyString());
        verify(statuses, never()).markFailed(anyString(), any());
    }

    /**
     * Scenario: the retry publish itself fails because Kafka did not acknowledge.
     * Expected: the offset is not acknowledged and the row is not marked FAILED.
     * The error handler will deliver the same record again.
     */
    @Test
    void retryPublishFailureDoesNotAcknowledge() {
        doThrow(new IllegalStateException("connection timed out"))
                .when(sender)
                .send(any(), anyString(), any(), any());
        doThrow(new TimeoutException("broker"))
                .when(publisher)
                .publishRetry(any(), any(), any(), anyInt(), any(), any());

        assertThatThrownBy(() -> processor.process(EVENT_ID, validEvent(), acknowledgment))
                .isInstanceOf(TimeoutException.class);

        verify(acknowledgment, never()).acknowledge();
        verify(statuses, never()).markFailed(anyString(), any());
        verify(statuses, never()).markSent(anyString());
    }

    /**
     * Scenario: the database rejects the SENT update.
     * Expected: the offset is not acknowledged and the event is not dead-lettered.
     * A database outage must redeliver, not drop the email.
     */
    @Test
    void databaseFailureDoesNotDeadLetterOrAcknowledge() {
        doThrow(new DataAccessResourceFailureException("db down")).when(statuses).markSent(EVENT_ID);

        assertThatThrownBy(() -> processor.process(EVENT_ID, validEvent(), acknowledgment))
                .isInstanceOf(DataAccessResourceFailureException.class);

        verify(acknowledgment, never()).acknowledge();
        verify(publisher, never()).publishDeadLetter(any(), any(), anyInt(), any(), any(ClassifiedFailure.class));
    }

    /**
     * Scenario: the body is not a valid event, but the key can be stored.
     * Expected: the dead letter publish happens, then the row is marked FAILED,
     * then the offset is acknowledged. No mail is sent.
     */
    @Test
    void permanentValidationDeadLettersBeforeMarkingFailed() {
        processor.process(EVENT_ID, "{}", acknowledgment);

        InOrder order = inOrder(publisher, statuses, acknowledgment);
        order.verify(publisher).publishDeadLetter(eq(EVENT_ID), eq("{}"), eq(0), eq("email.events.normal"), any());
        order.verify(statuses).markFailed(eq(EVENT_ID), anyString());
        order.verify(acknowledgment).acknowledge();
        verify(sender, never()).send(any(), anyString(), any(), any());
    }

    /**
     * Scenario: the rate limiter does not grant a permit.
     * Expected: the status row is not inserted, nothing is published, and the offset
     * is not acknowledged. The event stays on the topic.
     */
    @Test
    void permitTimeoutDoesNotChangeStatusOrPublish() {
        org.mockito.Mockito.doThrow(new SendPermitUnavailableException("no permit"))
                .when(sender)
                .ensureCapacity(any());

        assertThatThrownBy(() -> processor.process(EVENT_ID, validEvent(), acknowledgment))
                .isInstanceOf(SendPermitUnavailableException.class);

        verify(statuses, never()).claim(anyString(), anyString(), any());
        verify(acknowledgment, never()).acknowledge();
        verify(publisher, never()).publishRetry(any(), any(), any(), anyInt(), any(), any());
        verify(publisher, never()).publishDeadLetter(any(), any(), anyInt(), any(), any());
    }

    /**
     * Scenario: the status row is already SENT or FAILED.
     * Expected: nothing is sent, and the offset is still acknowledged because the
     * durable result already exists.
     */
    @Test
    void terminalStatusSkipsSendAndAcknowledges() {
        when(statuses.claim(anyString(), anyString(), any())).thenReturn(new Claimed(Claim.TERMINAL, null));

        processor.process(EVENT_ID, validEvent(), acknowledgment);

        verify(sender, never()).send(any(), anyString(), any(), any());
        verify(attachments, never()).fetch(any(), any());
        verify(templates, never()).render(any(), any(), anyInt(), any());
        verify(statuses, never()).markSent(anyString());
        verify(publisher, never()).publishDeadLetter(any(), any(), anyInt(), any(), any());
        verify(acknowledgment).acknowledge();
    }

    /**
     * Scenario: a new event is sendable.
     * Expected: the status claim happens, then the attachment download, then SMTP.
     * A duplicate returns before the download. This test locks the successful order.
     */
    @Test
    void downloadsAfterTheClaimAndBeforeSend() {
        processor.process(EVENT_ID, validEvent(), acknowledgment);

        InOrder order = inOrder(statuses, attachments, sender);
        order.verify(statuses).claim(anyString(), anyString(), any());
        order.verify(attachments).fetch(any(), eq("order-service"));
        order.verify(sender).send(any(), anyString(), any(), eq(MESSAGE_ID));
    }

    /**
     * Scenario: S3 cannot be read (missing object, access denied, or the network).
     * Expected: temporary, so the event goes to the first retry topic and the row
     * stays PENDING. SMTP is not called, so this cannot open the circuit breaker.
     */
    @Test
    void storageFailureRetriesWithoutSending() {
        org.mockito.Mockito.doThrow(new ObjectStorageException("NoSuchKey", null))
                .when(attachments)
                .fetch(any(), any());

        processor.process(EVENT_ID, validEvent(), acknowledgment);

        verify(publisher).publishRetry(
                eq(EVENT_ID), anyString(), eq("email.retry.30s"), eq(1), eq("email.events.normal"), any());
        verify(acknowledgment).acknowledge();
        verify(sender, never()).send(any(), anyString(), any(), any());
        verify(statuses, never()).markFailed(anyString(), any());
        verify(statuses, never()).markSent(anyString());
    }

    /**
     * Scenario: the object is over the per-file cap.
     * Expected: permanent. Dead letter, then FAILED. No SMTP send.
     */
    @Test
    void oversizedAttachmentIsDeadLettered() {
        org.mockito.Mockito.doThrow(new AttachmentTooLargeException(
                        "attachment note.txt is 40 bytes, the maximum per file is 32"))
                .when(attachments)
                .fetch(any(), any());

        processor.process(EVENT_ID, validEvent(), acknowledgment);

        InOrder order = inOrder(publisher, statuses, acknowledgment);
        order.verify(publisher).publishDeadLetter(eq(EVENT_ID), anyString(), eq(0), eq("email.events.normal"), any());
        order.verify(statuses).markFailed(eq(EVENT_ID), contains("per file"));
        order.verify(acknowledgment).acknowledge();
        verify(sender, never()).send(any(), anyString(), any(), any());
    }

    /**
     * Scenario: template mode is missing a required variable.
     * Expected: permanent failure before any attachment download, then the offset
     * is committed. Retrying would fail the same way.
     */
    @Test
    void templateFailureIsPermanentBeforeAttachments() {
        when(templates.render(any(), any(), anyInt(), any()))
                .thenThrow(new TemplateException("missing required variables: name"));

        processor.process(EVENT_ID, templateEvent(), acknowledgment);

        verify(attachments, never()).fetch(any(), any());
        verify(sender, never()).send(any(), anyString(), any(), any());
        verify(statuses).markFailed(eq(EVENT_ID), contains("name"));
        verify(acknowledgment).acknowledge();
    }

    /**
     * Scenario: the template renders.
     * Expected: render runs after the claim and before the attachment download.
     */
    @Test
    void rendersAfterTheClaimAndBeforeAttachments() {
        when(templates.render(any(), any(), anyInt(), any()))
                .thenReturn(new RenderedEmail("Order 1042", "<p>Hi</p>", null));

        processor.process(EVENT_ID, templateEvent(), acknowledgment);

        InOrder order = inOrder(statuses, templates, attachments, sender);
        order.verify(statuses).claim(anyString(), anyString(), any());
        order.verify(templates).render(eq("order-service"), eq("order-shipped"), eq(1), any());
        order.verify(attachments).fetch(any(), eq("order-service"));
        order.verify(sender).send(any(), eq("<p>Hi</p>"), any(), eq(MESSAGE_ID));
    }

    /**
     * Scenario: the service has already used its whole per-window capacity.
     * Expected: the event is deferred, not sent. No retry attempt, no failure
     * publish, no permit taken. The offset is committed and the claim ran, so the
     * row would be PENDING. The signal is {@code deferred}, not {@code failed}.
     */
    @Test
    void overShareDefersInsteadOfFailing() {
        CapacitySettings capacity = new CapacitySettings();
        capacity.setInstances(1);
        capacity.setTotalRatePerSecond(4);
        capacity.setTotalConnections(1);
        capacity.setRatePerSecond(4);
        FairnessSettings tightSettings = new FairnessSettings();
        tightSettings.setWindow(Duration.ofSeconds(1));
        tightSettings.setDefaultShare(0.5);
        ServiceFairness tight = new ServiceFairness(
                CapacityPlan.from(capacity), tightSettings, Clock.systemUTC());
        for (int i = 0; i < 4; i++) {
            assertThat(tight.tryReserve("order-service", "normal")).isTrue();
        }
        EventSignals signals = mock(EventSignals.class);
        EmailServiceProperties properties = new EmailServiceProperties();
        EmailEventProcessor deferred = new EmailEventProcessor(
                new EmailEventParser(new ObjectMapper(), properties),
                statuses,
                new HtmlBodySanitizer(),
                templates,
                attachments,
                sender,
                tight,
                new FailureClassifier(),
                publisher,
                new RetrySchedule(properties, new RetrySettings()),
                mock(SendFailureMonitor.class),
                properties,
                signals,
                ObservationRegistry.NOOP);

        deferred.process(EVENT_ID, validEvent(), acknowledgment);

        verify(publisher).publishDeferral(
                eq(EVENT_ID), anyString(), eq("email.retry.30s"), eq("email.events.normal"), any());
        verify(publisher, never()).publishRetry(any(), any(), any(), anyInt(), any(), any());
        verify(publisher, never()).publishDeadLetter(any(), any(), anyInt(), any(), any());
        verify(statuses).claim(eq(EVENT_ID), eq("order-service"), any());
        verify(statuses, never()).markSent(any());
        verify(statuses, never()).markFailed(any(), any());
        verify(sender, never()).ensureCapacity(any());
        verify(sender, never()).send(any(), any(), any(), any());
        verify(signals).deferred("email.retry.30s");
        verify(signals, never()).failed(any(), any());
        verify(signals, never()).retried(any(), anyInt(), any(), any());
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

    /**
     * A template-mode event. The template itself is not in this test; the renderer is a fake.
     */
    private static String templateEvent() {
        return """
                {
                  "eventId": "%s",
                  "sourceService": "order-service",
                  "schemaVersion": 1,
                  "to": ["ganesh@example.com"],
                  "templateId": "order-shipped",
                  "templateVersion": 1,
                  "data": { "orderNumber": "1042" }
                }
                """.formatted(EVENT_ID);
    }
}
