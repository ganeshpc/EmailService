package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.company.emailservice.config.AttachmentSettings;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.RetrySettings;
import com.company.emailservice.consumer.EmailEventProcessor;
import com.company.emailservice.template.TemplateRenderer;
import com.company.emailservice.event.EmailEventParser;
import com.company.emailservice.event.HtmlBodySanitizer;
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
import com.company.emailservice.status.Claim;
import com.company.emailservice.status.Claimed;
import com.company.emailservice.status.SendStatusRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

/**
 * Temp files are removed when the send returns, including when SMTP throws.
 */
class AttachmentCleanupTest {

    private static final String EVENT_ID = "cleanup-1";

    /**
     * Scenario: S3 has a small object and SMTP accepts it.
     * Expected: the temp file is gone after the processor marks the row.
     */
    @Test
    void deletedAfterASuccessfulSend() throws Exception {
        assertThat(run(false)).isZero();
    }

    /**
     * Scenario: the file is downloaded and SMTP then throws a connection error.
     * Expected: the temp file is still gone. The retry will download again.
     */
    @Test
    void deletedAfterAFailedSend() throws Exception {
        assertThat(run(true)).isZero();
    }

    private static int run(boolean failSend) throws Exception {
        Path dir = Files.createTempDirectory("es-att-cleanup");
        S3Client s3 = mock(S3Client.class);
        when(s3.headObject(any(HeadObjectRequest.class)))
                .thenReturn(HeadObjectResponse.builder().contentLength(5L).build());
        when(s3.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> new ResponseInputStream<>(
                GetObjectResponse.builder().build(),
                AbortableInputStream.create(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)))));
        EmailServiceProperties properties = new EmailServiceProperties();
        AttachmentSettings settings = new AttachmentSettings();
        settings.setTempDir(dir.toString());
        settings.setBucket("email-attachments");
        AttachmentStore store = new AttachmentStore(s3, settings, properties);
        store.prepareTempDir();
        SendStatusRepository statuses = mock(SendStatusRepository.class);
        when(statuses.claim(any(), any(), any()))
                .thenReturn(new Claimed(Claim.FRESH, "<11111111-1111-4111-8111-111111111111@companyname.com>"));
        OutboundMail sender = mock(OutboundMail.class);
        if (failSend) {
            doThrow(new IllegalStateException("connection timed out")).when(sender).send(any(), any(), any(), any());
        }
        EmailEventProcessor processor = new EmailEventProcessor(
                new EmailEventParser(new ObjectMapper(), properties),
                statuses,
                new HtmlBodySanitizer(),
                mock(TemplateRenderer.class),
                store,
                sender,
                new ServiceFairness(CapacityPlan.from(new CapacitySettings()), new FairnessSettings(), Clock.systemUTC()),
                new FailureClassifier(),
                mock(FailurePublisher.class),
                new RetrySchedule(properties, new RetrySettings()),
                mock(SendFailureMonitor.class),
                properties,
                mock(EventSignals.class),
                ObservationRegistry.NOOP);
        processor.process(EVENT_ID, event(), mock(Acknowledgment.class));
        int left;
        try (var files = Files.newDirectoryStream(dir, "es-att-*")) {
            left = 0;
            for (Path ignored : files) {
                left++;
            }
        }
        return left;
    }

    private static String event() {
        return """
                {"eventId":"%s","sourceService":"order-service","schemaVersion":1,"to":["ganesh@example.com"],"subject":"Hi","bodyHtml":"<p>Hi</p>","attachments":[{"bucket":"email-attachments","key":"order-service/note.txt","fileName":"note.txt"}]}
                """.formatted(EVENT_ID);
    }
}
