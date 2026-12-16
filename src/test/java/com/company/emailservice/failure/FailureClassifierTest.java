package com.company.emailservice.failure;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.mail.MessagingException;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeoutException;
import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

/**
 * Each row of the design's classification table, without Kafka or SMTP.
 * S3 failures are temporary and do not raise the circuit-breaker signal.
 */
class FailureClassifierTest {

    private final FailureClassifier classifier = new FailureClassifier();

    /**
     * Scenario: the server replied 451, wrapped the way Simple Java Mail wraps Jakarta Mail.
     * Expected: temporary, retry, and a circuit-breaker signal. 4xx means "try again later".
     */
    @Test
    void smtp4xxIsTemporary() {
        ClassifiedFailure result = classifier.classify(wrap(smtp(451, "451 4.7.0 try again later")));

        assertThat(result.bucket()).isEqualTo(FailureBucket.TEMPORARY);
        assertThat(result.kind()).isEqualTo(FailureKind.SMTP_4XX);
        assertThat(result.smtpReplyCode()).isEqualTo(451);
        assertThat(result.circuitBreakerSignal()).isTrue();
    }

    /**
     * Scenario: the TCP connect is refused, or the read times out.
     * Expected: temporary connection failure. A timeout is the server not answering,
     * which is the same bucket as a dropped connection.
     */
    @Test
    void connectionErrorAndTimeoutAreTemporary() {
        ClassifiedFailure refused = classifier.classify(new ConnectException("Connection refused"));
        ClassifiedFailure timedOut = classifier.classify(new SocketTimeoutException("Read timed out"));
        ClassifiedFailure closed = classifier.classify(
                new MessagingException("Got bad greeting from SMTP host: 127.0.0.1, port: 1025, response: [EOF]"));

        assertThat(refused.kind()).isEqualTo(FailureKind.CONNECTION);
        assertThat(refused.bucket()).isEqualTo(FailureBucket.TEMPORARY);
        assertThat(refused.circuitBreakerSignal()).isTrue();
        assertThat(timedOut.kind()).isEqualTo(FailureKind.CONNECTION);
        assertThat(timedOut.bucket()).isEqualTo(FailureBucket.TEMPORARY);
        assertThat(closed.kind()).isEqualTo(FailureKind.CONNECTION);
        assertThat(closed.bucket()).isEqualTo(FailureBucket.TEMPORARY);
    }

    /**
     * Scenario: S3 throws, including a missing object, access denied, or a network error.
     * Expected: temporary storage failure. A late upload can still succeed. None of
     * these look like the mail server is down, so the SMTP breaker stays shut.
     */
    @Test
    void s3DownloadErrorIsTemporary() {
        ClassifiedFailure wrapped = classifier.classify(new ObjectStorageException("s3 down", null));
        ClassifiedFailure missing = classifier.classify(
                software.amazon.awssdk.services.s3.model.NoSuchKeyException.builder()
                        .statusCode(404).message("Not Found").build());
        ClassifiedFailure denied = classifier.classify(
                software.amazon.awssdk.services.s3.model.S3Exception.builder()
                        .statusCode(403).message("Access Denied").build());
        ClassifiedFailure network = classifier.classify(
                software.amazon.awssdk.core.exception.SdkClientException.builder()
                        .message("connection refused").build());

        assertThat(wrapped.bucket()).isEqualTo(FailureBucket.TEMPORARY);
        assertThat(wrapped.kind()).isEqualTo(FailureKind.STORAGE);
        assertThat(wrapped.circuitBreakerSignal()).isFalse();
        assertThat(missing.kind()).isEqualTo(FailureKind.STORAGE);
        assertThat(missing.circuitBreakerSignal()).isFalse();
        assertThat(denied.bucket()).isEqualTo(FailureBucket.TEMPORARY);
        assertThat(denied.circuitBreakerSignal()).isFalse();
        assertThat(network.kind()).isEqualTo(FailureKind.STORAGE);
        assertThat(network.circuitBreakerSignal()).isFalse();
    }

    /**
     * Scenario: the bucket, the prefix, or the declared size is refused.
     * Expected: permanent attachment failure, and it does not open the SMTP breaker.
     */
    @Test
    void rejectedAttachmentIsPermanent() {
        ClassifiedFailure result = classifier.classify(
                new AttachmentRejectedException("bucket other is not the attachments bucket"));

        assertThat(result.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(result.kind()).isEqualTo(FailureKind.ATTACHMENT);
        assertThat(result.circuitBreakerSignal()).isFalse();
    }

    /**
     * Scenario: the server replied 550 for a policy reason, not one address.
     * Expected: permanent, dead letter, and a circuit-breaker signal. A 5xx reply is
     * what the circuit breaker counts. This test still classifies one email; opening
     * the breaker is a separate test, and this email is permanent.
     */
    @Test
    void smtp5xxIsPermanent() {
        ClassifiedFailure result = classifier.classify(wrap(smtp(550, "550 5.7.1 policy rejection")));

        assertThat(result.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(result.kind()).isEqualTo(FailureKind.SMTP_5XX);
        assertThat(result.smtpReplyCode()).isEqualTo(550);
        assertThat(result.circuitBreakerSignal()).isTrue();
    }

    /**
     * Scenario: one recipient is rejected, or the address is malformed.
     * Expected: permanent, and no circuit-breaker signal. One bad address is not a down server.
     */
    @Test
    void rejectedRecipientAndMalformedAddressArePermanent() throws Exception {
        var rejected = new SMTPAddressFailedException(
                new InternetAddress("a@example.com"), "RCPT TO", 550, "550 5.1.1 recipient rejected");
        ClassifiedFailure fromSmtp = classifier.classify(wrap(rejected));
        ClassifiedFailure malformed = classifier.classify(new AddressException("malformed"));

        assertThat(fromSmtp.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(fromSmtp.kind()).isEqualTo(FailureKind.REJECTED_RECIPIENT);
        assertThat(fromSmtp.circuitBreakerSignal()).isFalse();
        assertThat(malformed.kind()).isEqualTo(FailureKind.REJECTED_RECIPIENT);
        assertThat(malformed.bucket()).isEqualTo(FailureBucket.PERMANENT);
    }

    /**
     * Scenario: the file is over the cap, or the parser already said so.
     * Expected: permanent attachment failure.
     */
    @Test
    void attachmentOverTheCapIsPermanent() {
        ClassifiedFailure thrown = classifier.classify(new AttachmentTooLargeException("over the cap"));
        ClassifiedFailure parsed = classifier.classifyValidation(
                "attachments total 30000000 bytes, the maximum is 20971520 (20 MB)");

        assertThat(thrown.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(thrown.kind()).isEqualTo(FailureKind.ATTACHMENT);
        assertThat(parsed.kind()).isEqualTo(FailureKind.ATTACHMENT);
        assertThat(parsed.bucket()).isEqualTo(FailureBucket.PERMANENT);
    }

    /**
     * Scenario: unknown template, missing variables, or a template-mode reason string.
     * Expected: permanent. Rendering again will fail the same way.
     */
    @Test
    void templateFailuresArePermanent() {
        ClassifiedFailure unknown = classifier.classify(new TemplateException("unknown template order-shipped"));
        ClassifiedFailure missing = classifier.classify(new TemplateException("missing variables: name"));
        ClassifiedFailure unsupported = classifier.classifyValidation("template mode is not supported yet");

        assertThat(unknown.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(unknown.kind()).isEqualTo(FailureKind.TEMPLATE);
        assertThat(missing.kind()).isEqualTo(FailureKind.TEMPLATE);
        assertThat(unsupported.kind()).isEqualTo(FailureKind.TEMPLATE);
    }

    /**
     * Scenario: the event does not match the schema.
     * Expected: permanent validation failure, with the parser's reason kept.
     */
    @Test
    void badEventFormatIsPermanent() {
        ClassifiedFailure result = classifier.classifyValidation("$: required property 'to' not found");

        assertThat(result.bucket()).isEqualTo(FailureBucket.PERMANENT);
        assertThat(result.kind()).isEqualTo(FailureKind.VALIDATION);
        assertThat(result.reason()).contains("to");
        assertThat(result.circuitBreakerSignal()).isFalse();
    }

    /**
     * Scenario: the exception is not in the table. A reply code that is neither 4xx nor 5xx
     * is the same bucket.
     * Expected: unknown, so the processor retries a limited number of times.
     */
    @Test
    void unclassifiedIsUnknown() {
        ClassifiedFailure plain = classifier.classify(new IllegalStateException("boom"));
        ClassifiedFailure oddCode = classifier.classify(wrap(smtp(999, "999 unclassified")));

        assertThat(plain.bucket()).isEqualTo(FailureBucket.UNKNOWN);
        assertThat(plain.kind()).isEqualTo(FailureKind.UNKNOWN);
        assertThat(plain.circuitBreakerSignal()).isFalse();
        assertThat(oddCode.bucket()).isEqualTo(FailureBucket.UNKNOWN);
        assertThat(oddCode.smtpReplyCode()).isEqualTo(999);
    }

    /**
     * Scenario: the database is down, or the retry publish times out.
     * Expected: redeliver, not a dead letter. A socket read timeout is an SMTP
     * timeout and is not this case.
     */
    @Test
    void infrastructureFailuresAreRedelivered() {
        assertThat(classifier.redeliverInstead(new DataAccessResourceFailureException("db down"))).isTrue();
        assertThat(classifier.redeliverInstead(new TimeoutException("publish"))).isTrue();
        assertThat(classifier.redeliverInstead(new SocketTimeoutException("Read timed out"))).isFalse();
    }

    /**
     * Scenario: the failure text contains an address.
     * Expected: the stored reason is masked.
     */
    @Test
    void reasonMasksAddresses() {
        ClassifiedFailure result = classifier.classify(
                new IllegalStateException("connection timed out for ganesh@example.com"));

        assertThat(result.reason()).doesNotContain("ganesh@example.com");
        assertThat(result.reason()).contains("@example.com");
        assertThat(result.kind()).isEqualTo(FailureKind.CONNECTION);
    }

    /** Wraps a mail exception the way the sender library does. */
    private static RuntimeException wrap(Exception cause) {
        return new RuntimeException("wrapped by the mail library", cause);
    }

    /** An SMTP DATA failure with this reply code and message. */
    private static SMTPSendFailedException smtp(int code, String message) {
        return new SMTPSendFailedException("DATA", code, message, null, null, null, null);
    }
}
