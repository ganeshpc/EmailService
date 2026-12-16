package com.company.emailservice.failure;

import com.company.emailservice.event.EmailAddressMasker;
import jakarta.mail.SendFailedException;
import jakarta.mail.internet.AddressException;
import java.lang.reflect.Method;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.KafkaException;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

/**
 * Sorts one failure into the design's classification table.
 *
 * <p>SMTP speaks in three-digit reply codes. A code starting with 4 (a "4xx"
 * reply) means the server did not accept the message, but the problem is
 * temporary: the mailbox is busy, the server is greylisting, or it asked us to
 * try again later. Sending the same message after a delay can succeed. A code
 * starting with 5 (a "5xx" reply) means the server rejected the message and will
 * reject it again if nothing about the message changes: no such recipient, or a
 * policy refusal. Retrying that message only repeats the rejection, so it is
 * permanent. See docs/concepts.md, "SMTP 4xx and 5xx replies".
 *
 * <p>The walk looks at the whole cause chain because Simple Java Mail wraps the
 * Jakarta Mail exception. Reply codes are read from {@code getReturnCode()} on
 * whatever Angus or com.sun class is in the chain, so this class does not import
 * either SMTP implementation.
 *
 * <p>The circuit breaker in {@code ProtectedSend} counts
 * {@link ClassifiedFailure#circuitBreakerSignal()}. This class does not open the
 * breaker. One connection error is still a retry. "The mail server is refusing
 * every email" is a rate of those signals, not a different bucket for a single
 * event.
 */
@Component
public class FailureClassifier {

    private static final int MAX_REASON = 2_000;

    /**
     * Classifies a send failure or any other thrown failure. Call
     * {@link #redeliverInstead} first: a database or Kafka failure must not be
     * dead-lettered.
     *
     * @param failure the exception, including its causes
     * @return the bucket, the table row, a masked reason, and the reply code
     */
    public ClassifiedFailure classify(Throwable failure) {
        List<Throwable> chain = chain(failure);
        Integer code = null;
        boolean addressLevel = false;
        boolean connection = false;
        boolean storage = false;
        boolean template = false;
        boolean attachment = false;
        for (Throwable current : chain) {
            Integer found = returnCode(current);
            if (code == null && found != null) {
                code = found;
            }
            String simple = current.getClass().getSimpleName();
            if (isAddressLevel(current, simple)) {
                addressLevel = true;
            }
            if (isConnectionType(current, simple)) {
                connection = true;
            }
            if (isStorage(simple)) {
                storage = true;
            }
            if ("TemplateException".equals(simple)) {
                template = true;
            }
            if ("AttachmentTooLargeException".equals(simple) || "AttachmentRejectedException".equals(simple)) {
                attachment = true;
            }
        }
        String message = deepestMessage(chain);
        if (storage) {
            return result(FailureBucket.TEMPORARY, FailureKind.STORAGE, "object storage: " + message, null, false);
        }
        if (template) {
            return result(FailureBucket.PERMANENT, FailureKind.TEMPLATE, "template: " + message, null, false);
        }
        if (attachment) {
            return result(FailureBucket.PERMANENT, FailureKind.ATTACHMENT, "attachment: " + message, null, false);
        }
        if (code != null) {
            return fromSmtpCode(code, addressLevel, message);
        }
        if (addressLevel) {
            return result(FailureBucket.PERMANENT, FailureKind.REJECTED_RECIPIENT, "rejected address: " + message, null, false);
        }
        if (connection || connectionText(message)) {
            return result(FailureBucket.TEMPORARY, FailureKind.CONNECTION, "connection error: " + message, null, true);
        }
        return result(FailureBucket.UNKNOWN, FailureKind.UNKNOWN, "unclassified: " + message, null, false);
    }

    /**
     * A validation failure is permanent. The reason string is what the parser
     * already built. Attachment wording and template wording pick the finer kind
     * so the dead-letter header matches the table row.
     *
     * @param reason parser or code-rule text; may be null
     * @return a permanent classification with the masked reason
     */
    public ClassifiedFailure classifyValidation(String reason) {
        String text = reason == null || reason.isBlank() ? "invalid event" : reason;
        String lower = text.toLowerCase(Locale.ROOT);
        FailureKind kind = FailureKind.VALIDATION;
        // Match our own reasons, not the schema's mention of templateId inside a oneOf error.
        if (lower.contains("attachments total")
                || lower.contains("attachments are not")
                || lower.contains("attachment too")) {
            kind = FailureKind.ATTACHMENT;
        } else if (lower.contains("template mode")
                || lower.contains("unknown template")
                || lower.contains("missing variable")) {
            kind = FailureKind.TEMPLATE;
        }
        return result(FailureBucket.PERMANENT, kind, text, null, false);
    }

    /**
     * True when we could not record a durable decision, or could not hand the
     * event to the next topic. The caller must not acknowledge and must not
     * dead-letter: the broker delivers the same record again after a backoff.
     *
     * @param failure the exception that escaped a database call or a publish
     * @return true for database failures, Kafka client failures, and publish timeouts
     */
    public boolean redeliverInstead(Throwable failure) {
        for (Throwable current : chain(failure)) {
            if (current instanceof DataAccessException
                    || current instanceof KafkaException
                    || current instanceof org.springframework.kafka.KafkaException
                    || current instanceof TimeoutException) {
                return true;
            }
        }
        return false;
    }

    /**
     * A 4xx reply is temporary even when it names one recipient (greylisting).
     * A 5xx reply is permanent. A 5xx aimed at one address is the rejected-recipient
     * row; any other 5xx is the generic SMTP row and raises the circuit-breaker
     * signal, because a 5xx on every email is the mail server refusing work.
     */
    private static ClassifiedFailure fromSmtpCode(int code, boolean addressLevel, String message) {
        int series = code / 100;
        String reason = "SMTP " + code + ": " + message;
        if (series == 4) {
            return result(FailureBucket.TEMPORARY, FailureKind.SMTP_4XX, reason, code, true);
        }
        if (series == 5) {
            if (addressLevel || recipientText(message)) {
                return result(FailureBucket.PERMANENT, FailureKind.REJECTED_RECIPIENT, reason, code, false);
            }
            return result(FailureBucket.PERMANENT, FailureKind.SMTP_5XX, reason, code, true);
        }
        // A reply that is neither 4xx nor 5xx is not in the table.
        return result(FailureBucket.UNKNOWN, FailureKind.UNKNOWN, reason, code, false);
    }

    /** Masks addresses and caps the reason before it is stored or logged. */
    private static ClassifiedFailure result(
            FailureBucket bucket, FailureKind kind, String reason, Integer code, boolean signal) {
        return new ClassifiedFailure(bucket, kind, cap(EmailAddressMasker.maskEmailsIn(reason)), code, signal);
    }

    /** One bad address, so a 5xx is that recipient and does not raise the breaker signal. */
    private static boolean isAddressLevel(Throwable current, String simple) {
        if (simple.contains("AddressFailed") || simple.contains("SenderFailed") || current instanceof AddressException) {
            return true;
        }
        if (current instanceof SendFailedException failed
                && failed.getInvalidAddresses() != null
                && failed.getInvalidAddresses().length > 0) {
            return true;
        }
        return false;
    }

    /** A connect, timeout, or socket failure: temporary, and counted by the breaker. */
    private static boolean isConnectionType(Throwable current, String simple) {
        return "MailConnectException".equals(simple)
                || "SocketConnectException".equals(simple)
                || current instanceof SocketTimeoutException
                || current instanceof ConnectException
                || current instanceof UnknownHostException
                || current instanceof java.net.SocketException;
    }

    /**
     * S3 failures, including a missing key and a client-side network error.
     * {@code NoSuchKeyException} does not contain the text {@code S3Exception},
     * so it is named on its own. These stay off the SMTP circuit breaker.
     */
    private static boolean isStorage(String simple) {
        return "ObjectStorageException".equals(simple)
                || "S3Exception".equals(simple)
                || "NoSuchKeyException".equals(simple)
                || "SdkClientException".equals(simple)
                || "AmazonS3Exception".equals(simple);
    }

    /** Reply text that names one recipient, so a 5xx is not treated as the server being down. */
    private static boolean recipientText(String message) {
        String lower = message.toLowerCase(Locale.ROOT);
        return lower.contains("recipient rejected")
                || lower.contains("user unknown")
                || lower.contains("mailbox unavailable")
                || lower.contains("no such user")
                || lower.contains("invalid recipient")
                || lower.contains("address rejected");
    }

    /** Message text for a dropped connection, when the wrapper type itself is not one. */
    private static boolean connectionText(String message) {
        String lower = message.toLowerCase(Locale.ROOT);
        return lower.contains("timed out")
                || lower.contains("timeout")
                || lower.contains("connection refused")
                || lower.contains("connection reset")
                || lower.contains("could not connect")
                || lower.contains("couldn't connect")
                || lower.contains("broken pipe")
                || lower.contains("bad greeting")
                || lower.contains("[eof]")
                || lower.contains("connection closed")
                || lower.contains("reset by peer");
    }

    /** SMTP reply code via {@code getReturnCode}, so neither Angus nor com.sun is imported. */
    private static Integer returnCode(Throwable current) {
        try {
            Method method = current.getClass().getMethod("getReturnCode");
            if (method.getReturnType() != int.class) {
                return null;
            }
            return (Integer) method.invoke(current);
        } catch (ReflectiveOperationException ex) {
            return null;
        }
    }

    /** Deepest non-blank message, the server text rather than a wrapper's. */
    private static String deepestMessage(List<Throwable> chain) {
        String message = null;
        for (Throwable current : chain) {
            if (current.getMessage() != null && !current.getMessage().isBlank()) {
                message = current.getMessage();
            }
        }
        if (message == null) {
            return chain.isEmpty() ? "unknown failure" : chain.get(chain.size() - 1).getClass().getSimpleName();
        }
        return message;
    }

    /** Causes, stopping at a cycle or at eight, so a wrapped SMTP error is still seen. */
    private static List<Throwable> chain(Throwable failure) {
        List<Throwable> chain = new ArrayList<>();
        IdentityHashMap<Throwable, Boolean> seen = new IdentityHashMap<>();
        Throwable cursor = failure;
        while (cursor != null && chain.size() < 8 && seen.put(cursor, Boolean.TRUE) == null) {
            chain.add(cursor);
            cursor = cursor.getCause();
        }
        return chain;
    }

    /** Limits the reason so a long server message cannot fill a header or a status row. */
    private static String cap(String reason) {
        if (reason.length() <= MAX_REASON) {
            return reason;
        }
        return reason.substring(0, MAX_REASON);
    }
}
