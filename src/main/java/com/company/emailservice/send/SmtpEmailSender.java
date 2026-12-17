package com.company.emailservice.send;

import com.company.emailservice.attachment.AttachmentNames;
import com.company.emailservice.attachment.FileBackedSource;
import com.company.emailservice.attachment.StoredAttachment;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailContent;
import jakarta.mail.Message;
import java.util.ArrayList;
import java.util.List;
import org.simplejavamail.api.email.ContentTransferEncoding;
import org.simplejavamail.api.email.Recipient;
import org.simplejavamail.api.mailer.Mailer;
import org.simplejavamail.email.EmailBuilder;
import org.simplejavamail.recipient.RecipientBuilder;
import org.springframework.stereotype.Component;

/**
 * Sends one full-content message through the pooled SMTP mailer.
 *
 * <p>Each call is one email and one result. There is no batching: a failure has to
 * belong to one event so the status row and the retry decision stay per message.
 * The call blocks until the server accepts the message or the timeout fires.
 */
@Component
public class SmtpEmailSender {

    private final Mailer mailer;
    private final EmailServiceProperties properties;

    /**
     * @param mailer pooled SMTP client from {@code MailerConfig}
     * @param properties supplies the default sender address
     */
    public SmtpEmailSender(Mailer mailer, EmailServiceProperties properties) {
        this.mailer = mailer;
        this.properties = properties;
    }

    /**
     * Sends the message. The HTML has already been sanitized by the caller.
     *
     * <p>A missing {@code from} becomes the configured default. The publisher's
     * address is used as-is when they set one. The service does not keep an
     * allow-list. A mail server that rejects the from address does so as a normal
     * permanent SMTP failure, which the classifier already handles.
     *
     * <p>{@code fixingMessageId} is what stops the library from minting its own
     * Message-ID when the message is saved. The pooled mailer (the batch module)
     * builds the MIME message on the session it borrowed and then calls
     * {@code saveChanges}. That path still honours the fixed id: the bytes on
     * the wire are the value stored on the row, not a new one.
     *
     * @param content validated full-content event
     * @param sanitizedHtml HTML body with scripts and event handlers removed
     * @param attachments temp files already checked against the size caps; may be empty
     * @param messageId Message-ID from the status row, angle brackets included
     */
    public void send(
            EmailContent content, String sanitizedHtml, List<StoredAttachment> attachments, String messageId) {
        if (messageId == null || messageId.isBlank()) {
            throw new IllegalArgumentException("a stored message id is required");
        }
        String from = content.from() == null || content.from().isBlank()
                ? properties.smtp.fromAddress
                : content.from();

        var email = EmailBuilder.startingBlank()
                .fixingMessageId(messageId)
                .from(from)
                .withSubject(content.subject())
                .withHTMLText(sanitizedHtml)
                .withRecipients(recipients(content));
        if (content.bodyText() != null && !content.bodyText().isBlank()) {
            email = email.withPlainText(content.bodyText());
        }
        if (attachments != null) {
            for (StoredAttachment attachment : attachments) {
                // The DataSource opens the file again on every read, so a second
                // pass inside this send does not see a half-consumed stream.
                // The third argument is a Content-Description, not the type.
                // The type is the DataSource's content type. Base64 is forced so
                // the library does not read the file to choose an encoding.
                email = email.withAttachment(
                        attachment.fileName(),
                        new FileBackedSource(
                                attachment.file(),
                                attachment.fileName(),
                                AttachmentNames.contentType(attachment.contentType())),
                        null,
                        ContentTransferEncoding.BASE_64);
            }
        }
        // false: block until the server accepts the message. The returned future is
        // already complete in that mode, and a failure is thrown as a MailException
        // from this call, which the processor leaves as PENDING.
        mailer.sendMail(email.buildEmail(), false);
    }

    /**
     * Builds To, Cc and Bcc recipients. Simple Java Mail 9 takes a {@link Recipient}
     * with an explicit type rather than separate {@code to}/{@code cc} methods.
     *
     * @param content the validated event
     * @return every recipient, in to-then-cc-then-bcc order
     */
    private static List<Recipient> recipients(EmailContent content) {
        List<Recipient> recipients = new ArrayList<>();
        add(recipients, content.to(), Message.RecipientType.TO);
        add(recipients, content.cc(), Message.RecipientType.CC);
        add(recipients, content.bcc(), Message.RecipientType.BCC);
        return recipients;
    }

    /**
     * Appends one role of addresses. The display name is left unset; the address
     * is what the mail server delivers to.
     */
    private static void add(List<Recipient> recipients, List<String> addresses, Message.RecipientType type) {
        for (String address : addresses) {
            recipients.add(new RecipientBuilder().withAddress(address).withType(type).build());
        }
    }
}
