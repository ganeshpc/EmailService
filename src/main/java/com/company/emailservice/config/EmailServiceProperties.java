package com.company.emailservice.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Every topic name, size limit and SMTP setting the service reads.
 *
 * <p>Defaults match the design's "Limits and defaults" table. Fields are public so
 * Spring Boot can bind configuration onto them and the rest of the code can read
 * them without a getter for every value. Each field says who it is for, the unit,
 * and the default.
 */
@ConfigurationProperties(prefix = "email-service")
public class EmailServiceProperties {

    /** Topic names. Partition counts are a broker setting; see {@code scripts/create-topics.sh}. */
    public Topics topics = new Topics();

    /** Caps the JSON Schema cannot express on its own. */
    public Limits limits = new Limits();

    /** The company mail server, or Mailpit when the {@code local} profile is on. */
    public Smtp smtp = new Smtp();

    /**
     * @return the topic names. Spring calls the setter; callers may read the field.
     */
    public Topics getTopics() { return topics; }

    /** @param topics topic names from configuration */
    public void setTopics(Topics topics) { this.topics = topics; }

    /** @return the size limits */
    public Limits getLimits() { return limits; }

    /** @param limits size limits from configuration */
    public void setLimits(Limits limits) { this.limits = limits; }

    /** @return the SMTP settings */
    public Smtp getSmtp() { return smtp; }

    /** @param smtp SMTP settings from configuration */
    public void setSmtp(Smtp smtp) { this.smtp = smtp; }

    /**
     * Kafka topics this service shares with publishers.
     * See docs/concepts.md, "Kafka topics, partitions, consumer groups, and offset commits".
     *
     * <p>A consumer group is a set of processes that share the work of one topic.
     * Kafka splits a topic into partitions (ordered logs). Inside one group, each
     * partition is read by only one process at a time, which is what lets us add
     * instances later without two of them sending the same message.
     */
    public static class Topics {

        /**
         * Normal-priority events. Publishers produce to it; this service consumes it.
         * A missing priority means normal, so this is also the default topic.
         * Default {@code email.events.normal}.
         */
        public String normal = "email.events.normal";

        /**
         * High-priority events such as one-time passwords. Publishers with write
         * permission on this topic produce to it. {@code HighPriorityListener}
         * consumes it and takes send permits before normal mail.
         * Default {@code email.events.high}.
         */
        public String high = "email.events.high";

        /**
         * First retry delay, 30 seconds. Temporary failures are produced here and
         * consumed after the configured delay. Shared by both priorities.
         * Default {@code email.retry.30s}.
         */
        public String retry30s = "email.retry.30s";

        /**
         * Second retry delay, 5 minutes. Same producers and consumers as {@link #retry30s}.
         * Default {@code email.retry.5m}.
         */
        public String retry5m = "email.retry.5m";

        /**
         * Last retry delay, 1 hour. This service produces a temporary failure here and
         * consumes it after the delay, as with {@link #retry30s}. After this one fails,
         * the event goes to {@link #dlt}. Default {@code email.retry.1h}.
         */
        public String retry1h = "email.retry.1h";

        /**
         * Dead letter topic: events that failed permanently or exhausted retries.
         * This service produces to it. People inspect and replay it. Nothing consumes
         * it automatically. Default {@code email.dlt}.
         */
        public String dlt = "email.dlt";

        /** @return the normal topic name */
        public String getNormal() { return normal; }
        /** @param normal normal topic from configuration */
        public void setNormal(String normal) { this.normal = normal; }
        /** @return the high-priority topic name */
        public String getHigh() { return high; }
        /** @param high high-priority topic from configuration */
        public void setHigh(String high) { this.high = high; }
        /** @return the 30-second retry topic */
        public String getRetry30s() { return retry30s; }
        /** @param retry30s retry topic from configuration */
        public void setRetry30s(String retry30s) { this.retry30s = retry30s; }
        /** @return the 5-minute retry topic */
        public String getRetry5m() { return retry5m; }
        /** @param retry5m retry topic from configuration */
        public void setRetry5m(String retry5m) { this.retry5m = retry5m; }
        /** @return the 1-hour retry topic */
        public String getRetry1h() { return retry1h; }
        /** @param retry1h retry topic from configuration */
        public void setRetry1h(String retry1h) { this.retry1h = retry1h; }
        /** @return the dead-letter topic */
        public String getDlt() { return dlt; }
        /** @param dlt dead-letter topic from configuration */
        public void setDlt(String dlt) { this.dlt = dlt; }
    }

    /** Size limits. Byte counts are raw UTF-8 bytes, not characters. */
    public static class Limits {

        /**
         * Largest HTML body, in bytes. Default 512000, which is 500 * 1024
         * (the design's "500 KB").
         */
        public int maxBodyBytes = 512_000;

        /**
         * Largest number of recipients on one message, counting to, cc and bcc together.
         * Default 50. Each list is also capped at 50 by the schema.
         */
        public int maxRecipients = 50;

        /**
         * Largest single attachment, in bytes. Default 10485760 (10 * 1024 * 1024).
         * The schema enforces the same cap on a declared {@code sizeBytes}. The
         * store also checks the object's real size, before the download and again
         * while streaming.
         */
        public int maxAttachmentBytes = 10_485_760;

        /**
         * Largest sum of attachments on one email, in bytes. Default 17825792
         * (17 * 1024 * 1024). The company mail server rejects a message over 25 MB
         * as transmitted. Base64 and the line breaks add about 37 percent, so this
         * raw cap stays under that limit. The parser applies it to declared
         * {@code sizeBytes}. The store applies it to the real object sizes.
         */
        public long maxAttachmentsTotalBytes = 17L * 1024 * 1024;

        /** @return the body cap in bytes */
        public int getMaxBodyBytes() { return maxBodyBytes; }
        /** @param maxBodyBytes body cap from configuration, in bytes */
        public void setMaxBodyBytes(int maxBodyBytes) { this.maxBodyBytes = maxBodyBytes; }
        /** @return the recipient cap */
        public int getMaxRecipients() { return maxRecipients; }
        /** @param maxRecipients recipient cap from configuration */
        public void setMaxRecipients(int maxRecipients) { this.maxRecipients = maxRecipients; }
        /** @return the per-file attachment cap in bytes */
        public int getMaxAttachmentBytes() { return maxAttachmentBytes; }
        /** @param maxAttachmentBytes per-file cap from configuration, in bytes */
        public void setMaxAttachmentBytes(int maxAttachmentBytes) { this.maxAttachmentBytes = maxAttachmentBytes; }
        /** @return the per-email attachment cap in bytes */
        public long getMaxAttachmentsTotalBytes() { return maxAttachmentsTotalBytes; }
        /** @param maxAttachmentsTotalBytes per-email cap from configuration, in bytes */
        public void setMaxAttachmentsTotalBytes(long maxAttachmentsTotalBytes) {
            this.maxAttachmentsTotalBytes = maxAttachmentsTotalBytes;
        }
    }

    /** How to reach the SMTP server and how the connection pool behaves. */
    public static class Smtp {

        /** SMTP hostname. Default {@code localhost} (Mailpit, from the host). */
        public String host = "localhost";

        /** SMTP port. Default 1025, Mailpit's SMTP port. */
        public int port = 1025;

        /** SMTP username. Empty means do not authenticate. Default empty. */
        public String username = "";

        /** SMTP password. Empty when {@link #username} is empty. Default empty. */
        public String password = "";

        /**
         * How the socket is secured. {@code SMTP} is plain text, {@code SMTP_TLS} is
         * STARTTLS, {@code SMTPS} is implicit TLS. Default {@code SMTP}, because the
         * local servers do not speak TLS. Unit: a transport name, not a number.
         */
        public String transport = "SMTP";

        /**
         * Sender used when the event has no {@code from}. Default
         * {@code notification@companyname.com}. The domain is still a placeholder.
         */
        public String fromAddress = "notification@companyname.com";

        /**
         * Hostname in the Message-ID this service generates ({@code <uuid@domain>}).
         * Blank uses the domain of {@link #fromAddress}. Publishers never supply a
         * Message-ID. A value that is not a hostname fails startup, because every
         * later id would be unusable. Default blank. Unit: a hostname, not a number.
         */
        public String messageIdDomain = "";

        /**
         * How long a new TCP connection may take. Default 5 seconds. A hung connect
         * must not freeze the consumer thread.
         */
        public Duration connectTimeout = Duration.ofSeconds(5);

        /**
         * How long a read from the mail server may take, also used as the write timeout.
         * Default 10 seconds.
         */
        public Duration readTimeout = Duration.ofSeconds(10);

        /**
         * How long a send waits for a free pooled connection before failing.
         * Default 10 seconds.
         */
        public Duration poolClaimTimeout = Duration.ofSeconds(10);

        /**
         * How long an idle pooled connection is kept. Default 60 seconds. The mail
         * server closes idle connections; expiring ours first avoids handing a dead
         * socket to the next send.
         */
        public Duration poolIdleTimeout = Duration.ofSeconds(60);

        /** @return the SMTP host */
        public String getHost() { return host; }
        /** @param host SMTP host from configuration */
        public void setHost(String host) { this.host = host; }
        /** @return the SMTP port */
        public int getPort() { return port; }
        /** @param port SMTP port from configuration */
        public void setPort(int port) { this.port = port; }
        /** @return the SMTP username, empty when authentication is off */
        public String getUsername() { return username; }
        /** @param username SMTP username from configuration */
        public void setUsername(String username) { this.username = username; }
        /** @return the SMTP password */
        public String getPassword() { return password; }
        /** @param password SMTP password from configuration */
        public void setPassword(String password) { this.password = password; }
        /** @return SMTP, SMTP_TLS or SMTPS */
        public String getTransport() { return transport; }
        /** @param transport transport name from configuration */
        public void setTransport(String transport) { this.transport = transport; }
        /** @return the default From address */
        public String getFromAddress() { return fromAddress; }
        /** @param fromAddress default From address from configuration */
        public void setFromAddress(String fromAddress) { this.fromAddress = fromAddress; }
        /** @return the Message-ID domain, blank when the from-address domain is used */
        public String getMessageIdDomain() { return messageIdDomain; }
        /** @param messageIdDomain hostname from configuration, or blank to derive one */
        public void setMessageIdDomain(String messageIdDomain) { this.messageIdDomain = messageIdDomain; }
        /** @return the TCP connect timeout */
        public Duration getConnectTimeout() { return connectTimeout; }
        /** @param connectTimeout connect timeout from configuration */
        public void setConnectTimeout(Duration connectTimeout) { this.connectTimeout = connectTimeout; }
        /** @return the SMTP read timeout */
        public Duration getReadTimeout() { return readTimeout; }
        /** @param readTimeout read timeout from configuration */
        public void setReadTimeout(Duration readTimeout) { this.readTimeout = readTimeout; }
        /** @return how long a send waits for a pooled connection */
        public Duration getPoolClaimTimeout() { return poolClaimTimeout; }
        /** @param poolClaimTimeout pool claim timeout from configuration */
        public void setPoolClaimTimeout(Duration poolClaimTimeout) { this.poolClaimTimeout = poolClaimTimeout; }
        /** @return how long an idle pooled connection is kept */
        public Duration getPoolIdleTimeout() { return poolIdleTimeout; }
        /** @param poolIdleTimeout idle timeout from configuration */
        public void setPoolIdleTimeout(Duration poolIdleTimeout) { this.poolIdleTimeout = poolIdleTimeout; }
    }
}
