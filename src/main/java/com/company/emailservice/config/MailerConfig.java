package com.company.emailservice.config;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.simplejavamail.api.mailer.Mailer;
import org.simplejavamail.api.mailer.config.TransportStrategy;
import org.simplejavamail.mailer.MailerBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The SMTP client and its connection pool.
 *
 * <p>A connection pool keeps a small set of open SMTP connections and lends one out
 * for each send, instead of opening a TCP connection, saying hello, and closing it
 * for every email. The mail server allows 20 connections in total. This process takes
 * its static slice from {@link CapacityPlan} (5 at 4 instances, 6 at 3). Simple Java
 * Mail's pool checks a connection before use and drops dead ones; {@code pool-idle-timeout}
 * also closes idle connections, because the server closes those itself.
 *
 * <p>The {@code batch-module} dependency is what makes the pool real. Without it the
 * same builder calls would still compile, but each send would open its own connection.
 *
 * <p>Sends are synchronous. We have to know the server accepted the message before the
 * status row becomes SENT and the offset is committed. An async send would return
 * before that answer.
 */
@Configuration
public class MailerConfig {

    private static final Logger log = LoggerFactory.getLogger(MailerConfig.class);

    /**
     * Divides the mail server's budget across the configured instance count and logs
     * both the derived slice and the effective one. The split is static: a dead
     * instance leaves its share unused until the count in configuration changes.
     *
     * @param settings totals and optional overrides
     * @return the rate and pool this process will use
     */
    @Bean
    public CapacityPlan capacityPlan(CapacitySettings settings) {
        CapacityPlan plan = CapacityPlan.from(settings);
        log.info(
                "capacity instances={} derivedRate={}/s derivedPool={} effectiveRate={}/s effectivePool={} "
                        + "(static split of {}/s and {} connections; no shared limiter)",
                plan.instances(),
                plan.derivedRate(),
                plan.derivedConnections(),
                plan.ratePerSecond(),
                plan.connections(),
                settings.getTotalRatePerSecond(),
                settings.getTotalConnections());
        return plan;
    }

    @Bean
    public Mailer mailer(EmailServiceProperties properties, CapacityPlan plan) {
        EmailServiceProperties.Smtp smtp = properties.smtp;
        log.info(
                "smtp target {}:{} connectTimeout={} pool={}",
                smtp.host,
                smtp.port,
                smtp.connectTimeout,
                plan.connections());
        int connectMs = millis(smtp.connectTimeout, "email-service.smtp.connect-timeout");
        int readMs = millis(smtp.readTimeout, "email-service.smtp.read-timeout");
        int claimMs = millis(smtp.poolClaimTimeout, "email-service.smtp.pool-claim-timeout");
        int idleMs = millis(smtp.poolIdleTimeout, "email-service.smtp.pool-idle-timeout");

        var builder = blank(smtp.username)
                ? MailerBuilder.withSMTPServer(smtp.host, smtp.port)
                : MailerBuilder.withSMTPServer(smtp.host, smtp.port, smtp.username, smtp.password);

        TransportStrategy chosen = strategy(smtp.transport);
        if (chosen == TransportStrategy.SMTP) {
            // Angus Mail turns STARTTLS on unless told not to. Mailpit and GreenMail
            // speak plain SMTP only, and a TLS handshake there fails the send.
            // The flag lives on the shared enum value, so every plain-SMTP mailer
            // in this process gets the same behaviour.
            chosen.setOpportunisticTLS(false);
        }

        // Core size 0: do not keep connections open when nothing is sending. The
        // maximum is still the pool cap, so a burst reuses connections up to that cap
        // and then waits (pool-claim-timeout) instead of opening unbounded sockets.
        return builder
                .withTransportStrategy(chosen)
                .withConnectionPoolCoreSize(0)
                .withConnectionPoolMaxSize(plan.connections())
                .withConnectionPoolClaimTimeoutMillis(claimMs)
                .withConnectionPoolExpireAfterMillis(idleMs)
                .withProperty("mail.smtp.connectiontimeout", Integer.toString(connectMs))
                .withProperty("mail.smtp.timeout", Integer.toString(readMs))
                .withProperty("mail.smtp.writetimeout", Integer.toString(readMs))
                .withProperty("mail.smtp.starttls.enable", startTls(smtp.transport))
                .withProperty("mail.smtp.starttls.required", "false")
                .withProperty("mail.smtp.ssl.enable", Boolean.toString("SMTPS".equalsIgnoreCase(smtp.transport)))
                .withProperty("mail.smtp.auth", Boolean.toString(!blank(smtp.username)))
                .buildMailer();
    }

    /**
     * Maps the configuration name onto Simple Java Mail's transport enum.
     *
     * @param name {@code SMTP}, {@code SMTP_TLS} or {@code SMTPS}, ignoring case
     * @return the matching transport strategy
     */
    private static TransportStrategy strategy(String name) {
        if (name == null) {
            throw new IllegalStateException("email-service.smtp.transport is required");
        }
        return switch (name.trim().toUpperCase()) {
            case "SMTP" -> TransportStrategy.SMTP;
            case "SMTP_TLS" -> TransportStrategy.SMTP_TLS;
            case "SMTPS" -> TransportStrategy.SMTPS;
            default -> throw new IllegalStateException(
                    "email-service.smtp.transport must be SMTP, SMTP_TLS or SMTPS");
        };
    }

    /**
     * STARTTLS is only asked for when the transport says so. Mailpit and GreenMail
     * reject a client that demands it.
     *
     * @param transport the configured transport name
     * @return {@code "true"} or {@code "false"} for the Jakarta Mail property
     */
    private static String startTls(String transport) {
        return Boolean.toString(transport != null && "SMTP_TLS".equalsIgnoreCase(transport.trim()));
    }

    /**
     * Converts a timeout to the milliseconds the mail library expects, and rejects
     * a zero or huge value that would either disable the timeout or overflow the int
     * the library stores.
     *
     * @param duration configured timeout
     * @param name property name, used in the error so the operator knows what to fix
     * @return the timeout in milliseconds
     */
    private static int millis(Duration duration, String name) {
        if (duration == null) {
            throw new IllegalStateException(name + " is required");
        }
        long millis = duration.toMillis();
        if (millis <= 0 || millis > Integer.MAX_VALUE) {
            throw new IllegalStateException(name + " must be a positive timeout that fits in an int of milliseconds");
        }
        return (int) millis;
    }

    /**
     * @param value a username or password from configuration
     * @return true when there is nothing to authenticate with
     */
    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
