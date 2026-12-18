package com.company.emailservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.simplejavamail.api.mailer.Mailer;

/**
 * Production SMTP is TLS with the server certificate checked. The password is
 * a configuration value and must not appear in the startup log.
 */
class SmtpTransportConfigTest {

    private static final String PASSWORD = "super-secret-mail-password";

    /**
     * Scenario: transport is SMTP_TLS and a username is set.
     * Expected: STARTTLS is required, identity check is on, and nothing trusts every certificate.
     */
    @Test
    void startTlsRequiresACheckedCertificate() {
        EmailServiceProperties.Smtp smtp = smtp("SMTP_TLS");
        Map<String, String> properties = MailerConfig.sessionProperties(smtp, 5_000, 10_000);
        assertThat(properties)
                .containsEntry("mail.smtp.starttls.enable", "true")
                .containsEntry("mail.smtp.starttls.required", "true")
                .containsEntry("mail.smtp.ssl.checkserveridentity", "true")
                .containsEntry("mail.smtp.auth", "true")
                .doesNotContainKey("mail.smtp.ssl.trust")
                .doesNotContainValue("*");
        assertThat(properties.values()).noneMatch(value -> value.contains(PASSWORD));
    }

    /**
     * Scenario: transport is SMTPS.
     * Expected: the implicit-TLS properties are on for both the smtp and smtps prefixes,
     * and STARTTLS is not required.
     */
    @Test
    void smtpsChecksTheCertificateFromTheFirstByte() {
        Map<String, String> properties = MailerConfig.sessionProperties(smtp("SMTPS"), 5_000, 10_000);
        assertThat(properties)
                .containsEntry("mail.smtp.ssl.enable", "true")
                .containsEntry("mail.smtps.ssl.enable", "true")
                .containsEntry("mail.smtps.ssl.checkserveridentity", "true")
                .containsEntry("mail.smtp.starttls.enable", "false");
        assertThat(properties).doesNotContainKey("mail.smtps.ssl.trust");
    }

    /**
     * Scenario: the mailer is built with a password.
     * Expected: the log names the host and says auth is on. The password is absent.
     */
    @Test
    void startupLogDoesNotContainThePassword() {
        Logger logger = (Logger) LoggerFactory.getLogger(MailerConfig.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        EmailServiceProperties properties = new EmailServiceProperties();
        properties.smtp = smtp("SMTP_TLS");
        CapacitySettings capacity = new CapacitySettings();
        capacity.setInstances(1);
        capacity.setTotalRatePerSecond(1);
        capacity.setTotalConnections(1);
        capacity.setRatePerSecond(1);
        capacity.setConnections(1);
        try {
            Mailer mailer = new MailerConfig().mailer(properties, CapacityPlan.from(capacity));
            mailer.shutdownConnectionPool();
            assertThat(logs.list).isNotEmpty();
            assertThat(logs.list).allSatisfy(event -> assertThat(event.getFormattedMessage()).doesNotContain(PASSWORD));
            assertThat(logs.list).anyMatch(event -> event.getFormattedMessage().contains("auth=true"));
        } finally {
            logger.detachAppender(logs);
        }
    }

    private static EmailServiceProperties.Smtp smtp(String transport) {
        EmailServiceProperties.Smtp smtp = new EmailServiceProperties.Smtp();
        smtp.host = "smtp.example.com";
        smtp.port = 587;
        smtp.transport = transport;
        smtp.username = "mailer";
        smtp.password = PASSWORD;
        return smtp;
    }
}
