package com.company.emailservice.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.ApiSecurityConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;

/**
 * The default configuration has no issuer and no dev key. Startup must fail
 * before it can accept a token. The test key in {@code src/test/resources} is
 * cleared on the command line, which outranks application yaml.
 */
class ProductionSecurityFailsTest {

    /**
     * Scenario: startup has an empty dev HMAC secret and no issuer.
     * Expected: the context fails, and the failure text says JWT is not configured.
     */
    @Test
    void defaultConfigurationFailsWithoutAnIssuer() {
        ConfigurableApplicationContext context = null;
        Throwable thrown = null;
        try {
            context = SpringApplication.run(
                    Probe.class,
                    "--email-service.security.dev-hmac-secret=",
                    "--server.port=0",
                    "--spring.main.banner-mode=off");
        } catch (Throwable ex) {
            thrown = ex;
        } finally {
            if (context != null) {
                context.close();
            }
        }
        assertThat(thrown).isNotNull();
        assertThat(messages(thrown)).contains("JWT is not configured");
    }

    /**
     * Scenario: an issuer is set and the audience is blank.
     * Expected: startup fails because email-service.security.audience must be set.
     */
    @Test
    void productionIssuerWithoutAudienceFailsStartup() {
        assertThat(failure(
                "--email-service.security.dev-hmac-secret=",
                "--email-service.security.audience=",
                "--spring.security.oauth2.resourceserver.jwt.issuer-uri=http://127.0.0.1:1",
                "--server.port=0",
                "--spring.main.banner-mode=off"))
                .contains("email-service.security.audience must be set");
    }

    /**
     * Scenario: a JWK-set URI is set and the issuer URI is blank.
     * Expected: startup fails because issuer-uri must be set.
     */
    @Test
    void jwkSetWithoutIssuerFailsStartup() {
        assertThat(failure(
                "--email-service.security.dev-hmac-secret=",
                "--email-service.security.audience=email-service",
                "--spring.security.oauth2.resourceserver.jwt.issuer-uri=",
                "--spring.security.oauth2.resourceserver.jwt.jwk-set-uri=http://127.0.0.1:9/jwks",
                "--server.port=0",
                "--spring.main.banner-mode=off"))
                .contains("issuer-uri must be set");
    }

    /**
     * Scenario: the issuer URI is an unreachable address and the audience is set.
     * Expected: startup still completes with an active context, so discovery against
     * that address is not required before the application is up.
     */
    @Test
    void issuerDiscoveryDoesNotRunAtStartup() {
        ConfigurableApplicationContext context = null;
        try {
            context = SpringApplication.run(
                    Probe.class,
                    "--email-service.security.dev-hmac-secret=",
                    "--email-service.security.audience=email-service",
                    "--spring.security.oauth2.resourceserver.jwt.issuer-uri=http://127.0.0.1:1",
                    "--server.port=0",
                    "--spring.main.banner-mode=off");
            assertThat(context.isActive()).isTrue();
        } finally {
            if (context != null) {
                context.close();
            }
        }
    }

    /** Starts the probe, expects it to fail, and returns the failure text. */
    private static String failure(String... args) {
        ConfigurableApplicationContext context = null;
        Throwable thrown = null;
        try {
            context = SpringApplication.run(Probe.class, args);
        } catch (Throwable ex) {
            thrown = ex;
        } finally {
            if (context != null) {
                context.close();
            }
        }
        assertThat(thrown).isNotNull();
        return messages(thrown);
    }

    /** Joins this throwable's message with the messages of its causes. */
    private static String messages(Throwable thrown) {
        StringBuilder text = new StringBuilder();
        Throwable current = thrown;
        while (current != null) {
            if (current.getMessage() != null) {
                text.append(current.getMessage()).append('\n');
            }
            current = current.getCause();
        }
        return text.toString();
    }

    /**
     * Security only. The full application also refuses to start, but it would
     * fail on Postgres first, and that failure would hide the JWT check.
     */
    @SpringBootConfiguration
    @EnableAutoConfiguration(exclude = {
        DataSourceAutoConfiguration.class,
        DataSourceTransactionManagerAutoConfiguration.class,
        FlywayAutoConfiguration.class,
        KafkaAutoConfiguration.class,
        UserDetailsServiceAutoConfiguration.class
    })
    @Import(ApiSecurityConfig.class)
    static class Probe {
    }
}
