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
 * {@code gateway-iam} refuses to start when the secret or the caller list
 * cannot be used. The slice has no database, so a JWT or gateway failure is
 * not hidden behind Postgres.
 */
class GatewayIamStartupTest {

    private static final String SECRET = "test-gateway-secret-0123456789abcdef";

    private static final String ONE_ROLE =
            "arn:aws:iam::123456789012:role/order-service-role=order-service";

    /**
     * Scenario: gateway-iam and a secret shorter than 32 characters.
     * Expected: startup fails and the text names the gateway secret, not a JWT issuer.
     */
    @Test
    void shortSecretFailsStartup() {
        assertThat(failure(
                "--email-service.security.mode=gateway-iam",
                "--email-service.security.gateway-secret=short-secret",
                "--email-service.security.iam-callers=" + ONE_ROLE))
                .contains("gateway-secret must be at least 32 characters")
                .doesNotContain("short-secret");
    }

    /**
     * Scenario: gateway-iam, a long secret, and no callers.
     * Expected: startup fails because the caller list is empty.
     */
    @Test
    void emptyCallersFailStartup() {
        assertThat(failure(
                "--email-service.security.mode=gateway-iam",
                "--email-service.security.gateway-secret=" + SECRET))
                .contains("iam-callers must list at least one role");
    }

    /**
     * Scenario: the same account and role name are mapped to two services.
     * One ARN has a path and the other does not. That is still one role.
     * Expected: startup fails and names the role, not the secret.
     */
    @Test
    void duplicateRoleFailsStartup() {
        String callers = "arn:aws:iam::123456789012:role/order-service-role=order-service,"
                + "arn:aws:iam::123456789012:role/team/order-service-role=billing-service";
        assertThat(failure(
                "--email-service.security.mode=gateway-iam",
                "--email-service.security.gateway-secret=" + SECRET,
                "--email-service.security.iam-callers=" + callers))
                .contains("more than one service")
                .contains("order-service-role")
                .doesNotContain(SECRET);
    }

    /**
     * Scenario: mode is neither jwt nor gateway-iam.
     * Expected: startup fails and names the mode property.
     */
    @Test
    void badModeFailsStartup() {
        assertThat(failure("--email-service.security.mode=basic"))
                .contains("email-service.security.mode must be jwt or gateway-iam");
    }

    /** Starts the probe, expects it to fail, and returns the failure text. */
    private static String failure(String... extra) {
        String[] args = new String[extra.length + 2];
        args[0] = "--server.port=0";
        args[1] = "--spring.main.banner-mode=off";
        System.arraycopy(extra, 0, args, 2, extra.length);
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
     * fail on Postgres first, and that failure would hide this check.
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
