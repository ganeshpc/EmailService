package com.company.emailservice.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import com.company.emailservice.EmailServiceApplication;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * {@code gateway-iam} mode against Postgres. The caller is an assumed-role ARN
 * plus the gateway secret, which is what API Gateway would add. A JWT is not
 * accepted on its own. Listeners do not start.
 */
@SpringBootTest(classes = EmailServiceApplication.class)
@AutoConfigureMockMvc
class GatewayIamSecurityTest {

    private static final String SECRET = "test-gateway-secret-0123456789abcdef";

    /** Configured with an IAM path. The assumed-role header has no path. */
    private static final String ORDER_ROLE =
            "arn:aws:iam::123456789012:role/team/order-service-role=order-service";

    private static final String BILLING_ROLE =
            "arn:aws:iam::123456789012:role/billing-service-role=billing-service";

    private static final String ORDER_ASSUMED =
            "arn:aws:sts::123456789012:assumed-role/order-service-role/local-session";

    private static final String BILLING_ASSUMED =
            "arn:aws:sts::123456789012:assumed-role/billing-service-role/local-session";

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    static {
        POSTGRES.start();
    }

    /** Points Spring at Postgres and turns on gateway-iam with two roles. */
    @DynamicPropertySource
    static void gateway(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("email-service.security.mode", () -> "gateway-iam");
        registry.add("email-service.security.gateway-secret", () -> SECRET);
        registry.add("email-service.security.iam-callers[0]", () -> ORDER_ROLE);
        registry.add("email-service.security.iam-callers[1]", () -> BILLING_ROLE);
        registry.add("email-service.api.permits-per-period", () -> "1000");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
    }

    @Autowired private MockMvc http;
    @Autowired private JdbcTemplate jdbc;

    /** Drops rows so a status insert and a template claim start clean. */
    @BeforeEach
    void empty() {
        jdbc.update("DELETE FROM send_status");
        jdbc.update("DELETE FROM template_version");
        jdbc.update("DELETE FROM template_owner");
    }

    /**
     * Scenario: the gateway secret matches and the assumed-role ARN maps to the
     * owner, even though the configured role ARN has a path the header does not.
     * Expected: the owner's status is 200 and the owner's template registers and reads back.
     * The other mapped role reading that event is 404, the same as a missing row.
     */
    @Test
    void mappedAssumedRoleReadsItsOwnStatusAndTemplate() throws Exception {
        Instant at = Instant.parse("2026-12-17T12:00:00Z");
        jdbc.update(
                """
                INSERT INTO send_status
                    (event_id, source_service, correlation_id, status, failure_reason, created_at, updated_at)
                VALUES ('gw-evt', 'order-service', 'corr', 'SENT', NULL, ?, ?)
                """,
                OffsetDateTime.ofInstant(at, ZoneOffset.UTC),
                OffsetDateTime.ofInstant(at, ZoneOffset.UTC));

        http.perform(caller(get("/emails/gw-evt/status"), ORDER_ASSUMED))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sourceService").value("order-service"))
                .andExpect(jsonPath("$.status").value("SENT"));
        http.perform(caller(get("/emails/gw-evt/status"), BILLING_ASSUMED))
                .andExpect(status().isNotFound());

        String template = """
                {"subject":"Hi {{name}}","bodyHtml":"<p>Hi {{name}}</p>","requiredVariables":["name"]}
                """;
        http.perform(caller(post("/templates/gw-shipped/versions"), ORDER_ASSUMED)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(template))
                .andExpect(status().isCreated());
        http.perform(caller(get("/templates/gw-shipped/versions/1"), ORDER_ASSUMED))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.templateId").value("gw-shipped"));
        http.perform(caller(get("/templates/gw-shipped/versions/1"), BILLING_ASSUMED))
                .andExpect(status().isNotFound());
    }

    /**
     * Scenario: the secret is wrong, missing, or the ARN header is missing.
     * Expected: each call is 401 with the same problem body, so the response
     * does not say which of those checks failed.
     */
    @Test
    void wrongOrMissingSecretAndMissingArnAreTheSame401() throws Exception {
        MvcResult wrong = http.perform(get("/emails/gw-evt/status")
                        .header("x-email-gateway-secret", "not-the-secret-but-still-long-enough")
                        .header("x-email-caller-arn", ORDER_ASSUMED))
                .andExpect(status().isUnauthorized())
                .andReturn();
        MvcResult missingSecret = http.perform(get("/emails/gw-evt/status")
                        .header("x-email-caller-arn", ORDER_ASSUMED))
                .andExpect(status().isUnauthorized())
                .andReturn();
        MvcResult missingArn = http.perform(get("/emails/gw-evt/status")
                        .header("x-email-gateway-secret", SECRET))
                .andExpect(status().isUnauthorized())
                .andReturn();
        assertThat(wrong.getResponse().getContentAsString())
                .contains("Authentication is required.")
                .isEqualTo(missingSecret.getResponse().getContentAsString())
                .isEqualTo(missingArn.getResponse().getContentAsString());
        assertThat(wrong.getResponse().getContentType()).contains("application/problem+json");
    }

    /**
     * Scenario: the secret is right and the role is not in the caller list.
     * Expected: 403. The role was read, and it is not allowed.
     */
    @Test
    void unmappedRoleIs403() throws Exception {
        http.perform(caller(
                        get("/emails/gw-evt/status"),
                        "arn:aws:sts::123456789012:assumed-role/other-role/local-session"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.detail").value("The caller is not allowed to do that."));
    }

    /**
     * Scenario: an IAM user ARN, or two role ARNs joined by a comma.
     * Expected: both are 401. Neither is one role this service can name.
     */
    @Test
    void userArnAndJoinedArnsAreRejected() throws Exception {
        http.perform(caller(get("/emails/gw-evt/status"), "arn:aws:iam::123456789012:user/alice"))
                .andExpect(status().isUnauthorized());
        String joined = ORDER_ASSUMED + "," + BILLING_ASSUMED;
        http.perform(caller(get("/emails/gw-evt/status"), joined))
                .andExpect(status().isUnauthorized());
    }

    /**
     * Scenario: a bearer token and no gateway headers.
     * Expected: 401. This mode does not decode a JWT.
     */
    @Test
    void jwtAloneIs401() throws Exception {
        http.perform(get("/emails/gw-evt/status").header("Authorization", "Bearer aaa.bbb.ccc"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.detail").value("Authentication is required."));
    }

    /** Adds the two headers the gateway would write for this assumed-role ARN. */
    private static MockHttpServletRequestBuilder caller(MockHttpServletRequestBuilder request, String arn) {
        return request.header("x-email-gateway-secret", SECRET).header("x-email-caller-arn", arn);
    }
}
