package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.company.emailservice.api.PollRateLimiter;
import com.company.emailservice.send.ProtectedSend;
import com.company.emailservice.status.SendStatusRepository;
import com.company.emailservice.status.StatusExpiryJob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Status API against Postgres. Kafka listeners do not start: these tests insert
 * rows directly. The dev HMAC key comes from src/test/resources.
 */
@SpringBootTest
@AutoConfigureMockMvc
class StatusApiTest {

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("email-service.api.permits-per-period", () -> "1000");
        registry.add("email-service.api.limit-refresh", () -> "60s");
        registry.add("email-service.retention.batch-size", () -> "2");
        registry.add("email-service.retention.run-delay", () -> "24h");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
    }

    @Autowired private MockMvc http;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private DataSource dataSource;
    @Autowired private SendStatusRepository statuses;
    @Autowired private StatusExpiryJob expiry;
    @Autowired private PollRateLimiter polls;
    @Autowired private ProtectedSend sends;
    @Value("${email-service.security.dev-hmac-secret}") private String secret;
    @Value("${email-service.security.service-name-claim}") private String claim;
    @Value("${email-service.security.audience}") private String audience;

    @BeforeEach
    void emptyStatus() {
        jdbc.update("DELETE FROM send_status");
    }

    @AfterEach
    void closeBreaker() {
        sends.circuitBreaker().reset();
    }

    @Test
    void ownerReadsStatus() throws Exception {
        Instant at = Instant.parse("2026-12-17T12:00:00Z");
        insert("evt-1", "order-service", "FAILED", "rejected", at, at);
        http.perform(get("/emails/evt-1/status").header("Authorization", bearer("order-service")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value("evt-1"))
                .andExpect(jsonPath("$.sourceService").value("order-service"))
                .andExpect(jsonPath("$.correlationId").value("corr-evt-1"))
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.failureReason").value("rejected"))
                .andExpect(jsonPath("$.createdAt").value("2026-12-17T12:00:00Z"))
                .andExpect(jsonPath("$.updatedAt").value("2026-12-17T12:00:00Z"));
    }

    @Test
    void otherServiceAndUnknownIdAreTheSame404() throws Exception {
        insert("evt-1", "order-service", "SENT", null, Instant.now(), Instant.now());
        String hidden = http.perform(get("/emails/evt-1/status").header("Authorization", bearer("billing-service")))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andReturn().getResponse().getContentAsString();
        String missing = http.perform(get("/emails/no-such-id/status").header("Authorization", bearer("order-service")))
                .andExpect(status().isNotFound())
                .andReturn().getResponse().getContentAsString();
        assertThat(hidden).contains("No status for that event.");
        assertThat(missing).contains("No status for that event.");
        assertThat(hidden).doesNotContain("order-service");
    }

    @Test
    void missingInvalidExpiredAndClaimlessTokensAre401() throws Exception {
        http.perform(get("/emails/evt-1/status")).andExpect(status().isUnauthorized());
        String wrongKey = ApiTokens.sign(
                "wrong-hmac-key-at-least-32-bytes-long!!", claim, "order-service",
                Instant.now().plus(Duration.ofMinutes(5)), true, audience);
        http.perform(get("/emails/evt-1/status").header("Authorization", "Bearer " + wrongKey))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"));
        String expired = ApiTokens.sign(
                secret, claim, "order-service", Instant.now().minus(Duration.ofMinutes(10)), true, audience);
        http.perform(get("/emails/evt-1/status").header("Authorization", "Bearer " + expired))
                .andExpect(status().isUnauthorized());
        String noClaim = ApiTokens.sign(
                secret, claim, "order-service", Instant.now().plus(Duration.ofMinutes(5)), false, audience);
        http.perform(get("/emails/evt-1/status").header("Authorization", "Bearer " + noClaim))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void failuresAreTheCallersRowsNewestFirst() throws Exception {
        Instant older = Instant.parse("2026-12-16T00:00:00Z");
        Instant newer = Instant.parse("2026-12-17T00:00:00Z");
        insert("order-a", "order-service", "FAILED", "a", older, older);
        insert("order-b", "order-service", "FAILED", "b", older, older);
        insert("order-new", "order-service", "FAILED", "new", newer, newer);
        insert("order-sent", "order-service", "SENT", null, newer, newer);
        insert("order-pending", "order-service", "PENDING", null, newer, newer);
        insert("bill-failed", "billing-service", "FAILED", "nope", newer, newer);
        insert("order-ancient", "order-service", "FAILED", "old", older.minus(Duration.ofDays(10)), older.minus(Duration.ofDays(10)));
        String from = "2026-12-15T00:00:00Z";
        String to = "2026-12-18T00:00:00Z";
        http.perform(get("/emails/failures").param("from", from).param("to", to)
                        .header("Authorization", bearer("order-service")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(3))
                .andExpect(jsonPath("$.items[0].eventId").value("order-new"))
                .andExpect(jsonPath("$.items[1].eventId").value("order-b"))
                .andExpect(jsonPath("$.items[2].eventId").value("order-a"));
        http.perform(get("/emails/failures").param("from", from).param("to", to).param("status", "PENDING")
                        .header("Authorization", bearer("order-service")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].eventId").value("order-pending"));
        http.perform(get("/emails/failures").param("from", from).param("to", to).param("page", "0").param("size", "2")
                        .header("Authorization", bearer("order-service")))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.items[0].eventId").value("order-new"))
                .andExpect(jsonPath("$.items[1].eventId").value("order-b"));
        http.perform(get("/emails/failures").param("from", from).param("to", to).param("page", "1").param("size", "2")
                        .header("Authorization", bearer("order-service")))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].eventId").value("order-a"));
    }

    @Test
    void badWindowsAndPageSizesAre400() throws Exception {
        String auth = bearer("order-service");
        http.perform(get("/emails/failures").param("to", "2026-12-17T00:00:00Z").header("Authorization", auth))
                .andExpect(status().isBadRequest());
        http.perform(get("/emails/failures")
                        .param("from", "2026-12-18T00:00:00Z").param("to", "2026-12-17T00:00:00Z")
                        .header("Authorization", auth))
                .andExpect(status().isBadRequest());
        http.perform(get("/emails/failures")
                        .param("from", "2026-12-01T00:00:00Z").param("to", "2026-12-17T00:00:00Z")
                        .header("Authorization", auth))
                .andExpect(status().isBadRequest());
        http.perform(get("/emails/failures")
                        .param("from", "2026-12-16T00:00:00Z").param("to", "2026-12-17T00:00:00Z")
                        .param("status", "NOPE").header("Authorization", auth))
                .andExpect(status().isBadRequest());
        http.perform(get("/emails/failures")
                        .param("from", "2026-12-16T00:00:00Z").param("to", "2026-12-17T00:00:00Z")
                        .param("size", "101").header("Authorization", auth))
                .andExpect(status().isBadRequest());
        http.perform(get("/emails/failures")
                        .param("from", "2026-12-16T00:00:00Z").param("to", "2026-12-17T00:00:00Z")
                        .param("page", "-1").header("Authorization", auth))
                .andExpect(status().isBadRequest());
    }

    @Test
    void exceedingTheLimitIs429AndAnotherServiceIsNot() throws Exception {
        Instant now = Instant.now();
        insert("rate-row", "rate-service", "FAILED", "x", now, now);
        insert("bill-row", "billing-service", "FAILED", "x", now, now);
        var limiter = polls.rateLimiter("rate-service");
        limiter.changeLimitForPeriod(1);
        limiter.changeTimeoutDuration(Duration.ofMillis(1));
        while (limiter.acquirePermission()) {
            // Empty permits left from the wide test limit. The period is 60s, so it does not refill.
        }
        limiter.changeTimeoutDuration(Duration.ZERO);
        http.perform(get("/emails/rate-row/status").header("Authorization", bearer("rate-service")))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "60"));
        http.perform(get("/emails/bill-row/status").header("Authorization", bearer("billing-service")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value("bill-row"));
    }

    @Test
    void wrongOrMissingAudienceIs401() throws Exception {
        Instant now = Instant.now();
        insert("evt-aud", "order-service", "SENT", null, now, now);
        Instant later = now.plus(Duration.ofMinutes(5));
        String wrong = ApiTokens.sign(secret, claim, "order-service", later, true, "other-api");
        http.perform(get("/emails/evt-aud/status").header("Authorization", "Bearer " + wrong))
                .andExpect(status().isUnauthorized());
        String missing = ApiTokens.sign(secret, claim, "order-service", later, true, null);
        http.perform(get("/emails/evt-aud/status").header("Authorization", "Bearer " + missing))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void healthIsUpWithoutATokenWhileTheBreakerIsOpen() throws Exception {
        sends.circuitBreaker().transitionToOpenState();
        http.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void expiryDeletesOldRowsInBatchesAndKeepsYoungPending() throws Exception {
        Instant old = Instant.now().minus(Duration.ofDays(40));
        Instant young = Instant.now().minus(Duration.ofHours(1));
        insert("young-sent", "order-service", "SENT", null, young, young);
        insert("young-pending", "order-service", "PENDING", null, young, young);
        insert("retried-pending", "order-service", "PENDING", null, old, young);
        insert("old-pending", "order-service", "PENDING", null, old, old);
        insert("old-sent", "order-service", "SENT", null, old, old);
        insert("old-failed", "order-service", "FAILED", "nope", old, old);
        for (int i = 0; i < 5; i++) {
            insert("batch-" + i, "order-service", "FAILED", "old", old, old);
        }
        try (Connection connection = dataSource.getConnection()) {
            assertThat(statuses.deleteOlderThan(connection, Instant.now().minus(Duration.ofDays(30)), 2)).isEqualTo(2);
        }
        assertThat(rows()).isEqualTo(9);
        assertThat(expiry.deleteExpired()).isEqualTo(6);
        assertThat(ids()).containsExactlyInAnyOrder("young-sent", "young-pending", "retried-pending");
    }

    @Test
    void expirySkipsWhenAnotherInstanceHoldsTheLock() throws Exception {
        Instant old = Instant.now().minus(Duration.ofDays(40));
        insert("lock-old", "order-service", "FAILED", "old", old, old);
        try (Connection held = dataSource.getConnection()) {
            advisory(held, "SELECT pg_try_advisory_lock(?)");
            try {
                assertThat(expiry.deleteExpired()).isZero();
                assertThat(count("lock-old")).isEqualTo(1);
            } finally {
                advisory(held, "SELECT pg_advisory_unlock(?)");
            }
        }
        assertThat(expiry.deleteExpired()).isEqualTo(1);
        assertThat(count("lock-old")).isZero();
    }

    private String bearer(String service) {
        return "Bearer " + ApiTokens.sign(
                secret, claim, service, Instant.now().plus(Duration.ofMinutes(5)), true, audience);
    }

    private void insert(
            String id, String service, String status, String reason, Instant created, Instant updated) {
        jdbc.update(
                """
                INSERT INTO send_status
                    (event_id, source_service, correlation_id, status, failure_reason, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                id, service, "corr-" + id, status, reason, at(created), at(updated));
    }

    private static OffsetDateTime at(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private int rows() {
        Integer count = jdbc.queryForObject("SELECT count(*) FROM send_status", Integer.class);
        return count == null ? 0 : count;
    }

    private int count(String id) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM send_status WHERE event_id = ?", Integer.class, id);
        return count == null ? 0 : count;
    }

    private java.util.List<String> ids() {
        return jdbc.queryForList("SELECT event_id FROM send_status ORDER BY event_id", String.class);
    }

    private static void advisory(Connection connection, String sql) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, StatusExpiryJob.LOCK_ID);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                assertThat(rs.getBoolean(1)).isTrue();
            }
        }
    }
}
