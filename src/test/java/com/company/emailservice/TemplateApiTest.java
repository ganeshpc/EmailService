package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.company.emailservice.template.RegisteredVersion;
import com.company.emailservice.template.RenderedEmail;
import com.company.emailservice.template.TemplateDraft;
import com.company.emailservice.template.TemplateIdTakenException;
import com.company.emailservice.template.TemplateRenderer;
import com.company.emailservice.template.TemplateRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Template registry against Postgres. Kafka listeners do not start.
 *
 * <p>Versions are assigned by the server. 409 means another service already
 * claimed the id. GET and preview hide that row behind the same 404 as a miss.
 */
@SpringBootTest
@AutoConfigureMockMvc
class TemplateApiTest {

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    static {
        POSTGRES.start();
    }

    /** Points Spring at Postgres and keeps the Kafka listeners off. */
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "1000");
        registry.add("email-service.protection.sliding-window-size", () -> "1000");
    }

    @Autowired private MockMvc http;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper mapper;
    @Autowired private TemplateRepository repository;
    @Autowired private TemplateRenderer renderer;
    @Value("${email-service.security.dev-hmac-secret}") private String secret;
    @Value("${email-service.security.service-name-claim}") private String claim;
    @Value("${email-service.security.audience}") private String audience;

    /**
     * Scenario: an earlier test may have registered templates.
     * Expected: no template versions or owners remain.
     */
    @BeforeEach
    void emptyTemplates() {
        jdbc.update("DELETE FROM template_version");
        jdbc.update("DELETE FROM template_owner");
    }

    /**
     * Scenario: order-service registers order-shipped.
     * Expected: 201, Location names version 1, and the owner can read it back.
     */
    @Test
    void registerReturns201AndTheOwnerCanReadIt() throws Exception {
        http.perform(post("/templates/order-shipped/versions")
                        .header("Authorization", bearer("order-service"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("Your order {{orderNumber}}", "<p>OWNER-ONLY-HTML {{name}}</p>",
                                List.of("orderNumber", "name"))))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "/templates/order-shipped/versions/1"))
                .andExpect(jsonPath("$.version").value(1))
                .andExpect(jsonPath("$.owningService").value("order-service"));
        http.perform(get("/templates/order-shipped/versions/1").header("Authorization", bearer("order-service")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.subject").value("Your order {{orderNumber}}"))
                .andExpect(jsonPath("$.bodyHtml").value("<p>OWNER-ONLY-HTML {{name}}</p>"));
        http.perform(post("/templates/order-shipped/versions")).andExpect(status().isUnauthorized());
    }

    /**
     * Scenario: a second registration, then a read of version 1.
     * Expected: version 1's subject is unchanged. PUT and DELETE are not routes.
     */
    @Test
    void secondVersionDoesNotChangeTheFirstAndThereIsNoUpdate() throws Exception {
        String auth = bearer("order-service");
        postVersion(auth, "order-shipped", "Subject A", "<p>A</p>", List.of("name"));
        postVersion(auth, "order-shipped", "Subject B", "<p>B</p>", List.of("name"));
        http.perform(get("/templates/order-shipped/versions/1").header("Authorization", auth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.subject").value("Subject A"))
                .andExpect(jsonPath("$.bodyHtml").value("<p>A</p>"));
        http.perform(get("/templates/order-shipped/versions/2").header("Authorization", auth))
                .andExpect(jsonPath("$.subject").value("Subject B"));
        http.perform(put("/templates/order-shipped/versions/1").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isMethodNotAllowed());
        http.perform(delete("/templates/order-shipped/versions/1").header("Authorization", auth))
                .andExpect(status().isMethodNotAllowed());
    }

    /**
     * Scenario: two registrations of a new id at the same moment, same service.
     * Expected: versions 1 and 2, both committed. The row lock assigns the numbers.
     */
    @Test
    void concurrentRegistrationsGetDistinctVersions() throws Exception {
        TemplateDraft draft = new TemplateDraft("Hello {{name}}", "<p>{{name}}</p>", null, List.of("name"));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier barrier = new CyclicBarrier(2);
        try {
            Callable<Integer> call = () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return repository.register("order-service", "race-versions", draft).version();
            };
            Future<Integer> first = pool.submit(call);
            Future<Integer> second = pool.submit(call);
            assertThat(Set.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(1, 2);
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Scenario: order-service and billing-service register the same new id together.
     * Expected: one insert wins and the other is refused. A later HTTP register
     * from the loser is 409. The loser cannot read or preview the HTML.
     */
    @Test
    void firstRegistrationClaimsTheId() throws Exception {
        TemplateDraft draft = new TemplateDraft("Hello", "<p>OWNER-ONLY-HTML</p>", null, List.of());
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier barrier = new CyclicBarrier(2);
        try {
            Future<String> order = pool.submit(() -> claim("order-service", "race-owner", barrier, draft));
            Future<String> billing = pool.submit(() -> claim("billing-service", "race-owner", barrier, draft));
            List<String> results = List.of(order.get(10, TimeUnit.SECONDS), billing.get(10, TimeUnit.SECONDS));
            assertThat(results.stream().filter("taken"::equals).count()).isEqualTo(1);
            String winner = results.stream().filter(item -> !"taken".equals(item)).findFirst().orElseThrow();
            assertThat(repository.find("race-owner", 1).orElseThrow().owningService()).isEqualTo(winner);
            assertThat(repository.find("race-owner", 2)).isEmpty();
        } finally {
            pool.shutdownNow();
        }

        postVersion(bearer("order-service"), "order-shipped", "S", "<p>OWNER-ONLY-HTML</p>", List.of("name"));
        http.perform(post("/templates/order-shipped/versions")
                        .header("Authorization", bearer("billing-service"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("S", "<p>nope</p>", List.of("name"))))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.detail").value("template id is already claimed by another service"));
        String hidden = http.perform(get("/templates/order-shipped/versions/1")
                        .header("Authorization", bearer("billing-service")))
                .andExpect(status().isNotFound())
                .andReturn().getResponse().getContentAsString();
        assertThat(hidden).contains("No template for that id and version.").doesNotContain("OWNER-ONLY-HTML");
        String preview = http.perform(post("/templates/order-shipped/versions/1/preview")
                        .header("Authorization", bearer("billing-service"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"data\":{\"name\":\"Ada\"}}"))
                .andExpect(status().isNotFound())
                .andReturn().getResponse().getContentAsString();
        assertThat(preview).doesNotContain("OWNER-ONLY-HTML");
    }

    /**
     * Scenario: preview data omits required names.
     * Expected: 400, and the detail lists each missing name. A line break in a
     * value is also 400, because it would inject a header.
     */
    @Test
    void previewListsMissingVariablesAndRejectsALineBreak() throws Exception {
        String auth = bearer("order-service");
        postVersion(auth, "order-shipped", "Hi {{name}}", "<p>{{name}}</p>", List.of("name", "trackingLink"));
        http.perform(post("/templates/order-shipped/versions/1/preview")
                        .header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"data\":{}}"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.detail").value("missing required variables: name, trackingLink"));
        http.perform(post("/templates/order-shipped/versions/1/preview")
                        .header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"data\":{\"name\":\"a\\nb\",\"trackingLink\":\"https://example.com\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("rendered subject contains a line break"));
    }

    /**
     * Scenario: the id, the HTML size, or the template text is rejected.
     * Expected: 400, and nothing is stored. A partial is refused and the
     * classpath file secret.hbs is not in the response.
     */
    @Test
    void badIdOversizePartialAndNonCompilingAre400() throws Exception {
        String auth = bearer("order-service");
        http.perform(post("/templates/Not_Valid/versions").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("S", "<p>x</p>", List.of())))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(
                        "template id must be a lowercase slug of at most 64 characters"));
        http.perform(post("/templates/too-big/versions").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("S", "a".repeat(512_001), List.of())))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("bodyHtml is 512001 bytes, the maximum is 512000"));
        http.perform(post("/templates/broken/versions").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("S", "{{#if name}}", List.of())))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail", org.hamcrest.Matchers.containsString("does not compile")));
        String partial = http.perform(post("/templates/with-partial/versions").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body("S", "Hello {{> secret}}", List.of())))
                .andExpect(status().isBadRequest())
                .andReturn().getResponse().getContentAsString();
        assertThat(partial).contains("partials are not allowed").doesNotContain("SECRET_FILE_CONTENTS");
        Integer rows = jdbc.queryForObject("SELECT count(*) FROM template_version", Integer.class);
        assertThat(rows).isZero();
    }

    /**
     * Scenario: the same version is rendered twice.
     * Expected: the database is read once. The second render uses the cache.
     */
    @Test
    void secondRenderDoesNotHitTheDatabase() throws Exception {
        repository.register("order-service", "cache-hit",
                new TemplateDraft("Hello {{name}}", "<p>{{name}}</p>", null, List.of("name")));
        long before = repository.databaseLoads();
        Map<String, Object> data = Map.of("name", "Ada");
        RenderedEmail first = renderer.render("order-service", "cache-hit", 1, data);
        RenderedEmail second = renderer.render("order-service", "cache-hit", 1, data);
        assertThat(first.subject()).isEqualTo("Hello Ada");
        assertThat(second.subject()).isEqualTo("Hello Ada");
        assertThat(repository.databaseLoads() - before).isEqualTo(1);
    }

    /** Waits for the other registrant, then returns the owner or {@code taken}. */
    private String claim(String service, String id, CyclicBarrier barrier, TemplateDraft draft) throws Exception {
        barrier.await(5, TimeUnit.SECONDS);
        try {
            RegisteredVersion created = repository.register(service, id, draft);
            return created.owningService();
        } catch (TemplateIdTakenException ex) {
            return "taken";
        }
    }

    /** Posts one template version and expects 201. */
    private void postVersion(String auth, String id, String subject, String html, List<String> vars) throws Exception {
        http.perform(post("/templates/" + id + "/versions").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body(subject, html, vars)))
                .andExpect(status().isCreated());
    }

    /** JSON for a subject, HTML body, and required variables. */
    private String body(String subject, String html, List<String> vars) throws Exception {
        return mapper.writeValueAsString(Map.of(
                "subject", subject, "bodyHtml", html, "requiredVariables", vars));
    }

    /** Authorization header for a short-lived token of this service. */
    private String bearer(String service) {
        return "Bearer " + ApiTokens.sign(
                secret, claim, service, Instant.now().plus(Duration.ofMinutes(5)), true, audience);
    }
}
