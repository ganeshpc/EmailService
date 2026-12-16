package com.company.emailservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Prometheus is scraped on the metrics port. The API port keeps health and refuses metrics.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.listener.auto-startup=false",
        "email-service.observability.metrics-port=18081",
        "email-service.observability.lag-probe-enabled=false",
        "email-service.protection.minimum-number-of-calls=1000",
        // Boot tests turn metric export off. This scrape endpoint is what the test is about.
        "management.prometheus.metrics.export.enabled=true"
})
class ActuatorExposureTest {

    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withStartupTimeout(Duration.ofMinutes(3));

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @LocalServerPort
    private int apiPort;

    /**
     * Scenario: Prometheus and a caller both ask for metrics, and a load balancer asks for health.
     * Expected: health on the API port is 200. Metrics on the API port are not 200.
     * Metrics on port 18081 are 200 and include the breaker gauge.
     */
    @Test
    void prometheusIsOnlyOnTheMetricsPort() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + apiPort + "/actuator/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        HttpResponse<String> denied = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + apiPort + "/actuator/prometheus")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        HttpResponse<String> scraped = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:18081/actuator/prometheus"))
                        .timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"UP\"");
        assertThat(denied.statusCode()).isIn(401, 403);
        assertThat(scraped.statusCode()).as(scraped.body()).isEqualTo(200);
        assertThat(scraped.body()).contains("email_circuit_breaker_open");
    }
}
