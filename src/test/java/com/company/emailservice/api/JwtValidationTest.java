package com.company.emailservice.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.company.emailservice.config.ApiSecurityConfig;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Date;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.Authentication;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * JWK-set path: signature comes from a local key set, and {@code iss} is still
 * checked. The set is served in-process so the test does not need an identity provider.
 */
@SpringBootTest(classes = JwtValidationTest.Slice.class)
@AutoConfigureMockMvc
class JwtValidationTest {

    private static final String ISSUER = "https://idp.example/";
    private static final String AUDIENCE = "email-service";
    private static final RSAKey RSA = rsa();
    private static final HttpServer JWKS = jwks(RSA);

    @DynamicPropertySource
    static void jwt(DynamicPropertyRegistry registry) {
        int port = JWKS.getAddress().getPort();
        registry.add(
                "spring.security.oauth2.resourceserver.jwt.jwk-set-uri",
                () -> "http://127.0.0.1:" + port + "/jwks");
        registry.add("spring.security.oauth2.resourceserver.jwt.issuer-uri", () -> ISSUER);
        registry.add("email-service.security.audience", () -> AUDIENCE);
        registry.add("email-service.security.dev-hmac-secret", () -> "");
    }

    @AfterAll
    static void stopJwks() {
        JWKS.stop(0);
    }

    @Autowired private MockMvc http;

    @Test
    void matchingIssuerAndAudienceIsAccepted() throws Exception {
        http.perform(get("/ping").header("Authorization", "Bearer " + token(ISSUER, AUDIENCE, false)))
                .andExpect(status().isOk())
                .andExpect(content().string("order-service"));
    }

    @Test
    void wrongIssuerIs401() throws Exception {
        http.perform(get("/ping").header("Authorization", "Bearer " + token("https://other.example/", AUDIENCE, false)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void wrongAudienceIs401() throws Exception {
        http.perform(get("/ping").header("Authorization", "Bearer " + token(ISSUER, "other-api", false)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void missingAudienceIs401() throws Exception {
        http.perform(get("/ping").header("Authorization", "Bearer " + token(ISSUER, null, false)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void expiredTokenIs401() throws Exception {
        http.perform(get("/ping").header("Authorization", "Bearer " + token(ISSUER, AUDIENCE, true)))
                .andExpect(status().isUnauthorized());
    }

    private static String token(String issuer, String audience, boolean expired) {
        try {
            Instant expiry = expired ? Instant.now().minusSeconds(600) : Instant.now().plusSeconds(300);
            JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
                    .issuer(issuer)
                    .claim("service_name", "order-service")
                    .issueTime(new Date())
                    .expirationTime(Date.from(expiry));
            if (audience != null) {
                claims.audience(audience);
            }
            SignedJWT jwt = new SignedJWT(
                    new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(RSA.getKeyID()).build(),
                    claims.build());
            jwt.sign(new RSASSASigner(RSA));
            return jwt.serialize();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static RSAKey rsa() {
        try {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            KeyPair pair = generator.generateKeyPair();
            return new RSAKey.Builder((RSAPublicKey) pair.getPublic())
                    .privateKey((RSAPrivateKey) pair.getPrivate())
                    .keyID("test-key")
                    .build();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static HttpServer jwks(RSAKey key) {
        try {
            byte[] body = new JWKSet(key.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/jwks", exchange -> {
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            server.start();
            return server;
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    /**
     * Security and one protected route. No database and no Kafka: those would
     * hide a JWT failure behind a connection error.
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
    @RestController
    static class Slice {
        @GetMapping("/ping")
        String ping(Authentication authentication) {
            return authentication.getName();
        }
    }
}
