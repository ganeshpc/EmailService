package com.company.emailservice.config;

import com.company.emailservice.api.ProblemResponses;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import com.company.emailservice.observe.ObservabilitySettings;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtAudienceValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.jwt.SupplierJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;
import org.springframework.util.StringUtils;

/**
 * Authentication for every API except health.
 *
 * <p>{@code email-service.security.mode} picks the chain. {@code jwt} is a
 * resource server: a bearer token, then the service name from the configured
 * claim. {@code gateway-iam} reads the two headers API Gateway adds and does
 * not decode a JWT. Template and status endpoints share the chain. There is no
 * browser session and no cookie, so CSRF does not apply. A CSRF attack rides a
 * cookie the browser attaches on its own. This API has no such cookie.
 *
 * <p>{@code /actuator/health} is open because the load balancer and ECS call it
 * with no token. An open circuit breaker is not part of that health check. ECS
 * would replace the task during a mail outage, and the new task would fail the
 * same way. The process is up. Breaker state is an alert, not liveness.
 *
 * <p>See docs/concepts.md, "JWT, bearer tokens, and resource servers".
 */
@Configuration
@EnableConfigurationProperties({SecuritySettings.class, ObservabilitySettings.class})
public class ApiSecurityConfig {

    private static final Logger log = LoggerFactory.getLogger(ApiSecurityConfig.class);

    private static final String MISSING_TOKEN =
            "A bearer token signed by the configured issuer, with the service name claim, is required.";

    private final ObjectMapper objectMapper;
    private final SecuritySettings security;
    private final ObservabilitySettings observability;

    /**
     * @param objectMapper writes problem documents for 401 and 403
     * @param security claim name and the optional dev key
     */
    public ApiSecurityConfig(
            ObjectMapper objectMapper, SecuritySettings security, ObservabilitySettings observability) {
        this.objectMapper = objectMapper;
        this.security = security;
        this.observability = observability;
    }

    /**
     * Health is anonymous. Prometheus is refused on this port. Everything else
     * needs a token whose service-name claim is present. The claim value becomes
     * {@link Authentication#getName()}.
     *
     * @param http security builder
     * @return the API filter chain
     * @throws Exception when the builder rejects a setting
     */
    @Bean
    @ConditionalOnProperty(name = "email-service.security.mode", havingValue = "jwt", matchIfMissing = true)
    public SecurityFilterChain apiSecurity(HttpSecurity http) throws Exception {
        http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                        .requestMatchers("/actuator/prometheus").denyAll()
                        .anyRequest().authenticated())
                .oauth2ResourceServer(oauth2 -> oauth2
                        .jwt(jwt -> jwt.jwtAuthenticationConverter(this::serviceAuthentication))
                        .authenticationEntryPoint(this::unauthorized)
                        .accessDeniedHandler(this::forbidden));
        return http.build();
    }

    /**
     * Gateway IAM chain. The filter maps the caller ARN to a service name when
     * the gateway secret matches. No JWT decoder is created in this mode, so
     * startup does not contact an identity provider. Health stays open. The
     * metrics port is still the other chain.
     *
     * @param http security builder
     * @return the API filter chain for {@code gateway-iam}
     * @throws Exception when the builder rejects a setting
     */
    @Bean
    @ConditionalOnProperty(name = "email-service.security.mode", havingValue = "gateway-iam")
    public SecurityFilterChain gatewayIamSecurity(HttpSecurity http) throws Exception {
        GatewayIamFilter gateway = new GatewayIamFilter(
                objectMapper, security.getGatewaySecret(), security.directory());
        http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                        .requestMatchers("/actuator/prometheus").denyAll()
                        .anyRequest().authenticated())
                .addFilterBefore(gateway, AuthorizationFilter.class)
                .exceptionHandling(handlers -> handlers
                        .authenticationEntryPoint(this::gatewayUnauthorized)
                        .accessDeniedHandler(this::forbidden));
        return http.build();
    }

    /**
     * The metrics port. Prometheus is anonymous here. Every other path is
     * refused, including the API, so this port is not a second front door.
     * The load balancer does not route to it.
     *
     * @param http security builder
     * @return the metrics-port chain, checked before the API chain
     * @throws Exception when the builder rejects a setting
     */
    @Bean
    @Order(0)
    public SecurityFilterChain metricsPortSecurity(HttpSecurity http) throws Exception {
        int port = observability.getMetricsPort();
        http
                .securityMatcher(request -> request.getLocalPort() == port)
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/prometheus").permitAll()
                        .anyRequest().denyAll());
        return http.build();
    }

    /**
     * Picks the decoder. Production is an issuer URI, optionally with a JWK set
     * URL for the keys. The dev HMAC key is only used when neither of those is
     * set. The default yaml has no key, no issuer and no audience on purpose.
     *
     * <p>The issuer is required in production, including when keys come from a
     * JWK set. A key set proves the signature. It does not prove which issuer
     * wrote the token. {@code iss} is checked against
     * {@code spring.security.oauth2.resourceserver.jwt.issuer-uri}, the same
     * property {@code SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI} sets.
     * Audience is required on every path, including dev HMAC, so a token minted
     * for another API is rejected. Timestamp checks stay on.
     *
     * <p>Issuer discovery is lazy. {@code withIssuerLocation} would fetch the
     * identity provider's metadata while the bean is created, and an IdP blip
     * would fail the deploy. ECS would then restart the task and fetch again.
     * The decoder is built on the first request instead. A down provider fails
     * that request, and the process stays up.
     *
     * <p>Not created when mode is {@code gateway-iam}. That mode must not decode
     * a JWT and must not fetch a JWK set at startup or on the first request.
     *
     * @param environment issuer-uri and jwk-set-uri, when production set them
     * @return the decoder
     */
    @Bean
    @ConditionalOnProperty(name = "email-service.security.mode", havingValue = "jwt", matchIfMissing = true)
    public JwtDecoder jwtDecoder(Environment environment) {
        String issuer = environment.getProperty("spring.security.oauth2.resourceserver.jwt.issuer-uri");
        String jwkSet = environment.getProperty("spring.security.oauth2.resourceserver.jwt.jwk-set-uri");
        boolean devKey = StringUtils.hasText(security.getDevHmacSecret());
        boolean issuerSet = StringUtils.hasText(issuer);
        boolean jwkSetConfigured = StringUtils.hasText(jwkSet);
        if (issuerSet || jwkSetConfigured) {
            requireProductionClaims(issuerSet);
            if (devKey) {
                log.warn("dev HMAC secret is set and ignored because production JWT settings are configured");
            }
            if (jwkSetConfigured) {
                log.info("JWT decoder: jwk-set-uri, issuer {}, audience {}", issuer, security.getAudience());
                NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(jwkSet).build();
                decoder.setJwtValidator(productionValidators(issuer, security.getAudience()));
                return decoder;
            }
            log.info(
                    "JWT decoder: issuer-uri {} (discovery on first request), audience {}",
                    issuer,
                    security.getAudience());
            String audience = security.getAudience();
            return new SupplierJwtDecoder(() -> {
                NimbusJwtDecoder decoder = NimbusJwtDecoder.withIssuerLocation(issuer).build();
                decoder.setJwtValidator(productionValidators(issuer, audience));
                return decoder;
            });
        }
        if (devKey) {
            if (!StringUtils.hasText(security.getAudience())) {
                throw new IllegalStateException(
                        "email-service.security.audience must be set when the dev HMAC key is set,"
                                + " so local tokens are checked the same way as production.");
            }
            log.info("JWT decoder: dev HMAC (local or test only), audience {}", security.getAudience());
            byte[] keyBytes = security.getDevHmacSecret().getBytes(StandardCharsets.UTF_8);
            SecretKeySpec key = new SecretKeySpec(keyBytes, "HmacSHA256");
            NimbusJwtDecoder decoder = NimbusJwtDecoder.withSecretKey(key)
                    .macAlgorithm(org.springframework.security.oauth2.jose.jws.MacAlgorithm.HS256)
                    .build();
            decoder.setJwtValidator(JwtValidators.createDefaultWithValidators(
                    new JwtAudienceValidator(security.getAudience())));
            return decoder;
        }
        throw new IllegalStateException(
                "JWT is not configured. Set spring.security.oauth2.resourceserver.jwt.issuer-uri"
                        + " or spring.security.oauth2.resourceserver.jwt.jwk-set-uri,"
                        + " and email-service.security.audience."
                        + " The dev HMAC key is only for the local profile and tests;"
                        + " the default configuration has none, so an unsigned token cannot be accepted.");
    }

    /**
     * Production must name the audience and the issuer before any decoder is built,
     * so a missing setting fails the deploy instead of failing the first request.
     *
     * @param issuerSet whether issuer-uri is non-blank
     */
    private void requireProductionClaims(boolean issuerSet) {
        if (!StringUtils.hasText(security.getAudience())) {
            throw new IllegalStateException(
                    "email-service.security.audience must be set when an issuer or a JWK set is configured."
                            + " Without it, a token minted for another API would be accepted.");
        }
        if (!issuerSet) {
            throw new IllegalStateException(
                    "spring.security.oauth2.resourceserver.jwt.issuer-uri must be set in production,"
                            + " including when jwk-set-uri supplies the keys."
                            + " A key set alone does not check the iss claim.");
        }
    }

    /**
     * Timestamps, issuer and audience. {@code createDefaultWithValidators} keeps
     * the expiry and not-before checks and adds the two claim checks.
     *
     * @param issuer expected {@code iss}
     * @param audience expected {@code aud}
     * @return the validator
     */
    private static OAuth2TokenValidator<Jwt> productionValidators(String issuer, String audience) {
        return JwtValidators.createDefaultWithValidators(
                new JwtIssuerValidator(issuer),
                new JwtAudienceValidator(audience));
    }

    /**
     * Reads the service name out of a token that has already passed the signature
     * check. A missing or blank claim is a 401: we still do not know who is calling.
     *
     * @param jwt verified token
     * @return an authentication whose name is the calling service
     */
    private JwtAuthenticationToken serviceAuthentication(Jwt jwt) {
        String claim = security.getServiceNameClaim();
        Object raw = jwt.getClaim(claim);
        if (!(raw instanceof String service) || service.isBlank()) {
            throw new OAuth2AuthenticationException(new OAuth2Error(
                    "invalid_token", "token has no " + claim + " claim", null));
        }
        return new JwtAuthenticationToken(jwt, List.of(), service);
    }

    /**
     * 401 for a gateway-iam request that reached the entry point without an
     * authentication. No Bearer challenge: this mode does not accept a JWT.
     * The detail matches {@link GatewayIamFilter} so the two 401 paths agree.
     */
    private void gatewayUnauthorized(
            HttpServletRequest request, HttpServletResponse response, AuthenticationException failure)
            throws java.io.IOException {
        write(request, response, HttpStatus.UNAUTHORIZED, GatewayIamFilter.UNAUTHORIZED);
    }

    /** Answers 401 and a Bearer challenge when the caller has no usable token. */
    private void unauthorized(
            HttpServletRequest request, HttpServletResponse response, AuthenticationException failure)
            throws java.io.IOException {
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        write(request, response, HttpStatus.UNAUTHORIZED, MISSING_TOKEN);
    }

    /** Answers 403 when the caller is authenticated but not allowed to use this path. */
    private void forbidden(
            HttpServletRequest request,
            HttpServletResponse response,
            org.springframework.security.access.AccessDeniedException failure) throws java.io.IOException {
        write(request, response, HttpStatus.FORBIDDEN, "The caller is not allowed to do that.");
    }

    /** Writes the rejection as a problem document, the same shape as other API errors. */
    private void write(HttpServletRequest request, HttpServletResponse response, HttpStatus status, String detail)
            throws java.io.IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        objectMapper.writeValue(
                response.getOutputStream(), ProblemResponses.body(request, status, detail));
    }
}
