package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

/**
 * How API callers prove which service they are.
 *
 * <p>A bearer token is a string sent on each request in the {@code Authorization}
 * header. This service expects that string to be a JWT: three base64 parts
 * (header, claims, signature) joined by dots. The signature is how we know an
 * issuer wrote the claims and nobody changed them. A resource server does not
 * collect a password. It only checks the token.
 *
 * <p>The gateway is supposed to check the token once. This service checks it
 * again, so a caller who can reach the task without the gateway still cannot
 * skip the check. The claim named here is the publishing service. Ownership
 * rules use that name.
 *
 * <p>Production sets {@code spring.security.oauth2.resourceserver.jwt.issuer-uri}
 * (environment variable {@code SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI})
 * and {@link #audience}. {@code jwk-set-uri} can supply the keys instead of
 * discovery. {@link #devHmacSecret} is a shared secret for the {@code local}
 * profile and tests only. The default configuration leaves the secret, the
 * issuer and the audience empty. Startup fails closed in that case, so an
 * unsigned token is never accepted by accident.
 */
@ConfigurationProperties(prefix = "email-service.security")
public class SecuritySettings {

    /**
     * JWT claim that holds the calling service's name. Default {@code service_name}.
     * A token without it is rejected.
     */
    private String serviceNameClaim = "service_name";

    /**
     * HMAC-SHA256 key for local and test tokens, as raw UTF-8 bytes. At least 32
     * bytes. Null in the default configuration. Unit: a secret string, not a file path.
     */
    private String devHmacSecret;

    /**
     * Expected {@code aud} claim. A token minted for another API is rejected.
     * Required whenever an issuer, a JWK set, or the dev HMAC key is configured.
     * No default: production must set it, or startup fails.
     */
    private String audience;

    /** @return the claim that names the caller */
    public String getServiceNameClaim() {
        return serviceNameClaim;
    }

    /** @param serviceNameClaim claim that names the caller */
    public void setServiceNameClaim(String serviceNameClaim) {
        this.serviceNameClaim = serviceNameClaim;
    }

    /** @return the dev HMAC secret, or null when production uses an issuer */
    public String getDevHmacSecret() {
        return devHmacSecret;
    }

    /** @param devHmacSecret dev HMAC secret; blank is treated as unset */
    public void setDevHmacSecret(String devHmacSecret) {
        this.devHmacSecret = devHmacSecret;
    }

    /** @return expected audience, or null when unset */
    public String getAudience() {
        return audience;
    }

    /** @param audience expected {@code aud} value; blank is treated as unset */
    public void setAudience(String audience) {
        this.audience = audience;
    }

    /**
     * Rejects a blank claim name and a dev key that is too short for HS256.
     * A missing dev key is allowed here. The decoder rejects that case when no
     * issuer is configured either.
     */
    @PostConstruct
    void check() {
        if (!StringUtils.hasText(serviceNameClaim)) {
            throw new IllegalStateException("email-service.security.service-name-claim must be set");
        }
        if (StringUtils.hasText(devHmacSecret) && devHmacSecret.getBytes(java.nio.charset.StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException(
                    "email-service.security.dev-hmac-secret must be at least 32 bytes");
        }
    }
}
