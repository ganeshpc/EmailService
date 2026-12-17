package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;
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
 * <p>{@link #mode} chooses how that name is established. {@code jwt} is the
 * default and is what the local profile and the tests use. Production sets
 * {@code gateway-iam}: API Gateway has already checked SigV4, and this service
 * trusts the caller ARN only together with the gateway secret. Ownership rules
 * use the service name either way.
 *
 * <p>In {@code jwt} mode the gateway is supposed to check the token once and
 * this service checks it again. Production then sets
 * {@code spring.security.oauth2.resourceserver.jwt.issuer-uri}
 * (environment variable {@code SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI})
 * and {@link #audience}. {@code jwk-set-uri} can supply the keys instead of
 * discovery. {@link #devHmacSecret} is a shared secret for the {@code local}
 * profile and tests only. The default configuration leaves the secret, the
 * issuer and the audience empty. Startup fails closed in that case, so an
 * unsigned token is never accepted by accident. {@code gateway-iam} does not
 * read those JWT settings and does not call an identity provider.
 */
@ConfigurationProperties(prefix = "email-service.security")
public class SecuritySettings {

    /**
     * {@code jwt} or {@code gateway-iam}. Default {@code jwt}, so a deploy that
     * forgets the mode still refuses to start unless a real JWT issuer is set.
     * Production sets {@code gateway-iam}. Environment variable
     * {@code EMAILSERVICE_SECURITY_MODE}.
     */
    private String mode = "jwt";

    /**
     * Shared with API Gateway. Required in {@code gateway-iam}, at least 32
     * characters. Injected from Secrets Manager, never logged. Ignored in
     * {@code jwt} mode. Environment variable {@code EMAILSERVICE_SECURITY_GATEWAYSECRET}.
     */
    private String gatewaySecret = "";

    /**
     * {@code roleArn=serviceName} entries. Environment variable
     * {@code EMAILSERVICE_SECURITY_IAMCALLERS}, comma-separated. Empty unless
     * {@code gateway-iam} is on.
     */
    private List<String> iamCallers = new ArrayList<>();

    /** Parsed caller map. Empty in {@code jwt} mode. Not a configuration field. */
    private IamCallerDirectory directory = IamCallerDirectory.empty();

    /**
     * JWT claim that holds the calling service's name. Default {@code service_name}.
     * A token without it is rejected. Not read in {@code gateway-iam} mode.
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

    /** @return {@code jwt} or {@code gateway-iam} */
    public String getMode() {
        return mode;
    }

    /** @param mode mode from configuration */
    public void setMode(String mode) {
        this.mode = mode;
    }

    /**
     * @return the gateway secret, or blank when unset. Callers must not log it.
     */
    public String getGatewaySecret() {
        return gatewaySecret;
    }

    /** @param gatewaySecret secret from configuration; blank is treated as unset */
    public void setGatewaySecret(String gatewaySecret) {
        this.gatewaySecret = gatewaySecret;
    }

    /** @return the raw {@code roleArn=serviceName} entries */
    public List<String> getIamCallers() {
        return iamCallers;
    }

    /** @param iamCallers caller entries from configuration */
    public void setIamCallers(List<String> iamCallers) {
        this.iamCallers = iamCallers == null ? new ArrayList<>() : iamCallers;
    }

    /** @return the role map. Empty when mode is {@code jwt}. */
    public IamCallerDirectory directory() {
        return directory;
    }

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
     * Rejects a blank claim name, a dev key that is too short for HS256, and a
     * mode this service does not know. {@code gateway-iam} also requires a long
     * secret and a caller list. A missing dev key is allowed here. In {@code jwt}
     * mode the decoder rejects that case when no issuer is configured either.
     * The gateway secret is not included in any failure text.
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
        String chosen = mode == null ? "" : mode.trim();
        if (!"jwt".equals(chosen) && !"gateway-iam".equals(chosen)) {
            throw new IllegalStateException("email-service.security.mode must be jwt or gateway-iam");
        }
        mode = chosen;
        if (!"gateway-iam".equals(chosen)) {
            return;
        }
        if (!StringUtils.hasText(gatewaySecret) || gatewaySecret.length() < 32) {
            throw new IllegalStateException(
                    "email-service.security.gateway-secret must be at least 32 characters"
                            + " when email-service.security.mode is gateway-iam");
        }
        directory = IamCallerDirectory.compile(iamCallers);
    }
}
