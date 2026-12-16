package com.company.emailservice;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;

/**
 * Signs dev JWTs the same way {@code scripts/mint-token} does: HMAC-SHA256 over
 * the UTF-8 secret. Tests pass the secret the context was given, so the signer
 * and the resource server cannot drift.
 */
public final class ApiTokens {

    private ApiTokens() {
    }

    /**
     * @param secret HMAC key, at least 32 bytes
     * @param claimName claim that carries the service name
     * @param service value of that claim when {@code includeClaim} is true
     * @param expiresAt expiry
     * @param includeClaim false produces a token with no service name
     * @return compact JWT
     */
    public static String sign(
            String secret, String claimName, String service, Instant expiresAt, boolean includeClaim) {
        return sign(secret, claimName, service, expiresAt, includeClaim, null);
    }

    /**
     * @param audience {@code aud} value, or null to leave the claim out
     * @return compact JWT
     */
    public static String sign(
            String secret,
            String claimName,
            String service,
            Instant expiresAt,
            boolean includeClaim,
            String audience) {
        try {
            JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
                    .issueTime(new Date())
                    .expirationTime(Date.from(expiresAt));
            if (includeClaim) {
                claims.claim(claimName, service);
            }
            if (audience != null) {
                claims.audience(audience);
            }
            SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims.build());
            jwt.sign(new MACSigner(secret.getBytes(StandardCharsets.UTF_8)));
            return jwt.serialize();
        } catch (JOSEException ex) {
            throw new IllegalStateException("could not sign a test token", ex);
        }
    }
}
