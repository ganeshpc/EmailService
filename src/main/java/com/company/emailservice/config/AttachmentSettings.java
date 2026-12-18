package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

/**
 * Where attachment bytes live, and where this process may write them.
 *
 * <p>Production leaves {@link #endpoint}, {@link #accessKey} and {@link #secretKey}
 * empty. The AWS SDK then uses the default credential chain, which on ECS is the
 * task role. No key is stored in this configuration. The {@code local} profile
 * and the tests set an endpoint (LocalStack) and LocalStack's dummy credentials.
 * Those two settings are allowed only together: an endpoint without keys cannot
 * sign a request, and keys without an endpoint would put a secret on the production
 * path that is supposed to use the task role.
 */
@ConfigurationProperties(prefix = "email-service.attachments")
public class AttachmentSettings {

    /**
     * The only bucket this service will read. An event that names another bucket
     * is a permanent failure. Default {@code email-attachments}.
     */
    private String bucket = "email-attachments";

    /**
     * Region for the S3 client. Default {@code us-east-1}. The task role's region
     * in production should match the bucket. LocalStack ignores it but the SDK
     * requires one.
     */
    private String region = "us-east-1";

    /**
     * Endpoint override. Empty in production, so the client uses the real AWS
     * endpoint for {@link #region}. Set to LocalStack ({@code http://localhost:4566})
     * only in the {@code local} profile and in tests. Default empty.
     */
    private String endpoint = "";

    /**
     * Path-style URLs ({@code host/bucket/key}) instead of virtual-hosted
     * ({@code bucket.host/key}). LocalStack needs this. Real AWS does not.
     * Default false.
     */
    private boolean pathStyle = false;

    /**
     * Access key for the endpoint override only. Empty in production. Default empty.
     * LocalStack's dummy value is {@code test}.
     */
    private String accessKey = "";

    /**
     * Secret key for the endpoint override only. Empty in production. Default empty.
     * LocalStack's dummy value is {@code test}.
     */
    private String secretKey = "";

    /**
     * Directory for the temp files a send is reading. Default is
     * {@code ${java.io.tmpdir}/email-service-attachments}. Leftover files from a
     * crash are deleted from this directory at startup. The publisher's file name
     * is never used as the temp file's name.
     */
    private String tempDir = System.getProperty("java.io.tmpdir") + "/email-service-attachments";

    /**
     * How long one S3 call, including the download, may take. Default 30 seconds.
     * A hung call becomes a temporary failure instead of pinning the consumer
     * thread. Long enough for a 10 MB object on a healthy network.
     */
    private Duration callTimeout = Duration.ofSeconds(30);

    /**
     * Fails startup when the bucket is blank, or when keys and the endpoint
     * override are not set as a pair. Called after configuration is bound.
     */
    @PostConstruct
    public void requireCoherent() {
        if (!StringUtils.hasText(bucket)) {
            throw new IllegalStateException("email-service.attachments.bucket is required");
        }
        boolean endpointSet = StringUtils.hasText(endpoint);
        boolean keysSet = StringUtils.hasText(accessKey) || StringUtils.hasText(secretKey);
        if (endpointSet && (!StringUtils.hasText(accessKey) || !StringUtils.hasText(secretKey))) {
            throw new IllegalStateException(
                    "email-service.attachments.endpoint requires access-key and secret-key, "
                            + "and only the local profile and tests may set them");
        }
        if (!endpointSet && keysSet) {
            throw new IllegalStateException(
                    "email-service.attachments access-key and secret-key require an endpoint override; "
                            + "production uses the default credential chain and stores no keys");
        }
        if (callTimeout == null || callTimeout.isNegative() || callTimeout.isZero()) {
            throw new IllegalStateException("email-service.attachments.call-timeout must be positive");
        }
    }

    /** @return true when a non-blank endpoint override is configured */
    public boolean hasEndpoint() {
        return StringUtils.hasText(endpoint);
    }

    /** @return the only bucket this service reads */
    public String getBucket() { return bucket; }
    /** @param bucket bucket name from configuration */
    public void setBucket(String bucket) { this.bucket = bucket; }
    /** @return the S3 region */
    public String getRegion() { return region; }
    /** @param region region from configuration */
    public void setRegion(String region) { this.region = region; }
    /** @return the endpoint override, or empty in production */
    public String getEndpoint() { return endpoint; }
    /** @param endpoint endpoint override from configuration */
    public void setEndpoint(String endpoint) { this.endpoint = endpoint; }
    /** @return true when the client uses path-style URLs */
    public boolean isPathStyle() { return pathStyle; }
    /** @param pathStyle path-style flag from configuration */
    public void setPathStyle(boolean pathStyle) { this.pathStyle = pathStyle; }
    /** @return the access key, empty in production */
    public String getAccessKey() { return accessKey; }
    /** @param accessKey access key from configuration; local and tests only */
    public void setAccessKey(String accessKey) { this.accessKey = accessKey; }
    /** @return the secret key, empty in production */
    public String getSecretKey() { return secretKey; }
    /** @param secretKey secret key from configuration; local and tests only */
    public void setSecretKey(String secretKey) { this.secretKey = secretKey; }
    /** @return the temp-file directory */
    public String getTempDir() { return tempDir; }
    /** @param tempDir temp directory from configuration */
    public void setTempDir(String tempDir) { this.tempDir = tempDir; }
    /** @return the S3 call timeout */
    public Duration getCallTimeout() { return callTimeout; }
    /** @param callTimeout call timeout from configuration */
    public void setCallTimeout(Duration callTimeout) { this.callTimeout = callTimeout; }
}
