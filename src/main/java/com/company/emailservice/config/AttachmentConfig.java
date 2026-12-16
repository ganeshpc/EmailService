package com.company.emailservice.config;

import java.net.URI;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

/**
 * The S3 client used to read attachment objects.
 *
 * <p>With no endpoint override the builder does not set a credential provider.
 * The SDK then uses the default chain: environment, shared config, the ECS
 * container credentials endpoint (the task role), then instance metadata.
 * Building the client does not contact AWS and does not require those
 * credentials yet. They are resolved on the first download. A missing task role
 * at startup therefore does not crash the process; the first attachment fails
 * as a temporary storage error and is retried.
 *
 * <p>An endpoint override (LocalStack) also sets dummy static credentials and
 * path-style URLs. Checksums are calculated only when the operation requires
 * them, because LocalStack rejects the default flexible checksum headers.
 * That override is never the production configuration.
 */
@Configuration
public class AttachmentConfig {

    /**
     * @param settings bucket, region, and the optional LocalStack endpoint
     * @return a thread-safe client; closed when the context stops
     */
    @Bean(destroyMethod = "close")
    public S3Client attachmentsS3Client(AttachmentSettings settings) {
        settings.requireCoherent();
        Duration timeout = settings.getCallTimeout();
        var builder = S3Client.builder()
                .region(Region.of(settings.getRegion()))
                .overrideConfiguration(config -> config
                        .apiCallTimeout(timeout)
                        .apiCallAttemptTimeout(timeout));
        if (settings.hasEndpoint()) {
            builder.endpointOverride(URI.create(settings.getEndpoint()))
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(settings.getAccessKey(), settings.getSecretKey())))
                    .serviceConfiguration(S3Configuration.builder()
                            .pathStyleAccessEnabled(settings.isPathStyle())
                            .chunkedEncodingEnabled(false)
                            .build())
                    .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                    .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED);
        }
        return builder.build();
    }
}
