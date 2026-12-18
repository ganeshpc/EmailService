package com.company.emailservice.observe;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsClient;

/**
 * SNS client for alerts, and the thread that publishes them.
 *
 * <p>With no endpoint the builder does not set credentials. The SDK uses the
 * default chain, which on ECS is the task role. The client is built even when
 * the topic ARN is empty; {@link AlertPublisher} does not call it in that case.
 * An endpoint (LocalStack) uses the dummy static keys, the same rule as S3.
 */
@Configuration
public class AlertConfig {

    private static final Logger log = LoggerFactory.getLogger(AlertConfig.class);

    /**
     * @param settings endpoint, region and the optional dummy keys
     * @return a thread-safe client; closed when the context stops
     */
    @Bean(destroyMethod = "close")
    public SnsClient alertSnsClient(ObservabilitySettings settings) {
        var builder = SnsClient.builder()
                .region(Region.of(settings.getAlertRegion()))
                .overrideConfiguration(config -> config
                        .apiCallTimeout(Duration.ofSeconds(2))
                        .apiCallAttemptTimeout(Duration.ofSeconds(2)));
        if (settings.hasAlertEndpoint()) {
            builder.endpointOverride(URI.create(settings.getAlertEndpoint()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                            settings.getAlertAccessKey(), settings.getAlertSecretKey())));
        }
        return builder.build();
    }

    /**
     * One thread, 32 waiting alerts. A full queue drops the alert and logs it.
     * The listener thread only hands the task over, so a stuck SNS call cannot
     * stall email processing.
     *
     * @return the executor {@link AlertPublisher} uses
     */
    @Bean(name = "alertExecutor", destroyMethod = "shutdown")
    public Executor alertExecutor() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32), task -> {
            Thread thread = new Thread(task, "sns-alert");
            thread.setDaemon(true);
            return thread;
        }, (task, executor) -> log.warn("alert dropped; the alert queue is full"));
    }
}
