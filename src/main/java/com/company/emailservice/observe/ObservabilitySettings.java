package com.company.emailservice.observe;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Knobs for metrics, alerts and the metrics port.
 *
 * <p>Tracing sample rate and the CloudWatch registry switch live in Boot's own
 * {@code management.*} properties, commented in {@code application.yml}. This
 * class is the rest: the tag cap, the alert topic, and how often topic lag is read.
 */
@ConfigurationProperties(prefix = "email-service.observability")
public class ObservabilitySettings {

    /**
     * How many distinct {@code sourceService} tag values metrics will keep.
     * Default 50. Further names share the tag {@code other}. The value is
     * publisher input, so an uncapped tag would create one time series per
     * invented name and exhaust Prometheus and CloudWatch.
     */
    private int maxSourceServices = 50;

    /**
     * SNS topic ARN for app alerts. Empty disables publishing. Default empty.
     * Production sets the ARN; the local profile points at the LocalStack topic.
     */
    private String alertTopicArn = "";

    /**
     * SNS endpoint override. Empty in production, so the client uses the public
     * AWS endpoint and the default credential chain (the task role). Set only
     * with the local dummy keys. Default empty.
     */
    private String alertEndpoint = "";

    /** Dummy access key used only with {@link #alertEndpoint}. Default empty. */
    private String alertAccessKey = "";

    /** Dummy secret used only with {@link #alertEndpoint}. Default empty. */
    private String alertSecretKey = "";

    /**
     * Region for the SNS client. Default {@code us-east-1}. Ignored by LocalStack
     * but required by the SDK.
     */
    private String alertRegion = "us-east-1";

    /**
     * Shortest gap between dead-letter alerts. Default 1 minute. Events inside
     * the window are counted and sent as one alert when the window ends.
     */
    private Duration alertWindow = Duration.ofMinutes(1);

    /**
     * How often consumer lag and retry depth are read from the broker.
     * Default 30 seconds. Unit: a duration.
     */
    private Duration lagInterval = Duration.ofSeconds(30);

    /**
     * When false, the lag probe does not call the broker. Tests set this so a
     * context without Kafka does not log connection errors. Default true.
     */
    private boolean lagProbeEnabled = true;

    /**
     * Extra Tomcat port for {@code /actuator/prometheus}. The API port does not
     * serve that endpoint. Default 8081. The load balancer does not route here.
     */
    private int metricsPort = 8081;

    /** @return the sourceService tag cap */
    public int getMaxSourceServices() { return maxSourceServices; }
    /** @param maxSourceServices cap from configuration */
    public void setMaxSourceServices(int maxSourceServices) { this.maxSourceServices = maxSourceServices; }
    /** @return the alert topic ARN, or empty when alerts are off */
    public String getAlertTopicArn() { return alertTopicArn; }
    /** @param alertTopicArn ARN from configuration */
    public void setAlertTopicArn(String alertTopicArn) { this.alertTopicArn = alertTopicArn; }
    /** @return the SNS endpoint override, or empty */
    public String getAlertEndpoint() { return alertEndpoint; }
    /** @param alertEndpoint endpoint from configuration */
    public void setAlertEndpoint(String alertEndpoint) { this.alertEndpoint = alertEndpoint; }
    /** @return the dummy access key */
    public String getAlertAccessKey() { return alertAccessKey; }
    /** @param alertAccessKey key from configuration */
    public void setAlertAccessKey(String alertAccessKey) { this.alertAccessKey = alertAccessKey; }
    /** @return the dummy secret */
    public String getAlertSecretKey() { return alertSecretKey; }
    /** @param alertSecretKey secret from configuration */
    public void setAlertSecretKey(String alertSecretKey) { this.alertSecretKey = alertSecretKey; }
    /** @return the SNS region */
    public String getAlertRegion() { return alertRegion; }
    /** @param alertRegion region from configuration */
    public void setAlertRegion(String alertRegion) { this.alertRegion = alertRegion; }
    /** @return the dead-letter alert window */
    public Duration getAlertWindow() { return alertWindow; }
    /** @param alertWindow window from configuration */
    public void setAlertWindow(Duration alertWindow) { this.alertWindow = alertWindow; }
    /** @return how often lag is sampled */
    public Duration getLagInterval() { return lagInterval; }
    /** @param lagInterval interval from configuration */
    public void setLagInterval(Duration lagInterval) { this.lagInterval = lagInterval; }
    /** @return whether the lag probe calls the broker */
    public boolean isLagProbeEnabled() { return lagProbeEnabled; }
    /** @param lagProbeEnabled flag from configuration */
    public void setLagProbeEnabled(boolean lagProbeEnabled) { this.lagProbeEnabled = lagProbeEnabled; }
    /** @return the Prometheus scrape port */
    public int getMetricsPort() { return metricsPort; }
    /** @param metricsPort port from configuration */
    public void setMetricsPort(int metricsPort) { this.metricsPort = metricsPort; }

    /** @return true when an endpoint override is set */
    public boolean hasAlertEndpoint() {
        return alertEndpoint != null && !alertEndpoint.isBlank();
    }
}
