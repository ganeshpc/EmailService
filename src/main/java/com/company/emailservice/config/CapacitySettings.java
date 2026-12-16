package com.company.emailservice.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * How this process shares the mail server's fixed budget with the other instances.
 *
 * <p>The split is static. There is no shared Redis limiter. Each instance divides
 * the totals by {@code instances} once, at startup, and keeps that slice until the
 * configuration changes. The design accepts the cost: if an instance dies, its
 * share of the rate and of the connections sits unused, and adding an instance
 * means changing this number everywhere so the slices still add up to the server's
 * cap. A shared limiter would track the live instance count, and this service does
 * not run one.
 *
 * <p>Defaults are the design's totals: 50 emails per second and 20 SMTP connections,
 * across 4 instances. At 4 instances that is 12 emails per second and 5 connections.
 * At 3 instances integer division gives 16 and 6. An explicit rate or connection
 * count replaces the derived value for this process only.
 */
@ConfigurationProperties(prefix = "email-service.capacity")
public class CapacitySettings {

    /**
     * How many instances the budget is divided by. Default 4. Valid range is 1 to 4.
     * The platform runs 3 or 4 tasks and does not autoscale.
     */
    private int instances = 4;

    /**
     * Emails per second the whole service may send. Default 50. Unit: emails/second.
     */
    private int totalRatePerSecond = 50;

    /**
     * SMTP connections the whole service may hold. Default 20. Unit: connections.
     */
    private int totalConnections = 20;

    /**
     * This instance's emails per second, when set. Null uses
     * {@code totalRatePerSecond / instances}, rounded down. Unit: emails/second.
     */
    private Integer ratePerSecond;

    /**
     * This instance's SMTP connections, when set. Null uses
     * {@code totalConnections / instances}, rounded down. Unit: connections.
     */
    private Integer connections;

    /** @return configured instance count */
    public int getInstances() { return instances; }

    /** @param instances instance count from configuration */
    public void setInstances(int instances) { this.instances = instances; }

    /** @return cluster-wide emails per second */
    public int getTotalRatePerSecond() { return totalRatePerSecond; }

    /** @param totalRatePerSecond cluster-wide rate from configuration */
    public void setTotalRatePerSecond(int totalRatePerSecond) { this.totalRatePerSecond = totalRatePerSecond; }

    /** @return cluster-wide SMTP connections */
    public int getTotalConnections() { return totalConnections; }

    /** @param totalConnections cluster-wide connections from configuration */
    public void setTotalConnections(int totalConnections) { this.totalConnections = totalConnections; }

    /** @return explicit per-instance rate, or null to derive it */
    public Integer getRatePerSecond() { return ratePerSecond; }

    /** @param ratePerSecond explicit per-instance rate, or null */
    public void setRatePerSecond(Integer ratePerSecond) { this.ratePerSecond = ratePerSecond; }

    /** @return explicit per-instance connections, or null to derive them */
    public Integer getConnections() { return connections; }

    /** @param connections explicit per-instance connections, or null */
    public void setConnections(Integer connections) { this.connections = connections; }
}
