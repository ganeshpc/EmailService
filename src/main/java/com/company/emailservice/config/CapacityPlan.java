package com.company.emailservice.config;

/**
 * The rate and the SMTP pool this one process will use.
 *
 * <p>Integer division rounds down, matching the design's examples: 50/4 is 12 and
 * 20/4 is 5; 50/3 is 16 and 20/3 is 6. An override replaces only that one number.
 * The other stays derived. A result below 1 is rejected, because a process with no
 * permits or no connections cannot send.
 *
 * @param instances how many ways the totals were divided
 * @param ratePerSecond permits this process may use each second
 * @param connections SMTP connections this process may hold
 * @param derivedRate rate before an override
 * @param derivedConnections connections before an override
 */
public record CapacityPlan(
        int instances,
        int ratePerSecond,
        int connections,
        int derivedRate,
        int derivedConnections) {

    /**
     * @param settings totals, instance count and optional overrides
     * @return the plan for this process
     * @throws IllegalStateException when the count, the totals or the result is not usable
     */
    public static CapacityPlan from(CapacitySettings settings) {
        int instances = settings.getInstances();
        if (instances < 1 || instances > 4) {
            throw new IllegalStateException("email-service.capacity.instances must be from 1 to 4");
        }
        if (settings.getTotalRatePerSecond() < 1 || settings.getTotalConnections() < 1) {
            throw new IllegalStateException("email-service.capacity totals must be at least 1");
        }
        int derivedRate = settings.getTotalRatePerSecond() / instances;
        int derivedConnections = settings.getTotalConnections() / instances;
        int rate = settings.getRatePerSecond() == null ? derivedRate : settings.getRatePerSecond();
        int connections = settings.getConnections() == null ? derivedConnections : settings.getConnections();
        if (rate < 1 || connections < 1) {
            throw new IllegalStateException(
                    "per-instance rate and connections must be at least 1 (derived "
                            + derivedRate + "/s and " + derivedConnections + " connections)");
        }
        return new CapacityPlan(instances, rate, connections, derivedRate, derivedConnections);
    }
}
