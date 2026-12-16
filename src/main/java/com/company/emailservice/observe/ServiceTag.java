package com.company.emailservice.observe;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bounds the {@code sourceService} metric tag.
 *
 * <p>{@code sourceService} is whatever the publisher wrote. Each distinct value
 * becomes its own time series. A broken publisher, or a hostile one, could send
 * a new name on every event and the metrics backend would store all of them.
 * After {@code maxDistinct} names have been seen, every further name is recorded
 * as {@code other}. Names already accepted stay themselves, so a real publisher
 * is not relabelled because a later one overflowed the cap.
 */
public final class ServiceTag {

    /** Tag value used once the cap is full. */
    public static final String OTHER = "other";

    private final int maxDistinct;
    private final Set<String> seen = ConcurrentHashMap.newKeySet();

    /**
     * @param maxDistinct how many publisher names to keep; at least 1
     */
    public ServiceTag(int maxDistinct) {
        this.maxDistinct = Math.max(1, maxDistinct);
    }

    /**
     * @param sourceService publisher name from the event; null or blank becomes {@code unknown}
     * @return the tag value to put on the meter
     */
    public String tag(String sourceService) {
        if (sourceService == null || sourceService.isBlank()) {
            return "unknown";
        }
        if (seen.contains(sourceService)) {
            return sourceService;
        }
        synchronized (seen) {
            if (seen.contains(sourceService)) {
                return sourceService;
            }
            if (seen.size() >= maxDistinct) {
                return OTHER;
            }
            seen.add(sourceService);
            return sourceService;
        }
    }
}
