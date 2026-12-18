package com.company.emailservice.send;

import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.FairnessSettings;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Slows a publishing service that has used more than its share of this instance.
 *
 * <p>The count is sends this process has accepted in the current window, not a
 * cluster-wide total. Capacity for the window is {@code rate per second × window}.
 * At the default 12 emails per second and a one-minute window, that is 720.
 * While only one service is sending, it may use the whole capacity, so a single
 * publisher under normal load is not slowed. When a second service has sent in
 * the same window, each service is capped at its share (default half). The next
 * event past that cap is deferred by the processor. It is not dropped and it is
 * not a failure.
 *
 * <p>High priority is exempt. Those events are OTPs and password resets; holding
 * them for 30 seconds would defeat the high topic. They also do not count as
 * contention, so a password reset does not cut a bulk sender down to half.
 * A high publisher that floods still has first claim on permits, which is the
 * priority rule, and operators take its Kafka write access away if that is wrong.
 *
 * <p>See docs/concepts.md, "Fairness deferral".
 */
@Component
public class ServiceFairness {

    private final CapacityPlan plan;
    private final FairnessSettings settings;
    private final Clock clock;
    private final Map<String, Integer> counts = new HashMap<>();
    private final ThreadLocal<Hold> hold = new ThreadLocal<>();
    private long bucket = Long.MIN_VALUE;

    /**
     * One reservation on the thread that is handling the event. The listener
     * thread handles one event at a time. {@link #release()} drops it only when
     * the window has not rolled, so a reset cannot subtract from the next window.
     *
     * @param service publisher name
     * @param bucket window id the reservation was made in
     */
    private record Hold(String service, long bucket) {}

    /**
     * @param plan this instance's emails per second
     * @param settings share, window and per-service overrides
     * @param clock decides which window a send falls in; tests can move it
     */
    public ServiceFairness(CapacityPlan plan, FairnessSettings settings, Clock clock) {
        this.plan = plan;
        this.settings = settings;
        this.clock = clock;
        if (settings.getWindow() == null || settings.getWindow().toMillis() < 1) {
            throw new IllegalStateException("email-service.fairness.window must be at least 1ms");
        }
        checkShare(settings.getDefaultShare(), "default-share");
        settings.getShares().forEach((service, share) -> checkShare(share, service));
    }

    /**
     * Reserves one send for this service, or refuses when the service is over its share.
     * High priority always reserves and does not change the counts.
     *
     * @param sourceService publisher name from the event
     * @param priority {@code high} or {@code normal}
     * @return true when the event may be sent; false when it must be deferred
     */
    public boolean tryReserve(String sourceService, String priority) {
        if ("high".equals(priority)) {
            return true;
        }
        String service = blank(sourceService) ? "unknown" : sourceService;
        synchronized (counts) {
            roll();
            int used = counts.getOrDefault(service, 0);
            if (used >= limitFor(service)) {
                return false;
            }
            counts.put(service, used + 1);
            hold.set(new Hold(service, bucket));
            return true;
        }
    }

    /**
     * Gives back the reservation on this thread. Call this when the event will
     * not be sent: permit timeout, open breaker, or a classified failure.
     * A deferred event never reserved, so there is nothing to give back.
     */
    public void release() {
        Hold held = hold.get();
        hold.remove();
        if (held == null) {
            return;
        }
        synchronized (counts) {
            roll();
            if (bucket != held.bucket()) {
                return;
            }
            counts.computeIfPresent(held.service(), (key, value) -> value <= 1 ? null : value - 1);
        }
    }

    /**
     * The send was accepted. The reservation stays in the window count, and this
     * thread forgets it so the next event cannot release it by mistake.
     */
    public void keep() {
        hold.remove();
    }

    /** Drops the window counts. Tests call this so one scenario does not slow the next. */
    public void clear() {
        synchronized (counts) {
            counts.clear();
            bucket = Long.MIN_VALUE;
        }
        hold.remove();
    }

    /**
     * @param service publisher being checked
     * @return how many sends it may still start in this window
     */
    private int limitFor(String service) {
        long capacity = capacity();
        boolean contended = false;
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (!entry.getKey().equals(service) && entry.getValue() != null && entry.getValue() > 0) {
                contended = true;
                break;
            }
        }
        if (!contended) {
            return (int) capacity;
        }
        int limit = (int) Math.ceil(shareOf(service) * capacity);
        return Math.max(1, limit);
    }

    /** @return sends this instance can accept in one window, at least 1 */
    private long capacity() {
        long windowMs = Math.max(1L, settings.getWindow().toMillis());
        return Math.max(1L, (plan.ratePerSecond() * windowMs) / 1000L);
    }

    /** This service's fraction of the window: its override, or the default share. */
    private double shareOf(String service) {
        Double override = settings.getShares().get(service);
        return override == null ? settings.getDefaultShare() : override;
    }

    /** Clears the counts when the clock enters a new window, so old sends do not carry over. */
    private void roll() {
        long windowMs = Math.max(1L, settings.getWindow().toMillis());
        long next = clock.instant().toEpochMilli() / windowMs;
        if (next != bucket) {
            counts.clear();
            bucket = next;
        }
    }

    /** Rejects a share outside {@code (0, 1]} at startup, before it can skew the window. */
    private static void checkShare(double share, String who) {
        if (Double.isNaN(share) || share <= 0d || share > 1d) {
            throw new IllegalStateException(
                    "email-service.fairness share for " + who + " must be in (0, 1]");
        }
    }

    /** True when the publisher name is absent, so those events share the {@code unknown} count. */
    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
