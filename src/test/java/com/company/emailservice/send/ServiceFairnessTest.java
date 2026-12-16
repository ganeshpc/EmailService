package com.company.emailservice.send;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.CapacityPlan;
import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.FairnessSettings;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

/**
 * Per-service share of one instance's window. High priority is exempt.
 */
class ServiceFairnessTest {

    /**
     * Scenario: one service, no one else in the window. Capacity is 10.
     * Expected: it may use all 10. The 11th is deferred. Half of 10 would have
     * stopped it at 5, which is the contended rule and does not apply here.
     */
    @Test
    void oneServiceMayUseTheWholeWindow() {
        ServiceFairness fairness = fairness(10, 0.5);
        for (int i = 0; i < 10; i++) {
            assertThat(fairness.tryReserve("orders", "normal")).isTrue();
        }
        assertThat(fairness.tryReserve("orders", "normal")).isFalse();
    }

    /**
     * Scenario: a second service has sent, so the window is contended. Share is half.
     * Expected: the first service stops at 5. Releasing the in-flight reservation
     * gives one slot back, which is what a failed send does.
     */
    @Test
    void aSecondServiceCapsEachAtItsShare() {
        ServiceFairness fairness = fairness(10, 0.5);
        assertThat(fairness.tryReserve("other", "normal")).isTrue();
        for (int i = 0; i < 5; i++) {
            assertThat(fairness.tryReserve("orders", "normal")).isTrue();
        }
        assertThat(fairness.tryReserve("orders", "normal")).isFalse();
        fairness.release();
        assertThat(fairness.tryReserve("orders", "normal")).isTrue();
    }

    /**
     * Scenario: billing has an 0.8 override. Another service has sent.
     * Expected: billing may take 8 of a capacity of 10, then it is deferred.
     */
    @Test
    void aConfiguredShareOverridesTheDefault() {
        FairnessSettings settings = settings(0.5);
        settings.getShares().put("billing", 0.8);
        ServiceFairness fairness = new ServiceFairness(plan(10), settings, Clock.systemUTC());
        assertThat(fairness.tryReserve("other", "normal")).isTrue();
        for (int i = 0; i < 8; i++) {
            assertThat(fairness.tryReserve("billing", "normal")).isTrue();
        }
        assertThat(fairness.tryReserve("billing", "normal")).isFalse();
    }

    /**
     * Scenario: the window is full of normal mail, and high events arrive.
     * Expected: high is still allowed, and high sends do not themselves make a
     * later normal service contended.
     */
    @Test
    void highIsNotDeferredAndDoesNotCreateContention() {
        ServiceFairness fairness = fairness(4, 0.5);
        for (int i = 0; i < 4; i++) {
            assertThat(fairness.tryReserve("orders", "normal")).isTrue();
        }
        assertThat(fairness.tryReserve("orders", "high")).isTrue();
        assertThat(fairness.tryReserve("orders", "normal")).isFalse();

        ServiceFairness onlyHigh = fairness(4, 0.5);
        for (int i = 0; i < 6; i++) {
            assertThat(onlyHigh.tryReserve("auth", "high")).isTrue();
        }
        for (int i = 0; i < 4; i++) {
            assertThat(onlyHigh.tryReserve("orders", "normal")).isTrue();
        }
    }

    /**
     * Scenario: a service filled the window, then the clock moves to the next one.
     * Expected: the count starts over and the service may send again.
     */
    @Test
    void theCountResetsWhenTheWindowEnds() {
        MutableClock clock = new MutableClock();
        ServiceFairness fairness = new ServiceFairness(plan(4), settings(0.5), clock);
        for (int i = 0; i < 4; i++) {
            assertThat(fairness.tryReserve("orders", "normal")).isTrue();
        }
        assertThat(fairness.tryReserve("orders", "normal")).isFalse();
        clock.advance(Duration.ofSeconds(1));
        assertThat(fairness.tryReserve("orders", "normal")).isTrue();
    }

    private static ServiceFairness fairness(int rate, double share) {
        return new ServiceFairness(plan(rate), settings(share), Clock.systemUTC());
    }

    private static CapacityPlan plan(int rate) {
        CapacitySettings capacity = new CapacitySettings();
        capacity.setInstances(1);
        capacity.setTotalRatePerSecond(rate);
        capacity.setTotalConnections(1);
        capacity.setRatePerSecond(rate);
        return CapacityPlan.from(capacity);
    }

    private static FairnessSettings settings(double share) {
        FairnessSettings settings = new FairnessSettings();
        settings.setDefaultShare(share);
        settings.setWindow(Duration.ofSeconds(1));
        return settings;
    }

    /** A clock the reset test moves forward. Production uses the UTC bean. */
    private static final class MutableClock extends Clock {
        private Instant now = Instant.parse("2026-01-01T00:00:00Z");

        void advance(Duration by) {
            now = now.plus(by);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }
}
