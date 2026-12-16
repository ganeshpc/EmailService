package com.company.emailservice.send;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The permit gate in front of one limiter. These threads stand in for the
 * normal and high listener threads.
 */
class PriorityPermitGateTest {

    /**
     * Scenario: normal callers are already waiting, then high callers arrive.
     * Expected: after the normal send already in flight, the next permits go to
     * high, and the remaining normal callers run only after both highs.
     */
    @Test
    void highTakesTheNextPermitAheadOfWaitingNormal() throws Exception {
        RateLimiter limiter = limiter("gate-order", 1, 120, 3_000);
        PriorityPermitGate gate = new PriorityPermitGate(limiter);
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        ExecutorService pool = Executors.newFixedThreadPool(6);
        try {
            for (int i = 0; i < 4; i++) {
                String name = "n" + i;
                pool.submit(() -> {
                    gate.acquire("normal", Duration.ofSeconds(3));
                    order.add(name);
                    return null;
                });
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (order.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(order).isNotEmpty();
            for (int i = 0; i < 2; i++) {
                String name = "h" + i;
                pool.submit(() -> {
                    gate.acquire("high", Duration.ofSeconds(3));
                    order.add(name);
                    return null;
                });
            }
            pool.shutdown();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();

            int firstHigh = indexOfPrefix(order, "h");
            assertThat(order.get(firstHigh + 1)).startsWith("h");
            assertThat(order.subList(firstHigh + 2, order.size())).isNotEmpty().allMatch(id -> id.startsWith("n"));
        } finally {
            pool.shutdownNow();
            gate.close();
        }
    }

    /**
     * Scenario: no high caller. The limiter allows 30 permits in one 200ms period.
     * Expected: 30 normal acquires finish inside that period, so normal is not
     * held back to a smaller rate.
     */
    @Test
    void normalUsesTheFullRateWhenHighIsIdle() {
        RateLimiter limiter = limiter("gate-full", 30, 200, 1_000);
        PriorityPermitGate gate = new PriorityPermitGate(limiter);
        try {
            long started = System.nanoTime();
            for (int i = 0; i < 30; i++) {
                assertThat(gate.acquire("normal", Duration.ofSeconds(1))).isTrue();
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertThat(elapsedMs).isLessThan(200);
        } finally {
            gate.close();
        }
    }

    /**
     * Scenario: high acquires about one permit every 80ms. The limiter allows 10
     * every 200ms, so high is under the rate. Four normal callers take the rest.
     * Expected: normal receives more permits than high, and does not stop.
     */
    @Test
    void aTrickleOfHighDoesNotStopNormal() throws Exception {
        RateLimiter limiter = limiter("gate-trickle", 10, 200, 400);
        PriorityPermitGate gate = new PriorityPermitGate(limiter);
        AtomicInteger normal = new AtomicInteger();
        AtomicInteger high = new AtomicInteger();
        AtomicBoolean run = new AtomicBoolean(true);
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            pool.submit(() -> {
                while (run.get()) {
                    if (gate.acquire("high", Duration.ofMillis(300))) {
                        high.incrementAndGet();
                    }
                    Thread.sleep(80);
                }
                return null;
            });
            for (int i = 0; i < 4; i++) {
                pool.submit(() -> {
                    while (run.get()) {
                        if (gate.acquire("normal", Duration.ofMillis(300))) {
                            normal.incrementAndGet();
                        }
                    }
                    return null;
                });
            }
            Thread.sleep(700);
            run.set(false);
            pool.shutdown();
            assertThat(pool.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            assertThat(high.get()).isGreaterThan(0);
            assertThat(normal.get()).isGreaterThan(high.get());
        } finally {
            run.set(false);
            pool.shutdownNow();
            gate.close();
        }
    }

    private static int indexOfPrefix(List<String> order, String prefix) {
        for (int i = 0; i < order.size(); i++) {
            if (order.get(i).startsWith(prefix)) {
                return i;
            }
        }
        throw new AssertionError("no id starting with " + prefix + " in " + order);
    }

    private static RateLimiter limiter(String name, int permits, int refreshMs, int timeoutMs) {
        return RateLimiter.of(name, RateLimiterConfig.custom()
                .limitForPeriod(permits)
                .limitRefreshPeriod(Duration.ofMillis(refreshMs))
                .timeoutDuration(Duration.ofMillis(timeoutMs))
                .build());
    }
}
