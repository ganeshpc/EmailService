package com.company.emailservice.send;

import io.github.resilience4j.ratelimiter.RateLimiter;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Gives high-priority sends first claim on one rate limiter.
 *
 * <p>The mail server's budget for this instance is a single Resilience4j rate
 * limiter: a fixed number of permits at the start of each second, none saved.
 * Listener threads do not call that limiter themselves. They wait here, on two
 * queues. One dispatcher thread is the only caller. When a permit arrives it
 * goes to the high waiter that has waited longest, or, when no high mail is
 * waiting, to the oldest normal waiter.
 *
 * <p>That is the whole priority rule. High does not reserve permits it is not
 * waiting for, so a quiet high topic leaves the full rate to normal. A trickle
 * of high mail takes one permit each time an event is actually waiting, and
 * normal takes the rest, so normal is not stuck behind an empty high queue.
 * The total cannot exceed the limiter because nothing else takes permits
 * (tests that drain the limiter on purpose are the exception).
 *
 * <p>A waiter that reaches the permit timeout leaves its queue. The caller
 * throws {@link SendPermitUnavailableException}. The processor writes no status
 * row and does not commit the offset, so Kafka delivers the event again. The
 * timeout is a delay, not a failure and not a retry.
 *
 * <p>See docs/concepts.md, "The priority permit gate".
 */
public final class PriorityPermitGate implements AutoCloseable {

    private final RateLimiter limiter;
    private final Object lock = new Object();
    private final Deque<Waiter> high = new ArrayDeque<>();
    private final Deque<Waiter> normal = new ArrayDeque<>();
    private final Thread dispatcher;
    private volatile boolean running = true;

    /** A listener thread waiting for one permit. */
    private static final class Waiter {
        private boolean granted;
    }

    /**
     * Starts the dispatcher. The thread is a daemon so a test JVM can exit.
     *
     * @param limiter the instance's single SMTP send limiter
     */
    public PriorityPermitGate(RateLimiter limiter) {
        this.limiter = limiter;
        dispatcher = new Thread(this::dispatch, "smtp-permit-gate");
        dispatcher.setDaemon(true);
        dispatcher.start();
    }

    /**
     * Waits until this caller may send, or the timeout passes.
     *
     * @param priority {@code high} or anything else, which waits as normal
     * @param timeout how long to wait; zero or negative fails immediately
     * @return true when a permit was handed to this caller
     */
    public boolean acquire(String priority, Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            return false;
        }
        Waiter waiter = new Waiter();
        long deadline = System.nanoTime() + timeout.toNanos();
        Deque<Waiter> queue = "high".equals(priority) ? high : normal;
        synchronized (lock) {
            queue.addLast(waiter);
            lock.notifyAll();
            while (!waiter.granted) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    queue.remove(waiter);
                    return waiter.granted;
                }
                try {
                    lock.wait(waitMillis(remainingNanos));
                } catch (InterruptedException ex) {
                    queue.remove(waiter);
                    Thread.currentThread().interrupt();
                    return waiter.granted;
                }
            }
            return true;
        }
    }

    /**
     * Stops the dispatcher. Permits already handed out are unaffected.
     * Called when the application context closes.
     */
    @Override
    public void close() {
        running = false;
        dispatcher.interrupt();
        synchronized (lock) {
            lock.notifyAll();
        }
    }

    /**
     * Takes one permit, then gives it to whoever should go next at that moment.
     * A high event that arrived while the limiter was waiting out the second
     * still beats a normal event that was already queued, because the choice is
     * made when the permit is in hand, not when the wait started.
     */
    private void dispatch() {
        while (running) {
            synchronized (lock) {
                while (running && high.isEmpty() && normal.isEmpty()) {
                    try {
                        lock.wait();
                    } catch (InterruptedException ex) {
                        if (!running) {
                            return;
                        }
                    }
                }
            }
            if (!running) {
                return;
            }
            if (!limiter.acquirePermission()) {
                if (!running || Thread.currentThread().isInterrupted()) {
                    return;
                }
                continue;
            }
            synchronized (lock) {
                Waiter waiter = poll(high);
                if (waiter == null) {
                    waiter = poll(normal);
                }
                if (waiter != null) {
                    waiter.granted = true;
                    lock.notifyAll();
                }
            }
        }
    }

    /** Oldest waiter still waiting. One that was already granted is no longer eligible. */
    private static Waiter poll(Deque<Waiter> queue) {
        while (!queue.isEmpty()) {
            Waiter waiter = queue.removeFirst();
            if (!waiter.granted) {
                return waiter;
            }
        }
        return null;
    }

    /** @param remainingNanos time left on the caller's deadline */
    private static long waitMillis(long remainingNanos) {
        long millis = remainingNanos / 1_000_000L;
        if (millis < 1) {
            return 1;
        }
        return Math.min(millis, 50);
    }
}
