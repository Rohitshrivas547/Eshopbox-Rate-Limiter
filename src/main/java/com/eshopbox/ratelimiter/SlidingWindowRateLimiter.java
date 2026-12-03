package com.eshopbox.ratelimiter;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Thread-safe sliding-window-log rate limiter: at most {@code maxPerSecond} calls are
 * allowed in <em>any</em> window of one second, not just in each calendar second.
 *
 * <p>How it works: we keep the timestamps of the calls that were allowed within the last
 * second (never more than {@code maxPerSecond} of them). On each call we drop timestamps
 * older than one second, and allow the call only if there is still room.
 *
 * <p>Thread safety: the whole "evict old, check size, record new" sequence is one critical
 * section guarded by a single lock, so it is atomic. Two threads can never both observe
 * "one slot left" and both take it.
 */
public final class SlidingWindowRateLimiter implements RateLimiter {

    private static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final int maxPerSecond;
    private final LongSupplier nanoClock;
    private final Object lock = new Object();

    // Guarded by lock. Timestamps (nanoTime) of allowed calls, oldest first.
    // Never holds more than maxPerSecond entries.
    private final ArrayDeque<Long> allowed;

    /** Uses the real monotonic clock ({@link System#nanoTime()}). */
    public SlidingWindowRateLimiter(int maxPerSecond) {
        this(maxPerSecond, System::nanoTime);
    }

    /** Clock is injectable so tests can control time deterministically. */
    public SlidingWindowRateLimiter(int maxPerSecond, LongSupplier nanoClock) {
        if (maxPerSecond <= 0) {
            throw new IllegalArgumentException("maxPerSecond must be > 0, got " + maxPerSecond);
        }
        if (nanoClock == null) {
            throw new NullPointerException("nanoClock");
        }
        this.maxPerSecond = maxPerSecond;
        this.nanoClock = nanoClock;
        this.allowed = new ArrayDeque<>(maxPerSecond);
    }

    @Override
    public boolean allowRequest() {
        synchronized (lock) {
            // Read the clock inside the lock so timestamps are appended in non-decreasing
            // order. If it were read outside, a thread could stall between reading the time
            // and taking the lock, and we would append an older timestamp after a newer one,
            // breaking the "oldest first" invariant the eviction loop relies on.
            long now = nanoClock.getAsLong();

            // Evict calls that have left the window. Subtraction (not comparison of raw
            // values) keeps this correct even if nanoTime wraps around.
            while (!allowed.isEmpty() && now - allowed.peekFirst() >= WINDOW_NANOS) {
                allowed.pollFirst();
            }

            if (allowed.size() < maxPerSecond) {
                allowed.addLast(now);
                return true;
            }
            return false;
        }
    }

    public int getMaxPerSecond() {
        return maxPerSecond;
    }
}
