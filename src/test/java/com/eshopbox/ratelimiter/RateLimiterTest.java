package com.eshopbox.ratelimiter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dependency-free test runner (no JUnit needed). Run with: ./run-tests.sh
 * Exits with a non-zero status if any test fails.
 */
public final class RateLimiterTest {

    private static final long MS = 1_000_000L;            // nanos per millisecond
    private static final long SECOND = 1_000 * MS;
    private static final List<String> failures = new ArrayList<>();
    private static int passed = 0;

    @FunctionalInterface
    private interface TestBody {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        run("allows exactly N calls, then rejects", RateLimiterTest::allowsExactlyNThenRejects);
        run("allows again once the window has passed", RateLimiterTest::allowsAgainAfterWindow);
        run("window slides: old calls free up slots gradually", RateLimiterTest::slidesGradually);
        run("no 2N burst across a second boundary", RateLimiterTest::noBurstAcrossBoundary);
        run("works across nanoTime overflow", RateLimiterTest::survivesNanoTimeOverflow);
        run("rejects invalid limits", RateLimiterTest::rejectsInvalidLimit);
        run("concurrent: frozen clock, exactly N succeed", RateLimiterTest::concurrentFrozenClock);
        run("concurrent: real clock, every 1s window <= N", RateLimiterTest::concurrentRealClock);

        System.out.println();
        System.out.println(passed + " passed, " + failures.size() + " failed");
        if (!failures.isEmpty()) {
            System.exit(1);
        }
    }

    // ---------------------------------------------------------------- deterministic tests

    private static void allowsExactlyNThenRejects() {
        AtomicLong clock = new AtomicLong(5_000 * MS);
        RateLimiter limiter = new SlidingWindowRateLimiter(3, clock::get);

        check(limiter.allowRequest(), "call 1 should be allowed");
        check(limiter.allowRequest(), "call 2 should be allowed");
        check(limiter.allowRequest(), "call 3 should be allowed");
        check(!limiter.allowRequest(), "call 4 should be rejected");
        check(!limiter.allowRequest(), "call 5 should be rejected");
    }

    private static void allowsAgainAfterWindow() {
        AtomicLong clock = new AtomicLong(0);
        RateLimiter limiter = new SlidingWindowRateLimiter(2, clock::get);

        check(limiter.allowRequest() && limiter.allowRequest(), "first two allowed");
        check(!limiter.allowRequest(), "third rejected");

        clock.addAndGet(999 * MS);
        check(!limiter.allowRequest(), "still rejected at 999ms");

        clock.addAndGet(1 * MS); // exactly 1000ms after the first calls
        check(limiter.allowRequest(), "allowed again at exactly 1000ms");
        check(limiter.allowRequest(), "second slot free again");
        check(!limiter.allowRequest(), "third rejected again");
    }

    private static void slidesGradually() {
        AtomicLong clock = new AtomicLong(0);
        RateLimiter limiter = new SlidingWindowRateLimiter(4, clock::get);

        check(limiter.allowRequest() && limiter.allowRequest(), "2 calls at t=0");
        clock.set(500 * MS);
        check(limiter.allowRequest() && limiter.allowRequest(), "2 calls at t=500ms");
        check(!limiter.allowRequest(), "full at t=500ms");

        clock.set(1_000 * MS); // the two t=0 calls expire, the two t=500ms calls remain
        check(limiter.allowRequest(), "slot 1 free at t=1000ms");
        check(limiter.allowRequest(), "slot 2 free at t=1000ms");
        check(!limiter.allowRequest(), "no third slot at t=1000ms");

        clock.set(1_500 * MS); // the two t=500ms calls expire
        check(limiter.allowRequest() && limiter.allowRequest(), "2 slots free at t=1500ms");
        check(!limiter.allowRequest(), "full again");
    }

    /** The classic fixed-window bug: N calls at 0.9s plus N more at 1.0s = 2N within 100ms. */
    private static void noBurstAcrossBoundary() {
        AtomicLong clock = new AtomicLong(0);
        RateLimiter limiter = new SlidingWindowRateLimiter(5, clock::get);

        clock.set(900 * MS);
        for (int i = 0; i < 5; i++) {
            check(limiter.allowRequest(), "call " + i + " at 900ms allowed");
        }

        clock.set(1_000 * MS); // a new calendar second, but only 100ms after the burst
        check(!limiter.allowRequest(), "must reject at 1000ms (only 100ms after N calls)");

        clock.set(1_500 * MS);
        check(!limiter.allowRequest(), "must reject at 1500ms");

        clock.set(1_900 * MS); // exactly 1s after the burst
        check(limiter.allowRequest(), "allowed at 1900ms");
    }

    private static void survivesNanoTimeOverflow() {
        // Start 100ms before Long.MAX_VALUE so the clock wraps to negative values.
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 100 * MS);
        RateLimiter limiter = new SlidingWindowRateLimiter(2, clock::get);

        check(limiter.allowRequest() && limiter.allowRequest(), "2 allowed before wrap");
        clock.addAndGet(500 * MS); // wrapped, now negative
        check(!limiter.allowRequest(), "rejected 500ms later (after wrap)");
        clock.addAndGet(600 * MS); // 1100ms after the first calls
        check(limiter.allowRequest(), "allowed 1100ms later (after wrap)");
    }

    private static void rejectsInvalidLimit() {
        expectIllegalArgument(0);
        expectIllegalArgument(-5);
    }

    private static void expectIllegalArgument(int n) {
        try {
            new SlidingWindowRateLimiter(n);
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError("expected IllegalArgumentException for N=" + n);
    }

    // ---------------------------------------------------------------- concurrency tests

    /**
     * Time is frozen, so the window never moves: out of 64 threads x 500 attempts each,
     * exactly N may succeed. Any race (two threads taking the same last slot) shows up as
     * more than N successes. Repeated over 100 fresh limiters to give a race many chances.
     */
    private static void concurrentFrozenClock() throws Exception {
        final int limit = 100;
        final int threads = 64;
        final int attemptsPerThread = 500;
        final int rounds = 100;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < rounds; round++) {
                // Fresh limiter each round: every round is another chance for a race to show up.
                RateLimiter limiter = new SlidingWindowRateLimiter(limit, () -> 42L * SECOND);
                AtomicInteger successes = new AtomicInteger();
                CountDownLatch startGate = new CountDownLatch(1);

                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    futures.add(pool.submit(() -> {
                        startGate.await(); // release all threads at the same moment
                        for (int i = 0; i < attemptsPerThread; i++) {
                            if (limiter.allowRequest()) {
                                successes.incrementAndGet();
                            }
                        }
                        return null;
                    }));
                }
                startGate.countDown();
                for (Future<?> f : futures) {
                    f.get();
                }

                check(successes.get() == limit, "round " + round + ": expected exactly "
                        + limit + " successes, got " + successes.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Real clock, many threads hammering for ~2.5s. The clock supplier records the exact
     * timestamp the limiter used for each call (it runs on the calling thread, inside the
     * limiter's critical section), so we can verify the invariant exactly afterwards:
     * any N+1 successful calls must span at least one second. Equivalently, no 1-second
     * window ever contains more than N successes.
     */
    private static void concurrentRealClock() throws Exception {
        final int limit = 50;
        final int threads = 32;
        final long runNanos = 2_500 * MS;

        ThreadLocal<Long> lastTimestamp = new ThreadLocal<>();
        RateLimiter limiter = new SlidingWindowRateLimiter(limit, () -> {
            long now = System.nanoTime();
            lastTimestamp.set(now);
            return now;
        });

        final long base = System.nanoTime();
        final long deadline = base + runNanos;
        CountDownLatch startGate = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Long> allSuccessTimes = new ArrayList<>();
        try {
            List<Future<List<Long>>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Callable<List<Long>> worker = () -> {
                    List<Long> mine = new ArrayList<>();
                    startGate.await();
                    while (System.nanoTime() < deadline) {
                        if (limiter.allowRequest()) {
                            mine.add(lastTimestamp.get() - base);
                        }
                    }
                    return mine;
                };
                futures.add(pool.submit(worker));
            }
            startGate.countDown();
            for (Future<List<Long>> f : futures) {
                allSuccessTimes.addAll(f.get());
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        Collections.sort(allSuccessTimes);
        int total = allSuccessTimes.size();

        check(total >= limit, "sanity: expected at least " + limit + " successes, got " + total);
        for (int i = 0; i + limit < total; i++) {
            long span = allSuccessTimes.get(i + limit) - allSuccessTimes.get(i);
            check(span >= SECOND, "VIOLATION: " + (limit + 1) + " successful calls within "
                    + (span / MS) + "ms (calls #" + i + " .. #" + (i + limit) + ")");
        }
        System.out.println("      (" + total + " calls allowed over ~2.5s with limit " + limit
                + "/s, " + threads + " threads)");
    }

    // ---------------------------------------------------------------- tiny test helpers

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void run(String name, TestBody body) {
        try {
            body.run();
            passed++;
            System.out.println("PASS  " + name);
        } catch (Throwable t) {
            failures.add(name);
            System.out.println("FAIL  " + name + "  ->  " + t);
        }
    }
}
