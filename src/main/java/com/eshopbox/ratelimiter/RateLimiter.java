package com.eshopbox.ratelimiter;

/** Decides whether an outgoing call may proceed right now. Implementations must be thread-safe. */
public interface RateLimiter {

    /**
     * @return true if the call is allowed (and is counted against the limit),
     *         false if allowing it would exceed the configured calls-per-second limit.
     */
    boolean allowRequest();
}
