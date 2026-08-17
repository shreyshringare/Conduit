package dev.conduit.client;

import java.util.concurrent.ThreadLocalRandom;

/**
 * WHY exponential backoff with full jitter:
 * Pure exponential backoff causes retry storms — all failed callers retry at
 * the same increasing intervals, creating synchronized load spikes. Full jitter
 * (random in [0, exponentialCap]) spreads retries uniformly over the window,
 * trading average wait time for much lower worst-case broker load during
 * partial outages. AWS documented this as "Exponential Backoff And Jitter".
 *
 * WHY maxDelayMs cap:
 * Without a cap, exponential growth eventually produces minute-long delays.
 * A cap keeps the retry loop responsive while still backing off meaningfully.
 *
 * WHY NOT fixed delay:
 * Fixed delay retries can pile up behind a rate-limited broker, hammering it
 * at the exact rate it's already rejecting. Jitter breaks that lock-step.
 */
public record RetryPolicy(int maxAttempts, long baseDelayMs, long maxDelayMs) {

    public RetryPolicy {
        if (maxAttempts <= 0) throw new IllegalArgumentException("maxAttempts must be > 0");
        if (baseDelayMs <= 0) throw new IllegalArgumentException("baseDelayMs must be > 0");
        if (maxDelayMs < baseDelayMs) throw new IllegalArgumentException("maxDelayMs must be >= baseDelayMs");
    }

    /** Default: 5 attempts, 100ms base, 5s ceiling. */
    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(5, 100, 5000);
    }

    /**
     * Returns a jittered delay in [0, min(baseDelayMs * 2^attempt, maxDelayMs)].
     * Caller sleeps this long before the next attempt.
     */
    public long delayForAttempt(int attempt) {
        long exponential = (long) (baseDelayMs * Math.pow(2, attempt));
        long capped = Math.min(exponential, maxDelayMs);
        return ThreadLocalRandom.current().nextLong(capped + 1);
    }
}
