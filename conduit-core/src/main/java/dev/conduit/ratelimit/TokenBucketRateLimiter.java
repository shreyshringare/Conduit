package dev.conduit.ratelimit;

import java.util.concurrent.atomic.AtomicLong;

/**
 * WHY packed AtomicLong (tokens*1000 in high 32 bits, timestamp in low 32 bits):
 * A token bucket needs to read current tokens AND the last-refill timestamp
 * atomically. Using two separate AtomicLongs creates a TOCTOU window: another
 * thread can refill between the two reads, causing a double-refill. Packing
 * both values into one long makes the read-compute-write CAS loop truly atomic.
 *
 * WHY tokens * 1000 (fixed-point scale):
 * Rate is tokens/second. Refill per millisecond = rate/1000. Using integer
 * arithmetic with a x1000 scale avoids floating-point accumulation errors:
 * refilled_units_per_ms = rate (exact integer, no rounding).
 *
 * WHY 32-bit timestamp (wraps every ~49 days):
 * We only need elapsed time deltas, not absolute timestamps. Java int subtraction
 * handles two's complement wrap correctly, so (int)now - lastMs gives the right
 * delta even across a 32-bit overflow boundary, as long as delta is < 49 days.
 *
 * WHY System.nanoTime() / 1_000_000 instead of System.currentTimeMillis():
 * Both produce millisecond values with identical 32-bit wrap-around properties.
 * On Windows, currentTimeMillis() resolution is ~15.625ms (timer interrupt rate);
 * a single interrupt tick during the drain loop causes an elapsedMs jump large
 * enough to refill tokens unexpectedly. nanoTime() uses the hardware performance
 * counter (QueryPerformanceCounter) with true sub-millisecond resolution,
 * eliminating this platform-specific hazard without changing the packed format.
 *
 * WHY NOT two separate AtomicLongs for token count and timestamp:
 * That creates a TOCTOU race: a thread reads tokens, another thread reads the
 * same tokens and refills, both write back — double-refill, bucket overflows.
 */
public class TokenBucketRateLimiter {

    private final int capacity;
    private final int rate;         // tokens/sec = token*1000 units/ms
    private final AtomicLong state; // packed: high32=tokens*1000, low32=(int)nowMs

    public TokenBucketRateLimiter(int capacity, int tokensPerSecond) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        if (tokensPerSecond <= 0) throw new IllegalArgumentException("tokensPerSecond must be > 0");
        this.capacity = capacity;
        this.rate = tokensPerSecond;
        this.state = new AtomicLong(pack((long) capacity * 1000, nowMs()));
    }

    public TokenBucketRateLimiter(RateLimitConfig config) {
        this(config.capacity(), config.tokensPerSecond());
    }

    public boolean tryAcquire() {
        while (true) {
            long now = nowMs();
            long current = state.get();
            long tokens1000 = current >>> 32;    // UNSIGNED shift — critical; >> would sign-extend
            int lastMs = (int) current;

            int elapsedMs = (int) now - lastMs;  // int subtraction handles 32-bit wrap correctly
            if (elapsedMs < 0) elapsedMs = 0;   // clock skew guard

            long refilled = tokens1000 + (long) elapsedMs * rate;
            long capped = Math.min(refilled, (long) capacity * 1000);

            if (capped < 1000) return false;     // not enough for 1 token

            long newTokens1000 = capped - 1000;
            long newState = pack(newTokens1000, now);
            if (state.compareAndSet(current, newState)) return true;
            // CAS failed — another thread updated state concurrently; retry with fresh read
        }
    }

    /** Milliseconds from the hardware performance counter — true sub-ms resolution. */
    private static long nowMs() {
        return System.nanoTime() / 1_000_000L;
    }

    private static long pack(long tokens1000, long nowMs) {
        // & 0xFFFFFFFFL prevents sign-extended int from corrupting the high 32 bits
        return (tokens1000 << 32) | ((int) nowMs & 0xFFFFFFFFL);
    }
}
