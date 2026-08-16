package dev.conduit.ratelimit;

/**
 * WHY record with compact constructor validation:
 * All rate limit parameters are immutable after construction. Compact
 * constructor validation ensures no invalid config can propagate deeper.
 *
 * WHY NOT Builder pattern:
 * Only two fields — a record with a factory defaults() is sufficient and
 * more readable at call sites.
 */
public record RateLimitConfig(int capacity, int tokensPerSecond) {
    public RateLimitConfig {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        if (tokensPerSecond <= 0) throw new IllegalArgumentException("tokensPerSecond must be > 0");
    }

    public static RateLimitConfig defaults() {
        return new RateLimitConfig(100, 50);
    }
}
