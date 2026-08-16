package dev.conduit.ratelimit;

/**
 * WHY separate produce + fetch limiters:
 * Produce and fetch have different throughput characteristics. Separating
 * their rate limits allows tuning each independently without shared state.
 *
 * WHY NOT a single shared limiter:
 * A shared limiter means a burst of fetch requests could crowd out produce
 * requests (and vice versa), making SLA guarantees for each operation class
 * impossible to reason about.
 */
public record ConnectionRateLimits(
    TokenBucketRateLimiter produce,
    TokenBucketRateLimiter fetch
) {
    public ConnectionRateLimits {
        if (produce == null) throw new IllegalArgumentException("produce limiter must not be null");
        if (fetch == null) throw new IllegalArgumentException("fetch limiter must not be null");
    }

    public static ConnectionRateLimits from(RateLimitConfig config) {
        return new ConnectionRateLimits(
            new TokenBucketRateLimiter(config),
            new TokenBucketRateLimiter(config)
        );
    }
}
