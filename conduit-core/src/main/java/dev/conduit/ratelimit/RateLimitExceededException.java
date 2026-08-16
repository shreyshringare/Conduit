package dev.conduit.ratelimit;

public class RateLimitExceededException extends RuntimeException {
    private final long retryAfterMs;

    public RateLimitExceededException(long retryAfterMs) {
        super("Rate limit exceeded. Retry after " + retryAfterMs + "ms.");
        this.retryAfterMs = retryAfterMs;
    }

    public long retryAfterMs() {
        return retryAfterMs;
    }
}
