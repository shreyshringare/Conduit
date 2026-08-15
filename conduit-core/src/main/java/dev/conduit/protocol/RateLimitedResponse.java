package dev.conduit.protocol;

/**
 * WHY retryAfterMs > 0 (STRICTLY POSITIVE):
 * A RateLimitedResponse only ever exists to tell a client how long to
 * back off. A zero or negative backoff is meaningless — the caller
 * would busy-loop retrying immediately, defeating the rate limiter's
 * entire purpose.
 *
 * WHY NOT REUSE ProduceResponse's errorMessage FIELD FOR THIS:
 * Rate limiting isn't an error condition on the request itself — the
 * request was well-formed and would have succeeded. A distinct response
 * type keeps "retry me later" and "this request failed" as different,
 * non-conflatable signals for the client SDK's retry policy to branch on.
 */
public record RateLimitedResponse(long retryAfterMs) implements BrokerResponse {

    public RateLimitedResponse {
        if (retryAfterMs <= 0) {
            throw new IllegalArgumentException("retryAfterMs must be > 0");
        }
    }
}
