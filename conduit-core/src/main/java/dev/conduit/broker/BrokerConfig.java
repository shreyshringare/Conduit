package dev.conduit.broker;

import dev.conduit.ratelimit.RateLimitConfig;

/**
 * WHY record with defaults():
 * BrokerConfig is immutable once constructed. defaults() provides a
 * sensible single-node configuration; callers override only the fields
 * they care about via a new record expression.
 *
 * WHY NOT a mutable builder:
 * A partially-built BrokerConfig could be passed to Broker before all
 * fields are set. The compact constructor validates everything atomically,
 * so "constructed" always implies "valid."
 */
public record BrokerConfig(
    String nodeId,
    int port,
    int metricsPort,
    String logDir,
    int maxSegmentBytes,
    RateLimitConfig rateLimitConfig
) {
    public BrokerConfig {
        if (nodeId == null || nodeId.isBlank()) throw new IllegalArgumentException("nodeId must not be blank");
        if (port <= 0 || port > 65535) throw new IllegalArgumentException("port must be 1-65535");
        if (maxSegmentBytes <= 0) throw new IllegalArgumentException("maxSegmentBytes must be > 0");
        if (logDir == null || logDir.isBlank()) throw new IllegalArgumentException("logDir must not be blank");
        if (rateLimitConfig == null) throw new IllegalArgumentException("rateLimitConfig must not be null");
    }

    public static BrokerConfig defaults() {
        return new BrokerConfig("broker-1", 9092, 8080, "data", 64 * 1024 * 1024, RateLimitConfig.defaults());
    }
}
