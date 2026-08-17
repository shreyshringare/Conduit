package dev.conduit.client;

/**
 * WHY lingerMs + batchSizeBytes (dual trigger):
 * Kafka pioneered this pattern: a producer buffers messages up to a time window
 * (lingerMs) OR until the batch reaches a size threshold (batchSizeBytes),
 * whichever comes first. This amortizes TCP round-trips — one large write is
 * faster than many small ones — while bounding the maximum latency added by
 * batching (lingerMs).
 *
 * WHY NOT unlimited batch size:
 * An unbounded batch would accumulate indefinitely under slow consumers,
 * eventually causing out-of-memory errors. batchSizeBytes gives the broker
 * operator a memory budget they can size predictably.
 */
public record ProducerConfig(
    String brokerHost,
    int brokerPort,
    long lingerMs,
    int batchSizeBytes,
    RetryPolicy retryPolicy
) {
    public ProducerConfig {
        if (brokerHost == null || brokerHost.isBlank()) throw new IllegalArgumentException("brokerHost must not be blank");
        if (brokerPort <= 0 || brokerPort > 65535) throw new IllegalArgumentException("brokerPort must be in [1, 65535]");
        if (lingerMs < 0) throw new IllegalArgumentException("lingerMs must be >= 0");
        if (batchSizeBytes <= 0) throw new IllegalArgumentException("batchSizeBytes must be > 0");
        if (retryPolicy == null) throw new IllegalArgumentException("retryPolicy must not be null");
    }

    /** Sensible defaults: 5ms linger, 64 KB batch, standard retry policy. */
    public static ProducerConfig defaults(String brokerHost, int brokerPort) {
        return new ProducerConfig(brokerHost, brokerPort, 5L, 65536, RetryPolicy.defaultPolicy());
    }
}
