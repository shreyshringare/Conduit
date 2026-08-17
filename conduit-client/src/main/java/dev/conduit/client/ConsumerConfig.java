package dev.conduit.client;

/**
 * WHY consumerGroup + memberId separation:
 * A consumer group is a logical subscriber shared across multiple consumer
 * instances (for partition fan-out). Each member instance within the group
 * has a unique memberId for heartbeat tracking and rebalance membership.
 * ConsumerConfig holds the group identifier; the consumer instance generates
 * its own memberId at runtime (UUID).
 *
 * WHY pollTimeoutMs (not a blocking poll):
 * Blocking forever is dangerous — a hung broker would freeze the caller's
 * thread. A timeout lets the application decide when to bail, log, or alert.
 */
public record ConsumerConfig(
    String brokerHost,
    int brokerPort,
    String topic,
    String consumerGroup,
    OffsetReset autoOffsetReset,
    long pollTimeoutMs
) {
    public ConsumerConfig {
        if (brokerHost == null || brokerHost.isBlank()) throw new IllegalArgumentException("brokerHost must not be blank");
        if (brokerPort <= 0 || brokerPort > 65535) throw new IllegalArgumentException("brokerPort must be in [1, 65535]");
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("topic must not be blank");
        if (consumerGroup == null || consumerGroup.isBlank()) throw new IllegalArgumentException("consumerGroup must not be blank");
        if (autoOffsetReset == null) throw new IllegalArgumentException("autoOffsetReset must not be null");
        if (pollTimeoutMs < 0) throw new IllegalArgumentException("pollTimeoutMs must be >= 0");
    }
}
