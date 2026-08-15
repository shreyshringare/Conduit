package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * Every FetchRequest is validated the instant it's constructed — there is
 * no way to hold an invalid offset/maxBytes/partition in memory, ever.
 *
 * WHY NOT A BUILDER:
 * A builder pattern would let a partially-configured, invalid FetchRequest
 * exist transiently between builder calls. Records + compact constructors
 * make "invalid state" and "constructible" mutually exclusive.
 */
public record FetchRequest(String topic, int partition, long offset, int maxBytes)
    implements BrokerMessage {

    public FetchRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0");
        }
    }
}
