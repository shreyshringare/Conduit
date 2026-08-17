package dev.conduit.client;

/**
 * WHY record (not a class with getters):
 * ConsumerRecord is an immutable data carrier — received from the broker,
 * handed to the application, never mutated. Records provide canonical equals,
 * hashCode, and toString for free, which simplifies test assertions.
 *
 * WHY byte[] payload (not String):
 * The broker is payload-agnostic. Consumers choose their own deserialization
 * (UTF-8 string, Protobuf, JSON, Avro). Forcing String here would bake in
 * a charset assumption and lose binary compatibility.
 */
public record ConsumerRecord(long offset, String topic, int partition, byte[] payload) {
    public ConsumerRecord {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("topic must not be blank");
        if (partition < 0) throw new IllegalArgumentException("partition must be >= 0");
        if (offset < 0) throw new IllegalArgumentException("offset must be >= 0");
        if (payload == null) throw new IllegalArgumentException("payload must not be null");
    }
}
