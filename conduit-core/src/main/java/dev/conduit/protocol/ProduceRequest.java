package dev.conduit.protocol;

import java.util.Arrays;
import java.util.Objects;

public record ProduceRequest(String topic, int partition, boolean requiresAck, byte[] payload)
    implements BrokerMessage {

    public ProduceRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (payload == null || payload.length == 0) {
            throw new IllegalArgumentException("payload must not be empty");
        }
        payload = payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    /*
     * WHY CUSTOM equals/hashCode:
     * The generated record equals() compares byte[] payload by reference,
     * not by content — two frames decoded from identical bytes would never
     * be equal. Arrays.equals/Arrays.hashCode give the value semantics the
     * round-trip codec test (and any future caller) actually needs.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ProduceRequest other)) return false;
        return partition == other.partition
            && requiresAck == other.requiresAck
            && topic.equals(other.topic)
            && Arrays.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, partition, requiresAck, Arrays.hashCode(payload));
    }
}
