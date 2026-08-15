package dev.conduit.protocol;

public record TopicCreateRequest(String topic, int partitions) implements BrokerMessage {

    public TopicCreateRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be > 0");
        }
    }
}
