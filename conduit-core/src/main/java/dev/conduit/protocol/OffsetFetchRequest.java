package dev.conduit.protocol;

public record OffsetFetchRequest(String groupId, String topic, int partition)
    implements BrokerMessage {

    public OffsetFetchRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
    }
}
