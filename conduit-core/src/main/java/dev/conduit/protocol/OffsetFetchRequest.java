package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * groupId/topic/partition are looked up directly against the offset store —
 * validating them at construction means the lookup path never has to
 * defend against a blank groupId or negative partition it was handed.
 *
 * WHY NOT A BUILDER:
 * A builder would let this request exist half-populated before the caller
 * finishes setting fields. Fail-fast in the compact constructor removes
 * that window entirely — the object is either valid or it doesn't exist.
 */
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
