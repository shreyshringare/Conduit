package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * A committed offset is durable state the coordinator trusts blindly on the
 * next fetch — validating groupId/topic/partition/offset at construction
 * means a malformed commit can never even be represented, let alone stored.
 *
 * WHY NOT A BUILDER:
 * A builder would allow an intermediate, unvalidated OffsetCommitRequest to
 * exist while fields are being set. The compact constructor collapses
 * "constructed" and "valid" into a single atomic step.
 */
public record OffsetCommitRequest(String groupId, String topic, int partition, long offset)
    implements BrokerMessage {

    public OffsetCommitRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
    }
}
