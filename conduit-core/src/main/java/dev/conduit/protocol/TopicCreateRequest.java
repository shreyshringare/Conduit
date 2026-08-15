package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * Creating a topic allocates real segment files and partition directories
 * on disk — validating topic/partitions before that side effect happens
 * means the broker can never attempt to create zero (or negative) partitions.
 *
 * WHY NOT A BUILDER:
 * A builder would let a TopicCreateRequest with partitions=0 exist while
 * the caller finishes configuring it, deferring the check past the point
 * where it's cheap to catch. The compact constructor rejects it immediately.
 */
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
