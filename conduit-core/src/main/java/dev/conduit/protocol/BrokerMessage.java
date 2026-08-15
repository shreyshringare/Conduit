package dev.conduit.protocol;

/**
 * WHY SEALED INTERFACE:
 * Closes the set of request types the broker can ever receive. Any dispatch
 * switch on BrokerMessage is compiler-checked for exhaustiveness — adding a
 * 9th request type without updating every dispatcher is a compile error,
 * not a runtime bug discovered in production.
 *
 * WHY NOT AN ABSTRACT CLASS:
 * Records can't extend a class, and these types are pure immutable data —
 * a sealed interface + records gives exhaustive dispatch without giving up
 * record semantics (compact constructors, generated equals/hashCode).
 */
public sealed interface BrokerMessage
    permits ProduceRequest, FetchRequest, OffsetCommitRequest, OffsetFetchRequest,
            JoinGroupRequest, HeartbeatRequest, LeaveGroupRequest, TopicCreateRequest {
}
