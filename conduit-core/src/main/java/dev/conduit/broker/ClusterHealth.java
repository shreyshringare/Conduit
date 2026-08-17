package dev.conduit.broker;

/**
 * WHY record:
 * ClusterHealth is a pure value snapshot — no behavior, no mutation. A record
 * gives equals/hashCode/toString and immutable fields with zero boilerplate.
 *
 * WHY NOT a mutable POJO:
 * Mutable health snapshots can be partially-updated and read concurrently,
 * producing inconsistent views. An immutable record is always consistent.
 */
public record ClusterHealth(
    String nodeId,
    boolean isLeader,
    int topicCount,
    long messagesProduced,
    long messagesFetched,
    long rateLimitedRequests,
    int activeConnections
) {}
