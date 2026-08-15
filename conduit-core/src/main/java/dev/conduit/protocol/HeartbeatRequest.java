package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * Heartbeats are sent on a tight interval by every group member — validating
 * groupId/memberId once at construction is cheaper and safer than trusting
 * a hot-path caller to never pass a blank id.
 *
 * WHY NOT A BUILDER:
 * A builder adds indirection to a message that's constructed and sent every
 * few seconds on a background thread. The compact constructor gives the
 * same guarantee (no invalid instance can exist) with none of the ceremony.
 */
public record HeartbeatRequest(String groupId, String memberId) implements BrokerMessage {

    public HeartbeatRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
    }
}
