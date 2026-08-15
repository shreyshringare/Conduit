package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * Joining a consumer group mutates shared group membership state — a blank
 * groupId/memberId/topic sneaking in would corrupt partition assignment.
 * Validating at construction means the coordinator never sees a bad join.
 *
 * WHY NOT A BUILDER:
 * A builder could produce a JoinGroupRequest mid-assembly, before every
 * field is set, and that half-built instance could leak into the group
 * coordinator's dispatch path. The compact constructor rules that out.
 */
public record JoinGroupRequest(String groupId, String memberId, String topic)
    implements BrokerMessage {

    public JoinGroupRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
    }
}
