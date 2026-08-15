package dev.conduit.protocol;

/**
 * WHY COMPACT CONSTRUCTOR VALIDATION:
 * A LeaveGroupRequest triggers partition reassignment for every remaining
 * member — a blank groupId/memberId here means reassigning the wrong group
 * entirely. Validating at construction closes off that failure mode.
 *
 * WHY NOT A BUILDER:
 * The extra staged-construction step a builder introduces buys nothing for
 * a two-field message; it only opens a window where an unvalidated,
 * half-built instance could be passed around before it's "finished".
 */
public record LeaveGroupRequest(String groupId, String memberId) implements BrokerMessage {

    public LeaveGroupRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
    }
}
