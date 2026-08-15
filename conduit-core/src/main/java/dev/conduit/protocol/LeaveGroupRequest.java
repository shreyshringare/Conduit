package dev.conduit.protocol;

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
