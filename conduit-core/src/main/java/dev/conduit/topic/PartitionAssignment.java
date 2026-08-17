package dev.conduit.topic;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * WHY round-robin partition assignment:
 * Spreads load evenly across consumers in a group. Assignment is derived from
 * join order and member count — no complex rebalance protocol is needed for
 * this single-node implementation where all partitions are local.
 *
 * WHY ConcurrentHashMap + compute for group membership:
 * Multiple consumers from the same group can send JoinGroupRequest concurrently.
 * ConcurrentHashMap.compute() is atomic per key, so the list modification is
 * serialized per groupId without blocking unrelated groups.
 *
 * WHY NOT synchronized(groupMembers):
 * A single global lock would serialize JoinGroup across all groups, creating
 * unnecessary contention as consumer counts scale.
 */
public class PartitionAssignment {

    private final ConcurrentHashMap<String, List<String>> groupMembers = new ConcurrentHashMap<>();
    private final AtomicInteger nextId = new AtomicInteger(0);

    /** Adds a new member to the group and returns the assigned memberId. */
    public String addMember(String groupId) {
        String memberId = groupId + "-" + nextId.getAndIncrement();
        groupMembers.compute(groupId, (k, existing) -> {
            List<String> list = (existing != null) ? new ArrayList<>(existing) : new ArrayList<>();
            list.add(memberId);
            return list;
        });
        return memberId;
    }

    /** Removes a member from the group. No-op if the member is not present. */
    public void removeMember(String groupId, String memberId) {
        groupMembers.computeIfPresent(groupId, (k, existing) -> {
            List<String> list = new ArrayList<>(existing);
            list.remove(memberId);
            return list.isEmpty() ? null : list;
        });
    }

    /**
     * Returns the partition index assigned to this member via round-robin.
     * Falls back to partition 0 if the member is not in the group or
     * totalPartitions is 0.
     */
    public int assignedPartition(String groupId, String memberId, int totalPartitions) {
        List<String> members = groupMembers.getOrDefault(groupId, List.of());
        int idx = members.indexOf(memberId);
        return (idx < 0 || totalPartitions == 0) ? 0 : idx % totalPartitions;
    }

    public List<String> getMembers(String groupId) {
        return groupMembers.getOrDefault(groupId, List.of());
    }
}
