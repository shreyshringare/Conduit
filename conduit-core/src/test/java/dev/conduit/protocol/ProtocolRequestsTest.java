package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtocolRequestsTest {

    @Test
    void produceRequestRejectsBlankTopic() {
        assertThatThrownBy(() -> new ProduceRequest("", 0, true, new byte[]{1}))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestRejectsNegativePartition() {
        assertThatThrownBy(() -> new ProduceRequest("t", -1, true, new byte[]{1}))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestRejectsEmptyPayload() {
        assertThatThrownBy(() -> new ProduceRequest("t", 0, true, new byte[0]))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestAcceptsValidInput() {
        ProduceRequest req = new ProduceRequest("t", 0, true, new byte[]{1, 2});
        assertThat(req.topic()).isEqualTo("t");
        assertThat(req.partition()).isEqualTo(0);
        assertThat(req.requiresAck()).isTrue();
        assertThat(req.payload()).containsExactly((byte) 1, (byte) 2);
    }

    @Test
    void fetchRequestRejectsNegativeOffset() {
        assertThatThrownBy(() -> new FetchRequest("t", 0, -1, 100))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fetchRequestRejectsZeroMaxBytes() {
        assertThatThrownBy(() -> new FetchRequest("t", 0, 0, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void offsetCommitRequestRejectsBlankGroupId() {
        assertThatThrownBy(() -> new OffsetCommitRequest("", "t", 0, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void offsetFetchRequestRejectsBlankTopic() {
        assertThatThrownBy(() -> new OffsetFetchRequest("g", "", 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void joinGroupRequestRejectsBlankMemberId() {
        assertThatThrownBy(() -> new JoinGroupRequest("g", "", "t"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void heartbeatRequestRejectsBlankGroupId() {
        assertThatThrownBy(() -> new HeartbeatRequest("", "m"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void leaveGroupRequestRejectsBlankMemberId() {
        assertThatThrownBy(() -> new LeaveGroupRequest("g", ""))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void topicCreateRequestRejectsZeroPartitions() {
        assertThatThrownBy(() -> new TopicCreateRequest("t", 0))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
