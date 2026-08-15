package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FrameCodecTest {

    private final FrameEncoder encoder = new FrameEncoder();
    private final FrameDecoder decoder = new FrameDecoder();

    @Test
    void roundTripsProduceRequest() throws IOException {
        assertRoundTrip(new ProduceRequest("orders", 2, true, new byte[]{1, 2, 3}));
    }

    @Test
    void roundTripsFetchRequest() throws IOException {
        assertRoundTrip(new FetchRequest("orders", 2, 100L, 4096));
    }

    @Test
    void roundTripsOffsetCommitRequest() throws IOException {
        assertRoundTrip(new OffsetCommitRequest("group-1", "orders", 2, 100L));
    }

    @Test
    void roundTripsOffsetFetchRequest() throws IOException {
        assertRoundTrip(new OffsetFetchRequest("group-1", "orders", 2));
    }

    @Test
    void roundTripsJoinGroupRequest() throws IOException {
        assertRoundTrip(new JoinGroupRequest("group-1", "member-1", "orders"));
    }

    @Test
    void roundTripsHeartbeatRequest() throws IOException {
        assertRoundTrip(new HeartbeatRequest("group-1", "member-1"));
    }

    @Test
    void roundTripsLeaveGroupRequest() throws IOException {
        assertRoundTrip(new LeaveGroupRequest("group-1", "member-1"));
    }

    @Test
    void roundTripsTopicCreateRequest() throws IOException {
        assertRoundTrip(new TopicCreateRequest("orders", 4));
    }

    @Test
    void roundTripsProduceResponse() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ProduceResponse original = new ProduceResponse(42, null);
        encoder.encodeResponse(7, original, out);

        FrameDecoder.DecodedResponse decoded =
            decoder.decodeResponse(new ByteArrayInputStream(out.toByteArray()));

        assertThat(decoded.correlationId()).isEqualTo(7);
        assertThat(decoded.response()).isEqualTo(original);
    }

    @Test
    void corruptFrameWithTruncatedPayloadThrowsIOException() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(1000); // claims a 1000-byte payload
        dos.writeShort(MessageTypes.PRODUCE_REQUEST);
        dos.writeInt(1);
        dos.write(new byte[]{1, 2, 3}); // but only 3 bytes actually follow
        dos.flush();

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());

        assertThatThrownBy(() -> decoder.decodeRequest(in))
            .isInstanceOf(IOException.class);
    }

    @Test
    void corruptFrameWithNegativePayloadLengthThrowsIOException() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(-5);
        dos.writeShort(MessageTypes.PRODUCE_REQUEST);
        dos.writeInt(1);
        dos.flush();

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());

        assertThatThrownBy(() -> decoder.decodeRequest(in))
            .isInstanceOf(IOException.class);
    }

    @Test
    void roundTripsTopicWithMultiByteUtf8Characters() throws IOException {
        assertRoundTrip(new ProduceRequest("订单-topic-ü", 0, false, new byte[]{42}));
    }

    private void assertRoundTrip(BrokerMessage original) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        encoder.encodeRequest(11, original, out);

        FrameDecoder.DecodedRequest decoded =
            decoder.decodeRequest(new ByteArrayInputStream(out.toByteArray()));

        assertThat(decoded.correlationId()).isEqualTo(11);
        assertThat(decoded.message()).isEqualTo(original);
    }
}
