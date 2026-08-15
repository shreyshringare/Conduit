package dev.conduit.protocol;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * WHY LOOPED FileChannel.write() PATTERN APPLIES ELSEWHERE, NOT HERE:
 * This class writes to an in-memory ByteArrayOutputStream buffer and then
 * a DataOutputStream wrapping the real OutputStream — DataOutputStream's
 * write(byte[]) already loops internally via the underlying stream's
 * write(byte[], int, int) contract, so no extra drain loop is needed at
 * this layer. The channel-level drain-loop constraint from CLAUDE.md
 * applies to SegmentFile's raw FileChannel writes (Phase C2), not here.
 */
public final class FrameEncoder {

    public void encodeRequest(int correlationId, BrokerMessage message, OutputStream out) throws IOException {
        byte[] payload = encodeRequestPayload(message);
        short messageType = requestMessageType(message);
        writeFrame(messageType, correlationId, payload, out);
    }

    public void encodeResponse(int correlationId, BrokerResponse response, OutputStream out) throws IOException {
        byte[] payload = encodeResponsePayload(response);
        short messageType = responseMessageType(response);
        writeFrame(messageType, correlationId, payload, out);
    }

    private void writeFrame(short messageType, int correlationId, byte[] payload, OutputStream out) throws IOException {
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(payload.length);
        dos.writeShort(messageType);
        dos.writeInt(correlationId);
        dos.write(payload);
        dos.flush();
    }

    private short requestMessageType(BrokerMessage message) {
        return switch (message) {
            case ProduceRequest r -> MessageTypes.PRODUCE_REQUEST;
            case FetchRequest r -> MessageTypes.FETCH_REQUEST;
            case OffsetCommitRequest r -> MessageTypes.OFFSET_COMMIT_REQUEST;
            case OffsetFetchRequest r -> MessageTypes.OFFSET_FETCH_REQUEST;
            case JoinGroupRequest r -> MessageTypes.JOIN_GROUP_REQUEST;
            case HeartbeatRequest r -> MessageTypes.HEARTBEAT_REQUEST;
            case LeaveGroupRequest r -> MessageTypes.LEAVE_GROUP_REQUEST;
            case TopicCreateRequest r -> MessageTypes.TOPIC_CREATE_REQUEST;
        };
    }

    private short responseMessageType(BrokerResponse response) {
        return switch (response) {
            case ProduceResponse r -> MessageTypes.PRODUCE_RESPONSE;
            case FetchResponse r -> MessageTypes.FETCH_RESPONSE;
            case RateLimitedResponse r -> MessageTypes.RATE_LIMITED_RESPONSE;
        };
    }

    private byte[] encodeRequestPayload(BrokerMessage message) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(buf);
        switch (message) {
            case ProduceRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeByte(r.requiresAck() ? 0x01 : 0x00);
                dos.writeInt(r.payload().length);
                dos.write(r.payload());
            }
            case FetchRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeLong(r.offset());
                dos.writeInt(r.maxBytes());
            }
            case OffsetCommitRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeLong(r.offset());
            }
            case OffsetFetchRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
            }
            case JoinGroupRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
                writeString(dos, r.topic());
            }
            case HeartbeatRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
            }
            case LeaveGroupRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
            }
            case TopicCreateRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partitions());
            }
        }
        dos.flush();
        return buf.toByteArray();
    }

    private byte[] encodeResponsePayload(BrokerResponse response) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(buf);
        switch (response) {
            case ProduceResponse r -> {
                dos.writeLong(r.offset());
                writeNullableString(dos, r.errorMessage());
            }
            case FetchResponse r -> {
                dos.writeLong(r.offset());
                writeNullableString(dos, r.errorMessage());
                if (r.errorMessage() == null) {
                    dos.writeInt(r.payload().length);
                    dos.write(r.payload());
                }
            }
            case RateLimitedResponse r -> dos.writeLong(r.retryAfterMs());
        }
        dos.flush();
        return buf.toByteArray();
    }

    private void writeString(DataOutputStream dos, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        dos.writeShort(bytes.length);
        dos.write(bytes);
    }

    private void writeNullableString(DataOutputStream dos, String value) throws IOException {
        dos.writeByte(value == null ? 0x00 : 0x01);
        if (value != null) {
            writeString(dos, value);
        }
    }
}
