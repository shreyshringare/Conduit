package dev.conduit.protocol;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

public final class FrameDecoder {

    public record DecodedRequest(int correlationId, BrokerMessage message) {
    }

    public record DecodedResponse(int correlationId, BrokerResponse response) {
    }

    public DecodedRequest decodeRequest(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        int payloadLength = dis.readInt();
        short messageType = dis.readShort();
        int correlationId = dis.readInt();
        byte[] payload = new byte[payloadLength];
        dis.readFully(payload);

        DataInputStream payloadIn = new DataInputStream(new ByteArrayInputStream(payload));
        BrokerMessage message = switch (messageType) {
            case MessageTypes.PRODUCE_REQUEST -> {
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                boolean requiresAck = payloadIn.readByte() == 0x01;
                int messageLen = payloadIn.readInt();
                byte[] messageBytes = new byte[messageLen];
                payloadIn.readFully(messageBytes);
                yield new ProduceRequest(topic, partition, requiresAck, messageBytes);
            }
            case MessageTypes.FETCH_REQUEST -> {
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                long offset = payloadIn.readLong();
                int maxBytes = payloadIn.readInt();
                yield new FetchRequest(topic, partition, offset, maxBytes);
            }
            case MessageTypes.OFFSET_COMMIT_REQUEST -> {
                String groupId = readString(payloadIn);
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                long offset = payloadIn.readLong();
                yield new OffsetCommitRequest(groupId, topic, partition, offset);
            }
            case MessageTypes.OFFSET_FETCH_REQUEST -> {
                String groupId = readString(payloadIn);
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                yield new OffsetFetchRequest(groupId, topic, partition);
            }
            case MessageTypes.JOIN_GROUP_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                String topic = readString(payloadIn);
                yield new JoinGroupRequest(groupId, memberId, topic);
            }
            case MessageTypes.HEARTBEAT_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                yield new HeartbeatRequest(groupId, memberId);
            }
            case MessageTypes.LEAVE_GROUP_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                yield new LeaveGroupRequest(groupId, memberId);
            }
            case MessageTypes.TOPIC_CREATE_REQUEST -> {
                String topic = readString(payloadIn);
                int partitions = payloadIn.readInt();
                yield new TopicCreateRequest(topic, partitions);
            }
            default -> throw new IOException("Unknown request message type: " + messageType);
        };
        return new DecodedRequest(correlationId, message);
    }

    public DecodedResponse decodeResponse(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        int payloadLength = dis.readInt();
        short messageType = dis.readShort();
        int correlationId = dis.readInt();
        byte[] payload = new byte[payloadLength];
        dis.readFully(payload);

        DataInputStream payloadIn = new DataInputStream(new ByteArrayInputStream(payload));
        BrokerResponse response = switch (messageType) {
            case MessageTypes.PRODUCE_RESPONSE -> {
                long offset = payloadIn.readLong();
                String errorMessage = readNullableString(payloadIn);
                yield new ProduceResponse(offset, errorMessage);
            }
            case MessageTypes.FETCH_RESPONSE -> {
                long offset = payloadIn.readLong();
                String errorMessage = readNullableString(payloadIn);
                byte[] fetchPayload;
                if (errorMessage == null) {
                    int len = payloadIn.readInt();
                    fetchPayload = new byte[len];
                    payloadIn.readFully(fetchPayload);
                } else {
                    fetchPayload = new byte[0];
                }
                yield new FetchResponse(offset, fetchPayload, errorMessage);
            }
            case MessageTypes.RATE_LIMITED_RESPONSE -> {
                long retryAfterMs = payloadIn.readLong();
                yield new RateLimitedResponse(retryAfterMs);
            }
            default -> throw new IOException("Unknown response message type: " + messageType);
        };
        return new DecodedResponse(correlationId, response);
    }

    private String readString(DataInputStream in) throws IOException {
        short length = in.readShort();
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private String readNullableString(DataInputStream in) throws IOException {
        byte present = in.readByte();
        if (present == 0x00) {
            return null;
        }
        return readString(in);
    }
}
