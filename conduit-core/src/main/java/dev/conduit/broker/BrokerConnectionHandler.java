package dev.conduit.broker;

import dev.conduit.consumer.OffsetStore;
import dev.conduit.log.PartitionLog;
import dev.conduit.metrics.BrokerMetrics;
import dev.conduit.protocol.*;
import dev.conduit.ratelimit.ConnectionRateLimits;
import dev.conduit.topic.PartitionAssignment;
import dev.conduit.topic.TopicManager;

import java.io.*;
import java.net.Socket;

/**
 * WHY exhaustive pattern-matching switch on sealed BrokerMessage:
 * The sealed interface declares all 8 permitted subtypes at compile time.
 * A switch without 'default' is compiler-verified for exhaustiveness —
 * adding a 9th message type without updating this dispatcher is a compile
 * error, not a silent runtime miss. Zero instanceof chains are used; all
 * dispatch is via pattern variables in switch arms.
 *
 * WHY one handler Runnable per virtual thread:
 * Virtual threads (Project Loom, GA Java 21) are cheap — initial stack < 1 KB.
 * Blocking I/O on a virtual thread yields the carrier OS thread, so 10,000
 * concurrent handlers consume 10,000 virtual threads but only a handful of
 * OS threads. A Runnable per connection is the natural unit of concurrent work.
 *
 * WHY rate-limit only Produce and Fetch:
 * Control-plane messages (JoinGroup, OffsetCommit, Heartbeat) are infrequent
 * and critical for consumer liveness. Rate-limiting them could cause spurious
 * consumer group failures. Only data-plane messages (produce, fetch) consume
 * significant broker I/O and warrant per-connection throttling.
 */
public class BrokerConnectionHandler implements Runnable {

    private final Socket socket;
    private final TopicManager topicManager;
    private final OffsetStore offsetStore;
    private final PartitionAssignment partitionAssignment;
    private final ConnectionRateLimits rateLimits;
    private final FrameDecoder decoder = new FrameDecoder();
    private final FrameEncoder encoder = new FrameEncoder();

    public BrokerConnectionHandler(
        Socket socket,
        TopicManager topicManager,
        OffsetStore offsetStore,
        PartitionAssignment partitionAssignment,
        ConnectionRateLimits rateLimits
    ) {
        this.socket = socket;
        this.topicManager = topicManager;
        this.offsetStore = offsetStore;
        this.partitionAssignment = partitionAssignment;
        this.rateLimits = rateLimits;
    }

    @Override
    public void run() {
        BrokerMetrics.ACTIVE_CONNECTIONS.inc();
        try (socket;
             var in  = new BufferedInputStream(socket.getInputStream());
             var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (!socket.isClosed()) {
                FrameDecoder.DecodedRequest frame;
                try {
                    frame = decoder.decodeRequest(in);
                } catch (EOFException e) {
                    break; // Client closed the connection cleanly.
                }
                handleMessage(frame.correlationId(), frame.message(), out);
                out.flush();
            }
        } catch (IOException e) {
            // Connection reset or closed by peer — normal, not an error worth logging.
        } finally {
            BrokerMetrics.ACTIVE_CONNECTIONS.dec();
        }
    }

    private void handleMessage(int correlationId, BrokerMessage message, DataOutputStream out) throws IOException {
        // Exhaustive switch — no default clause; compiler enforces all 8 sealed subtypes.
        switch (message) {
            case ProduceRequest req -> {
                if (!rateLimits.produce().tryAcquire()) {
                    BrokerMetrics.RATE_LIMITED_REQUESTS.inc();
                    encoder.encodeResponse(correlationId, new RateLimitedResponse(1000L), out);
                    return;
                }
                handleProduce(correlationId, req, out);
            }
            case FetchRequest req -> {
                if (!rateLimits.fetch().tryAcquire()) {
                    BrokerMetrics.RATE_LIMITED_REQUESTS.inc();
                    encoder.encodeResponse(correlationId, new RateLimitedResponse(1000L), out);
                    return;
                }
                handleFetch(correlationId, req, out);
            }
            case OffsetCommitRequest req -> handleOffsetCommit(correlationId, req, out);
            case OffsetFetchRequest req  -> handleOffsetFetch(correlationId, req, out);
            case JoinGroupRequest req    -> handleJoinGroup(correlationId, req, out);
            case HeartbeatRequest req    -> handleHeartbeat(correlationId, out);
            case LeaveGroupRequest req   -> handleLeaveGroup(correlationId, req, out);
            case TopicCreateRequest req  -> handleTopicCreate(correlationId, req, out);
        }
    }

    // -------------------------------------------------------------------------
    // Data-plane handlers
    // -------------------------------------------------------------------------

    private void handleProduce(int correlationId, ProduceRequest req, DataOutputStream out) throws IOException {
        try {
            PartitionLog log = topicManager.getOrCreate(req.topic(), req.partition());
            long offset = log.append(req.payload());
            BrokerMetrics.MESSAGES_PRODUCED.inc();
            encoder.encodeResponse(correlationId, new ProduceResponse(offset, null), out);
        } catch (Exception e) {
            encoder.encodeResponse(correlationId, new ProduceResponse(-1L, e.getMessage()), out);
        }
    }

    private void handleFetch(int correlationId, FetchRequest req, DataOutputStream out) throws IOException {
        try {
            PartitionLog log = topicManager.getPartitionLog(req.topic(), req.partition());
            if (log == null) {
                encoder.encodeResponse(correlationId,
                    new FetchResponse(-1L, null, "Topic/partition not found: " + req.topic() + "-" + req.partition()), out);
                return;
            }
            byte[] payload = log.readAt(req.offset());
            BrokerMetrics.MESSAGES_FETCHED.inc();
            encoder.encodeResponse(correlationId, new FetchResponse(req.offset(), payload, null), out);
        } catch (Exception e) {
            encoder.encodeResponse(correlationId, new FetchResponse(-1L, null, e.getMessage()), out);
        }
    }

    // -------------------------------------------------------------------------
    // Control-plane handlers
    // -------------------------------------------------------------------------

    private void handleOffsetCommit(int correlationId, OffsetCommitRequest req, DataOutputStream out) throws IOException {
        try {
            offsetStore.put(req.groupId(), req.topic(), req.partition(), req.offset());
            encoder.encodeResponse(correlationId, new ProduceResponse(req.offset(), null), out);
        } catch (Exception e) {
            encoder.encodeResponse(correlationId, new ProduceResponse(-1L, e.getMessage()), out);
        }
    }

    private void handleOffsetFetch(int correlationId, OffsetFetchRequest req, DataOutputStream out) throws IOException {
        try {
            long offset = offsetStore.get(req.groupId(), req.topic(), req.partition());
            encoder.encodeResponse(correlationId, new FetchResponse(offset, new byte[0], null), out);
        } catch (Exception e) {
            encoder.encodeResponse(correlationId, new FetchResponse(-1L, null, e.getMessage()), out);
        }
    }

    private void handleJoinGroup(int correlationId, JoinGroupRequest req, DataOutputStream out) throws IOException {
        partitionAssignment.addMember(req.groupId());
        encoder.encodeResponse(correlationId, new ProduceResponse(0L, null), out);
    }

    private void handleHeartbeat(int correlationId, DataOutputStream out) throws IOException {
        encoder.encodeResponse(correlationId, new ProduceResponse(0L, null), out);
    }

    private void handleLeaveGroup(int correlationId, LeaveGroupRequest req, DataOutputStream out) throws IOException {
        partitionAssignment.removeMember(req.groupId(), req.memberId());
        encoder.encodeResponse(correlationId, new ProduceResponse(0L, null), out);
    }

    private void handleTopicCreate(int correlationId, TopicCreateRequest req, DataOutputStream out) throws IOException {
        try {
            topicManager.createTopic(req.topic(), req.partitions());
            encoder.encodeResponse(correlationId, new ProduceResponse(0L, null), out);
        } catch (Exception e) {
            encoder.encodeResponse(correlationId, new ProduceResponse(-1L, e.getMessage()), out);
        }
    }
}
