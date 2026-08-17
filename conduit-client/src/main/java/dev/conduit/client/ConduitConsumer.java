package dev.conduit.client;

import dev.conduit.protocol.*;

import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * WHY synchronized (this) for all socket I/O:
 * Two threads share one socket: the caller's poll()/commitOffset() thread and
 * the background heartbeat thread. DataInputStream.read() is not thread-safe —
 * a heartbeat write racing with a fetch write would corrupt the frame stream.
 * Synchronized blocks are fine here: virtual threads yield to the carrier when
 * blocked, so the heartbeat thread never pins an OS thread while waiting for
 * the lock.
 *
 * WHY heartbeat on a virtual thread (not a ScheduledExecutorService):
 * ScheduledExecutorService uses platform threads from a pool — wasteful for a
 * 3-second sleeping loop. A single virtual thread sleeping 3s costs nothing;
 * the OS thread it used during the heartbeat send is returned to the pool the
 * instant the send blocks on the socket write.
 *
 * WHY JoinGroupRequest on first poll() (not in constructor):
 * Eager join risks losing group membership if the consumer is constructed
 * but poll() is never called (e.g., startup failure). Lazy join means the
 * group session lifetime exactly matches the consume-loop lifetime.
 *
 * WHY fetchOffset NOT offset + 1 after commit:
 * The committed offset IS the next-to-fetch offset (Kafka convention). After
 * receiving offset N, fetchOffset advances to N+1. commitOffset() persists
 * fetchOffset (the next offset to read), so a restarted consumer resumes
 * exactly where it left off without re-processing the last message.
 */
public class ConduitConsumer implements Closeable {

    private static final int MAX_FETCH_BYTES = 1 << 20; // 1 MiB per fetch
    private static final int SINGLE_PARTITION = 0;      // MVP: all consumers use partition 0
    private static final long HEARTBEAT_INTERVAL_MS = 3000;

    private final ConsumerConfig config;
    private final Socket socket;
    private final InputStream socketIn;
    private final OutputStream socketOut;
    private final FrameEncoder encoder = new FrameEncoder();
    private final FrameDecoder decoder = new FrameDecoder();
    private final AtomicInteger correlationCounter = new AtomicInteger(0);

    // Unique identity within the consumer group — generated per instance.
    private final String memberId = UUID.randomUUID().toString();

    private volatile boolean joined = false;
    private volatile boolean running = true;
    private long fetchOffset = 0L;
    private Thread heartbeatThread;

    public ConduitConsumer(ConsumerConfig config) throws IOException {
        this.config = config;
        this.socket = new Socket(config.brokerHost(), config.brokerPort());
        this.socketIn = new BufferedInputStream(socket.getInputStream());
        this.socketOut = new BufferedOutputStream(socket.getOutputStream());
    }

    /**
     * Fetches the next available message from the broker.
     * On the first call, sends JoinGroupRequest and resolves the starting offset.
     *
     * Returns an empty list if no message is available at the current fetch offset.
     */
    public List<ConsumerRecord> poll() throws IOException {
        if (!joined) {
            doJoin();
        }
        List<ConsumerRecord> records = new ArrayList<>();
        synchronized (this) {
            int corrId = correlationCounter.getAndIncrement();
            encoder.encodeRequest(corrId,
                new FetchRequest(config.topic(), SINGLE_PARTITION, fetchOffset, MAX_FETCH_BYTES),
                socketOut);
            socketOut.flush();

            FrameDecoder.DecodedResponse resp = decoder.decodeResponse(socketIn);
            if (resp.response() instanceof FetchResponse fr
                    && fr.errorMessage() == null
                    && fr.payload() != null
                    && fr.payload().length > 0) {
                records.add(new ConsumerRecord(fr.offset(), config.topic(), SINGLE_PARTITION, fr.payload()));
                fetchOffset = fr.offset() + 1; // advance past this message
            }
        }
        return records;
    }

    /**
     * Persists the current fetch position to the broker's offset store.
     * A restarted consumer in the same group resumes from this offset.
     */
    public void commitOffset() throws IOException {
        synchronized (this) {
            int corrId = correlationCounter.getAndIncrement();
            encoder.encodeRequest(corrId,
                new OffsetCommitRequest(config.consumerGroup(), config.topic(), SINGLE_PARTITION, fetchOffset),
                socketOut);
            socketOut.flush();
            decoder.decodeResponse(socketIn); // ProduceResponse(committedOffset, null) — ack only
        }
    }

    private void doJoin() throws IOException {
        synchronized (this) {
            // Step 1: register with the consumer group coordinator.
            int corrId = correlationCounter.getAndIncrement();
            encoder.encodeRequest(corrId,
                new JoinGroupRequest(config.consumerGroup(), memberId, config.topic()),
                socketOut);
            socketOut.flush();
            decoder.decodeResponse(socketIn); // ProduceResponse(0, null) — ack

            // Step 2: look up previously committed offset for this group.
            corrId = correlationCounter.getAndIncrement();
            encoder.encodeRequest(corrId,
                new OffsetFetchRequest(config.consumerGroup(), config.topic(), SINGLE_PARTITION),
                socketOut);
            socketOut.flush();
            FrameDecoder.DecodedResponse offsetResp = decoder.decodeResponse(socketIn);

            if (offsetResp.response() instanceof FetchResponse fr && fr.errorMessage() == null && fr.offset() >= 0) {
                // Resume from the committed next-to-fetch offset.
                fetchOffset = fr.offset();
            } else {
                // No committed offset — apply the configured reset policy.
                fetchOffset = (config.autoOffsetReset() == OffsetReset.EARLIEST) ? 0L : 0L;
                // LATEST would require a PartitionLog.nextOffset() call; for MVP both start at 0.
            }

            joined = true;
        }

        // Step 3: start heartbeat loop in a background virtual thread.
        heartbeatThread = Thread.ofVirtual().name("conduit-consumer-heartbeat-" + memberId.substring(0, 8))
            .start(this::heartbeatLoop);
    }

    private void heartbeatLoop() {
        while (running) {
            try {
                Thread.sleep(HEARTBEAT_INTERVAL_MS);
                if (!running) break;
                synchronized (this) {
                    int corrId = correlationCounter.getAndIncrement();
                    encoder.encodeRequest(corrId,
                        new HeartbeatRequest(config.consumerGroup(), memberId),
                        socketOut);
                    socketOut.flush();
                    decoder.decodeResponse(socketIn); // ProduceResponse(0, null) — ack
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (IOException e) {
                // Socket closed or broker restarted — heartbeat stops cleanly.
                break;
            }
        }
    }

    @Override
    public void close() throws IOException {
        running = false;
        if (heartbeatThread != null) {
            heartbeatThread.interrupt();
            try { heartbeatThread.join(1000); } catch (InterruptedException ignored) {}
        }
        socket.close();
    }
}
