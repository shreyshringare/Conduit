package dev.conduit.client;

import dev.conduit.protocol.*;

import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * WHY background virtual-thread flusher (not synchronous send):
 * Returning a CompletableFuture<Long> lets callers pipeline many sends without
 * waiting for each TCP round-trip. A flusher virtual thread accumulates messages
 * for up to lingerMs (or batchSizeBytes), then sends them in a tight loop — far
 * fewer syscalls than one-send-per-call. Virtual threads (Java 21) are cheap
 * enough (~1 KB stack) that a dedicated flusher per connection costs nothing.
 *
 * WHY NOT pipeline requests on the same socket:
 * Conduit's protocol is request-response, not pipelined. The broker processes
 * one frame, writes one response, then reads the next. Sending requests before
 * reading their responses would cause decoder misalignment. The flusher
 * serializes send → receive → send → receive, staying protocol-correct.
 *
 * WHY retry on RateLimitedResponse (not surface to caller):
 * Rate limiting is a transient broker condition. Surfacing it to the caller
 * would push retry logic into every application that uses the SDK. The producer
 * absorbs it transparently: sleep retryAfterMs, retry, complete the future
 * only after a successful ProduceResponse.
 *
 * WHY NOT two separate AtomicLongs for socket read/write:
 * Only the flusher thread does socket I/O — no lock needed; race is impossible.
 */
public class ConduitProducer implements Closeable {

    private record PendingMessage(
        String topic, int partition, byte[] payload, CompletableFuture<Long> future
    ) {}

    private final ProducerConfig config;
    private final Socket socket;
    private final InputStream socketIn;
    private final OutputStream socketOut;
    private final FrameEncoder encoder = new FrameEncoder();
    private final FrameDecoder decoder = new FrameDecoder();
    private final AtomicInteger correlationCounter = new AtomicInteger(0);
    private final LinkedBlockingQueue<PendingMessage> queue = new LinkedBlockingQueue<>();
    private volatile boolean running = true;
    private final Thread flusher;

    public ConduitProducer(ProducerConfig config) throws IOException {
        this.config = config;
        this.socket = new Socket(config.brokerHost(), config.brokerPort());
        this.socketIn = new BufferedInputStream(socket.getInputStream());
        this.socketOut = new BufferedOutputStream(socket.getOutputStream());
        // Start the flusher — only thread that does socket I/O on this connection.
        this.flusher = Thread.ofVirtual().name("conduit-producer-flusher").start(this::flushLoop);
    }

    /**
     * Enqueues a message for async delivery. Returns a future that completes
     * with the broker-assigned offset on success, or exceptionally on failure.
     */
    public CompletableFuture<Long> send(String topic, int partition, byte[] payload) {
        if (!running) throw new IllegalStateException("Producer is closed");
        var future = new CompletableFuture<Long>();
        queue.offer(new PendingMessage(topic, partition, payload, future));
        return future;
    }

    /**
     * Convenience overload: sends to partition 0.
     */
    public CompletableFuture<Long> send(String topic, byte[] payload) {
        return send(topic, 0, payload);
    }

    private void flushLoop() {
        while (running || !queue.isEmpty()) {
            try {
                // Wait up to lingerMs for the first message.
                PendingMessage first = queue.poll(config.lingerMs(), TimeUnit.MILLISECONDS);
                if (first == null) continue;

                // Greedily drain more messages up to batchSizeBytes.
                List<PendingMessage> batch = new ArrayList<>();
                batch.add(first);
                int totalBytes = first.payload().length;

                while (totalBytes < config.batchSizeBytes()) {
                    PendingMessage next = queue.poll();
                    if (next == null) break;
                    batch.add(next);
                    totalBytes += next.payload().length;
                }

                for (PendingMessage msg : batch) {
                    sendWithRetry(msg);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void sendWithRetry(PendingMessage msg) {
        for (int attempt = 0; attempt <= config.retryPolicy().maxAttempts(); attempt++) {
            try {
                int corrId = correlationCounter.getAndIncrement();
                encoder.encodeRequest(corrId,
                    new ProduceRequest(msg.topic(), msg.partition(), true, msg.payload()),
                    socketOut);
                socketOut.flush();

                FrameDecoder.DecodedResponse resp = decoder.decodeResponse(socketIn);
                switch (resp.response()) {
                    case ProduceResponse pr -> {
                        if (pr.errorMessage() == null) {
                            msg.future().complete(pr.offset());
                        } else {
                            msg.future().completeExceptionally(new RuntimeException("Broker error: " + pr.errorMessage()));
                        }
                        return;
                    }
                    case RateLimitedResponse rlr -> {
                        if (attempt >= config.retryPolicy().maxAttempts()) {
                            msg.future().completeExceptionally(
                                new RuntimeException("Rate limit exceeded after " + attempt + " retries"));
                            return;
                        }
                        long delay = Math.max(rlr.retryAfterMs(), config.retryPolicy().delayForAttempt(attempt));
                        Thread.sleep(delay);
                        // loop continues → next attempt
                    }
                    case FetchResponse ignored ->
                        throw new IOException("Unexpected FetchResponse to ProduceRequest");
                }
            } catch (IOException | InterruptedException e) {
                msg.future().completeExceptionally(e);
                return;
            }
        }
    }

    /**
     * Signals the flusher to stop accepting new sends, waits for it to drain
     * the remaining queue (up to 10 s), then closes the socket.
     *
     * WHY no flusher.interrupt() here:
     * Interrupting a thread blocked on socket I/O throws SocketException
     * "Closed by interrupt" and closes the underlying socket mid-send, failing
     * all in-flight futures. Instead we set running=false — the flusher exits
     * naturally once it drains the queue and re-checks the loop condition.
     */
    @Override
    public void close() throws IOException {
        running = false;
        try {
            flusher.join(10_000); // wait for queue to drain
        } catch (InterruptedException ignored) {}
        if (flusher.isAlive()) {
            flusher.interrupt(); // last resort if stuck after 10 s
            try { flusher.join(1000); } catch (InterruptedException ignored) {}
        }
        socket.close();
    }
}
