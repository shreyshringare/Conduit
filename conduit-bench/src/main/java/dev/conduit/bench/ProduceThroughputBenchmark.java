package dev.conduit.bench;

import dev.conduit.broker.Broker;
import dev.conduit.broker.BrokerConfig;
import dev.conduit.protocol.*;
import dev.conduit.ratelimit.RateLimitConfig;
import org.openjdk.jmh.annotations.*;

import java.io.*;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * WHY Throughput mode:
 * We care about how many messages the broker can accept per second across
 * concurrent producers — the primary SLA metric for a message broker.
 * Mode.Throughput measures operations/second; paired with @Threads this
 * shows the aggregate throughput achievable across N concurrent producers.
 *
 * WHY two separate @State scopes (Benchmark vs Thread):
 * The broker is expensive to start (RocksDB init, port bind) and must be
 * shared. Each producer connection must be independent — sharing one socket
 * across threads requires synchronization that would serialize sends,
 * defeating the point of multi-thread benchmarking. Scope.Benchmark gives
 * one shared broker; Scope.Thread gives each JMH thread its own socket.
 *
 * WHY raw binary protocol (not ConduitProducer SDK):
 * ConduitProducer adds a batching flusher thread and a queue. Benchmarking
 * through the SDK measures queuing overhead, not broker throughput. The raw
 * protocol path isolates the variable we care about: broker write path.
 *
 * WHY @Fork jvmArgs --enable-preview:
 * Broker uses StructuredTaskScope (preview in Java 21). Classes compiled
 * with --enable-preview require --enable-preview at runtime too.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgs = {"--enable-preview"})
public class ProduceThroughputBenchmark {

    private static final int BENCH_PORT = 29092;

    // -------------------------------------------------------------------------
    // Shared broker — started once, shared across all benchmark threads
    // -------------------------------------------------------------------------

    @State(Scope.Benchmark)
    public static class BrokerState {
        Broker broker;
        Path tempDir;

        @Setup(Level.Trial)
        public void start() throws Exception {
            tempDir = Files.createTempDirectory("conduit-bench-produce-");
            var config = new BrokerConfig(
                "bench-node", BENCH_PORT, 0, tempDir.toString(),
                512 * 1024 * 1024, // 512 MiB segment — avoid mid-bench segment rolls
                new RateLimitConfig(1_000_000, 1_000_000) // no throttling in bench
            );
            broker = new Broker(config);
            Thread.ofVirtual().name("bench-broker").start(() -> {
                try { broker.start(); } catch (Exception ignored) {}
            });
            // Wait for bind before threads start connecting.
            waitForBind(BENCH_PORT, 5000);
        }

        @TearDown(Level.Trial)
        public void stop() throws Exception {
            broker.stop();
            deleteDir(tempDir);
        }
    }

    // -------------------------------------------------------------------------
    // Per-thread connection — each JMH thread gets its own socket
    // -------------------------------------------------------------------------

    @State(Scope.Thread)
    public static class ConnectionState {
        Socket socket;
        InputStream in;
        OutputStream out;
        FrameEncoder encoder;
        FrameDecoder decoder;
        int corrId = 0;

        final byte[] payload100B = new byte[100];
        final byte[] payload1KB  = new byte[1024];

        // Per-thread unique topics avoid all threads racing on the same SegmentFile.
        // Each JMH thread writes to its own partition — no shared FileChannel contention.
        String topic100B;
        String topic1KB;

        @Setup(Level.Trial)
        public void connect(BrokerState broker) throws Exception {
            Arrays.fill(payload100B, (byte) 'A');
            Arrays.fill(payload1KB,  (byte) 'B');
            String uid = UUID.randomUUID().toString().substring(0, 8);
            topic100B = "bench-100b-" + uid;
            topic1KB  = "bench-1k-"  + uid;
            socket  = new Socket("localhost", BENCH_PORT);
            in      = new BufferedInputStream(socket.getInputStream());
            out     = new BufferedOutputStream(socket.getOutputStream());
            encoder = new FrameEncoder();
            decoder = new FrameDecoder();
        }

        @TearDown(Level.Trial)
        public void disconnect() throws IOException {
            socket.close();
        }
    }

    // -------------------------------------------------------------------------
    // Benchmarks
    // -------------------------------------------------------------------------

    /**
     * End-to-end produce throughput for 100-byte messages.
     * Each call: encode request → TCP send → broker appends to MappedByteBuffer → TCP response → decode.
     */
    @Benchmark
    @Threads(16)
    public long produce100B(BrokerState broker, ConnectionState conn) throws Exception {
        int id = conn.corrId++;
        conn.encoder.encodeRequest(id,
            new ProduceRequest(conn.topic100B, 0, false, conn.payload100B), conn.out);
        conn.out.flush();
        var resp = conn.decoder.decodeResponse(conn.in);
        return ((ProduceResponse) resp.response()).offset();
    }

    /**
     * End-to-end produce throughput for 1 KiB messages.
     * Larger payload stresses the MappedByteBuffer write path more.
     */
    @Benchmark
    @Threads(16)
    public long produce1KB(BrokerState broker, ConnectionState conn) throws Exception {
        int id = conn.corrId++;
        conn.encoder.encodeRequest(id,
            new ProduceRequest(conn.topic1KB, 0, false, conn.payload1KB), conn.out);
        conn.out.flush();
        var resp = conn.decoder.decodeResponse(conn.in);
        return ((ProduceResponse) resp.response()).offset();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static void waitForBind(int port, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try (var s = new Socket("localhost", port)) { return; }
            catch (IOException ignored) { Thread.sleep(50); }
        }
        throw new RuntimeException("Broker did not bind on port " + port + " within " + timeoutMs + " ms");
    }

    private static void deleteDir(Path dir) {
        if (dir == null) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> { try { Files.delete(p); } catch (IOException ignored) {} });
        } catch (IOException ignored) {}
    }
}
