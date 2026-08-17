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
import java.util.concurrent.TimeUnit;

/**
 * WHY SampleTime mode (not AverageTime):
 * SampleTime captures the full latency distribution — p50, p95, p99, p999 —
 * rather than just the mean. p999 is the SLA-gating metric for MerchantRisk
 * (< 200ms), and for a broker, tail latency is more operationally relevant
 * than average. AverageTime would hide GC or scheduling outliers.
 *
 * WHY always fetch offset 0 (not sequential):
 * Sequential reads would exhaust the preloaded messages in seconds. Re-fetching
 * offset 0 repeatedly exercises the index lookup, segment read, and response
 * encoding path — the same code path sequential reads use — while keeping the
 * benchmark runnable indefinitely. The SparseOffsetIndex floor-lookup for
 * offset 0 is constant-time regardless of log size.
 *
 * WHY 10 000 preload messages:
 * Enough to warm the OS page cache for the first segment. Fetches after
 * warmup iterations should consistently hit the cache, isolating I/O latency
 * from OS-level cold-start variance.
 */
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgs = {"--enable-preview"})
public class FetchLatencyBenchmark {

    private static final int FETCH_BENCH_PORT  = 29093;
    private static final int PRELOAD_MESSAGES  = 10_000;
    private static final byte[] PRELOAD_PAYLOAD;

    static {
        PRELOAD_PAYLOAD = new byte[256];
        Arrays.fill(PRELOAD_PAYLOAD, (byte) 'F');
    }

    // -------------------------------------------------------------------------
    // Shared broker + pre-loaded data
    // -------------------------------------------------------------------------

    @State(Scope.Benchmark)
    public static class BrokerState {
        Broker broker;
        Path tempDir;

        @Setup(Level.Trial)
        public void start() throws Exception {
            tempDir = Files.createTempDirectory("conduit-bench-fetch-");
            var config = new BrokerConfig(
                "bench-fetch-node", FETCH_BENCH_PORT, 0, tempDir.toString(),
                512 * 1024 * 1024,
                new RateLimitConfig(1_000_000, 1_000_000)
            );
            broker = new Broker(config);
            Thread.ofVirtual().name("bench-fetch-broker").start(() -> {
                try { broker.start(); } catch (Exception ignored) {}
            });
            waitForBind(FETCH_BENCH_PORT, 5000);
            preload();
        }

        /** Write 10 000 messages so offset 0 always has data during measurement. */
        private void preload() throws Exception {
            try (var socket = new Socket("localhost", FETCH_BENCH_PORT);
                 var out = new BufferedOutputStream(socket.getOutputStream());
                 var in  = new BufferedInputStream(socket.getInputStream())) {
                var encoder = new FrameEncoder();
                var decoder = new FrameDecoder();
                for (int i = 0; i < PRELOAD_MESSAGES; i++) {
                    encoder.encodeRequest(i,
                        new ProduceRequest("fetch-bench", 0, false, PRELOAD_PAYLOAD), out);
                    out.flush();
                    decoder.decodeResponse(in); // drain ack
                }
            }
        }

        @TearDown(Level.Trial)
        public void stop() throws Exception {
            broker.stop();
            deleteDir(tempDir);
        }
    }

    // -------------------------------------------------------------------------
    // Per-thread connection
    // -------------------------------------------------------------------------

    @State(Scope.Thread)
    public static class ConnectionState {
        Socket socket;
        InputStream in;
        OutputStream out;
        FrameEncoder encoder;
        FrameDecoder decoder;
        int corrId = 0;

        @Setup(Level.Trial)
        public void connect(BrokerState broker) throws Exception {
            socket  = new Socket("localhost", FETCH_BENCH_PORT);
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
    // Benchmark
    // -------------------------------------------------------------------------

    /**
     * Fetch latency: full round-trip of one FetchRequest at offset 0.
     * Path: FrameEncoder → TCP → PartitionLog.readAt() via SparseOffsetIndex
     *       → MappedByteBuffer read → FrameEncoder → TCP → FrameDecoder.
     */
    @Benchmark
    @Threads(4)
    public byte[] fetchOffset0(BrokerState broker, ConnectionState conn) throws Exception {
        int id = conn.corrId++;
        conn.encoder.encodeRequest(id,
            new FetchRequest("fetch-bench", 0, 0L, 65536), conn.out);
        conn.out.flush();
        var resp = conn.decoder.decodeResponse(conn.in);
        if (resp.response() instanceof FetchResponse fr) {
            return fr.payload();
        }
        return null;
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
