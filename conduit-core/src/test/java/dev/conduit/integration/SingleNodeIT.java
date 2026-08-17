package dev.conduit.integration;

import dev.conduit.broker.Broker;
import dev.conduit.broker.BrokerConfig;
import dev.conduit.protocol.*;
import dev.conduit.ratelimit.RateLimitConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for a single-node Conduit broker.
 * Uses port 19092 to avoid conflicts with any running broker on the default 9092.
 */
class SingleNodeIT {

    private static final int PORT = 19092;

    private Broker broker;
    private Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("conduit-it-");
        var config = new BrokerConfig(
            "test-node", PORT, 18080,
            tempDir.toString(),
            64 * 1024 * 1024,
            new RateLimitConfig(3, 10) // capacity=3, rate=10 tokens/sec
        );
        broker = new Broker(config);

        // Start broker in a background virtual thread; start() blocks in accept loop.
        Thread.ofVirtual().name("test-broker").start(() -> {
            try {
                broker.start();
            } catch (Exception e) {
                // ClosedChannelException on stop() is normal — swallow it.
            }
        });

        // Wait for the broker to be listening (up to 3 seconds).
        waitForPort(PORT, 3000);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (broker != null) broker.stop();
        deleteDir(tempDir);
    }

    // -------------------------------------------------------------------------
    // Gate test 1: produce then fetch round-trip
    // -------------------------------------------------------------------------

    @Test
    void produceThenFetch() throws Exception {
        try (var socket = new Socket("localhost", PORT)) {
            var encoder = new FrameEncoder();
            var decoder = new FrameDecoder();
            var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            var in  = new BufferedInputStream(socket.getInputStream());

            // --- Produce "hello" to topic "test", partition 0 ---
            encoder.encodeRequest(
                1,
                new ProduceRequest("test", 0, true, "hello".getBytes(StandardCharsets.UTF_8)),
                out
            );
            out.flush();

            var produceResp = decoder.decodeResponse(in);
            assertThat(produceResp.correlationId()).isEqualTo(1);
            assertThat(produceResp.response()).isInstanceOf(ProduceResponse.class);

            var produce = (ProduceResponse) produceResp.response();
            assertThat(produce.offset()).isEqualTo(0L);
            assertThat(produce.errorMessage()).isNull();

            // --- Fetch offset 0 from topic "test", partition 0 ---
            encoder.encodeRequest(
                2,
                new FetchRequest("test", 0, 0L, 65536),
                out
            );
            out.flush();

            var fetchResp = decoder.decodeResponse(in);
            assertThat(fetchResp.correlationId()).isEqualTo(2);
            assertThat(fetchResp.response()).isInstanceOf(FetchResponse.class);

            var fetch = (FetchResponse) fetchResp.response();
            assertThat(fetch.offset()).isEqualTo(0L);
            assertThat(fetch.errorMessage()).isNull();
            assertThat(new String(fetch.payload(), StandardCharsets.UTF_8)).isEqualTo("hello");
        }
    }

    // -------------------------------------------------------------------------
    // Gate test 2: rate limiting — capacity=3 means at least 7 of 10 rejected
    // -------------------------------------------------------------------------

    @Test
    void rateLimiting() throws Exception {
        // Each new connection gets a fresh ConnectionRateLimits with capacity=3.
        try (var socket = new Socket("localhost", PORT)) {
            var encoder = new FrameEncoder();
            var decoder = new FrameDecoder();
            var out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            var in  = new BufferedInputStream(socket.getInputStream());

            int rateLimitedCount = 0;
            for (int i = 0; i < 10; i++) {
                encoder.encodeRequest(
                    i + 1,
                    new ProduceRequest("rate-test", 0, false, ("msg-" + i).getBytes(StandardCharsets.UTF_8)),
                    out
                );
                out.flush();

                var resp = decoder.decodeResponse(in);
                if (resp.response() instanceof RateLimitedResponse) {
                    rateLimitedCount++;
                }
            }

            // With capacity=3 and rapid requests, at least 7 out of 10 must be rate-limited.
            assertThat(rateLimitedCount)
                .as("Expected at least 7 rate-limited responses from a capacity=3 bucket")
                .isGreaterThanOrEqualTo(7);
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private void waitForPort(int port, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try (var s = new Socket("localhost", port)) {
                return; // connected — broker is ready
            } catch (IOException e) {
                Thread.sleep(50);
            }
        }
        throw new RuntimeException("Broker did not start on port " + port + " within " + timeoutMs + "ms");
    }

    private void deleteDir(Path dir) {
        try {
            if (dir == null || !Files.exists(dir)) return;
            Files.walk(dir)
                .sorted(Comparator.reverseOrder())
                .map(Path::toFile)
                .forEach(File::delete);
        } catch (IOException ignored) {}
    }
}
