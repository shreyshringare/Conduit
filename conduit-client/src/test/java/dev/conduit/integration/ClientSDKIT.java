package dev.conduit.integration;

import dev.conduit.broker.Broker;
import dev.conduit.broker.BrokerConfig;
import dev.conduit.client.*;
import dev.conduit.ratelimit.RateLimitConfig;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.*;

/**
 * Gate test for Phase C6: Client SDK end-to-end.
 *
 * Uses port 19093 to avoid conflicts with SingleNodeIT (19092).
 * Files.createTempDirectory() creates the logDir atomically —
 * same approach as SingleNodeIT so RocksDB always finds its parent directory.
 */
class ClientSDKIT {

    private static final int PORT = 19093;
    private static final String HOST = "localhost";

    private Broker broker;
    private Path tempDir;
    private Thread brokerThread;

    @BeforeEach
    void startBroker() throws Exception {
        tempDir = Files.createTempDirectory("conduit-sdk-it-");
        BrokerConfig config = new BrokerConfig(
            "sdk-test-broker",
            PORT,
            0,                       // metricsPort=0: no Prometheus server in tests
            tempDir.toString(),
            64 * 1024 * 1024,        // 64 MiB max segment
            new RateLimitConfig(1000, 500)
        );
        broker = new Broker(config);
        brokerThread = Thread.ofVirtual().name("sdk-test-broker").start(() -> {
            try { broker.start(); } catch (Exception ignored) {}
        });
        waitForPort(PORT);
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (broker != null) broker.stop();
        if (brokerThread != null) brokerThread.join(2000);
        deleteDir(tempDir);
    }

    // =========================================================================
    // Gate test 1: produce 100 → consume 100, in order, offsets 0–99
    // =========================================================================

    @Test
    void produceThenConsumeAllMessages() throws Exception {
        ProducerConfig producerCfg = ProducerConfig.defaults(HOST, PORT);
        ConsumerConfig consumerCfg = new ConsumerConfig(
            HOST, PORT, "sdk-test", "sdk-group", OffsetReset.EARLIEST, 1000L
        );

        // --- Produce 100 messages ---
        List<CompletableFuture<Long>> futures = new ArrayList<>();
        try (ConduitProducer producer = new ConduitProducer(producerCfg)) {
            for (int i = 0; i < 100; i++) {
                String msg = "message-" + i;
                futures.add(producer.send("sdk-test", msg.getBytes(StandardCharsets.UTF_8)));
            }
        } // close() flushes remaining messages and joins the flusher thread

        // All 100 futures must complete without error.
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

        // Verify broker-assigned offsets are sequential 0–99.
        for (int i = 0; i < 100; i++) {
            assertThat(futures.get(i).get()).as("offset for message-%d", i).isEqualTo(i);
        }

        // --- Consume 100 messages ---
        List<ConsumerRecord> received = new ArrayList<>();
        try (ConduitConsumer consumer = new ConduitConsumer(consumerCfg)) {
            long deadline = System.currentTimeMillis() + 10_000;
            while (received.size() < 100 && System.currentTimeMillis() < deadline) {
                List<ConsumerRecord> batch = consumer.poll();
                received.addAll(batch);
                if (batch.isEmpty()) Thread.sleep(10);
            }
            consumer.commitOffset();
        }

        assertThat(received).hasSize(100);
        for (int i = 0; i < 100; i++) {
            ConsumerRecord rec = received.get(i);
            assertThat(rec.offset()).as("offset at index %d", i).isEqualTo(i);
            assertThat(new String(rec.payload(), StandardCharsets.UTF_8))
                .as("payload at index %d", i).isEqualTo("message-" + i);
        }
    }

    // =========================================================================
    // Gate test 2: second consumer in same group resumes from committed offset
    // =========================================================================

    @Test
    void secondConsumerResumesFromCommittedOffset() throws Exception {
        ProducerConfig producerCfg = ProducerConfig.defaults(HOST, PORT);
        ConsumerConfig groupCfg = new ConsumerConfig(
            HOST, PORT, "sdk-resume-topic", "resume-group", OffsetReset.EARLIEST, 1000L
        );

        // Produce 10 messages.
        try (ConduitProducer producer = new ConduitProducer(producerCfg)) {
            List<CompletableFuture<Long>> futs = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                futs.add(producer.send("sdk-resume-topic", ("msg-" + i).getBytes(StandardCharsets.UTF_8)));
            }
            CompletableFuture.allOf(futs.toArray(new CompletableFuture[0])).get();
        }

        // First consumer: read all 10 and commit offset 10 (next-to-fetch).
        try (ConduitConsumer consumer = new ConduitConsumer(groupCfg)) {
            int count = 0;
            long deadline = System.currentTimeMillis() + 5000;
            while (count < 10 && System.currentTimeMillis() < deadline) {
                count += consumer.poll().size();
                if (count < 10) Thread.sleep(10);
            }
            assertThat(count).isEqualTo(10);
            consumer.commitOffset(); // committed offset = 10 (the next offset to fetch)
        }

        // Second consumer in same group must start at offset 10 → no messages available.
        try (ConduitConsumer consumer2 = new ConduitConsumer(groupCfg)) {
            List<ConsumerRecord> batch = consumer2.poll(); // triggers join + offset fetch
            // All messages at offsets 0–9 are behind the committed offset 10 → empty poll.
            assertThat(batch).isEmpty();
        }
    }

    // =========================================================================
    // Gate test 3: commitOffset succeeds (no exception thrown)
    // =========================================================================

    @Test
    void commitOffsetSucceeds() throws Exception {
        ProducerConfig producerCfg = ProducerConfig.defaults(HOST, PORT);
        ConsumerConfig consumerCfg = new ConsumerConfig(
            HOST, PORT, "commit-test", "commit-group", OffsetReset.EARLIEST, 1000L
        );

        try (ConduitProducer producer = new ConduitProducer(producerCfg)) {
            producer.send("commit-test", "hello".getBytes(StandardCharsets.UTF_8)).get();
        }

        try (ConduitConsumer consumer = new ConduitConsumer(consumerCfg)) {
            long deadline = System.currentTimeMillis() + 5000;
            while (consumer.poll().isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            assertThatNoException().isThrownBy(consumer::commitOffset);
        }
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private static void waitForPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            try (var s = new Socket()) {
                s.connect(new InetSocketAddress(HOST, port), 100);
                return;
            } catch (IOException ignored) {
                Thread.sleep(50);
            }
        }
        throw new RuntimeException("Broker on port " + port + " did not start within 5 seconds");
    }

    private static void deleteDir(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.delete(p); } catch (IOException ignored) {}
            });
        }
    }
}
