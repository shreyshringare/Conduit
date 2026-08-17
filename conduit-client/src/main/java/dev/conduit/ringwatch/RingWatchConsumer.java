package dev.conduit.ringwatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conduit.client.ConduitConsumer;
import dev.conduit.client.ConduitProducer;
import dev.conduit.client.ConsumerConfig;
import dev.conduit.client.OffsetReset;
import dev.conduit.client.ProducerConfig;

import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Subscribes to merchant.transactions, maintains an incremental transaction graph,
 * and runs Tarjan's SCC after each batch to detect fraud rings in real time.
 *
 * WHY one virtual thread for the consumer loop:
 * ConduitConsumer is not thread-safe on its socket (only one thread sends/receives
 * at a time). A single virtual thread that serially reads → updates graph → runs SCC
 * is the correct design. Virtual threads cost < 1KB stack each, so blocking on
 * ConduitConsumer.poll() is free — the OS thread is released to other work while
 * the poll blocks on I/O.
 *
 * WHY run SCC on every batch (not every N batches):
 * Fraud rings can form with a single completing edge. If we skip SCC runs, a ring
 * could exist for minutes before detection. The iterative SCC is O(V+E) — on a
 * bounded 24h window with typical merchant graphs (thousands of nodes, tens of
 * thousands of edges), each SCC run takes < 10ms. Running it every poll is safe.
 *
 * WHY publish to fraud.alerts.dlq on failure (not swallow):
 * If the alert serialization fails, the ring is detected but not acted upon.
 * The DLQ preserves the event for replay — ops can reprocess it when the downstream
 * system recovers. Swallowing would mean a real fraud ring goes undetected.
 *
 * WHY separate producer for alerts (not reuse consumer's connection):
 * Consumer and producer use the same TCP connection model. Using the consumer's
 * socket for publishing would interleave frames and corrupt both streams.
 * Separate connections mean separate frame sequences.
 */
public class RingWatchConsumer implements Runnable {

    private static final Logger log = Logger.getLogger(RingWatchConsumer.class.getName());

    private static final String SOURCE_TOPIC  = "merchant.transactions";
    private static final String ALERT_TOPIC   = "fraud.alerts";
    private static final String DLQ_TOPIC     = "fraud.alerts.dlq";
    private static final long   WINDOW_MS     = 24L * 60 * 60 * 1000; // 24 hours
    private static final long   POLL_TIMEOUT  = 1000L;

    private final String brokerHost;
    private final int    brokerPort;
    private final ObjectMapper mapper = new ObjectMapper();
    private volatile boolean running = true;

    public RingWatchConsumer(String brokerHost, int brokerPort) {
        this.brokerHost = brokerHost;
        this.brokerPort = brokerPort;
    }

    public void stop() { running = false; }

    @Override
    public void run() {
        IncrementalGraph graph = new IncrementalGraph(WINDOW_MS);
        SlidingWindowSCC scc   = new SlidingWindowSCC(graph);

        try (
            var consumer = new ConduitConsumer(new ConsumerConfig(
                brokerHost, brokerPort, SOURCE_TOPIC, "ringwatch-group",
                OffsetReset.EARLIEST, POLL_TIMEOUT));
            var producer = new ConduitProducer(ProducerConfig.defaults(brokerHost, brokerPort))
        ) {
            while (running) {
                var records = consumer.poll();

                for (var record : records) {
                    try {
                        // Each record payload is a TransactionRequest JSON:
                        // {"merchantId":"m1","deviceId":"d1","amount":75000,...}
                        @SuppressWarnings("unchecked")
                        Map<String, Object> txn = mapper.readValue(record.payload(), Map.class);
                        String merchantId = (String) txn.get("merchantId");
                        String deviceId   = (String) txn.get("deviceId");
                        double amount     = ((Number) txn.getOrDefault("amount", 0)).doubleValue();

                        // Edge: device → merchant (devices transacting with merchants form cycles)
                        if (merchantId != null && deviceId != null) {
                            graph.addEdge(deviceId, merchantId, amount);
                        }
                    } catch (Exception e) {
                        // Malformed message — log, do not crash the consumer loop.
                        // A crash here would halt all ring detection. Log and continue.
                        log.warning("RingWatch: failed to parse transaction at offset "
                            + record.offset() + ": " + e.getMessage());
                    }
                }

                if (!records.isEmpty()) {
                    // Run SCC after every non-empty batch — O(V+E) on bounded window
                    List<FraudRing> rings = scc.findRings();
                    for (FraudRing ring : rings) {
                        publishAlert(ring, producer);
                    }
                }
            }
        } catch (Exception e) {
            log.severe("RingWatchConsumer crashed: " + e.getMessage());
            // Do not re-throw — the virtual thread terminates cleanly.
            // Ops monitoring should alert on the absence of heartbeat messages from this consumer.
        }
    }

    private void publishAlert(FraudRing ring, ConduitProducer producer) {
        try {
            var event = new FraudRingDetectedEvent(ring, ring.size(), ring.totalFlow(),
                ring.detectedAtMs());
            byte[] payload = mapper.writeValueAsBytes(event);
            producer.send(ALERT_TOPIC, 0, payload);
            log.info("FraudRing detected: " + ring.members() + " totalFlow=" + ring.totalFlow());
        } catch (Exception e) {
            log.warning("Failed to publish fraud alert — routing to DLQ: " + e.getMessage());
            try {
                byte[] dlq = mapper.writeValueAsBytes(Map.of(
                    "ring", ring.members(),
                    "error", e.getMessage(),
                    "timestamp", System.currentTimeMillis()
                ));
                producer.send(DLQ_TOPIC, 0, dlq);
            } catch (Exception dlqEx) {
                log.severe("DLQ publish also failed: " + dlqEx.getMessage());
            }
        }
    }
}
