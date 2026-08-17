package dev.conduit.merchantrisk.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conduit.client.ConduitProducer;
import dev.conduit.client.ProducerConfig;
import dev.conduit.merchantrisk.api.RiskDecision;

import java.io.IOException;
import java.util.logging.Logger;

/**
 * WHY async fire-and-forget publish (virtual thread per event):
 * The rule engine's evaluate() SLA is p999 < 200ms. Waiting for a TCP round-trip
 * to the Conduit broker before returning would add ~1–10ms to every call and
 * blow the budget under load. Publishing on a virtual thread decouples the
 * evaluate() latency from network latency entirely: the caller gets their
 * RiskDecision immediately; the event lands in the broker asynchronously.
 *
 * WHY log-and-continue on publish failure (not throw):
 * The payment gateway that calls evaluate() is making a real-time credit
 * decision. If Conduit is down, the risk engine should still return a
 * decision — the merchant's transaction should not be rejected because the
 * audit log is temporarily unavailable. We log the failure so ops can alert
 * on it, but never propagate it to the caller.
 *
 * WHY Jackson (not custom serializer):
 * RiskDecision is a sealed interface with three record types. Writing a custom
 * binary serializer would require maintaining the format across changes.
 * Jackson handles sealed types with @JsonSubTypes or polymorphic config;
 * here we serialize to a flat Map to avoid annotation coupling on the core
 * domain types.
 *
 * WHY NOT using the ConduitProducer batch path for every event:
 * The producer already handles batching internally (linger window + byte cap).
 * Calling send() per event is correct — the SDK batches on our behalf.
 *
 * Topics:
 *   merchant.risk.decisions — one message per evaluate() call
 *   merchant.circuit.events — one message per CLOSED→OPEN or recovery transition
 */
public class RiskEventPublisher implements AutoCloseable {

    private static final Logger log = Logger.getLogger(RiskEventPublisher.class.getName());

    private static final String DECISIONS_TOPIC  = "merchant.risk.decisions";
    private static final String CIRCUIT_TOPIC    = "merchant.circuit.events";
    private static final String DLQ_TOPIC_SUFFIX = ".dlq";

    private final ConduitProducer producer;
    private final ObjectMapper mapper;

    public RiskEventPublisher(String brokerHost, int brokerPort) throws IOException {
        var config = ProducerConfig.defaults(brokerHost, brokerPort);
        this.producer = new ConduitProducer(config);
        this.mapper = new ObjectMapper();
    }

    /**
     * Publishes a RiskDecision to merchant.risk.decisions asynchronously.
     * Returns immediately — does not wait for broker ACK.
     * On failure, routes to the DLQ topic and logs; never throws.
     */
    public void publishDecision(RiskDecision decision) {
        Thread.ofVirtual().name("risk-publish-decision").start(() -> {
            try {
                byte[] payload = serializeDecision(decision);
                producer.send(DECISIONS_TOPIC, 0, payload);
            } catch (Exception e) {
                log.warning("Failed to publish RiskDecision to " + DECISIONS_TOPIC + ": " + e.getMessage());
                routeToDlq(DECISIONS_TOPIC, decision, e);
            }
        });
    }

    /**
     * Publishes a CircuitEvent to merchant.circuit.events asynchronously.
     * Same fire-and-forget semantics as publishDecision.
     */
    public void publishCircuitEvent(CircuitEvent event) {
        Thread.ofVirtual().name("risk-publish-circuit").start(() -> {
            try {
                byte[] payload = mapper.writeValueAsBytes(event);
                producer.send(CIRCUIT_TOPIC, 0, payload);
            } catch (Exception e) {
                log.warning("Failed to publish CircuitEvent to " + CIRCUIT_TOPIC + ": " + e.getMessage());
            }
        });
    }

    private byte[] serializeDecision(RiskDecision decision) throws Exception {
        // Flatten the sealed type to a JSON object with a "type" discriminator.
        // This avoids @JsonTypeInfo annotations on core domain types, keeping
        // merchantrisk-core free of Jackson coupling.
        var node = mapper.createObjectNode();
        switch (decision) {
            case RiskDecision.Allow a -> {
                node.put("type", "ALLOW");
                node.put("merchantId", a.merchantId());
                node.put("evaluationMs", a.evaluationMs());
            }
            case RiskDecision.Flag f -> {
                node.put("type", "FLAG");
                node.put("merchantId", f.merchantId());
                node.put("reason", f.reason());
                node.put("ruleId", f.ruleId());
                node.put("evaluationMs", f.evaluationMs());
            }
            case RiskDecision.Block b -> {
                node.put("type", "BLOCK");
                node.put("merchantId", b.merchantId());
                node.put("reason", b.reason());
                node.put("ruleId", b.ruleId());
                node.put("evaluationMs", b.evaluationMs());
            }
        }
        return mapper.writeValueAsBytes(node);
    }

    private void routeToDlq(String topic, Object payload, Exception cause) {
        // Best-effort DLQ — if this also fails, we log and give up.
        // Never silently drop: the DLQ ensures the event can be replayed later.
        try {
            byte[] dlqPayload = mapper.writeValueAsBytes(payload);
            producer.send(topic + DLQ_TOPIC_SUFFIX, 0, dlqPayload);
        } catch (Exception dlqEx) {
            log.severe("DLQ publish also failed for topic " + topic + ": " + dlqEx.getMessage()
                + " (original: " + cause.getMessage() + ")");
        }
    }

    @Override
    public void close() throws Exception {
        producer.close();
    }
}
