package dev.conduit.merchantrisk;

import dev.conduit.merchantrisk.api.RiskDecision;
import dev.conduit.merchantrisk.api.TransactionRequest;
import dev.conduit.merchantrisk.circuit.CircuitBreakerConfig;
import dev.conduit.merchantrisk.circuit.MerchantCircuitBreaker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

class MerchantRiskEngineTest {

    private MerchantRiskEngine engine;

    @BeforeEach
    void setUp() {
        engine = MerchantRiskEngine.builder("merchantrisk-rules.yml").build();
    }

    private TransactionRequest req(String merchantId, double amount, String country) {
        return new TransactionRequest(merchantId, "device-1", amount, country, 14, 60, "411111", false);
    }

    @Test
    void highValueInternationalReturnsFlag() {
        var req = req("m1", 75000, "US");
        var result = engine.evaluate(req);
        assertThat(result).isInstanceOf(RiskDecision.Flag.class);
        var flag = (RiskDecision.Flag) result;
        assertThat(flag.ruleId()).isEqualTo("high_value_international");
    }

    @Test
    void lowValueDomesticReturnsAllow() {
        var req = req("m2", 1000, "IN");
        assertThat(engine.evaluate(req)).isInstanceOf(RiskDecision.Allow.class);
    }

    @Test
    void newMerchantLargeAmountReturnsBlock() {
        var req = new TransactionRequest("m3", "d3", 15000, "IN", 14, 5, "411111", false);
        var result = engine.evaluate(req);
        assertThat(result).isInstanceOf(RiskDecision.Block.class);
        var block = (RiskDecision.Block) result;
        assertThat(block.ruleId()).isEqualTo("new_merchant_large_txn");
    }

    @Test
    void nullMerchantIdThrowsImmediately() {
        assertThatThrownBy(() -> new TransactionRequest(null, "d1", 100, "IN", 14, 60, "411111", false))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("merchantId");
    }

    @Test
    void circuitOpenReturnsBlockWithoutRuleEvaluation() {
        var tripper = new MerchantCircuitBreaker(new CircuitBreakerConfig(0.10, 10, 300));
        // trip the circuit: 2 fraud / 10 = 0.20 > 0.10
        for (int i = 0; i < 2; i++) tripper.recordOutcome("m-tripped", true);
        for (int i = 0; i < 8; i++) tripper.recordOutcome("m-tripped", false);
        assertThat(tripper.isOpen("m-tripped")).isTrue();

        var trippedEngine = MerchantRiskEngine.builder("merchantrisk-rules.yml")
            .circuitBreaker(tripper)
            .build();

        var req = new TransactionRequest("m-tripped", "d1", 100, "IN", 14, 60, "411111", false);
        var result = trippedEngine.evaluate(req);
        assertThat(result).isInstanceOf(RiskDecision.Block.class);
        assertThat(((RiskDecision.Block) result).ruleId()).isEqualTo("circuit_breaker");
    }

    @Test
    void p999LatencyUnder200ms() {
        // Warm up JIT
        for (int i = 0; i < 1000; i++) {
            engine.evaluate(req("warmup-" + i, 1000 + i, "IN"));
        }

        int iterations = 10_000;
        List<Long> latencies = new ArrayList<>(iterations);
        for (int i = 0; i < iterations; i++) {
            long t0 = System.nanoTime();
            engine.evaluate(req("m-lat-" + (i % 100), 75000 + i, "US"));
            latencies.add(System.nanoTime() - t0);
        }
        Collections.sort(latencies);
        long p999ns = latencies.get((int) (iterations * 0.999));
        long p999ms = p999ns / 1_000_000;

        assertThat(p999ms)
            .as("p999 latency must be < 200ms, actual: %dms", p999ms)
            .isLessThan(200);
    }
}
