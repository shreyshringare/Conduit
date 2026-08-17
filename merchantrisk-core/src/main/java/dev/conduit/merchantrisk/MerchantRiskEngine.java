package dev.conduit.merchantrisk;

import dev.conduit.merchantrisk.api.RiskDecision;
import dev.conduit.merchantrisk.api.TransactionContext;
import dev.conduit.merchantrisk.api.TransactionRequest;
import dev.conduit.merchantrisk.circuit.CircuitBreakerConfig;
import dev.conduit.merchantrisk.circuit.MerchantCircuitBreaker;
import dev.conduit.merchantrisk.event.RiskEventPublisher;
import dev.conduit.merchantrisk.rules.RiskRule;
import dev.conduit.merchantrisk.rules.RuleEvaluator;
import dev.conduit.merchantrisk.rules.RuleLoader;
import dev.conduit.merchantrisk.velocity.SlidingWindowVelocityChecker;
import dev.conduit.merchantrisk.velocity.VelocityRule;

import java.util.Comparator;
import java.util.List;

/**
 * WHY builder pattern:
 * The engine has optional dependencies (custom circuit breaker, velocity checker,
 * event publisher). Constructor injection with 6+ optional params is unreadable.
 * Builder lets tests inject stubs and production code inject real components
 * without a DI framework.
 *
 * WHY BLOCK wins over FLAG:
 * Rules are evaluated by priority (lower number = higher priority). The first
 * BLOCK rule to match short-circuits — there's no reason to continue evaluating
 * if a transaction must be blocked. A FLAG rule match is recorded but evaluation
 * continues so a BLOCK rule can override it.
 *
 * WHY circuit breaker check happens first:
 * If the circuit is OPEN, we skip all rule evaluation — the merchant is already
 * known-bad. Evaluating rules wastes CPU and delays the response.
 */
public class MerchantRiskEngine {

    private final RuleLoader ruleLoader;
    private final RuleEvaluator evaluator;
    private final MerchantCircuitBreaker circuitBreaker;
    private final SlidingWindowVelocityChecker velocityChecker;
    private final RiskEventPublisher publisher; // nullable — null means standalone mode

    private MerchantRiskEngine(Builder builder) {
        this.ruleLoader = builder.ruleLoader;
        this.evaluator = new RuleEvaluator();
        this.circuitBreaker = builder.circuitBreaker;
        this.velocityChecker = builder.velocityChecker;
        this.publisher = builder.publisher;
    }

    public RiskDecision evaluate(TransactionRequest request) {
        long start = System.currentTimeMillis();

        // 1. Circuit breaker — short-circuit if merchant is in OPEN state
        if (circuitBreaker.isOpen(request.merchantId())) {
            long ms = System.currentTimeMillis() - start;
            var blocked = new RiskDecision.Block(request.merchantId(),
                "Circuit breaker OPEN — merchant blocked during cooldown", "circuit_breaker", ms);
            if (publisher != null) publisher.publishDecision(blocked);
            return blocked;
        }

        TransactionContext ctx = request.toContext();
        List<RiskRule> rules = ruleLoader.getRules()
            .stream()
            .sorted(Comparator.comparingInt(RiskRule::priority))
            .toList();

        RiskDecision.Flag pendingFlag = null;

        // 2. Rule evaluation — sorted by priority, BLOCK wins immediately
        for (RiskRule rule : rules) {
            if (evaluator.evaluate(rule.condition(), ctx)) {
                long ms = System.currentTimeMillis() - start;
                if ("BLOCK".equalsIgnoreCase(rule.action())) {
                    circuitBreaker.recordOutcome(request.merchantId(), true);
                    var blocked = new RiskDecision.Block(request.merchantId(), rule.reason(), rule.id(), ms);
                    if (publisher != null) publisher.publishDecision(blocked);
                    return blocked;
                }
                if ("FLAG".equalsIgnoreCase(rule.action()) && pendingFlag == null) {
                    pendingFlag = new RiskDecision.Flag(request.merchantId(), rule.reason(), rule.id(), ms);
                }
            }
        }

        // 3. Velocity checks (compound key — all key fields concatenated)
        for (VelocityRule vr : ruleLoader.getVelocityRules()) {
            String key = buildVelocityKey(vr, request);
            if (velocityChecker.checkAndRecord(key)) {
                long ms = System.currentTimeMillis() - start;
                if ("BLOCK".equalsIgnoreCase(vr.action())) {
                    circuitBreaker.recordOutcome(request.merchantId(), true);
                    var blocked = new RiskDecision.Block(request.merchantId(),
                        "Velocity limit exceeded: " + vr.id(), vr.id(), ms);
                    if (publisher != null) publisher.publishDecision(blocked);
                    return blocked;
                }
                if (pendingFlag == null) {
                    pendingFlag = new RiskDecision.Flag(request.merchantId(),
                        "Velocity limit exceeded: " + vr.id(), vr.id(), ms);
                }
            }
        }

        long ms = System.currentTimeMillis() - start;
        RiskDecision decision;
        if (pendingFlag != null) {
            circuitBreaker.recordOutcome(request.merchantId(), true);
            decision = new RiskDecision.Flag(request.merchantId(), pendingFlag.reason(), pendingFlag.ruleId(), ms);
        } else {
            circuitBreaker.recordOutcome(request.merchantId(), false);
            decision = new RiskDecision.Allow(request.merchantId(), ms);
        }
        if (publisher != null) publisher.publishDecision(decision);
        return decision;
    }

    private String buildVelocityKey(VelocityRule vr, TransactionRequest req) {
        var sb = new StringBuilder(vr.id()).append(":");
        for (String field : vr.keyFields()) {
            sb.append(switch (field) {
                case "device_id"   -> req.deviceId();
                case "merchant_id" -> req.merchantId();
                case "card_bin"    -> req.cardBin() != null ? req.cardBin() : "";
                default            -> field;
            }).append("|");
        }
        return sb.toString();
    }

    public static Builder builder(String rulesPath) {
        return new Builder(rulesPath);
    }

    public static class Builder {
        private final RuleLoader ruleLoader;
        private MerchantCircuitBreaker circuitBreaker;
        private SlidingWindowVelocityChecker velocityChecker;
        private RiskEventPublisher publisher;

        private Builder(String rulesPath) {
            this.ruleLoader = new RuleLoader(rulesPath);
            this.ruleLoader.load();
        }

        public Builder circuitBreaker(MerchantCircuitBreaker cb) {
            this.circuitBreaker = cb;
            return this;
        }

        public Builder velocityChecker(SlidingWindowVelocityChecker vc) {
            this.velocityChecker = vc;
            return this;
        }

        /** Wire async decision publishing to a running Conduit broker. */
        public Builder conduitBroker(String host, int port) {
            try {
                this.publisher = new RiskEventPublisher(host, port);
            } catch (Exception e) {
                throw new RuntimeException("Failed to connect RiskEventPublisher to " + host + ":" + port, e);
            }
            return this;
        }

        public MerchantRiskEngine build() {
            CircuitBreakerConfig cbConfig = ruleLoader.getCircuitBreakerConfig();
            if (circuitBreaker == null) {
                // Wire circuit event publishing into the breaker if a publisher is configured.
                // The lambda captures 'publisher' — null-safe because we check before calling.
                circuitBreaker = publisher != null
                    ? new MerchantCircuitBreaker(cbConfig, e -> publisher.publishCircuitEvent(e))
                    : new MerchantCircuitBreaker(cbConfig);
            }
            if (velocityChecker == null) {
                // Use the first velocity rule's config as default; all rules share one checker instance
                var vr = ruleLoader.getVelocityRules();
                int maxCount = vr.isEmpty() ? 100 : vr.get(0).maxCount();
                int windowSec = vr.isEmpty() ? 60  : vr.get(0).windowSeconds();
                velocityChecker = new SlidingWindowVelocityChecker(maxCount, windowSec);
            }
            return new MerchantRiskEngine(this);
        }
    }
}
