package dev.conduit.demo;

import dev.conduit.merchantrisk.MerchantRiskEngine;
import dev.conduit.merchantrisk.api.RiskDecision;
import dev.conduit.merchantrisk.api.TransactionRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/v1")
public class PaymentGatewayController {

    private final MerchantRiskEngine engine;

    public PaymentGatewayController(MerchantRiskEngine engine) {
        this.engine = engine;
    }

    @PostMapping("/evaluate")
    public ResponseEntity<Map<String, Object>> evaluate(@RequestBody TransactionRequest request) {
        RiskDecision decision = engine.evaluate(request);
        Map<String, Object> body = switch (decision) {
            case RiskDecision.Allow a -> Map.of(
                "type", "ALLOW",
                "merchantId", a.merchantId(),
                "evaluationMs", a.evaluationMs()
            );
            case RiskDecision.Flag f -> Map.of(
                "type", "FLAG",
                "merchantId", f.merchantId(),
                "reason", f.reason(),
                "ruleId", f.ruleId(),
                "evaluationMs", f.evaluationMs()
            );
            case RiskDecision.Block b -> Map.of(
                "type", "BLOCK",
                "merchantId", b.merchantId(),
                "reason", b.reason(),
                "ruleId", b.ruleId(),
                "evaluationMs", b.evaluationMs()
            );
        };
        return ResponseEntity.ok(body);
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "UP", "rules", "loaded");
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleValidation(IllegalArgumentException ex) {
        return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
    }
}
