package dev.conduit.merchantrisk.rules;

import dev.conduit.merchantrisk.api.TransactionContext;
import dev.conduit.merchantrisk.circuit.CircuitBreakerConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

class RuleLoaderTest {

    private RuleLoader loader;
    private RuleEvaluator evaluator;

    @BeforeEach
    void setUp() {
        loader = new RuleLoader("merchantrisk-rules.yml");
        loader.load();
        evaluator = new RuleEvaluator();
    }

    @Test
    void loadsThreeRules() {
        assertThat(loader.getRules()).hasSize(3);
        List<String> ids = loader.getRules().stream().map(RiskRule::id).toList();
        assertThat(ids).containsExactly(
            "high_value_international", "new_merchant_large_txn", "suspicious_hour"
        );
    }

    @Test
    void loadsTwoVelocityRules() {
        assertThat(loader.getVelocityRules()).hasSize(2);
    }

    @Test
    void loadsCircuitBreakerConfig() {
        CircuitBreakerConfig cb = loader.getCircuitBreakerConfig();
        assertThat(cb.fraudRateThreshold()).isEqualTo(0.10);
        assertThat(cb.evaluationWindow()).isEqualTo(100);
        assertThat(cb.cooldownSeconds()).isEqualTo(300);
    }

    @Test
    void highValueInternationalMatchesFlag() {
        RiskRule rule = loader.getRules().stream()
            .filter(r -> r.id().equals("high_value_international"))
            .findFirst().orElseThrow();

        var matchCtx = TransactionContext.builder()
            .field("amount", 75000.0)
            .field("card_country", "US")
            .build();
        assertThat(evaluator.evaluate(rule.condition(), matchCtx)).isTrue();
        assertThat(rule.action()).isEqualTo("FLAG");
    }

    @Test
    void newMerchantLargeTxnMatchesBlock() {
        RiskRule rule = loader.getRules().stream()
            .filter(r -> r.id().equals("new_merchant_large_txn"))
            .findFirst().orElseThrow();

        var matchCtx = TransactionContext.builder()
            .field("merchant_age_days", 10.0)
            .field("amount", 15000.0)
            .build();
        assertThat(evaluator.evaluate(rule.condition(), matchCtx)).isTrue();
        assertThat(rule.action()).isEqualTo("BLOCK");
    }

    @Test
    void malformedYamlThrowsInvalidRuleConfigException(@TempDir Path tmp) throws Exception {
        Path bad = tmp.resolve("bad.yml");
        Files.writeString(bad, """
            rules:
              - id: missing_condition_and_action
                priority: 1
            """);
        var badLoader = new RuleLoader(bad.toString());
        assertThatThrownBy(badLoader::load)
            .isInstanceOf(InvalidRuleConfigException.class);
    }

    @Test
    void reloadPicksUpModifiedRules(@TempDir Path tmp) throws Exception {
        Path rulesFile = tmp.resolve("dynamic.yml");
        Files.writeString(rulesFile, """
            rules:
              - id: rule_v1
                priority: 1
                condition:
                  field: amount
                  operator: GREATER_THAN
                  value: 100
                action: FLAG
                reason: original
            """);
        var dynLoader = new RuleLoader(rulesFile.toString());
        dynLoader.load();
        assertThat(dynLoader.getRules()).hasSize(1);
        assertThat(dynLoader.getRules().get(0).id()).isEqualTo("rule_v1");

        // Modify rules file
        Files.writeString(rulesFile, """
            rules:
              - id: rule_v2
                priority: 1
                condition:
                  field: amount
                  operator: GREATER_THAN
                  value: 200
                action: BLOCK
                reason: updated
              - id: rule_v3
                priority: 2
                condition:
                  field: amount
                  operator: LESS_THAN
                  value: 50
                action: FLAG
                reason: added
            """);
        dynLoader.reload();
        assertThat(dynLoader.getRules()).hasSize(2);
        assertThat(dynLoader.getRules().get(0).id()).isEqualTo("rule_v2");
        assertThat(dynLoader.getRules().get(1).id()).isEqualTo("rule_v3");
    }
}
