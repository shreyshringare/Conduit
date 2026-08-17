package dev.conduit.merchantrisk.rules;

public record RiskRule(String id, int priority, RuleCondition condition, String action, String reason) {
    public RiskRule {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("rule id must not be blank");
        if (condition == null) throw new IllegalArgumentException("condition must not be null");
        if (action == null || action.isBlank()) throw new IllegalArgumentException("action must not be blank");
    }
}
