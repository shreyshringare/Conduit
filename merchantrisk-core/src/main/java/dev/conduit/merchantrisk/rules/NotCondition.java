package dev.conduit.merchantrisk.rules;

public record NotCondition(RuleCondition condition) implements RuleCondition {
    public NotCondition {
        if (condition == null) throw new IllegalArgumentException("NotCondition requires a condition");
    }
}
