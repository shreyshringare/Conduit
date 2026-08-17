package dev.conduit.merchantrisk.rules;

import java.util.List;

public record AndCondition(List<RuleCondition> conditions) implements RuleCondition {
    public AndCondition {
        if (conditions == null || conditions.isEmpty()) {
            throw new IllegalArgumentException("AndCondition requires at least one condition");
        }
        conditions = List.copyOf(conditions);
    }
}
