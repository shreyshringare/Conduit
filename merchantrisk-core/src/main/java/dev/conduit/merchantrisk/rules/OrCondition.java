package dev.conduit.merchantrisk.rules;

import java.util.List;

public record OrCondition(List<RuleCondition> conditions) implements RuleCondition {
    public OrCondition {
        if (conditions == null || conditions.isEmpty()) {
            throw new IllegalArgumentException("OrCondition requires at least one condition");
        }
        conditions = List.copyOf(conditions);
    }
}
