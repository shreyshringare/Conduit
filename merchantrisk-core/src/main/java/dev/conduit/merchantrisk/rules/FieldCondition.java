package dev.conduit.merchantrisk.rules;

public record FieldCondition(String field, Operator operator, Object value) implements RuleCondition {
    public FieldCondition {
        if (field == null || field.isBlank()) throw new IllegalArgumentException("field must not be blank");
        if (operator == null) throw new IllegalArgumentException("operator must not be null");
        if (value == null) throw new IllegalArgumentException("value must not be null");
    }
}
