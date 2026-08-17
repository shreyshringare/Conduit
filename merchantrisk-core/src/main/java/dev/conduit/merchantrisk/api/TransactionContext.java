package dev.conduit.merchantrisk.api;

import java.util.Map;

/**
 * WHY flat Map<String, Object>:
 * RuleEvaluator looks up fields by name from the YAML DSL (e.g. "amount",
 * "card_country"). A flat map decouples the DSL field names from the Java
 * type structure — new fields don't require new Java types, only a new map
 * entry. The tradeoff is loss of static type safety on individual fields,
 * acceptable here because YAML-defined rules are inherently dynamic.
 */
public record TransactionContext(Map<String, Object> fields) {
    public TransactionContext {
        if (fields == null) throw new IllegalArgumentException("fields must not be null");
        fields = Map.copyOf(fields);
    }

    public Object get(String field) {
        return fields.get(field);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private final java.util.HashMap<String, Object> fields = new java.util.HashMap<>();

        public Builder field(String name, Object value) {
            fields.put(name, value);
            return this;
        }

        public TransactionContext build() {
            return new TransactionContext(fields);
        }
    }
}
