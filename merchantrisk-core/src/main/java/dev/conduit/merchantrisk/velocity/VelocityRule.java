package dev.conduit.merchantrisk.velocity;

import java.util.List;

public record VelocityRule(String id, List<String> keyFields, int maxCount, int windowSeconds, String action) {
    public VelocityRule {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("id must not be blank");
        if (keyFields == null || keyFields.isEmpty()) throw new IllegalArgumentException("keyFields must not be empty");
        if (maxCount <= 0) throw new IllegalArgumentException("maxCount must be > 0");
        if (windowSeconds <= 0) throw new IllegalArgumentException("windowSeconds must be > 0");
        keyFields = List.copyOf(keyFields);
    }
}
