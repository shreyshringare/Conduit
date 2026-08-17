package dev.conduit.merchantrisk.circuit;

public record CircuitBreakerConfig(double fraudRateThreshold, int evaluationWindow, int cooldownSeconds) {
    public CircuitBreakerConfig {
        if (fraudRateThreshold <= 0 || fraudRateThreshold >= 1)
            throw new IllegalArgumentException("fraudRateThreshold must be in (0, 1)");
        if (evaluationWindow <= 0) throw new IllegalArgumentException("evaluationWindow must be > 0");
        if (cooldownSeconds <= 0) throw new IllegalArgumentException("cooldownSeconds must be > 0");
    }

    public static CircuitBreakerConfig defaults() {
        return new CircuitBreakerConfig(0.10, 100, 300);
    }
}
